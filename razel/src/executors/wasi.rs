use crate::SandboxDir;
use crate::config::OUT_DIR;
use crate::executors::{ExecutionResult, ExecutionStatus};
use crate::types::CommandTarget;
use anyhow::{Context, Result, anyhow};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::Mutex;
use wasmtime::{Config, Engine, Linker, Module, Store, WasmBacktrace};
use wasmtime_wasi::p1::{WasiP1Ctx, add_to_linker_async};
use wasmtime_wasi::p2::pipe::MemoryOutputPipe;
use wasmtime_wasi::{FsPerms, I32Exit, WasiCtxBuilder};

struct WasiExecutorState {
    engine: Option<Engine>,
    modules: HashMap<PathBuf, Module>,
}

#[derive(Clone)]
pub struct SharedWasiExecutorState(Arc<Mutex<WasiExecutorState>>);

impl Default for SharedWasiExecutorState {
    fn default() -> Self {
        Self::new()
    }
}

impl SharedWasiExecutorState {
    pub fn new() -> Self {
        Self(Arc::new(Mutex::new(WasiExecutorState {
            engine: None,
            modules: Default::default(),
        })))
    }

    fn new_engine() -> Result<Engine> {
        let engine = Engine::new(&Config::new())
            .map_err(anyhow::Error::from)
            .context("create WASM engine")?;
        Ok(engine)
    }

    async fn get_or_create_module(&self, file: PathBuf) -> Result<Module> {
        let mut state = self.0.lock().await;
        if let Some(module) = state.modules.get(&file) {
            return Ok(module.clone());
        }
        let engine = match &state.engine {
            Some(x) => x,
            None => state.engine.insert(Self::new_engine()?),
        };
        let module = Module::from_file(engine, &file)
            .map_err(|e| anyhow!("create WASM module {file:?}: {e:?}"))?;
        state.modules.insert(file, module.clone());
        Ok(module)
    }
}

/// WASI filesystem:
/// - preopen sandbox_dir for reading
/// - preopen sandbox_dir/razel-out for writing
/// - input files from cache: hardlink into sandbox
/// - input files outside cache: preopen parent dirs for reading
pub struct WasiExecutor {
    state: SharedWasiExecutorState,
    command: CommandTarget,
    /// WASM module, is internally shared between executors to compile just once
    read_dirs: Vec<PathBuf>,
    write_dir: bool,
}

impl WasiExecutor {
    pub fn new(
        state: SharedWasiExecutorState,
        command: CommandTarget,
        read_dirs: Vec<PathBuf>,
        write_dir: bool,
    ) -> Self {
        Self {
            state,
            command,
            read_dirs,
            write_dir,
        }
    }

    pub async fn exec(&self, ws_dir: &Path, sandbox_dir: &SandboxDir) -> ExecutionResult {
        let mut module_path = PathBuf::from(&self.command.executable);
        if module_path.is_relative() {
            module_path = ws_dir.join(&module_path);
        }
        let module = match self.state.get_or_create_module(module_path).await {
            Ok(module) => module,
            Err(e) => {
                return ExecutionResult {
                    status: ExecutionStatus::FailedToStart,
                    error: Some(e.to_string()),
                    ..Default::default()
                };
            }
        };
        self.wasi_exec(module, ws_dir, sandbox_dir)
            .await
            .unwrap_or_else(|error| ExecutionResult {
                status: ExecutionStatus::FailedToStart,
                error: Some(format!("{error:#}")),
                ..Default::default()
            })
    }

    async fn wasi_exec(
        &self,
        module: Module,
        ws_dir: &Path,
        sandbox_dir: &SandboxDir,
    ) -> Result<ExecutionResult> {
        let engine = module.engine();
        let mut linker = Linker::new(engine);
        add_to_linker_async(&mut linker, |x| x)?;

        let (ctx, stdout, stderr) = self
            .create_wasi_ctx(ws_dir, sandbox_dir)
            .with_context(|| format!("ws_dir: {ws_dir:?}, sandbox_dir: {sandbox_dir:?}"))
            .context("Error in create_wasi_ctx()")?;
        let mut store = Store::new(engine, ctx);
        let instance = linker
            .instantiate_async(&mut store, &module)
            .await
            .map_err(anyhow::Error::from)
            .context("linker.instantiate()")?;
        let func = instance
            .get_typed_func::<(), ()>(&mut store, "_start")
            .map_err(anyhow::Error::from)
            .context("instance.get_typed_func(_start)")?;

        let mut execution_result: ExecutionResult = Default::default();
        let execution_start = Instant::now();
        let mut backtrace = None;
        match func.call_async(&mut store, ()).await {
            Ok(()) => {
                execution_result.status = ExecutionStatus::Success;
                execution_result.exit_code = Some(0);
            }
            Err(error) => {
                if let Some(exit_code) = error.downcast_ref::<I32Exit>() {
                    // proc_exit() is reported as error, even for exit code 0
                    execution_result.status = if exit_code.0 == 0 {
                        ExecutionStatus::Success
                    } else {
                        ExecutionStatus::Failed
                    };
                    execution_result.exit_code = Some(exit_code.0);
                } else {
                    execution_result.status = ExecutionStatus::Crashed;
                    // root cause is the trap reason, the backtrace is attached as context
                    execution_result.error = Some(error.root_cause().to_string());
                    backtrace = error.downcast_ref::<WasmBacktrace>().map(|x| x.to_string());
                }
            }
        }
        execution_result.exec_duration = Some(execution_start.elapsed());

        drop(store);
        execution_result.stdout = stdout.try_into_inner().unwrap().into();
        execution_result.stderr = stderr.try_into_inner().unwrap().into();
        if let Some(backtrace) = backtrace {
            let stderr = &mut execution_result.stderr;
            if stderr.last().is_some_and(|x| *x != b'\n') {
                stderr.push(b'\n');
            }
            stderr.extend_from_slice(backtrace.as_bytes());
            stderr.push(b'\n');
        }
        Ok(execution_result)
    }

    fn create_wasi_ctx(
        &self,
        ws_dir: &Path,
        sandbox_dir: &SandboxDir,
    ) -> Result<(WasiP1Ctx, MemoryOutputPipe, MemoryOutputPipe)> {
        let stdout = MemoryOutputPipe::new(4096);
        let stderr = MemoryOutputPipe::new(4096);
        let mut builder = WasiCtxBuilder::new();
        builder.stdout(stdout.clone()).stderr(stderr.clone());
        builder.arg(&self.command.executable);
        for arg in &self.command.args {
            builder.arg(wasi_path(arg));
        }
        for (k, v) in &self.command.env {
            builder.env(k, v);
        }
        for dir in self.read_dirs.iter().filter(|x| !x.starts_with(OUT_DIR)) {
            assert!(dir.is_relative());
            preopen_dir_for_read(
                &mut builder,
                &ws_dir.join(dir),
                &wasi_path(dir.to_str().unwrap()),
            )?;
        }
        if self.write_dir {
            preopen_dir_for_write(&mut builder, &sandbox_dir.join(OUT_DIR), OUT_DIR)?;
        } else if self.read_dirs.iter().any(|x| x.starts_with(OUT_DIR)) {
            // input files in OUT_DIR are linked into the sandbox
            preopen_dir_for_read(&mut builder, &sandbox_dir.join(OUT_DIR), OUT_DIR)?;
        }
        let ctx = builder.build_p1();
        Ok((ctx, stdout, stderr))
    }
}

#[cfg(target_family = "windows")]
fn wasi_path(path: &str) -> String {
    path.replace("\\", "/")
}

#[cfg(not(target_family = "windows"))]
fn wasi_path(path: &str) -> String {
    path.into()
}

fn preopen_dir_for_read(
    builder: &mut WasiCtxBuilder,
    host_dir: &Path,
    guest_dir: &str,
) -> Result<()> {
    tracing::debug!("preopen_dir_for_read() host: {host_dir:?}, guest: {guest_dir:?}");
    builder
        .preopened_dir(host_dir, guest_dir, FsPerms::ReadOnly)
        .map_err(anyhow::Error::from)
        .with_context(|| {
            format!("preopen_dir_for_read() host: {host_dir:?}, guest: {guest_dir:?}")
        })?;
    Ok(())
}

fn preopen_dir_for_write(
    builder: &mut WasiCtxBuilder,
    host_dir: &Path,
    guest_dir: &str,
) -> Result<()> {
    tracing::debug!("preopen_dir_for_write() host: {host_dir:?}, guest: {guest_dir:?}");
    builder
        .preopened_dir(host_dir, guest_dir, FsPerms::ReadWrite)
        .map_err(anyhow::Error::from)
        .with_context(|| {
            format!("preopen_dir_for_write() host: {host_dir:?}, guest: {guest_dir:?}")
        })?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::new_tmp_dir;
    use crate::test_utils::ensure_files_are_equal;
    use std::fs;
    use std::sync::LazyLock;

    static CP_MODULE_PATH: LazyLock<String> = LazyLock::new(|| {
        Path::new(&std::env::var("CARGO_MANIFEST_DIR").unwrap())
            .parent()
            .unwrap()
            .join("examples/bin/wasm32-wasi/cp.wasm")
            .to_string_lossy()
            .to_string()
    });
    static SRC_PATH: &str = "src-file";
    static DST_PATH: &str = "dst-file";
    const SOURCE_CONTENTS: &str = "SOURCE_CONTENTS";

    #[tokio::test]
    async fn cp_help() {
        let workspace_dir = Path::new(".");
        let sandbox_dir = new_tmp_dir!();
        let executor = WasiExecutor {
            state: SharedWasiExecutorState::new(),
            command: CommandTarget {
                executable: CP_MODULE_PATH.clone(),
                args: vec!["-h".into()],
                ..Default::default()
            },
            read_dirs: vec![],
            write_dir: false,
        };
        let result = executor
            .exec(workspace_dir, &sandbox_dir.dir().into())
            .await;
        println!("{result:?}");
        result.assert_success();
        assert!(
            std::str::from_utf8(&result.stdout)
                .unwrap()
                .contains("Usage")
        );
    }

    #[tokio::test]
    async fn cp() {
        let workspace_dir = new_tmp_dir!();
        let sandbox_dir = new_tmp_dir!();
        let out_file = format!("{OUT_DIR}/{DST_PATH}");
        let src = workspace_dir.join_and_write_file(SRC_PATH, SOURCE_CONTENTS);
        let dst = sandbox_dir.join_and_create_parent(&out_file);
        let executor = WasiExecutor {
            state: SharedWasiExecutorState::new(),
            command: CommandTarget {
                executable: CP_MODULE_PATH.clone(),
                args: vec![SRC_PATH.into(), out_file],
                ..Default::default()
            },
            read_dirs: vec![".".into()],
            write_dir: true,
        };
        let result = executor
            .exec(workspace_dir.dir(), &sandbox_dir.dir().into())
            .await;
        println!("{result:?}");
        result.assert_success();
        ensure_files_are_equal(src, dst).unwrap();
    }

    #[tokio::test]
    async fn cp_not_existing_input_file() {
        let workspace_dir = new_tmp_dir!();
        let sandbox_dir = new_tmp_dir!();
        let out_file = format!("{OUT_DIR}/{DST_PATH}");
        let _dst = sandbox_dir.join_and_create_parent(&out_file);
        // not writing source file
        let executor = WasiExecutor {
            state: SharedWasiExecutorState::new(),
            command: CommandTarget {
                executable: CP_MODULE_PATH.clone(),
                args: vec![SRC_PATH.into(), out_file],
                ..Default::default()
            },
            read_dirs: vec![".".into()],
            write_dir: true,
        };
        let result = executor
            .exec(workspace_dir.dir(), &sandbox_dir.dir().into())
            .await;
        println!("{result:?}");
        assert!(!result.success());
        assert_eq!(result.exit_code, Some(1));
        assert!(
            std::str::from_utf8(&result.stderr)
                .unwrap()
                .contains("error opening input file")
        );
    }

    #[derive(Clone, Copy, Debug)]
    enum InputLocation {
        Workspace,
        OutDir,
        OutDirSubdir,
        OutDirAndWorkspace,
    }

    /// Input files in workspace and OUT_DIR must be readable with and without declared output files.
    #[tokio::test]
    async fn cp_input_output() {
        use InputLocation::*;
        for input_location in [Workspace, OutDir, OutDirSubdir, OutDirAndWorkspace] {
            for write_dir in [true, false] {
                test_cp_input_output(input_location, write_dir).await;
            }
        }
    }

    async fn test_cp_input_output(input_location: InputLocation, write_dir: bool) {
        let case = format!("input_location: {input_location:?}, write_dir: {write_dir}");
        let workspace_dir = new_tmp_dir!();
        let sandbox_dir = new_tmp_dir!();
        let out_file = format!("{OUT_DIR}/{DST_PATH}");
        let (in_file, read_dirs): (String, Vec<PathBuf>) = match input_location {
            InputLocation::Workspace => {
                workspace_dir.join_and_write_file(SRC_PATH, SOURCE_CONTENTS);
                (SRC_PATH.into(), vec![".".into()])
            }
            InputLocation::OutDir => {
                let in_file = format!("{OUT_DIR}/{SRC_PATH}");
                sandbox_dir.join_and_write_file(&in_file, SOURCE_CONTENTS);
                (in_file, vec![OUT_DIR.into()])
            }
            InputLocation::OutDirSubdir => {
                let in_file = format!("{OUT_DIR}/sub/{SRC_PATH}");
                sandbox_dir.join_and_write_file(&in_file, SOURCE_CONTENTS);
                (in_file, vec![format!("{OUT_DIR}/sub").into()])
            }
            InputLocation::OutDirAndWorkspace => {
                let in_file = format!("{OUT_DIR}/{SRC_PATH}");
                if write_dir {
                    // output content proves that the sandbox file was read
                    workspace_dir.join_and_write_file(&in_file, "STALE_WORKSPACE_CONTENTS");
                }
                // else reading via workspace preopen must fail because the file is missing there
                sandbox_dir.join_and_write_file(&in_file, SOURCE_CONTENTS);
                (in_file, vec![".".into(), OUT_DIR.into()])
            }
        };
        let dst = sandbox_dir.join_and_create_parent(&out_file);
        let executor = WasiExecutor {
            state: SharedWasiExecutorState::new(),
            command: CommandTarget {
                executable: CP_MODULE_PATH.clone(),
                args: vec![in_file, out_file],
                ..Default::default()
            },
            read_dirs,
            write_dir,
        };
        let result = executor
            .exec(workspace_dir.dir(), &sandbox_dir.dir().into())
            .await;
        println!("{case}: {result:?}");
        if write_dir {
            assert!(result.success(), "{case}: {result:?}");
            assert_eq!(fs::read_to_string(&dst).unwrap(), SOURCE_CONTENTS, "{case}");
        } else {
            // reading input succeeds, writing output fails because OUT_DIR is not writable
            assert!(!result.success(), "{case}");
            let stderr = std::str::from_utf8(&result.stderr).unwrap();
            assert!(
                stderr.contains("error opening output file"),
                "{case}: {stderr}"
            );
        }
    }

    #[tokio::test]
    async fn cp_read_outside_sandbox() {
        let workspace_dir = new_tmp_dir!();
        let sandbox_dir = new_tmp_dir!();
        let out_file = format!("{OUT_DIR}/{DST_PATH}");
        let file_outside_sandbox = fs::canonicalize("Cargo.toml").unwrap();
        let _dst = sandbox_dir.join_and_create_parent(&out_file);
        assert!(file_outside_sandbox.exists());
        let executor = WasiExecutor {
            state: SharedWasiExecutorState::new(),
            command: CommandTarget {
                executable: CP_MODULE_PATH.clone(),
                args: vec![file_outside_sandbox.to_str().unwrap().into(), out_file],
                ..Default::default()
            },
            read_dirs: vec![".".into()],
            write_dir: true,
        };
        let result = executor
            .exec(workspace_dir.dir(), &sandbox_dir.dir().into())
            .await;
        println!("{result:?}");
        assert!(!result.success());
        assert!(
            std::str::from_utf8(&result.stderr)
                .unwrap()
                .contains("error opening input file")
        );
    }

    #[tokio::test]
    async fn cp_write_outside_write_dir() {
        let workspace_dir = new_tmp_dir!();
        let sandbox_dir = new_tmp_dir!();
        let out_file = DST_PATH; // writing outside razel-out should fail
        workspace_dir.join_and_write_file(SRC_PATH, SOURCE_CONTENTS);
        sandbox_dir.join_and_create_parent(&format!("{OUT_DIR}/{DST_PATH}"));
        let executor = WasiExecutor {
            state: SharedWasiExecutorState::new(),
            command: CommandTarget {
                executable: CP_MODULE_PATH.clone(),
                args: vec![SRC_PATH.into(), out_file.into()],
                ..Default::default()
            },
            read_dirs: vec![".".into()],
            write_dir: true,
        };
        let result = executor
            .exec(workspace_dir.dir(), &sandbox_dir.dir().into())
            .await;
        println!("{result:?}");
        assert!(!result.success());
        assert!(
            std::str::from_utf8(&result.stderr)
                .unwrap()
                .contains("error opening output file")
        );
    }
}
