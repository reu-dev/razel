use crate::SandboxDir;
use crate::config::OUT_DIR;
use crate::executors::wasi_ctx::{AccessRules, GuardedWasiCtx};
use crate::executors::{ExecutionResult, ExecutionStatus};
use crate::types::{CommandTarget, File, Target};
use anyhow::{Context, Result, anyhow};
use itertools::Itertools;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::Mutex;
use wasmtime::{Config, Engine, InstancePre, Linker, Module, Store, WasmBacktrace};
use wasmtime_wasi::p1::WasiP1Ctx;
use wasmtime_wasi::p2::pipe::MemoryOutputPipe;
use wasmtime_wasi::{FsPerms, I32Exit, WasiCtxBuilder};

struct WasiExecutorState {
    /// linker with all WASI functions, independent of the execution
    engine: Option<(Engine, Linker<GuardedWasiCtx>)>,
    modules: HashMap<PathBuf, InstancePre<GuardedWasiCtx>>,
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

    fn new_engine() -> Result<(Engine, Linker<GuardedWasiCtx>)> {
        let engine = Engine::new(&Config::new())
            .map_err(anyhow::Error::from)
            .context("create WASM engine")?;
        let linker = GuardedWasiCtx::linker(&engine).context("create WASI linker")?;
        Ok((engine, linker))
    }

    async fn get_or_create_module(&self, file: PathBuf) -> Result<InstancePre<GuardedWasiCtx>> {
        let mut state = self.0.lock().await;
        if let Some(module) = state.modules.get(&file) {
            return Ok(module.clone());
        }
        let (engine, linker) = match &state.engine {
            Some(x) => x,
            None => state.engine.insert(Self::new_engine()?),
        };
        let module = Module::from_file(engine, &file)
            .map_err(|e| anyhow!("create WASM module {file:?}: {e:?}"))?;
        let module = linker
            .instantiate_pre(&module)
            .map_err(|e| anyhow!("link WASM module {file:?}: {e:?}"))?;
        state.modules.insert(file, module.clone());
        Ok(module)
    }
}

/// WASI filesystem:
/// - parent dirs of inputs outside OUT_DIR: preopen from workspace for reading
/// - inputs in OUT_DIR: hardlinked into sandbox_dir/OUT_DIR, because the workspace OUT_DIR contains
///   symlinks into the cache, which WASI does not follow
/// - preopen sandbox_dir/OUT_DIR for writing if there are outputs, otherwise for reading
/// - `GuardedWasiCtx` restricts access to the declared inputs and outputs
pub struct WasiExecutor {
    state: SharedWasiExecutorState,
    command: CommandTarget,
    read_dirs: Vec<PathBuf>,
    write_dir: bool,
    access_rules: Arc<AccessRules>,
}

impl WasiExecutor {
    pub fn new(
        state: SharedWasiExecutorState,
        target: &Target,
        files: &[File],
        command: &CommandTarget,
    ) -> Self {
        let inputs = target
            .inputs
            .iter()
            .map(|x| files[*x].path.clone())
            .collect_vec();
        // stdout/stderr files are written by razel, not by the module
        let redirects = [&command.stdout_file, &command.stderr_file];
        let outputs = target
            .outputs
            .iter()
            .map(|x| files[*x].path.clone())
            .filter(|x| !redirects.iter().any(|r| r.as_ref() == Some(x)))
            .collect_vec();
        let mut read_dirs = vec![];
        for input in &inputs {
            let mut dir = input.parent().unwrap().to_path_buf();
            if dir.as_os_str().is_empty() {
                dir = ".".into();
            }
            if !read_dirs.contains(&dir) {
                read_dirs.push(dir);
            }
        }
        Self {
            state,
            command: command.clone(),
            read_dirs,
            write_dir: !outputs.is_empty(),
            access_rules: Arc::new(AccessRules::new(&inputs, &outputs)),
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
        module: InstancePre<GuardedWasiCtx>,
        ws_dir: &Path,
        sandbox_dir: &SandboxDir,
    ) -> Result<ExecutionResult> {
        let (ctx, preopens, stdout, stderr) = self
            .create_wasi_ctx(ws_dir, sandbox_dir)
            .with_context(|| format!("ws_dir: {ws_dir:?}, sandbox_dir: {sandbox_dir:?}"))
            .context("Error in create_wasi_ctx()")?;
        let state = GuardedWasiCtx::new(ctx, self.access_rules.clone(), &preopens);
        let mut store = Store::new(module.module().engine(), state);
        let instance = module
            .instantiate_async(&mut store)
            .await
            .map_err(anyhow::Error::from)
            .context("instantiate WASM module")?;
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
        if !execution_result.success()
            && let Some(denials) = store.data().denials_message()
        {
            execution_result.error = Some(match execution_result.error.take() {
                Some(error) => format!("{error}\n{denials}"),
                None => denials,
            });
        }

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
    ) -> Result<(WasiP1Ctx, Vec<String>, MemoryOutputPipe, MemoryOutputPipe)> {
        let stdout = MemoryOutputPipe::new(4096);
        let stderr = MemoryOutputPipe::new(4096);
        let mut builder = WasiCtxBuilder::new();
        let mut preopens = vec![];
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
            let guest_dir = wasi_path(dir.to_str().unwrap());
            preopen_dir_for_read(&mut builder, &ws_dir.join(dir), &guest_dir)?;
            preopens.push(guest_dir);
        }
        if self.write_dir {
            preopen_dir_for_write(&mut builder, &sandbox_dir.join(OUT_DIR), OUT_DIR)?;
            preopens.push(OUT_DIR.into());
        } else if self.read_dirs.iter().any(|x| x.starts_with(OUT_DIR)) {
            // input files in OUT_DIR are linked into the sandbox
            preopen_dir_for_read(&mut builder, &sandbox_dir.join(OUT_DIR), OUT_DIR)?;
            preopens.push(OUT_DIR.into());
        }
        let ctx = builder.build_p1();
        Ok((ctx, preopens, stdout, stderr))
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
    use crate::types::TargetKind;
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

    fn cp_executor(args: Vec<String>, inputs: &[&str], outputs: &[&str]) -> WasiExecutor {
        executor(CP_MODULE_PATH.clone(), args, inputs, outputs)
    }

    fn executor(
        executable: String,
        args: Vec<String>,
        inputs: &[&str],
        outputs: &[&str],
    ) -> WasiExecutor {
        let command = CommandTarget {
            executable,
            args,
            ..Default::default()
        };
        executor_for_command(command, inputs, outputs)
    }

    fn executor_for_command(
        command: CommandTarget,
        inputs: &[&str],
        outputs: &[&str],
    ) -> WasiExecutor {
        let files = inputs
            .iter()
            .chain(outputs)
            .enumerate()
            .map(|(id, path)| File {
                id,
                path: path.into(),
                digest: None,
                executable: None,
            })
            .collect_vec();
        let target = Target {
            id: 0,
            name: "test".into(),
            kind: TargetKind::Wasi(command.clone()),
            executables: vec![],
            inputs: (0..inputs.len()).collect(),
            outputs: (inputs.len()..files.len()).collect(),
            deps: vec![],
            tags: vec![],
            worker: vec![],
        };
        WasiExecutor::new(SharedWasiExecutorState::new(), &target, &files, &command)
    }

    fn stderr(result: &ExecutionResult) -> &str {
        std::str::from_utf8(&result.stderr).unwrap()
    }

    /// stdout/stderr files are written by razel, not by the module
    #[test]
    fn redirects_are_no_module_outputs() {
        let stdout = format!("{OUT_DIR}/stdout.txt");
        let stderr = format!("{OUT_DIR}/stderr.txt");
        let output = format!("{OUT_DIR}/output.txt");
        let command = |stdout_file: Option<&str>| CommandTarget {
            executable: CP_MODULE_PATH.clone(),
            stdout_file: stdout_file.map(PathBuf::from),
            stderr_file: Some(stderr.clone().into()),
            ..Default::default()
        };
        let executor = executor_for_command(command(Some(&stdout)), &[], &[&stdout, &stderr]);
        assert!(!executor.write_dir);
        assert!(!executor.access_rules.allows_write(Path::new(&stdout)));
        // without redirect, the same file is a regular output
        let executor = executor_for_command(command(None), &[], &[&stdout, &stderr, &output]);
        assert!(executor.write_dir);
        assert!(executor.access_rules.allows_write(Path::new(&stdout)));
        assert!(executor.access_rules.allows_write(Path::new(&output)));
        assert!(!executor.access_rules.allows_write(Path::new(&stderr)));
    }

    #[tokio::test]
    async fn cp_help() {
        let workspace_dir = Path::new(".");
        let sandbox_dir = new_tmp_dir!();
        let executor = cp_executor(vec!["-h".into()], &[], &[]);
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
        let executor = cp_executor(
            vec![SRC_PATH.into(), out_file.clone()],
            &[SRC_PATH],
            &[&out_file],
        );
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
        let executor = cp_executor(
            vec![SRC_PATH.into(), out_file.clone()],
            &[SRC_PATH],
            &[&out_file],
        );
        let result = executor
            .exec(workspace_dir.dir(), &sandbox_dir.dir().into())
            .await;
        println!("{result:?}");
        assert!(!result.success());
        assert_eq!(result.exit_code, Some(1));
        assert!(stderr(&result).contains("error opening input file"));
        // declared input, so no denial
        assert_eq!(result.error, None);
    }

    #[tokio::test]
    async fn cp_undeclared_input() {
        let workspace_dir = new_tmp_dir!();
        let sandbox_dir = new_tmp_dir!();
        let out_file = format!("{OUT_DIR}/{DST_PATH}");
        workspace_dir.join_and_write_file(SRC_PATH, SOURCE_CONTENTS);
        workspace_dir.join_and_write_file("undeclared", SOURCE_CONTENTS);
        sandbox_dir.join_and_create_parent(&out_file);
        let executor = cp_executor(
            vec!["undeclared".into(), out_file.clone()],
            &[SRC_PATH],
            &[&out_file],
        );
        let result = executor
            .exec(workspace_dir.dir(), &sandbox_dir.dir().into())
            .await;
        println!("{result:?}");
        assert!(!result.success());
        assert!(stderr(&result).contains("error opening input file"));
        assert_eq!(
            result.error.as_deref(),
            Some(
                "WASI module was denied file system access:\n  \
                read undeclared: not declared as input or output"
            )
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
        let (in_file, inputs): (String, Vec<String>) = match input_location {
            InputLocation::Workspace => {
                workspace_dir.join_and_write_file(SRC_PATH, SOURCE_CONTENTS);
                (SRC_PATH.into(), vec![SRC_PATH.into()])
            }
            InputLocation::OutDir => {
                let in_file = format!("{OUT_DIR}/{SRC_PATH}");
                sandbox_dir.join_and_write_file(&in_file, SOURCE_CONTENTS);
                (in_file.clone(), vec![in_file])
            }
            InputLocation::OutDirSubdir => {
                let in_file = format!("{OUT_DIR}/sub/{SRC_PATH}");
                sandbox_dir.join_and_write_file(&in_file, SOURCE_CONTENTS);
                (in_file.clone(), vec![in_file])
            }
            InputLocation::OutDirAndWorkspace => {
                let in_file = format!("{OUT_DIR}/{SRC_PATH}");
                // the workspace input results in preopening the workspace dir as well
                workspace_dir.join_and_write_file(SRC_PATH, "OTHER");
                if write_dir {
                    // output content proves that the sandbox file was read
                    workspace_dir.join_and_write_file(&in_file, "STALE_WORKSPACE_CONTENTS");
                }
                // else reading via workspace preopen must fail because the file is missing there
                sandbox_dir.join_and_write_file(&in_file, SOURCE_CONTENTS);
                (in_file.clone(), vec![SRC_PATH.into(), in_file])
            }
        };
        let dst = sandbox_dir.join_and_create_parent(&out_file);
        let inputs = inputs.iter().map(String::as_str).collect_vec();
        let outputs = if write_dir {
            vec![out_file.as_str()]
        } else {
            vec![]
        };
        let executor = cp_executor(vec![in_file, out_file.clone()], &inputs, &outputs);
        let result = executor
            .exec(workspace_dir.dir(), &sandbox_dir.dir().into())
            .await;
        println!("{case}: {result:?}");
        if write_dir {
            assert!(result.success(), "{case}: {result:?}");
            assert_eq!(fs::read_to_string(&dst).unwrap(), SOURCE_CONTENTS, "{case}");
        } else {
            // reading input succeeds, writing output fails because it is not declared
            assert!(!result.success(), "{case}");
            assert!(
                stderr(&result).contains("error opening output file"),
                "{case}: {}",
                stderr(&result)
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
        let executor = cp_executor(
            vec![
                file_outside_sandbox.to_str().unwrap().into(),
                out_file.clone(),
            ],
            &[SRC_PATH],
            &[&out_file],
        );
        let result = executor
            .exec(workspace_dir.dir(), &sandbox_dir.dir().into())
            .await;
        println!("{result:?}");
        assert!(!result.success());
        assert!(stderr(&result).contains("error opening input file"));
    }

    #[tokio::test]
    async fn cp_write_outside_write_dir() {
        let workspace_dir = new_tmp_dir!();
        let sandbox_dir = new_tmp_dir!();
        let out_file = DST_PATH; // writing outside razel-out should fail
        workspace_dir.join_and_write_file(SRC_PATH, SOURCE_CONTENTS);
        let declared_output = format!("{OUT_DIR}/{DST_PATH}");
        sandbox_dir.join_and_create_parent(&declared_output);
        let executor = cp_executor(
            vec![SRC_PATH.into(), out_file.into()],
            &[SRC_PATH],
            &[&declared_output],
        );
        let result = executor
            .exec(workspace_dir.dir(), &sandbox_dir.dir().into())
            .await;
        println!("{result:?}");
        assert!(!result.success());
        assert!(stderr(&result).contains("error opening output file"));
        assert!(!workspace_dir.join(out_file).exists());
    }

    /// Inputs are hardlinked into the sandbox. Writing to one in a writable dir would modify the
    /// original file, the guard of [`GuardedWasiCtx`] must deny it.
    #[tokio::test]
    async fn cp_overwrite_hardlinked_input() {
        let workspace_dir = new_tmp_dir!();
        let sandbox_dir = new_tmp_dir!();
        let input = format!("{OUT_DIR}/input");
        let output = format!("{OUT_DIR}/output");
        let original = workspace_dir.join_and_write_file("original", "ORIGINAL");
        let sandbox_input = sandbox_dir.join_and_create_parent(&input);
        fs::hard_link(&original, &sandbox_input).unwrap();
        workspace_dir.join_and_write_file(SRC_PATH, SOURCE_CONTENTS);
        let executor = cp_executor(
            vec![SRC_PATH.into(), input.clone()],
            &[SRC_PATH, &input],
            &[&output],
        );
        let result = executor
            .exec(workspace_dir.dir(), &sandbox_dir.dir().into())
            .await;
        println!("{result:?}");
        assert!(!result.success());
        assert!(stderr(&result).contains("error opening output file"));
        assert!(
            result
                .error
                .unwrap()
                .contains("write razel-out/input: not declared as output")
        );
        assert_eq!(fs::read_to_string(&original).unwrap(), "ORIGINAL");
    }

    /// The guard must follow fds moved by the module. Otherwise this module could write to the
    /// hardlinked input `razel-out/x` while the guard checks the declared output `razel-out/sub/x`:
    /// 1. open dir `razel-out/sub` relative to fd 4 (sandbox OUT_DIR preopen) -> fd 5
    /// 2. move fd 4 onto fd 5, which is now `razel-out`
    /// 3. open `x` relative to fd 5 for writing
    ///
    /// The module exits with the errno of step 3, with 100/101 if step 1/2 fails.
    #[tokio::test]
    async fn guard_follows_renumbered_fd() {
        let wat = r#"(module
  (import "wasi_snapshot_preview1" "fd_renumber" (func $fd_renumber (param i32 i32) (result i32)))
  (import "wasi_snapshot_preview1" "path_open"
    (func $path_open (param i32 i32 i32 i32 i32 i64 i64 i32 i32) (result i32)))
  (import "wasi_snapshot_preview1" "proc_exit" (func $proc_exit (param i32)))
  (memory (export "memory") 1)
  ;; 0: fd returned by path_open, 16: "sub", 32: "x"
  (data (i32.const 16) "sub")
  (data (i32.const 32) "x")
  (func (export "_start")
    ;; oflags DIRECTORY
    (if (call $path_open (i32.const 4) (i32.const 0) (i32.const 16) (i32.const 3)
          (i32.const 2) (i64.const 0) (i64.const 0) (i32.const 0) (i32.const 0))
      (then (call $proc_exit (i32.const 100))))
    (if (call $fd_renumber (i32.const 4) (i32.load (i32.const 0)))
      (then (call $proc_exit (i32.const 101))))
    ;; oflags TRUNC, rights FD_WRITE
    (call $proc_exit (call $path_open (i32.load (i32.const 0)) (i32.const 0) (i32.const 32)
      (i32.const 1) (i32.const 8) (i64.const 64) (i64.const 0) (i32.const 0) (i32.const 0)))))"#;
        let workspace_dir = new_tmp_dir!();
        let sandbox_dir = new_tmp_dir!();
        fs::write(
            workspace_dir.join("probe.wasm"),
            wat::parse_str(wat).unwrap(),
        )
        .unwrap();
        let input = format!("{OUT_DIR}/x");
        let output = format!("{OUT_DIR}/sub/x");
        let original = workspace_dir.join_and_write_file("original", "ORIGINAL");
        fs::hard_link(&original, sandbox_dir.join_and_create_parent(&input)).unwrap();
        sandbox_dir.join_and_create_parent(&output);
        // preopens: fd 3 = workspace dir (for "original"), fd 4 = sandbox OUT_DIR (for writing)
        let executor = executor(
            "probe.wasm".into(), // relative to workspace_dir
            vec![],
            &["original", &input],
            &[&output],
        );
        let result = executor
            .exec(workspace_dir.dir(), &sandbox_dir.dir().into())
            .await;
        println!("{result:?}");
        assert_eq!(fs::read_to_string(&original).unwrap(), "ORIGINAL");
        assert_eq!(result.exit_code, Some(2), "expected ERRNO_ACCES");
        assert!(
            result
                .error
                .unwrap()
                .contains("write razel-out/x: not declared as output")
        );
    }
}
