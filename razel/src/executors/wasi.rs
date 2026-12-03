use crate::SandboxDir;
use crate::executors::wasi_ctx::{AccessRules, GuardedWasiCtx};
use crate::executors::{ExecutionResult, ExecutionStatus};
use crate::normalize_relative_path;
use crate::types::{CommandTarget, File, Target};
use anyhow::{Context, Result, anyhow, bail};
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

/// WASI filesystem, only the sandbox dir is opened, never the workspace:
/// - all inputs are hardlinked into the sandbox dir by `WasiSandbox`, this also resolves symlinks
///   into the cache, which WASI does not follow
/// - parent dirs of outputs: preopen from the sandbox dir for writing
/// - other parent dirs of inputs: preopen from the sandbox dir for reading
/// - `GuardedWasiCtx` restricts access to the declared inputs and outputs, this also protects
///   hardlinked inputs in a dir preopened for writing
///
/// A preopen maps one guest dir to one host dir, therefore inputs cannot be read from the
/// workspace: with an input and an output in the same dir, it would have to be both. This is
/// needed for a single target (`razel command`, `razel task`), whose outputs have no `razel-out`
/// prefix, e.g. `-i in.txt -o out.txt` needs guest dir `.` for reading and writing.
/// A sandbox is mandatory, the `no-sandbox` tag is rejected for WASI targets.
pub struct WasiExecutor {
    state: SharedWasiExecutorState,
    command: CommandTarget,
    /// parent dirs of inputs which are not in `write_dirs`, relative to the workspace
    read_dirs: Vec<PathBuf>,
    /// parent dirs of outputs written by the module, relative to the workspace
    write_dirs: Vec<PathBuf>,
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
        let write_dirs = parent_dirs(&outputs);
        let read_dirs = parent_dirs(&inputs)
            .into_iter()
            .filter(|x| !write_dirs.contains(x))
            .collect();
        Self {
            state,
            command: command.clone(),
            read_dirs,
            write_dirs,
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
        self.wasi_exec(module, sandbox_dir)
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
        sandbox_dir: &SandboxDir,
    ) -> Result<ExecutionResult> {
        let (ctx, preopens, stdout, stderr) = self
            .create_wasi_ctx(sandbox_dir)
            .with_context(|| format!("sandbox_dir: {sandbox_dir:?}"))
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
        sandbox_dir: &SandboxDir,
    ) -> Result<(WasiP1Ctx, Vec<String>, MemoryOutputPipe, MemoryOutputPipe)> {
        // without sandbox dir, the dirs would be opened from the current dir
        let Some(sandbox_dir) = &sandbox_dir.dir else {
            bail!("WASI executor requires a sandbox dir");
        };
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
        for dir in &self.read_dirs {
            let guest_dir = guest_dir(dir)?;
            preopen_dir_for_read(&mut builder, &sandbox_dir.join(dir), &guest_dir)?;
            preopens.push(guest_dir);
        }
        for dir in &self.write_dirs {
            let guest_dir = guest_dir(dir)?;
            preopen_dir_for_write(&mut builder, &sandbox_dir.join(dir), &guest_dir)?;
            preopens.push(guest_dir);
        }
        let ctx = builder.build_p1();
        Ok((ctx, preopens, stdout, stderr))
    }
}

/// Unique parent dirs of `paths` in order of appearance, `.` for paths without parent
fn parent_dirs(paths: &[PathBuf]) -> Vec<PathBuf> {
    paths
        .iter()
        .map(|x| match x.parent() {
            Some(dir) if !dir.as_os_str().is_empty() => dir.to_path_buf(),
            _ => PathBuf::from("."),
        })
        .unique()
        .collect()
}

/// Guest path of a preopened dir. Must not leave the sandbox dir, because it is joined to it.
fn guest_dir(dir: &Path) -> Result<String> {
    if normalize_relative_path(dir).is_none() {
        bail!("WASI dir must be relative and within the workspace: {dir:?}");
    }
    let dir = dir
        .to_str()
        .with_context(|| format!("WASI dir is not valid UTF-8: {dir:?}"))?;
    Ok(wasi_path(dir))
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
    use crate::config::OUT_DIR;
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
        assert!(executor.write_dirs.is_empty());
        assert!(!executor.access_rules.allows_write(Path::new(&stdout)));
        // without redirect, the same file is a regular output
        let executor = executor_for_command(command(None), &[], &[&stdout, &stderr, &output]);
        assert_eq!(executor.write_dirs, [PathBuf::from(OUT_DIR)]);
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
        let src = sandbox_dir.join_and_write_file(SRC_PATH, SOURCE_CONTENTS);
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
        sandbox_dir.join_and_write_file(SRC_PATH, SOURCE_CONTENTS);
        sandbox_dir.join_and_write_file("undeclared", SOURCE_CONTENTS);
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

    /// Inputs and outputs with and without OUT_DIR prefix, in the same or in different dirs.
    /// Writing the output must fail if it is not declared.
    #[tokio::test]
    async fn cp_input_output() {
        let state = SharedWasiExecutorState::new();
        let in_files = [
            SRC_PATH.to_string(),
            format!("sub/{SRC_PATH}"),
            format!("{OUT_DIR}/{SRC_PATH}"),
            format!("{OUT_DIR}/sub/{SRC_PATH}"),
        ];
        let out_files = [
            DST_PATH.to_string(),
            format!("sub/{DST_PATH}"),
            format!("{OUT_DIR}/{DST_PATH}"),
            format!("{OUT_DIR}/sub/{DST_PATH}"),
        ];
        for in_file in &in_files {
            for out_file in &out_files {
                for declare_output in [true, false] {
                    test_cp_input_output(&state, in_file, out_file, declare_output).await;
                }
            }
        }
    }

    async fn test_cp_input_output(
        state: &SharedWasiExecutorState,
        in_file: &str,
        out_file: &str,
        declare_output: bool,
    ) {
        let case = format!("in: {in_file}, out: {out_file}, declare_output: {declare_output}");
        let workspace_dir = new_tmp_dir!();
        let sandbox_dir = new_tmp_dir!();
        let src = sandbox_dir.join_and_write_file(in_file, SOURCE_CONTENTS);
        let dst = sandbox_dir.join_and_create_parent(out_file);
        let outputs = if declare_output {
            vec![out_file]
        } else {
            vec![]
        };
        let mut executor = cp_executor(vec![in_file.into(), out_file.into()], &[in_file], &outputs);
        executor.state = state.clone();
        let result = executor
            .exec(workspace_dir.dir(), &sandbox_dir.dir().into())
            .await;
        if declare_output {
            assert!(result.success(), "{case}: {result:?}");
            assert_eq!(fs::read_to_string(&dst).unwrap(), SOURCE_CONTENTS, "{case}");
        } else {
            assert!(!result.success(), "{case}: {result:?}");
            assert!(
                stderr(&result).contains("error opening output file"),
                "{case}: {}",
                stderr(&result)
            );
            assert!(!dst.exists(), "{case}");
        }
        assert_eq!(fs::read_to_string(&src).unwrap(), SOURCE_CONTENTS, "{case}");
        assert!(
            fs::read_dir(workspace_dir.dir()).unwrap().next().is_none(),
            "{case}"
        );
    }

    /// Only the sandbox dir is opened: a declared input which exists only in the workspace,
    /// e.g. because it was not linked into the sandbox, is not readable.
    #[tokio::test]
    async fn workspace_is_not_opened() {
        let workspace_dir = new_tmp_dir!();
        let sandbox_dir = new_tmp_dir!();
        let in_file = ".git/config";
        let out_file = format!("{OUT_DIR}/{DST_PATH}");
        workspace_dir.join_and_write_file(in_file, SOURCE_CONTENTS);
        sandbox_dir.join_and_create_parent(in_file);
        let dst = sandbox_dir.join_and_create_parent(&out_file);
        let executor = cp_executor(
            vec![in_file.into(), out_file.clone()],
            &[in_file],
            &[&out_file],
        );
        let result = executor
            .exec(workspace_dir.dir(), &sandbox_dir.dir().into())
            .await;
        println!("{result:?}");
        assert!(!result.success());
        assert!(stderr(&result).contains("error opening input file"));
        // declared input, so no denial
        assert_eq!(result.error, None);
        assert!(!dst.exists());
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
        let out_file = DST_PATH; // writing outside the declared output dir should fail
        sandbox_dir.join_and_write_file(SRC_PATH, SOURCE_CONTENTS);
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
        assert!(!sandbox_dir.join(out_file).exists());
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
        sandbox_dir.join_and_write_file(SRC_PATH, SOURCE_CONTENTS);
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
    /// 1. open dir `razel-out/sub` relative to fd 3 (`razel-out` preopen) -> fd 5
    /// 2. move fd 3 onto fd 5, which is now `razel-out`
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
    (if (call $path_open (i32.const 3) (i32.const 0) (i32.const 16) (i32.const 3)
          (i32.const 2) (i64.const 0) (i64.const 0) (i32.const 0) (i32.const 0))
      (then (call $proc_exit (i32.const 100))))
    (if (call $fd_renumber (i32.const 3) (i32.load (i32.const 0)))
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
        // makes `razel-out` a write dir, although it contains the input
        let other_output = format!("{OUT_DIR}/y");
        let original = workspace_dir.join_and_write_file("original", "ORIGINAL");
        fs::hard_link(&original, sandbox_dir.join_and_create_parent(&input)).unwrap();
        sandbox_dir.join_and_create_parent(&output);
        // preopens: fd 3 = `razel-out`, fd 4 = `razel-out/sub`, both for writing
        let executor = executor(
            "probe.wasm".into(), // relative to workspace_dir
            vec![],
            &[&input],
            &[&other_output, &output],
        );
        assert!(executor.read_dirs.is_empty());
        assert_eq!(
            executor.write_dirs,
            [PathBuf::from(OUT_DIR), Path::new(OUT_DIR).join("sub")]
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
