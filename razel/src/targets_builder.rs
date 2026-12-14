use crate::types::{
    CommandTarget, ExecutableType, File, FileId, RazelJson, RazelJsonCommand, RazelJsonHandler,
    RazelJsonTask, Tag, Target, TargetId, TargetKind, Task, TaskTarget,
};
use crate::{config, normalize_path, replace_path_in_args};
use anyhow::{Context, Result, anyhow, bail};
use clap::Parser;
use itertools::{Itertools, chain};
use std::collections::{HashMap, HashSet};
use std::ffi::OsStr;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::{env, fs};
use tracing::debug;

mod filter;

pub struct TargetsBuilder {
    /// current working directory
    pub current_dir: PathBuf,
    /// absolute directory to make paths of files relative to: current_dir,
    /// or the directory of the razel.jsonl file to write when importing
    pub base_dir: PathBuf,
    /// absolute directory to resolve relative paths of files
    pub workspace_dir: PathBuf,
    /// directory of output files - relative to base_dir
    pub out_dir: PathBuf,
    pub targets: Vec<Target>,
    pub files: Vec<File>,
    /// maps paths relative to base_dir (without out_dir prefix) to FileId
    pub file_by_path: HashMap<PathBuf, FileId>,
    /// files pushed as output, also before their target is pushed, unlike `creator_for_file`
    output_files: HashSet<FileId>,
    pub creator_for_file: HashMap<FileId, TargetId>,
    pub target_by_name: HashMap<String, TargetId>,
    system_executable_by_name: HashMap<String, FileId>,
}

impl Default for TargetsBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl TargetsBuilder {
    pub fn new() -> Self {
        let current_dir = env::current_dir().unwrap();
        let base_dir = current_dir.clone();
        let workspace_dir = current_dir.clone();
        Self {
            current_dir,
            base_dir,
            workspace_dir,
            out_dir: PathBuf::from(config::OUT_DIR),
            targets: vec![],
            files: vec![],
            file_by_path: Default::default(),
            output_files: Default::default(),
            creator_for_file: Default::default(),
            target_by_name: Default::default(),
            system_executable_by_name: Default::default(),
        }
    }

    /// Makes paths of files relative to `dir` instead of current_dir.
    ///
    /// Used for importing, to write a razel.jsonl file into `dir`.
    /// Must be called before pushing targets.
    pub fn set_base_dir(&mut self, dir: &Path) {
        assert!(self.files.is_empty());
        self.base_dir = normalize_path(&self.current_dir.join(dir));
    }

    pub fn read_jsonl_file(&mut self, path: &Path) -> Result<()> {
        self.set_workspace_dir(path.parent().unwrap());
        let file = BufReader::new(
            fs::File::open(path).with_context(|| anyhow!("failed to open {path:?}"))?,
        );
        let mut len: usize = 0;
        for (line_number, line_result) in file.lines().enumerate() {
            let line = line_result?;
            let line_trimmed = line.trim();
            if line_trimmed.is_empty() || line_trimmed.starts_with("//") {
                continue;
            }
            let json: RazelJson = serde_json::from_str(line_trimmed).with_context(|| {
                format!(
                    "failed to parse {}:{}\n{}",
                    path.to_string_lossy(),
                    line_number + 1,
                    line_trimmed
                )
            })?;
            match json {
                RazelJson::Command(command) => self.push_json_command(command)?,
                RazelJson::Task(json) => self.push_json_task(json)?,
            };
            len += 1;
        }
        debug!("Added {len} commands from {path:?}");
        Ok(())
    }

    pub fn write_jsonl_file(&self, path: &Path) -> Result<()> {
        RazelJson::write(&self.targets, &self.files, &self.out_dir, path)
    }

    pub fn push_json_command(&mut self, command: RazelJsonCommand) -> Result<TargetId> {
        if self.target_by_name.contains_key(&command.name) {
            bail!("target already exists: {:?}", command.name);
        }
        let mut args = command.args;
        let executable_id = self.push_executable_file(&command.executable)?;
        let inputs = command
            .inputs
            .into_iter()
            .map(|mut x| self.push_input_file(&mut x, &mut args))
            .collect::<Result<Vec<_>>>()?;
        let mut outputs = command
            .outputs
            .into_iter()
            .map(|mut x| self.push_output_file(&mut x, &mut args))
            .collect::<Result<Vec<_>>>()?;
        let stdout_file = if let Some(path) = command.stdout {
            let file_id = self.push_output_file_with_relative_path(&path)?;
            outputs.push(file_id);
            Some(self.files[file_id].path.clone())
        } else {
            None
        };
        let stderr_file = if let Some(path) = command.stderr {
            let file_id = self.push_output_file_with_relative_path(&path)?;
            outputs.push(file_id);
            Some(self.files[file_id].path.clone())
        } else {
            None
        };
        let deps = command
            .deps
            .into_iter()
            .map(|x| {
                self.target_by_name
                    .get(&x)
                    .cloned()
                    .ok_or_else(|| anyhow!("no such target: {x:?}"))
            })
            .collect::<Result<Vec<_>>>()?;
        let command_target = CommandTarget {
            executable: self.executable_argv0(executable_id),
            args,
            env: command.env,
            stdout_file,
            stderr_file,
        };
        let target = Target {
            id: Default::default(),
            name: command.name,
            kind: if command_target.executable.ends_with(".wasm") {
                TargetKind::Wasi(command_target)
            } else {
                TargetKind::Command(command_target)
            },
            executables: vec![executable_id],
            inputs,
            outputs,
            deps,
            tags: command.tags,
            worker: command.worker,
        };
        self.push_target(target)
    }

    pub fn push_json_task(&mut self, json: RazelJsonTask) -> Result<TargetId> {
        let args = chain!(
            ["task".to_string(), json.task.clone()],
            json.args.into_iter()
        )
        .collect_vec();
        let task = TaskParser::try_parse_from(&args)?.task;
        self.push_task(json.name, args, task, json.tags)
    }

    pub fn push_task(
        &mut self,
        name: String,
        mut args: Vec<String>,
        mut task: Task,
        mut tags: Vec<Tag>,
    ) -> Result<TargetId> {
        if self.target_by_name.contains_key(&name) {
            bail!("target already exists: {name:?}");
        }
        let mut inputs = vec![];
        let mut outputs = vec![];
        macro_rules! input {
            ($arg:expr) => {{
                let id = self.push_input_file(&mut $arg, &mut args)?;
                inputs.push(id);
                id
            }};
        }
        macro_rules! output {
            ($arg:expr) => {{
                let id = self.push_output_file(&mut $arg, &mut args)?;
                outputs.push(id);
                id
            }};
        }
        match task {
            Task::CaptureRegex(ref mut t) => {
                input!(&mut t.input);
                output!(&mut t.output);
            }
            Task::CsvConcat(ref mut t) => {
                inputs.reserve(t.input.len());
                for x in t.input.iter_mut() {
                    input!(*x);
                }
                output!(&mut t.output);
            }
            Task::CsvFilter(ref mut t) => {
                input!(&mut t.input);
                output!(&mut t.output);
            }
            Task::WriteFile(ref mut t) => {
                output!(&mut t.file);
            }
            Task::DownloadFile(ref mut t) => {
                let file_id = output!(&mut t.output);
                if t.executable {
                    self.files[file_id].executable = Some(ExecutableType::ExecutableInWorkspace);
                }
            }
            Task::EnsureEqual(ref mut t) => {
                input!(&mut t.file1);
                input!(&mut t.file2);
            }
            Task::EnsureNotEqual(ref mut t) => {
                input!(&mut t.file1);
                input!(&mut t.file2);
            }
            Task::HttpRemoteExec(ref mut t) => {
                if t.file_names.len() != t.files.len() {
                    bail!("number of file names and files must be equal: {name:?}");
                }
                inputs.reserve(t.files.len());
                for x in t.files.iter_mut() {
                    input!(*x);
                }
            }
            Task::CmakeEnableApi(_)
            | Task::GitLfsPull(_)
            | Task::GitLfsPullCmakeDeps(_)
            | Task::GitLfsPullCtestDeps(_) => {
                tags.extend_from_slice(&[Tag::NoCache, Tag::NoSandbox]);
            }
        }
        let target = Target {
            id: Default::default(),
            name,
            kind: match task {
                Task::HttpRemoteExec(_) => {
                    TargetKind::HttpRemoteExecTask(TaskTarget { args, task })
                }
                _ => TargetKind::Task(TaskTarget { args, task }),
            },
            executables: vec![],
            inputs,
            outputs,
            deps: vec![],
            tags,
            worker: vec![],
        };
        self.push_target(target)
    }

    fn push_target(&mut self, mut target: Target) -> Result<TargetId> {
        Self::check_tags(&mut target)?;
        assert_eq!(target.id, 0);
        let id = self.targets.len();
        target.id = id;
        let old = self.target_by_name.insert(target.name.clone(), target.id);
        assert!(old.is_none());
        target.inputs = target.inputs.into_iter().sorted().dedup().collect();
        target.outputs = target.outputs.into_iter().sorted().dedup().collect();
        for output in target.outputs.iter().cloned() {
            let old = self.creator_for_file.insert(output, target.id);
            assert!(old.is_none());
        }
        self.targets.push(target);
        Ok(id)
    }

    pub fn check_tags(target: &mut Target) -> Result<()> {
        match &target.kind {
            TargetKind::Command(_) | TargetKind::Task(_) | TargetKind::HttpRemoteExecTask(_) => {
                if target.tags.contains(&Tag::NoSandbox) && !target.tags.contains(&Tag::NoCache) {
                    // executing a command without sandbox is not reliable, therefore don't cache it
                    debug!("push Tag::NoCache: {}", target.name);
                    target.tags.push(Tag::NoCache);
                }
            }
            TargetKind::Wasi(_) => {
                if target.tags.contains(&Tag::NoSandbox) {
                    bail!(
                        "Tag is not supported for WASI executor: {}",
                        serde_json::to_string(&Tag::NoSandbox).unwrap()
                    );
                }
            }
        }
        Ok(())
    }

    fn push_executable_file(&mut self, arg: &str) -> Result<FileId> {
        let path = Path::new(&arg);
        let Some(file_name) = path.file_name().and_then(|x| x.to_str()) else {
            bail!(format!("executable is not a valid filename: {arg:?}"));
        };
        // A bare name (no path component) is resolved by name: razel, or a system executable looked
        // up on PATH and deduped via system_executable_by_name. It deliberately bypasses
        // file_by_path so it neither hijacks nor is hijacked by a workspace binary of the same name.
        // Path references are deduped by the file_by_path lookup at the end of this function.
        // WASI modules are never looked up on PATH, a bare name is a file in the workspace.
        let (executable_type, abs_path) = if file_name == arg && !arg.ends_with(".wasm") {
            if arg == "razel" || arg == "razel.exe" {
                (ExecutableType::RazelExecutable, path.to_path_buf())
            } else {
                return self.push_system_executable(arg);
            }
        } else if path.iter().contains(&OsStr::new("..")) {
            let canonicalized = path
                .canonicalize()
                .with_context(|| format!("canonicalize {arg:?}"))?;
            if canonicalized.starts_with(&self.workspace_dir) {
                (ExecutableType::ExecutableInWorkspace, canonicalized)
            } else {
                (ExecutableType::ExecutableOutsideWorkspace, canonicalized)
            }
        } else if path.is_relative() {
            (
                ExecutableType::ExecutableInWorkspace,
                self.workspace_dir.join(path),
            )
        } else if path.starts_with(&self.workspace_dir) {
            (ExecutableType::ExecutableInWorkspace, path.into())
        } else {
            (ExecutableType::ExecutableOutsideWorkspace, path.into())
        };
        let (executable_type, path) = match executable_type {
            ExecutableType::ExecutableInWorkspace | ExecutableType::WasiModule => {
                match abs_path.strip_prefix(&self.base_dir) {
                    Ok(x) => (executable_type, x.into()),
                    // e.g. when importing into a sub dir: kept absolute like other files
                    Err(_) => (
                        ExecutableType::ExecutableOutsideWorkspace,
                        normalize_path(&abs_path),
                    ),
                }
            }
            ExecutableType::ExecutableOutsideWorkspace
            | ExecutableType::SystemExecutable
            | ExecutableType::RazelExecutable => (executable_type, abs_path),
        };
        if let Some(id) = self.file_by_path.get(&path) {
            return Ok(*id);
        }
        let id = self.files.len();
        self.files
            .push(File::new(id, path.clone(), Some(executable_type)));
        self.file_by_path.insert(path, id);
        Ok(id)
    }

    fn push_system_executable(&mut self, arg: &str) -> Result<FileId> {
        if let Some(id) = self.system_executable_by_name.get(arg) {
            return Ok(*id);
        }
        let id = self.files.len();
        self.files.push(File::new(
            id,
            PathBuf::from(arg),
            Some(ExecutableType::SystemExecutable),
        ));
        self.system_executable_by_name.insert(arg.to_string(), id);
        Ok(id)
    }

    /// Prefixes `./` if needed, to not resolve a file as system executable.
    ///
    /// This includes outputs of other targets, e.g. `tool` with an empty out_dir.
    fn executable_argv0(&self, executable_id: FileId) -> String {
        let file = &self.files[executable_id];
        let path = file.path.to_str().unwrap();
        let is_resolved_by_name = matches!(
            file.executable,
            Some(ExecutableType::SystemExecutable | ExecutableType::RazelExecutable)
        );
        if !is_resolved_by_name && file.path.components().count() == 1 {
            format!("./{path}")
        } else {
            path.into()
        }
    }

    fn push_input_file(&mut self, arg: &mut String, args: &mut [String]) -> Result<FileId> {
        let id = self.push_input_file_with_relative_path(arg)?;
        let file = &self.files[id];
        let path = file.path.to_str().unwrap().to_string();
        replace_path_in_args(args, arg, &path);
        *arg = path;
        Ok(file.id)
    }

    fn push_input_file_with_relative_path(&mut self, arg: &str) -> Result<FileId> {
        let path = self.rel_path(arg);
        Ok(self.push_file(path, None))
    }

    fn push_output_file(&mut self, arg: &mut String, args: &mut [String]) -> Result<FileId> {
        let id = self.push_output_file_with_relative_path(arg)?;
        let file = &self.files[id];
        if let Some(target_id) = self.creator_for_file.get(&id) {
            bail!(
                "File {:?} cannot be output of multiple targets, already output of {:?}",
                file.path,
                self.targets[*target_id].name
            );
        }
        let path = file.path.to_str().unwrap().to_string();
        replace_path_in_args(args, arg, &path);
        *arg = path;
        Ok(file.id)
    }

    fn push_output_file_with_relative_path(&mut self, arg: &str) -> Result<FileId> {
        let mut path = self.rel_path(arg);
        // accept paths with out_dir prefix, e.g. from a command line shown by razel
        if let Ok(x) = path.strip_prefix(&self.out_dir) {
            path = x.into();
        }
        if let Some(id) = self.file_by_path.get(&path) {
            if !self.output_files.contains(id) {
                bail!(
                    "File {:?} cannot be output, already input of another target",
                    path
                );
            }
            return Ok(*id);
        }
        let id = self.files.len();
        let path_with_out_dir = self.out_dir.join(&path);
        self.files.push(File::new(id, path_with_out_dir, None));
        let old = self.file_by_path.insert(path, id);
        assert!(old.is_none());
        self.output_files.insert(id);
        Ok(id)
    }

    fn push_file(&mut self, path: PathBuf, executable: Option<ExecutableType>) -> FileId {
        if let Some(id) = self.file_by_path.get(&path) {
            return *id;
        }
        let id = self.files.len();
        self.files.push(File::new(id, path.clone(), executable));
        let old = self.file_by_path.insert(path, id);
        assert!(old.is_none());
        id
    }

    /// Maps a path relative to workspace dir to a normalized path relative to base_dir.
    /// Paths outside of base_dir are kept absolute.
    fn rel_path(&self, arg: &str) -> PathBuf {
        let abs_path = normalize_path(&self.workspace_dir.join(arg));
        match abs_path.strip_prefix(&self.base_dir) {
            Ok(x) => x.into(),
            Err(_) => abs_path,
        }
    }
}

impl RazelJsonHandler for TargetsBuilder {
    /// Set the directory to resolve relative paths of input/output files
    ///
    /// Normalized to strip base_dir from paths of executables, which are not normalized.
    fn set_workspace_dir(&mut self, dir: &Path) {
        self.workspace_dir = normalize_path(&self.current_dir.join(dir));
    }

    fn push_json(&mut self, json: RazelJson) -> Result<TargetId> {
        match json {
            RazelJson::Command(command) => self.push_json_command(command),
            RazelJson::Task(json) => self.push_json_task(json),
        }
    }
}

impl File {
    fn new(id: FileId, path: PathBuf, executable: Option<ExecutableType>) -> Self {
        Self {
            id,
            path,
            digest: None,
            executable,
        }
    }
}

#[derive(Parser)]
struct TaskParser {
    #[clap(subcommand)]
    task: Task,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn task_parser() {
        let task = TaskParser::parse_from(["task", "write-file", "out.txt", "line1", "line2"]).task;
        match task {
            Task::WriteFile(t) => {
                assert_eq!(t.file, "out.txt");
                assert_eq!(t.lines, vec!["line1", "line2"]);
            }
            _ => panic!(),
        }
    }

    fn command(name: &str, executable: &str) -> RazelJsonCommand {
        RazelJsonCommand {
            name: name.to_string(),
            executable: executable.to_string(),
            args: vec![],
            env: Default::default(),
            inputs: vec![],
            outputs: vec![],
            stdout: None,
            stderr: None,
            deps: vec![],
            tags: vec![],
            worker: vec![],
        }
    }

    #[test]
    fn system_executable_vs_executable_in_workspace() {
        let mut b = TargetsBuilder::new();
        // bare name -> system executable, kept out of file_by_path
        let system = b.push_json_command(command("system", "diff")).unwrap();
        let system_file = b.targets[system].executables[0];
        assert_eq!(b.system_executable_by_name.get("diff"), Some(&system_file));
        assert_eq!(b.file_by_path.get(Path::new("diff")), None);

        // a `diff` binary in the workspace root (referenced with a path) is a distinct workspace
        // file - it does NOT resolve to the system tool defined above
        let local = b.push_json_command(command("local", "./diff")).unwrap();
        let local_file = b.targets[local].executables[0];
        assert_ne!(system_file, local_file);
        assert_eq!(
            b.files[system_file].executable,
            Some(ExecutableType::SystemExecutable)
        );
        assert_eq!(
            b.files[local_file].executable,
            Some(ExecutableType::ExecutableInWorkspace)
        );
        // the workspace binary owns the `diff` path mapping
        assert_eq!(b.file_by_path.get(Path::new("diff")), Some(&local_file));

        // another bare-name `diff` still dedups to the system tool by name - even though the
        // workspace binary now owns file_by_path["diff"], system lookup goes through
        // system_executable_by_name and is unaffected
        let system2 = b.push_json_command(command("system2", "diff")).unwrap();
        assert_eq!(b.targets[system2].executables[0], system_file);

        // both invoke `diff`, but via different mechanisms: the system tool stays a bare name so
        // `resolve_program` looks it up on PATH, while the workspace binary is `./diff` so it is
        // resolved relative to the sandbox cwd (where it is symlinked) instead of PATH
        let TargetKind::Command(system_cmd) = &b.targets[system].kind else {
            panic!()
        };
        let TargetKind::Command(local_cmd) = &b.targets[local].kind else {
            panic!()
        };
        assert_eq!(system_cmd.executable, "diff");
        assert_eq!(local_cmd.executable, "./diff");
    }

    #[test]
    fn input_file_paths_are_normalized() {
        let mut b = TargetsBuilder::new();
        let mut c = command("a", "diff");
        c.inputs = vec!["b/file".into(), "a/../b/file".into(), "./b/file".into()];
        let a = b.push_json_command(c).unwrap();
        let inputs = &b.targets[a].inputs;
        assert!(inputs.iter().all_equal());
        assert_eq!(b.files[inputs[0]].path, Path::new("b").join("file"));
    }

    #[test]
    fn output_file_paths_with_out_dir_prefix() {
        let mut b = TargetsBuilder::new();
        let mut c = command("a", "diff");
        c.outputs = vec!["file".into(), "razel-out/file2".into()];
        c.stdout = Some("razel-out/stdout".into());
        let a = b.push_json_command(c).unwrap();
        let paths = b.targets[a]
            .outputs
            .iter()
            .map(|x| b.files[*x].path.clone())
            .collect_vec();
        assert_eq!(
            paths,
            ["file", "file2", "stdout"].map(|x| b.out_dir.join(x))
        );
    }

    /// razel.jsonl files written by older razel versions list stdout/stderr also in outputs
    #[test]
    fn stdout_stderr_also_in_outputs() {
        let mut b = TargetsBuilder::new();
        let mut c = command("a", "diff");
        c.outputs = vec!["file".into(), "stdout".into(), "stderr".into()];
        c.stdout = Some("stdout".into());
        c.stderr = Some("stderr".into());
        let a = b.push_json_command(c).unwrap();
        // deduped by push_target()
        assert_eq!(b.targets[a].outputs.len(), 3);
    }

    /// Single target: output paths are kept as given, also with out_dir prefix
    #[test]
    fn output_file_paths_with_empty_out_dir() {
        let mut b = TargetsBuilder::new();
        b.out_dir = PathBuf::new();
        let mut c = command("a", "diff");
        c.outputs = vec!["file".into(), "sub/file2".into(), "razel-out/file3".into()];
        c.stdout = Some("stdout".into());
        let a = b.push_json_command(c).unwrap();
        let paths = b.targets[a]
            .outputs
            .iter()
            .map(|x| b.files[*x].path.clone())
            .collect_vec();
        assert_eq!(
            paths,
            [
                PathBuf::from("file"),
                Path::new("sub").join("file2"),
                Path::new("razel-out").join("file3"),
                PathBuf::from("stdout"),
            ]
        );
    }

    #[test]
    fn input_and_output_at_same_path() {
        for out_dir in [PathBuf::from(config::OUT_DIR), PathBuf::new()] {
            // same target
            let mut b = TargetsBuilder::new();
            b.out_dir = out_dir.clone();
            let mut c = command("a", "diff");
            c.inputs = vec!["file".into()];
            c.outputs = vec!["file".into()];
            assert!(b.push_json_command(c).is_err(), "{out_dir:?}");
            // input of another target
            let mut b = TargetsBuilder::new();
            b.out_dir = out_dir.clone();
            let mut c = command("a", "diff");
            c.inputs = vec!["file".into()];
            b.push_json_command(c).unwrap();
            let mut c = command("b", "diff");
            c.stdout = Some("file".into());
            assert!(b.push_json_command(c).is_err(), "{out_dir:?}");
            // output of another target can be used as input
            let mut b = TargetsBuilder::new();
            b.out_dir = out_dir.clone();
            let mut c = command("a", "diff");
            c.outputs = vec!["file".into()];
            let a = b.push_json_command(c).unwrap();
            let mut c = command("b", "diff");
            c.inputs = vec!["file".into()];
            let b_id = b.push_json_command(c).unwrap();
            assert_eq!(b.targets[a].outputs, b.targets[b_id].inputs, "{out_dir:?}");
        }
    }

    /// Executables created by other targets must keep their dependency through razel.jsonl
    #[cfg(feature = "full")]
    #[test]
    fn write_jsonl_file_executable_created_by_other_target() {
        let dir = crate::new_tmp_dir!();
        let razel_jsonl = dir.join("razel.jsonl");
        for out_dir in [PathBuf::from(config::OUT_DIR), PathBuf::new()] {
            let mut b = TargetsBuilder::new();
            b.out_dir = out_dir.clone();
            for (name, output) in [("create_wasm", "dir/module.wasm"), ("create_exe", "tool")] {
                let mut c = command(name, "diff");
                c.outputs = vec![output.into()];
                b.push_json_command(c).unwrap();
            }
            b.push_json_command(command("use_wasm", "dir/module.wasm"))
                .unwrap();
            b.push_json_command(command("use_exe", "./tool")).unwrap();
            b.write_jsonl_file(&razel_jsonl).unwrap();
            let executables = fs::read_to_string(&razel_jsonl)
                .unwrap()
                .lines()
                .map(|x| match serde_json::from_str(x).unwrap() {
                    RazelJson::Command(c) => c.executable,
                    RazelJson::Task(_) => panic!(),
                })
                .collect_vec();
            // paths are written with native separators, like inputs/outputs
            let wasm = Path::new("dir").join("module.wasm");
            assert_eq!(
                executables,
                ["diff", "diff", wasm.to_str().unwrap(), "./tool"],
                "{out_dir:?}"
            );

            let mut b = TargetsBuilder::new();
            b.out_dir = out_dir.clone();
            RazelJson::read(razel_jsonl.to_str().unwrap(), &mut b).unwrap();
            for (creator, user) in [("create_wasm", "use_wasm"), ("create_exe", "use_exe")] {
                let output = b.targets[b.target_by_name[creator]].outputs[0];
                let executables = &b.targets[b.target_by_name[user]].executables;
                assert_eq!(executables, &[output], "{out_dir:?} {user}");
            }
        }
    }

    #[test]
    fn file_paths_outside_cwd_are_kept_absolute() {
        let b = TargetsBuilder::new();
        let exp = b.current_dir.parent().unwrap().join("file");
        assert_eq!(b.rel_path("../file"), exp);
        assert_eq!(b.rel_path(exp.to_str().unwrap()), exp);
    }
}
