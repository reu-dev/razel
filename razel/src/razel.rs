use crate::bazel_remote_exec::BazelDigest;
use crate::cache::{BlobDigest, Cache, MessageDigest};
use crate::cli::HttpRemoteExecConfig;
use crate::executors::{
    CommandExecutor, ExecutionResult, ExecutionStatus, Executor, HttpRemoteExecState,
    HttpRemoteExecutor, SharedWasiExecutorState, TaskExecutor, WasiExecutor,
};
use crate::metadata::{LogFile, LogWriter, Measurements, Profile, ReportWriter};
use crate::targets_builder::TargetsBuilder;
use crate::tui::TUI;
use crate::types::{
    CommandTarget, DependencyGraph, Digest, ExecutableType, File, FileId, RazelJson,
    RazelJsonCommand, RazelJsonHandler, Tag, Target, TargetId, TargetKind, Task, TaskTarget,
};
use crate::{
    BoxedSandbox, CGroup, GITIGNORE_FILENAME, Scheduler, TmpDirSandbox, WasiSandbox,
    bazel_remote_exec, config, create_cgroup, exec_action_with_sandbox,
    exec_action_without_sandbox, get_execution_result_from_cache, is_file_executable,
    select_cache_dir, select_sandbox_dir, write_gitignore,
};
use anyhow::{Context, Result, anyhow, bail};
use itertools::{Itertools, chain};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};
use std::{env, fs};
use tokio::sync::mpsc;
use tokio::sync::mpsc::{Sender, UnboundedSender};
use tracing::{debug, warn};
use url::Url;

#[derive(Debug, PartialEq, Eq)]
pub enum ScheduleState {
    New,
    /// Target is filtered out
    Excluded,
    /// Target can not yet be executed because dependencies are still missing
    Waiting,
    /// Target is ready for being executed
    Ready,
    /// Target execution finished successfully
    Succeeded,
    /// Target execution failed
    Failed,
    /// Target could not be started because it depends on a failed condition
    Skipped,
}

#[derive(Debug, Default)]
pub struct SchedulerStats {
    pub exec: SchedulerExecStats,
    pub cache_hits: usize,
    pub preparation_duration: Duration,
    pub execution_duration: Duration,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
pub struct SchedulerExecStats {
    pub succeeded: usize,
    pub failed: usize,
    pub skipped: usize,
    pub not_run: usize,
}

impl SchedulerExecStats {
    pub fn finished_successfully(&self) -> bool {
        self.failed == 0 && self.not_run == 0
    }
}

pub type ExecutionResultChannel = (TargetId, ExecutionResult, Vec<File>);

#[derive(Clone, Default)]
pub struct RemoteExecArgs {
    pub urls: Vec<Url>,
    pub token: String,
    pub project: Option<String>,
    pub junit_classname: Option<String>,
}

pub struct Razel {
    pub read_cache: bool,
    /// Run a single target, e.g. to rerun a target of a previous build without affecting it
    pub single_target: bool,
    worker_threads: usize,
    /// current working directory, read-only, used to execute commands
    current_dir: PathBuf,
    /// directory of output files - relative to current_dir
    out_dir: PathBuf,
    cache: Option<Cache>,
    /// directory to use as PWD for executing commands
    ///
    /// Should be but on same device as local cache dir to quickly move outfile file to cache.
    /// Ideally outside the workspace dir to help IDE indexer.
    sandbox_dir: Option<PathBuf>,
    pub targets_builder: Option<TargetsBuilder>,
    dep_graph: DependencyGraph,
    /// maps paths relative to current_dir (without out_dir prefix) to FileId
    file_by_path: HashMap<PathBuf, FileId>,
    remote_exec: bool,
    /// single Linux cgroup for all commands to trigger OOM killer
    cgroup: Option<CGroup>,
    http_remote_exec_state: HttpRemoteExecState,
    wasi_state: SharedWasiExecutorState,
    scheduler: Scheduler,
    running_remotely: usize,
    succeeded: Vec<TargetId>,
    failed: Vec<TargetId>,
    cache_hits: usize,
    tui: TUI,
    tui_dirty: bool,
    measurements: Measurements,
    profile: Profile,
    log_writers: Vec<Box<dyn LogWriter>>,
}

impl Razel {
    pub fn new() -> Razel {
        let worker_threads = std::thread::available_parallelism().unwrap().into();
        assert!(worker_threads > 0);
        let current_dir = env::current_dir().unwrap();
        let out_dir = PathBuf::from(config::OUT_DIR);
        let targets_builder = TargetsBuilder::new();
        Razel {
            read_cache: true,
            single_target: false,
            worker_threads,
            current_dir,
            out_dir,
            cache: None,
            sandbox_dir: None,
            targets_builder: Some(targets_builder),
            dep_graph: Default::default(),
            file_by_path: Default::default(),
            remote_exec: false,
            cgroup: None,
            http_remote_exec_state: Default::default(),
            wasi_state: SharedWasiExecutorState::new(),
            scheduler: Scheduler::new(worker_threads),
            running_remotely: 0,
            succeeded: vec![],
            failed: vec![],
            cache_hits: 0,
            tui: TUI::new(),
            tui_dirty: false,
            measurements: Measurements::new(),
            profile: Profile::new(),
            log_writers: vec![],
        }
    }

    /// Run a single target and write its outputs to the paths as given, without `razel-out/` prefix.
    pub fn set_single_target(&mut self) {
        let builder = self.targets_builder.as_mut().unwrap();
        assert!(builder.targets.is_empty());
        self.single_target = true;
        self.out_dir = PathBuf::new();
        builder.out_dir = PathBuf::new();
    }

    pub fn add_log_writer(&mut self, writer: Box<dyn LogWriter>) {
        self.log_writers.push(writer);
    }

    /// Remove the binary directory
    pub fn clean(&self) {
        if self.out_dir.as_os_str().is_empty() {
            return;
        }
        fs::remove_dir_all(&self.out_dir).ok();
    }

    pub fn set_http_remote_exec_config(&mut self, config: &HttpRemoteExecConfig) {
        let state = HttpRemoteExecState::new(config);
        self.http_remote_exec_state = state.clone();
        self.scheduler.set_http_remote_exec_config(state);
    }

    pub fn push_json_command(&mut self, json: RazelJsonCommand) -> Result<TargetId> {
        self.targets_builder
            .as_mut()
            .unwrap()
            .push_json_command(json)
    }

    pub fn push_task(
        &mut self,
        name: String,
        args: Vec<String>,
        task: Task,
        tags: Vec<Tag>,
    ) -> Result<TargetId> {
        self.targets_builder
            .as_mut()
            .unwrap()
            .push_task(name, args, task, tags)
    }

    #[doc(hidden)]
    pub fn add_tag_for_command(&mut self, name: &str, tag: Tag) {
        let builder = &mut self.targets_builder.as_mut().unwrap();
        let target = &mut builder.targets[builder.target_by_name[name]];
        target.tags.push(tag);
        TargetsBuilder::check_tags(target).unwrap();
    }

    pub fn list_targets(&mut self) {
        self.create_dependency_graph();
        while let Some(id) = self.dep_graph.ready.first().cloned() {
            let target = &self.dep_graph.targets[id];
            println!("# {}", target.name);
            println!(
                "{}",
                self.tui.format_command_line(
                    &target.command_line_with_redirects(&self.dep_graph.files)
                )
            );
            self.dep_graph.set_succeeded(id);
        }
        assert!(self.dep_graph.ready.is_empty());
        assert!(self.dep_graph.waiting.is_empty());
    }

    pub fn show_info(&self, cache_dir: Option<PathBuf>) -> Result<()> {
        let builder = self.targets_builder.as_ref().unwrap();
        let output_directory = self.current_dir.join(&self.out_dir);
        println!("current dir:       {:?}", self.current_dir);
        println!("workspace dir:     {:?}", builder.workspace_dir);
        println!("output directory:  {output_directory:?}");
        let cache_dir = match cache_dir {
            Some(x) => x,
            _ => select_cache_dir(&builder.workspace_dir)?,
        };
        println!("cache directory:   {cache_dir:?}");
        println!("sandbox directory: {:?}", select_sandbox_dir(&cache_dir)?);
        println!("worker threads:    {}", self.worker_threads);
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn run(
        &mut self,
        keep_going: bool,
        verbose: bool,
        group_by_tag: &str,
        cache_dir: Option<PathBuf>,
        remote_cache: Vec<String>,
        remote_cache_threshold: Option<u32>,
        remote_exec_args: RemoteExecArgs,
    ) -> Result<SchedulerStats> {
        if self.targets_builder.as_ref().unwrap().targets.is_empty() {
            bail!("No targets added");
        }
        if !self.single_target {
            let metadata_dir = self.out_dir.join("razel-metadata");
            self.add_log_writer(Box::new(LogFile::new(metadata_dir.join("log.json"))));
            self.add_log_writer(Box::new(ReportWriter::new(
                metadata_dir.join("report.json"),
                group_by_tag,
            )));
        }
        self.tui.verbose = verbose;
        if !remote_exec_args.urls.is_empty() {
            self.remote_exec = true;
            self.run_remotely(keep_going, cache_dir, remote_exec_args)
                .await
        } else {
            self.run_locally(keep_going, cache_dir, remote_cache, remote_cache_threshold)
                .await
        }
    }

    #[cfg(not(feature = "remote_exec"))]
    async fn run_remotely(
        &mut self,
        _keep_going: bool,
        _cache_dir: Option<PathBuf>,
        _remote_exec_args: RemoteExecArgs,
    ) -> Result<SchedulerStats> {
        bail!("remote exec feature not enabled");
    }

    async fn run_locally(
        &mut self,
        keep_going: bool,
        cache_dir: Option<PathBuf>,
        remote_cache: Vec<String>,
        remote_cache_threshold: Option<u32>,
    ) -> Result<SchedulerStats> {
        let preparation_start = Instant::now();
        self.prepare_run_locally(cache_dir, remote_cache, remote_cache_threshold)
            .await?;
        let (tx, mut rx) = mpsc::unbounded_channel();
        let mut interval = tokio::time::interval(self.tui.get_update_interval());
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let execution_start = Instant::now();
        self.start_ready_targets(&tx);
        let mut start_more = true;
        while self.scheduler.running() != 0 {
            tokio::select! {
                Some((id, execution_result, output_files)) = rx.recv() => {
                    self.on_command_finished_locally(id, &execution_result, output_files);
                    if execution_result.status == ExecutionStatus::SystemError
                        || (!self.failed.is_empty() && !keep_going)
                    {
                        start_more = false;
                    }
                    if start_more {
                        self.start_ready_targets(&tx);
                    }
                },
                _ = interval.tick() => self.update_status(),
            }
        }
        self.remove_outputs_of_not_run_actions_from_out_dir();
        TmpDirSandbox::cleanup(self.sandbox_dir.as_ref().unwrap());
        self.push_logs_for_not_started_targets();
        let stats = SchedulerStats {
            exec: SchedulerExecStats {
                succeeded: self.succeeded.len(),
                failed: self.failed.len(),
                skipped: self.dep_graph.skipped.len(),
                not_run: self.dep_graph.waiting.len() + self.scheduler.ready(),
            },
            cache_hits: self.cache_hits,
            preparation_duration: execution_start.duration_since(preparation_start),
            execution_duration: execution_start.elapsed(),
        };
        if !self.single_target {
            self.tui.finished(&stats);
        }
        self.write_metadata().context("Failed to write metadata")?;
        Ok(stats)
    }

    async fn prepare_run_locally(
        &mut self,
        cache_dir: Option<PathBuf>,
        remote_cache: Vec<String>,
        remote_cache_threshold: Option<u32>,
    ) -> Result<()> {
        let builder = self.targets_builder.as_ref().unwrap();
        let output_directory = self.current_dir.join(&self.out_dir);
        debug!("current dir:       {:?}", self.current_dir);
        debug!("workspace dir:     {:?}", builder.workspace_dir);
        debug!("output directory:  {output_directory:?}");
        let cache_dir = match cache_dir {
            Some(x) => x,
            _ => select_cache_dir(&builder.workspace_dir)?,
        };
        debug!("cache directory:   {cache_dir:?}");
        let sandbox_dir = select_sandbox_dir(&cache_dir)?;
        let mut cache = Cache::new(
            cache_dir,
            PathBuf::new(), // output file paths contain razel-out prefix
        )?;
        debug!("sandbox directory: {sandbox_dir:?}");
        debug!("worker threads:    {}", self.worker_threads);
        cache
            .connect_remote_cache(&remote_cache, remote_cache_threshold)
            .await?;
        TmpDirSandbox::cleanup(&sandbox_dir);
        self.cache = Some(cache);
        self.sandbox_dir = Some(sandbox_dir);
        match create_cgroup() {
            Ok(x) => self.cgroup = x,
            Err(e) => debug!("create_cgroup(): {e}"),
        };
        self.create_dependency_graph();
        for target in self
            .dep_graph
            .ready
            .iter()
            .map(|id| &self.dep_graph.targets[*id])
        {
            self.scheduler.push_ready(target);
        }
        self.remove_unknown_or_excluded_files_from_out_dir(&self.out_dir)
            .ok();
        self.digest_input_files().await?;
        self.create_output_dirs()?;
        Ok(())
    }

    fn create_dependency_graph(&mut self) {
        assert!(self.dep_graph.targets.is_empty());
        let mut builder = self.targets_builder.take().unwrap();
        assert_eq!(builder.current_dir, self.current_dir);
        assert_eq!(builder.out_dir, self.out_dir);
        self.file_by_path = std::mem::take(&mut builder.file_by_path);
        self.dep_graph = DependencyGraph::from_builder(builder);
    }

    fn remove_unknown_or_excluded_files_from_out_dir(&self, dir: &Path) -> Result<()> {
        if self.single_target {
            return Ok(());
        }
        assert!(!self.out_dir.as_os_str().is_empty());
        for entry in fs::read_dir(dir)? {
            if let Ok(path) = entry.map(|x| x.path()) {
                if path.is_dir() {
                    // TODO remove whole dir if not known
                    self.remove_unknown_or_excluded_files_from_out_dir(&path)
                        .ok();
                } else {
                    let path_wo_prefix = path.strip_prefix(&self.out_dir).unwrap();
                    if !self.file_by_path.contains_key(path_wo_prefix)
                        && path_wo_prefix.to_string_lossy() != GITIGNORE_FILENAME
                    {
                        fs::remove_file(path).ok();
                    }
                }
            }
        }
        Ok(())
    }

    fn remove_outputs_of_not_run_actions_from_out_dir(&self) {
        if self.single_target {
            // outputs are in the workspace, don't remove files of the user
            return;
        }
        for target_id in self
            .dep_graph
            .waiting
            .iter()
            .chain(self.scheduler.ready_ids().iter())
        {
            for file_id in &self.dep_graph.targets[*target_id].outputs {
                fs::remove_file(&self.dep_graph.files[*file_id].path).ok();
            }
        }
    }

    async fn digest_input_files(&mut self) -> Result<()> {
        let concurrent = self.worker_threads;
        let (tx, mut rx) = mpsc::channel(concurrent);
        let mut tx_option = Some(tx);
        let mut next_file_id = 0;
        for _ in 0..concurrent {
            self.spawn_digest_input_file(&mut next_file_id, &mut tx_option);
        }
        let mut missing_files = 0;
        while let Some((id, result)) = rx.recv().await {
            match result {
                Ok((digest, is_executable)) => {
                    let file = &mut self.dep_graph.files[id];
                    file.digest = Some(digest);
                    if is_executable && file.executable.is_none() {
                        // e.g. shared lib
                        self.dep_graph.files[id].executable =
                            Some(ExecutableType::ExecutableInWorkspace);
                    }
                }
                Err(x) => {
                    warn!("{x}");
                    missing_files += 1;
                }
            };
            self.spawn_digest_input_file(&mut next_file_id, &mut tx_option);
        }
        if missing_files != 0 {
            bail!("{missing_files} input files not found!");
        }
        Ok(())
    }

    #[allow(clippy::type_complexity)]
    fn spawn_digest_input_file(
        &self,
        next_id: &mut FileId,
        tx_option: &mut Option<Sender<(FileId, Result<(BlobDigest, bool)>)>>,
    ) {
        if tx_option.is_none() {
            return;
        }
        loop {
            let id = *next_id;
            *next_id += 1;
            let Some(file) = self.dep_graph.files.get(id) else {
                break;
            };
            if file.executable == Some(ExecutableType::SystemExecutable) {
                continue;
            }
            if !self.dep_graph.creator_for_file.contains_key(&file.id) {
                let id = file.id;
                let path = file.path.clone();
                let tx = tx_option.clone().unwrap();
                tokio::spawn(async move {
                    let result = async {
                        let file = tokio::fs::File::open(&path)
                            .await
                            .map_err(|e| anyhow!("open({path:?}): {e}"))?;
                        let is_executable = is_file_executable(&file)
                            .await
                            .map_err(|e| anyhow!("is_file_executable({path:?}): {e}"))?;
                        let digest = Digest::for_file(file)
                            .await
                            .map_err(|e| anyhow!("Digest::for_file({path:?}): {e}"))?;
                        Ok((digest, is_executable))
                    }
                    .await;
                    tx.send((id, result)).await.ok();
                });
                return;
            }
        }
        tx_option.take();
    }

    fn create_output_dirs(&self) -> Result<()> {
        let dirs = self
            .dep_graph
            .targets
            .iter()
            .flat_map(|x| &x.outputs)
            .map(|x| self.dep_graph.files[*x].path.parent().unwrap())
            .sorted_unstable()
            .dedup();
        for x in dirs {
            fs::create_dir_all(x)
                .with_context(|| format!("Failed to create output directory: {x:?}"))?;
        }
        if !self.single_target {
            write_gitignore(&self.out_dir);
        }
        Ok(())
    }

    fn start_ready_targets(&mut self, tx: &UnboundedSender<ExecutionResultChannel>) {
        assert!(!self.remote_exec);
        while let Some(id) = self.scheduler.pop_ready_and_run() {
            self.start_target(id, tx.clone());
            self.tui_dirty = true;
        }
    }

    fn update_status(&mut self) {
        if !self.tui_dirty {
            return;
        }
        self.tui.status(
            self.succeeded.len(),
            self.cache_hits,
            self.failed.len(),
            self.scheduler.running() + self.running_remotely,
            self.dep_graph.waiting.len() + self.scheduler.ready(),
        );
        self.tui_dirty = false;
    }

    fn new_sandbox(&self, target: &Target) -> BoxedSandbox {
        match target.kind {
            TargetKind::Wasi(_) => self.new_wasi_sandbox(target),
            _ => self.new_tmp_dir_sandbox(target),
        }
    }

    fn new_tmp_dir_sandbox(&self, target: &Target) -> BoxedSandbox {
        let inputs = chain(target.executables.iter(), target.inputs.iter())
            .map(|x| &self.dep_graph.files[*x])
            .filter(|x| x.executable != Some(ExecutableType::SystemExecutable))
            .map(|x| x.path.clone())
            .filter(|x| x.is_relative())
            .collect();
        Box::new(TmpDirSandbox::new(
            self.current_dir.clone(),
            self.sandbox_dir.as_ref().unwrap(),
            &target.id.to_string(),
            inputs,
        ))
    }

    fn new_wasi_sandbox(&self, target: &Target) -> BoxedSandbox {
        let inputs = target
            .inputs
            .iter()
            .map(|x| (self.dep_graph.files[*x].path.clone(), None))
            .collect();
        Box::new(WasiSandbox::new(
            self.current_dir.clone(),
            self.sandbox_dir.as_ref().unwrap(),
            &target.id.to_string(),
            inputs,
        ))
    }

    /// Execute a target in a worker thread with caching.
    ///
    /// If the executed target failed, action_result will be None and the action will not be cached.
    fn start_target(&mut self, id: TargetId, tx: UnboundedSender<ExecutionResultChannel>) {
        let total_duration_start = Instant::now();
        let target = &self.dep_graph.targets[id];
        assert_eq!(self.dep_graph.deps[id].len(), 0);
        let executor = self.new_executor(target);
        let (bzl_command, bzl_input_root) = bazel_remote_exec::bzl_action_for_target(
            target,
            &self.dep_graph.files,
            executor.digest(),
        );
        let no_cache_tag = target.tags.contains(&Tag::NoCache);
        let cache = (!no_cache_tag).then(|| self.cache.as_ref().unwrap().clone());
        let read_cache = self.read_cache;
        let use_remote_cache = cache.is_some() && !target.tags.contains(&Tag::NoRemoteCache);
        let use_sandbox = !target.tags.contains(&Tag::NoSandbox);
        let sandbox = use_sandbox.then(|| self.new_sandbox(target));
        let mut output_files = self.collect_output_files(target, &self.dep_graph.files);
        let cwd = self.current_dir.clone();
        let platform = bazel_remote_exec::bzl_platform_for_target(&target.kind);
        tokio::task::spawn(async move {
            let action = bazel_remote_exec::Action {
                command_digest: Some(BazelDigest::for_message(&bzl_command)),
                input_root_digest: Some(BazelDigest::for_message(&bzl_input_root)),
                platform,
                ..Default::default()
            };
            let action_digest = Digest::for_message(&action);
            let mut execution_result = Self::exec_action(
                &action_digest,
                cache,
                read_cache,
                use_remote_cache,
                &executor,
                &mut output_files,
                sandbox,
                &cwd,
            )
            .await
            .unwrap_or_else(|e| ExecutionResult {
                status: ExecutionStatus::SystemError,
                error: Some(format!("{e:?}")),
                ..Default::default()
            });
            execution_result.total_duration = Some(total_duration_start.elapsed());
            if !execution_result.success() {
                output_files.clear();
            }
            // ignore SendError - channel might be closed if a previous target failed
            tx.send((id, execution_result, output_files)).ok();
        });
    }

    fn collect_output_files(&self, target: &Target, files: &[File]) -> Vec<File> {
        target.outputs.iter().map(|x| files[*x].clone()).collect()
    }

    fn new_executor(&self, target: &Target) -> Executor {
        match &target.kind {
            TargetKind::Command(c) => self.new_command_executor(target, c),
            TargetKind::Wasi(c) => self.new_wasi_executor(target, c),
            TargetKind::Task(t) => Executor::Task(TaskExecutor::new(t.task.clone())),
            TargetKind::HttpRemoteExecTask(t) => self.new_http_remote_executor(t),
        }
    }

    fn new_command_executor(&self, target: &Target, command: &CommandTarget) -> Executor {
        let timeout = target.tags.iter().find_map(|t| {
            if let Tag::Timeout(x) = t {
                Some(*x)
            } else {
                None
            }
        });
        Executor::Command(CommandExecutor::new(
            command.clone(),
            timeout,
            self.cgroup.clone(),
        ))
    }

    fn new_wasi_executor(&self, target: &Target, command: &CommandTarget) -> Executor {
        Executor::Wasi(WasiExecutor::new(
            self.wasi_state.clone(),
            target,
            &self.dep_graph.files,
            command,
        ))
    }

    fn new_http_remote_executor(&self, task: &TaskTarget) -> Executor {
        let Task::HttpRemoteExec(task) = &task.task else {
            unreachable!()
        };
        Executor::HttpRemote(HttpRemoteExecutor::new(task, &self.http_remote_exec_state))
    }

    #[allow(clippy::too_many_arguments)]
    async fn exec_action(
        action_digest: &MessageDigest,
        mut cache: Option<Cache>,
        read_cache: bool,
        use_remote_cache: bool,
        executor: &Executor,
        output_files: &mut Vec<File>,
        sandbox: Option<BoxedSandbox>,
        cwd: &Path,
    ) -> Result<ExecutionResult> {
        let execution_result = if read_cache {
            get_execution_result_from_cache(
                action_digest,
                cache.as_mut(),
                use_remote_cache,
                output_files,
            )
            .await
        } else {
            None
        };
        let execution_result = if let Some(x) = execution_result {
            x
        } else if let Some(sandbox) = sandbox {
            exec_action_with_sandbox(
                action_digest,
                cache.as_mut(),
                use_remote_cache,
                executor,
                sandbox,
                output_files,
                cwd,
            )
            .await
            .context("exec_action_with_sandbox()")?
        } else {
            exec_action_without_sandbox(
                action_digest,
                cache.as_mut(),
                use_remote_cache,
                executor,
                output_files,
                cwd,
            )
            .await
            .context("exec_action_without_sandbox()")?
        };
        if let Some(cache) = cache.as_ref().filter(|_| execution_result.success()) {
            cache
                .link_output_files_into_out_dir(output_files)
                .await
                .context("link_output_files_into_out_dir()")?;
        }
        Ok(execution_result)
    }

    fn on_command_finished_locally(
        &mut self,
        id: TargetId,
        execution_result: &ExecutionResult,
        output_files: Vec<File>,
    ) {
        let target = &self.dep_graph.targets[id];
        let retry = self
            .scheduler
            .set_finished_and_get_retry_flag(target, execution_result.out_of_memory_killed());
        if retry {
            self.on_command_retry(id, execution_result);
        } else {
            let measurements = self.measurements.collect(&target.name, execution_result);
            self.profile.collect(target, execution_result);
            let output_size = execution_result.output_size(&output_files);
            for log in &mut self.log_writers {
                log.push_target_finished(
                    target,
                    execution_result,
                    Some(output_size),
                    &measurements,
                );
            }
            if execution_result.success() {
                self.set_output_file_digests(output_files);
                self.on_command_succeeded(id, execution_result);
            } else if target.tags.contains(&Tag::Condition) {
                self.on_condition_failed(id, execution_result);
            } else {
                self.on_command_failed(id, execution_result);
            }
            self.tui_dirty = true;
        }
    }

    fn set_output_file_digests(&mut self, files: Vec<File>) {
        for file in files {
            assert!(file.digest.is_some());
            assert!(self.dep_graph.files[file.id].digest.is_none());
            self.dep_graph.files[file.id].digest = file.digest;
        }
    }

    /// Track state and check if reverse dependencies are ready
    fn on_command_succeeded(&mut self, id: TargetId, execution_result: &ExecutionResult) {
        self.succeeded.push(id);
        if execution_result.cache_hit.is_some() {
            self.cache_hits += 1;
        }
        let target = &self.dep_graph.targets[id];
        self.tui.target_succeeded(target, execution_result);
        let succeeded = self.dep_graph.set_succeeded(id);
        if !self.remote_exec {
            for ready_id in succeeded {
                let ready = &self.dep_graph.targets[ready_id];
                self.scheduler.push_ready(ready);
            }
        }
    }

    fn on_command_retry(&mut self, id: TargetId, execution_result: &ExecutionResult) {
        let target = &self.dep_graph.targets[id];
        self.tui
            .target_retry(target, &self.dep_graph.files, execution_result);
    }

    fn on_command_failed(&mut self, id: TargetId, execution_result: &ExecutionResult) {
        self.failed.push(id);
        let target = &self.dep_graph.targets[id];
        self.tui
            .target_failed(target, &self.dep_graph.files, execution_result);
        self.dep_graph.set_failed(id);
    }

    fn on_condition_failed(&mut self, id: TargetId, execution_result: &ExecutionResult) {
        let target = &self.dep_graph.targets[id];
        self.tui
            .target_failed(target, &self.dep_graph.files, execution_result);
        for skipped_id in self.dep_graph.set_failed(id) {
            let skipped = &self.dep_graph.targets[skipped_id];
            for log in &mut self.log_writers {
                log.push_target_not_run(skipped, ExecutionStatus::Skipped);
            }
        }
    }

    fn push_logs_for_not_started_targets(&mut self) {
        assert_eq!(self.scheduler.running(), 0);
        for id in self
            .dep_graph
            .waiting
            .iter()
            .chain(self.scheduler.ready_ids().iter())
        {
            let target = &self.dep_graph.targets[*id];
            for log in &mut self.log_writers {
                log.push_target_not_run(target, ExecutionStatus::NotStarted);
            }
        }
    }

    fn write_metadata(&self) -> Result<()> {
        if self.single_target {
            assert!(self.log_writers.is_empty());
            return Ok(());
        }
        let dir = self.out_dir.join("razel-metadata");
        fs::create_dir_all(&dir)
            .with_context(|| format!("Failed to create metadata directory: {dir:?}"))?;
        self.dep_graph.write_graphs_html(&dir.join("graphs.html"))?;
        self.measurements.write_csv(&dir.join("measurements.csv"))?;
        self.profile.write_json(&dir.join("execution_times.json"))?;
        for writer in &self.log_writers {
            writer.finish().context("Failed to finish log writer")?;
        }
        Ok(())
    }
}

impl Default for Razel {
    fn default() -> Self {
        Self::new()
    }
}

impl RazelJsonHandler for Razel {
    /// Set the directory to resolve relative paths of input/output files
    fn set_workspace_dir(&mut self, dir: &Path) {
        self.targets_builder
            .as_mut()
            .unwrap()
            .set_workspace_dir(dir);
    }

    fn push_json(&mut self, json: RazelJson) -> Result<TargetId> {
        self.targets_builder.as_mut().unwrap().push_json(json)
    }
}

#[cfg(feature = "remote_exec")]
mod remote_exec;
mod system;

#[cfg(test)]
mod tests {
    use approx::assert_abs_diff_eq;
    use serial_test::serial;

    use crate::types::RazelJsonCommand;
    use crate::{Razel, SchedulerExecStats};

    /// Test that targets are actually run in parallel limited by Scheduler::worker_threads
    #[tokio::test]
    #[serial]
    async fn parallel_real_time_test() {
        let mut razel = Razel::new();
        razel.read_cache = false;
        let threads = razel.worker_threads;
        let n = threads * 3;
        let sleep_duration = 0.5;
        for i in 0..n {
            razel
                .push_json_command(RazelJsonCommand {
                    name: format!("{i}"),
                    executable: "cmake".into(),
                    args: vec!["-E".into(), "sleep".into(), sleep_duration.to_string()],
                    env: Default::default(),
                    inputs: vec![],
                    outputs: vec![],
                    stdout: None,
                    stderr: None,
                    deps: vec![],
                    tags: vec![],
                    worker: vec![],
                })
                .unwrap();
        }
        let stats = razel
            .run(false, true, "", None, vec![], None, Default::default())
            .await
            .unwrap();
        assert_eq!(
            stats.exec,
            SchedulerExecStats {
                succeeded: n,
                ..Default::default()
            }
        );
        assert_abs_diff_eq!(
            stats.execution_duration.as_secs_f64(),
            (n as f64 / threads as f64).ceil() * sleep_duration,
            epsilon = sleep_duration * 0.5
        );
    }
}
