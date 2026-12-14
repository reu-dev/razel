use crate::types::{RazelJson, Tag, Task};
use crate::{Razel, Rules, parse_batch_file, parse_command};
use anyhow::{Result, bail};
use clap::{Args, Parser, Subcommand};
use std::ffi::OsStr;
use std::path::{Path, PathBuf};
use url::Url;

mod http_remote_exec_config;
pub use http_remote_exec_config::*;

#[derive(Parser)]
#[command(author, version, about, long_about = None)]
struct Cli {
    #[clap(subcommand)]
    command: CliCommands,
}

#[allow(clippy::large_enum_variant)]
#[derive(Subcommand)]
enum CliCommands {
    /// Execute a custom command
    Command {
        #[clap(flatten)]
        command: CommandArgs,
        #[clap(flatten)]
        cache_args: CacheArgs,
    },
    /// Execute a single task
    #[clap(subcommand)]
    Task(Task),
    /// Execute commands from a razel.jsonl file
    #[clap(visible_alias = "build", visible_alias = "test")]
    Exec(Exec),
    /// List commands from a razel.jsonl file
    #[clap(visible_alias = "ls", visible_alias = "show-only")]
    ListCommands {
        /// razel.jsonl file with commands to list
        #[clap(short, long, default_value = "razel.jsonl")]
        file: String,
        #[clap(flatten)]
        filter_args: FilterArgs,
    },
    /// Import commands from batch files and create a razel.jsonl file
    Import {
        /// razel.jsonl file to create
        #[clap(short, long, default_value = "razel.jsonl")]
        output: PathBuf,
        /// File with rules for parsing batch files, one per line, e.g. "cp <in> <out>"
        #[clap(short, long)]
        rules_file: Vec<PathBuf>,
        /// Batch files to parse commands from
        #[clap(required = true)]
        files: Vec<String>,
    },
    /// Subcommands for Razel system management
    #[clap(subcommand)]
    System(SystemCommand),
    // TODO add Debug subcommand
    // TODO add upgrade subcommand
}

#[derive(Args, Debug)]
pub struct CommandArgs {
    /// Rule to parse input/output files from the command line, e.g. "cp <in> <out>"
    #[clap(short, long, conflicts_with_all = ["inputs", "outputs"])]
    pub rule: Option<String>,
    /// File with rules, one per line, e.g. "cp <in> <out>"
    #[clap(long, conflicts_with_all = ["inputs", "outputs"])]
    pub rules_file: Option<PathBuf>,
    /// Input file
    #[clap(short = 'i', long = "input")]
    pub inputs: Vec<String>,
    /// Output file
    #[clap(short = 'o', long = "output")]
    pub outputs: Vec<String>,
    #[clap(last = true, required = true)]
    pub command: Vec<String>,
}

#[derive(Args, Debug)]
struct Exec {
    /// razel.jsonl file with commands to execute
    #[clap(short, long, default_value = "razel.jsonl")]
    file: String,
    #[clap(flatten)]
    run_args: RunArgs,
    #[clap(flatten)]
    filter_args: FilterArgs,
}

#[derive(Args, Debug)]
pub struct RunArgs {
    /// No execution, just show info about configuration, cache, ...
    #[clap(short, long)]
    pub info: bool,
    /// No execution, just list commands
    #[clap(short, long, visible_alias = "ls")]
    pub no_execution: bool,
    /// Do not stop on first failure
    #[clap(short, long, visible_alias = "keep-running")]
    pub keep_going: bool,
    /// Show verbose output
    #[clap(short, long)]
    pub verbose: bool,
    /// Prefix of tags to group the report
    #[clap(long, default_value = "group")]
    pub group_by_tag: String,
    /// Write a JUnit XML report to this path
    #[clap(long, env = "RAZEL_JUNIT", visible_alias = "output-junit")]
    pub junit: Option<PathBuf>,
    /// Override JUnit testcase classname (otherwise derived from --group-by-tag)
    #[clap(long, env = "RAZEL_JUNIT_CLASSNAME")]
    pub junit_classname: Option<String>,
    /// Max stdout/stderr bytes per failed testcase in JUnit report (0 = omit)
    #[clap(long, env = "RAZEL_JUNIT_FAILED_BYTES", default_value = "4096")]
    pub junit_failed_output_bytes: usize,
    /// Max stdout/stderr bytes per passed testcase in JUnit report (0 = omit)
    #[clap(long, env = "RAZEL_JUNIT_PASSED_BYTES", default_value = "0")]
    pub junit_passed_output_bytes: usize,
    #[clap(flatten)]
    pub cache_args: CacheArgs,
    #[clap(flatten)]
    pub remote_exec_args: RemoteExecCliArgs,
    /// Http remote execution configuration
    #[clap(long, env = "RAZEL_HTTP_REMOTE_EXEC")]
    pub http_remote_exec: Option<HttpRemoteExecConfig>,
}

impl Default for RunArgs {
    fn default() -> Self {
        Self {
            info: false,
            no_execution: false,
            keep_going: false,
            verbose: true,
            group_by_tag: "group".to_string(),
            junit: None,
            junit_classname: None,
            junit_failed_output_bytes: 4096,
            junit_passed_output_bytes: 0,
            cache_args: Default::default(),
            remote_exec_args: Default::default(),
            http_remote_exec: None,
        }
    }
}

#[derive(Args, Debug, Default)]
pub struct CacheArgs {
    /// Local cache directory (use `razel exec --info` to show default value)
    #[clap(long, env = "RAZEL_CACHE_DIR")]
    pub cache_dir: Option<PathBuf>,
    /// Comma separated list of remote cache URLs
    #[clap(long, env = "RAZEL_REMOTE_CACHE", value_delimiter = ',')]
    pub remote_cache: Vec<String>,
    /// Only cache commands with: output size / exec time < threshold [kilobyte / s]
    #[clap(long, env = "RAZEL_REMOTE_CACHE_THRESHOLD")]
    pub remote_cache_threshold: Option<u32>,
}

#[derive(Args, Debug, Default)]
pub struct RemoteExecCliArgs {
    /// Comma separated list of remote execution server URLs
    #[clap(long, env = "RAZEL_REMOTE_EXEC", value_delimiter = ',')]
    pub remote_exec: Vec<Url>,
    /// Auth token: JWT (audience `razel`) in CI, otherwise an opaque user-defined secret.
    #[clap(long, env = "RAZEL_TOKEN", hide_env_values = true)]
    pub remote_exec_token: Option<String>,
    /// Project label for interactive remote execution
    #[clap(long, env = "RAZEL_PROJECT")]
    pub remote_exec_project: Option<String>,
}

#[derive(Args, Debug)]
#[group(multiple = false)]
pub struct FilterArgs {
    /// Filter commands by name or output file
    pub targets: Vec<String>,
    /// Filter commands by name or output file, include commands matching any pattern
    #[clap(short = 'r', long, num_args = 1..)]
    pub filter_regex: Vec<String>,
    /// Filter commands by name or output file, include commands matching all patterns
    #[clap(short = 'a', long, num_args = 1..)]
    pub filter_regex_all: Vec<String>,
    // TODO Filter commands by tags
    //#[clap(short = 't', long, num_args = 1..)]
    //pub filter_tags: Vec<String>,
}

#[derive(Subcommand, Debug)]
enum SystemCommand {
    /// Check availability of remote cache servers
    CheckRemoteCache {
        /// Comma separated list of remote cache URLs
        #[clap(env = "RAZEL_REMOTE_CACHE", value_delimiter = ',', required = true)]
        urls: Vec<String>,
    },
    /// Check availability of remote execution servers
    CheckRemoteExec {
        /// Comma separated list of remote execution server URLs
        #[clap(env = "RAZEL_REMOTE_EXEC", value_delimiter = ',', required = true)]
        urls: Vec<Url>,
    },
}

pub async fn parse_cli(args: Vec<String>, razel: &mut Razel) -> Result<Option<RunArgs>> {
    ParsedCli::new(args).apply(razel).await
}

/// Command line parsed without applying it, e.g. to choose the async runtime first.
pub struct ParsedCli {
    cli: Cli,
    args: Vec<String>,
}

impl ParsedCli {
    /// Exits the process on parse errors, `--help` and `--version`.
    pub fn new(args: Vec<String>) -> Self {
        let cli = Cli::parse_from(args.iter());
        Self { cli, args }
    }

    /// Returns true for running a single command or task, e.g. `razel command`.
    pub fn is_single_target(&self) -> bool {
        matches!(
            self.cli.command,
            CliCommands::Command { .. } | CliCommands::Task(_)
        )
    }

    pub async fn apply(self, razel: &mut Razel) -> Result<Option<RunArgs>> {
        apply_cli(self.cli, self.args, razel).await
    }
}

async fn apply_cli(cli: Cli, args: Vec<String>, razel: &mut Razel) -> Result<Option<RunArgs>> {
    Ok(match cli.command {
        CliCommands::Command {
            command,
            cache_args,
        } => {
            razel.set_single_target();
            parse_command(razel, &Rules::new(), "command".into(), command)?;
            Some(RunArgs {
                verbose: true,
                cache_args,
                ..Default::default()
            })
        }
        CliCommands::Task(task) => {
            razel.set_single_target();
            razel.push_task("task".to_string(), task_args(args), task, vec![])?;
            Some(RunArgs {
                verbose: true,
                ..Default::default()
            })
        }
        CliCommands::Exec(exec) => {
            if let Some(x) = &exec.run_args.http_remote_exec {
                razel.set_http_remote_exec_config(x);
            }
            read_jsonl_file(razel, &exec.file)?;
            apply_filter(razel, &exec.filter_args)?;
            Some(exec.run_args)
        }
        CliCommands::ListCommands { file, filter_args } => {
            read_jsonl_file(razel, &file)?;
            apply_filter(razel, &filter_args)?;
            Some(RunArgs {
                no_execution: true,
                ..Default::default()
            })
        }
        CliCommands::Import {
            output,
            rules_file,
            files,
        } => {
            import(razel, &output, &rules_file, files)?;
            None
        }
        CliCommands::System(s) => {
            match s {
                SystemCommand::CheckRemoteCache { urls } => {
                    razel.check_remote_cache_servers(urls).await?
                }
                SystemCommand::CheckRemoteExec { urls } => {
                    razel.check_remote_exec_servers(urls).await?
                }
            }
            None
        }
    })
}

pub fn parse_cli_within_file(
    razel: &mut Razel,
    rules: &Rules,
    args: Vec<String>,
    name: String,
    tags: Vec<Tag>,
) -> Result<()> {
    let cli = Cli::try_parse_from(args.iter())?;
    match cli.command {
        CliCommands::Command { command, .. } => {
            parse_command(razel, rules, name, command)?;
        }
        CliCommands::Task(task) => {
            razel.push_task(name, task_args(args), task, tags)?;
        }
        _ => bail!("Razel subcommand not allowed within files"),
    }
    Ok(())
}

/// Returns the args of a task in the razel.jsonl form `["task", <task>, <args>...]`.
///
/// They are used for the cache key, therefore must not depend on argv[0].
fn task_args(args: Vec<String>) -> Vec<String> {
    args.into_iter().skip(1).collect()
}

fn read_jsonl_file(razel: &mut Razel, file: &String) -> Result<()> {
    if Path::new(file).extension().and_then(OsStr::to_str) != Some("jsonl") {
        bail!(
            "Expected a razel.jsonl file: {file}\n\
            Batch files need to be imported first: razel import -o razel.jsonl {file}"
        );
    }
    RazelJson::read(file, razel)
}

fn apply_filter(razel: &mut Razel, filter: &FilterArgs) -> Result<()> {
    let builder = razel.targets_builder.as_mut().unwrap();
    if !filter.targets.is_empty() {
        builder.filter_targets(&filter.targets);
    } else if !filter.filter_regex.is_empty() {
        builder.filter_targets_regex(&filter.filter_regex)?;
    } else if !filter.filter_regex_all.is_empty() {
        builder.filter_targets_regex_all(&filter.filter_regex_all)?;
    }
    Ok(())
}

/// Paths in the created razel.jsonl file are relative to its directory.
fn import(
    razel: &mut Razel,
    output: &Path,
    rules_files: &[PathBuf],
    files: Vec<String>,
) -> Result<()> {
    let mut rules = Rules::new();
    for rules_file in rules_files {
        rules.read(rules_file)?;
    }
    razel
        .targets_builder
        .as_mut()
        .unwrap()
        .set_base_dir(output.parent().unwrap());
    for file in files {
        if Path::new(&file).extension().and_then(OsStr::to_str) == Some("jsonl") {
            bail!("Expected a batch file, razel.jsonl files can't be imported: {file}");
        }
        parse_batch_file(razel, &file, &rules)?;
    }
    razel
        .targets_builder
        .as_ref()
        .unwrap()
        .write_jsonl_file(output)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::new_tmp_dir;
    use itertools::Itertools;

    fn args_with_executable(razel: &Razel) -> Vec<String> {
        let builder = razel.targets_builder.as_ref().unwrap();
        builder.targets[0].kind.args_with_executable()
    }

    /// The command line of a task shown by razel can be rerun with the same cache key.
    #[tokio::test]
    async fn task_args_are_independent_of_source() {
        let dir = new_tmp_dir!();
        let output = Path::new(crate::config::OUT_DIR)
            .join(dir.join("out.txt"))
            .to_str()
            .unwrap()
            .to_string();
        let expected = [
            "razel".to_string(),
            "task".into(),
            "write-file".into(),
            output.clone(),
            "a".into(),
        ];
        for argv0 in ["razel", "razel.exe", "/path/to/razel"] {
            let mut razel = Razel::new();
            let args = [argv0, "task", "write-file", &output, "a"];
            parse_cli(args.map(String::from).to_vec(), &mut razel)
                .await
                .unwrap();
            assert_eq!(args_with_executable(&razel), expected, "{argv0}");
        }
        let file = dir.join_and_write_file("batch.sh", "razel task write-file out.txt a");
        let mut razel = Razel::new();
        parse_batch_file(
            &mut razel,
            &file.to_str().unwrap().to_string(),
            &Rules::new(),
        )
        .unwrap();
        assert_eq!(args_with_executable(&razel), expected);
        let file = dir.join_and_write_file(
            "razel.jsonl",
            r#"{"name":"a","task":"write-file","args":["out.txt","a"]}"#,
        );
        let mut razel = Razel::new();
        read_jsonl_file(&mut razel, &file.to_str().unwrap().to_string()).unwrap();
        assert_eq!(args_with_executable(&razel), expected);
    }

    fn files_of(razel: &Razel) -> Vec<(Vec<String>, Vec<PathBuf>, Vec<PathBuf>)> {
        let builder = razel.targets_builder.as_ref().unwrap();
        let paths = |ids: &[usize]| {
            ids.iter()
                .map(|x| builder.files[*x].path.clone())
                .collect_vec()
        };
        builder
            .targets
            .iter()
            .map(|t| {
                (
                    t.kind.args_with_executable(),
                    paths(&t.inputs),
                    paths(&t.outputs),
                )
            })
            .collect()
    }

    /// Paths in the imported razel.jsonl are relative to its directory, not to the current one.
    #[test]
    fn import_into_other_dir() {
        let dir = new_tmp_dir!();
        let rules_file = dir.join_and_write_file("rules.txt", "tool -o <out> <in>\n");
        let batch_file = dir.join_and_write_file(
            "sub/batch.sh",
            "tool -o out.txt in.txt\ncp out.txt copy.txt\n",
        );
        let batch_file = batch_file.to_str().unwrap().to_string();
        let output = dir.join("razel.jsonl");
        let mut razel = Razel::new();
        import(
            &mut razel,
            &output,
            std::slice::from_ref(&rules_file),
            vec![batch_file.clone()],
        )
        .unwrap();
        let files = files_of(&razel);
        assert_eq!(files[0].1, [Path::new("sub").join("in.txt")]);
        let mut imported = Razel::new();
        read_jsonl_file(&mut imported, &output.to_str().unwrap().to_string()).unwrap();
        let mut rules = Rules::new();
        rules.read(&rules_file).unwrap();
        let mut parsed = Razel::new();
        parse_batch_file(&mut parsed, &batch_file, &rules).unwrap();
        let files = files_of(&parsed);
        assert_eq!(files[0].1, [dir.join("sub").join("in.txt")]);
        assert_eq!(files[0].2.len(), 1);
        assert_eq!(files_of(&imported), files);
    }

    /// Batch files in different directories, using outputs of each other.
    ///
    /// Paths are resolved relative to each batch file, `# razel:rule` comments apply to their file only.
    #[test]
    fn import_batch_files_from_sub_dirs() {
        let dir = new_tmp_dir!();
        let a = dir.join_and_write_file(
            "a/batch.sh",
            "# razel:rule tool <in> <out>\ntool in.txt x.txt\n",
        );
        let b = dir.join_and_write_file("b/batch.sh", "cp ../a/x.txt y.txt\ntool y.txt z.txt\n");
        let [a, b] = [a, b].map(|x| x.to_str().unwrap().to_string());
        let output = dir.join("razel.jsonl");
        let mut razel = Razel::new();
        import(&mut razel, &output, &[], vec![a.clone(), b.clone()]).unwrap();
        // paths are written with `/` as separator, to be usable on all platforms
        let jsonl = std::fs::read_to_string(&output).unwrap();
        assert!(
            jsonl.contains("a/x.txt") && !jsonl.contains("\\\\"),
            "{jsonl}"
        );
        let builder = razel.targets_builder.as_ref().unwrap();
        let files = files_of(&razel);
        let out = |x: &str| builder.out_dir.join(x);
        assert_eq!(files[0].1, [Path::new("a").join("in.txt")]);
        assert_eq!(files[0].2, [out("a/x.txt")]);
        assert_eq!(files[1].1, [out("a/x.txt")]);
        assert_eq!(files[1].2, [out("b/y.txt")]);
        // without the rule of a/batch.sh, no files are parsed
        assert_eq!(files[2].1, Vec::<PathBuf>::new());
        assert_eq!(files[2].2, Vec::<PathBuf>::new());
        // the output of a/batch.sh is the same file as the input of b/batch.sh
        assert_eq!(builder.targets[1].inputs, builder.targets[0].outputs);
        // the razel.jsonl file reproduces the targets of the batch files
        let mut imported = Razel::new();
        read_jsonl_file(&mut imported, &output.to_str().unwrap().to_string()).unwrap();
        let mut parsed = Razel::new();
        for file in [&a, &b] {
            parse_batch_file(&mut parsed, file, &Rules::new()).unwrap();
        }
        assert_eq!(files_of(&imported), files_of(&parsed));
    }

    /// Outputs can't be written with `..` to a razel.jsonl file, they would escape razel-out.
    #[test]
    fn import_outputs_outside_dir_of_razel_jsonl() {
        let dir = new_tmp_dir!();
        let batch_file = dir.join_and_write_file("sub/batch.sh", "cp in.txt out.txt\n");
        let output = dir.join_and_create_parent("other/razel.jsonl");
        let mut razel = Razel::new();
        let err = import(
            &mut razel,
            &output,
            &[],
            vec![batch_file.to_str().unwrap().into()],
        )
        .unwrap_err();
        assert!(
            format!("{err:#}").contains("within the directory"),
            "{err:#}"
        );
    }

    /// Executables in the workspace are found if the paths contain `..`, e.g. `-o ../proj/razel.jsonl`
    #[test]
    fn import_with_parent_dir_in_paths() {
        let dir = new_tmp_dir!();
        dir.join_and_write_file("proj/bin/cp.wasm", "");
        dir.join_and_write_file(
            "proj/batch.sh",
            "razel command -- bin/cp.wasm a.txt b.txt\n",
        );
        let batch_file = dir.join("proj/../proj/batch.sh");
        let output = dir.join("proj/../proj/razel.jsonl");
        let mut razel = Razel::new();
        import(
            &mut razel,
            &output,
            &[],
            vec![batch_file.to_str().unwrap().into()],
        )
        .unwrap();
        let args = args_with_executable(&razel);
        assert_eq!(Path::new(&args[3]), Path::new("bin/cp.wasm"));
        let files = files_of(&razel);
        assert_eq!(files[0].1, [PathBuf::from("a.txt")]);
    }

    #[test]
    fn import_rules_file_is_extended_by_batch_file_rules() {
        let dir = new_tmp_dir!();
        let rules_file = dir.join_and_write_file("rules.txt", "a <in> <out>\nb <in> <out>\n");
        let batch_file =
            dir.join_and_write_file("batch.sh", "# razel:rule b <out> <in>\na x y\nb z w\n");
        let output = dir.join("razel.jsonl");
        let mut razel = Razel::new();
        import(
            &mut razel,
            &output,
            &[rules_file],
            vec![batch_file.to_str().unwrap().into()],
        )
        .unwrap();
        let files = files_of(&razel);
        assert_eq!(files[0].1, [PathBuf::from("x")]);
        assert_eq!(files[1].1, [PathBuf::from("w")]);
    }

    /// Redirected stdout/stderr files are the same files as the outputs in the razel.jsonl file.
    #[test]
    fn import_redirects_into_other_dir() {
        let dir = new_tmp_dir!();
        let batch_file = dir.join_and_write_file("sub/batch.sh", "tool > out.txt 2> err.txt\n");
        let batch_file = batch_file.to_str().unwrap().to_string();
        let output = dir.join("razel.jsonl");
        let mut razel = Razel::new();
        import(&mut razel, &output, &[], vec![batch_file.clone()]).unwrap();
        let jsonl = std::fs::read_to_string(&output).unwrap();
        assert!(
            jsonl.contains(r#""outputs":[],"stdout":"sub/out.txt","stderr":"sub/err.txt""#),
            "{jsonl}"
        );
        let mut imported = Razel::new();
        read_jsonl_file(&mut imported, &output.to_str().unwrap().to_string()).unwrap();
        let mut parsed = Razel::new();
        parse_batch_file(&mut parsed, &batch_file, &Rules::new()).unwrap();
        assert_eq!(files_of(&imported), files_of(&parsed));
        assert_eq!(files_of(&imported)[0].2.len(), 2);
    }

    /// Executables in the workspace of the batch file, but outside the directory of the
    /// razel.jsonl file, are kept absolute like inputs.
    #[test]
    fn import_executable_outside_dir_of_razel_jsonl() {
        let dir = new_tmp_dir!();
        let batch_file = dir.join_and_write_file(
            "batch.sh",
            "razel command -i in.txt -o sub/out.txt -- bin/tool.wasm in.txt sub/out.txt\n",
        );
        let output = dir.join_and_create_parent("sub/razel.jsonl");
        let mut razel = Razel::new();
        import(
            &mut razel,
            &output,
            &[],
            vec![batch_file.to_str().unwrap().into()],
        )
        .unwrap();
        let builder = razel.targets_builder.as_ref().unwrap();
        let executable = &builder.files[builder.targets[0].executables[0]];
        assert_eq!(
            executable.path,
            builder.current_dir.join(dir.join("bin").join("tool.wasm"))
        );
        assert_eq!(
            executable.executable,
            Some(crate::types::ExecutableType::ExecutableOutsideWorkspace)
        );
    }

    /// Executables with `..` are relative to the batch file, not to the current dir.
    #[test]
    fn import_executable_with_parent_dir_from_sub_dir() {
        let dir = new_tmp_dir!();
        let batch_file = dir.join_and_write_file(
            "sub/batch.sh",
            "razel command -i a.txt -o b.txt -- ../bin/tool.wasm a.txt b.txt\n",
        );
        let output = dir.join("razel.jsonl");
        let mut razel = Razel::new();
        import(
            &mut razel,
            &output,
            &[],
            vec![batch_file.to_str().unwrap().into()],
        )
        .unwrap();
        let builder = razel.targets_builder.as_ref().unwrap();
        let executable = &builder.files[builder.targets[0].executables[0]];
        assert_eq!(executable.path, Path::new("bin").join("tool.wasm"));
        assert_eq!(
            executable.executable,
            Some(crate::types::ExecutableType::ExecutableInWorkspace)
        );
    }

    #[test]
    fn import_rejects_razel_jsonl() {
        let dir = new_tmp_dir!();
        let file = dir.join_and_write_file(
            "a.jsonl",
            r#"{"name":"a","task":"write-file","args":["out.txt","a"]}"#,
        );
        let mut razel = Razel::new();
        let err = import(
            &mut razel,
            &dir.join("razel.jsonl"),
            &[],
            vec![file.to_str().unwrap().into()],
        )
        .unwrap_err();
        assert!(err.to_string().contains("can't be imported"), "{err}");
    }

    #[test]
    fn exec_rejects_batch_file() {
        let dir = new_tmp_dir!();
        let file = dir.join_and_write_file("batch.sh", "cp a b\n");
        let mut razel = Razel::new();
        let err = read_jsonl_file(&mut razel, &file.to_str().unwrap().to_string()).unwrap_err();
        assert!(err.to_string().contains("razel import"), "{err}");
    }
}
