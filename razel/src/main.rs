use anyhow::{Context, Result, bail};
use razel::cli::ParsedCli;
use razel::metadata::JunitWriter;
use razel::{Razel, RemoteExecArgs};
use tracing::debug;

fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_new(
                std::env::var("RUST_LOG")
                    .unwrap_or("info,cranelift=info,wasmtime=info".to_string()),
            )
            .expect("failed to parse tracing directives"),
        )
        .with_writer(std::io::stderr)
        .init();

    // exit on panic in any thread
    let default_panic = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        default_panic(info);
        std::process::exit(1);
    }));

    // before parsing the command line, which reads options also from env vars
    dotenv_flow::dotenv_flow().context("Failed to read .env file")?;
    let cli = ParsedCli::new(
        std::env::args_os()
            .map(|x| x.into_string().unwrap())
            .collect(),
    );
    // a single target doesn't need worker threads, starting and joining them costs ~0.5 ms
    let mut runtime = if cli.is_single_target() {
        tokio::runtime::Builder::new_current_thread()
    } else {
        tokio::runtime::Builder::new_multi_thread()
    };
    runtime
        .enable_all()
        .build()
        .context("Failed to create async runtime")?
        .block_on(run(cli))
}

async fn run(cli: ParsedCli) -> Result<()> {
    let mut razel = Razel::new();
    let Some(run_args) = cli.apply(&mut razel).await? else {
        return Ok(());
    };
    if let Some(junit_path) = run_args.junit {
        razel.add_log_writer(Box::new(JunitWriter::new(
            junit_path,
            run_args.group_by_tag.clone(),
            run_args.junit_classname.clone(),
            run_args.junit_failed_output_bytes,
            run_args.junit_passed_output_bytes,
        )));
    }
    if run_args.info {
        razel.show_info(run_args.cache_args.cache_dir)?;
        return Ok(());
    }
    if run_args.no_execution {
        razel.list_targets();
    } else {
        let remote_exec_args = run_args.remote_exec_args;
        let remote_exec = if remote_exec_args.remote_exec.is_empty() {
            RemoteExecArgs::default()
        } else {
            let Some(token) = remote_exec_args.remote_exec_token else {
                bail!("RAZEL_TOKEN is required for remote execution");
            };
            RemoteExecArgs {
                urls: remote_exec_args.remote_exec,
                token,
                project: remote_exec_args.remote_exec_project,
                junit_classname: run_args.junit_classname.clone(),
            }
        };
        let stats = razel
            .run(
                run_args.keep_going,
                run_args.verbose,
                &run_args.group_by_tag,
                run_args.cache_args.cache_dir,
                run_args.cache_args.remote_cache,
                run_args.cache_args.remote_cache_threshold,
                remote_exec,
            )
            .await?;
        debug!(
            "preparation: {:.3}s, execution: {:.3}s",
            stats.preparation_duration.as_secs_f32(),
            stats.execution_duration.as_secs_f32()
        );
        if !stats.exec.finished_successfully() {
            std::process::exit(1);
        }
    }
    Ok(())
}

#[cfg(test)]
mod main {
    use itertools::Itertools;
    use razel::cli::parse_cli;
    use razel::test_utils::ChangeDir;
    use razel::types::Tag;
    use razel::{Razel, SchedulerExecStats, config};
    use serial_test::serial;
    use std::path::Path;

    /// For simplification all tests use the same binary directory and therefore need to be run in serial
    async fn test_main(
        args: Vec<&str>,
        exp_stats: SchedulerExecStats,
        exp_cache_hits: usize,
        additional_tag: Option<(&str, Tag)>,
    ) {
        razel::test_utils::setup_tracing();
        let cargo_workspace_dir = Path::new(&std::env::var("CARGO_MANIFEST_DIR").unwrap())
            .parent()
            .unwrap()
            .to_path_buf();
        let _change_dir = ChangeDir::new(&cargo_workspace_dir);
        // exit on panic in any thread
        let default_panic = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            default_panic(info);
            std::process::exit(1);
        }));
        // run without reading cache
        {
            let mut razel = Razel::new();
            razel.read_cache = false;
            razel.clean();
            parse_cli(args.iter().map(|&x| x.into()).collect(), &mut razel)
                .await
                .unwrap()
                .unwrap();
            if let Some((name, tag)) = additional_tag.clone() {
                razel.add_tag_for_command(name, tag);
            }
            let act_stats = razel
                .run(false, true, "", None, vec![], None, Default::default())
                .await
                .unwrap();
            assert_eq!(act_stats.exec, exp_stats);
            assert_eq!(act_stats.cache_hits, 0);
        }
        // run normally
        {
            let mut razel = Razel::new();
            razel.clean();
            parse_cli(args.iter().map(|&x| x.into()).collect(), &mut razel)
                .await
                .unwrap()
                .unwrap();
            if let Some((name, tag)) = additional_tag {
                razel.add_tag_for_command(name, tag);
            }
            let act_stats = razel
                .run(false, true, "", None, vec![], None, Default::default())
                .await
                .unwrap();
            assert_eq!(act_stats.exec, exp_stats);
            assert_eq!(act_stats.cache_hits, exp_cache_hits);
        }
    }

    #[tokio::test]
    #[serial]
    async fn command_ok() {
        test_main(
            vec![config::EXECUTABLE, "command", "--", "cmake", "-E", "true"],
            SchedulerExecStats {
                succeeded: 1,
                ..Default::default()
            },
            1,
            None,
        )
        .await;
    }

    #[tokio::test]
    #[serial]
    async fn command_fail() {
        test_main(
            vec![config::EXECUTABLE, "command", "--", "cmake", "-E", "false"],
            SchedulerExecStats {
                failed: 1,
                ..Default::default()
            },
            0,
            None,
        )
        .await;
    }

    #[tokio::test]
    #[serial]
    async fn command_with_rule() {
        // without declared files, nothing is preopened and the module can't open its input
        test_main(
            vec![
                config::EXECUTABLE,
                "command",
                "-r",
                "cp <> <>",
                "--",
                "examples/bin/wasm32-wasi/cp.wasm",
                "examples/data/a.csv",
                "a.csv",
            ],
            SchedulerExecStats {
                failed: 1,
                ..Default::default()
            },
            0,
            None,
        )
        .await;
    }

    /// Rerun a WASI target with the command line shown by razel
    #[tokio::test]
    #[serial]
    async fn command_keeps_out_dir() {
        razel::test_utils::setup_tracing();
        let cargo_workspace_dir = Path::new(&std::env::var("CARGO_MANIFEST_DIR").unwrap())
            .parent()
            .unwrap()
            .to_path_buf();
        let _change_dir = ChangeDir::new(&cargo_workspace_dir);
        let out_dir = Path::new(config::OUT_DIR);
        let unknown_file = out_dir.join("unknown-file");
        let input_file = out_dir.join("input-file");
        let output_file = out_dir.join("output-file");
        Razel::new().clean();
        std::fs::create_dir_all(out_dir).unwrap();
        std::fs::write(&unknown_file, "unknown").unwrap();
        std::fs::write(&input_file, "input").unwrap();
        let mut razel = Razel::new();
        razel.read_cache = false;
        parse_cli(
            [
                config::EXECUTABLE,
                "command",
                "-i",
                "razel-out/input-file",
                "-o",
                "razel-out/output-file",
                "--",
                "examples/bin/wasm32-wasi/cp.wasm",
                "razel-out/input-file",
                "razel-out/output-file",
            ]
            .map(Into::into)
            .into(),
            &mut razel,
        )
        .await
        .unwrap()
        .unwrap();
        let stats = razel
            .run(false, true, "", None, vec![], None, Default::default())
            .await
            .unwrap();
        assert_eq!(stats.exec.succeeded, 1);
        assert_eq!(std::fs::read_to_string(&output_file).unwrap(), "input");
        assert!(unknown_file.exists());
        assert!(!out_dir.join("razel-metadata").exists());
    }

    /// `razel command` writes outputs to the paths as given, without `razel-out/` prefix
    async fn command_writes_outputs_in_place(command: &[&str]) {
        razel::test_utils::setup_tracing();
        let tmp_dir = razel::new_tmp_dir!();
        let _change_dir = ChangeDir::new(tmp_dir.dir());
        std::fs::write("in.txt", "input").unwrap();
        let args = [config::EXECUTABLE, "command", "-i", "in.txt"]
            .into_iter()
            .chain(["-o", "sub/out.txt", "--"])
            .chain(command.iter().copied())
            .chain(["in.txt", "sub/out.txt"])
            .map(String::from)
            .collect_vec();
        for (read_cache, exp_cache_hits) in [(false, 0), (true, 1)] {
            let mut razel = Razel::new();
            razel.read_cache = read_cache;
            parse_cli(args.clone(), &mut razel).await.unwrap().unwrap();
            let stats = razel
                .run(false, true, "", None, vec![], None, Default::default())
                .await
                .unwrap();
            assert_eq!(
                stats.exec,
                SchedulerExecStats {
                    succeeded: 1,
                    ..Default::default()
                }
            );
            assert_eq!(stats.cache_hits, exp_cache_hits);
            assert_eq!(std::fs::read_to_string("sub/out.txt").unwrap(), "input");
            assert!(!Path::new(config::OUT_DIR).exists());
            assert!(!Path::new(".gitignore").exists());
        }
    }

    #[tokio::test]
    #[serial]
    async fn command_writes_outputs_in_place_native() {
        command_writes_outputs_in_place(&["cmake", "-E", "copy"]).await;
    }

    #[tokio::test]
    #[serial]
    async fn command_writes_outputs_in_place_wasi() {
        let cp_wasm = Path::new(&std::env::var("CARGO_MANIFEST_DIR").unwrap())
            .parent()
            .unwrap()
            .join("examples/bin/wasm32-wasi/cp.wasm");
        command_writes_outputs_in_place(&[cp_wasm.to_str().unwrap()]).await;
    }

    #[tokio::test]
    #[serial]
    async fn task_ok() {
        test_main(
            vec![
                config::EXECUTABLE,
                "task",
                "ensure-not-equal",
                "examples/data/a.csv",
                "examples/data/f.csv",
            ],
            SchedulerExecStats {
                succeeded: 1,
                ..Default::default()
            },
            1,
            None,
        )
        .await;
    }

    #[tokio::test]
    #[serial]
    async fn task_fail() {
        test_main(
            vec![
                config::EXECUTABLE,
                "task",
                "ensure-equal",
                "examples/data/a.csv",
                "examples/data/f.csv",
            ],
            SchedulerExecStats {
                failed: 1,
                ..Default::default()
            },
            0,
            None,
        )
        .await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    #[serial]
    async fn exec_imported_batch_sh() {
        // next to batch.sh, the outputs need to be within the directory of the razel.jsonl file
        let jsonl = "examples/batch.sh.jsonl";
        let cargo_workspace_dir = Path::new(&std::env::var("CARGO_MANIFEST_DIR").unwrap())
            .parent()
            .unwrap()
            .to_path_buf();
        {
            let _change_dir = ChangeDir::new(&cargo_workspace_dir);
            let args = [
                config::EXECUTABLE,
                "import",
                "-o",
                jsonl,
                "examples/batch.sh",
            ];
            let run_args = parse_cli(args.map(Into::into).to_vec(), &mut Razel::new())
                .await
                .unwrap();
            assert!(run_args.is_none());
        }
        test_main(
            vec![config::EXECUTABLE, "exec", "-f", jsonl],
            SchedulerExecStats {
                succeeded: 9,
                ..Default::default()
            },
            9,
            None,
        )
        .await;
        std::fs::remove_file(cargo_workspace_dir.join(jsonl)).unwrap();
    }

    #[tokio::test]
    #[serial]
    async fn exec_rejects_batch_sh() {
        let args = [config::EXECUTABLE, "exec", "-f", "examples/batch.sh"];
        let err = parse_cli(args.map(Into::into).to_vec(), &mut Razel::new())
            .await
            .err()
            .unwrap();
        assert!(err.to_string().contains("razel import"), "{err}");
    }

    const RAZEL_JSONL_EXP_SUCCEEDED: usize = 12;
    const RAZEL_JSONL_EXP_CACHED: usize = 10;

    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    #[serial]
    async fn exec_razel_jsonl() {
        test_main(
            vec![config::EXECUTABLE, "exec", "-f", "examples/razel.jsonl"],
            SchedulerExecStats {
                succeeded: RAZEL_JSONL_EXP_SUCCEEDED,
                ..Default::default()
            },
            RAZEL_JSONL_EXP_CACHED,
            None,
        )
        .await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    #[serial]
    async fn exec_razel_jsonl_with_no_cache_tag() {
        test_main(
            vec![config::EXECUTABLE, "exec", "-f", "examples/razel.jsonl"],
            SchedulerExecStats {
                succeeded: RAZEL_JSONL_EXP_SUCCEEDED,
                ..Default::default()
            },
            RAZEL_JSONL_EXP_CACHED - 1,
            Some(("d.csv", Tag::NoCache)),
        )
        .await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    #[serial]
    async fn exec_razel_jsonl_with_no_sandbox_tag() {
        test_main(
            vec![config::EXECUTABLE, "exec", "-f", "examples/razel.jsonl"],
            SchedulerExecStats {
                succeeded: RAZEL_JSONL_EXP_SUCCEEDED,
                ..Default::default()
            },
            RAZEL_JSONL_EXP_CACHED - 1, // no-sandbox should set no-cache
            Some(("d.csv", Tag::NoSandbox)),
        )
        .await;
    }
}
