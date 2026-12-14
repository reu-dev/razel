use crate::cli::{CommandArgs, parse_cli_within_file};
use crate::types::RazelJsonCommand;
use crate::types::RazelJsonHandler;
use crate::{ParseCommandResult, Razel, Rules, config, to_slash};
use anyhow::{Context, Result, bail};
use itertools::Itertools;
use std::borrow::Cow;
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::Path;
use tracing::debug;

pub fn parse_command(
    razel: &mut Razel,
    rules: &Rules,
    name: String,
    args: CommandArgs,
) -> Result<()> {
    let CommandArgs {
        rule,
        rules_file,
        inputs,
        outputs,
        command,
    } = args;
    let context = command.join(" ");
    let files = (!inputs.is_empty() || !outputs.is_empty())
        .then_some(ParseCommandResult { inputs, outputs });
    let mut rules = Cow::Borrowed(rules);
    if let Some(rules_file) = rules_file {
        // relative to the batch file, like the other paths of the command
        let workspace_dir = &razel.targets_builder.as_ref().unwrap().workspace_dir;
        rules.to_mut().read(&workspace_dir.join(rules_file))?;
    }
    if let Some(rule) = rule {
        rules
            .to_mut()
            .add(&rule)
            .with_context(|| format!("Invalid rule: {rule}"))?;
    }
    create_command(razel, &rules, name, command, files).context(context)
}

pub fn parse_batch_file(razel: &mut Razel, file_name: &String, rules: &Rules) -> Result<()> {
    razel.set_workspace_dir(Path::new(file_name).parent().unwrap());
    let mut rules = rules.clone();
    let file = File::open(file_name).with_context(|| file_name.clone())?;
    let file_buffered = BufReader::new(file);
    let mut len: usize = 0;
    let mut next_name = None;
    // `/` as separator, for names in razel.jsonl files to be the same on all platforms
    let default_name_prefix = to_slash(Path::new(file_name));
    for (line_number, line) in file_buffered.lines().enumerate() {
        if let Ok(line) = line {
            let line_trimmed = line.trim();
            if let Some(comment) = line_trimmed.strip_prefix("#").map(str::trim_start) {
                if let Some(rule) = comment.strip_prefix("razel:rule") {
                    rules.add(rule.trim())?;
                } else if !comment.contains(' ') {
                    next_name = Some(comment.to_string());
                }
                continue;
            } else if line_trimmed.is_empty() {
                next_name = None;
                continue;
            }
            let name = next_name
                .take()
                .unwrap_or_else(|| format!("{default_name_prefix}:{}", line_number + 1));
            shlex::split(line_trimmed)
                .context("Invalid quoting")
                .and_then(|command_line| {
                    create_command(razel, &rules, name.clone(), command_line, None)
                })
                .with_context(|| line_trimmed.to_string())
                .with_context(|| format!("Failed to add command: {name}"))?;
            len += 1;
        }
    }
    debug!("Added {len} commands from {file_name}");
    Ok(())
}

fn create_command(
    razel: &mut Razel,
    rules: &Rules,
    name: String,
    mut command_line: Vec<String>,
    files: Option<ParseCommandResult>,
) -> Result<()> {
    let executable = command_line.first().unwrap();
    if executable.strip_suffix(".exe").unwrap_or(executable) == config::EXECUTABLE {
        if files.is_some() {
            bail!("input/output files can't be specified for nested razel command");
        }
        return parse_cli_within_file(razel, rules, command_line, name, vec![]);
    }
    let (stdout, stderr) = parse_redirects(&mut command_line)?;
    let mut i = command_line.into_iter();
    let executable = i.next().unwrap();
    let args = i.collect_vec();
    let ParseCommandResult { inputs, outputs } = match files {
        Some(x) => x,
        None => rules.eval_command(&executable, &args)?.unwrap_or_default(),
    };
    razel.push_json_command(RazelJsonCommand {
        name,
        executable,
        args,
        env: Default::default(),
        inputs,
        outputs,
        stdout,
        stderr,
        deps: vec![],
        tags: vec![],
        worker: vec![],
    })?;
    Ok(())
}

/// Parse and drop stdout/stderr redirects from a command line
fn parse_redirects(cmd: &mut Vec<String>) -> Result<(Option<String>, Option<String>)> {
    let mut stdout = None;
    let mut stderr = None;
    // [executable, redirect, file]
    let mut r = 1;
    while r < cmd.len() {
        let arg = cmd[cmd.len() - r].as_str();
        match arg {
            ">" | "1>" => {
                if r != 2 {
                    bail!("Redirect in wrong position: {arg}");
                }
                if stdout.replace(cmd.pop().unwrap()).is_some() {
                    bail!("Multiple stdout redirects are not supported.")
                }
            }
            "2>" => {
                if r != 2 {
                    bail!("Redirect in wrong position: {arg}");
                }
                if stderr.replace(cmd.pop().unwrap()).is_some() {
                    bail!("Multiple stderr redirects are not supported.")
                }
            }
            ">>" | "1>>" | "2>>" | "&2>" => bail!("Redirect is not supported: {arg}"),
            _ => {
                r += 1;
                continue;
            }
        }
        cmd.pop();
        r = 1;
    }
    Ok((stdout, stderr))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::new_tmp_dir;
    use std::path::PathBuf;

    #[test]
    fn batch_file_rule_applies_to_razel_command() {
        let dir = new_tmp_dir!();
        let file = dir.join_and_write_file(
            "batch.sh",
            "# razel:rule copy <in> <out>\n# copy-in\nrazel command -- copy.wasm in out\n",
        );
        let mut razel = Razel::new();
        parse_batch_file(
            &mut razel,
            &file.to_str().unwrap().to_string(),
            &Rules::new(),
        )
        .unwrap();
        let target = &razel.targets_builder.as_ref().unwrap().targets[0];
        assert_eq!(target.name, "copy-in");
        assert_eq!(target.inputs.len(), 1);
        assert_eq!(target.outputs.len(), 1);
    }

    #[test]
    fn wasi_command_line_round_trip() {
        let mut razel = Razel::new();
        razel
            .push_json_command(RazelJsonCommand {
                name: "a".into(),
                executable: "x.wasm".into(),
                args: vec!["-i".into(), "in".into(), "out".into()],
                env: Default::default(),
                inputs: vec!["in".into()],
                outputs: vec!["out".into()],
                stdout: Some("stdout".into()),
                stderr: None,
                deps: vec![],
                tags: vec![],
                worker: vec![],
            })
            .unwrap();
        let builder = razel.targets_builder.as_ref().unwrap();
        let command_line = builder.targets[0].command_line_with_redirects(&builder.files);
        let out = |x: &str| builder.out_dir.join(x).to_str().unwrap().to_string();
        assert_eq!(
            command_line.join(" "),
            format!(
                "razel command -i in -o {} -- ./x.wasm -i in {} > {}",
                out("out"),
                out("out"),
                out("stdout")
            )
        );
        let mut reparsed = Razel::new();
        parse_cli_within_file(
            &mut reparsed,
            &Rules::new(),
            command_line,
            "b".into(),
            vec![],
        )
        .unwrap();
        let files_of = |razel: &Razel| {
            let builder = razel.targets_builder.as_ref().unwrap();
            let target = &builder.targets[0];
            let paths = |ids: &[usize]| {
                ids.iter()
                    .map(|x| builder.files[*x].path.clone())
                    .collect_vec()
            };
            (
                target.kind.args_with_executable(),
                paths(&target.inputs),
                paths(&target.outputs),
            )
        };
        assert_eq!(files_of(&reparsed), files_of(&razel));
    }

    #[test]
    fn command_rules_file() {
        let dir = new_tmp_dir!();
        let rules_file = dir.join_and_write_file(
            "rules.txt",
            "# comment\ntool -o <out> <in>...\n\ngen <> <out>\n",
        );
        let mut razel = Razel::new();
        for (i, command) in [vec!["tool", "a", "b", "-o", "c"], vec!["gen", "x", "d"]]
            .into_iter()
            .enumerate()
        {
            let args = CommandArgs {
                rule: None,
                rules_file: Some(rules_file.clone()),
                inputs: vec![],
                outputs: vec![],
                command: command.into_iter().map(Into::into).collect(),
            };
            parse_command(&mut razel, &Rules::new(), i.to_string(), args).unwrap();
        }
        let builder = razel.targets_builder.as_ref().unwrap();
        let paths = |ids: &[usize]| {
            ids.iter()
                .map(|x| builder.files[*x].path.clone())
                .collect_vec()
        };
        let out = |x: &str| builder.out_dir.join(x);
        assert_eq!(
            paths(&builder.targets[0].inputs),
            ["a", "b"].map(PathBuf::from)
        );
        assert_eq!(paths(&builder.targets[0].outputs), [out("c")]);
        assert_eq!(paths(&builder.targets[1].inputs), Vec::<PathBuf>::new());
        assert_eq!(paths(&builder.targets[1].outputs), [out("d")]);
    }

    /// The rules file of a razel command within a batch file is relative to the batch file.
    #[test]
    fn batch_file_command_rules_file_in_sub_dir() {
        let dir = new_tmp_dir!();
        dir.join_and_write_file("sub/rules.txt", "tool <in> <out>\n");
        let file = dir.join_and_write_file(
            "sub/batch.sh",
            "razel command --rules-file rules.txt -- tool a b\n",
        );
        let mut razel = Razel::new();
        parse_batch_file(
            &mut razel,
            &file.to_str().unwrap().to_string(),
            &Rules::new(),
        )
        .unwrap();
        let target = &razel.targets_builder.as_ref().unwrap().targets[0];
        assert_eq!(target.inputs.len(), 1);
        assert_eq!(target.outputs.len(), 1);
    }

    #[test]
    fn batch_file_quoted_rule_arg() {
        let dir = new_tmp_dir!();
        let file = dir.join_and_write_file(
            "batch.sh",
            "razel command -r \"copy <in> <out>\" -- copy.wasm in out\n",
        );
        let mut razel = Razel::new();
        parse_batch_file(
            &mut razel,
            &file.to_str().unwrap().to_string(),
            &Rules::new(),
        )
        .unwrap();
        let target = &razel.targets_builder.as_ref().unwrap().targets[0];
        assert_eq!(target.inputs.len(), 1);
        assert_eq!(target.outputs.len(), 1);
    }
}
