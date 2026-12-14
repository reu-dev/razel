use crate::replace_path_in_args;
use crate::types::{
    File, RazelJson, RazelJsonCommand, RazelJsonTask, Target, TargetId, TargetKind,
};
use anyhow::{Context, Result, anyhow};
use itertools::chain;
use std::fs;
use std::io::{BufRead, BufReader, BufWriter, Write};
use std::path::Path;

pub trait RazelJsonHandler {
    /// Set the directory to resolve relative paths of input/output files
    fn set_workspace_dir(&mut self, dir: &Path);
    fn push_json(&mut self, json: RazelJson) -> Result<TargetId>;
}

impl RazelJson {
    pub fn read(path: &str, handler: &mut impl RazelJsonHandler) -> Result<()> {
        handler.set_workspace_dir(Path::new(path).parent().unwrap());
        let file = BufReader::new(
            fs::File::open(path).with_context(|| anyhow!("failed to open {path:?}"))?,
        );
        for (line_number, line_result) in file.lines().enumerate() {
            let line = line_result?;
            let line_trimmed = line.trim();
            if line_trimmed.is_empty() || line_trimmed.starts_with("//") {
                continue;
            }
            let json: RazelJson = serde_json::from_str(line_trimmed).with_context(|| {
                format!("failed to parse {path}:{}\n{line_trimmed}", line_number + 1)
            })?;
            handler.push_json(json).with_context(|| {
                format!("failed to push {path}:{}\n{line_trimmed}", line_number + 1)
            })?;
        }
        Ok(())
    }

    pub fn write(targets: &[Target], files: &[File], out_dir: &Path, output: &Path) -> Result<()> {
        let mut writer = BufWriter::new(fs::File::create(output)?);
        for target in targets.iter() {
            let json = match &target.kind {
                TargetKind::Command(c) | TargetKind::Wasi(c) => {
                    let output = |x: &Path| {
                        output_path(x, out_dir)
                            .with_context(|| format!("command {:?}", target.name))
                    };
                    RazelJson::Command(RazelJsonCommand {
                        name: target.name.clone(),
                        executable: executable_wo_out_dir(&c.executable, target, files, out_dir),
                        args: args_wo_out_dir(&c.args, target, files, out_dir),
                        env: c.env.clone(),
                        inputs: target
                            .inputs
                            .iter()
                            .map(|x| maybe_strip_prefix(&files[*x].path, out_dir))
                            .collect(),
                        // stdout/stderr files are not listed in outputs, like in the APIs
                        outputs: target
                            .outputs
                            .iter()
                            .map(|x| &files[*x].path)
                            .filter(|x| {
                                Some(*x) != c.stdout_file.as_ref()
                                    && Some(*x) != c.stderr_file.as_ref()
                            })
                            .map(|x| output(x))
                            .collect::<Result<_>>()?,
                        stdout: c.stdout_file.as_deref().map(output).transpose()?,
                        stderr: c.stderr_file.as_deref().map(output).transpose()?,
                        deps: target
                            .deps
                            .iter()
                            .map(|x| targets[*x].name.clone())
                            .collect(),
                        tags: target.tags.clone(),
                        worker: target.worker.clone(),
                    })
                }
                TargetKind::Task(t) | TargetKind::HttpRemoteExecTask(t) => {
                    // args: ["task", <task>, <args>...]
                    RazelJson::Task(RazelJsonTask {
                        name: target.name.clone(),
                        task: t.args[1].clone(),
                        args: args_wo_out_dir(&t.args[2..], target, files, out_dir),
                        tags: target.tags.clone(),
                    })
                }
            };
            writer.write_all(&serde_json::to_vec(&json)?)?;
            writer.write_all(b"\n")?;
        }
        writer.flush()?;
        Ok(())
    }
}

/// Returns the path of an output file without the out_dir prefix.
///
/// Outputs outside the directory of the razel.jsonl file can't be written.
fn output_path(path: &Path, out_dir: &Path) -> Result<String> {
    let path = path.strip_prefix(out_dir).map_err(|_| {
        anyhow!("output file must be within the directory of the razel.jsonl file: {path:?}")
    })?;
    Ok(path.to_string_lossy().to_string())
}

fn maybe_strip_prefix(path: &Path, prefix: &Path) -> String {
    path.strip_prefix(prefix)
        .unwrap_or(path)
        .to_string_lossy()
        .to_string()
}

/// Reverts the out_dir prefix of an executable created by another target.
///
/// Prefixes `./` if needed, to not resolve it as system executable when reading.
fn executable_wo_out_dir(
    executable: &str,
    target: &Target,
    files: &[File],
    out_dir: &Path,
) -> String {
    // with an empty out_dir, strip_prefix() would always succeed, e.g. `diff` would become `./diff`
    if out_dir.as_os_str().is_empty() {
        return executable.into();
    }
    let Some(path) = target
        .executables
        .first()
        .and_then(|x| files[*x].path.strip_prefix(out_dir).ok())
    else {
        return executable.into();
    };
    if path.components().count() == 1 {
        format!("./{}", path.to_str().unwrap())
    } else {
        path.to_str().unwrap().into()
    }
}

/// Reverts the out_dir prefix of file paths in args.
fn args_wo_out_dir(
    args: &[String],
    target: &Target,
    files: &[File],
    out_dir: &Path,
) -> Vec<String> {
    let mut args = args.to_vec();
    for file in chain!(&target.inputs, &target.outputs).map(|x| &files[*x]) {
        if let Ok(path) = file.path.strip_prefix(out_dir) {
            replace_path_in_args(
                &mut args,
                file.path.to_str().unwrap(),
                path.to_str().unwrap(),
            );
        }
    }
    args
}
