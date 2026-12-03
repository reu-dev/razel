use crate::config::LinkType;
use anyhow::bail;
use anyhow::{Context, Result};
use async_trait::async_trait;
use itertools::Itertools;
use std::ffi::OsStr;
use std::fs;
use std::path::{Path, PathBuf};
use tokio::task::spawn_blocking;

pub type BoxedSandbox = Box<dyn Sandbox + Send>;

#[async_trait]
pub trait Sandbox {
    fn dir(&self) -> SandboxDir;

    /// Create tmp dir, link inputs and create output directories
    async fn create(&self, outputs: &[PathBuf]) -> Result<&PathBuf>;

    async fn move_output_files_into_out_dir(&self, output_paths: &[PathBuf]) -> Result<()>;

    /// Remove tmp dir
    async fn destroy(&self) -> Result<()>;
}

/// TODO sandbox does not stop writing to input files
#[derive(Debug)]
pub struct TmpDirSandbox {
    ws_dir: PathBuf,
    tmp_dir: PathBuf,
    inputs: Vec<PathBuf>,
}

impl TmpDirSandbox {
    pub fn cleanup(base_dir: &Path) {
        std::fs::remove_dir_all(base_dir).ok();
    }

    pub fn new(ws_dir: PathBuf, base_dir: &Path, command_id: &str, inputs: Vec<PathBuf>) -> Self {
        Self {
            ws_dir,
            tmp_dir: base_dir.join(command_id),
            inputs,
        }
    }

    fn create_std(
        ws_dir: &Path,
        tmp_dir: &Path,
        inputs: &[PathBuf],
        outputs: &[PathBuf],
    ) -> Result<()> {
        fs::create_dir_all(tmp_dir)
            .with_context(|| format!("Failed to create sandbox dir: {tmp_dir:?}"))?;
        for input in inputs {
            if input.is_absolute() || input.starts_with("..") {
                bail!("TmpDirSandbox input file has scary path: {input:?}");
            }
            let ws_path = ws_dir.join(input);
            let tmp_path = tmp_dir.join(input);
            match crate::config::SANDBOX_LINK_TYPE {
                LinkType::Hardlink => crate::force_hardlink_std(&ws_path, &tmp_path),
                LinkType::Symlink => crate::force_symlink_std(&ws_path, &tmp_path),
            }
            .with_context(|| format!("link input file into sandbox: {ws_path:?} -> {tmp_path:?}"))?
        }
        create_output_dirs(tmp_dir, outputs)
    }
}

fn create_output_dirs(tmp_dir: &Path, outputs: &[PathBuf]) -> Result<()> {
    for dir in outputs
        .iter()
        .filter_map(|x| x.parent())
        .filter(|x| !x.as_os_str().is_empty())
        .unique()
    {
        let dir = tmp_dir.join(dir);
        fs::create_dir_all(&dir)
            .with_context(|| format!("Failed to create sandbox output dir: {dir:?}"))?;
    }
    Ok(())
}

#[async_trait]
impl Sandbox for TmpDirSandbox {
    fn dir(&self) -> SandboxDir {
        SandboxDir::new(Some(self.tmp_dir.clone()))
    }

    async fn create(&self, outputs: &[PathBuf]) -> Result<&PathBuf> {
        let ws_dir = self.ws_dir.clone();
        let tmp_dir = self.tmp_dir.clone();
        let inputs = self.inputs.clone();
        let outputs = outputs.to_vec();
        spawn_blocking(move || Self::create_std(&ws_dir, &tmp_dir, &inputs, &outputs)).await??;
        Ok(&self.tmp_dir)
    }

    async fn move_output_files_into_out_dir(&self, output_paths: &[PathBuf]) -> Result<()> {
        let ws_dir = self.ws_dir.clone();
        let tmp_dir = self.tmp_dir.clone();
        let output_paths = output_paths.to_vec();
        spawn_blocking(move || {
            for output in output_paths {
                let ws_path = ws_dir.join(&output);
                let tmp_path = tmp_dir.join(&output);
                fs::rename(&tmp_path, &ws_path).with_context(|| {
                    format!("move_output_files_into_out_dir {tmp_path:?} -> {output:?}")
                })?;
            }
            Ok(())
        })
        .await?
    }

    async fn destroy(&self) -> Result<()> {
        tokio::fs::remove_dir_all(&self.tmp_dir)
            .await
            .with_context(|| format!("Failed to remove sandbox dir: {:?}", self.tmp_dir))?;
        Ok(())
    }
}

#[derive(Debug)]
pub struct WasiSandbox {
    tmp_dir_sandbox: TmpDirSandbox,
    inputs: Vec<(PathBuf, Option<PathBuf>)>,
}

impl WasiSandbox {
    pub fn new(
        ws_dir: PathBuf,
        base_dir: &Path,
        command_id: &str,
        inputs: Vec<(PathBuf, Option<PathBuf>)>,
    ) -> Self {
        Self {
            tmp_dir_sandbox: TmpDirSandbox::new(ws_dir, base_dir, command_id, vec![]),
            inputs,
        }
    }
}

#[async_trait]
impl Sandbox for WasiSandbox {
    fn dir(&self) -> SandboxDir {
        self.tmp_dir_sandbox.dir()
    }

    async fn create(&self, outputs: &[PathBuf]) -> Result<&PathBuf> {
        let ws_dir = self.tmp_dir_sandbox.ws_dir.clone();
        let tmp_dir = self.tmp_dir_sandbox.tmp_dir.clone();
        let inputs = self.inputs.clone();
        let outputs = outputs.to_vec();
        spawn_blocking(move || {
            fs::create_dir_all(&tmp_dir)
                .with_context(|| format!("Failed to create sandbox dir: {tmp_dir:?}"))?;
            for (input, cas_path) in &inputs {
                if input.is_absolute() || input.starts_with("..") {
                    bail!("WasiSandbox input file has scary path: {input:?}");
                }
                let src = if let Some(cas_path) = cas_path {
                    cas_path.to_path_buf()
                } else {
                    ws_dir.join(input)
                };
                hardlink_or_copy(&src, &tmp_dir.join(input))?;
            }
            create_output_dirs(&tmp_dir, &outputs)
        })
        .await??;
        Ok(&self.tmp_dir_sandbox.tmp_dir)
    }

    async fn move_output_files_into_out_dir(&self, output_paths: &[PathBuf]) -> Result<()> {
        self.tmp_dir_sandbox
            .move_output_files_into_out_dir(output_paths)
            .await
    }

    async fn destroy(&self) -> Result<()> {
        self.tmp_dir_sandbox.destroy().await
    }
}

/// Hardlinks `src` to `dst`, copies it if both are on different devices, e.g. with `--cache-dir`
fn hardlink_or_copy(src: &Path, dst: &Path) -> Result<()> {
    let Err(error) = crate::force_hardlink_std(src, dst) else {
        return Ok(());
    };
    let crosses_devices = error
        .chain()
        .filter_map(|x| x.downcast_ref::<std::io::Error>())
        .any(|x| x.kind() == std::io::ErrorKind::CrossesDevices);
    if !crosses_devices {
        return Err(error);
    }
    if let Some(parent) = dst.parent() {
        // force_hardlink_std() creates it only if link() fails with NotFound: on Linux that comes
        // before CrossesDevices, but other platforms might check the device first
        fs::create_dir_all(parent).with_context(|| format!("create_dir_all() {parent:?}"))?;
    }
    fs::copy(src, dst)
        .with_context(|| format!("copy input file into sandbox: {src:?} -> {dst:?}"))?;
    Ok(())
}

#[derive(Debug)]
pub struct WorkspaceDirSandbox {
    dir: PathBuf,
}

impl WorkspaceDirSandbox {
    pub fn new(dir: PathBuf) -> Self {
        Self { dir }
    }
}

#[async_trait]
impl Sandbox for WorkspaceDirSandbox {
    fn dir(&self) -> SandboxDir {
        SandboxDir::new(Some(self.dir.clone()))
    }

    async fn create(&self, _outputs: &[PathBuf]) -> Result<&PathBuf> {
        Ok(&self.dir)
    }

    async fn move_output_files_into_out_dir(&self, _output_paths: &[PathBuf]) -> Result<()> {
        Ok(())
    }

    async fn destroy(&self) -> Result<()> {
        Ok(())
    }
}

#[derive(Debug)]
pub struct SandboxDir {
    pub dir: Option<PathBuf>,
}

impl SandboxDir {
    pub fn new(dir: Option<PathBuf>) -> Self {
        Self { dir }
    }

    pub fn join<S: AsRef<OsStr> + ?Sized>(&self, path: &S) -> PathBuf {
        let path = Path::new(&path);
        self.dir
            .as_ref()
            .map_or_else(|| PathBuf::from(path), |s| s.join(path))
    }
}

impl From<Option<PathBuf>> for SandboxDir {
    fn from(dir: Option<PathBuf>) -> Self {
        Self::new(dir)
    }
}

impl From<PathBuf> for SandboxDir {
    fn from(dir: PathBuf) -> Self {
        Self::new(Some(dir))
    }
}

impl From<&PathBuf> for SandboxDir {
    fn from(dir: &PathBuf) -> Self {
        Self::new(Some(dir.clone()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::new_tmp_dir;
    use crate::test_utils::ensure_files_are_equal;
    use std::fs;

    const OUTPUT_FILE_CONTENT: &str = "OUTPUT_FILE_CONTENT";

    #[tokio::test]
    async fn no_parent() {
        let base_dir = new_tmp_dir!();
        test_sandbox(base_dir.dir(), "Cargo.toml".into(), "output.txt".into()).await;
    }

    #[tokio::test]
    async fn two_parents() {
        let base_dir = new_tmp_dir!();
        test_sandbox(
            base_dir.dir(),
            "src/utils/tui.rs".into(),
            "src/utils/output.rs".into(),
        )
        .await;
    }

    async fn test_sandbox(base_dir: &Path, input: PathBuf, output: PathBuf) {
        let command_id = "0";
        let sandbox = TmpDirSandbox::new(
            PathBuf::from("."),
            base_dir,
            command_id,
            vec![input.clone()],
        );
        let sandbox_dir = sandbox.create(std::slice::from_ref(&output)).await.unwrap();
        let sandbox_input = sandbox_dir.join(&input);
        let sandbox_output = sandbox_dir.join(&output);
        // check input file
        ensure_files_are_equal(input, sandbox_input).unwrap();
        // check output file
        assert!(!sandbox_output.exists());
        fs::write(&sandbox_output, OUTPUT_FILE_CONTENT).unwrap();
        assert_eq!(
            fs::read_to_string(sandbox_output).unwrap(),
            OUTPUT_FILE_CONTENT
        );
        sandbox.destroy().await.unwrap();
    }

    /// All inputs are hardlinked into the WasiSandbox, symlinks (into the cache) are resolved
    #[cfg(target_family = "unix")]
    #[tokio::test]
    async fn wasi_sandbox_links_all_inputs() {
        use std::os::unix::fs::MetadataExt;
        let ws_dir = new_tmp_dir!();
        let cache_dir = new_tmp_dir!();
        let base_dir = new_tmp_dir!();
        let ws_input = "in.txt";
        let out_dir_input = "razel-out/sub/in.txt";
        let output = PathBuf::from("out.txt");
        let ws_file = ws_dir.join_and_write_file(ws_input, "WS");
        let cache_file = cache_dir.join_and_write_file("cas-file", "CACHE");
        // like razel-out links into the cache, absolute because the tmp dirs are relative
        let cache_file = fs::canonicalize(cache_file).unwrap();
        std::os::unix::fs::symlink(&cache_file, ws_dir.join_and_create_parent(out_dir_input))
            .unwrap();
        let sandbox = WasiSandbox::new(
            ws_dir.dir().to_path_buf(),
            base_dir.dir(),
            "0",
            vec![(ws_input.into(), None), (out_dir_input.into(), None)],
        );
        let sandbox_dir = sandbox
            .create(std::slice::from_ref(&output))
            .await
            .unwrap()
            .clone();
        let ino = |path: &Path| fs::symlink_metadata(path).unwrap().ino();
        assert_eq!(ino(&sandbox_dir.join(ws_input)), ino(&ws_file));
        assert_eq!(ino(&sandbox_dir.join(out_dir_input)), ino(&cache_file));
        assert!(sandbox_dir.join(output).parent().unwrap().is_dir());
        sandbox.destroy().await.unwrap();
        assert!(!sandbox_dir.exists());
    }
}
