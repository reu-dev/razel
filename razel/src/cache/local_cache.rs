use crate::bazel_remote_exec::{ActionResult, message_to_pb_buf};
use crate::cache::DigestData;
use crate::config::LinkType;
use crate::types::{Digest, File};
use crate::{
    force_hardlink_to_canonical_std, force_remove_file, force_remove_file_std,
    force_symlink_to_canonical_std, set_file_readonly_std, write_gitignore,
};
use anyhow::{Context, Result, bail};
use itertools::Itertools;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use tokio::io::AsyncReadExt;
use tokio::task::spawn_blocking;
use tracing::instrument;
use tracing::warn;

#[derive(Clone)]
pub struct LocalCache {
    pub dir: PathBuf,
    ac_dir: PathBuf,
    cas_dir: PathBuf,
}

impl LocalCache {
    pub fn new(dir: PathBuf) -> Result<Self> {
        let ac_dir = dir.join("ac");
        let cas_dir = dir.join("cas");
        std::fs::create_dir_all(&ac_dir)?;
        std::fs::create_dir_all(&cas_dir)?;
        // allows linking CAS files without canonicalizing each path
        let cas_dir = std::fs::canonicalize(&cas_dir)
            .with_context(|| format!("canonicalize() {cas_dir:?}"))?;
        write_gitignore(&dir);
        Ok(Self {
            dir,
            ac_dir,
            cas_dir,
        })
    }

    pub fn cas_path(&self, digest: &impl DigestData) -> PathBuf {
        self.cas_dir.join(digest.hash())
    }

    pub async fn get_action_result(&self, digest: &impl DigestData) -> Option<ActionResult> {
        let path = self.ac_dir.join(digest.hash());
        match Self::try_read_pb_file(&path).await {
            Ok(x) => x,
            Err(x) => {
                warn!("{x:?}");
                force_remove_file(path).await.ok();
                None
            }
        }
    }

    pub async fn push_action_result(
        &self,
        digest: &impl DigestData,
        result: &ActionResult,
    ) -> Result<()> {
        let path = self.ac_dir.join(digest.hash());
        Self::write_pb_file(&path, result)
            .await
            .with_context(|| format!("push_action_result(): {path:?}"))
    }

    pub fn push_action_result_std(&self, digest: &impl DigestData, buf: &[u8]) -> Result<()> {
        let path = self.ac_dir.join(digest.hash());
        std::fs::write(&path, buf).with_context(|| format!("push_action_result(): {path:?}"))
    }

    pub async fn is_blob_cached(&self, digest: &impl DigestData) -> bool {
        let path = self.cas_path(digest);
        let size = digest.size() as u64;
        spawn_blocking(move || Self::is_blob_cached_std(&path, size))
            .await
            .unwrap_or(false)
    }

    fn is_blob_cached_std(path: &Path, exp_size: u64) -> bool {
        if let Ok(metadata) = std::fs::metadata(path) {
            if !metadata.permissions().readonly() {
                // readonly flag was removed - assume file was modified
                force_remove_file_std(path).ok();
                return false;
            }
            let act_size = metadata.len();
            if act_size != exp_size {
                warn!("OutputFile has wrong size (act: {act_size}, exp:{exp_size}): {path:?}");
                force_remove_file_std(path).ok();
                return false;
            }
            true
        } else {
            false
        }
    }

    /// To be called before Self::move_file_into_cache() without mutex lock
    pub async fn prepare_file_to_move(&self, src: &Path) -> Result<()> {
        let src = src.to_path_buf();
        spawn_blocking(move || Self::prepare_file_to_move_std(&src)).await?
    }

    pub fn prepare_file_to_move_std(src: &Path) -> Result<()> {
        set_file_readonly_std(src).with_context(|| format!("Error in set_readonly {src:?}"))
    }

    /// Self::prepare_file_to_move() must have been called before
    #[instrument(skip_all)]
    pub async fn move_file_into_cache(&self, src: &Path, digest: &Digest) -> Result<PathBuf> {
        let this = self.clone();
        let src = src.to_path_buf();
        let digest = digest.clone();
        spawn_blocking(move || this.move_file_into_cache_std(&src, &digest)).await?
    }

    pub fn move_file_into_cache_std(&self, src: &Path, digest: &Digest) -> Result<PathBuf> {
        let dst = self.cas_path(digest);
        tracing::trace!(?src, ?dst);
        match std::fs::rename(src, &dst) {
            Ok(()) => {}
            Err(e) => {
                if !Self::is_blob_cached_std(&dst, digest.size() as u64) {
                    return Err(e).with_context(|| format!("mv {src:?} -> {dst:?}"));
                }
                // behave like src was moved
                force_remove_file_std(src)?;
            }
        }
        Ok(dst)
    }

    #[instrument(skip_all)]
    pub async fn link_output_files_into_out_dir(
        &self,
        files: &[File],
        out_dir: &Path,
    ) -> Result<()> {
        let links = files
            .iter()
            .map(|file| {
                let cas_path = self.cas_path(file.digest.as_ref().unwrap());
                let out_path = out_dir.join(&file.path);
                (cas_path, out_path)
            })
            .collect_vec();
        spawn_blocking(move || {
            for (cas_path, out_path) in links {
                tracing::trace!(?cas_path, ?out_path);
                // cas_path is canonical because cas_dir is
                match crate::config::OUT_DIR_LINK_TYPE {
                    LinkType::Hardlink => force_hardlink_to_canonical_std(&cas_path, &out_path)?,
                    LinkType::Symlink => force_symlink_to_canonical_std(&cas_path, &out_path)?,
                }
            }
            Ok(())
        })
        .await?
    }

    async fn try_read_pb_file<T: prost::Message + Default>(path: &PathBuf) -> Result<Option<T>> {
        let mut file = match tokio::fs::File::open(path).await {
            Ok(file) => file,
            Err(err) => {
                if err.kind() == ErrorKind::NotFound {
                    return Ok(None);
                }
                bail!(err);
            }
        };
        let mut buf = vec![];
        file.read_to_end(&mut buf).await?;
        match T::decode(buf.as_slice()) {
            Ok(x) => Ok(Some(x)),
            Err(x) => bail!(x),
        }
    }

    async fn write_pb_file<T: prost::Message>(path: &PathBuf, msg: &T) -> std::io::Result<()> {
        let buf = message_to_pb_buf(msg);
        tokio::fs::write(path, buf).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::new_tmp_dir;
    use std::time::Duration;

    #[tokio::test]
    async fn move_output_file_into_cache() {
        let src_dir = new_tmp_dir!();
        let src = src_dir.join_and_write_file("some-output-file", "some content");
        let dst_dir = new_tmp_dir!();
        let dst = dst_dir.join("file-in-cache");
        set_file_readonly_std(&src).unwrap();
        let src_mtime = src.metadata().unwrap().modified().unwrap();
        tokio::time::sleep(Duration::from_millis(1500)).await;
        tokio::fs::rename(&src, &dst).await.unwrap();
        assert!(
            tokio::fs::metadata(&dst)
                .await
                .unwrap()
                .permissions()
                .readonly()
        );
        let dst_mtime = dst.metadata().unwrap().modified().unwrap();
        assert_eq!(dst_mtime, src_mtime);
    }
}
