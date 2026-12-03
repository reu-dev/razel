use crate::force_remove_file_std;
use anyhow::{Context, Result, bail};
use std::io::{self, ErrorKind};
use std::path::Path;
use tokio::task::spawn_blocking;

/// Force creating a symlink: overwrite existing file and create parent directories
pub async fn force_symlink(src: &Path, dst: &Path) -> Result<()> {
    let (src, dst) = (src.to_path_buf(), dst.to_path_buf());
    spawn_blocking(move || force_symlink_std(&src, &dst)).await?
}

pub fn force_symlink_std(src: &Path, dst: &Path) -> Result<()> {
    force_link_std(src, dst, symlink_file)
        .with_context(|| format!("force_symlink() {src:?} -> {dst:?}"))
}

/// Like [force_symlink_std()], but `src` must already be canonical, e.g. a file in the local CAS
pub fn force_symlink_to_canonical_std(src: &Path, dst: &Path) -> Result<()> {
    force_link_to_canonical_std(src, dst, symlink_file)
        .with_context(|| format!("force_symlink() {src:?} -> {dst:?}"))
}

/// Canonicalizes `src` and links it to `dst`, see [force_link_to_canonical_std()]
pub(crate) fn force_link_std(
    src: &Path,
    dst: &Path,
    link: impl Fn(&Path, &Path) -> io::Result<()>,
) -> Result<()> {
    if src == dst {
        bail!("link dst must not equal src: {src:?}");
    }
    let src_abs = std::fs::canonicalize(src).with_context(|| format!("canonicalize() {src:?}"))?;
    force_link_to_canonical_std(&src_abs, dst, link)
}

/// Links `src_abs` to `dst`: overwrites an existing file and creates parent directories.
///
/// Tries to create the link first and only fixes up on failure, to avoid syscalls in the common case.
pub(crate) fn force_link_to_canonical_std(
    src_abs: &Path,
    dst: &Path,
    link: impl Fn(&Path, &Path) -> io::Result<()>,
) -> Result<()> {
    let mut result = link(src_abs, dst);
    if let Err(e) = &result
        && e.kind() == ErrorKind::NotFound
        && let Some(parent) = dst.parent()
    {
        std::fs::create_dir_all(parent).with_context(|| format!("create_dir_all() {parent:?}"))?;
        result = link(src_abs, dst);
    }
    if let Err(e) = &result
        && e.kind() == ErrorKind::AlreadyExists
    {
        if std::fs::read_link(dst).is_ok_and(|existing| existing == src_abs) {
            return Ok(());
        }
        force_remove_file_std(dst)?;
        result = link(src_abs, dst);
    }
    result.with_context(|| format!("link {src_abs:?} -> {dst:?}"))
}

#[cfg(target_family = "windows")]
fn symlink_file(src: &Path, dst: &Path) -> io::Result<()> {
    std::os::windows::fs::symlink_file(src, dst)
}

#[cfg(target_family = "unix")]
fn symlink_file(src: &Path, dst: &Path) -> io::Result<()> {
    std::os::unix::fs::symlink(src, dst)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::new_tmp_dir;
    use std::fs;

    const FIRST_CONTENT: &str = "FIRST_CONTENT";
    const OTHER_CONTENT: &str = "OTHER_CONTENT";

    #[tokio::test]
    async fn create_recreate_and_modify() {
        let src_dir = new_tmp_dir!();
        let first_src = src_dir.join_and_write_file("first-src-file", FIRST_CONTENT);
        let other_src = src_dir.join_and_write_file("other-src-file", OTHER_CONTENT);
        let dst_dir = new_tmp_dir!();
        let dst = dst_dir.join("dst-dir").join("dst-file");
        // create initial link
        force_symlink(&first_src, &dst).await.unwrap();
        assert_eq!(fs::read_to_string(&first_src).unwrap(), FIRST_CONTENT);
        assert_eq!(fs::read_to_string(&dst).unwrap(), FIRST_CONTENT);
        // recreate with same source
        force_symlink(&first_src, &dst).await.unwrap();
        assert_eq!(fs::read_to_string(&first_src).unwrap(), FIRST_CONTENT);
        assert_eq!(fs::read_to_string(&dst).unwrap(), FIRST_CONTENT);
        // modify to other source
        force_symlink(&other_src, &dst).await.unwrap();
        assert_eq!(fs::read_to_string(&first_src).unwrap(), FIRST_CONTENT);
        assert_eq!(fs::read_to_string(&other_src).unwrap(), OTHER_CONTENT);
        assert_eq!(fs::read_to_string(&dst).unwrap(), OTHER_CONTENT);
    }
}
