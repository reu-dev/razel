use crate::{force_link_std, force_link_to_canonical_std};
use anyhow::{Context, Result};
use std::path::Path;
use tokio::task::spawn_blocking;

/// Force creating a hardlink: overwrite existing file and create parent directories
pub async fn force_hardlink(src: &Path, dst: &Path) -> Result<()> {
    let (src, dst) = (src.to_path_buf(), dst.to_path_buf());
    spawn_blocking(move || force_hardlink_std(&src, &dst)).await?
}

pub fn force_hardlink_std(src: &Path, dst: &Path) -> Result<()> {
    force_link_std(src, dst, |src, dst| std::fs::hard_link(src, dst))
        .with_context(|| format!("force_hardlink() {src:?} -> {dst:?}"))
}

/// Like [force_hardlink_std()], but `src` must already be canonical, e.g. a file in the local CAS
pub fn force_hardlink_to_canonical_std(src: &Path, dst: &Path) -> Result<()> {
    force_link_to_canonical_std(src, dst, |src, dst| std::fs::hard_link(src, dst))
        .with_context(|| format!("force_hardlink() {src:?} -> {dst:?}"))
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
        force_hardlink(&first_src, &dst).await.unwrap();
        assert_eq!(fs::read_to_string(&first_src).unwrap(), FIRST_CONTENT);
        assert_eq!(fs::read_to_string(&dst).unwrap(), FIRST_CONTENT);
        // recreate with same source
        force_hardlink(&first_src, &dst).await.unwrap();
        assert_eq!(fs::read_to_string(&first_src).unwrap(), FIRST_CONTENT);
        assert_eq!(fs::read_to_string(&dst).unwrap(), FIRST_CONTENT);
        // modify to other source
        force_hardlink(&other_src, &dst).await.unwrap();
        assert_eq!(fs::read_to_string(&first_src).unwrap(), FIRST_CONTENT);
        assert_eq!(fs::read_to_string(&other_src).unwrap(), OTHER_CONTENT);
        assert_eq!(fs::read_to_string(&dst).unwrap(), OTHER_CONTENT);
    }
}
