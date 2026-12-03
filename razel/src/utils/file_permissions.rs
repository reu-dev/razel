use anyhow::{Context, Result};
use std::fs::Metadata;
use std::io::ErrorKind;
use std::path::Path;
use tokio::fs::File;
use tokio::task::spawn_blocking;

#[cfg(target_family = "unix")]
pub fn is_executable(metadata: &Metadata) -> bool {
    use std::os::unix::fs::PermissionsExt;
    metadata.permissions().mode() & 0o100 != 0
}

#[cfg(not(target_family = "unix"))]
pub fn is_executable(_metadata: &Metadata) -> bool {
    false
}

#[cfg(target_family = "unix")]
pub async fn make_file_executable(file: &File) -> Result<()> {
    use std::os::unix::fs::PermissionsExt;
    let mut permissions = file.metadata().await?.permissions();
    let mode = permissions.mode() | 0o700;
    permissions.set_mode(mode);
    file.set_permissions(permissions).await?;
    Ok(())
}

#[cfg(not(target_family = "unix"))]
pub async fn make_file_executable(_file: &File) -> Result<()> {
    Ok(())
}

pub fn set_file_readonly_std(path: &Path) -> Result<()> {
    let mut perms = std::fs::metadata(path)?.permissions();
    perms.set_readonly(true);
    std::fs::set_permissions(path, perms)?;
    Ok(())
}

pub async fn force_remove_file(path: impl AsRef<Path>) -> Result<()> {
    let path = path.as_ref().to_path_buf();
    spawn_blocking(move || force_remove_file_std(path)).await?
}

/// Removes a file, also if it is readonly (Windows). Succeeds if the file does not exist.
pub fn force_remove_file_std(path: impl AsRef<Path>) -> Result<()> {
    let path = path.as_ref();
    match std::fs::remove_file(path) {
        Ok(()) => {}
        Err(e) if e.kind() == ErrorKind::NotFound => {}
        Err(_) => {
            if let Ok(metadata) = std::fs::metadata(path) {
                drop_readonly_flag_std(path, metadata)
                    .with_context(|| format!("drop_readonly_flag() {path:?}"))?;
                std::fs::remove_file(path).with_context(|| format!("remove_file() {path:?}"))?;
            } else {
                // file does not exist
            }
        }
    }
    Ok(())
}

#[cfg(target_family = "unix")]
pub fn drop_readonly_flag_std(path: &Path, metadata: Metadata) -> Result<()> {
    use std::os::unix::fs::PermissionsExt;
    let mut permissions = metadata.permissions();
    let mode = permissions.mode() | 0o600;
    permissions.set_mode(mode);
    std::fs::set_permissions(path, permissions)?;
    Ok(())
}

#[cfg(not(target_family = "unix"))]
pub fn drop_readonly_flag_std(path: &Path, metadata: Metadata) -> Result<()> {
    let mut permissions = metadata.permissions();
    #[allow(clippy::permissions_set_readonly_false)] // this is the non-unix code
    permissions.set_readonly(false);
    std::fs::set_permissions(path, permissions)?;
    Ok(())
}

#[cfg(target_family = "unix")]
pub fn set_file_permissions(file: &std::fs::File, executable: bool, readonly: bool) -> Result<()> {
    use std::os::unix::fs::PermissionsExt;
    let mut permissions = file.metadata()?.permissions();
    if executable {
        let mode = permissions.mode() | 0o700;
        permissions.set_mode(mode);
    }
    permissions.set_readonly(readonly);
    file.set_permissions(permissions)?;
    Ok(())
}

#[cfg(not(target_family = "unix"))]
pub fn set_file_permissions(file: &std::fs::File, _executable: bool, readonly: bool) -> Result<()> {
    let mut permissions = file.metadata()?.permissions();
    permissions.set_readonly(readonly);
    file.set_permissions(permissions)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::new_tmp_dir;

    #[test]
    fn force_remove_readonly_and_missing_file() {
        let dir = new_tmp_dir!();
        let file = dir.join_and_write_file("readonly-file", "content");
        set_file_readonly_std(&file).unwrap();
        force_remove_file_std(&file).unwrap();
        assert!(!file.exists());
        // missing file and missing parent dir
        force_remove_file_std(&file).unwrap();
        force_remove_file_std(dir.join("missing-dir").join("file")).unwrap();
    }
}
