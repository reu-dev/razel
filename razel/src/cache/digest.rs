use crate::bazel_remote_exec::message_to_pb_buf;
use crate::is_executable;
use crate::types::Digest;
use anyhow::{Result, anyhow};
use sha2::Sha256;
use std::io::{ErrorKind, Read};
use std::path::Path;
use tokio::task::spawn_blocking;

pub type MessageDigest = Digest;
pub type BlobDigest = Digest;

/// Large enough to need few read() calls for typical files, small enough for many concurrent digests
const READ_BUFFER_SIZE: usize = 64 * 1024;

impl Digest {
    /// Hashes a file in a single blocking task, also returns if the file is executable
    pub async fn for_path(path: impl AsRef<Path>) -> Result<(Self, bool)> {
        let path = path.as_ref().to_path_buf();
        spawn_blocking(move || {
            let mut file = std::fs::File::open(&path)
                .map_err(|e| anyhow!("Digest::for_path() open() {path:?}: {e}"))?;
            let metadata = file
                .metadata()
                .map_err(|e| anyhow!("Digest::for_path() metadata() {path:?}: {e}"))?;
            let digest = Self::for_reader(&mut file)
                .map_err(|e| anyhow!("Digest::for_path() read() {path:?}: {e}"))?;
            Ok((digest, is_executable(&metadata)))
        })
        .await?
    }

    fn for_reader(reader: &mut impl Read) -> std::io::Result<Self> {
        use sha2::Digest;
        let mut hasher = Sha256::new();
        let mut buffer = vec![0; READ_BUFFER_SIZE];
        let mut len = 0;
        loop {
            let count = match reader.read(&mut buffer) {
                Ok(0) => break,
                Ok(count) => count,
                Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            };
            hasher.update(&buffer[..count]);
            len += count;
        }
        Ok(Self {
            hash: Self::hex(&hasher.finalize()),
            size_bytes: len as i64,
        })
    }

    pub fn for_bytes(bytes: impl AsRef<[u8]>) -> Self {
        use sha2::Digest;
        Self {
            hash: Self::hex(&Sha256::digest(bytes.as_ref())),
            size_bytes: bytes.as_ref().len() as i64,
        }
    }

    pub fn for_message<T: prost::Message>(msg: &T) -> Self {
        Self::for_bytes(message_to_pb_buf(msg))
    }

    pub fn for_string(text: &str) -> Self {
        Self::for_bytes(text.as_bytes())
    }

    fn hex(input: &[u8]) -> String {
        hex::encode(input)
    }
}

pub trait DigestData {
    fn hash(&self) -> &String;
    fn size(&self) -> i64;
}

impl DigestData for Digest {
    fn hash(&self) -> &String {
        &self.hash
    }

    fn size(&self) -> i64 {
        self.size_bytes
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn digest_file_sha256_simple(path: impl AsRef<Path>) -> Result<Digest> {
        use sha2::Digest;
        let bytes = std::fs::read(path)?;
        Ok(super::Digest {
            hash: super::Digest::hex(&Sha256::digest(&bytes)),
            size_bytes: bytes.len() as i64,
        })
    }

    #[tokio::test]
    async fn digest_for_small_file() {
        let path = "../examples/data/a.csv";
        let act = Digest::for_path(&path).await.unwrap().0;
        let exp = digest_file_sha256_simple(path).unwrap();
        assert_eq!(act, exp);
        // check vs: sha256sum examples/data/a.csv line endings
        if act.size_bytes == 18 {
            // examples/data/a.csv has CRLF
            assert_eq!(
                act,
                Digest {
                    hash: "11f5756d3300e967b28969ee86532fe891b0ea42e5ba843bc212fe444cf0f37d".into(),
                    size_bytes: 18,
                }
            );
        } else {
            // examples/data/a.csv has LF line endings
            assert_eq!(
                act,
                Digest {
                    hash: "e0f702d446912234e5767af1db3f8b23b04beade5cdd1ea72d78c4f88c869b80".into(),
                    size_bytes: 16,
                }
            );
        }
    }

    #[tokio::test]
    async fn digest_for_bigger_file() {
        let path = "../Cargo.lock";
        let act = Digest::for_path(&path).await.unwrap().0;
        let exp = digest_file_sha256_simple(path).unwrap();
        assert_eq!(act, exp);
    }

    #[tokio::test]
    async fn digest_for_file_larger_than_buffer() {
        use crate::new_tmp_dir;
        let dir = new_tmp_dir!();
        let len = 2 * READ_BUFFER_SIZE + 123;
        let contents: String = (0..len)
            .map(|i| char::from(b'a' + (i % 26) as u8))
            .collect();
        let path = dir.join_and_write_file("file", &contents);
        let (act, executable) = Digest::for_path(&path).await.unwrap();
        assert_eq!(act, digest_file_sha256_simple(&path).unwrap());
        assert_eq!(act.size_bytes, len as i64);
        assert!(!executable);
    }

    #[test]
    fn digest_for_string() {
        assert_eq!(
            Digest::for_string("Hello World!"),
            Digest {
                // echo -n "Hello World!" | sha256sum
                hash: "7f83b1657ff1fc53b92dc18148a1d65dfc2d4b1fa3d677284addd200126d9069".into(),
                size_bytes: 12,
            }
        );
    }
}
