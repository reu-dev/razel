use crate::SandboxDir;
use crate::bazel_remote_exec::{ActionResult, OutputFile, message_to_pb_buf};
use crate::cache::{BlobDigest, GrpcRemoteCache, LocalCache, MessageDigest};
use crate::types::{CacheHit, DigestHash, File};
use anyhow::{Context, Result, bail};
use itertools::Itertools;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;
use tokio::task::spawn_blocking;
use tonic::transport::Uri;
use tracing::info;

#[derive(Clone)] // TODO is Cache::clone() a good idea?
pub struct Cache {
    out_dir: PathBuf,
    local_cache: LocalCache,
    remote_cache: Option<GrpcRemoteCache>,
    /// Only cache commands with: output size / exec time < threshold [kilobyte / s]
    remote_cache_threshold: Option<u32>,
    cas_states: Arc<Mutex<HashMap<DigestHash, CacheState>>>,
}

impl Cache {
    pub fn new(cache_dir: PathBuf, out_dir: PathBuf) -> Result<Self> {
        let local_cache =
            LocalCache::new(cache_dir).with_context(|| "Failed to create local cache")?;
        if out_dir.starts_with(&local_cache.dir) {
            bail!("out_dir should not be within cache dir: {:?}", out_dir);
        }
        Ok(Self {
            out_dir,
            local_cache,
            remote_cache: None,
            remote_cache_threshold: None,
            cas_states: Arc::new(Mutex::new(Default::default())),
        })
    }

    pub fn dir(&self) -> &PathBuf {
        &self.local_cache.dir
    }

    pub fn cas_path(&self, digest: &BlobDigest) -> PathBuf {
        self.local_cache.cas_path(digest)
    }

    /// Use the first available remote cache. Ignore connection failures because remote caching is optional.
    pub async fn connect_remote_cache(
        &mut self,
        urls: &[String],
        remote_cache_threshold: Option<u32>,
    ) -> Result<bool> {
        for url in urls.iter().filter(|x| !x.is_empty()) {
            let uri: Uri = url
                .parse()
                .with_context(|| format!("remote cache: {url}"))
                .context(
                    "remote cache should be an URI, e.g. grpc://localhost:9092[/instance_name]",
                )?;
            match uri.scheme_str() {
                Some("grpc") => match GrpcRemoteCache::new(uri, &self.local_cache.dir).await {
                    Ok(x) => {
                        self.remote_cache = Some(x);
                        self.remote_cache_threshold = remote_cache_threshold;
                        info!("connected to remote cache: {url}");
                        return Ok(true);
                    }
                    _ => {
                        info!("failed to connect to remote cache: {url}");
                    }
                },
                _ => bail!("only grpc remote caches are supported: {url}"),
            }
        }
        Ok(false)
    }

    pub async fn get_action_result(
        &mut self,
        digest: &MessageDigest,
        use_remote_cache: bool,
    ) -> Option<(ActionResult, CacheHit)> {
        let remote_cache = self.remote_cache.as_ref().filter(|_| use_remote_cache);
        let (action_result, mut cache_hit) =
            if let Some(x) = self.local_cache.get_action_result(digest).await {
                (x, CacheHit::Local)
            } else {
                let remote_cache = remote_cache?;
                let x = remote_cache.get_action_result(digest.clone()).await?;
                self.local_cache.push_action_result(digest, &x).await.ok()?;
                (x, CacheHit::Remote)
            };
        if action_result.output_files.is_empty() {
            return Some((action_result, cache_hit));
        }
        let to_download = self.get_files_to_download(&action_result).await;
        if to_download.is_empty() {
            return Some((action_result, cache_hit));
        }
        let remote_cache = self.remote_cache.as_ref().filter(|_| use_remote_cache)?;
        if self.is_output_size_above_remote_cache_threshold(&action_result) {
            return None;
        }
        let downloaded = remote_cache
            .download_and_store_blobs(&to_download)
            .await
            .ok()?;
        if downloaded.is_empty() {
            return None;
        }
        self.move_downloaded_files_to_cas(&downloaded).await.ok()?;
        if cache_hit == CacheHit::Local {
            cache_hit = CacheHit::Mixed;
        }
        (downloaded.len() == to_download.len()).then_some((action_result, cache_hit))
    }

    async fn move_downloaded_files_to_cas(
        &mut self,
        files: &Vec<(BlobDigest, PathBuf)>,
    ) -> Result<()> {
        // store all downloaded files even if incomplete, might be used by other action
        for (_, path) in files {
            self.local_cache.prepare_file_to_move(path).await?;
        }
        let mut cas_states = self.cas_states.lock().await;
        for (digest, path) in files {
            let cas_state = cas_states
                .entry(digest.hash.clone())
                .or_insert(CacheState::New);
            if *cas_state != CacheState::New {
                continue;
            }
            self.local_cache.move_file_into_cache(path, digest).await?;
            *cas_state = CacheState::DownloadedFromRemoteCache;
        }
        Ok(())
    }

    async fn get_files_to_download<'a>(&mut self, result: &'a ActionResult) -> Vec<&'a OutputFile> {
        let mut missing = Vec::with_capacity(result.output_files.len());
        let mut cas_states = self.cas_states.lock().await;
        for file in &result.output_files {
            let Some(digest) = &file.digest else {
                // TODO handle when reading ActionResult
                panic!("OutputFile has no digest: {}", file.path);
            };
            if cas_states.contains_key(&digest.hash) {
                continue;
            }
            if self.local_cache.is_blob_cached(digest).await {
                cas_states.insert(digest.hash.clone(), CacheState::LocallyCached);
            } else {
                missing.push(file);
            }
        }
        missing
    }

    pub async fn push(
        &mut self,
        message_digest: &MessageDigest,
        action_result: &ActionResult,
        sandbox_dir: &SandboxDir,
        use_remote_cache: bool,
    ) -> Result<()> {
        let files = self.files_to_push(action_result, sandbox_dir);
        // without mutex lock
        let files = {
            let local_cache = self.local_cache.clone();
            let message_digest = message_digest.clone();
            let action_result_buf = message_to_pb_buf(action_result);
            spawn_blocking(move || {
                for file in &files {
                    if file.out_path.is_symlink() {
                        bail!("output file must not be a symlink: {:?}", file.out_path);
                    }
                    LocalCache::prepare_file_to_move_std(&file.out_path)?;
                }
                local_cache.push_action_result_std(&message_digest, &action_result_buf)?;
                Ok(files)
            })
            .await??
        };
        let mut remote_cache = self.remote_cache.as_ref().filter(|_| use_remote_cache);
        if let Some(remote_cache) = remote_cache {
            remote_cache.push_action_result(message_digest.clone(), action_result.clone());
        }
        if self.is_output_size_above_remote_cache_threshold(action_result) {
            // just skip uploading to cas, ac upload is still useful, e.g. files might already be cached
            remote_cache.take();
        }
        let mut cas_states = self.cas_states.lock().await;
        let to_move = files
            .iter()
            .filter(|file| {
                cas_states
                    .get(&file.digest.hash)
                    .is_none_or(|x| *x == CacheState::New)
            })
            .unique_by(|file| &file.digest.hash)
            .map(|file| (file.out_path.clone(), file.digest.clone()))
            .collect_vec();
        if !to_move.is_empty() {
            let local_cache = self.local_cache.clone();
            spawn_blocking(move || -> Result<_> {
                for (out_path, digest) in to_move {
                    local_cache
                        .move_file_into_cache_std(&out_path, &digest)
                        .context("move_output_file_into_cache()")?;
                }
                Ok(())
            })
            .await??;
        }
        for file in files {
            let cas_state = cas_states
                .entry(file.digest.hash.clone())
                .or_insert(CacheState::New);
            if *cas_state == CacheState::New {
                // moved above
                *cas_state = CacheState::LocallyCreatedButNotUploaded;
            }
            if cas_state.is_upload_needed()
                && let Some(remote_cache) = remote_cache
            {
                remote_cache.push_blob(file.digest, file.cas_path);
                *cas_state = CacheState::LocallyCreatedAndUploaded;
            }
        }
        Ok(())
    }

    fn files_to_push(
        &self,
        action_result: &ActionResult,
        sandbox_dir: &SandboxDir,
    ) -> Vec<PushFileData> {
        action_result
            .output_files
            .iter()
            .map(|file| PushFileData {
                digest: file.digest.as_ref().unwrap().into(),
                out_path: sandbox_dir.join(&file.path),
                cas_path: self.local_cache.cas_path(file.digest.as_ref().unwrap()),
            })
            .collect_vec()
    }

    // TODO integrate in other functions?
    pub async fn link_output_files_into_out_dir(&self, files: &[File]) -> Result<()> {
        self.local_cache
            .link_output_files_into_out_dir(files, &self.out_dir)
            .await
    }

    fn is_output_size_above_remote_cache_threshold(&self, action_result: &ActionResult) -> bool {
        let Some(threshold) = self.remote_cache_threshold else {
            return false;
        };
        let Some(exec_duration) = action_result
            .execution_metadata
            .as_ref()
            .and_then(|x| x.virtual_execution_duration.as_ref())
            .map(|x| Duration::new(x.seconds as u64, x.nanos as u32).as_secs_f32())
        else {
            return false;
        };
        Self::get_output_size(action_result) as f32 / exec_duration > threshold as f32 * 1000.0
    }

    fn get_output_size(action_result: &ActionResult) -> u64 {
        action_result
            .output_files
            .iter()
            .map(|x| x.digest.as_ref().unwrap().size_bytes as u64)
            .sum::<u64>()
            + action_result
                .stdout_digest
                .as_ref()
                .map_or(action_result.stdout_raw.len() as u64, |x| {
                    x.size_bytes as u64
                })
            + action_result
                .stderr_digest
                .as_ref()
                .map_or(action_result.stderr_raw.len() as u64, |x| {
                    x.size_bytes as u64
                })
    }
}

#[derive(Debug, PartialEq, Eq)]
enum CacheState {
    New,
    /// created or downloaded by another process
    LocallyCached,
    DownloadedFromRemoteCache,
    LocallyCreatedButNotUploaded,
    LocallyCreatedAndUploaded,
}

impl CacheState {
    fn is_upload_needed(&self) -> bool {
        match *self {
            CacheState::New => true,
            CacheState::LocallyCached => false,
            CacheState::DownloadedFromRemoteCache => false,
            CacheState::LocallyCreatedButNotUploaded => true,
            CacheState::LocallyCreatedAndUploaded => false,
        }
    }
}

struct PushFileData {
    digest: BlobDigest,
    out_path: PathBuf,
    cas_path: PathBuf,
}
