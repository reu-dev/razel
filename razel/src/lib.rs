#![allow(clippy::assigning_clones)] // makes code less readable

#[cfg(feature = "full")]
pub use crate::razel::*;
#[cfg(feature = "full")]
pub use parse_batch::*;
pub use path_utils::*;
pub use rules::*;
#[cfg(feature = "full")]
pub use sandbox::*;
#[cfg(feature = "full")]
pub use scheduler::*;
#[cfg(feature = "full")]
pub use utils::*;

#[cfg(feature = "full")]
pub mod bazel_remote_exec;
#[cfg(feature = "full")]
pub mod cli;
pub mod config;
#[cfg(feature = "full")]
mod parse_batch;
mod path_utils;
#[cfg(feature = "full")]
mod razel;
mod rules;
#[cfg(feature = "full")]
mod sandbox;
#[cfg(feature = "full")]
mod scheduler;
#[cfg(not(target_arch = "wasm32"))]
pub mod targets_builder;

#[cfg(feature = "full")]
pub mod cache {
    pub use cache::*;
    pub use digest::*;
    pub use local_cache::*;
    pub use remote_cache::*;

    #[allow(clippy::module_inception)]
    mod cache;
    mod digest;
    mod local_cache;
    mod remote_cache;
}

#[cfg(feature = "full")]
pub mod executors {
    pub use command::*;
    pub use execution_result::*;
    pub use executor::*;
    pub use task::*;
    pub use task_http_remote_exec::*;
    pub use wasi::*;

    mod command;
    mod execution_result;
    mod executor;
    mod task;
    mod task_http_remote_exec;
    mod wasi;
    mod wasi_ctx;
}

#[cfg(feature = "full")]
pub mod metadata {
    pub use junit_writer::*;
    pub use log_file::*;
    pub use log_writer::*;
    pub use measurements::*;
    pub use profile::*;
    pub use report::*;

    mod graphs;
    mod junit_writer;
    mod log_file;
    mod log_writer;
    mod measurements;
    mod profile;
    mod report;
}

#[cfg(feature = "remote_exec")]
pub mod remote_exec {
    mod client;
    pub mod rpc_endpoint;
    mod rpc_messages;
    mod rpc_utils;

    pub use client::*;
    pub use rpc_messages::*;
    pub use rpc_utils::*;
}

#[cfg(feature = "full")]
pub mod utils {
    pub mod test_utils;
    pub use directories::*;
    pub use file_permissions::*;
    pub use hardlink::*;
    pub use helpers::*;
    pub use resources::*;
    pub use symlink::*;
    pub use worker_utils::*;

    pub mod cmake_file_api;
    pub mod ctest;
    pub mod ctest_json;
    mod directories;
    mod file_permissions;
    pub mod git;
    pub mod git_lfs;
    mod hardlink;
    mod helpers;
    #[cfg_attr(target_os = "linux", path = "resources_linux.rs")]
    #[cfg_attr(not(target_os = "linux"), path = "resources_unimplemented.rs")]
    mod resources;
    mod symlink;
    pub mod tui;
    mod worker_utils;
}

#[cfg(feature = "full")]
pub mod tasks {
    mod cmake;
    mod csv;
    mod git_lfs;
    mod http;
    mod misc;
}

pub mod types {
    pub use dependency_graph::*;
    pub use razel_jsonl::*;
    #[cfg(not(target_arch = "wasm32"))]
    pub use razel_jsonl_io::*;
    pub use result::*;
    pub use tags::*;
    pub use target::*;
    pub use tasks::*;
    pub use worker_tags::*;

    mod dependency_graph;
    mod razel_jsonl;
    #[cfg(not(target_arch = "wasm32"))]
    mod razel_jsonl_io;
    mod result;
    mod tags;
    mod target;
    mod tasks;
    mod worker_tags;
}
