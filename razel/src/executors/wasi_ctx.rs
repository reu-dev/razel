use crate::normalize_relative_path;
use anyhow::Result;
use std::collections::{HashMap, HashSet};
use std::fmt::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use wasmtime::{AsContextMut, Caller, Engine, Extern, Linker, Memory};
use wasmtime_wasi::p1::wasi_snapshot_preview1::{self, WasiSnapshotPreview1};
use wasmtime_wasi::p1::{WasiP1Ctx, add_to_linker_async};
use wiggle::GuestMemory;

const MODULE: &str = "wasi_snapshot_preview1";
/// fds 0-2 are stdin/stdout/stderr, followed by the preopens in the order they were added
const FIRST_PREOPEN_FD: u32 = 3;
const MAX_DENIALS: usize = 20;

const ERRNO_SUCCESS: i32 = 0;
const ERRNO_ACCES: i32 = 2;
const ERRNO_BADF: i32 = 8;
const ERRNO_ILSEQ: i32 = 25;
const ERRNO_NOENT: i32 = 44;
const ERRNO_NOTSUP: i32 = 58;
const ERRNO_NOTCAPABLE: i32 = 76;

const RIGHTS_FD_WRITE: i64 = 1 << 6;
const OFLAGS_CREAT: i32 = 1 << 0;
const OFLAGS_TRUNC: i32 = 1 << 3;

/// Declared files of a target, paths relative to the workspace
#[derive(Debug, Default)]
pub struct AccessRules {
    inputs: HashSet<PathBuf>,
    outputs: HashSet<PathBuf>,
    /// parent dirs of inputs and outputs, incl. the workspace root ""
    dirs: HashSet<PathBuf>,
}

impl AccessRules {
    pub fn new(inputs: &[PathBuf], outputs: &[PathBuf]) -> Self {
        let normalize_all = |paths: &[PathBuf]| -> HashSet<PathBuf> {
            paths
                .iter()
                .filter_map(|x| normalize_relative_path(x))
                .collect()
        };
        let inputs = normalize_all(inputs);
        let outputs = normalize_all(outputs);
        let dirs = inputs
            .iter()
            .chain(&outputs)
            .flat_map(|x| x.ancestors().skip(1))
            .map(Path::to_path_buf)
            .collect();
        Self {
            inputs,
            outputs,
            dirs,
        }
    }

    fn allows(&self, access: Access, path: &Path) -> bool {
        match access {
            Access::Read => {
                self.inputs.contains(path)
                    || self.outputs.contains(path)
                    || self.dirs.contains(path)
            }
            Access::Write | Access::Delete => self.outputs.contains(path),
            Access::CreateDir => self.dirs.contains(path),
        }
    }

    #[cfg(test)]
    pub fn allows_write(&self, path: &Path) -> bool {
        self.allows(Access::Write, path)
    }
}

#[derive(Clone, Copy, Debug)]
enum Access {
    Read,
    Write,
    Delete,
    CreateDir,
}

impl Access {
    fn verb(self) -> &'static str {
        match self {
            Access::Read => "read",
            Access::Write => "write",
            Access::Delete => "delete",
            Access::CreateDir => "create directory",
        }
    }

    fn reason(self) -> &'static str {
        match self {
            Access::Read => "not declared as input or output",
            Access::Write | Access::Delete => "not declared as output",
            Access::CreateDir => "not a parent directory of a declared file",
        }
    }

    fn errno(self) -> i32 {
        match self {
            Access::Read => ERRNO_NOENT,
            Access::Write | Access::Delete | Access::CreateDir => ERRNO_ACCES,
        }
    }
}

/// Store data of a WASI module execution, incl. the state of the access guard in front of
/// wasmtime-wasi's `wasi_snapshot_preview1` file system functions, see [`Self::linker()`].
///
/// WASI grants permissions only per preopened directory, which is too coarse for razel:
/// - inputs are hardlinked into the sandbox dir, a module could modify the originals (workspace
///   files or cache files) if they are in a dir preopened for writing, i.e. next to an output
/// - in dirs preopened for writing, a module could create, overwrite or delete undeclared files
///
/// The guard checks path based functions against the declared inputs and outputs of the target:
/// - reading (`path_open`, `path_filestat_get`, `path_readlink`): declared files and their parent
///   dirs, otherwise `NOENT`: undeclared files do not exist for the module
/// - writing (`path_open` with `FD_WRITE`, `CREAT` or `TRUNC`) and `path_unlink_file`: declared
///   outputs
/// - `path_create_directory`: parent dirs of declared files, they exist already
/// - `path_link`, `path_symlink`, `path_rename`, `path_remove_directory`, `*_filestat_set_times`:
///   denied, not needed by simple modules
///
/// The path is joined to the guest path of its directory fd and normalized lexically (`.`, `..`),
/// see [`join_guest_path()`]. Guest paths of preopens are relative to the workspace, so the result
/// is compared directly with the declared paths. The guard tracks the path of every fd opened by `path_open` and follows
/// `fd_close` and `fd_renumber`, so moving fds around does not confuse it.
/// Other spellings of a declared path (e.g. letter case) are denied, never allowed.
/// wasmtime checks in addition, e.g. writing via a read-only preopen fails although allowed here.
/// fd based functions need an fd from `path_open` and are therefore covered as well.
///
/// Not covered: `fd_readdir` lists undeclared files, but they cannot be opened. With sandbox, the
/// preopened dirs contain only declared files anyway.
///
/// Denied accesses are recorded, see [`Self::denials_message()`].
///
/// The original functions are called directly as wiggle-generated functions, like wasmtime-wasi's
/// linker glue does. Calling them through the linker (`Func::call_async()`) does not work, because
/// a host-to-host call has no calling instance and therefore no `memory` export.
/// Only modules with a non-shared `memory` export are supported (no wasi-threads).
/// The preview1 ABI is frozen, so the shadowed signatures do not change with wasmtime versions.
pub struct GuardedWasiCtx {
    pub wasi: WasiP1Ctx,
    rules: Arc<AccessRules>,
    /// guest path of directory and file fds, relative to the workspace, see [`join_guest_path()`]
    fds: HashMap<u32, String>,
    denials: Vec<String>,
    skipped_denials: usize,
}

impl GuardedWasiCtx {
    /// `preopens`: guest paths in the same order as the `WasiCtxBuilder::preopened_dir()` calls
    pub fn new(wasi: WasiP1Ctx, rules: Arc<AccessRules>, preopens: &[String]) -> Self {
        let fds = (FIRST_PREOPEN_FD..)
            .zip(preopens)
            .map(|(fd, guest)| {
                let path = join_guest_path("", guest).expect("invalid preopen guest path");
                (fd, path)
            })
            .collect();
        Self {
            wasi,
            rules,
            fds,
            denials: vec![],
            skipped_denials: 0,
        }
    }

    /// Linker with wasmtime-wasi's preview1 functions, the file system functions guarded.
    /// Independent of the execution, can be shared for all modules of the engine.
    pub fn linker(engine: &Engine) -> Result<Linker<Self>> {
        let mut linker = Linker::new(engine);
        add_to_linker(&mut linker)?;
        Ok(linker)
    }

    pub fn denials_message(&self) -> Option<String> {
        if self.denials.is_empty() {
            return None;
        }
        let mut message = "WASI module was denied file system access:".to_string();
        for denial in &self.denials {
            write!(message, "\n  {denial}").unwrap();
        }
        if self.skipped_denials != 0 {
            write!(message, "\n  ... and {} more", self.skipped_denials).unwrap();
        }
        Some(message)
    }

    fn deny(&mut self, denial: String) {
        tracing::debug!("WASI access denied: {denial}");
        if self.denials.contains(&denial) {
            return;
        }
        if self.denials.len() < MAX_DENIALS {
            self.denials.push(denial);
        } else {
            self.skipped_denials += 1;
        }
    }
}

/// Joins a guest `path` to the guest path `dir` of its directory fd and resolves `.` and `..`
/// lexically. Returns the `/` separated path relative to the workspace, or why it is denied.
///
/// Guest paths are WASI paths, they must not be parsed as host paths: on Windows, `D:` would be
/// a drive prefix replacing `dir`. But the host does interpret them when opening files: on Windows,
/// `\` is a separator as well and `:` starts a drive prefix or an alternate data stream.
/// Therefore `\` is handled as separator and `:` is denied on Windows.
fn join_guest_path(dir: &str, path: &str) -> Result<String, &'static str> {
    let is_separator = |c: char| c == '/' || (cfg!(windows) && c == '\\');
    if path.starts_with(is_separator) {
        return Err("outside of workspace");
    }
    let mut components = vec![];
    for component in dir.split(is_separator).chain(path.split(is_separator)) {
        match component {
            "" | "." => {}
            ".." => {
                if components.pop().is_none() {
                    return Err("outside of workspace");
                }
            }
            _ if cfg!(windows) && component.contains(':') => return Err("invalid path"),
            _ => components.push(component),
        }
    }
    Ok(components.join("/"))
}

/// Returns the normalized path if `access` is allowed, otherwise the errno to return.
fn check(
    caller: &mut Caller<'_, GuardedWasiCtx>,
    access: Access,
    fd: i32,
    path_ptr: i32,
    path_len: i32,
) -> Result<String, i32> {
    let Some(path) = read_guest_str(caller, path_ptr, path_len) else {
        return Err(ERRNO_ILSEQ);
    };
    let state = caller.data_mut();
    let Some(dir) = state.fds.get(&(fd as u32)) else {
        return Err(ERRNO_BADF);
    };
    let normalized = match join_guest_path(dir, &path) {
        Ok(x) => x,
        Err(reason) => {
            state.deny(format!("{} {path}: {reason}", access.verb()));
            return Err(ERRNO_NOTCAPABLE);
        }
    };
    if state.rules.allows(access, Path::new(&normalized)) {
        Ok(normalized)
    } else {
        state.deny(format!(
            "{} {normalized}: {}",
            access.verb(),
            access.reason()
        ));
        Err(access.errno())
    }
}

fn memory(caller: &mut Caller<'_, GuardedWasiCtx>) -> wasmtime::Result<Memory> {
    caller
        .get_export("memory")
        .and_then(Extern::into_memory)
        .ok_or_else(|| wasmtime::format_err!("missing memory export"))
}

/// Returns `None` for invalid pointers or invalid UTF-8, the original function will fail as well.
fn read_guest_str(caller: &mut Caller<'_, GuardedWasiCtx>, ptr: i32, len: i32) -> Option<String> {
    let memory = memory(caller).ok()?;
    let start = ptr as u32 as usize;
    let end = start.checked_add(len as u32 as usize)?;
    let bytes = memory.data(&*caller).get(start..end)?;
    String::from_utf8(bytes.to_vec()).ok()
}

fn read_guest_u32(caller: &mut Caller<'_, GuardedWasiCtx>, ptr: i32) -> Option<u32> {
    let memory = memory(caller).ok()?;
    let start = ptr as u32 as usize;
    let bytes = memory.data(&*caller).get(start..start.checked_add(4)?)?;
    Some(u32::from_le_bytes(bytes.try_into().ok()?))
}

/// Calls the original wasmtime-wasi function, evaluates to its errno.
/// Like wasmtime-wasi's linker glue, it sets the fuel which limits the bytes copied from the guest.
macro_rules! call_original {
    ($caller:ident, $func:ident, $($arg:expr),*) => {{
        let fuel = $caller.as_context_mut().hostcall_fuel();
        let memory = memory(&mut $caller)?;
        let (memory, state) = memory.data_and_store_mut(&mut $caller);
        state.wasi.set_hostcall_fuel(fuel);
        wasi_snapshot_preview1::$func(
            &mut state.wasi,
            &mut GuestMemory::Unshared(memory),
            $($arg),*
        )
        .await?
    }};
}

/// Shadows a path based function: checks `access`, then calls the original
macro_rules! guard_path_func {
    ($linker:ident, $func:ident, $access:expr, ($fd:ident, $($arg:ident),*), $path_ptr:ident, $path_len:ident) => {
        $linker.func_wrap_async(
            MODULE,
            stringify!($func),
            |mut caller: Caller<'_, GuardedWasiCtx>, ($fd, $($arg),*): guard_path_func!(@ty $fd $($arg)*)| {
                Box::new(async move {
                    if let Err(errno) = check(&mut caller, $access, $fd, $path_ptr, $path_len) {
                        return Ok(errno);
                    }
                    Ok(call_original!(caller, $func, $fd, $($arg),*))
                })
            },
        )?;
    };
    (@ty $($arg:ident)*) => { ($(guard_path_func!(@i32 $arg),)*) };
    (@i32 $arg:ident) => { i32 };
}

/// Replaces a function by one returning `ERRNO_NOTSUP`
macro_rules! deny_func {
    ($linker:ident, $func:ident, $($ty:ty),*) => {
        $linker.func_wrap(
            MODULE,
            stringify!($func),
            |mut caller: Caller<'_, GuardedWasiCtx>, $(_: $ty),*| -> i32 {
                caller
                    .data_mut()
                    .deny(concat!(stringify!($func), ": not supported").into());
                ERRNO_NOTSUP
            },
        )?;
    };
}

/// fd, dirflags, path_ptr, path_len, oflags, fs_rights_base, fs_rights_inheriting, fdflags, result_ptr
type PathOpenParams = (i32, i32, i32, i32, i32, i64, i64, i32, i32);

/// Adds wasmtime-wasi's preview1 functions, shadowed by the guard.
fn add_to_linker(linker: &mut Linker<GuardedWasiCtx>) -> Result<()> {
    add_to_linker_async(linker, |x| &mut x.wasi)?;
    linker.allow_shadowing(true);
    linker.func_wrap_async(
        MODULE,
        "path_open",
        |mut caller: Caller<'_, GuardedWasiCtx>, params: PathOpenParams| {
            Box::new(async move {
                let (
                    fd,
                    dirflags,
                    path_ptr,
                    path_len,
                    oflags,
                    rights_base,
                    rights_inh,
                    fdflags,
                    ret,
                ) = params;
                let write = rights_base & RIGHTS_FD_WRITE != 0
                    || oflags & (OFLAGS_CREAT | OFLAGS_TRUNC) != 0;
                let access = if write { Access::Write } else { Access::Read };
                let path = match check(&mut caller, access, fd, path_ptr, path_len) {
                    Ok(x) => x,
                    Err(errno) => return Ok(errno),
                };
                let errno = call_original!(
                    caller,
                    path_open,
                    fd,
                    dirflags,
                    path_ptr,
                    path_len,
                    oflags,
                    rights_base,
                    rights_inh,
                    fdflags,
                    ret
                );
                if errno == ERRNO_SUCCESS
                    && let Some(new_fd) = read_guest_u32(&mut caller, ret)
                {
                    caller.data_mut().fds.insert(new_fd, path);
                }
                Ok(errno)
            })
        },
    )?;
    linker.func_wrap_async(
        MODULE,
        "fd_close",
        |mut caller: Caller<'_, GuardedWasiCtx>, (fd,): (i32,)| {
            Box::new(async move {
                let errno = call_original!(caller, fd_close, fd);
                if errno == ERRNO_SUCCESS {
                    caller.data_mut().fds.remove(&(fd as u32));
                }
                Ok(errno)
            })
        },
    )?;
    linker.func_wrap_async(
        MODULE,
        "fd_renumber",
        |mut caller: Caller<'_, GuardedWasiCtx>, (from, to): (i32, i32)| {
            Box::new(async move {
                let errno = call_original!(caller, fd_renumber, from, to);
                if errno == ERRNO_SUCCESS {
                    let fds = &mut caller.data_mut().fds;
                    match fds.remove(&(from as u32)) {
                        Some(path) => fds.insert(to as u32, path),
                        None => fds.remove(&(to as u32)),
                    };
                }
                Ok(errno)
            })
        },
    )?;
    guard_path_func!(
        linker,
        path_filestat_get,
        Access::Read,
        (fd, flags, path_ptr, path_len, buf),
        path_ptr,
        path_len
    );
    guard_path_func!(
        linker,
        path_readlink,
        Access::Read,
        (fd, path_ptr, path_len, buf, buf_len, used),
        path_ptr,
        path_len
    );
    guard_path_func!(
        linker,
        path_unlink_file,
        Access::Delete,
        (fd, path_ptr, path_len),
        path_ptr,
        path_len
    );
    guard_path_func!(
        linker,
        path_create_directory,
        Access::CreateDir,
        (fd, path_ptr, path_len),
        path_ptr,
        path_len
    );
    deny_func!(linker, path_link, i32, i32, i32, i32, i32, i32, i32);
    deny_func!(linker, path_symlink, i32, i32, i32, i32, i32);
    deny_func!(linker, path_rename, i32, i32, i32, i32, i32, i32);
    deny_func!(linker, path_remove_directory, i32, i32, i32);
    deny_func!(
        linker,
        path_filestat_set_times,
        i32,
        i32,
        i32,
        i32,
        i64,
        i64,
        i32
    );
    deny_func!(linker, fd_filestat_set_times, i32, i64, i64, i32);

    linker.allow_shadowing(false);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn access_rules() {
        let rules = AccessRules::new(
            &["in.txt".into(), "./data/in.txt".into()],
            &["razel-out/sub/out.txt".into()],
        );
        let allows = |access, path: &str| rules.allows(access, Path::new(path));
        assert!(allows(Access::Read, "in.txt"));
        assert!(allows(Access::Read, "data/in.txt"));
        assert!(allows(Access::Read, "razel-out/sub/out.txt"));
        assert!(allows(Access::Read, ""));
        assert!(allows(Access::Read, "data"));
        assert!(allows(Access::Read, "razel-out/sub"));
        assert!(!allows(Access::Read, "other.txt"));
        assert!(!allows(Access::Read, ".git"));
        assert!(!allows(Access::Read, "IN.TXT"));
        assert!(allows(Access::Write, "razel-out/sub/out.txt"));
        assert!(!allows(Access::Write, "in.txt"));
        assert!(!allows(Access::Write, "razel-out/sub/tmp"));
        assert!(allows(Access::Delete, "razel-out/sub/out.txt"));
        assert!(!allows(Access::Delete, "in.txt"));
        assert!(allows(Access::CreateDir, "razel-out/sub"));
        assert!(!allows(Access::CreateDir, "razel-out/other"));
    }

    #[test]
    fn join_guest_path() {
        let j = super::join_guest_path;
        assert_eq!(j("", "a/b"), Ok("a/b".into()));
        assert_eq!(j("", "."), Ok("".into()));
        assert_eq!(j("razel-out", "./x//../y/"), Ok("razel-out/y".into()));
        assert_eq!(j("razel-out", "../a"), Ok("a".into()));
        assert_eq!(j("razel-out", "../../a"), Err("outside of workspace"));
        assert_eq!(j("razel-out", "/a"), Err("outside of workspace"));
        if cfg!(windows) {
            assert_eq!(j("razel-out", "a\\..\\b"), Ok("razel-out/b".into()));
            assert_eq!(j("razel-out", "\\a"), Err("outside of workspace"));
            assert_eq!(j("", "D:/a"), Err("invalid path"));
            assert_eq!(j("razel-out", "x:stream"), Err("invalid path"));
        } else {
            assert_eq!(j("razel-out", "a\\..\\b"), Ok("razel-out/a\\..\\b".into()));
            assert_eq!(j("", "D:/a"), Ok("D:/a".into()));
        }
    }
}
