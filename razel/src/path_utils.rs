use std::path::{Component, Path, PathBuf};

/// Drops ../ components from paths without disk read
pub fn normalize_path(path: &Path) -> PathBuf {
    let mut components = path.components().peekable();
    let mut ret = if let Some(Component::Prefix(c)) = components.peek() {
        let buf = PathBuf::from(c.as_os_str());
        components.next();
        buf
    } else {
        PathBuf::new()
    };
    for component in components {
        match component {
            Component::Prefix(..) => unreachable!(),
            Component::RootDir => {
                ret.push(component.as_os_str());
            }
            Component::CurDir => {}
            Component::ParentDir => {
                ret.pop();
            }
            Component::Normal(c) => {
                ret.push(c);
            }
        }
    }
    ret
}

/// Resolves `.` and `..` of a relative path without disk read.
/// Unlike [`normalize_path()`], returns `None` if the path is absolute or `..` leaves it.
pub fn normalize_relative_path(path: &Path) -> Option<PathBuf> {
    let mut ret = PathBuf::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::Normal(c) => ret.push(c),
            Component::ParentDir => {
                if !ret.pop() {
                    return None;
                }
            }
            Component::RootDir | Component::Prefix(_) => return None,
        }
    }
    Some(ret)
}

/// Returns the path as string with `/` as separator, to write razel.jsonl files usable on all platforms.
pub fn to_slash(path: &Path) -> String {
    let path = path.to_string_lossy();
    if cfg!(windows) {
        backslashes_to_slashes(&path)
    } else {
        path.into_owned()
    }
}

/// Replaces `\` with `/`, except in verbatim paths (`\\?\`), in which `/` is no separator.
fn backslashes_to_slashes(path: &str) -> String {
    if path.starts_with(r"\\?\") {
        path.into()
    } else {
        path.replace('\\', "/")
    }
}

/// Replaces `path` with `new_path` in all args, where it is the full arg or delimited by `=`, `,`, `;`, `:` or `"`.
pub fn replace_path_in_args(args: &mut [String], path: &str, new_path: &str) {
    for arg in args.iter_mut() {
        replace_path_in_arg(arg, path, new_path);
    }
}

fn replace_path_in_arg(arg: &mut String, path: &str, new_path: &str) {
    if path.is_empty() || path == new_path {
        return;
    }
    if arg == path {
        new_path.clone_into(arg);
        return;
    }
    // delimiters are ASCII, bytes of multi-byte chars never match
    let is_delimiter =
        |b: Option<&u8>| b.is_none_or(|b| matches!(b, b'=' | b',' | b';' | b':' | b'"'));
    let bytes = arg.as_bytes();
    // a single letter followed by `:\` or `:/` is a Windows drive, not a path
    let is_drive = |end: usize| {
        path.len() == 1
            && path.as_bytes()[0].is_ascii_alphabetic()
            && bytes.get(end) == Some(&b':')
            && matches!(bytes.get(end + 1), Some(b'\\' | b'/'))
    };
    let mut result = String::new();
    let mut last = 0;
    for (start, _) in arg.match_indices(path) {
        let end = start + path.len();
        if is_delimiter(start.checked_sub(1).map(|i| &bytes[i]))
            && is_delimiter(bytes.get(end))
            && !is_drive(end)
        {
            if result.is_empty() {
                result.reserve(arg.len() + new_path.len());
            }
            result.push_str(&arg[last..start]);
            result.push_str(new_path);
            last = end;
        }
    }
    if last != 0 {
        result.push_str(&arg[last..]);
        *arg = result;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_normalize_path(path: &str, exp: &str) {
        let act = super::normalize_path(Path::new(path))
            .to_string_lossy()
            .to_string();
        assert_eq!(act, exp);
    }

    #[test]
    fn normalize_path() {
        if cfg!(windows) {
            test_normalize_path("file", "file");
            test_normalize_path("C:/Users/user", "C:\\Users\\user");
            test_normalize_path("C:/Users/user/../file", "C:\\Users\\file");
        } else {
            test_normalize_path("file", "file");
            test_normalize_path("/home/user", "/home/user");
            test_normalize_path("/home/user/../file", "/home/file");
        }
    }

    #[test]
    fn backslashes_to_slashes() {
        let f = super::backslashes_to_slashes;
        assert_eq!(f("a/b"), "a/b");
        assert_eq!(f(r"razel-out\a\b.txt"), "razel-out/a/b.txt");
        assert_eq!(f(r"C:\Users\user"), "C:/Users/user");
        assert_eq!(f(r"\\server\share\a"), "//server/share/a");
        assert_eq!(f(r"\\?\C:\Users\user"), r"\\?\C:\Users\user");
    }

    #[test]
    fn to_slash() {
        let p = Path::new("a").join("b").join("c.txt");
        assert_eq!(super::to_slash(&p), "a/b/c.txt");
    }

    #[test]
    fn normalize_relative_path() {
        let n = |path: &str| super::normalize_relative_path(Path::new(path));
        assert_eq!(n("a/b"), Some("a/b".into()));
        assert_eq!(n("."), Some("".into()));
        assert_eq!(n("razel-out/./x/../y"), Some("razel-out/y".into()));
        assert_eq!(n("razel-out/../a"), Some("a".into()));
        assert_eq!(n("razel-out/../../a"), None);
        assert_eq!(n("/a"), None);
    }

    fn test_replace_path_in_arg(arg: &str, exp: &str) {
        let mut act = arg.to_string();
        super::replace_path_in_arg(&mut act, "a.txt", "razel-out/a.txt");
        assert_eq!(act, exp);
    }

    #[test]
    fn replace_path_in_arg() {
        test_replace_path_in_arg("a.txt", "razel-out/a.txt");
        test_replace_path_in_arg("--out=a.txt", "--out=razel-out/a.txt");
        test_replace_path_in_arg("a.txt,b.txt;a.txt", "razel-out/a.txt,b.txt;razel-out/a.txt");
        test_replace_path_in_arg(
            r#"{"in":"a.txt","x":["a.txt"]}"#,
            r#"{"in":"razel-out/a.txt","x":["razel-out/a.txt"]}"#,
        );
        // mixed delimiters
        test_replace_path_in_arg(
            r#"{"args":"--out=a.txt"}"#,
            r#"{"args":"--out=razel-out/a.txt"}"#,
        );
        test_replace_path_in_arg("--out=\"a.txt\"", "--out=\"razel-out/a.txt\"");
        test_replace_path_in_arg("ä=a.txt", "ä=razel-out/a.txt");
        test_replace_path_in_arg("/OUT:a.txt", "/OUT:razel-out/a.txt");
        test_replace_path_in_arg("-javaagent:a.txt", "-javaagent:razel-out/a.txt");
        test_replace_path_in_arg("a.txt:b.txt:a.txt", "razel-out/a.txt:b.txt:razel-out/a.txt");
        test_replace_path_in_arg("a.txt:/in/a.txt", "razel-out/a.txt:/in/a.txt");
        test_replace_path_in_arg("a.txt:12", "razel-out/a.txt:12");
        // not delimited
        test_replace_path_in_arg("dir/a.txt", "dir/a.txt");
        test_replace_path_in_arg("ba.txt", "ba.txt");
        test_replace_path_in_arg("a.txt.bak", "a.txt.bak");
        test_replace_path_in_arg("-oa.txt", "-oa.txt");
        test_replace_path_in_arg("cat a.txt", "cat a.txt");
        // already replaced
        test_replace_path_in_arg("razel-out/a.txt", "razel-out/a.txt");
        test_replace_path_in_arg("/OUT:razel-out/a.txt", "/OUT:razel-out/a.txt");
    }

    #[test]
    fn replace_path_in_arg_drive_letter() {
        let test = |arg: &str, exp: &str| {
            let mut act = arg.to_string();
            super::replace_path_in_arg(&mut act, "C", "razel-out/C");
            assert_eq!(act, exp);
        };
        test("C", "razel-out/C");
        test("--out=C", "--out=razel-out/C");
        test("/OUT:C", "/OUT:razel-out/C");
        test("C:12", "razel-out/C:12");
        // Windows drives
        test("C:\\dir\\a.txt", "C:\\dir\\a.txt");
        test("C:/dir/a.txt", "C:/dir/a.txt");
        test("--out=C:/dir/a.txt", "--out=C:/dir/a.txt");
    }
}
