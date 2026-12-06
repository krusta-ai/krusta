//! Lexical path handling for paths sent by the model.
//!
//! This is the first of two checks. Paths are validated and normalized here, without
//! touching the sandbox; then [`Workspace::resolve`](crate::Workspace) resolves symlinks
//! with `realpath` inside the sandbox and checks the result again.

use krusta_core::{Error, Result};

/// Longest path accepted from the model, in bytes (Linux `PATH_MAX`).
const MAX_PATH_BYTES: usize = 4096;

/// Validates `input` and returns it as an absolute, lexically normalized path.
///
/// A relative `input` is joined to `root` (absolute and normalized) and must stay inside it:
/// `a/../../x` is rejected here. An absolute `input` is only normalized; whether it is
/// inside the workspace is decided after symlinks are resolved.
pub(crate) fn candidate(root: &str, input: &str) -> Result<String> {
    if input.trim().is_empty() {
        return Err(Error::invalid_input("path must not be empty"));
    }
    if input.contains('\0') {
        return Err(Error::invalid_input("path must not contain NUL bytes"));
    }
    if input.len() > MAX_PATH_BYTES {
        return Err(Error::invalid_input(format!(
            "path must be at most {MAX_PATH_BYTES} bytes"
        )));
    }
    if input.starts_with('/') {
        return Ok(normalize(input));
    }
    let joined = normalize(&format!("{root}/{input}"));
    if is_within(root, &joined) {
        Ok(joined)
    } else {
        Err(outside(input))
    }
}

/// Removes empty and `.` components and applies `..` lexically. `..` at `/` stays at `/`,
/// as in POSIX. `path` must be absolute.
pub(crate) fn normalize(path: &str) -> String {
    let mut parts: Vec<&str> = Vec::new();
    for part in path.split('/') {
        match part {
            "" | "." => {}
            ".." => {
                parts.pop();
            }
            name => parts.push(name),
        }
    }
    format!("/{}", parts.join("/"))
}

/// Whether `path` is `root` or below it, comparing whole components. Both are absolute
/// and normalized.
pub(crate) fn is_within(root: &str, path: &str) -> bool {
    if root == "/" {
        return path.starts_with('/');
    }
    path.strip_prefix(root)
        .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
}

/// `path` relative to `root` (`.` for the root itself), as shown to the model.
pub(crate) fn relative(root: &str, path: &str) -> String {
    let rest = if root == "/" {
        path
    } else {
        path.strip_prefix(root).unwrap_or(path)
    };
    match rest.trim_start_matches('/') {
        "" => ".".to_owned(),
        rest => rest.to_owned(),
    }
}

/// The error for a path that leaves the workspace.
pub(crate) fn outside(input: &str) -> Error {
    Error::invalid_input(format!("path `{input}` is outside the workspace"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use krusta_core::ErrorCode;

    const ROOT: &str = "/home/u/ws";

    #[test]
    fn relative_paths_join_the_root() {
        assert_eq!(candidate(ROOT, "a/b.txt").unwrap(), "/home/u/ws/a/b.txt");
        assert_eq!(candidate(ROOT, "./a//b/../c").unwrap(), "/home/u/ws/a/c");
        assert_eq!(candidate(ROOT, ".").unwrap(), ROOT);
        assert_eq!(candidate(ROOT, "a/..").unwrap(), ROOT);
    }

    #[test]
    fn escapes_and_bad_input_are_invalid() {
        for bad in ["../etc/passwd", "a/../../x", "..", "", "  ", "a\0b"] {
            let err = candidate(ROOT, bad).unwrap_err();
            assert_eq!(err.code(), ErrorCode::InvalidInput, "{bad:?}");
        }
        let long = "a".repeat(MAX_PATH_BYTES + 1);
        assert!(candidate(ROOT, &long).is_err());
    }

    #[test]
    fn absolute_paths_are_only_normalized() {
        assert_eq!(
            candidate(ROOT, "/etc/../etc/passwd").unwrap(),
            "/etc/passwd"
        );
        assert_eq!(candidate(ROOT, "/../../x").unwrap(), "/x");
    }

    #[test]
    fn within_compares_components() {
        assert!(is_within(ROOT, ROOT));
        assert!(is_within(ROOT, "/home/u/ws/a"));
        assert!(!is_within(ROOT, "/home/u/wsx"));
        assert!(!is_within(ROOT, "/home/u"));
        assert!(is_within("/", "/anything"));
    }

    #[test]
    fn relative_is_shown_from_the_root() {
        assert_eq!(relative(ROOT, ROOT), ".");
        assert_eq!(relative(ROOT, "/home/u/ws/a/b"), "a/b");
        assert_eq!(relative("/", "/a"), "a");
    }
}
