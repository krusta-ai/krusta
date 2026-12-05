//! Turning an argv into the command string Daytona expects.
//!
//! Daytona's toolbox only accepts a command *string*, run by a shell inside the sandbox.
//! The [`Sandbox`](krusta_core::connector::Sandbox) contract wants argv semantics, so every
//! element is wrapped in POSIX single quotes. Inside single quotes a shell expands nothing
//! (`$`, `*`, backslashes, spaces are literal); the only character that cannot appear is
//! `'` itself, which is written as `'\''` (close quote, escaped quote, reopen quote).

use krusta_core::{Error, Result};

/// Quotes one argument with POSIX single-quote escaping.
pub(crate) fn quote(arg: &str) -> String {
    let mut out = String::with_capacity(arg.len() + 2);
    out.push('\'');
    for c in arg.chars() {
        if c == '\'' {
            out.push_str("'\\''");
        } else {
            out.push(c);
        }
    }
    out.push('\'');
    out
}

/// Builds the shell line for `argv`, run in `cwd` when given.
///
/// Standard input comes from `/dev/null`: Daytona session commands otherwise share the
/// session shell's input, and a program reading stdin would hang or eat later input.
pub(crate) fn command_line(argv: &[String], cwd: Option<&str>) -> Result<String> {
    if argv.is_empty() {
        return Err(Error::invalid_input(
            "command must have at least one element",
        ));
    }
    if argv
        .iter()
        .map(String::as_str)
        .chain(cwd)
        .any(|a| a.contains('\0'))
    {
        return Err(Error::invalid_input(
            "command and cwd must not contain NUL bytes",
        ));
    }
    let program = argv.iter().map(|a| quote(a)).collect::<Vec<_>>().join(" ");
    Ok(match cwd {
        Some(dir) => format!("cd {} && {program} < /dev/null", quote(dir)),
        None => format!("{program} < /dev/null"),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn argv(items: &[&str]) -> Vec<String> {
        items.iter().map(|s| (*s).to_owned()).collect()
    }

    #[test]
    fn quotes_plain_and_special_characters() {
        assert_eq!(quote("echo"), "'echo'");
        assert_eq!(quote(""), "''");
        assert_eq!(quote("a  b"), "'a  b'");
        assert_eq!(quote("$HOME"), "'$HOME'");
        assert_eq!(
            quote("*; rm -rf / `x` \\ \"q\""),
            "'*; rm -rf / `x` \\ \"q\"'"
        );
        assert_eq!(quote("\n"), "'\n'");
    }

    #[test]
    fn escapes_single_quotes() {
        assert_eq!(quote("it's"), "'it'\\''s'");
        assert_eq!(quote("'"), "''\\'''");
        assert_eq!(quote("''"), "''\\'''\\'''");
    }

    #[test]
    fn builds_command_lines() {
        assert_eq!(
            command_line(&argv(&["echo", "$HOME", "it's"]), None).unwrap(),
            "'echo' '$HOME' 'it'\\''s' < /dev/null"
        );
        assert_eq!(
            command_line(&argv(&["pwd"]), Some("/tmp/a b")).unwrap(),
            "cd '/tmp/a b' && 'pwd' < /dev/null"
        );
    }

    /// The quoted line survives a real POSIX shell unchanged.
    #[test]
    fn round_trips_through_sh() {
        let args = [
            "%s|", "$HOME", "a  b", "it's", "`id`", "*", "\\n", "'", "\"\"",
        ];
        let mut command = argv(&["printf"]);
        command.extend(args.iter().map(|s| (*s).to_owned()));
        let line = command_line(&command, Some("/")).unwrap();
        let out = std::process::Command::new("sh")
            .arg("-c")
            .arg(&line)
            .output()
            .unwrap();
        assert!(out.status.success(), "{line}");
        let expected = args[1..].join("|") + "|";
        assert_eq!(String::from_utf8(out.stdout).unwrap(), expected);
    }

    #[test]
    fn rejects_empty_argv_and_nul() {
        assert_eq!(
            command_line(&[], None).unwrap_err().code(),
            krusta_core::ErrorCode::InvalidInput
        );
        assert!(command_line(&argv(&["a\0b"]), None).is_err());
        assert!(command_line(&argv(&["ls"]), Some("/\0")).is_err());
    }
}
