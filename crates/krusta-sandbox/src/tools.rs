//! The tools: `execute_code`, `read_file`, `write_file`, `list_dir` and `search`.
//!
//! Every path argument is relative to the workspace root, or absolute inside it, and every
//! path in a result is relative to the root. Commands run as argv, or as fixed shell
//! scripts that receive model values only as positional parameters (never a shell line
//! built from model input), with GNU `realpath`, `find`, `grep`, `head` and `timeout`,
//! present in Debian/Ubuntu-based images such as Daytona's default.
//!
//! Output is capped inside the sandbox (`head -c`, `head -n`, `cut -b`) before the provider
//! reads it, so a huge output normally never reaches host memory. That cap is not a
//! security boundary against `execute_code`: a hostile program can bypass it by writing to
//! the wrapper's own stdout (for example through `/proc/<pid>/fd/1` of its parent shell).
//! The host-side bound is the provider's: use one that limits how much command output it
//! reads (Daytona's `DaytonaConfig::max_response_bytes`). Whatever the provider returns is
//! cut again to the limit before it reaches the model.

use std::time::{Duration, Instant};

use krusta_core::connector::{ExecOutput, ExecRequest};
use krusta_core::id::ToolName;
use krusta_core::tool::{ToolContext, TypedTool};
use krusta_core::{Error, ErrorCode, Result, async_trait};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::path;
use crate::workspace::{Live, Workspace};

/// Longest line of text returned per `search` match, in bytes.
const MAX_MATCH_LINE_BYTES: usize = 500;

/// Longest path we expect in a `find` or `grep` record (Linux `PATH_MAX`), used to size
/// the byte caps on their output.
const MAX_PATH_BYTES: usize = 4096;

/// Extra time the provider gives an `execute_code` run past its time limit, for the
/// in-sandbox `timeout` (which sends `TERM`, then `KILL` 5 s later) to fire first and the
/// captured output to be read back.
const EXEC_GRACE: Duration = Duration::from_secs(15);

/// Exit codes the fixed scripts below use for their probes, independent of the locale.
const EXIT_MISSING: i32 = 3;
const EXIT_INVALID: i32 = 4;

/// Runs an `execute_code` program. `$1`: bytes to return per stream, `$2`: time limit in
/// seconds, `$3`/`$4`: files for stdout/stderr, `$5`: the script, `$6`: the workspace root,
/// recreated if the model deleted it and used as working directory (exit 125 when that
/// fails); the rest is the interpreter. Output goes to files, and only its first `$1`
/// bytes are read back, so the provider normally never holds more. Exits with the
/// program's exit code (`timeout` makes that 124 or 137 when the limit is hit).
const EXEC_SCRIPT: &str = r#"max=$1 secs=$2 out=$3 err=$4 script=$5 root=$6
shift 6
if ! { mkdir -p -- "$root" && cd -- "$root"; }; then rm -f -- "$script"; exit 125; fi
timeout -k 5 "$secs" "$@" "$script" </dev/null >"$out" 2>"$err"
code=$?
head -c "$max" "$out"
head -c "$max" "$err" >&2
rm -f -- "$out" "$err" "$script"
exit "$code""#;

/// Type and size of `$1`: `<type letter> <bytes>`, or exit [`EXIT_MISSING`].
const STAT_SCRIPT: &str = r#"[ -e "$1" ] || exit 3
find "$1" -maxdepth 0 -printf '%y %s'"#;

/// Lists `$3` with `find "$3" <rest>`, keeping the first `$1` NUL-terminated records and
/// at most `$2` bytes. Exits [`EXIT_MISSING`] or [`EXIT_INVALID`] (not a directory).
const LIST_SCRIPT: &str = r#"records=$1 bytes=$2 dir=$3
shift 3
[ -e "$dir" ] || exit 3
[ -d "$dir" ] || exit 4
find "$dir" "$@" 2>/dev/null | head -z -n "$records" | head -c "$bytes""#;

/// Searches `$5` for the extended regex `$4` with `grep <rest>`, cutting each output line
/// to `$3` bytes and keeping the first `$1` lines and at most `$2` bytes. Exits
/// [`EXIT_MISSING`], or [`EXIT_INVALID`] with grep's message for an invalid pattern.
const SEARCH_SCRIPT: &str = r#"lines=$1 bytes=$2 width=$3 pattern=$4 target=$5
shift 5
[ -e "$target" ] || exit 3
msg=$(grep -E -e "$pattern" 2>&1 </dev/null >/dev/null)
if [ $? -eq 2 ]; then printf '%s\n' "$msg" | head -c 1000 >&2; exit 4; fi
grep -r -n -H -I -Z -E --devices=skip "$@" -e "$pattern" -- "$target" 2>/dev/null |
  cut -b "-$width" | head -n "$lines" | head -c "$bytes""#;

/// Programming language of an `execute_code` script.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum Language {
    /// Python 3, run as `python3 -I <script>.py`: isolated mode, so `PYTHON*` variables,
    /// the user's site-packages and the working directory cannot change which modules
    /// load. Configure `["python3"]` with
    /// [`WorkspaceBuilder::interpreter`](crate::WorkspaceBuilder::interpreter) to allow them
    /// (for example packages installed with `pip install --user`).
    Python,
    /// TypeScript, run as
    /// `ts-node --transpile-only --compilerOptions '{"module":"commonjs"}' <script>.ts`. The
    /// explicit `module` keeps ts-node 10 working with TypeScript 5.9 and
    /// later, which reject ts-node's default (`module: node16` with
    /// `moduleResolution: node10`, error TS5109). Needs `ts-node` on the
    /// `PATH` (installed globally in Daytona's default image); otherwise configure another
    /// runner with [`WorkspaceBuilder::interpreter`](crate::WorkspaceBuilder::interpreter),
    /// for example `["npx", "--yes", "tsx"]` or `["node", "--experimental-strip-types"]`.
    #[serde(rename = "typescript")]
    TypeScript,
    /// JavaScript, run as `node <script>.mjs`.
    #[serde(rename = "javascript")]
    JavaScript,
    /// POSIX shell, run as `sh <script>.sh`.
    Shell,
}

impl Language {
    /// The default argv; the script path is appended.
    pub(crate) fn default_interpreter(self) -> Vec<String> {
        let argv: &[&str] = match self {
            Self::Python => &["python3", "-I"],
            Self::TypeScript => &[
                "ts-node",
                "--transpile-only",
                "--compilerOptions",
                r#"{"module":"commonjs"}"#,
            ],
            Self::JavaScript => &["node"],
            Self::Shell => &["sh"],
        };
        argv.iter().map(|&arg| arg.to_owned()).collect()
    }

    fn extension(self) -> &'static str {
        match self {
            Self::Python => "py",
            Self::TypeScript => "ts",
            Self::JavaScript => "mjs",
            Self::Shell => "sh",
        }
    }
}

/// Arguments of `execute_code`.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
pub struct ExecuteCodeInput {
    /// Language of `code`: `python`, `typescript`, `javascript` or `shell`.
    pub language: Language,
    /// Source code of the whole program.
    pub code: String,
    /// Seconds before the program is killed. Capped by the workspace maximum.
    pub timeout_secs: Option<u64>,
}

/// Result of `execute_code`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, JsonSchema)]
#[non_exhaustive]
pub struct ExecuteCodeOutput {
    /// Exit code; `null` when the program was killed for its time limit. A program killed
    /// by a signal reports `128 + signal`, as in a shell.
    pub exit_code: Option<i32>,
    /// Standard output.
    pub stdout: String,
    /// Standard error.
    pub stderr: String,
    /// Whether the program was killed for running past its time limit.
    pub timed_out: bool,
    /// Whether stdout or stderr was cut to the output limit.
    pub truncated: bool,
}

/// `execute_code`: runs a Python, TypeScript, JavaScript or shell program in the sandbox.
///
/// The code is written to a private directory made with `mktemp -d` when the sandbox
/// started (outside the workspace root, so the file tools never see it), run with the root
/// as working directory and stdin closed, and deleted afterwards. The time limit is
/// enforced inside the sandbox with `timeout`, so a program that runs too long still
/// returns the output it printed; the provider's own timeout is a backstop. Output is
/// written to files in the sandbox and only the first bytes up to the limit are read back.
///
/// It runs with the sandbox user's rights: the sandbox, not this tool, is the isolation
/// boundary.
#[derive(Debug, Clone)]
pub struct ExecuteCode {
    workspace: Workspace,
}

impl ExecuteCode {
    /// The tool, running code in `workspace`.
    pub fn new(workspace: Workspace) -> Self {
        Self { workspace }
    }

    fn timeout(&self, requested: Option<u64>) -> Result<Duration> {
        let limits = self.workspace.limits();
        match requested {
            None => Ok(limits.default_timeout),
            Some(0) => Err(Error::invalid_input("timeout_secs must be positive")),
            Some(secs) => Ok(Duration::from_secs(secs).min(limits.max_timeout)),
        }
    }
}

#[async_trait]
impl TypedTool for ExecuteCode {
    type Input = ExecuteCodeInput;
    type Output = ExecuteCodeOutput;
    const NAME: ToolName = ToolName::from_static("execute_code");
    const DESCRIPTION: &'static str = "Runs a complete program in an isolated sandbox and \
        returns its exit code, stdout and stderr. Languages: python, typescript, javascript, \
        shell. The working directory is the workspace root, shared with the file tools, so \
        programs can read and write workspace files. Print what you need to see; output is \
        truncated past a size limit and the program is killed after timeout_secs.";

    async fn run(&self, ctx: &ToolContext, input: ExecuteCodeInput) -> Result<ExecuteCodeOutput> {
        let limits = self.workspace.limits();
        let timeout = self.timeout(input.timeout_secs)?;
        if input.code.len() > limits.max_file_bytes {
            return Err(Error::invalid_input(format!(
                "code is {} bytes, the limit is {}",
                input.code.len(),
                limits.max_file_bytes
            )));
        }
        let live = self.workspace.sandbox(ctx).await?;
        let base = format!("{}/{}", live.exec_dir, self.workspace.next_exec());
        let script = format!("{base}.{}", input.language.extension());
        let (out_file, err_file) = (format!("{base}.out"), format!("{base}.err"));
        live.sandbox
            .write_file(&script, input.code.as_bytes())
            .await?;
        // One byte past the limit tells whether there was more.
        let max = limits.max_output_bytes.saturating_add(1).to_string();
        let secs = seconds(timeout);
        let mut command: Vec<String> = ["sh", "-c", EXEC_SCRIPT, "sh", &max, &secs]
            .into_iter()
            .chain([
                out_file.as_str(),
                err_file.as_str(),
                script.as_str(),
                live.root.as_str(),
            ])
            .map(str::to_owned)
            .collect();
        command.extend(self.workspace.interpreter(input.language));
        let started = Instant::now();
        let result = live
            .sandbox
            .exec(&ExecRequest {
                command,
                // The script changes to the root itself, recreating it if needed.
                cwd: None,
                timeout: Some(timeout.saturating_add(EXEC_GRACE)),
            })
            .await;
        if !matches!(&result, Ok(out) if out.exit_code.is_some()) {
            // The wrapper did not get to clean up. Best effort: leftovers are harmless and
            // go away with the sandbox.
            let _ = self
                .workspace
                .run_fs(&live, &["rm", "-f", "--", &script, &out_file, &err_file])
                .await;
        }
        let out = result?;
        let timed_out =
            matches!(out.exit_code, None | Some(124 | 137)) && started.elapsed() >= timeout;
        let (stdout, stdout_cut) = truncate(out.stdout, limits.max_output_bytes);
        let (stderr, stderr_cut) = truncate(out.stderr, limits.max_output_bytes);
        Ok(ExecuteCodeOutput {
            exit_code: if timed_out { None } else { out.exit_code },
            stdout,
            stderr,
            timed_out,
            truncated: stdout_cut || stderr_cut,
        })
    }
}

/// `duration` in seconds with millisecond precision, at least 1 ms, for `timeout`.
fn seconds(duration: Duration) -> String {
    let duration = duration.max(Duration::from_millis(1));
    format!("{}.{:03}", duration.as_secs(), duration.subsec_millis())
}

/// Arguments of `read_file`.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
pub struct ReadFileInput {
    /// File to read, relative to the workspace root (or absolute inside it).
    pub path: String,
}

/// Result of `read_file`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, JsonSchema)]
#[non_exhaustive]
pub struct ReadFileOutput {
    /// The file, relative to the workspace root.
    pub path: String,
    /// Its content (UTF-8 text).
    pub content: String,
}

/// `read_file`: reads a UTF-8 text file from the workspace.
///
/// Fails with `not_found` for a missing file and `invalid_input` for a path outside the
/// workspace, a directory, a file over the size limit or one that is not UTF-8.
#[derive(Debug, Clone)]
pub struct ReadFile {
    workspace: Workspace,
}

impl ReadFile {
    /// The tool, reading from `workspace`.
    pub fn new(workspace: Workspace) -> Self {
        Self { workspace }
    }
}

#[async_trait]
impl TypedTool for ReadFile {
    type Input = ReadFileInput;
    type Output = ReadFileOutput;
    const NAME: ToolName = ToolName::from_static("read_file");
    const DESCRIPTION: &'static str = "Reads a UTF-8 text file from the workspace. Paths are \
        relative to the workspace root.";

    async fn run(&self, ctx: &ToolContext, input: ReadFileInput) -> Result<ReadFileOutput> {
        let max = self.workspace.limits().max_file_bytes;
        let live = self.workspace.sandbox(ctx).await?;
        let file = self.workspace.resolve(&live, &input.path).await?;
        let (kind, size) = stat(&self.workspace, &live, &file)
            .await?
            .ok_or_else(|| Error::not_found("file", &input.path))?;
        if kind != EntryKind::File {
            return Err(Error::invalid_input(format!(
                "`{}` is not a regular file",
                input.path
            )));
        }
        let too_big = || {
            Error::invalid_input(format!(
                "`{}` is larger than the {max} byte limit",
                input.path
            ))
        };
        if size > max as u64 {
            return Err(too_big());
        }
        let bytes = live.sandbox.read_file(&file).await?;
        if bytes.len() > max {
            return Err(too_big());
        }
        let content = String::from_utf8(bytes)
            // Keep only the `Utf8Error`: the `FromUtf8Error` holds the whole file.
            .map_err(|err| {
                Error::invalid_input(format!("`{}` is not UTF-8 text", input.path))
                    .with_source(err.utf8_error())
            })?;
        Ok(ReadFileOutput {
            path: path::relative(&live.root, &file),
            content,
        })
    }
}

/// Arguments of `write_file`.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
pub struct WriteFileInput {
    /// File to write, relative to the workspace root (or absolute inside it). Missing
    /// parent directories are created.
    pub path: String,
    /// The whole new content. Replaces the file if it exists.
    pub content: String,
}

/// Result of `write_file`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, JsonSchema)]
#[non_exhaustive]
pub struct WriteFileOutput {
    /// The file, relative to the workspace root.
    pub path: String,
    /// Bytes written.
    pub bytes_written: u64,
}

/// `write_file`: creates or replaces a file in the workspace, creating parent directories.
///
/// Fails with `invalid_input` when the path exists and is not a regular file (a directory,
/// for example).
#[derive(Debug, Clone)]
pub struct WriteFile {
    workspace: Workspace,
}

impl WriteFile {
    /// The tool, writing to `workspace`.
    pub fn new(workspace: Workspace) -> Self {
        Self { workspace }
    }
}

#[async_trait]
impl TypedTool for WriteFile {
    type Input = WriteFileInput;
    type Output = WriteFileOutput;
    const NAME: ToolName = ToolName::from_static("write_file");
    const DESCRIPTION: &'static str = "Creates or overwrites a text file in the workspace \
        with the given content, creating parent directories. Paths are relative to the \
        workspace root.";

    async fn run(&self, ctx: &ToolContext, input: WriteFileInput) -> Result<WriteFileOutput> {
        let max = self.workspace.limits().max_file_bytes;
        if input.content.len() > max {
            return Err(Error::invalid_input(format!(
                "content is {} bytes, the limit is {max}",
                input.content.len()
            )));
        }
        let live = self.workspace.sandbox(ctx).await?;
        let file = self.workspace.resolve(&live, &input.path).await?;
        if file == live.root {
            return Err(Error::invalid_input("cannot write to the workspace root"));
        }
        if let Some((kind, _)) = stat(&self.workspace, &live, &file).await?
            && kind != EntryKind::File
        {
            return Err(Error::invalid_input(format!(
                "`{}` exists and is not a regular file",
                input.path
            )));
        }
        live.sandbox
            .write_file(&file, input.content.as_bytes())
            .await?;
        Ok(WriteFileOutput {
            path: path::relative(&live.root, &file),
            bytes_written: input.content.len() as u64,
        })
    }
}

/// Arguments of `list_dir`.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
pub struct ListDirInput {
    /// Directory to list, relative to the workspace root (`.` for the root).
    pub path: String,
    /// List subdirectories too. Defaults to `false`.
    #[serde(default)]
    pub recursive: bool,
}

/// What a directory entry is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum EntryKind {
    /// A regular file.
    File,
    /// A directory.
    Dir,
    /// Anything else: symlink, socket, device, ... Symlinks are not followed.
    Other,
}

impl EntryKind {
    /// From `find -printf %y`.
    fn from_find(kind: char) -> Self {
        match kind {
            'f' => Self::File,
            'd' => Self::Dir,
            _ => Self::Other,
        }
    }
}

/// One entry of a `list_dir` result.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, JsonSchema)]
#[non_exhaustive]
pub struct DirEntry {
    /// Path relative to the workspace root.
    pub path: String,
    /// What it is.
    pub kind: EntryKind,
}

/// Result of `list_dir`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, JsonSchema)]
#[non_exhaustive]
pub struct ListDirOutput {
    /// Entries, sorted by path. When `truncated`, they are the first ones `find` met,
    /// not the first ones by path. Names that are not valid UTF-8 are decoded lossily
    /// (invalid bytes become U+FFFD), so such a path may not round-trip to the real file.
    pub entries: Vec<DirEntry>,
    /// Whether entries were left out because of the entry limit. Decided on the output as
    /// decoded (lossily, for non-UTF-8 names), so it is approximate near the byte cap.
    pub truncated: bool,
}

/// `list_dir`: lists a workspace directory, optionally recursively, with `find`.
///
/// Symlinks are listed as `other` and never followed. Fails with `not_found` for a missing
/// directory and `invalid_input` for a path that is not a directory.
#[derive(Debug, Clone)]
pub struct ListDir {
    workspace: Workspace,
}

impl ListDir {
    /// The tool, listing `workspace`.
    pub fn new(workspace: Workspace) -> Self {
        Self { workspace }
    }
}

#[async_trait]
impl TypedTool for ListDir {
    type Input = ListDirInput;
    type Output = ListDirOutput;
    const NAME: ToolName = ToolName::from_static("list_dir");
    const DESCRIPTION: &'static str = "Lists the files and directories in a workspace \
        directory. Use path \".\" for the workspace root and recursive=true to include \
        subdirectories.";

    async fn run(&self, ctx: &ToolContext, input: ListDirInput) -> Result<ListDirOutput> {
        let max = self.workspace.limits().max_list_entries;
        let live = self.workspace.sandbox(ctx).await?;
        let dir = self.workspace.resolve(&live, &input.path).await?;
        // The starting point, then one record past the limit to detect truncation.
        let records = max.saturating_add(2);
        let bytes = records.saturating_mul(MAX_PATH_BYTES + 2);
        let (records_arg, bytes_arg) = (records.to_string(), bytes.to_string());
        let mut args = vec![records_arg.as_str(), bytes_arg.as_str(), dir.as_str()];
        if !input.recursive {
            args.extend(["-maxdepth", "1"]);
        }
        // `%y` is one type letter, `%P` the path below `dir`; NUL ends each record so any
        // file name parses. `dir` is absolute, so it cannot be read as an option.
        args.extend(["-printf", "%y%P\\0"]);
        let out = self.workspace.run_script(&live, LIST_SCRIPT, &args).await?;
        match out.exit_code {
            Some(0) => {}
            Some(EXIT_MISSING) => return Err(Error::not_found("directory", &input.path)),
            Some(EXIT_INVALID) => {
                return Err(Error::invalid_input(format!(
                    "`{}` is not a directory",
                    input.path
                )));
            }
            _ => return Err(failed(&out)),
        }
        let cut = out.stdout.len() >= bytes;
        // Only whole records: the byte cap may have cut the last one.
        let complete = &out.stdout[..out.stdout.rfind('\0').map_or(0, |end| end + 1)];
        let mut records = complete.split('\0').filter(|r| !r.is_empty());
        // `find` prints the starting point first, with an empty `%P`.
        if records.next().and_then(|r| r.chars().next()) != Some('d') {
            return Err(failed(&out));
        }
        let mut entries: Vec<DirEntry> = records
            .filter_map(|record| {
                let mut chars = record.chars();
                let kind = EntryKind::from_find(chars.next()?);
                let below = chars.as_str();
                Some(DirEntry {
                    path: path::relative(&live.root, &format!("{dir}/{below}")),
                    kind,
                })
            })
            .collect();
        entries.sort_by(|a, b| a.path.cmp(&b.path));
        let truncated = cut || entries.len() > max;
        entries.truncate(max);
        Ok(ListDirOutput { entries, truncated })
    }
}

/// Arguments of `search`.
#[derive(Debug, Clone, Deserialize, JsonSchema)]
pub struct SearchInput {
    /// Extended regular expression (`grep -E`), matched against each line.
    pub pattern: String,
    /// File or directory to search, relative to the workspace root. Defaults to the root.
    pub path: Option<String>,
    /// Only search files whose name matches this glob, for example `*.rs`.
    pub glob: Option<String>,
}

/// One line matched by `search`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, JsonSchema)]
#[non_exhaustive]
pub struct SearchMatch {
    /// File, relative to the workspace root.
    pub path: String,
    /// Line number, from 1.
    pub line: u64,
    /// The line, cut to 500 bytes.
    pub text: String,
}

/// Result of `search`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, JsonSchema)]
#[non_exhaustive]
pub struct SearchOutput {
    /// Matching lines.
    pub matches: Vec<SearchMatch>,
    /// Whether matches were left out because of the match limit. Decided on the output as
    /// decoded (lossily, for non-UTF-8 names and lines), so it is approximate near the byte
    /// cap. Paths and text that are not valid UTF-8 are decoded lossily.
    pub truncated: bool,
}

/// `search`: finds lines matching a regular expression in workspace files, with
/// `grep -rnIE --devices=skip`. Binary files, devices, FIFOs, sockets and symlinks met
/// while recursing are skipped, as are files that cannot be read. Fails with `not_found`
/// for a missing path and `invalid_input` for an invalid pattern.
#[derive(Debug, Clone)]
pub struct Search {
    workspace: Workspace,
}

impl Search {
    /// The tool, searching `workspace`.
    pub fn new(workspace: Workspace) -> Self {
        Self { workspace }
    }
}

#[async_trait]
impl TypedTool for Search {
    type Input = SearchInput;
    type Output = SearchOutput;
    const NAME: ToolName = ToolName::from_static("search");
    const DESCRIPTION: &'static str = "Searches workspace files for lines matching an \
        extended regular expression (like grep -rnE). Optionally limit it to a path and to \
        file names matching a glob such as \"*.py\". Returns file, line number and text.";

    async fn run(&self, ctx: &ToolContext, input: SearchInput) -> Result<SearchOutput> {
        if input.pattern.is_empty() || input.pattern.contains('\0') {
            return Err(Error::invalid_input(
                "pattern must be non-empty and without NUL bytes",
            ));
        }
        let include = match &input.glob {
            Some(glob) if glob.is_empty() || glob.contains('\0') => {
                return Err(Error::invalid_input(
                    "glob must be non-empty and without NUL bytes",
                ));
            }
            Some(glob) => Some(format!("--include={glob}")),
            None => None,
        };
        let max = self.workspace.limits().max_search_matches;
        let live = self.workspace.sandbox(ctx).await?;
        let target = self
            .workspace
            .resolve(&live, input.path.as_deref().unwrap_or("."))
            .await?;
        let lines = max.saturating_add(1);
        // A record is `<file>\0<line>:<text>\n`; `cut` keeps enough of each for the
        // file, the line number and `MAX_MATCH_LINE_BYTES` of text.
        let width = MAX_PATH_BYTES + 32 + MAX_MATCH_LINE_BYTES;
        let bytes = lines.saturating_mul(width + 1);
        let (lines_arg, bytes_arg, width_arg) =
            (lines.to_string(), bytes.to_string(), width.to_string());
        let mut args = vec![
            lines_arg.as_str(),
            bytes_arg.as_str(),
            width_arg.as_str(),
            input.pattern.as_str(),
            target.as_str(),
            "-m",
            lines_arg.as_str(),
        ];
        if let Some(include) = &include {
            args.push(include);
        }
        let out = self
            .workspace
            .run_script(&live, SEARCH_SCRIPT, &args)
            .await?;
        let what = input.path.as_deref().unwrap_or(".");
        match out.exit_code {
            Some(0) => {}
            Some(EXIT_MISSING) => return Err(Error::not_found("path", what)),
            Some(EXIT_INVALID) => {
                return Err(Error::invalid_input(format!(
                    "invalid pattern: {}",
                    out.stderr.trim()
                )));
            }
            _ => return Err(failed(&out)),
        }
        let mut matches = parse_grep(&out.stdout, &live.root);
        let truncated = matches.len() > max || out.stdout.len() >= bytes;
        matches.truncate(max);
        Ok(SearchOutput { matches, truncated })
    }
}

/// Parses `grep -nHZ` output: `<file>\0<line>:<text>\n` per match. Ignores a last record
/// without its newline, cut by the output cap.
fn parse_grep(stdout: &str, root: &str) -> Vec<SearchMatch> {
    let mut matches = Vec::new();
    let mut rest = &stdout[..stdout.rfind('\n').map_or(0, |end| end + 1)];
    while let Some((file, after)) = rest.split_once('\0') {
        let (record, next) = after.split_once('\n').unwrap_or((after, ""));
        rest = next;
        let Some((line, text)) = record.split_once(':') else {
            continue;
        };
        let Ok(line) = line.parse() else { continue };
        matches.push(SearchMatch {
            path: path::relative(root, file),
            line,
            text: truncate(text.to_owned(), MAX_MATCH_LINE_BYTES).0,
        });
    }
    matches
}

/// Type and size of `file` (already resolved), or `None` when it does not exist.
async fn stat(workspace: &Workspace, live: &Live, file: &str) -> Result<Option<(EntryKind, u64)>> {
    let out = workspace.run_script(live, STAT_SCRIPT, &[file]).await?;
    match out.exit_code {
        Some(0) => {}
        Some(EXIT_MISSING) => return Ok(None),
        _ => return Err(failed(&out)),
    }
    let (kind, size) = out.stdout.split_once(' ').ok_or_else(|| failed(&out))?;
    let size = size.parse().map_err(|err| {
        Error::new(ErrorCode::Backend, format!("unexpected size {size:?}")).with_source(err)
    })?;
    let kind = kind
        .chars()
        .next()
        .map_or(EntryKind::Other, EntryKind::from_find);
    Ok(Some((kind, size)))
}

fn failed(out: &ExecOutput) -> Error {
    Error::new(
        ErrorCode::Backend,
        format!(
            "command failed (exit {:?}): {}",
            out.exit_code,
            out.stderr.trim()
        ),
    )
}

/// Cuts `text` to at most `max` bytes on a character boundary. Returns whether it cut.
fn truncate(mut text: String, max: usize) -> (String, bool) {
    if text.len() <= max {
        return (text, false);
    }
    let mut end = max;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    text.truncate(end);
    (text, true)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn truncate_respects_char_boundaries() {
        assert_eq!(truncate("abc".into(), 3), ("abc".into(), false));
        assert_eq!(truncate("olá".into(), 3), ("ol".into(), true));
        assert_eq!(truncate("ééé".into(), 5), ("éé".into(), true));
        assert_eq!(truncate("é".into(), 0), (String::new(), true));
    }

    #[test]
    fn grep_output_parses_odd_names() {
        let out = "/w/a:b.txt\u{0}3:x: y\n/w/c\nd\u{0}10:-v\n";
        let matches = parse_grep(out, "/w");
        assert_eq!(matches.len(), 2);
        assert_eq!(matches[0].path, "a:b.txt");
        assert_eq!((matches[0].line, matches[0].text.as_str()), (3, "x: y"));
        assert_eq!(matches[1].path, "c\nd");
        assert_eq!((matches[1].line, matches[1].text.as_str()), (10, "-v"));
    }

    /// The scripts are fixed strings, so they cannot interpolate the constants: this keeps
    /// the codes they exit with and the ones the tools match on in step.
    #[test]
    fn scripts_use_the_shared_exit_codes() {
        let missing = format!("exit {EXIT_MISSING}");
        let invalid = format!("exit {EXIT_INVALID}");
        for script in [STAT_SCRIPT, LIST_SCRIPT, SEARCH_SCRIPT] {
            assert!(script.contains(&missing), "{script}");
        }
        for script in [LIST_SCRIPT, SEARCH_SCRIPT] {
            assert!(script.contains(&invalid), "{script}");
        }
        let codes = |script: &str| -> Vec<String> {
            script
                .split("exit ")
                .skip(1)
                .filter_map(|rest| rest.split(|c: char| !c.is_ascii_digit()).next())
                .filter(|code| !code.is_empty())
                .map(str::to_owned)
                .collect()
        };
        let allowed = [EXIT_MISSING.to_string(), EXIT_INVALID.to_string()];
        for script in [STAT_SCRIPT, LIST_SCRIPT, SEARCH_SCRIPT] {
            for code in codes(script) {
                assert!(
                    allowed.contains(&code),
                    "unexpected `exit {code}` in {script}"
                );
            }
        }
    }

    #[test]
    fn list_dir_recursive_defaults_to_false() {
        let input: ListDirInput = serde_json::from_str(r#"{"path":"."}"#).unwrap();
        assert!(!input.recursive);
        let input: ListDirInput = serde_json::from_str(r#"{"path":".","recursive":true}"#).unwrap();
        assert!(input.recursive);
    }

    #[test]
    fn language_wire_names() {
        let names: Vec<String> = [
            Language::Python,
            Language::TypeScript,
            Language::JavaScript,
            Language::Shell,
        ]
        .iter()
        .map(|l| {
            serde_json::to_value(l)
                .unwrap()
                .as_str()
                .unwrap()
                .to_owned()
        })
        .collect();
        assert_eq!(names, ["python", "typescript", "javascript", "shell"]);
    }
}
