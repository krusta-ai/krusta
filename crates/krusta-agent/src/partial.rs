//! Partial structured answers for `Agent::stream_as`: a lenient parser for JSON that is
//! still being written, and the state of one model request's answer.

use serde_json::Value;

/// What a request's text adds to the stream: a new partial value and newly completed
/// elements of an array answer.
#[derive(Debug, Default, PartialEq)]
pub(crate) struct Progress {
    /// The answer so far, when it changed.
    pub(crate) partial: Option<Value>,
    /// Newly completed elements, with their index.
    pub(crate) elements: Vec<(usize, Value)>,
}

/// The answer of one model request, as its text arrives.
#[derive(Debug, Default)]
pub(crate) struct PartialAnswer {
    text: String,
    last: Option<Value>,
    elements: usize,
    /// Whether a `Partial` or `Element` was produced since the last [`reset`](Self::reset).
    sent: bool,
    /// Set once the request called a tool: its later text is not parsed.
    stopped: bool,
}

impl PartialAnswer {
    /// Adds a text delta; returns what changed.
    pub(crate) fn push_text(&mut self, delta: &str) -> Progress {
        if self.stopped {
            return Progress::default();
        }
        self.text.push_str(delta);
        let Some(json) = answer_text(&self.text) else {
            return Progress::default();
        };
        let Some(value) = parse_partial(json) else {
            return Progress::default();
        };
        let complete = complete_elements(json);
        self.progress(value, complete)
    }

    /// The whole answer at once (a `final_answer` call's arguments): every element counts
    /// as complete.
    pub(crate) fn whole(&mut self, value: Value) -> Progress {
        let complete = value.as_array().map_or(0, Vec::len);
        // The text before the call is not the answer.
        self.last = None;
        self.elements = 0;
        self.progress(value, complete)
    }

    fn progress(&mut self, value: Value, complete: usize) -> Progress {
        let mut progress = Progress::default();
        if self.last.as_ref() != Some(&value) {
            progress.partial = Some(value.clone());
        }
        if let Some(items) = value.as_array() {
            progress.elements = items
                .iter()
                .enumerate()
                .take(complete)
                .skip(self.elements)
                .map(|(index, item)| (index, item.clone()))
                .collect();
            self.elements = self.elements.max(complete.min(items.len()));
        }
        self.sent |= progress.partial.is_some() || !progress.elements.is_empty();
        self.last = Some(value);
        progress
    }

    /// The request called a tool: stop parsing its text.
    pub(crate) fn stop(&mut self) {
        self.stopped = true;
    }

    /// Starts a new request. Returns whether anything was sent since the last reset (a
    /// `Reset` event is due).
    pub(crate) fn reset(&mut self) -> bool {
        let sent = self.sent;
        *self = Self::default();
        sent
    }
}

/// The part of `text` that holds the JSON answer: the text itself when it starts with `{`
/// or `[`, otherwise the body of the first fenced block once its opening line is complete.
fn answer_text(text: &str) -> Option<&str> {
    let trimmed = text.trim_start();
    if trimmed.starts_with('{') || trimmed.starts_with('[') {
        return Some(trimmed);
    }
    let start = text.find("```")?;
    let after = &text[start + 3..];
    let body = &after[after.find('\n')? + 1..];
    Some(body.find("```").map_or(body, |end| &body[..end]))
}

/// Parses JSON that may be cut anywhere: closes an open value string and the open arrays
/// and objects, and drops what cannot be closed yet (a number or literal that may still
/// grow, a key, a `,` or `:` waiting for a value, a cut escape sequence). `None` when no
/// value has started.
pub(crate) fn parse_partial(text: &str) -> Option<Value> {
    if let Ok(value) = serde_json::from_str(text) {
        return Some(value);
    }
    let scan = Scan::run(text);
    if let Some(open) = scan.open_string {
        let mut closed = text[..open].to_owned();
        closed.push('"');
        closed.extend(scan.closers.iter().rev());
        if let Ok(value) = serde_json::from_str(&closed) {
            return Some(value);
        }
    }
    let (end, closers) = scan.safe?;
    let mut closed = text[..end].to_owned();
    closed.extend(closers.iter().rev());
    serde_json::from_str(&closed).ok()
}

/// A container being written.
#[derive(Clone, Copy)]
enum Frame {
    Array,
    /// `key` is whether the next string is a key.
    Object {
        key: bool,
    },
}

impl Frame {
    fn closer(self) -> char {
        match self {
            Self::Array => ']',
            Self::Object { .. } => '}',
        }
    }
}

/// The result of scanning a cut JSON text.
struct Scan {
    /// The last cut that ends after a whole value (or right after an opening bracket), with
    /// the closers it needs.
    safe: Option<(usize, Vec<char>)>,
    /// When the text ends inside a value string: where the string's text can be cut (before
    /// any partial escape sequence).
    open_string: Option<usize>,
    /// The closers the end of the text needs.
    closers: Vec<char>,
}

impl Scan {
    fn run(text: &str) -> Self {
        let mut stack: Vec<Frame> = Vec::new();
        let mut safe = None;
        // Inside a string: whether it is a key, and where a pending escape started.
        let mut string: Option<(bool, Option<usize>)> = None;
        let closers = |stack: &[Frame]| stack.iter().map(|f| f.closer()).collect::<Vec<_>>();
        for (i, c) in text.char_indices() {
            if let Some((key, escape)) = &mut string {
                match escape {
                    Some(start) => {
                        // `\uXXXX` is 6 bytes, any other escape 2.
                        let len = if text[*start..].starts_with("\\u") {
                            6
                        } else {
                            2
                        };
                        if i + c.len_utf8() - *start >= len {
                            *escape = None;
                        }
                    }
                    None if c == '\\' => *escape = Some(i),
                    None if c == '"' => {
                        if !*key {
                            safe = Some((i + 1, closers(&stack)));
                        }
                        string = None;
                    }
                    None => {}
                }
                continue;
            }
            match c {
                '"' => {
                    let key = matches!(stack.last(), Some(Frame::Object { key: true }));
                    string = Some((key, None));
                }
                '{' | '[' => {
                    stack.push(if c == '{' {
                        Frame::Object { key: true }
                    } else {
                        Frame::Array
                    });
                    safe = Some((i + 1, closers(&stack)));
                }
                '}' | ']' => {
                    stack.pop();
                    safe = Some((i + 1, closers(&stack)));
                }
                ',' => {
                    safe = Some((i, closers(&stack)));
                    if let Some(Frame::Object { key }) = stack.last_mut() {
                        *key = true;
                    }
                }
                ':' => {
                    if let Some(Frame::Object { key }) = stack.last_mut() {
                        *key = false;
                    }
                }
                _ => {}
            }
        }
        let open_string = match string {
            Some((false, escape)) => Some(escape.unwrap_or(text.len())),
            _ => None,
        };
        Self {
            safe,
            open_string,
            closers: closers(&stack),
        }
    }
}

/// How many elements of a root array in `json` are complete: followed by a `,` or the
/// closing `]` at the array's own level. `0` when the root is not an array.
fn complete_elements(json: &str) -> usize {
    let mut depth = 0_usize;
    let mut in_string = false;
    let mut escaped = false;
    let mut complete = 0;
    let mut seen_value = false;
    for c in json.trim_start().chars() {
        if in_string {
            match c {
                _ if escaped => escaped = false,
                '\\' => escaped = true,
                '"' => in_string = false,
                _ => {}
            }
            continue;
        }
        match c {
            '[' | '{' if depth == 0 && c == '{' => return 0,
            '[' | '{' => {
                depth += 1;
                if depth == 2 {
                    seen_value = true;
                }
            }
            ']' | '}' => {
                if depth == 1 && seen_value {
                    complete += 1;
                }
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    return complete;
                }
            }
            ',' if depth == 1 => {
                complete += 1;
                seen_value = false;
            }
            '"' => {
                in_string = true;
                if depth == 1 {
                    seen_value = true;
                }
            }
            c if depth == 1 && !c.is_whitespace() => seen_value = true,
            _ => {}
        }
    }
    complete
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn closes_strings_arrays_and_objects() {
        assert_eq!(
            parse_partial(r#"{"city": "Rec"#),
            Some(json!({"city": "Rec"}))
        );
        assert_eq!(
            parse_partial(r#"[{"a": 1}, {"b": [1, 2"#),
            Some(json!([{"a": 1}, {"b": [1]}]))
        );
        assert_eq!(parse_partial(r#"{"a": "x\"y"#), Some(json!({"a": "x\"y"})));
    }

    #[test]
    fn drops_partial_numbers_keys_literals_and_escapes() {
        assert_eq!(parse_partial(r#"{"a": 1, "b": 12"#), Some(json!({"a": 1})));
        assert_eq!(parse_partial(r#"{"a": 1, "ci"#), Some(json!({"a": 1})));
        assert_eq!(
            parse_partial(r#"{"a": 1, "ok": tru"#),
            Some(json!({"a": 1}))
        );
        assert_eq!(parse_partial(r#"{"a": "x\u12"#), Some(json!({"a": "x"})));
        assert_eq!(parse_partial(r#"{"a": "x\"#), Some(json!({"a": "x"})));
        assert_eq!(parse_partial(r#"{"a":"#), Some(json!({})));
        assert_eq!(parse_partial("  "), None);
        assert_eq!(
            parse_partial(r#"{"a": 12}"#),
            Some(json!({"a": 12})),
            "complete stays"
        );
    }

    #[test]
    fn counts_complete_root_elements() {
        assert_eq!(complete_elements("[1, 2, 3"), 2);
        assert_eq!(complete_elements("[1, 2, 3]"), 3);
        assert_eq!(complete_elements(r#"[{"a": [1, 2]}, {"b": "x,]"#), 1);
        assert_eq!(complete_elements("[]"), 0);
        assert_eq!(complete_elements(r#"{"a": [1, 2]}"#), 0);
    }

    #[test]
    fn answer_tracks_partials_and_elements_once() {
        let mut answer = PartialAnswer::default();
        let mut partials = Vec::new();
        let mut elements = Vec::new();
        for delta in ["[{\"x\"", ": 1}", ", {\"x\": 2", "}", "]"] {
            let progress = answer.push_text(delta);
            partials.extend(progress.partial);
            elements.extend(progress.elements);
        }
        assert_eq!(
            partials,
            [
                json!([{}]),
                json!([{"x": 1}]),
                json!([{"x": 1}, {}]),
                json!([{"x": 1}, {"x": 2}])
            ]
        );
        assert_eq!(elements, [(0, json!({"x": 1})), (1, json!({"x": 2}))]);
        assert!(answer.reset());
        assert!(!answer.reset(), "nothing sent since");
    }

    #[test]
    fn text_in_a_fence_or_prose_and_tool_calls() {
        let mut answer = PartialAnswer::default();
        assert_eq!(answer.push_text("Sure:\n```json"), Progress::default());
        let progress = answer.push_text("\n{\"a\": \"b");
        assert_eq!(progress.partial, Some(json!({"a": "b"})));
        answer.stop();
        assert_eq!(answer.push_text("\"}"), Progress::default());

        let mut prose = PartialAnswer::default();
        assert_eq!(prose.push_text("It is hot."), Progress::default());
        assert!(!prose.reset(), "prose sends nothing");
    }

    #[test]
    fn a_whole_value_sends_every_element() {
        let mut answer = PartialAnswer::default();
        let progress = answer.whole(json!([1, 2]));
        assert_eq!(progress.partial, Some(json!([1, 2])));
        assert_eq!(progress.elements, [(0, json!(1)), (1, json!(2))]);
    }
}
