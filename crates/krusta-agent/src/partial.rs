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
    /// Whether the request's `output_schema` is wrapped as `{ value }`: then the `value`
    /// of a root object whose keys are only `value` is the answer.
    wrapped: bool,
}

impl PartialAnswer {
    /// Adds a text delta; returns what changed.
    pub(crate) fn push_text(&mut self, delta: &str) -> Progress {
        if self.stopped {
            return Progress::default();
        }
        self.text.push_str(delta);
        let Some((json, complete)) = answer_text(&self.text) else {
            return Progress::default();
        };
        let Some(value) = parse_partial(json, complete) else {
            return Progress::default();
        };
        let (value, nested) = match (self.wrapped, value) {
            (true, Value::Object(mut object)) if object.keys().all(|key| key == "value") => {
                match object.remove("value") {
                    Some(value) => (value, true),
                    // The wrapper is open but `value` has not started.
                    None => return Progress::default(),
                }
            }
            (_, value) => (value, false),
        };
        let complete = complete_elements(json, nested);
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

    /// Sets whether the request's `output_schema` is wrapped (see [`SchemaPrompt`]).
    ///
    /// [`SchemaPrompt`]: crate::schema::SchemaPrompt
    pub(crate) fn set_wrapped(&mut self, wrapped: bool) {
        self.wrapped = wrapped;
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
/// The flag says whether the answer is known to be complete (its fence is closed).
fn answer_text(text: &str) -> Option<(&str, bool)> {
    let trimmed = text.trim_start();
    if trimmed.starts_with('{') || trimmed.starts_with('[') {
        return Some((trimmed, false));
    }
    let start = text.find("```")?;
    let after = &text[start + 3..];
    let body = &after[after.find('\n')? + 1..];
    Some(
        body.find("```")
            .map_or((body, false), |end| (&body[..end], true)),
    )
}

/// Parses JSON that may be cut anywhere: closes an open value string and the open arrays
/// and objects, and drops what cannot be closed yet (a number or literal that may still
/// grow, a key, a `,` or `:` waiting for a value, a cut escape sequence, a high surrogate
/// waiting for its low half). `None` when no value has started. A root number or literal
/// counts only once `complete` says the text is whole: until then it may still grow.
pub(crate) fn parse_partial(text: &str, complete: bool) -> Option<Value> {
    // Only a shortcut: when the whole text does not parse, the scan below still runs.
    let closed = text.trim_end().ends_with(['}', ']', '"']);
    if (complete || closed)
        && let Ok(value) = serde_json::from_str(text)
    {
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
                        if i + c.len_utf8() - *start >= escape_len(&text[*start..]) {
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
                    if stack.is_empty() {
                        // The root value is whole: what follows is not part of it.
                        break;
                    }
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

/// Length in bytes of the escape sequence at the start of `rest` (which starts with `\`):
/// 2, or 6 for `\uXXXX`, or 12 when that is a high surrogate, which only makes a
/// character together with the `\uXXXX` low surrogate after it.
fn escape_len(rest: &str) -> usize {
    if !rest.starts_with("\\u") {
        return 2;
    }
    let high = rest
        .get(2..6)
        .and_then(|hex| u16::from_str_radix(hex, 16).ok())
        .is_some_and(|unit| (0xD800..0xDC00).contains(&unit));
    if high { 12 } else { 6 }
}

/// How many elements of the answer's array in `json` are complete: followed by a `,` or
/// the array's own closing `]`. The array is the root (`nested == false`) or the value of
/// a root `{ "value": [...] }` wrapper (`nested == true`); `0` when `json` has no such
/// array.
fn complete_elements(json: &str, nested: bool) -> usize {
    // Depth of the array's elements: inside the root, or inside the wrapper too.
    let level = if nested { 2 } else { 1 };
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
            '[' | '{' => {
                // The container that holds the array must be the wrapper object (nested)
                // and the array itself an array.
                let expected = if depth + 1 < level { '{' } else { '[' };
                if depth < level && c != expected {
                    return 0;
                }
                depth += 1;
                if depth == level + 1 {
                    seen_value = true;
                }
            }
            ']' | '}' => {
                if depth == level && seen_value {
                    complete += 1;
                }
                depth = depth.saturating_sub(1);
                if depth < level {
                    return complete;
                }
            }
            ',' if depth == level => {
                complete += 1;
                seen_value = false;
            }
            '"' => {
                in_string = true;
                if depth == level {
                    seen_value = true;
                }
            }
            c if depth == level && !c.is_whitespace() => seen_value = true,
            _ => {}
        }
    }
    complete
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn complete_elements_root(json: &str) -> usize {
        complete_elements(json, false)
    }

    #[test]
    fn counts_the_elements_of_a_wrapped_array() {
        assert_eq!(complete_elements(r#"{"value": [1, 2, 3"#, true), 2);
        assert_eq!(
            complete_elements(r#"{"value": [[1], {"a": "]"}]}"#, true),
            2
        );
        assert_eq!(complete_elements(r#"{"value": {"a": 1}}"#, true), 0);
        assert_eq!(complete_elements("[1, 2]", true), 0, "not wrapped");
    }

    #[test]
    fn a_wrapped_answer_streams_its_value() {
        let mut answer = PartialAnswer::default();
        answer.set_wrapped(true);
        assert_eq!(answer.push_text(r#"{"val"#), Progress::default());
        let progress = answer.push_text(r#"ue": [{"n": 1}, "#);
        assert_eq!(progress.partial, Some(json!([{"n": 1}])));
        assert_eq!(progress.elements, [(0, json!({"n": 1}))]);
        let progress = answer.push_text("2]}");
        assert_eq!(progress.partial, Some(json!([{"n": 1}, 2])));
        assert_eq!(progress.elements, [(1, json!(2))]);

        let mut bare = PartialAnswer::default();
        bare.set_wrapped(true);
        let progress = bare.push_text("[1, 2]");
        assert_eq!(progress.elements.len(), 2, "a bare answer is used as it is");
        let mut other = PartialAnswer::default();
        other.set_wrapped(true);
        let progress = other.push_text(r#"{"a": 1}"#);
        assert_eq!(progress.partial, Some(json!({"a": 1})));

        // Like the final unwrapping: another key makes the whole object the answer.
        let mut extra = PartialAnswer::default();
        extra.set_wrapped(true);
        let progress = extra.push_text(r#"{"value": [1], "ot"#);
        assert_eq!(progress.partial, Some(json!([1])));
        let progress = extra.push_text(r#"her": 2}"#);
        assert_eq!(progress.partial, Some(json!({"value": [1], "other": 2})));
    }

    fn parse_partial_bare(text: &str) -> Option<Value> {
        parse_partial(text, false)
    }

    #[test]
    fn a_cut_surrogate_pair_is_dropped_not_the_field() {
        assert_eq!(
            parse_partial_bare(r#"{"a": "hi \ud83d"#),
            Some(json!({"a": "hi "}))
        );
        assert_eq!(
            parse_partial_bare(r#"{"a": "hi \ud83d\ude0"#),
            Some(json!({"a": "hi "}))
        );
        assert_eq!(
            parse_partial_bare(r#"{"a": "hi 😀"#),
            Some(json!({"a": "hi \u{1f600}"}))
        );
        assert_eq!(parse_partial_bare(r#"{"a": "éé"#), Some(json!({"a": "éé"})));
    }

    #[test]
    fn a_root_scalar_waits_until_the_answer_is_complete() {
        assert_eq!(parse_partial("12", false), None);
        assert_eq!(parse_partial("12\n", true), Some(json!(12)));
        assert_eq!(parse_partial(r#""ab"#, false), Some(json!("ab")));
        let mut answer = PartialAnswer::default();
        assert_eq!(answer.push_text("```\n1"), Progress::default());
        assert_eq!(answer.push_text("23"), Progress::default());
        assert_eq!(answer.push_text("\n```").partial, Some(json!(123)));
    }

    #[test]
    fn prose_after_the_root_value_is_ignored() {
        assert_eq!(parse_partial_bare("[1] see {"), Some(json!([1])));
    }

    #[test]
    fn closes_strings_arrays_and_objects() {
        assert_eq!(
            parse_partial_bare(r#"{"city": "Rec"#),
            Some(json!({"city": "Rec"}))
        );
        assert_eq!(
            parse_partial_bare(r#"[{"a": 1}, {"b": [1, 2"#),
            Some(json!([{"a": 1}, {"b": [1]}]))
        );
        assert_eq!(
            parse_partial_bare(r#"{"a": "x\"y"#),
            Some(json!({"a": "x\"y"}))
        );
    }

    #[test]
    fn drops_partial_numbers_keys_literals_and_escapes() {
        assert_eq!(
            parse_partial_bare(r#"{"a": 1, "b": 12"#),
            Some(json!({"a": 1}))
        );
        assert_eq!(parse_partial_bare(r#"{"a": 1, "ci"#), Some(json!({"a": 1})));
        assert_eq!(
            parse_partial_bare(r#"{"a": 1, "ok": tru"#),
            Some(json!({"a": 1}))
        );
        assert_eq!(
            parse_partial_bare(r#"{"a": "x\u12"#),
            Some(json!({"a": "x"}))
        );
        assert_eq!(parse_partial_bare(r#"{"a": "x\"#), Some(json!({"a": "x"})));
        assert_eq!(parse_partial_bare(r#"{"a":"#), Some(json!({})));
        assert_eq!(parse_partial_bare("  "), None);
        assert_eq!(
            parse_partial_bare(r#"{"a": 12}"#),
            Some(json!({"a": 12})),
            "complete stays"
        );
    }

    #[test]
    fn counts_complete_root_elements() {
        assert_eq!(complete_elements_root("[1, 2, 3"), 2);
        assert_eq!(complete_elements_root("[1, 2, 3]"), 3);
        assert_eq!(complete_elements_root(r#"[{"a": [1, 2]}, {"b": "x,]"#), 1);
        assert_eq!(complete_elements_root("[]"), 0);
        assert_eq!(complete_elements_root(r#"{"a": [1, 2]}"#), 0);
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
