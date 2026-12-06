//! A Server-Sent Events parser, fed with arbitrary chunks of the response body.
//!
//! Follows the WHATWG event stream format: lines end with LF, CRLF or CR; `data` lines
//! of one event are joined with LF; lines starting with `:` are comments; a blank line
//! dispatches the event. Chunk boundaries may fall anywhere, including inside a UTF-8
//! character or between the CR and LF of one line ending.
//!
//! Only the `data` of each event is kept: every Krusta event carries its type and `seq`
//! inside the JSON, so the `event`, `id` and `retry` fields are not needed.

/// Incremental parser state.
#[derive(Debug, Default)]
pub(crate) struct SseParser {
    /// Bytes of the current, incomplete line.
    line: Vec<u8>,
    /// The previous chunk ended with CR: a leading LF in the next one belongs to it.
    after_cr: bool,
    /// No line was processed yet (a leading BOM is skipped).
    at_start: bool,
    data: String,
    has_data: bool,
}

impl SseParser {
    /// A parser at the start of a stream.
    pub(crate) fn new() -> Self {
        Self {
            at_start: true,
            ..Self::default()
        }
    }

    /// Feeds a chunk and returns the `data` of the events it completed, in order.
    pub(crate) fn feed(&mut self, chunk: &[u8]) -> Vec<String> {
        let mut out = Vec::new();
        for &byte in chunk {
            if self.after_cr {
                self.after_cr = false;
                if byte == b'\n' {
                    continue;
                }
            }
            match byte {
                b'\n' => self.end_line(&mut out),
                b'\r' => {
                    self.after_cr = true;
                    self.end_line(&mut out);
                }
                other => self.line.push(other),
            }
        }
        out
    }

    fn end_line(&mut self, out: &mut Vec<String>) {
        let raw = std::mem::take(&mut self.line);
        let mut text = String::from_utf8_lossy(&raw).into_owned();
        if self.at_start {
            self.at_start = false;
            if let Some(rest) = text.strip_prefix('\u{feff}') {
                text = rest.to_owned();
            }
        }
        if text.is_empty() {
            self.dispatch(out);
            return;
        }
        if text.starts_with(':') {
            return;
        }
        let (field, value) = match text.split_once(':') {
            Some((field, value)) => (field, value.strip_prefix(' ').unwrap_or(value)),
            None => (text.as_str(), ""),
        };
        // `event`, `id`, `retry` and unknown fields are ignored (see the module docs).
        if field == "data" {
            if self.has_data {
                self.data.push('\n');
            }
            self.data.push_str(value);
            self.has_data = true;
        }
    }

    fn dispatch(&mut self, out: &mut Vec<String>) {
        if !self.has_data {
            // An event without data is not dispatched (for example a lone `id:`).
            return;
        }
        self.has_data = false;
        out.push(std::mem::take(&mut self.data));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_fields_and_multi_line_data() {
        let mut p = SseParser::new();
        let out = p.feed(b"id: 3\nevent: text_delta\ndata: {\"a\":\ndata:1}\n\n");
        assert_eq!(out, vec!["{\"a\":\n1}"]);
    }

    #[test]
    fn comments_and_unknown_fields_are_ignored() {
        let mut p = SseParser::new();
        let out = p.feed(b": keep-alive\n\nretry: 10\nfoo: bar\ndata: x\n\n");
        assert_eq!(out, vec!["x"]);
    }

    #[test]
    fn crlf_and_cr_line_endings() {
        let mut p = SseParser::new();
        let out = p.feed(b"data: a\r\n\r\ndata: b\r\rdata: c\n\n");
        assert_eq!(out, vec!["a", "b", "c"]);
    }

    #[test]
    fn chunk_boundaries_anywhere() {
        let input = "id: 1\r\nevent: message\r\ndata: {\"text\":\"Olá\"}\r\n\r\n: ping\r\nid: 2\r\ndata: y\r\n\r\n".as_bytes();
        let whole = SseParser::new().feed(input);
        assert_eq!(whole.len(), 2);
        // Every split point, and byte by byte.
        for split in 0..=input.len() {
            let mut p = SseParser::new();
            let mut out = p.feed(&input[..split]);
            out.extend(p.feed(&input[split..]));
            assert_eq!(out, whole, "split at {split}");
        }
        let mut p = SseParser::new();
        let out: Vec<_> = input.iter().flat_map(|b| p.feed(&[*b])).collect();
        assert_eq!(out, whole);
        assert_eq!(whole[0], "{\"text\":\"Olá\"}");
    }

    #[test]
    fn events_without_data_are_not_dispatched() {
        let mut p = SseParser::new();
        let out = p.feed(b"id: 9\nevent: x\n\ndata: y\n\n");
        assert_eq!(out, vec!["y"]);
    }

    #[test]
    fn incomplete_events_wait_for_the_blank_line() {
        let mut p = SseParser::new();
        assert_eq!(p.feed(b"data: a\n"), Vec::<String>::new());
        assert_eq!(p.feed(b"data: b"), Vec::<String>::new());
        assert_eq!(p.feed(b"\n\n"), vec!["a\nb"]);
    }

    #[test]
    fn field_without_colon_and_value_without_space() {
        let mut p = SseParser::new();
        let out = p.feed(b"\xEF\xBB\xBFdata\ndata:x\n\n");
        assert_eq!(out, vec!["\nx"]);
    }
}
