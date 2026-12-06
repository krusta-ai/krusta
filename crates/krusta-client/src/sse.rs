//! A Server-Sent Events parser, fed with arbitrary chunks of the response body.
//!
//! Follows the WHATWG event stream format: lines end with LF, CRLF or CR; `data` lines
//! of one event are joined with LF; lines starting with `:` are comments; a blank line
//! dispatches the event. Chunk boundaries may fall anywhere, including inside a UTF-8
//! character or between the CR and LF of one line ending.
//!
//! Only the `data` of each event is kept: every Krusta event carries its type and `seq`
//! inside the JSON, so the `event`, `id` and `retry` fields are not needed.
//!
//! One event may hold at most `max_event_bytes`, counting its `data` and the line being
//! read, so a server that never ends a line or an event cannot make the parser buffer
//! without bound.

use krusta_core::{Error, ErrorCode, Result};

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
    /// Most bytes one event may buffer.
    max_event_bytes: usize,
}

impl SseParser {
    /// A parser at the start of a stream whose events hold at most `max_event_bytes`.
    pub(crate) fn new(max_event_bytes: usize) -> Self {
        Self {
            at_start: true,
            max_event_bytes,
            ..Self::default()
        }
    }

    /// Feeds a chunk and returns the `data` of the events it completed, in order.
    ///
    /// Fails with `backend` when the current event grows past `max_event_bytes`; the
    /// parser must not be fed again after that.
    pub(crate) fn feed(&mut self, chunk: &[u8]) -> Result<Vec<String>> {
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
                other => {
                    if self.line.len() + self.data.len() >= self.max_event_bytes {
                        return Err(Error::new(
                            ErrorCode::Backend,
                            format!(
                                "the server sent an event larger than the {} byte limit \
                                 (max_event_bytes)",
                                self.max_event_bytes
                            ),
                        ));
                    }
                    self.line.push(other);
                }
            }
        }
        Ok(out)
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
        let mut p = SseParser::new(usize::MAX);
        let out = p
            .feed(b"id: 3\nevent: text_delta\ndata: {\"a\":\ndata:1}\n\n")
            .unwrap();
        assert_eq!(out, vec!["{\"a\":\n1}"]);
    }

    #[test]
    fn comments_and_unknown_fields_are_ignored() {
        let mut p = SseParser::new(usize::MAX);
        let out = p
            .feed(b": keep-alive\n\nretry: 10\nfoo: bar\ndata: x\n\n")
            .unwrap();
        assert_eq!(out, vec!["x"]);
    }

    #[test]
    fn crlf_and_cr_line_endings() {
        let mut p = SseParser::new(usize::MAX);
        let out = p.feed(b"data: a\r\n\r\ndata: b\r\rdata: c\n\n").unwrap();
        assert_eq!(out, vec!["a", "b", "c"]);
    }

    #[test]
    fn chunk_boundaries_anywhere() {
        let input = "id: 1\r\nevent: message\r\ndata: {\"text\":\"Olá\"}\r\n\r\n: ping\r\nid: 2\r\ndata: y\r\n\r\n".as_bytes();
        let whole = SseParser::new(usize::MAX).feed(input).unwrap();
        assert_eq!(whole.len(), 2);
        // Every split point, and byte by byte.
        for split in 0..=input.len() {
            let mut p = SseParser::new(usize::MAX);
            let mut out = p.feed(&input[..split]).unwrap();
            out.extend(p.feed(&input[split..]).unwrap());
            assert_eq!(out, whole, "split at {split}");
        }
        let mut p = SseParser::new(usize::MAX);
        let out: Vec<_> = input.iter().flat_map(|b| p.feed(&[*b]).unwrap()).collect();
        assert_eq!(out, whole);
        assert_eq!(whole[0], "{\"text\":\"Olá\"}");
    }

    #[test]
    fn events_without_data_are_not_dispatched() {
        let mut p = SseParser::new(usize::MAX);
        let out = p.feed(b"id: 9\nevent: x\n\ndata: y\n\n").unwrap();
        assert_eq!(out, vec!["y"]);
    }

    #[test]
    fn incomplete_events_wait_for_the_blank_line() {
        let mut p = SseParser::new(usize::MAX);
        assert_eq!(p.feed(b"data: a\n").unwrap(), Vec::<String>::new());
        assert_eq!(p.feed(b"data: b").unwrap(), Vec::<String>::new());
        assert_eq!(p.feed(b"\n\n").unwrap(), vec!["a\nb"]);
    }

    #[test]
    fn field_without_colon_and_value_without_space() {
        let mut p = SseParser::new(usize::MAX);
        let out = p.feed(b"\xEF\xBB\xBFdata\ndata:x\n\n").unwrap();
        assert_eq!(out, vec!["\nx"]);
    }

    #[test]
    fn an_event_over_the_limit_fails() {
        // Under the limit, across chunks: fine.
        let mut p = SseParser::new(16);
        assert_eq!(p.feed(b"data: 0123").unwrap(), Vec::<String>::new());
        assert_eq!(p.feed(b"456\n\n").unwrap(), vec!["0123456"]);
        // The limit is per event: the next one starts from zero.
        assert_eq!(p.feed(b"data: 0123456\n\n").unwrap(), vec!["0123456"]);
        // Many data lines of one event add up.
        let mut p = SseParser::new(16);
        let err = p
            .feed(b"data: 01234\ndata: 56789\ndata: abcde\n")
            .unwrap_err();
        assert_eq!(err.code(), ErrorCode::Backend);
        // A single line that never ends fails too, without a blank line.
        let mut p = SseParser::new(16);
        assert!(p.feed(&[b'x'; 15]).is_ok());
        assert_eq!(p.feed(b"yz").unwrap_err().code(), ErrorCode::Backend);
        // So does a comment line.
        let mut p = SseParser::new(16);
        assert!(p.feed(&[b':'; 17]).is_err());
    }
}
