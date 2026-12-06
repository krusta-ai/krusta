//! A Server-Sent Events parser, fed with arbitrary chunks of the response body.
//!
//! Follows the WHATWG event stream format: lines end with LF, CRLF or CR; `data` lines
//! of one event are joined with LF; lines starting with `:` are comments; a blank line
//! dispatches the event. Chunk boundaries may fall anywhere, including inside a UTF-8
//! character or between the CR and LF of one line ending.

/// One dispatched event.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(crate) struct SseEvent {
    /// The `event` field, or `None` when absent (the SSE default type `message`).
    pub(crate) event: Option<String>,
    /// The `id` field of this event, when it had one.
    pub(crate) id: Option<String>,
    /// The `data` lines joined with LF.
    pub(crate) data: String,
}

/// Incremental parser state.
#[derive(Debug, Default)]
pub(crate) struct SseParser {
    /// Bytes of the current, incomplete line.
    line: Vec<u8>,
    /// The previous chunk ended with CR: a leading LF in the next one belongs to it.
    after_cr: bool,
    /// No line was processed yet (a leading BOM is skipped).
    at_start: bool,
    event: Option<String>,
    id: Option<String>,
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

    /// Feeds a chunk and returns the events it completed, in order.
    pub(crate) fn feed(&mut self, chunk: &[u8]) -> Vec<SseEvent> {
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

    fn end_line(&mut self, out: &mut Vec<SseEvent>) {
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
        match field {
            "data" => {
                if self.has_data {
                    self.data.push('\n');
                }
                self.data.push_str(value);
                self.has_data = true;
            }
            "event" => self.event = Some(value.to_owned()),
            "id" if !value.contains('\0') => self.id = Some(value.to_owned()),
            // `retry` and unknown fields are ignored: the client has its own backoff.
            _ => {}
        }
    }

    fn dispatch(&mut self, out: &mut Vec<SseEvent>) {
        let event = self.event.take();
        let id = self.id.take();
        if !self.has_data {
            // An event without data is not dispatched (for example a lone `id:`).
            return;
        }
        self.has_data = false;
        out.push(SseEvent {
            event,
            id,
            data: std::mem::take(&mut self.data),
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ev(event: Option<&str>, id: Option<&str>, data: &str) -> SseEvent {
        SseEvent {
            event: event.map(str::to_owned),
            id: id.map(str::to_owned),
            data: data.to_owned(),
        }
    }

    #[test]
    fn parses_fields_and_multi_line_data() {
        let mut p = SseParser::new();
        let out = p.feed(b"id: 3\nevent: text_delta\ndata: {\"a\":\ndata:1}\n\n");
        assert_eq!(out, vec![ev(Some("text_delta"), Some("3"), "{\"a\":\n1}")]);
    }

    #[test]
    fn comments_and_unknown_fields_are_ignored() {
        let mut p = SseParser::new();
        let out = p.feed(b": keep-alive\n\nretry: 10\nfoo: bar\ndata: x\n\n");
        assert_eq!(out, vec![ev(None, None, "x")]);
    }

    #[test]
    fn crlf_and_cr_line_endings() {
        let mut p = SseParser::new();
        let out = p.feed(b"data: a\r\n\r\ndata: b\r\rdata: c\n\n");
        assert_eq!(
            out,
            vec![
                ev(None, None, "a"),
                ev(None, None, "b"),
                ev(None, None, "c")
            ]
        );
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
        assert_eq!(whole[0].data, "{\"text\":\"Olá\"}");
    }

    #[test]
    fn events_without_data_are_not_dispatched_and_fields_reset() {
        let mut p = SseParser::new();
        let out = p.feed(b"id: 9\nevent: x\n\ndata: y\n\n");
        assert_eq!(out, vec![ev(None, None, "y")]);
    }

    #[test]
    fn incomplete_events_wait_for_the_blank_line() {
        let mut p = SseParser::new();
        assert_eq!(p.feed(b"data: a\n"), vec![]);
        assert_eq!(p.feed(b"data: b"), vec![]);
        assert_eq!(p.feed(b"\n\n"), vec![ev(None, None, "a\nb")]);
    }

    #[test]
    fn field_without_colon_and_value_without_space() {
        let mut p = SseParser::new();
        let out = p.feed(b"\xEF\xBB\xBFdata\ndata:x\n\n");
        assert_eq!(out, vec![ev(None, None, "\nx")]);
    }
}
