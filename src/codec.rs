use bytes::BytesMut;
use std::string::FromUtf8Error;
use tokio_util::codec::Decoder;

use crate::parser::{parse_line, SseLine};

#[derive(Debug)]
pub enum SseCodecError {
    Utf8(FromUtf8Error),
    Io(std::io::Error),
}

impl std::fmt::Display for SseCodecError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Utf8(err) => write!(f, "UTF-8 error: {}", err),
            Self::Io(err) => write!(f, "IO error: {}", err),
        }
    }
}

impl std::error::Error for SseCodecError {}

impl From<std::io::Error> for SseCodecError {
    fn from(err: std::io::Error) -> Self {
        Self::Io(err)
    }
}

impl From<FromUtf8Error> for SseCodecError {
    fn from(err: FromUtf8Error) -> Self {
        Self::Utf8(err)
    }
}

/// A codec that decodes SSE lines from a byte stream.
///
/// Handles CR, LF, and CRLF line endings per the SSE spec.
#[derive(Debug, Default)]
pub struct SseCodec {
    /// If true, the next LF should be discarded (part of a CRLF sequence)
    next_is_lf_after_cr: bool,
    /// Position up to which we've already scanned for line endings.
    /// This avoids re-scanning the same bytes on each decode call.
    scanned_up_to: usize,
}

impl SseCodec {
    pub fn new() -> Self {
        Self::default()
    }
}

impl Decoder for SseCodec {
    type Item = SseLine;
    type Error = SseCodecError;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        if src.is_empty() {
            return Ok(None);
        }

        // If we previously saw CR and now see LF, skip the LF
        if self.next_is_lf_after_cr {
            self.next_is_lf_after_cr = false;
            if src[0] == b'\n' {
                let _ = src.split_to(1);
                self.scanned_up_to = 0;
                if src.is_empty() {
                    return Ok(None);
                }
            }
        }

        // Find the next CR or LF, starting from where we left off
        let mut line_end = None;
        for (i, &byte) in src.iter().enumerate().skip(self.scanned_up_to) {
            if byte == b'\r' || byte == b'\n' {
                line_end = Some(i);
                break;
            }
        }

        match line_end {
            Some(pos) => {
                let is_cr = src[pos] == b'\r';

                // Extract the line (without the line ending)
                let line_bytes = src.split_to(pos);

                // Consume the line ending character
                let _ = src.split_to(1);

                // Reset scan position since we consumed data
                self.scanned_up_to = 0;

                // If it was CR, check if next is LF (CRLF sequence)
                if is_cr {
                    if src.first() == Some(&b'\n') {
                        // Consume the LF immediately
                        let _ = src.split_to(1);
                    } else if src.is_empty() {
                        // We might receive the LF in the next chunk
                        self.next_is_lf_after_cr = true;
                    }
                }

                // Convert to UTF-8 and parse
                let line_str = String::from_utf8(line_bytes.to_vec())?;
                Ok(Some(parse_line(&line_str)))
            }
            None => {
                // No complete line yet, remember how far we scanned
                self.scanned_up_to = src.len();
                Ok(None)
            }
        }
    }

    fn decode_eof(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        // At EOF, if there's remaining data without a line ending, treat it as a line
        if src.is_empty() {
            return Ok(None);
        }

        // Handle pending LF check
        if self.next_is_lf_after_cr {
            self.next_is_lf_after_cr = false;
            if src[0] == b'\n' {
                let _ = src.split_to(1);
                if src.is_empty() {
                    return Ok(None);
                }
            }
        }

        // Try normal decode first
        if let Some(line) = self.decode(src)? {
            return Ok(Some(line));
        }

        // If there's still data, return it as a final line
        if !src.is_empty() {
            let line_bytes = src.split_to(src.len());
            let line_str = String::from_utf8(line_bytes.to_vec())?;
            Ok(Some(parse_line(&line_str)))
        } else {
            Ok(None)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decode_lf_lines() {
        let mut codec = SseCodec::new();
        let mut buf = BytesMut::from("data: hello\ndata: world\n");

        let line1 = codec.decode(&mut buf).unwrap().unwrap();
        assert!(matches!(line1, SseLine::Field { ref name, value: Some(ref v) } if name == "data" && v == "hello"));

        let line2 = codec.decode(&mut buf).unwrap().unwrap();
        assert!(matches!(line2, SseLine::Field { ref name, value: Some(ref v) } if name == "data" && v == "world"));

        assert!(codec.decode(&mut buf).unwrap().is_none());
    }

    #[test]
    fn decode_crlf_lines() {
        let mut codec = SseCodec::new();
        let mut buf = BytesMut::from("data: hello\r\ndata: world\r\n");

        let line1 = codec.decode(&mut buf).unwrap().unwrap();
        assert!(matches!(line1, SseLine::Field { ref name, value: Some(ref v) } if name == "data" && v == "hello"));

        let line2 = codec.decode(&mut buf).unwrap().unwrap();
        assert!(matches!(line2, SseLine::Field { ref name, value: Some(ref v) } if name == "data" && v == "world"));
    }

    #[test]
    fn decode_cr_only_lines() {
        let mut codec = SseCodec::new();
        let mut buf = BytesMut::from("data: hello\rdata: world\r");

        let line1 = codec.decode(&mut buf).unwrap().unwrap();
        assert!(matches!(line1, SseLine::Field { ref name, value: Some(ref v) } if name == "data" && v == "hello"));

        let line2 = codec.decode(&mut buf).unwrap().unwrap();
        assert!(matches!(line2, SseLine::Field { ref name, value: Some(ref v) } if name == "data" && v == "world"));
    }

    #[test]
    fn decode_mixed_line_endings() {
        let mut codec = SseCodec::new();
        let mut buf = BytesMut::from("data: a\ndata: b\r\ndata: c\r");

        let line1 = codec.decode(&mut buf).unwrap().unwrap();
        assert!(matches!(line1, SseLine::Field { ref name, value: Some(ref v) } if name == "data" && v == "a"));

        let line2 = codec.decode(&mut buf).unwrap().unwrap();
        assert!(matches!(line2, SseLine::Field { ref name, value: Some(ref v) } if name == "data" && v == "b"));

        let line3 = codec.decode(&mut buf).unwrap().unwrap();
        assert!(matches!(line3, SseLine::Field { ref name, value: Some(ref v) } if name == "data" && v == "c"));
    }

    #[test]
    fn decode_empty_line() {
        let mut codec = SseCodec::new();
        let mut buf = BytesMut::from("\n");

        let line = codec.decode(&mut buf).unwrap().unwrap();
        assert!(matches!(line, SseLine::Empty));
    }

    #[test]
    fn decode_comment() {
        let mut codec = SseCodec::new();
        let mut buf = BytesMut::from(": this is a comment\n");

        let line = codec.decode(&mut buf).unwrap().unwrap();
        // Per SSE spec, comment includes everything after the colon (including leading space)
        assert!(matches!(line, SseLine::Comment(ref c) if c == " this is a comment"));
    }

    #[test]
    fn decode_crlf_split_across_chunks() {
        let mut codec = SseCodec::new();

        // First chunk ends with CR
        let mut buf = BytesMut::from("data: hello\r");
        let line = codec.decode(&mut buf).unwrap().unwrap();
        assert!(matches!(line, SseLine::Field { ref name, value: Some(ref v) } if name == "data" && v == "hello"));
        assert!(buf.is_empty());

        // Second chunk starts with LF (should be discarded)
        buf.extend_from_slice(b"\ndata: world\n");
        let line = codec.decode(&mut buf).unwrap().unwrap();
        assert!(matches!(line, SseLine::Field { ref name, value: Some(ref v) } if name == "data" && v == "world"));
    }
}
