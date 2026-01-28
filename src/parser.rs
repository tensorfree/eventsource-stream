/// SSE line types according to the HTML spec:
///
/// stream        = [ bom ] *event
/// event         = *( comment / field ) end-of-line
/// comment       = colon *any-char end-of-line
/// field         = 1*name-char [ colon [ space ] *any-char ] end-of-line
#[derive(Debug, PartialEq)]
pub enum SseLine {
    /// A comment line (starts with ':')
    Comment(String),
    /// A field line with name and optional value
    Field { name: String, value: Option<String> },
    /// An empty line (event delimiter)
    Empty,
}

/// Check if a character is a valid name character per SSE spec.
/// Name chars are any scalar value except LF, CR, or COLON.
#[inline]
fn is_name_char(c: char) -> bool {
    !matches!(c, '\n' | '\r' | ':')
}

/// Check if the character is a line feed
#[inline]
pub fn is_lf(c: char) -> bool {
    c == '\n'
}

/// Parse a complete line (without line ending) into an SseLine.
pub fn parse_line(line: &str) -> SseLine {
    if line.is_empty() {
        return SseLine::Empty;
    }

    // Comment: starts with ':'
    if line.starts_with(':') {
        return SseLine::Comment(line[1..].to_string());
    }

    // Field: name[:[ ]value]
    // Find the colon separator
    if let Some(colon_pos) = line.find(':') {
        let name = &line[..colon_pos];

        // Validate that name only contains valid name chars
        if !name.is_empty() && name.chars().all(is_name_char) {
            let value_start = colon_pos + 1;
            let value = if line.len() > value_start {
                // Skip optional single space after colon
                if line.as_bytes().get(value_start) == Some(&b' ') {
                    &line[value_start + 1..]
                } else {
                    &line[value_start..]
                }
            } else {
                ""
            };
            return SseLine::Field {
                name: name.to_string(),
                value: Some(value.to_string()),
            };
        }
    }

    // Field without colon (just a name)
    if line.chars().all(is_name_char) {
        return SseLine::Field {
            name: line.to_string(),
            value: None,
        };
    }

    // Invalid line - treat as field with empty name (will be ignored by EventBuilder)
    SseLine::Field {
        name: String::new(),
        value: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_empty_line() {
        assert_eq!(parse_line(""), SseLine::Empty);
    }

    #[test]
    fn parse_comment() {
        // Per SSE spec, comment includes everything after the colon (including leading space)
        assert_eq!(
            parse_line(": this is a comment"),
            SseLine::Comment(" this is a comment".to_string())
        );
        assert_eq!(parse_line(":"), SseLine::Comment(String::new()));
    }

    #[test]
    fn parse_field_with_value() {
        assert_eq!(
            parse_line("data: hello"),
            SseLine::Field {
                name: "data".to_string(),
                value: Some("hello".to_string())
            }
        );
    }

    #[test]
    fn parse_field_with_value_no_space() {
        assert_eq!(
            parse_line("data:hello"),
            SseLine::Field {
                name: "data".to_string(),
                value: Some("hello".to_string())
            }
        );
    }

    #[test]
    fn parse_field_with_empty_value() {
        assert_eq!(
            parse_line("data:"),
            SseLine::Field {
                name: "data".to_string(),
                value: Some(String::new())
            }
        );
    }

    #[test]
    fn parse_field_with_leading_space_preserved() {
        // Only ONE space after colon is stripped
        assert_eq!(
            parse_line("data:  two spaces"),
            SseLine::Field {
                name: "data".to_string(),
                value: Some(" two spaces".to_string())
            }
        );
    }

    #[test]
    fn parse_field_without_value() {
        assert_eq!(
            parse_line("data"),
            SseLine::Field {
                name: "data".to_string(),
                value: None
            }
        );
    }

    #[test]
    fn parse_field_with_colon_in_value() {
        assert_eq!(
            parse_line("data: hello:world"),
            SseLine::Field {
                name: "data".to_string(),
                value: Some("hello:world".to_string())
            }
        );
    }

}
