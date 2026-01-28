use std::string::FromUtf8Error;

use core::fmt;
use core::pin::Pin;
use core::time::Duration;
use futures_core::stream::Stream;
use futures_core::task::{Context, Poll};
use pin_project_lite::pin_project;
use tokio_util::codec::Decoder;

use crate::codec::{SseCodec, SseCodecError};
use crate::event::Event;
use crate::parser::{is_lf, SseLine};

#[derive(Default, Debug)]
struct EventBuilder {
    event: Event,
    is_complete: bool,
}

impl EventBuilder {
    /// From the HTML spec
    ///
    /// -> If the field name is "event"
    ///    Set the event type buffer to field value.
    ///
    /// -> If the field name is "data"
    ///    Append the field value to the data buffer, then append a single U+000A LINE FEED (LF)
    ///    character to the data buffer.
    ///
    /// -> If the field name is "id"
    ///    If the field value does not contain U+0000 NULL, then set the last event ID buffer
    ///    to the field value. Otherwise, ignore the field.
    ///
    /// -> If the field name is "retry"
    ///    If the field value consists of only ASCII digits, then interpret the field value as
    ///    an integer in base ten, and set the event stream's reconnection time to that integer.
    ///    Otherwise, ignore the field.
    ///
    /// -> Otherwise
    ///    The field is ignored.
    fn add(&mut self, line: SseLine) {
        match line {
            SseLine::Field { name, value } => {
                let val = value.as_deref().unwrap_or("");
                match name.as_str() {
                    "event" => {
                        self.event.event = val.to_string();
                    }
                    "data" => {
                        self.event.data.push_str(val);
                        self.event.data.push('\u{000A}');
                    }
                    "id" => {
                        if !val.contains('\u{0000}') {
                            self.event.id = val.to_string()
                        }
                    }
                    "retry" => {
                        if let Ok(val) = val.parse::<u64>() {
                            self.event.retry = Some(Duration::from_millis(val))
                        }
                    }
                    _ => {}
                }
            }
            SseLine::Comment(_) => {}
            SseLine::Empty => self.is_complete = true,
        }
    }

    /// From the HTML spec
    ///
    /// 1. Set the last event ID string of the event source to the value of the last event ID
    /// buffer. The buffer does not get reset, so the last event ID string of the event source
    /// remains set to this value until the next time it is set by the server.
    /// 2. If the data buffer is an empty string, set the data buffer and the event type buffer
    /// to the empty string and return.
    /// 3. If the data buffer's last character is a U+000A LINE FEED (LF) character, then remove
    /// the last character from the data buffer.
    /// 4. Let event be the result of creating an event using MessageEvent, in the relevant Realm
    /// of the EventSource object.
    /// 5. Initialize event's type attribute to message, its data attribute to data, its origin
    /// attribute to the serialization of the origin of the event stream's final URL (i.e., the
    /// URL after redirects), and its lastEventId attribute to the last event ID string of the
    /// event source.
    /// 6. If the event type buffer has a value other than the empty string, change the type of
    /// the newly created event to equal the value of the event type buffer.
    /// 7. Set the data buffer and the event type buffer to the empty string.
    /// 8. Queue a task which, if the readyState attribute is set to a value other than CLOSED,
    /// dispatches the newly created event at the EventSource object.
    fn dispatch(&mut self) -> Option<Event> {
        let builder = core::mem::take(self);
        let mut event = builder.event;
        self.event.id = event.id.clone();

        if event.data.is_empty() {
            return None;
        }

        if is_lf(event.data.chars().next_back().unwrap()) {
            event.data.pop();
        }

        if event.event.is_empty() {
            event.event = "message".to_string();
        }

        Some(event)
    }
}

#[derive(Debug, Clone, Copy)]
pub enum EventStreamState {
    NotStarted,
    Started,
    Terminated,
}

impl EventStreamState {
    fn is_terminated(self) -> bool {
        matches!(self, Self::Terminated)
    }
}

/// Error thrown while parsing an event line
#[derive(Debug, PartialEq)]
pub enum EventStreamError<E> {
    /// Source stream is not valid UTF8
    Utf8(FromUtf8Error),
    /// Source stream is not a valid EventStream
    Parser(nom::error::Error<String>),
    /// Underlying source stream error
    Transport(E),
}

impl<E> From<FromUtf8Error> for EventStreamError<E> {
    fn from(err: FromUtf8Error) -> Self {
        Self::Utf8(err)
    }
}

impl<E> fmt::Display for EventStreamError<E>
where
    E: fmt::Display,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Utf8(err) => write!(f, "UTF8 error: {}", err),
            Self::Parser(ref err) => write!(f, "Parse error: {}", err),
            Self::Transport(err) => write!(f, "Transport error: {}", err),
        }
    }
}

impl<E> std::error::Error for EventStreamError<E> where E: fmt::Display + fmt::Debug + Send + Sync {}

pin_project! {
    /// A Stream of events
    pub struct EventStream<S> {
        #[pin]
        stream: S,
        buffer: bytes::BytesMut,
        codec: SseCodec,
        builder: EventBuilder,
        state: EventStreamState,
        last_event_id: String,
        bom_checked: bool,
    }
}

impl<S, B, E> EventStream<S>
where
    S: Stream<Item = Result<B, E>>,
    B: AsRef<[u8]>,
{
    /// Initialize the EventStream with a Stream
    pub fn new(stream: S) -> Self {
        Self {
            stream,
            buffer: bytes::BytesMut::new(),
            codec: SseCodec::new(),
            builder: EventBuilder::default(),
            state: EventStreamState::NotStarted,
            last_event_id: String::new(),
            bom_checked: false,
        }
    }

    /// Set the last event ID of the stream. Useful for initializing the stream with a previous
    /// last event ID
    pub fn set_last_event_id(&mut self, id: impl Into<String>) {
        self.last_event_id = id.into();
    }

    /// Get the last event ID of the stream
    pub fn last_event_id(&self) -> &str {
        &self.last_event_id
    }
}

impl<S, B, E> Stream for EventStream<S>
where
    S: Stream<Item = Result<B, E>>,
    B: AsRef<[u8]>,
{
    type Item = Result<Event, EventStreamError<E>>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context) -> Poll<Option<Self::Item>> {
        let mut this = self.project();

        if this.state.is_terminated() {
            return Poll::Ready(None);
        }

        loop {
            // Try to decode from existing buffer
            match this.codec.decode(this.buffer) {
                Ok(Some(line)) => {
                    // Handle BOM on first line
                    let line = if !*this.bom_checked {
                        *this.bom_checked = true;
                        strip_bom_from_line(line)
                    } else {
                        line
                    };

                    this.builder.add(line);
                    if this.builder.is_complete {
                        if let Some(event) = this.builder.dispatch() {
                            *this.last_event_id = event.id.clone();
                            return Poll::Ready(Some(Ok(event)));
                        }
                    }
                    continue;
                }
                Ok(None) => {
                    // Need more data
                }
                Err(SseCodecError::Utf8(e)) => {
                    return Poll::Ready(Some(Err(EventStreamError::Utf8(e))));
                }
                Err(SseCodecError::Io(_)) => {
                    // IO errors shouldn't happen with BytesMut, but handle gracefully
                    *this.state = EventStreamState::Terminated;
                    return Poll::Ready(None);
                }
            }

            // Poll for more data
            match this.stream.as_mut().poll_next(cx) {
                Poll::Ready(Some(Ok(bytes))) => {
                    let bytes = bytes.as_ref();
                    if !bytes.is_empty() {
                        this.buffer.extend_from_slice(bytes);
                        *this.state = EventStreamState::Started;
                    }
                    continue;
                }
                Poll::Ready(Some(Err(err))) => {
                    return Poll::Ready(Some(Err(EventStreamError::Transport(err))));
                }
                Poll::Ready(None) => {
                    // Stream ended, try to get any final line
                    match this.codec.decode_eof(this.buffer) {
                        Ok(Some(line)) => {
                            let line = if !*this.bom_checked {
                                *this.bom_checked = true;
                                strip_bom_from_line(line)
                            } else {
                                line
                            };

                            this.builder.add(line);
                            if this.builder.is_complete {
                                *this.state = EventStreamState::Terminated;
                                if let Some(event) = this.builder.dispatch() {
                                    *this.last_event_id = event.id.clone();
                                    return Poll::Ready(Some(Ok(event)));
                                }
                            }
                            continue;
                        }
                        Ok(None) => {
                            *this.state = EventStreamState::Terminated;
                            return Poll::Ready(None);
                        }
                        Err(SseCodecError::Utf8(e)) => {
                            *this.state = EventStreamState::Terminated;
                            return Poll::Ready(Some(Err(EventStreamError::Utf8(e))));
                        }
                        Err(SseCodecError::Io(_)) => {
                            *this.state = EventStreamState::Terminated;
                            return Poll::Ready(None);
                        }
                    }
                }
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}

/// Strip BOM from the first line if present
fn strip_bom_from_line(line: SseLine) -> SseLine {
    match line {
        SseLine::Comment(s) => {
            if let Some(rest) = s.strip_prefix('\u{feff}') {
                SseLine::Comment(rest.to_string())
            } else {
                SseLine::Comment(s)
            }
        }
        SseLine::Field { name, value } => {
            if let Some(rest) = name.strip_prefix('\u{feff}') {
                SseLine::Field {
                    name: rest.to_string(),
                    value,
                }
            } else {
                SseLine::Field { name, value }
            }
        }
        SseLine::Empty => SseLine::Empty,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::prelude::*;

    #[tokio::test]
    async fn valid_data_fields() {
        assert_eq!(
            EventStream::new(futures::stream::iter(vec![Ok::<_, ()>(
                "data: Hello, world!\n\n"
            )]))
            .try_collect::<Vec<_>>()
            .await
            .unwrap(),
            vec![Event {
                event: "message".to_string(),
                data: "Hello, world!".to_string(),
                ..Default::default()
            }]
        );
        assert_eq!(
            EventStream::new(futures::stream::iter(vec![
                Ok::<_, ()>("data: Hello,"),
                Ok::<_, ()>(" world!\n\n")
            ]))
            .try_collect::<Vec<_>>()
            .await
            .unwrap(),
            vec![Event {
                event: "message".to_string(),
                data: "Hello, world!".to_string(),
                ..Default::default()
            }]
        );
        assert_eq!(
            EventStream::new(futures::stream::iter(vec![
                Ok::<_, ()>("data: Hello,"),
                Ok::<_, ()>(""),
                Ok::<_, ()>(" world!\n\n")
            ]))
            .try_collect::<Vec<_>>()
            .await
            .unwrap(),
            vec![Event {
                event: "message".to_string(),
                data: "Hello, world!".to_string(),
                ..Default::default()
            }]
        );
        assert_eq!(
            EventStream::new(futures::stream::iter(vec![Ok::<_, ()>(
                "data: Hello, world!\n"
            )]))
            .try_collect::<Vec<_>>()
            .await
            .unwrap(),
            vec![]
        );
        assert_eq!(
            EventStream::new(futures::stream::iter(vec![Ok::<_, ()>(
                "data: Hello,\ndata: world!\n\n"
            )]))
            .try_collect::<Vec<_>>()
            .await
            .unwrap(),
            vec![Event {
                event: "message".to_string(),
                data: "Hello,\nworld!".to_string(),
                ..Default::default()
            }]
        );
        assert_eq!(
            EventStream::new(futures::stream::iter(vec![Ok::<_, ()>(
                "data: Hello,\n\ndata: world!\n\n"
            )]))
            .try_collect::<Vec<_>>()
            .await
            .unwrap(),
            vec![
                Event {
                    event: "message".to_string(),
                    data: "Hello,".to_string(),
                    ..Default::default()
                },
                Event {
                    event: "message".to_string(),
                    data: "world!".to_string(),
                    ..Default::default()
                }
            ]
        );
    }

    #[tokio::test]
    async fn spec_examples() {
        assert_eq!(
            EventStream::new(futures::stream::iter(vec![Ok::<_, ()>(
                "data: This is the first message.

data: This is the second message, it
data: has two lines.

data: This is the third message.

"
            )]))
            .try_collect::<Vec<_>>()
            .await
            .unwrap(),
            vec![
                Event {
                    event: "message".to_string(),
                    data: "This is the first message.".to_string(),
                    ..Default::default()
                },
                Event {
                    event: "message".to_string(),
                    data: "This is the second message, it\nhas two lines.".to_string(),
                    ..Default::default()
                },
                Event {
                    event: "message".to_string(),
                    data: "This is the third message.".to_string(),
                    ..Default::default()
                }
            ]
        );
        assert_eq!(
            EventStream::new(futures::stream::iter(vec![Ok::<_, ()>(
                "event: add
data: 73857293

event: remove
data: 2153

event: add
data: 113411

"
            )]))
            .try_collect::<Vec<_>>()
            .await
            .unwrap(),
            vec![
                Event {
                    event: "add".to_string(),
                    data: "73857293".to_string(),
                    ..Default::default()
                },
                Event {
                    event: "remove".to_string(),
                    data: "2153".to_string(),
                    ..Default::default()
                },
                Event {
                    event: "add".to_string(),
                    data: "113411".to_string(),
                    ..Default::default()
                }
            ]
        );
        assert_eq!(
            EventStream::new(futures::stream::iter(vec![Ok::<_, ()>(
                "data: YHOO
data: +2
data: 10

"
            )]))
            .try_collect::<Vec<_>>()
            .await
            .unwrap(),
            vec![Event {
                event: "message".to_string(),
                data: "YHOO\n+2\n10".to_string(),
                ..Default::default()
            },]
        );
        assert_eq!(
            EventStream::new(futures::stream::iter(vec![Ok::<_, ()>(
                ": test stream

data: first event
id: 1

data:second event
id

data:  third event

"
            )]))
            .try_collect::<Vec<_>>()
            .await
            .unwrap(),
            vec![
                Event {
                    event: "message".to_string(),
                    id: "1".to_string(),
                    data: "first event".to_string(),
                    ..Default::default()
                },
                Event {
                    event: "message".to_string(),
                    data: "second event".to_string(),
                    ..Default::default()
                },
                Event {
                    event: "message".to_string(),
                    data: " third event".to_string(),
                    ..Default::default()
                }
            ]
        );
        assert_eq!(
            EventStream::new(futures::stream::iter(vec![Ok::<_, ()>(
                "data

data
data

data:
"
            )]))
            .try_collect::<Vec<_>>()
            .await
            .unwrap(),
            vec![
                Event {
                    event: "message".to_string(),
                    data: "".to_string(),
                    ..Default::default()
                },
                Event {
                    event: "message".to_string(),
                    data: "\n".to_string(),
                    ..Default::default()
                },
            ]
        );
        assert_eq!(
            EventStream::new(futures::stream::iter(vec![Ok::<_, ()>(
                "data:test

data: test

"
            )]))
            .try_collect::<Vec<_>>()
            .await
            .unwrap(),
            vec![
                Event {
                    event: "message".to_string(),
                    data: "test".to_string(),
                    ..Default::default()
                },
                Event {
                    event: "message".to_string(),
                    data: "test".to_string(),
                    ..Default::default()
                },
            ]
        );
    }

    #[tokio::test]
    async fn large_data_field_slow_delivery() {
        use core::task::Poll;
        use std::collections::VecDeque;
        use std::pin::Pin;

        const DATA_SIZE: usize = 8 * 1024 * 1024; // 8 MB
        const CHUNK_SIZE: usize = 1024; // 1 KB chunks

        // Build the expected data: 8MB of 'x' characters
        let expected_data: String = "x".repeat(DATA_SIZE);

        // Build the SSE message: "data: " + data + "\n\n"
        let full_message = format!("data: {}\n\n", expected_data);

        // Create a stream that yields small chunks
        struct SlowChunkStream {
            chunks: VecDeque<String>,
            pending_count: usize,
        }

        impl Stream for SlowChunkStream {
            type Item = Result<String, ()>;

            fn poll_next(
                mut self: Pin<&mut Self>,
                cx: &mut Context<'_>,
            ) -> Poll<Option<Self::Item>> {
                // Alternate between Pending and Ready to simulate slow delivery
                if self.pending_count > 0 {
                    self.pending_count -= 1;
                    cx.waker().wake_by_ref();
                    return Poll::Pending;
                }

                if let Some(chunk) = self.chunks.pop_front() {
                    // Every other chunk, return Pending first
                    self.pending_count = 1;
                    Poll::Ready(Some(Ok(chunk)))
                } else {
                    Poll::Ready(None)
                }
            }
        }

        // Split the message into small chunks
        let chunks: VecDeque<String> = full_message
            .as_bytes()
            .chunks(CHUNK_SIZE)
            .map(|c| String::from_utf8(c.to_vec()).unwrap())
            .collect();

        let stream = SlowChunkStream {
            chunks,
            pending_count: 0,
        };

        let events: Vec<Event> = EventStream::new(stream).try_collect().await.unwrap();

        assert_eq!(events.len(), 1);
        assert_eq!(events[0].event, "message");
        assert_eq!(events[0].data.len(), DATA_SIZE);
        assert_eq!(events[0].data, expected_data);
    }

    #[tokio::test]
    async fn crlf_line_endings() {
        assert_eq!(
            EventStream::new(futures::stream::iter(vec![Ok::<_, ()>(
                "data: Hello\r\n\r\n"
            )]))
            .try_collect::<Vec<_>>()
            .await
            .unwrap(),
            vec![Event {
                event: "message".to_string(),
                data: "Hello".to_string(),
                ..Default::default()
            }]
        );
    }

    #[tokio::test]
    async fn cr_only_line_endings() {
        assert_eq!(
            EventStream::new(futures::stream::iter(vec![Ok::<_, ()>("data: Hello\r\r")]))
                .try_collect::<Vec<_>>()
                .await
                .unwrap(),
            vec![Event {
                event: "message".to_string(),
                data: "Hello".to_string(),
                ..Default::default()
            }]
        );
    }

    #[tokio::test]
    async fn mixed_line_endings() {
        assert_eq!(
            EventStream::new(futures::stream::iter(vec![Ok::<_, ()>(
                "data: a\ndata: b\r\ndata: c\r\r\n"
            )]))
            .try_collect::<Vec<_>>()
            .await
            .unwrap(),
            vec![Event {
                event: "message".to_string(),
                data: "a\nb\nc".to_string(),
                ..Default::default()
            }]
        );
    }

    #[tokio::test]
    async fn invalid_utf8_stream() {
        // Invalid UTF-8: 240, 159 is an incomplete 4-byte sequence (start of emoji)
        let results: Vec<_> = EventStream::new(futures::stream::iter(vec![
            Ok::<_, ()>(vec![240u8, 159]),
        ]))
        .collect()
        .await;

        // Should get a UTF-8 error when stream ends with incomplete sequence
        assert_eq!(results.len(), 1);
        assert!(matches!(results[0], Err(EventStreamError::Utf8(_))));
    }

    #[tokio::test]
    async fn invalid_utf8_mid_stream() {
        // Invalid UTF-8 sequence (0xFF is never valid in UTF-8)
        let results: Vec<_> = EventStream::new(futures::stream::iter(vec![
            Ok::<_, ()>(vec![0xFFu8, b'\n']),
        ]))
        .collect()
        .await;

        assert_eq!(results.len(), 1);
        assert!(matches!(results[0], Err(EventStreamError::Utf8(_))));
    }
}
