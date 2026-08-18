use hyper::{StatusCode, Version, rt};
use std::{
    collections::VecDeque,
    io::{self, IoSlice},
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll},
};

const MAX_PENDING_INFORMATIONAL: usize = 16;
const MAX_PENDING_INFORMATIONAL_BYTES: usize = 512 * 1024;

struct QueueState {
    entries: VecDeque<Vec<u8>>,
    bytes: usize,
}

/// Per-connection handoff from Hyper's upstream informational callback to the
/// downstream connection writer. Values are never logged or retained after
/// they have been written.
pub(crate) struct InformationalQueue {
    state: Mutex<QueueState>,
}

impl Default for InformationalQueue {
    fn default() -> Self {
        Self {
            state: Mutex::new(QueueState {
                entries: VecDeque::new(),
                bytes: 0,
            }),
        }
    }
}

impl InformationalQueue {
    pub(crate) fn push(&self, bytes: Vec<u8>) {
        let Ok(mut state) = self.state.lock() else {
            return;
        };

        if state.entries.len() >= MAX_PENDING_INFORMATIONAL
            || state.bytes.saturating_add(bytes.len()) > MAX_PENDING_INFORMATIONAL_BYTES
        {
            return;
        }

        state.bytes += bytes.len();
        state.entries.push_back(bytes);
    }

    fn pop(&self) -> Option<Vec<u8>> {
        let Ok(mut state) = self.state.lock() else {
            return None;
        };

        let bytes = state.entries.pop_front()?;
        state.bytes = state.bytes.saturating_sub(bytes.len());
        Some(bytes)
    }
}

struct PendingWrite {
    bytes: Vec<u8>,
    offset: usize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum DownstreamProtocol {
    Unknown,
    Http1,
    Http2,
}

/// Serialize queued informational responses immediately before Hyper writes
/// the final response. This preserves one ordered writer for the downstream
/// connection; no second task writes to the socket.
pub(crate) struct InformationalIo<T> {
    inner: T,
    queue: Arc<InformationalQueue>,
    pending: Option<PendingWrite>,
    protocol: DownstreamProtocol,
}

impl<T> InformationalIo<T> {
    pub(crate) fn new(inner: T, queue: Arc<InformationalQueue>) -> Self {
        Self {
            inner,
            queue,
            pending: None,
            protocol: DownstreamProtocol::Unknown,
        }
    }
}

fn classify_downstream_write(buf: &[u8]) -> DownstreamProtocol {
    if buf.starts_with(b"HTTP/1.") {
        DownstreamProtocol::Http1
    } else if buf.is_empty() {
        DownstreamProtocol::Unknown
    } else {
        // Hyper's H2 server writes binary frames; no valid H1 response head
        // starts with a non-ASCII byte.
        DownstreamProtocol::Http2
    }
}

impl<T> rt::Read for InformationalIo<T>
where
    T: rt::Read + Unpin,
{
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: rt::ReadBufCursor<'_>,
    ) -> Poll<Result<(), io::Error>> {
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl<T> rt::Write for InformationalIo<T>
where
    T: rt::Write + Unpin,
{
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<Result<usize, io::Error>> {
        if self.protocol == DownstreamProtocol::Unknown && !buf.is_empty() {
            self.protocol = classify_downstream_write(buf);
            if self.protocol == DownstreamProtocol::Http2 {
                self.pending = None;
                while self.queue.pop().is_some() {}
            }
        }

        if self.protocol == DownstreamProtocol::Http2 {
            return Pin::new(&mut self.inner).poll_write(cx, buf);
        }

        loop {
            if let Some(mut pending) = self.pending.take() {
                match Pin::new(&mut self.inner).poll_write(cx, &pending.bytes[pending.offset..]) {
                    Poll::Ready(Ok(0)) => return Poll::Ready(Ok(0)),
                    Poll::Ready(Ok(written)) => {
                        pending.offset += written;
                        if pending.offset == pending.bytes.len() {
                            continue;
                        }
                        self.pending = Some(pending);
                        cx.waker().wake_by_ref();
                        return Poll::Pending;
                    }
                    Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
                    Poll::Pending => {
                        self.pending = Some(pending);
                        return Poll::Pending;
                    }
                }
            }

            if let Some(bytes) = self.queue.pop() {
                self.pending = Some(PendingWrite { bytes, offset: 0 });
                continue;
            }

            return Pin::new(&mut self.inner).poll_write(cx, buf);
        }
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), io::Error>> {
        if self.protocol == DownstreamProtocol::Unknown {
            return Pin::new(&mut self.inner).poll_flush(cx);
        }

        while self.protocol == DownstreamProtocol::Http1
            && (self.pending.is_some() || self.queue.has_pending())
        {
            match self.as_mut().poll_write(cx, &[]) {
                Poll::Ready(Ok(_)) => {}
                Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
                Poll::Pending => return Poll::Pending,
            }
        }

        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), io::Error>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }

    fn is_write_vectored(&self) -> bool {
        false
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<Result<usize, io::Error>> {
        let buf = bufs
            .iter()
            .find(|buf| !buf.is_empty())
            .map_or(&[][..], |buf| &**buf);
        self.poll_write(cx, buf)
    }
}

impl InformationalQueue {
    fn has_pending(&self) -> bool {
        self.state
            .lock()
            .map(|state| !state.entries.is_empty())
            .unwrap_or(false)
    }
}

pub(crate) fn encode(
    status: StatusCode,
    version: Version,
    headers: &http::HeaderMap,
) -> Option<Vec<u8>> {
    if !status.is_informational() || status == StatusCode::SWITCHING_PROTOCOLS {
        return None;
    }

    let version = match version {
        Version::HTTP_10 => b"HTTP/1.0".as_slice(),
        Version::HTTP_11 => b"HTTP/1.1".as_slice(),
        _ => return None,
    };
    let reason = status.canonical_reason().unwrap_or("");
    let connection_tokens = headers
        .get_all("connection")
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| {
            value
                .split(',')
                .map(|token| token.trim().to_ascii_lowercase().into_bytes())
        })
        .collect::<Vec<_>>();
    let mut output = Vec::with_capacity(32 + headers.len() * 32);
    output.extend_from_slice(version);
    output.extend_from_slice(b" ");
    output.extend_from_slice(status.as_str().as_bytes());
    output.extend_from_slice(b" ");
    output.extend_from_slice(reason.as_bytes());
    output.extend_from_slice(b"\r\n");

    for (name, value) in headers {
        if is_hop_by_hop(name, &connection_tokens) {
            continue;
        }
        if value.as_bytes().contains(&b'\r') || value.as_bytes().contains(&b'\n') {
            return None;
        }
        output.extend_from_slice(name.as_str().as_bytes());
        output.extend_from_slice(b": ");
        output.extend_from_slice(value.as_bytes());
        output.extend_from_slice(b"\r\n");
    }
    output.extend_from_slice(b"\r\n");
    Some(output)
}

fn is_hop_by_hop(name: &http::header::HeaderName, connection_tokens: &[Vec<u8>]) -> bool {
    matches!(
        name.as_str(),
        "connection"
            | "proxy-connection"
            | "keep-alive"
            | "proxy-authenticate"
            | "proxy-authorization"
            | "trailer"
            | "transfer-encoding"
            | "upgrade"
            | "content-length"
    ) || connection_tokens
        .iter()
        .any(|token| token.eq_ignore_ascii_case(name.as_str().as_bytes()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use http::{HeaderMap, HeaderValue};
    use hyper::rt::Write;
    use std::sync::Mutex;

    struct RecordingIo {
        writes: Arc<Mutex<Vec<Vec<u8>>>>,
    }

    impl rt::Read for RecordingIo {
        fn poll_read(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            _buf: rt::ReadBufCursor<'_>,
        ) -> Poll<Result<(), io::Error>> {
            Poll::Ready(Ok(()))
        }
    }

    impl rt::Write for RecordingIo {
        fn poll_write(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<Result<usize, io::Error>> {
            self.writes.lock().unwrap().push(buf.to_vec());
            Poll::Ready(Ok(buf.len()))
        }

        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Result<(), io::Error>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<Result<(), io::Error>> {
            Poll::Ready(Ok(()))
        }
    }

    #[test]
    fn encodes_non_101_informational_response_without_logging_values() {
        let mut headers = HeaderMap::new();
        headers.insert("x-private", HeaderValue::from_static("redacted-value"));

        assert_eq!(
            encode(StatusCode::EARLY_HINTS, Version::HTTP_11, &headers),
            Some(b"HTTP/1.1 103 Early Hints\r\nx-private: redacted-value\r\n\r\n".to_vec())
        );
        assert!(encode(StatusCode::SWITCHING_PROTOCOLS, Version::HTTP_11, &headers).is_none());
    }

    #[test]
    fn filters_hop_by_hop_and_framing_headers_without_logging_values() {
        let mut headers = HeaderMap::new();
        headers.insert("connection", HeaderValue::from_static("X-Dynamic, close"));
        headers.insert("x-dynamic", HeaderValue::from_static("drop-this-value"));
        for name in [
            "proxy-connection",
            "keep-alive",
            "proxy-authenticate",
            "proxy-authorization",
            "trailer",
            "transfer-encoding",
            "upgrade",
            "content-length",
        ] {
            headers.insert(name, HeaderValue::from_static("drop-this-value"));
        }
        headers.insert("x-safe", HeaderValue::from_static("forward-this-value"));

        assert_eq!(
            encode(StatusCode::EARLY_HINTS, Version::HTTP_11, &headers),
            Some(b"HTTP/1.1 103 Early Hints\r\nx-safe: forward-this-value\r\n\r\n".to_vec())
        );
    }

    #[test]
    fn downstream_h1_wire_version_does_not_follow_upstream_h2() {
        let upstream_version = Version::HTTP_2;
        let downstream_version = Version::HTTP_11;

        assert!(encode(StatusCode::EARLY_HINTS, upstream_version, &HeaderMap::new()).is_none());
        assert_eq!(
            encode(
                StatusCode::EARLY_HINTS,
                downstream_version,
                &HeaderMap::new()
            ),
            Some(b"HTTP/1.1 103 Early Hints\r\n\r\n".to_vec())
        );
    }

    #[test]
    fn only_http1_writes_are_eligible_for_informational_injection() {
        assert_eq!(
            classify_downstream_write(b"HTTP/1.1 200 OK\r\n"),
            DownstreamProtocol::Http1
        );
        assert_eq!(
            classify_downstream_write(b"HTTP/1.0 200 OK\r\n"),
            DownstreamProtocol::Http1
        );
        assert_eq!(
            classify_downstream_write(&[0, 0, 0, 4]),
            DownstreamProtocol::Http2
        );
    }

    #[test]
    fn h2_write_drops_queued_h1_informational_bytes() {
        let queue = Arc::new(InformationalQueue::default());
        queue.push(encode(StatusCode::EARLY_HINTS, Version::HTTP_11, &HeaderMap::new()).unwrap());
        let writes = Arc::new(Mutex::new(Vec::new()));
        let mut io = InformationalIo::new(
            RecordingIo {
                writes: writes.clone(),
            },
            queue,
        );
        let waker = futures::task::noop_waker();
        let mut cx = Context::from_waker(&waker);

        assert!(matches!(
            Pin::new(&mut io).poll_write(&mut cx, &[0, 0, 0, 4]),
            Poll::Ready(Ok(4))
        ));
        assert_eq!(*writes.lock().unwrap(), vec![vec![0, 0, 0, 4]]);
    }
}
