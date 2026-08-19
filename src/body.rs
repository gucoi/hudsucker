use crate::Error;
use futures::{Stream, TryStream, TryStreamExt};
use http_body_util::{combinators::BoxBody, Collected, Empty, Full, StreamBody};
use hyper::{
    body::{Body as HttpBody, Bytes, Frame, Incoming, SizeHint},
    Request, Response,
};
use std::{fmt, pin::Pin, sync::Arc, task::Poll};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum BodyTerminal {
    Completed,
    Failed,
    Cancelled,
}

struct BodyObserver {
    callback: Option<Arc<dyn Fn(BodyTerminal) + Send + Sync>>,
    data_callback: Option<Arc<dyn Fn(usize) + Send + Sync>>,
    remaining: Option<u64>,
}

impl fmt::Debug for BodyObserver {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("BodyObserver")
            .finish_non_exhaustive()
    }
}

impl BodyObserver {
    fn finish(&mut self, terminal: BodyTerminal) {
        if let Some(callback) = self.callback.take() {
            callback(terminal);
        }
    }

    fn observe_data(&mut self, len: usize) {
        if let Some(callback) = &self.data_callback {
            callback(len);
        }
        if let Some(remaining) = &mut self.remaining {
            *remaining = remaining.saturating_sub(len as u64);
            if *remaining == 0 {
                self.finish(BodyTerminal::Completed);
            }
        }
    }
}

impl Drop for BodyObserver {
    fn drop(&mut self) {
        self.finish(BodyTerminal::Cancelled);
    }
}

#[derive(Debug)]
enum Internal {
    BoxBody(BoxBody<Bytes, Error>),
    Collected(Collected<Bytes>),
    Empty(Empty<Bytes>),
    Full(Full<Bytes>),
    Incoming(Incoming),
    String(String),
}

/// Concrete implementation of [`Body`](HttpBody).
#[derive(Debug)]
pub struct Body {
    inner: Internal,
    observer: Option<BodyObserver>,
}

impl Drop for Body {
    fn drop(&mut self) {
        let terminal = if self.is_end_stream()
            || self
                .observer
                .as_ref()
                .is_some_and(|observer| observer.remaining == Some(0))
        {
            BodyTerminal::Completed
        } else {
            BodyTerminal::Cancelled
        };
        if let Some(observer) = &mut self.observer {
            observer.finish(terminal);
        }
    }
}

impl Body {
    pub fn empty() -> Self {
        Self::from(Empty::new())
    }

    pub fn from_stream<S>(stream: S) -> Self
    where
        S: TryStream + Send + Sync + 'static,
        S::Ok: Into<Bytes>,
        S::Error: Into<Error>,
    {
        Self {
            inner: Internal::BoxBody(BoxBody::new(StreamBody::new(
                stream
                    .map_ok(Into::into)
                    .map_ok(Frame::data)
                    .map_err(Into::into),
            ))),
            observer: None,
        }
    }

    pub fn from_frame_stream<S>(stream: S) -> Self
    where
        S: TryStream<Ok = Frame<Bytes>> + Send + Sync + 'static,
        S::Error: Into<Error>,
    {
        Self {
            inner: Internal::BoxBody(BoxBody::new(StreamBody::new(
                stream.map_ok(|frame| frame).map_err(Into::into),
            ))),
            observer: None,
        }
    }

    #[cfg(test)]
    pub(crate) fn with_terminal_observer(
        self,
        callback: impl Fn(BodyTerminal) + Send + Sync + 'static,
    ) -> Self {
        let expected = self.size_hint().exact();
        self.with_terminal_observer_and_expected_len(expected, callback)
    }

    #[cfg(test)]
    pub(crate) fn with_terminal_observer_and_expected_len(
        mut self,
        expected: Option<u64>,
        callback: impl Fn(BodyTerminal) + Send + Sync + 'static,
    ) -> Self {
        if self.is_end_stream() {
            callback(BodyTerminal::Completed);
        } else {
            self.observer = Some(BodyObserver {
                callback: Some(Arc::new(callback)),
                data_callback: None,
                remaining: expected,
            });
        }
        self
    }

    pub(crate) fn with_data_observer_and_terminal_observer(
        mut self,
        expected: Option<u64>,
        data_callback: impl Fn(usize) + Send + Sync + 'static,
        terminal_callback: impl Fn(BodyTerminal) + Send + Sync + 'static,
    ) -> Self {
        // Keep the observer installed for an end-stream body. A Full body
        // may still yield one DATA frame, and counting at poll_frame records
        // only bytes actually forwarded to the next body consumer.
        self.observer = Some(BodyObserver {
            callback: Some(Arc::new(terminal_callback)),
            data_callback: Some(Arc::new(data_callback)),
            remaining: expected,
        });
        self
    }
}

impl HttpBody for Body {
    type Data = Bytes;
    type Error = Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let exact_remaining = self.size_hint().exact();
        let result = match &mut self.inner {
            Internal::BoxBody(body) => Pin::new(body).poll_frame(cx),
            Internal::Collected(body) => Pin::new(body).poll_frame(cx).map_err(|e| match e {}),
            Internal::Empty(body) => Pin::new(body).poll_frame(cx).map_err(|e| match e {}),
            Internal::Full(body) => Pin::new(body).poll_frame(cx).map_err(|e| match e {}),
            Internal::Incoming(body) => Pin::new(body).poll_frame(cx).map_err(Error::from),
            Internal::String(body) => Pin::new(body).poll_frame(cx).map_err(|e| match e {}),
        };
        let completed_with_last_frame = match &result {
            Poll::Ready(Some(Ok(frame))) => {
                self.is_end_stream()
                    || exact_remaining.is_some_and(|remaining| {
                        frame
                            .data_ref()
                            .is_some_and(|data| data.len() as u64 >= remaining)
                    })
            }
            _ => false,
        };
        if let Poll::Ready(value) = &result {
            match value {
                None => {
                    if let Some(observer) = &mut self.observer {
                        observer.finish(BodyTerminal::Completed);
                    }
                }
                Some(Err(_)) => {
                    if let Some(observer) = &mut self.observer {
                        observer.finish(BodyTerminal::Failed);
                    }
                }
                Some(Ok(frame)) if completed_with_last_frame => {
                    if let Some(observer) = &mut self.observer {
                        if let Some(data) = frame.data_ref() {
                            observer.observe_data(data.len());
                        }
                        observer.finish(BodyTerminal::Completed);
                    }
                }
                Some(Ok(frame)) => {
                    if let Some(observer) = &mut self.observer {
                        if let Some(data) = frame.data_ref() {
                            observer.observe_data(data.len());
                        }
                    }
                }
            }
        }
        result
    }

    fn is_end_stream(&self) -> bool {
        match &self.inner {
            Internal::BoxBody(body) => body.is_end_stream(),
            Internal::Collected(body) => body.is_end_stream(),
            Internal::Empty(body) => body.is_end_stream(),
            Internal::Full(body) => body.is_end_stream(),
            Internal::Incoming(body) => body.is_end_stream(),
            Internal::String(body) => body.is_end_stream(),
        }
    }

    fn size_hint(&self) -> SizeHint {
        match &self.inner {
            Internal::BoxBody(body) => body.size_hint(),
            Internal::Collected(body) => body.size_hint(),
            Internal::Empty(body) => body.size_hint(),
            Internal::Full(body) => body.size_hint(),
            Internal::Incoming(body) => body.size_hint(),
            Internal::String(body) => body.size_hint(),
        }
    }
}

impl From<BoxBody<Bytes, Error>> for Body {
    fn from(value: BoxBody<Bytes, Error>) -> Self {
        Self {
            inner: Internal::BoxBody(value),
            observer: None,
        }
    }
}

impl From<Collected<Bytes>> for Body {
    fn from(value: Collected<Bytes>) -> Self {
        Self {
            inner: Internal::Collected(value),
            observer: None,
        }
    }
}

impl From<Empty<Bytes>> for Body {
    fn from(value: Empty<Bytes>) -> Self {
        Self {
            inner: Internal::Empty(value),
            observer: None,
        }
    }
}

impl From<Full<Bytes>> for Body {
    fn from(value: Full<Bytes>) -> Self {
        Self {
            inner: Internal::Full(value),
            observer: None,
        }
    }
}

impl From<Incoming> for Body {
    fn from(value: Incoming) -> Self {
        Self {
            inner: Internal::Incoming(value),
            observer: None,
        }
    }
}

impl<S> From<StreamBody<S>> for Body
where
    S: Stream<Item = Result<Frame<Bytes>, Error>> + Send + Sync + 'static,
{
    fn from(value: StreamBody<S>) -> Self {
        Self {
            inner: Internal::BoxBody(BoxBody::new(value)),
            observer: None,
        }
    }
}

impl From<String> for Body {
    fn from(value: String) -> Self {
        Self {
            inner: Internal::String(value),
            observer: None,
        }
    }
}

impl From<&'static str> for Body {
    fn from(value: &'static str) -> Self {
        Self {
            inner: Internal::Full(Full::new(Bytes::from_static(value.as_bytes()))),
            observer: None,
        }
    }
}

impl From<&'static [u8]> for Body {
    fn from(value: &'static [u8]) -> Self {
        Self {
            inner: Internal::Full(Full::new(Bytes::from_static(value))),
            observer: None,
        }
    }
}

impl From<Box<[u8]>> for Body {
    fn from(value: Box<[u8]>) -> Self {
        Self {
            inner: Internal::Full(Full::new(Bytes::from(value))),
            observer: None,
        }
    }
}

impl From<Vec<u8>> for Body {
    fn from(value: Vec<u8>) -> Self {
        Self {
            inner: Internal::Full(Full::new(Bytes::from(value))),
            observer: None,
        }
    }
}

impl From<Bytes> for Body {
    fn from(value: Bytes) -> Self {
        Self {
            inner: Internal::Full(Full::new(value)),
            observer: None,
        }
    }
}

impl<T> From<Request<T>> for Body
where
    T: Into<Body>,
{
    fn from(value: Request<T>) -> Self {
        value.into_body().into()
    }
}

impl<T> From<Response<T>> for Body
where
    T: Into<Body>,
{
    fn from(value: Response<T>) -> Self {
        value.into_body().into()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use http::HeaderMap;
    use http_body_util::BodyExt;
    use std::sync::Mutex;

    #[tokio::test]
    async fn terminal_observer_completes_on_the_last_exact_frame() {
        let terminals = Arc::new(Mutex::new(Vec::new()));
        let observed = terminals.clone();
        let body = Body::from(Bytes::from_static(b"ok")).with_terminal_observer(move |terminal| {
            observed.lock().unwrap().push(terminal);
        });
        assert_eq!(body.collect().await.unwrap().to_bytes(), "ok");
        assert_eq!(
            terminals.lock().unwrap().as_slice(),
            &[BodyTerminal::Completed]
        );
    }

    #[tokio::test]
    async fn data_observer_counts_only_data_frames() {
        let bytes = Arc::new(Mutex::new(0usize));
        let observed = bytes.clone();
        let terminals = Arc::new(Mutex::new(Vec::new()));
        let terminal_observed = terminals.clone();
        let body = Body::from_frame_stream(futures::stream::iter([
            Ok::<_, Error>(Frame::data(Bytes::from_static(b"hello"))),
            Ok(Frame::trailers(HeaderMap::new())),
        ]))
        .with_data_observer_and_terminal_observer(
            None,
            move |len| *observed.lock().unwrap() += len,
            move |terminal| terminal_observed.lock().unwrap().push(terminal),
        );

        assert_eq!(body.collect().await.unwrap().to_bytes(), "hello");
        assert_eq!(*bytes.lock().unwrap(), 5);
        assert_eq!(
            terminals.lock().unwrap().as_slice(),
            &[BodyTerminal::Completed]
        );
    }

    #[tokio::test]
    async fn data_observer_counts_full_body_before_terminal_completion() {
        let bytes = Arc::new(Mutex::new(0usize));
        let observed = bytes.clone();
        let terminals = Arc::new(Mutex::new(Vec::new()));
        let terminal_observed = terminals.clone();
        let body = Body::from(Bytes::from_static(b"hello"))
            .with_data_observer_and_terminal_observer(
                Some(5),
                move |len| *observed.lock().unwrap() += len,
                move |terminal| terminal_observed.lock().unwrap().push(terminal),
            );

        assert_eq!(body.collect().await.unwrap().to_bytes(), "hello");
        assert_eq!(*bytes.lock().unwrap(), 5);
        assert_eq!(
            terminals.lock().unwrap().as_slice(),
            &[BodyTerminal::Completed]
        );
    }

    #[tokio::test]
    async fn from_frame_stream_preserves_data_and_trailers_when_collected() {
        let mut trailers = HeaderMap::new();
        trailers.insert("x-test-trailer", "preserved".parse().unwrap());
        let stream = futures::stream::iter([
            Ok::<_, Error>(Frame::data(Bytes::from_static(b"ok"))),
            Ok(Frame::trailers(trailers.clone())),
        ]);

        let collected = Body::from_frame_stream(stream).collect().await.unwrap();

        assert_eq!(collected.trailers(), Some(&trailers));
        assert_eq!(collected.to_bytes(), Bytes::from_static(b"ok"));
    }
}
