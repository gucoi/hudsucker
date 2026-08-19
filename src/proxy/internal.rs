use super::informational::{encode, InformationalIo, InformationalQueue};
use crate::{
    body::{Body, BodyTerminal},
    certificate_authority::CertificateAuthority,
    rewind::{ArrayPrefix, Rewind},
    tee::Tee,
    BoxedUpstreamStream, HttpContext, HttpHandler, LocalResponseFailure, RequestOrResponse,
    UpstreamDialer, UpstreamLifecycleEvent, UpstreamLifecycleObserver, UpstreamLifecyclePhase,
    UpstreamRouteMetadata, WebSocketContext, WebSocketHandler,
};
use futures::{Sink, Stream, StreamExt};
use http::uri::{Authority, Scheme};
use hyper::{
    body::Incoming, header::Entry, service::service_fn, upgrade::Upgraded, Method, Request,
    Response, StatusCode, Uri,
};
use hyper_util::{
    client::legacy::{connect::Connect, Client},
    rt::{TokioExecutor, TokioIo},
    server::conn::auto::Builder as ServerBuilder,
};
use std::{
    convert::Infallible,
    error::Error as StdError,
    io,
    net::SocketAddr,
    pin::Pin,
    sync::{
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
        Arc, Mutex,
    },
    task::{Context, Poll},
};
use tokio::{io::AsyncReadExt, net::TcpStream, sync::Notify, task::JoinHandle};
use tokio_rustls::{LazyConfigAcceptor, StartHandshake};
use tokio_tungstenite::{
    tungstenite::{self, Message},
    Connector, WebSocketStream,
};
use tracing::{error, info_span, instrument, warn, Instrument, Span};

fn bad_request() -> Response<Body> {
    Response::builder()
        .status(StatusCode::BAD_REQUEST)
        .body(Body::empty())
        .expect("Failed to build response")
}

fn error_chain_contains<E: StdError + 'static>(
    err: &(dyn StdError + 'static),
    f: impl Fn(&E) -> bool,
) -> bool {
    let mut source = Some(err);
    while let Some(err) = source {
        if err.downcast_ref::<E>().is_some_and(&f) {
            return true;
        }
        source = err.source();
    }
    false
}

fn error_is_shutdown(err: &(dyn StdError + 'static)) -> bool {
    error_chain_contains::<hyper::Error>(err, |err| err.is_shutdown())
}

fn error_is_unexpected_eof(err: &(dyn StdError + 'static)) -> bool {
    error_chain_contains::<io::Error>(err, |err| err.kind() == io::ErrorKind::UnexpectedEof)
}

fn error_chain_io_kind(err: &(dyn StdError + 'static)) -> Option<io::ErrorKind> {
    let mut source = Some(err);
    while let Some(error) = source {
        if let Some(error) = error.downcast_ref::<io::Error>() {
            return Some(error.kind());
        }
        source = error.source();
    }
    None
}

fn spawn_with_trace<T: Send + Sync + 'static>(
    fut: impl Future<Output = T> + Send + 'static,
    span: Span,
) -> JoinHandle<T> {
    tokio::spawn(fut.instrument(span))
}

#[derive(Default)]
struct ConnectionTaskState {
    active: AtomicUsize,
    cancelled: AtomicBool,
    changed: Notify,
    cancellation: Notify,
}

pub(crate) struct ConnectionTaskOwner {
    state: Arc<ConnectionTaskState>,
}

#[derive(Clone)]
pub(crate) struct ConnectionTaskSpawner {
    state: Arc<ConnectionTaskState>,
}

struct ActiveTaskGuard {
    state: Arc<ConnectionTaskState>,
}

impl Drop for ActiveTaskGuard {
    fn drop(&mut self) {
        self.state.active.fetch_sub(1, Ordering::AcqRel);
        self.state.changed.notify_waiters();
    }
}

impl ConnectionTaskOwner {
    pub(crate) fn new() -> (Self, ConnectionTaskSpawner) {
        let state = Arc::new(ConnectionTaskState::default());
        (
            Self {
                state: state.clone(),
            },
            ConnectionTaskSpawner { state },
        )
    }

    pub(crate) fn cancel(&self) {
        self.state.cancelled.store(true, Ordering::Release);
        self.state.cancellation.notify_waiters();
    }

    pub(crate) async fn wait(&self) {
        loop {
            if self.state.active.load(Ordering::Acquire) == 0 {
                return;
            }
            let changed = self.state.changed.notified();
            if self.state.active.load(Ordering::Acquire) == 0 {
                return;
            }
            changed.await;
        }
    }
}

impl Drop for ConnectionTaskOwner {
    fn drop(&mut self) {
        self.cancel();
    }
}

impl ConnectionTaskSpawner {
    fn spawn(&self, fut: impl Future<Output = ()> + Send + 'static, span: Span) {
        self.state.active.fetch_add(1, Ordering::AcqRel);
        let state = self.state.clone();
        spawn_with_trace(
            async move {
                let _guard = ActiveTaskGuard {
                    state: state.clone(),
                };
                let cancelled = async {
                    loop {
                        if state.cancelled.load(Ordering::Acquire) {
                            return;
                        }
                        let notified = state.cancellation.notified();
                        if state.cancelled.load(Ordering::Acquire) {
                            return;
                        }
                        notified.await;
                    }
                };
                tokio::select! {
                    _ = cancelled => {}
                    _ = fut => {}
                }
            },
            span,
        );
    }
}

struct OperationState {
    observer: Option<Arc<dyn UpstreamLifecycleObserver>>,
    operation_id: u64,
    uri: Mutex<Uri>,
    route: Mutex<Option<UpstreamRouteMetadata>>,
    bytes_up: AtomicU64,
    bytes_down: AtomicU64,
    terminal: AtomicBool,
}

#[derive(Clone)]
struct OperationLifecycle {
    state: Arc<OperationState>,
}

impl OperationLifecycle {
    fn new(
        observer: Option<Arc<dyn UpstreamLifecycleObserver>>,
        operation_id: u64,
        uri: Uri,
    ) -> Self {
        let value = Self {
            state: Arc::new(OperationState {
                observer,
                operation_id,
                uri: Mutex::new(uri),
                route: Mutex::new(None),
                bytes_up: AtomicU64::new(0),
                bytes_down: AtomicU64::new(0),
                terminal: AtomicBool::new(false),
            }),
        };
        value.emit(UpstreamLifecyclePhase::OperationStarted, None);
        value
    }

    fn operation_id(&self) -> u64 {
        self.state.operation_id
    }

    fn set_uri(&self, uri: Uri) {
        if let Ok(mut current) = self.state.uri.lock() {
            *current = uri;
        }
    }

    fn set_route(&self, route: Option<UpstreamRouteMetadata>) {
        if let Ok(mut current) = self.state.route.lock() {
            *current = route;
        }
    }

    fn add_bytes_up(&self, bytes: u64) {
        self.state.bytes_up.fetch_add(bytes, Ordering::SeqCst);
    }

    fn add_bytes_down(&self, bytes: u64) {
        self.state.bytes_down.fetch_add(bytes, Ordering::SeqCst);
    }

    fn emit(&self, phase: UpstreamLifecyclePhase, error_kind: Option<io::ErrorKind>) {
        let Some(observer) = &self.state.observer else {
            return;
        };
        let uri = self
            .state
            .uri
            .lock()
            .map(|value| value.clone())
            .unwrap_or_else(|_| Uri::from_static("http://invalid/"));
        let route = self
            .state
            .route
            .lock()
            .map(|value| value.clone())
            .unwrap_or_default();
        observer.observe(UpstreamLifecycleEvent {
            operation_id: self.state.operation_id,
            uri,
            phase,
            route,
            bytes_up: self.state.bytes_up.load(Ordering::SeqCst),
            bytes_down: self.state.bytes_down.load(Ordering::SeqCst),
            error_kind,
        });
    }

    fn finish(&self, phase: UpstreamLifecyclePhase, error_kind: Option<io::ErrorKind>) {
        if self
            .state
            .terminal
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            self.emit(phase, error_kind);
        }
    }

    fn completed(&self) {
        self.finish(UpstreamLifecyclePhase::RelayCompleted, None);
    }

    fn failed(&self, error_kind: Option<io::ErrorKind>) {
        self.finish(UpstreamLifecyclePhase::RelayFailed, error_kind);
    }

    fn observe_response_body(&self, body: Body, expected_len: Option<u64>) -> Body {
        let lifecycle = self.clone();
        let byte_lifecycle = self.clone();
        body.with_data_observer_and_terminal_observer(
            expected_len,
            move |bytes| byte_lifecycle.add_bytes_down(bytes as u64),
            move |terminal| match terminal {
                BodyTerminal::Completed => lifecycle.completed(),
                BodyTerminal::Failed => lifecycle.failed(Some(io::ErrorKind::Other)),
                BodyTerminal::Cancelled => lifecycle.finish(
                    UpstreamLifecyclePhase::Cancelled,
                    Some(io::ErrorKind::Interrupted),
                ),
            },
        )
    }

    fn observe_request_body(&self, body: Body, expected_len: Option<u64>) -> Body {
        let byte_lifecycle = self.clone();
        let terminal_lifecycle = self.clone();
        body.with_data_observer_and_terminal_observer(
            expected_len,
            move |bytes| byte_lifecycle.add_bytes_up(bytes as u64),
            move |terminal| match terminal {
                // A completed request body is not the terminal state of the
                // HTTP operation. The response body owns successful completion.
                BodyTerminal::Completed => {}
                BodyTerminal::Failed => terminal_lifecycle.failed(Some(io::ErrorKind::Other)),
                BodyTerminal::Cancelled => terminal_lifecycle.finish(
                    UpstreamLifecyclePhase::Cancelled,
                    Some(io::ErrorKind::Interrupted),
                ),
            },
        )
    }
}

fn response_body_len(response: &Response<Body>) -> Option<u64> {
    response
        .headers()
        .get(hyper::header::CONTENT_LENGTH)?
        .to_str()
        .ok()?
        .parse()
        .ok()
}

fn request_body_len(request: &Request<Body>) -> Option<u64> {
    request
        .headers()
        .get(hyper::header::CONTENT_LENGTH)?
        .to_str()
        .ok()?
        .parse()
        .ok()
}

fn downstream_supports_informational(version: hyper::Version) -> bool {
    matches!(version, hyper::Version::HTTP_10 | hyper::Version::HTTP_11)
}

fn response_failure_marker(response: &mut Response<Body>) -> Option<io::ErrorKind> {
    response
        .extensions_mut()
        .remove::<LocalResponseFailure>()
        .map(LocalResponseFailure::error_kind)
}

fn local_response_error_kind(status: StatusCode) -> Option<io::ErrorKind> {
    if status == StatusCode::NOT_IMPLEMENTED {
        Some(io::ErrorKind::Unsupported)
    } else if status.is_client_error() {
        Some(io::ErrorKind::InvalidInput)
    } else if status.is_server_error() {
        Some(io::ErrorKind::Other)
    } else {
        None
    }
}

fn observe_request_local_response(
    lifecycle: &OperationLifecycle,
    mut response: Response<Body>,
) -> Response<Body> {
    if let Some(error_kind) = response_failure_marker(&mut response)
        .or_else(|| local_response_error_kind(response.status()))
    {
        lifecycle.failed(Some(error_kind));
    }

    let expected_len = response_body_len(&response);
    let (parts, body) = response.into_parts();
    Response::from_parts(parts, lifecycle.observe_response_body(body, expected_len))
}

fn observe_handled_response(
    lifecycle: &OperationLifecycle,
    mut response: Response<Body>,
) -> Response<Body> {
    if let Some(error_kind) = response_failure_marker(&mut response) {
        lifecycle.failed(Some(error_kind));
    }

    let expected_len = response_body_len(&response);
    let (parts, body) = response.into_parts();
    Response::from_parts(parts, lifecycle.observe_response_body(body, expected_len))
}

impl Drop for OperationState {
    fn drop(&mut self) {
        if !self.terminal.swap(true, Ordering::AcqRel) {
            let uri = self
                .uri
                .lock()
                .map(|value| value.clone())
                .unwrap_or_else(|_| Uri::from_static("http://invalid/"));
            let route = self
                .route
                .lock()
                .map(|value| value.clone())
                .unwrap_or_default();
            if let Some(observer) = &self.observer {
                observer.observe(UpstreamLifecycleEvent {
                    operation_id: self.operation_id,
                    uri,
                    phase: UpstreamLifecyclePhase::Cancelled,
                    route,
                    bytes_up: self.bytes_up.load(Ordering::SeqCst),
                    bytes_down: self.bytes_down.load(Ordering::SeqCst),
                    error_kind: Some(io::ErrorKind::Interrupted),
                });
            }
        }
    }
}

pub(crate) struct InternalProxy<C, CA, H, W> {
    pub ca: Arc<CA>,
    pub client: Client<C, Body>,
    pub server: ServerBuilder<TokioExecutor>,
    pub http_handler: H,
    pub websocket_handler: W,
    pub websocket_connector: Option<Connector>,
    pub upstream_dialer: Option<Arc<dyn UpstreamDialer>>,
    pub upstream_lifecycle_observer: Option<Arc<dyn UpstreamLifecycleObserver>>,
    pub next_operation_id: Arc<AtomicU64>,
    pub task_spawner: ConnectionTaskSpawner,
    pub client_addr: SocketAddr,
    pub informational_queue: Option<Arc<InformationalQueue>>,
}

impl<C, CA, H, W> Clone for InternalProxy<C, CA, H, W>
where
    C: Clone,
    H: Clone,
    W: Clone,
{
    fn clone(&self) -> Self {
        InternalProxy {
            ca: Arc::clone(&self.ca),
            client: self.client.clone(),
            server: self.server.clone(),
            http_handler: self.http_handler.clone(),
            websocket_handler: self.websocket_handler.clone(),
            websocket_connector: self.websocket_connector.clone(),
            upstream_dialer: self.upstream_dialer.clone(),
            upstream_lifecycle_observer: self.upstream_lifecycle_observer.clone(),
            next_operation_id: self.next_operation_id.clone(),
            task_spawner: self.task_spawner.clone(),
            client_addr: self.client_addr,
            informational_queue: self.informational_queue.clone(),
        }
    }
}

impl<C, CA, H, W> InternalProxy<C, CA, H, W>
where
    C: Connect + Clone + Send + Sync + 'static,
    CA: CertificateAuthority,
    H: HttpHandler,
    W: WebSocketHandler,
{
    fn context(&self, operation_id: u64) -> HttpContext {
        HttpContext {
            client_addr: self.client_addr,
            operation_id,
        }
    }

    fn upstream_uri(scheme: Scheme, authority: &Authority) -> io::Result<Uri> {
        format!("{}://{}/", scheme.as_str(), authority)
            .parse()
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))
    }

    fn next_operation_id(&self) -> u64 {
        self.next_operation_id.fetch_add(1, Ordering::Relaxed)
    }

    async fn connect_upstream_with_operation(
        &self,
        lifecycle: &OperationLifecycle,
        scheme: Scheme,
        authority: &Authority,
    ) -> io::Result<BoxedUpstreamStream> {
        let uri = Self::upstream_uri(scheme, authority)?;
        lifecycle.set_uri(uri.clone());
        lifecycle.emit(UpstreamLifecyclePhase::DialStarted, None);
        if let Some(dialer) = &self.upstream_dialer {
            let result = dialer
                .connect_with_operation(lifecycle.operation_id(), uri)
                .await;
            match result {
                Ok(connection) => {
                    lifecycle.set_route(connection.route);
                    lifecycle.emit(UpstreamLifecyclePhase::DialSucceeded, None);
                    return Ok(connection.stream);
                }
                Err(error) => {
                    lifecycle.finish(UpstreamLifecyclePhase::DialFailed, Some(error.kind()));
                    return Err(error);
                }
            }
        }

        let result = TcpStream::connect(authority.as_ref())
            .await
            .map(|stream| Box::new(stream) as BoxedUpstreamStream);
        match &result {
            Ok(_) => lifecycle.emit(UpstreamLifecyclePhase::DialSucceeded, None),
            Err(error) => lifecycle.finish(UpstreamLifecyclePhase::DialFailed, Some(error.kind())),
        }
        result
    }

    #[instrument(
        skip_all,
        fields(
            version = ?req.version(),
            method = %req.method(),
            uri=%req.uri(),
            client_addr = %self.client_addr,
        )
    )]
    pub(crate) async fn proxy(
        mut self,
        req: Request<Incoming>,
    ) -> Result<Response<Body>, Infallible> {
        let downstream_version = req.version();
        let operation_id = self.next_operation_id();
        let lifecycle = OperationLifecycle::new(
            self.upstream_lifecycle_observer.clone(),
            operation_id,
            req.uri().clone(),
        );
        let ctx = self.context(operation_id);

        let req = match self
            .http_handler
            .handle_request(&ctx, req.map(Body::from))
            .instrument(info_span!("handle_request"))
            .await
        {
            RequestOrResponse::Request(req) => {
                lifecycle.set_uri(req.uri().clone());
                let expected_len = request_body_len(&req);
                let (parts, body) = req.into_parts();
                Request::from_parts(parts, lifecycle.observe_request_body(body, expected_len))
            }
            RequestOrResponse::Response(res) => {
                return Ok(observe_request_local_response(&lifecycle, res));
            }
        };

        if req.method() == Method::CONNECT {
            Ok(self.process_connect(req, lifecycle))
        } else if hyper_tungstenite::is_upgrade_request(&req) {
            Ok(self.upgrade_websocket(req, lifecycle))
        } else {
            let mut req = normalize_request(req);
            if downstream_supports_informational(downstream_version) {
                if let Some(queue) = &self.informational_queue {
                    let queue = queue.clone();
                    let wire_version = downstream_version;
                    hyper::ext::on_informational(&mut req, move |res| {
                        if let Some(bytes) = encode(res.status(), wire_version, res.headers()) {
                            queue.push(bytes);
                        }
                    });
                }
            }

            let res = self
                .client
                .request(req)
                .instrument(info_span!("proxy_request"))
                .await;

            match res {
                Ok(res) => {
                    lifecycle.set_route(res.extensions().get::<UpstreamRouteMetadata>().cloned());
                    let res = self
                        .http_handler
                        .handle_response(&ctx, res.map(Body::from))
                        .instrument(info_span!("handle_response"))
                        .await;
                    Ok(observe_handled_response(&lifecycle, res))
                }
                Err(err) => {
                    lifecycle.failed(error_chain_io_kind(&err));
                    Ok(self
                        .http_handler
                        .handle_error(&ctx, err)
                        .instrument(info_span!("handle_error"))
                        .await)
                }
            }
        }
    }

    fn process_connect(
        mut self,
        mut req: Request<Body>,
        lifecycle: OperationLifecycle,
    ) -> Response<Body> {
        match req.uri().authority().cloned() {
            Some(authority) => {
                if let Ok(uri) = Self::upstream_uri(Scheme::HTTP, &authority) {
                    lifecycle.set_uri(uri);
                }
                let span = info_span!("process_connect");
                let task_spawner = self.task_spawner.clone();
                let fut = async move {
                    match hyper::upgrade::on(&mut req).await {
                        Ok(upgraded) => {
                            let mut upgraded = TokioIo::new(upgraded);
                            let mut buffer = [0; 4];
                            let bytes_read = match upgraded.read(&mut buffer).await {
                                Ok(bytes_read) => bytes_read,
                                Err(e) => {
                                    lifecycle.failed(Some(e.kind()));
                                    error!(
                                        error = &e as &dyn StdError,
                                        "Failed to read from upgraded connection"
                                    );
                                    return;
                                }
                            };

                            let prefix = ArrayPrefix::new(buffer, bytes_read);
                            let mut upgraded = Rewind::new(prefix, upgraded);

                            if self
                                .http_handler
                                .should_intercept_connect(
                                    &self.context(lifecycle.operation_id()),
                                    &req,
                                )
                                .await
                            {
                                if buffer == *b"GET " {
                                    let relay_result = self
                                        .clone()
                                        .serve_stream(
                                            TokioIo::new(upgraded),
                                            Scheme::HTTP,
                                            authority,
                                        )
                                        .await;
                                    if relay_result.is_ok() {
                                        lifecycle.completed();
                                    } else {
                                        lifecycle.failed(None);
                                    }
                                    if let Err(e) = relay_result {
                                        error!(error = &e, "WebSocket connect error");
                                    }

                                    return;
                                } else if buffer[..2] == *b"\x16\x03" {
                                    let upgraded = Tee::new(upgraded);

                                    let start = match LazyConfigAcceptor::new(
                                        tokio_rustls::rustls::server::Acceptor::default(),
                                        upgraded,
                                    )
                                    .await
                                    {
                                        Ok(start) => start,
                                        Err(e) => {
                                            lifecycle.failed(error_chain_io_kind(&e));
                                            error!(
                                                error = &e as &dyn StdError,
                                                "Failed to read TLS client hello"
                                            );
                                            return;
                                        }
                                    };

                                    if !self
                                        .http_handler
                                        .should_intercept_tls(
                                            &self.context(lifecycle.operation_id()),
                                            start.client_hello(),
                                        )
                                        .await
                                    {
                                        let mut server = match self
                                            .connect_upstream_with_operation(
                                                &lifecycle,
                                                Scheme::HTTPS,
                                                &authority,
                                            )
                                            .await
                                        {
                                            Ok(server) => server,
                                            Err(e) => {
                                                error!(
                                                    error = &e as &dyn StdError,
                                                    "Failed to connect to {}", authority
                                                );
                                                return;
                                            }
                                        };

                                        let relay_result = tokio::io::copy_bidirectional(
                                            &mut start.io.rewind(),
                                            &mut server,
                                        )
                                        .await;
                                        if let Ok((bytes_up, bytes_down)) = &relay_result {
                                            lifecycle.add_bytes_up(*bytes_up);
                                            lifecycle.add_bytes_down(*bytes_down);
                                        }
                                        match &relay_result {
                                            Ok(_) => lifecycle.completed(),
                                            Err(error) => lifecycle.failed(Some(error.kind())),
                                        }
                                        if let Err(e) = relay_result {
                                            error!(
                                                error = &e as &dyn StdError,
                                                "Failed to tunnel to {}", authority
                                            );
                                        }

                                        return;
                                    }

                                    let server_config = self
                                        .ca
                                        .gen_server_config(
                                            start
                                                .client_hello()
                                                .server_name()
                                                .and_then(|name| Authority::try_from(name).ok())
                                                .as_ref()
                                                .unwrap_or(&authority),
                                        )
                                        .instrument(info_span!("gen_server_config"))
                                        .await;

                                    let stream = match StartHandshake::from_parts(
                                        start.accepted,
                                        start.io.into_inner(),
                                    )
                                    .into_stream(server_config)
                                    .await
                                    {
                                        Ok(stream) => TokioIo::new(stream),
                                        Err(e) => {
                                            lifecycle.failed(error_chain_io_kind(&e));
                                            error!(
                                                error = &e as &dyn StdError,
                                                "Failed to establish TLS connection"
                                            );
                                            return;
                                        }
                                    };

                                    let relay_result = self
                                        .clone()
                                        .serve_stream(stream, Scheme::HTTPS, authority)
                                        .await;
                                    if relay_result.is_ok() {
                                        lifecycle.completed();
                                    } else {
                                        lifecycle.failed(None);
                                    }
                                    if let Err(e) = relay_result {
                                        if !error_is_shutdown(e.as_ref())
                                            && !error_is_unexpected_eof(e.as_ref())
                                        {
                                            error!(error = &e, "HTTPS connect error");
                                        }
                                    }

                                    return;
                                } else {
                                    lifecycle.failed(Some(io::ErrorKind::InvalidData));
                                    warn!(
                                        "Unknown protocol, read '{:02X?}' from upgraded connection",
                                        &buffer[..bytes_read]
                                    );
                                }
                            }

                            let mut server = match self
                                .connect_upstream_with_operation(
                                    &lifecycle,
                                    Scheme::HTTP,
                                    &authority,
                                )
                                .await
                            {
                                Ok(server) => server,
                                Err(e) => {
                                    error!(
                                        error = &e as &dyn StdError,
                                        "Failed to connect to {}", authority
                                    );
                                    return;
                                }
                            };

                            let relay_result =
                                tokio::io::copy_bidirectional(&mut upgraded, &mut server).await;
                            if let Ok((bytes_up, bytes_down)) = &relay_result {
                                lifecycle.add_bytes_up(*bytes_up);
                                lifecycle.add_bytes_down(*bytes_down);
                            }
                            match &relay_result {
                                Ok(_) => lifecycle.completed(),
                                Err(error) => lifecycle.failed(Some(error.kind())),
                            }
                            if let Err(e) = relay_result {
                                error!(
                                    error = &e as &dyn StdError,
                                    "Failed to tunnel to {}", authority
                                );
                            }
                        }
                        Err(e) => {
                            lifecycle.failed(error_chain_io_kind(&e));
                            error!(error = &e as &dyn StdError, "Upgrade error")
                        }
                    };
                };

                task_spawner.spawn(fut, span);
                Response::new(Body::empty())
            }
            None => {
                lifecycle.failed(Some(io::ErrorKind::InvalidInput));
                bad_request()
            }
        }
    }

    #[instrument(skip_all)]
    fn upgrade_websocket(
        self,
        req: Request<Body>,
        lifecycle: OperationLifecycle,
    ) -> Response<Body> {
        let mut req = {
            let (mut parts, _) = req.into_parts();

            parts.uri = {
                let mut parts = parts.uri.into_parts();

                parts.scheme = if parts.scheme.unwrap_or(Scheme::HTTP) == Scheme::HTTP {
                    Some("ws".try_into().expect("Failed to convert scheme"))
                } else {
                    Some("wss".try_into().expect("Failed to convert scheme"))
                };

                match Uri::from_parts(parts) {
                    Ok(uri) => uri,
                    Err(_) => {
                        lifecycle.failed(Some(io::ErrorKind::InvalidInput));
                        return bad_request();
                    }
                }
            };

            Request::from_parts(parts, ())
        };
        lifecycle.set_uri(req.uri().clone());

        match hyper_tungstenite::upgrade(&mut req, None) {
            Ok((res, websocket)) => {
                let span = info_span!("websocket");
                let task_spawner = self.task_spawner.clone();
                let fut = async move {
                    match websocket.await {
                        Ok(ws) => {
                            let relay_result =
                                self.clone().handle_websocket(ws, req, &lifecycle).await;
                            if relay_result.is_ok() {
                                lifecycle.completed();
                            } else {
                                lifecycle.failed(
                                    relay_result
                                        .as_ref()
                                        .err()
                                        .and_then(|error| error_chain_io_kind(error)),
                                );
                            }
                            if let Err(e) = relay_result {
                                error!(error = &e as &dyn StdError, "Failed to handle WebSocket");
                            }
                        }
                        Err(e) => {
                            lifecycle.failed(error_chain_io_kind(&e));
                            error!(
                                error = &e as &dyn StdError,
                                "Failed to upgrade to WebSocket"
                            );
                        }
                    }
                };

                task_spawner.spawn(fut, span);
                res.map(Body::from)
            }
            Err(_) => {
                lifecycle.failed(Some(io::ErrorKind::InvalidInput));
                bad_request()
            }
        }
    }

    #[instrument(skip_all)]
    async fn handle_websocket(
        self,
        client_socket: WebSocketStream<TokioIo<Upgraded>>,
        req: Request<()>,
        lifecycle: &OperationLifecycle,
    ) -> Result<(), tungstenite::Error> {
        let uri = req.uri().clone();

        let stream: BoxedUpstreamStream = if let Some(dialer) = &self.upstream_dialer {
            lifecycle.emit(UpstreamLifecyclePhase::DialStarted, None);
            match dialer
                .connect_with_operation(lifecycle.operation_id(), uri.clone())
                .await
            {
                Ok(connection) => {
                    lifecycle.set_route(connection.route);
                    lifecycle.emit(UpstreamLifecyclePhase::DialSucceeded, None);
                    connection.stream
                }
                Err(error) => {
                    lifecycle.finish(UpstreamLifecyclePhase::DialFailed, Some(error.kind()));
                    return Err(tungstenite::Error::Io(error));
                }
            }
        } else {
            let authority = uri.authority().ok_or_else(|| {
                tungstenite::Error::Io(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "WebSocket URI has no authority",
                ))
            })?;
            Box::new(TcpStream::connect(authority.as_ref()).await?)
        };

        #[cfg(any(feature = "rustls-client", feature = "native-tls-client"))]
        let (server_socket, _) = tokio_tungstenite::client_async_tls_with_config(
            req,
            stream,
            None,
            self.websocket_connector,
        )
        .await?;

        #[cfg(not(any(feature = "rustls-client", feature = "native-tls-client")))]
        let (server_socket, _) = tokio_tungstenite::client_async(req, stream).await?;

        let (server_sink, server_stream) = server_socket.split();
        let (client_sink, client_stream) = client_socket.split();
        let client_addr = self.client_addr;

        let InternalProxy {
            websocket_handler, ..
        } = self;

        let server_to_client = spawn_message_forwarder(
            server_stream,
            client_sink,
            websocket_handler.clone(),
            WebSocketContext::ServerToClient {
                src: uri.clone(),
                dst: client_addr,
            },
            {
                let lifecycle = lifecycle.clone();
                move |bytes| lifecycle.add_bytes_down(bytes)
            },
        );

        let client_to_server = spawn_message_forwarder(
            client_stream,
            server_sink,
            websocket_handler,
            WebSocketContext::ClientToServer {
                src: client_addr,
                dst: uri,
            },
            {
                let lifecycle = lifecycle.clone();
                move |bytes| lifecycle.add_bytes_up(bytes)
            },
        );

        tokio::pin!(server_to_client, client_to_server);
        tokio::select! {
            _ = &mut server_to_client => {}
            _ = &mut client_to_server => {}
        }
        Ok(())
    }

    #[instrument(skip_all)]
    async fn serve_stream<I>(
        mut self,
        stream: I,
        scheme: Scheme,
        authority: Authority,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>>
    where
        I: hyper::rt::Read + hyper::rt::Write + Unpin + Send + 'static,
    {
        let informational_queue = Arc::new(InformationalQueue::default());
        self.informational_queue = Some(informational_queue.clone());
        let service = service_fn(|mut req| {
            if req.version() == hyper::Version::HTTP_10 || req.version() == hyper::Version::HTTP_11
            {
                let (mut parts, body) = req.into_parts();

                parts.uri = {
                    let mut parts = parts.uri.into_parts();
                    parts.scheme = Some(scheme.clone());
                    parts.authority = Some(authority.clone());
                    Uri::from_parts(parts).expect("Failed to build URI")
                };

                req = Request::from_parts(parts, body);
            };

            self.clone().proxy(req)
        });

        self.server
            .serve_connection_with_upgrades(
                InformationalIo::new(stream, informational_queue),
                service,
            )
            .await
    }
}

// WebSocket accounting measures the payload accepted by the forwarding sink.
// Text, binary, ping, pong, close reason/code, and raw frame payloads all use
// their wire payload length; frame headers and masking bytes are excluded.
struct CountingSink<S> {
    sink: S,
    on_forward: Arc<dyn Fn(u64) + Send + Sync>,
}

fn websocket_payload_len(message: &Message) -> u64 {
    match message {
        Message::Text(data) => data.len() as u64,
        Message::Binary(data) | Message::Ping(data) | Message::Pong(data) => data.len() as u64,
        Message::Close(Some(frame)) => (2 + frame.reason.len()) as u64,
        Message::Close(None) => 0,
        Message::Frame(frame) => frame.len() as u64,
    }
}

impl<S> Sink<Message> for CountingSink<S>
where
    S: Sink<Message, Error = tungstenite::Error> + Unpin,
{
    type Error = tungstenite::Error;

    fn poll_ready(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Pin::new(&mut self.sink).poll_ready(cx)
    }

    fn start_send(mut self: Pin<&mut Self>, item: Message) -> Result<(), Self::Error> {
        let bytes = websocket_payload_len(&item);
        let result = Pin::new(&mut self.sink).start_send(item);
        if result.is_ok() {
            (self.on_forward)(bytes);
        }
        result
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Pin::new(&mut self.sink).poll_flush(cx)
    }

    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Pin::new(&mut self.sink).poll_close(cx)
    }
}

fn spawn_message_forwarder(
    stream: impl Stream<Item = Result<Message, tungstenite::Error>> + Unpin + Send + 'static,
    sink: impl Sink<Message, Error = tungstenite::Error> + Unpin + Send + 'static,
    handler: impl WebSocketHandler,
    ctx: WebSocketContext,
    on_forward: impl Fn(u64) + Send + Sync + 'static,
) -> impl Future<Output = ()> + Send {
    let span = info_span!("message_forwarder", context = ?ctx);
    let sink = CountingSink {
        sink,
        on_forward: Arc::new(on_forward),
    };
    let fut = handler.handle_websocket(ctx, stream, sink);
    fut.instrument(span)
}

#[instrument(skip_all)]
fn normalize_request<T>(mut req: Request<T>) -> Request<T> {
    // Hyper will automatically add a Host header if needed.
    req.headers_mut().remove(hyper::header::HOST);

    // HTTP/2 supports multiple cookie headers, but HTTP/1.x only supports one.
    if let Entry::Occupied(mut cookies) = req.headers_mut().entry(hyper::header::COOKIE) {
        let joined_cookies = bstr::join(b"; ", cookies.iter());
        cookies.insert(joined_cookies.try_into().expect("Failed to join cookies"));
    }

    *req.version_mut() = hyper::Version::HTTP_11;
    req
}

#[cfg(test)]
mod tests {
    use super::*;
    use hyper_util::client::legacy::connect::HttpConnector;
    use std::sync::Mutex as StdMutex;
    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpListener;
    use tokio_rustls::rustls::ServerConfig;

    #[derive(Default)]
    struct RecordingObserver(StdMutex<Vec<UpstreamLifecycleEvent>>);

    impl UpstreamLifecycleObserver for RecordingObserver {
        fn observe(&self, event: UpstreamLifecycleEvent) {
            self.0.lock().unwrap().push(event);
        }
    }

    #[tokio::test]
    async fn connection_task_owner_waits_for_registered_upgrade_work() {
        let (owner, spawner) = ConnectionTaskOwner::new();
        let (release, wait) = tokio::sync::oneshot::channel();
        spawner.spawn(
            async move {
                let _ = wait.await;
            },
            Span::none(),
        );
        let mut waiting = Box::pin(owner.wait());
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(10), &mut waiting)
                .await
                .is_err()
        );
        release.send(()).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(1), waiting)
            .await
            .expect("owner must observe supervised task completion");
    }

    #[tokio::test]
    async fn connection_task_owner_cancels_and_joins_pending_upgrade_work() {
        let (owner, spawner) = ConnectionTaskOwner::new();
        let observer = Arc::new(RecordingObserver::default());
        let lifecycle = OperationLifecycle::new(
            Some(observer.clone()),
            11,
            Uri::from_static("https://example.test/"),
        );
        spawner.spawn(
            async move {
                let _lifecycle = lifecycle;
                std::future::pending::<()>().await;
            },
            Span::none(),
        );
        owner.cancel();
        tokio::time::timeout(std::time::Duration::from_secs(1), owner.wait())
            .await
            .expect("cancelled task must leave the connection registry");
        let events = observer.0.lock().unwrap();
        assert_eq!(
            events.last().unwrap().phase,
            UpstreamLifecyclePhase::Cancelled
        );
        assert_eq!(
            events.last().unwrap().error_kind,
            Some(io::ErrorKind::Interrupted)
        );
    }

    #[test]
    fn operation_lifecycle_emits_one_terminal_with_route_metadata() {
        let observer = Arc::new(RecordingObserver::default());
        let lifecycle = OperationLifecycle::new(
            Some(observer.clone()),
            9,
            Uri::from_static("http://example.test/"),
        );
        lifecycle.set_route(Some(UpstreamRouteMetadata {
            route: "Fallback-B".into(),
            attempts: 2,
            target_ip: Some("203.0.113.9".parse().unwrap()),
        }));
        lifecycle.add_bytes_up(11);
        lifecycle.add_bytes_down(17);
        lifecycle.finish(UpstreamLifecyclePhase::RelayCompleted, None);
        lifecycle.finish(
            UpstreamLifecyclePhase::RelayFailed,
            Some(io::ErrorKind::BrokenPipe),
        );
        drop(lifecycle);

        let events = observer.0.lock().unwrap();
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].phase, UpstreamLifecyclePhase::OperationStarted);
        assert_eq!(events[1].phase, UpstreamLifecyclePhase::RelayCompleted);
        assert_eq!(events[1].operation_id, 9);
        assert_eq!(events[1].route.as_ref().unwrap().route, "Fallback-B");
        assert_eq!(events[1].route.as_ref().unwrap().attempts, 2);
        assert_eq!(
            events[1].route.as_ref().unwrap().target_ip,
            Some("203.0.113.9".parse().unwrap())
        );
        assert_eq!(events[0].bytes_up, 0);
        assert_eq!(events[0].bytes_down, 0);
        assert_eq!(events[1].bytes_up, 11);
        assert_eq!(events[1].bytes_down, 17);
    }

    #[tokio::test]
    async fn completed_request_body_waits_for_response_terminal() {
        use http_body_util::BodyExt;

        let observer = Arc::new(RecordingObserver::default());
        let lifecycle = OperationLifecycle::new(
            Some(observer.clone()),
            10,
            Uri::from_static("http://example.test/"),
        );
        let request = lifecycle.observe_request_body(Body::from("request"), Some(7));
        request.collect().await.unwrap();
        assert_eq!(observer.0.lock().unwrap().len(), 1);

        lifecycle.set_route(Some(UpstreamRouteMetadata {
            route: "DIRECT".into(),
            attempts: 1,
            target_ip: Some("192.0.2.10".parse().unwrap()),
        }));
        let response = lifecycle.observe_response_body(Body::from("ok"), Some(2));
        response.collect().await.unwrap();

        let events = observer.0.lock().unwrap();
        assert_eq!(events.len(), 2);
        assert_eq!(events[1].phase, UpstreamLifecyclePhase::RelayCompleted);
        assert_eq!(events[1].bytes_up, 7);
        assert_eq!(events[1].bytes_down, 2);
        assert_eq!(events[1].route.as_ref().unwrap().route, "DIRECT");
    }

    #[test]
    fn websocket_payload_accounting_includes_control_payload_and_excludes_headers() {
        assert_eq!(websocket_payload_len(&Message::text("hello")), 5);
        assert_eq!(websocket_payload_len(&Message::binary(vec![1, 2, 3])), 3);
        assert_eq!(websocket_payload_len(&Message::Ping(vec![1, 2].into())), 2);
        assert_eq!(websocket_payload_len(&Message::Close(None)), 0);
    }

    struct CA;

    impl CertificateAuthority for CA {
        async fn gen_server_config(&self, _authority: &Authority) -> Arc<ServerConfig> {
            unimplemented!();
        }
    }

    #[derive(Clone, Copy)]
    struct LocalResponseHandler;

    impl HttpHandler for LocalResponseHandler {
        async fn handle_request(
            &mut self,
            _ctx: &HttpContext,
            _req: Request<Body>,
        ) -> RequestOrResponse {
            Response::builder()
                .status(StatusCode::NOT_IMPLEMENTED)
                .body(Body::empty())
                .unwrap()
                .into()
        }
    }

    fn build_proxy_with_handler<H>(
        http_handler: H,
        observer: Option<Arc<dyn UpstreamLifecycleObserver>>,
    ) -> InternalProxy<HttpConnector, CA, H, crate::NoopHandler>
    where
        H: HttpHandler,
    {
        let (_task_owner, task_spawner) = ConnectionTaskOwner::new();
        InternalProxy {
            ca: Arc::new(CA),
            client: Client::builder(TokioExecutor::new()).build(HttpConnector::new()),
            server: ServerBuilder::new(TokioExecutor::new()),
            http_handler,
            websocket_handler: crate::NoopHandler::new(),
            websocket_connector: None,
            upstream_dialer: None,
            upstream_lifecycle_observer: observer,
            next_operation_id: Arc::new(AtomicU64::new(1)),
            task_spawner,
            client_addr: "127.0.0.1:8080".parse().unwrap(),
            informational_queue: None,
        }
    }

    fn build_proxy() -> InternalProxy<HttpConnector, CA, crate::NoopHandler, crate::NoopHandler> {
        build_proxy_with_handler(crate::NoopHandler::new(), None)
    }

    #[test]
    fn informational_callback_is_h1_only() {
        assert!(downstream_supports_informational(hyper::Version::HTTP_10));
        assert!(downstream_supports_informational(hyper::Version::HTTP_11));
        assert!(!downstream_supports_informational(hyper::Version::HTTP_2));
    }

    #[test]
    fn request_local_generic_upgrade_501_is_failed() {
        let observer = Arc::new(RecordingObserver::default());
        let lifecycle = OperationLifecycle::new(
            Some(observer.clone()),
            12,
            Uri::from_static("http://example.test/"),
        );
        let response = Response::builder()
            .status(StatusCode::NOT_IMPLEMENTED)
            .body(Body::empty())
            .unwrap();

        drop(observe_request_local_response(&lifecycle, response));

        let events = observer.0.lock().unwrap();
        assert_eq!(events.len(), 2);
        assert_eq!(events[1].phase, UpstreamLifecyclePhase::RelayFailed);
        assert_eq!(events[1].error_kind, Some(io::ErrorKind::Unsupported));
    }

    #[test]
    fn request_local_4xx_responses_are_failed() {
        for (operation_id, status) in [
            (13, StatusCode::FORBIDDEN),
            (14, StatusCode::PAYLOAD_TOO_LARGE),
        ] {
            let observer = Arc::new(RecordingObserver::default());
            let lifecycle = OperationLifecycle::new(
                Some(observer.clone()),
                operation_id,
                Uri::from_static("http://example.test/"),
            );
            let response = Response::builder()
                .status(status)
                .body(Body::empty())
                .unwrap();

            drop(observe_request_local_response(&lifecycle, response));

            let events = observer.0.lock().unwrap();
            assert_eq!(events.len(), 2);
            assert_eq!(events[1].phase, UpstreamLifecyclePhase::RelayFailed);
            assert_eq!(events[1].error_kind, Some(io::ErrorKind::InvalidInput));
        }
    }

    #[test]
    fn marked_local_502_response_is_failed_and_marker_is_consumed() {
        let observer = Arc::new(RecordingObserver::default());
        let lifecycle = OperationLifecycle::new(
            Some(observer.clone()),
            12,
            Uri::from_static("http://example.test/"),
        );
        let mut response = Response::builder()
            .status(StatusCode::BAD_GATEWAY)
            .body(Body::empty())
            .unwrap();
        response
            .extensions_mut()
            .insert(LocalResponseFailure::new(io::ErrorKind::TimedOut));

        let response = observe_handled_response(&lifecycle, response);
        assert!(response
            .extensions()
            .get::<LocalResponseFailure>()
            .is_none());
        drop(response);

        let events = observer.0.lock().unwrap();
        assert_eq!(events.len(), 2);
        assert_eq!(events[1].phase, UpstreamLifecyclePhase::RelayFailed);
        assert_eq!(events[1].error_kind, Some(io::ErrorKind::TimedOut));
    }

    #[tokio::test]
    async fn unmarked_upstream_502_response_remains_completed() {
        use http_body_util::BodyExt;

        let observer = Arc::new(RecordingObserver::default());
        let lifecycle = OperationLifecycle::new(
            Some(observer.clone()),
            13,
            Uri::from_static("http://example.test/"),
        );
        let response = Response::builder()
            .status(StatusCode::BAD_GATEWAY)
            .body(Body::from("upstream error"))
            .unwrap();

        let body = observe_handled_response(&lifecycle, response).into_body();
        assert_eq!(
            body.collect().await.unwrap().to_bytes().as_ref(),
            b"upstream error"
        );

        let events = observer.0.lock().unwrap();
        assert_eq!(events.len(), 2);
        assert_eq!(events[1].phase, UpstreamLifecyclePhase::RelayCompleted);
        assert_eq!(events[1].error_kind, None);
    }

    #[tokio::test]
    async fn body_terminal_cannot_override_marked_local_failure() {
        use http_body_util::BodyExt;

        let observer = Arc::new(RecordingObserver::default());
        let lifecycle = OperationLifecycle::new(
            Some(observer.clone()),
            14,
            Uri::from_static("http://example.test/"),
        );
        let mut response = Response::builder()
            .status(StatusCode::BAD_GATEWAY)
            .body(Body::from("local failure"))
            .unwrap();
        response
            .extensions_mut()
            .insert(LocalResponseFailure::new(io::ErrorKind::Other));

        let body = observe_handled_response(&lifecycle, response).into_body();
        assert_eq!(
            body.collect().await.unwrap().to_bytes().as_ref(),
            b"local failure"
        );

        let events = observer.0.lock().unwrap();
        assert_eq!(events.len(), 2);
        assert_eq!(events[1].phase, UpstreamLifecyclePhase::RelayFailed);
        assert_eq!(events[1].error_kind, Some(io::ErrorKind::Other));
    }

    #[tokio::test]
    async fn local_501_response_exits_connection_without_task_leak() {
        let observer = Arc::new(RecordingObserver::default());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let proxy = build_proxy_with_handler(
            LocalResponseHandler,
            Some(observer.clone() as Arc<dyn UpstreamLifecycleObserver>),
        );
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            proxy
                .serve_stream(
                    TokioIo::new(stream),
                    Scheme::HTTP,
                    "example.test".parse().unwrap(),
                )
                .await
        });

        let mut client = TcpStream::connect(address).await.unwrap();
        client
            .write_all(
                b"GET http://example.test/ HTTP/1.1\r\nHost: example.test\r\nConnection: close\r\n\r\n",
            )
            .await
            .unwrap();
        let mut response = Vec::new();
        tokio::time::timeout(
            std::time::Duration::from_secs(1),
            tokio::io::AsyncReadExt::read_to_end(&mut client, &mut response),
        )
        .await
        .expect("local response must finish without hanging")
        .unwrap();

        assert!(response.starts_with(b"HTTP/1.1 501 Not Implemented"));
        tokio::time::timeout(std::time::Duration::from_secs(1), server)
            .await
            .expect("connection task must exit after local response")
            .unwrap()
            .unwrap();

        let events = observer.0.lock().unwrap();
        assert_eq!(events.len(), 2);
        assert_eq!(events[1].phase, UpstreamLifecyclePhase::RelayFailed);
        assert_eq!(events[1].error_kind, Some(io::ErrorKind::Unsupported));
    }

    #[tokio::test]
    async fn forwards_informational_response_before_one_final_terminal() {
        let upstream_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = upstream_listener.local_addr().unwrap();
        let upstream = tokio::spawn(async move {
            let (mut stream, _) = upstream_listener.accept().await.unwrap();
            let mut request = [0; 1024];
            let _ = tokio::io::AsyncReadExt::read(&mut stream, &mut request)
                .await
                .unwrap();
            stream
                .write_all(
                    b"HTTP/1.1 103 Early Hints\r\nLink: </style.css>; rel=preload\r\n\r\n"
                        .as_slice(),
                )
                .await
                .unwrap();
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
                .await
                .unwrap();
        });

        let observer = Arc::new(RecordingObserver::default());
        let proxy = build_proxy_with_handler(
            crate::NoopHandler::new(),
            Some(observer.clone() as Arc<dyn UpstreamLifecycleObserver>),
        );
        let proxy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_addr = proxy_listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = proxy_listener.accept().await.unwrap();
            proxy
                .serve_stream(
                    TokioIo::new(stream),
                    Scheme::HTTP,
                    upstream_addr.to_string().parse().unwrap(),
                )
                .await
        });

        let mut client = TcpStream::connect(proxy_addr).await.unwrap();
        client
            .write_all(b"GET / HTTP/1.1\r\nHost: upstream.test\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        let mut response = Vec::new();
        tokio::time::timeout(
            std::time::Duration::from_secs(1),
            tokio::io::AsyncReadExt::read_to_end(&mut client, &mut response),
        )
        .await
        .expect("informational response relay must finish")
        .unwrap();

        let first = response
            .windows(b"HTTP/1.1 103 Early Hints".len())
            .position(|window| window == b"HTTP/1.1 103 Early Hints")
            .unwrap();
        let final_response = response
            .windows(b"HTTP/1.1 200 OK".len())
            .position(|window| window == b"HTTP/1.1 200 OK")
            .unwrap();
        assert!(first < final_response);

        tokio::time::timeout(std::time::Duration::from_secs(1), server)
            .await
            .expect("proxy connection must finish")
            .unwrap()
            .unwrap();
        upstream.await.unwrap();

        let events = observer.0.lock().unwrap();
        assert_eq!(
            events
                .iter()
                .filter(|event| {
                    matches!(
                        event.phase,
                        UpstreamLifecyclePhase::RelayCompleted
                            | UpstreamLifecyclePhase::RelayFailed
                            | UpstreamLifecyclePhase::Cancelled
                    )
                })
                .count(),
            1
        );
        assert_eq!(
            events.last().unwrap().phase,
            UpstreamLifecyclePhase::RelayCompleted
        );
    }

    mod bad_request {
        use super::*;

        #[test]
        fn correct_status() {
            let res = bad_request();
            assert_eq!(res.status(), StatusCode::BAD_REQUEST);
        }
    }

    mod normalize_request {
        use super::*;

        #[test]
        fn removes_host_header() {
            let req = Request::builder()
                .uri("http://example.com/")
                .header(hyper::header::HOST, "example.com")
                .body(())
                .unwrap();

            let req = normalize_request(req);

            assert_eq!(req.headers().get(hyper::header::HOST), None);
        }

        #[test]
        fn joins_cookies() {
            let req = Request::builder()
                .uri("http://example.com/")
                .header(hyper::header::COOKIE, "foo=bar")
                .header(hyper::header::COOKIE, "baz=qux")
                .body(())
                .unwrap();

            let req = normalize_request(req);

            assert_eq!(
                req.headers().get_all(hyper::header::COOKIE).iter().count(),
                1
            );

            assert_eq!(
                req.headers().get(hyper::header::COOKIE),
                Some(&"foo=bar; baz=qux".parse().unwrap())
            );
        }
    }

    mod process_connect {
        use super::*;

        #[test]
        fn returns_bad_request_if_missing_authority() {
            let proxy = build_proxy();

            let req = Request::builder()
                .uri("/foo/bar?baz")
                .body(Body::empty())
                .unwrap();

            let lifecycle = OperationLifecycle::new(None, 1, req.uri().clone());
            let res = proxy.process_connect(req, lifecycle);

            assert_eq!(res.status(), StatusCode::BAD_REQUEST)
        }
    }

    mod upgrade_websocket {
        use super::*;

        #[test]
        fn returns_bad_request_if_missing_authority() {
            let proxy = build_proxy();

            let req = Request::builder()
                .uri("/foo/bar?baz")
                .body(Body::empty())
                .unwrap();

            let lifecycle = OperationLifecycle::new(None, 1, req.uri().clone());
            let res = proxy.upgrade_websocket(req, lifecycle);

            assert_eq!(res.status(), StatusCode::BAD_REQUEST)
        }

        #[test]
        fn returns_bad_request_if_missing_headers() {
            let proxy = build_proxy();

            let req = Request::builder()
                .uri("http://example.com/foo/bar?baz")
                .body(Body::empty())
                .unwrap();

            let lifecycle = OperationLifecycle::new(None, 1, req.uri().clone());
            let res = proxy.upgrade_websocket(req, lifecycle);

            assert_eq!(res.status(), StatusCode::BAD_REQUEST)
        }
    }
}
