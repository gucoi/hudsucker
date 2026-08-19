#![cfg_attr(docsrs, feature(doc_cfg))]

//! Hudsucker is a MITM HTTP/S proxy that allows you to:
//!
//! - Modify HTTP/S requests
//! - Modify HTTP/S responses
//! - Modify WebSocket messages
//!
//! ## Features
//!
//! - `decoder`: Enables [`decode_request`] and [`decode_response`] helpers
//!   (enabled by default).
//! - `full`: Enables all features.
//! - `http2`: Enables HTTP/2 support.
//! - `native-tls-client`: Enables
//!   [`ProxyBuilder::with_native_tls_connector`](builder::ProxyBuilder::with_native_tls_connector).
//! - `openssl-ca`: Enables
//!   [`OpensslAuthority`](certificate_authority::OpensslAuthority).
//! - `rcgen-ca`: Enables
//!   [`RcgenAuthority`](certificate_authority::RcgenAuthority) (enabled by
//!   default).
//! - `rustls-client`: Enables
//!   [`ProxyBuilder::with_rustls_connector`](builder::ProxyBuilder::with_rustls_connector)
//!   (enabled by default).

mod body;
#[cfg(feature = "decoder")]
mod decoder;
mod error;
mod noop;
mod proxy;
mod rewind;
mod tee;

pub mod certificate_authority;

use futures::{Sink, SinkExt, Stream, StreamExt};
use hyper::{Request, Response, StatusCode, Uri};
use std::{
    error::Error as StdError,
    future::Future,
    io,
    net::{IpAddr, SocketAddr},
    pin::Pin,
};
use tokio_tungstenite::tungstenite::{self, Message};
use tracing::error;

pub use futures;
pub use hyper;
pub use hyper_util;
#[cfg(feature = "openssl-ca")]
pub use openssl;
#[cfg(feature = "rcgen-ca")]
pub use rcgen;
pub use tokio_rustls::rustls;
pub use tokio_tungstenite;

/// A non-sensitive marker for a response synthesized by the local proxy.
///
/// Embedding applications can attach this extension to a locally generated
/// response so the proxy lifecycle records the response as a failed relay.
/// Upstream HTTP error responses must not attach this marker: they completed
/// the transport successfully and remain ordinary responses.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LocalResponseFailure(io::ErrorKind);

impl LocalResponseFailure {
    /// Create a local response failure marker from its bounded I/O category.
    pub fn new(error_kind: io::ErrorKind) -> Self {
        Self(error_kind)
    }

    /// Return the bounded I/O category carried by this marker.
    pub fn error_kind(self) -> io::ErrorKind {
        self.0
    }
}

/// A boxed upstream stream supplied by the embedding application.
pub trait UpstreamStream: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send {}

impl<T> UpstreamStream for T where T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send {}

pub type BoxedUpstreamStream = Box<dyn UpstreamStream>;
pub type UpstreamDialFuture =
    Pin<Box<dyn Future<Output = io::Result<UpstreamConnection>> + Send + 'static>>;

/// Non-sensitive route result supplied by the embedding application.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct UpstreamRouteMetadata {
    pub route: String,
    pub attempts: usize,
    /// The peer address observed by the product-owned upstream dialer.
    ///
    /// Hudsucker does not resolve logical targets itself. A domain target
    /// remains unknown when the embedding application cannot observe the
    /// address selected by its outbound engine.
    pub target_ip: Option<IpAddr>,
}

/// A route-aware upstream stream and its selected product route.
pub struct UpstreamConnection {
    pub stream: BoxedUpstreamStream,
    pub route: Option<UpstreamRouteMetadata>,
}

impl UpstreamConnection {
    pub fn new(stream: BoxedUpstreamStream) -> Self {
        Self {
            stream,
            route: None,
        }
    }

    pub fn with_route(stream: BoxedUpstreamStream, route: UpstreamRouteMetadata) -> Self {
        Self {
            stream,
            route: Some(route),
        }
    }
}

/// Lifecycle phases emitted for route-aware CONNECT and WebSocket operations.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum UpstreamLifecyclePhase {
    OperationStarted,
    DialStarted,
    DialSucceeded,
    DialFailed,
    RelayCompleted,
    RelayFailed,
    Cancelled,
}

/// A bounded, non-sensitive observation of one upstream operation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct UpstreamLifecycleEvent {
    pub operation_id: u64,
    pub uri: Uri,
    pub phase: UpstreamLifecyclePhase,
    pub route: Option<UpstreamRouteMetadata>,
    /// Client-to-upstream body or relay payload bytes observed so far.
    ///
    /// HTTP/MITM values count only DATA body frames after product handlers;
    /// CONNECT values come from `copy_bidirectional`; WebSocket values count
    /// forwarded message payloads, including control-frame payloads.
    pub bytes_up: u64,
    /// Upstream-to-client body or relay payload bytes observed so far.
    pub bytes_down: u64,
    pub error_kind: Option<io::ErrorKind>,
}

/// Product-owned observer for route and relay lifecycle evidence.
pub trait UpstreamLifecycleObserver: Send + Sync + 'static {
    fn observe(&self, event: UpstreamLifecycleEvent);
}

/// Product-owned route-aware dialer used by pass-through CONNECT and WebSocket
/// connections. The URI is the logical upstream target; the implementation
/// decides how to resolve the RoutePlan and which outbound protocol to use.
pub trait UpstreamDialer: Send + Sync + 'static {
    fn connect(&self, uri: Uri) -> UpstreamDialFuture;

    fn connect_with_operation(&self, _operation_id: u64, uri: Uri) -> UpstreamDialFuture {
        self.connect(uri)
    }
}

pub use body::Body;
#[cfg(feature = "decoder")]
pub use decoder::{decode_request, decode_response};
pub use error::Error;
pub use noop::*;
pub use proxy::*;

/// Enum representing either an HTTP request or response.
#[derive(Debug)]
pub enum RequestOrResponse {
    /// HTTP Request
    Request(Request<Body>),
    /// HTTP Response
    Response(Response<Body>),
}

impl From<Request<Body>> for RequestOrResponse {
    fn from(req: Request<Body>) -> Self {
        Self::Request(req)
    }
}

impl From<Response<Body>> for RequestOrResponse {
    fn from(res: Response<Body>) -> Self {
        Self::Response(res)
    }
}

/// Context for HTTP requests and responses.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
#[non_exhaustive]
pub struct HttpContext {
    /// Address of the client that is sending the request.
    pub client_addr: SocketAddr,
    /// Stable identifier for this logical request within the client connection.
    pub operation_id: u64,
}

/// Context for websocket messages.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub enum WebSocketContext {
    #[non_exhaustive]
    ClientToServer {
        /// Address of the client.
        src: SocketAddr,
        /// URI of the server.
        dst: Uri,
    },
    #[non_exhaustive]
    ServerToClient {
        /// URI of the server.
        src: Uri,
        /// Address of the client.
        dst: SocketAddr,
    },
}

/// Handler for HTTP requests and responses.
///
/// Each request/response pair is passed to the same instance of the handler.
pub trait HttpHandler: Clone + Send + Sync + 'static {
    /// This handler will be called for each HTTP request. It can either return
    /// a modified request, or a response. If a request is returned, it will
    /// be sent to the upstream server. If a response is returned, it will
    /// be sent to the client.
    fn handle_request(
        &mut self,
        _ctx: &HttpContext,
        req: Request<Body>,
    ) -> impl Future<Output = RequestOrResponse> + Send {
        async { req.into() }
    }

    /// This handler will be called for each HTTP response. It can modify a
    /// response before it is forwarded to the client.
    fn handle_response(
        &mut self,
        _ctx: &HttpContext,
        res: Response<Body>,
    ) -> impl Future<Output = Response<Body>> + Send {
        async { res }
    }

    /// This handler will be called if a proxy request fails. Default response
    /// is a 502 Bad Gateway.
    fn handle_error(
        &mut self,
        _ctx: &HttpContext,
        err: hyper_util::client::legacy::Error,
    ) -> impl Future<Output = Response<Body>> + Send {
        async move {
            error!(error = &err as &dyn StdError, "Failed to forward request");
            Response::builder()
                .status(StatusCode::BAD_GATEWAY)
                .body(Body::empty())
                .expect("Failed to build response")
        }
    }

    /// Whether a CONNECT request should be intercepted. Defaults to `true` for
    /// all requests.
    fn should_intercept_connect(
        &mut self,
        _ctx: &HttpContext,
        _req: &Request<Body>,
    ) -> impl Future<Output = bool> + Send {
        async { true }
    }

    /// Whether a TLS connection should be intercepted. Defaults to `true` for
    /// all connections.
    fn should_intercept_tls(
        &mut self,
        _ctx: &HttpContext,
        _client_hello: tokio_rustls::rustls::server::ClientHello<'_>,
    ) -> impl Future<Output = bool> + Send {
        async { true }
    }
}

/// Handler for WebSocket messages.
///
/// Messages sent over the same WebSocket Stream are passed to the same instance
/// of the handler.
pub trait WebSocketHandler: Clone + Send + Sync + 'static {
    /// This handler is responsible for forwarding WebSocket messages from a
    /// Stream to a Sink and recovering from any potential errors.
    fn handle_websocket(
        mut self,
        ctx: WebSocketContext,
        mut stream: impl Stream<Item = Result<Message, tungstenite::Error>> + Unpin + Send + 'static,
        mut sink: impl Sink<Message, Error = tungstenite::Error> + Unpin + Send + 'static,
    ) -> impl Future<Output = ()> + Send {
        async move {
            while let Some(message) = stream.next().await {
                match message {
                    Ok(message) => {
                        let Some(message) = self.handle_message(&ctx, message).await else {
                            continue;
                        };

                        match sink.send(message).await {
                            Err(tungstenite::Error::ConnectionClosed) => (),
                            Err(e) => {
                                error!(error = &e as &dyn StdError, "WebSocket send error")
                            }
                            _ => (),
                        }
                    }
                    Err(e) => {
                        error!(error = &e as &dyn StdError, "WebSocket message error");

                        match sink.send(Message::Close(None)).await {
                            Err(tungstenite::Error::ConnectionClosed) => (),
                            Err(e) => error!(error = &e as &dyn StdError, "WebSocket close error"),
                            _ => (),
                        };

                        break;
                    }
                }
            }
        }
    }

    /// This handler will be called for each WebSocket message. It can return an
    /// optional modified message. If None is returned the message will not
    /// be forwarded.
    fn handle_message(
        &mut self,
        _ctx: &WebSocketContext,
        message: Message,
    ) -> impl Future<Output = Option<Message>> + Send {
        async { Some(message) }
    }
}
