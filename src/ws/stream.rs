//! One WebSocket connection carrying the perpPrices channel. Answers server
//! heartbeats itself; everything else is decoded and run through the
//! [`Tracker`]. No reconnect here; see [`crate::ws::Supervisor`].
//!
//! Backpressure: frames are read only when the caller polls [`next`], so a
//! slow consumer stalls the socket rather than growing a buffer in-process.
//!
//! [`next`]: PerpPricesStream::next

use std::collections::VecDeque;
use std::future::Future;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

use crate::types::{PerpPricesSubscribe, PerpPricesUnsubscribe, ServerMessage, pong_payload};
use crate::ws::error::{Error, Result};
use crate::ws::protocol::{Event, Tracker};

/// What a transport hands back from one read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Incoming {
    /// A text (or UTF-8 binary) message.
    Text(String),
    /// Reply to [`Transport::ping`].
    Pong,
    /// The server closed the connection, with code and reason when sent.
    Closed(Option<String>),
}

/// A connected socket. Abstracted so the session logic is testable without
/// a network.
pub trait Transport: Send {
    /// Send one text message.
    fn send(&mut self, text: String) -> impl Future<Output = Result<()>> + Send;
    /// Wait for the next message.
    fn recv(&mut self) -> impl Future<Output = Result<Incoming>> + Send;
    /// Close the connection.
    fn close(&mut self) -> impl Future<Output = Result<()>> + Send;
    /// WebSocket ping frame; the reply surfaces as [`Incoming::Pong`].
    fn ping(&mut self) -> impl Future<Output = Result<()>> + Send {
        async { Ok(()) }
    }
}

/// Opens transports. The [`Supervisor`](crate::ws::Supervisor) calls this on
/// every (re)connect.
pub trait Connector: Send {
    /// The transport this connector opens.
    type Transport: Transport;
    /// Open a connection to `url`.
    fn connect(&mut self, url: &str) -> impl Future<Output = Result<Self::Transport>> + Send;
}

/// A `tokio-tungstenite` socket over rustls.
pub struct TungsteniteTransport {
    socket: WebSocketStream<MaybeTlsStream<TcpStream>>,
}

impl Transport for TungsteniteTransport {
    async fn send(&mut self, text: String) -> Result<()> {
        Ok(self.socket.send(Message::text(text)).await?)
    }

    async fn recv(&mut self) -> Result<Incoming> {
        loop {
            match self.socket.next().await {
                None => return Ok(Incoming::Closed(None)),
                Some(Err(e)) => return Err(e.into()),
                Some(Ok(Message::Text(text))) => return Ok(Incoming::Text(text.to_string())),
                Some(Ok(Message::Binary(bytes))) => {
                    let text = String::from_utf8(bytes.to_vec())
                        .map_err(|_| Error::Protocol("non-UTF-8 binary frame".into()))?;
                    return Ok(Incoming::Text(text));
                }
                Some(Ok(Message::Close(frame))) => {
                    return Ok(Incoming::Closed(
                        frame.map(|f| format!("{} {}", f.code, f.reason)),
                    ));
                }
                Some(Ok(Message::Pong(_))) => return Ok(Incoming::Pong),
                // Server pings are answered by tungstenite itself.
                Some(Ok(Message::Ping(_) | Message::Frame(_))) => {}
            }
        }
    }

    async fn close(&mut self) -> Result<()> {
        Ok(self.socket.close(None).await?)
    }

    async fn ping(&mut self) -> Result<()> {
        Ok(self.socket.send(Message::Ping(Vec::new().into())).await?)
    }
}

/// Connects with `tokio-tungstenite` over rustls.
#[derive(Debug, Clone)]
pub struct TungsteniteConnector {
    /// Bound on the TCP + TLS + upgrade handshake.
    pub connect_timeout: Duration,
}

impl Default for TungsteniteConnector {
    fn default() -> Self {
        Self {
            connect_timeout: Duration::from_secs(10),
        }
    }
}

impl Connector for TungsteniteConnector {
    type Transport = TungsteniteTransport;

    async fn connect(&mut self, url: &str) -> Result<TungsteniteTransport> {
        let connector = tokio_tungstenite::Connector::Rustls(std::sync::Arc::new(tls_config()?));
        let (socket, _response) = tokio::time::timeout(
            self.connect_timeout,
            tokio_tungstenite::connect_async_tls_with_config(url, None, false, Some(connector)),
        )
        .await
        .map_err(|_| Error::Timeout("websocket connect"))??;
        Ok(TungsteniteTransport { socket })
    }
}

/// rustls client over ring with the webpki roots; chosen explicitly because
/// the host process may link more than one rustls crypto provider.
fn tls_config() -> Result<rustls::ClientConfig> {
    let roots = rustls::RootCertStore {
        roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
    };
    rustls::ClientConfig::builder_with_provider(std::sync::Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .map_err(|e| Error::Protocol(format!("tls config: {e}")))
    .map(|builder| builder.with_root_certificates(roots).with_no_client_auth())
}

/// One `perpPrices` connection, without reconnect.
pub struct PerpPricesStream<T: Transport> {
    transport: T,
    tracker: Tracker,
    queue: VecDeque<Event>,
}

impl PerpPricesStream<TungsteniteTransport> {
    /// Open a single connection. The first [`next`](Self::next) yields
    /// `Connected` (or `Reconnected` when the URL resumes a session).
    ///
    /// # Errors
    ///
    /// [`Error::Transport`] when the connection fails, [`Error::Timeout`]
    /// when it does not open within 10 s.
    pub async fn connect(connect_url: &str) -> Result<Self> {
        let transport = TungsteniteConnector::default().connect(connect_url).await?;
        Ok(Self::new(transport))
    }
}

impl<T: Transport> PerpPricesStream<T> {
    /// Wrap a connected transport with fresh session state.
    pub fn new(transport: T) -> Self {
        Self::with_tracker(transport, Tracker::new())
    }

    /// Resume with state from a previous connection so cursor and dedup
    /// history survive a reconnect.
    pub fn with_tracker(transport: T, tracker: Tracker) -> Self {
        Self {
            transport,
            tracker,
            queue: VecDeque::new(),
        }
    }

    /// Recover the tracker when the connection is abandoned.
    pub fn into_tracker(self) -> Tracker {
        self.tracker
    }

    /// The session state.
    pub fn tracker(&self) -> &Tracker {
        &self.tracker
    }

    /// The session state, mutably, for REST gap fills through
    /// [`Tracker::accept_rows`].
    pub fn tracker_mut(&mut self) -> &mut Tracker {
        &mut self.tracker
    }

    /// Send a subscribe request.
    ///
    /// # Errors
    ///
    /// [`Error::Transport`] when the message cannot be sent.
    pub async fn subscribe(&mut self, request: &PerpPricesSubscribe) -> Result<()> {
        self.transport.send(request.payload().to_string()).await
    }

    /// Send an unsubscribe request.
    ///
    /// # Errors
    ///
    /// [`Error::Transport`] when the message cannot be sent.
    pub async fn unsubscribe(&mut self, request: &PerpPricesUnsubscribe) -> Result<()> {
        self.transport.send(request.payload().to_string()).await
    }

    /// Next tracker event. Heartbeats are answered and never surfaced. A
    /// server close returns `Err(Error::Closed)`.
    ///
    /// # Errors
    ///
    /// [`Error::Closed`] when the server closes, [`Error::Transport`] when
    /// the socket fails, [`Error::Json`] for an undecodable message,
    /// [`Error::Protocol`] for an unrecognised replay item.
    pub async fn next(&mut self) -> Result<Event> {
        loop {
            if let Some(event) = self.queue.pop_front() {
                return Ok(event);
            }
            let text = match self.transport.recv().await? {
                Incoming::Text(text) => text,
                Incoming::Pong => continue,
                Incoming::Closed(reason) => return Err(Error::Closed(reason)),
            };
            let message: ServerMessage = serde_json::from_str(&text)?;
            if message == ServerMessage::Ping {
                self.transport.send(pong_payload().to_string()).await?;
                continue;
            }
            self.queue.extend(self.tracker.observe(message)?);
        }
    }

    /// Close the connection.
    ///
    /// # Errors
    ///
    /// [`Error::Transport`] when the close frame cannot be sent.
    pub async fn close(&mut self) -> Result<()> {
        self.transport.close().await
    }
}
