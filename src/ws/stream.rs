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
use tokio_tungstenite::tungstenite::{Bytes, Message, protocol::WebSocketConfig};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

use crate::messages::{PerpPricesSubscribe, PerpPricesUnsubscribe, ServerMessage, pong_payload};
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

/// One application message, protocol heartbeat, or disconnect.
pub enum RawIncoming {
    /// Original text or binary payload after WebSocket reassembly.
    Data(Bytes),
    /// A native WebSocket ping or pong. The transport handles the pong.
    Heartbeat,
    /// The socket closed.
    Closed,
}

/// A connected socket. Abstracted so the session logic is testable without
/// a network.
pub trait Transport: Send {
    /// Send one text message.
    fn send(&mut self, text: String) -> impl Future<Output = Result<()>> + Send;
    /// Wait for the next message.
    fn recv(&mut self) -> impl Future<Output = Result<Incoming>> + Send;
    /// Receive one application message as bytes. Transports that accept
    /// binary payloads should override this to bypass text validation.
    fn recv_raw(&mut self) -> impl Future<Output = Result<RawIncoming>> + Send {
        async {
            Ok(match self.recv().await? {
                Incoming::Text(text) => RawIncoming::Data(text.into()),
                Incoming::Pong => RawIncoming::Heartbeat,
                Incoming::Closed(_) => RawIncoming::Closed,
            })
        }
    }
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
    /// Open a connection with a frame and message limit. Custom connectors
    /// should override this to enforce the limit before allocating payloads.
    fn connect_bounded(
        &mut self,
        url: &str,
        _max_message_bytes: usize,
    ) -> impl Future<Output = Result<Self::Transport>> + Send {
        self.connect(url)
    }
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

    async fn recv_raw(&mut self) -> Result<RawIncoming> {
        check_wire_logging()?;
        loop {
            match self.socket.next().await {
                None | Some(Ok(Message::Close(_))) => return Ok(RawIncoming::Closed),
                Some(Err(error)) => return Err(error.into()),
                Some(Ok(Message::Text(text))) => {
                    return Ok(RawIncoming::Data(text.into()));
                }
                Some(Ok(Message::Binary(bytes))) => return Ok(RawIncoming::Data(bytes)),
                Some(Ok(Message::Ping(_))) => {
                    self.socket.flush().await?;
                    return Ok(RawIncoming::Heartbeat);
                }
                Some(Ok(Message::Pong(_))) => return Ok(RawIncoming::Heartbeat),
                Some(Ok(Message::Frame(_))) => {}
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
///
/// Both connection methods return [`Error::WireLogging`] if the application
/// logger enables tungstenite wire logging that could expose credentials.
#[derive(Debug, Clone)]
#[non_exhaustive]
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
        self.open(url, None).await
    }

    async fn connect_bounded(
        &mut self,
        url: &str,
        max_message_bytes: usize,
    ) -> Result<TungsteniteTransport> {
        let config = WebSocketConfig::default()
            .max_message_size(Some(max_message_bytes))
            .max_frame_size(Some(max_message_bytes));
        self.open(url, Some(config)).await
    }
}

impl TungsteniteConnector {
    async fn open(
        &self,
        url: &str,
        config: Option<WebSocketConfig>,
    ) -> Result<TungsteniteTransport> {
        check_wire_logging()?;
        let connector =
            tokio_tungstenite::Connector::Rustls(std::sync::Arc::new(crate::tls::client_config()));
        let (socket, _response) = tokio::time::timeout(
            self.connect_timeout,
            tokio_tungstenite::connect_async_tls_with_config(url, config, false, Some(connector)),
        )
        .await
        .map_err(|_| Error::Timeout("websocket connect"))??;
        Ok(TungsteniteTransport { socket })
    }
}

// These targets in tungstenite emit the upgrade request, data, and close
// reasons before the SDK has access to them. Leave global logger setup to
// the application and refuse connections and raw reads when those targets
// are enabled.
fn check_wire_logging() -> Result<()> {
    if log::log_enabled!(target: "tungstenite::handshake::client", log::Level::Trace)
        || log::log_enabled!(target: "tungstenite::protocol", log::Level::Debug)
        || log::log_enabled!(target: "tungstenite::protocol::frame", log::Level::Trace)
    {
        return Err(Error::WireLogging);
    }
    Ok(())
}

/// One `perpPrices` connection, without reconnect.
pub struct PerpPricesStream<T: Transport> {
    transport: T,
    tracker: Tracker,
    queue: VecDeque<Event>,
}

impl<T: Transport> PerpPricesStream<T> {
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
