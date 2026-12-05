//! A real-socket `perpPrices` supervisor whose wire traffic tests can read
//! and whose connection they can kill.

use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use outcome_hydromancer_rs::Network;
use outcome_hydromancer_rs::prices::PerpPriceRow;
use outcome_hydromancer_rs::ws::{
    Config, Connector, Error, Incoming, Output, Supervisor, Transport, TungsteniteConnector,
};

/// Raw wire log plus a kill switch, so tests can see undocumented shapes and
/// force a disconnect.
#[derive(Default)]
pub struct Probe {
    pub received: Vec<String>,
    pub sent: Vec<String>,
}

#[derive(Clone, Default)]
pub struct Controls {
    pub probe: Arc<Mutex<Probe>>,
    pub kill: Arc<AtomicBool>,
    pub delay_next_connect: Arc<Mutex<Option<Duration>>>,
    pub connects: Arc<Mutex<Vec<String>>>,
}

pub struct ProbedTransport<T: Transport> {
    inner: T,
    controls: Controls,
}

impl<T: Transport> Transport for ProbedTransport<T> {
    fn send(
        &mut self,
        text: String,
    ) -> impl Future<Output = outcome_hydromancer_rs::ws::Result<()>> + Send {
        self.controls.probe.lock().unwrap().sent.push(text.clone());
        self.inner.send(text)
    }

    async fn recv(&mut self) -> outcome_hydromancer_rs::ws::Result<Incoming> {
        if self.controls.kill.swap(false, Ordering::SeqCst) {
            return Ok(Incoming::Closed(Some("killed by test".into())));
        }
        let incoming = self.inner.recv().await?;
        if let Incoming::Text(text) = &incoming {
            self.controls
                .probe
                .lock()
                .unwrap()
                .received
                .push(text.clone());
        }
        Ok(incoming)
    }

    fn close(&mut self) -> impl Future<Output = outcome_hydromancer_rs::ws::Result<()>> + Send {
        self.inner.close()
    }
}

pub struct ProbedConnector {
    inner: TungsteniteConnector,
    controls: Controls,
}

impl Connector for ProbedConnector {
    type Transport = ProbedTransport<<TungsteniteConnector as Connector>::Transport>;

    async fn connect(&mut self, url: &str) -> outcome_hydromancer_rs::ws::Result<Self::Transport> {
        self.controls.connects.lock().unwrap().push(url.to_string());
        let delay = self.controls.delay_next_connect.lock().unwrap().take();
        if let Some(delay) = delay {
            tokio::time::sleep(delay).await;
        }
        let inner = self.inner.connect(url).await?;
        Ok(ProbedTransport {
            inner,
            controls: self.controls.clone(),
        })
    }
}

pub fn probed_supervisor(
    network: Network,
    key: String,
    coins: &[&str],
) -> (Supervisor<ProbedConnector>, Controls) {
    let controls = Controls::default();
    let connector = ProbedConnector {
        inner: TungsteniteConnector::default(),
        controls: controls.clone(),
    };
    let supervisor = Supervisor::new(
        connector,
        network.ws_url(),
        key,
        coins.to_vec(),
        Config::default(),
    )
    .unwrap();
    (supervisor, controls)
}

pub async fn next_within<C: Connector>(
    supervisor: &mut Supervisor<C>,
    deadline: Instant,
) -> Result<Output, Error> {
    let remaining = deadline.saturating_duration_since(Instant::now());
    tokio::time::timeout(remaining, supervisor.next())
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for next output"))
}

pub fn assert_row_shape(row: &PerpPriceRow) {
    assert!(row.mark_px.parse::<f64>().unwrap() > 0.0, "{row:?}");
    assert!(row.extra.is_empty(), "undocumented fields: {:?}", row.extra);
    if row.dex == "hyperliquid" {
        assert!(!row.coin.contains(':'));
        assert_eq!(row.update_class, None, "native dex has no updateClass");
    } else {
        assert!(row.coin.starts_with(&format!("{}:", row.dex)), "{row:?}");
        assert!(
            matches!(
                row.update_class.as_deref(),
                Some("Deployer" | "Fallback" | "Normal")
            ),
            "{row:?}"
        );
    }
}
