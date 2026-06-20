use anyhow::{Context, Result};
use prometheus::{Encoder, IntCounter, IntGauge, Registry, TextEncoder};
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

pub struct Metrics {
    registry: Registry,
    pub submitted: IntCounter,
    pub landed: IntCounter,
    pub failed: IntCounter,
    pub dropped: IntCounter,
    pub connections: IntGauge,
    pub pending: IntGauge,
    pub queue_dropped: IntGauge,
}

impl Metrics {
    pub fn new() -> Arc<Self> {
        let registry = Registry::new();
        let submitted =
            IntCounter::new("beam_submitted_total", "Transactions submitted to leaders").unwrap();
        let landed = IntCounter::new("beam_landed_total", "Transactions confirmed landed").unwrap();
        let failed =
            IntCounter::new("beam_failed_total", "Transactions landed with an error").unwrap();
        let dropped = IntCounter::new(
            "beam_dropped_total",
            "Transactions given up (max rebroadcasts or blockhash expired)",
        )
        .unwrap();
        let connections =
            IntGauge::new("beam_connections", "Live leader connections in the pool").unwrap();
        let pending = IntGauge::new("beam_pending", "Transactions awaiting confirmation").unwrap();
        let queue_dropped =
            IntGauge::new("beam_queue_dropped", "Sends dropped on a full worker queue").unwrap();

        registry.register(Box::new(submitted.clone())).unwrap();
        registry.register(Box::new(landed.clone())).unwrap();
        registry.register(Box::new(failed.clone())).unwrap();
        registry.register(Box::new(dropped.clone())).unwrap();
        registry.register(Box::new(connections.clone())).unwrap();
        registry.register(Box::new(pending.clone())).unwrap();
        registry.register(Box::new(queue_dropped.clone())).unwrap();

        Arc::new(Self {
            registry,
            submitted,
            landed,
            failed,
            dropped,
            connections,
            pending,
            queue_dropped,
        })
    }

    pub fn log_stats(&self) {
        let submitted = self.submitted.get();
        let landed = self.landed.get();
        let land_pct = (landed * 100).checked_div(submitted).unwrap_or(0);
        tracing::info!(
            submitted,
            landed,
            failed = self.failed.get(),
            dropped = self.dropped.get(),
            land_pct,
            conns = self.connections.get(),
            pending = self.pending.get(),
            "stats"
        );
    }

    fn encode(&self) -> String {
        let mut buf = Vec::new();
        let encoder = TextEncoder::new();
        let _ = encoder.encode(&self.registry.gather(), &mut buf);
        String::from_utf8(buf).unwrap_or_default()
    }
}

pub async fn serve(metrics: Arc<Metrics>, addr: SocketAddr) -> Result<()> {
    let listener = TcpListener::bind(addr)
        .await
        .with_context(|| format!("bind metrics server on {addr}"))?;
    tracing::info!(%addr, "prometheus metrics at /metrics");
    tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                continue;
            };
            let metrics = metrics.clone();
            tokio::spawn(async move {
                let mut buf = [0u8; 1024];
                let _ = sock.read(&mut buf).await;
                let body = metrics.encode();
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: text/plain; version=0.0.4\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            });
        }
    });
    Ok(())
}
