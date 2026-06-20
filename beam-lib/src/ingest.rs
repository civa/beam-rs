use crate::sender::TpuSender;
use anyhow::{anyhow, Context, Result};
use arc_swap::ArcSwap;
use quinn::crypto::rustls::QuicServerConfig;
use quinn::{Endpoint, IdleTimeout, ServerConfig};
use solana_quic_definitions::{QUIC_MAX_TIMEOUT, QUIC_MAX_UNSTAKED_CONCURRENT_STREAMS};
use solana_sdk::packet::PACKET_DATA_SIZE;
use solana_sdk::pubkey::Pubkey;
use solana_sdk::signature::Keypair;
use solana_streamer::nonblocking::quic::{get_remote_pubkey, ALPN_TPU_PROTOCOL_ID};
use solana_tls_utils::{new_dummy_x509_certificate, tls_server_config_builder};
use std::collections::HashSet;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::sync::mpsc;

pub type Targets = Arc<ArcSwap<Vec<SocketAddr>>>;

#[derive(Debug)]
pub struct Received {
    pub wire: Arc<Vec<u8>>,
    pub from: SocketAddr,
    pub received: std::time::Instant,
}

struct Ingest {
    sender: Arc<TpuSender>,
    targets: Targets,
    tx: mpsc::Sender<Received>,
    allowed: Arc<HashSet<Pubkey>>,
}

fn server_config(identity: &Keypair) -> Result<ServerConfig> {
    let (cert, key) = new_dummy_x509_certificate(identity);
    let mut tls = tls_server_config_builder()
        .with_single_cert(vec![cert], key)
        .map_err(|e| anyhow!("server cert: {e}"))?;
    tls.alpn_protocols = vec![ALPN_TPU_PROTOCOL_ID.to_vec()];

    let quic = QuicServerConfig::try_from(tls).context("quic server config")?;
    let mut config = ServerConfig::with_crypto(Arc::new(quic));

    let transport = Arc::get_mut(&mut config.transport).expect("fresh transport config");
    let max_uni = (QUIC_MAX_UNSTAKED_CONCURRENT_STREAMS.saturating_mul(2)) as u32;
    transport.max_concurrent_uni_streams(max_uni.into());
    transport.max_concurrent_bidi_streams(0u32.into());
    transport.stream_receive_window((PACKET_DATA_SIZE as u32).into());
    transport.receive_window((PACKET_DATA_SIZE as u32).into());
    transport.max_idle_timeout(Some(IdleTimeout::try_from(QUIC_MAX_TIMEOUT)?));
    Ok(config)
}

pub fn bind(
    addr: SocketAddr,
    identity: &Keypair,
    allowed: HashSet<Pubkey>,
    sender: Arc<TpuSender>,
    targets: Targets,
) -> Result<(mpsc::Receiver<Received>, SocketAddr, Endpoint)> {
    let config = server_config(identity)?;
    let endpoint = Endpoint::server(config, addr).context("bind quic server")?;
    let local = endpoint.local_addr()?;
    let (tx, rx) = mpsc::channel(8192);
    let ingest = Arc::new(Ingest {
        sender,
        targets,
        tx,
        allowed: Arc::new(allowed),
    });
    tokio::spawn(accept_loop(endpoint.clone(), ingest));
    Ok((rx, local, endpoint))
}

async fn accept_loop(endpoint: Endpoint, ingest: Arc<Ingest>) {
    while let Some(incoming) = endpoint.accept().await {
        let ingest = ingest.clone();
        tokio::spawn(async move {
            let Ok(conn) = incoming.await else {
                return;
            };
            let from = conn.remote_address();

            if !ingest.allowed.is_empty() {
                match get_remote_pubkey(&conn) {
                    Some(pk) if ingest.allowed.contains(&pk) => {}
                    Some(pk) => {
                        tracing::warn!(%from, %pk, "rejecting unauthorized client");
                        conn.close(1u32.into(), b"unauthorized");
                        return;
                    }
                    None => {
                        tracing::warn!(%from, "rejecting client with no identity");
                        conn.close(1u32.into(), b"unauthorized");
                        return;
                    }
                }
            }

            while let Ok(mut stream) = conn.accept_uni().await {
                let ingest = ingest.clone();
                tokio::spawn(async move {
                    let Ok(bytes) = stream.read_to_end(PACKET_DATA_SIZE).await else {
                        return;
                    };
                    if bytes.is_empty() {
                        return;
                    }
                    let received = std::time::Instant::now();
                    let wire = Arc::new(bytes);
                    let targets = ingest.targets.load();
                    if !targets.is_empty() {
                        ingest.sender.send_to_all(&targets, wire.clone());
                    }
                    let _ = ingest.tx.try_send(Received {
                        wire,
                        from,
                        received,
                    });
                });
            }
        });
    }
}
