use anyhow::{anyhow, Context, Result};
use quinn::{
    crypto::rustls::QuicClientConfig, ClientConfig, Connection, Endpoint, EndpointConfig,
    IdleTimeout, TokioRuntime, TransportConfig,
};
use solana_quic_definitions::{QUIC_MAX_TIMEOUT, QUIC_SEND_FAIRNESS};
use solana_sdk::signature::Keypair;
use solana_sdk::transaction::VersionedTransaction;
use solana_streamer::nonblocking::quic::ALPN_TPU_PROTOCOL_ID;
use solana_tls_utils::{
    socket_addr_to_quic_server_name, tls_client_config_builder, QuicClientCertificate,
};
use std::collections::{HashMap, VecDeque};
use std::net::{Ipv4Addr, SocketAddr, UdpSocket};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time::timeout;

const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);
const ACK_TIMEOUT: Duration = Duration::from_secs(2);
const QUIC_KEEP_ALIVE: Duration = Duration::from_secs(1);
const MAX_CONNECTIONS: usize = 64;
const QUEUE_CAPACITY: usize = 4096;
const RECONNECT_BACKOFF: Duration = Duration::from_millis(250);

pub struct TpuSender {
    endpoint: Endpoint,
    pool: Mutex<Pool>,
    dropped: AtomicU64,
}

struct Pool {
    workers: HashMap<SocketAddr, mpsc::Sender<Arc<Vec<u8>>>>,
    order: VecDeque<SocketAddr>,
}

impl TpuSender {
    pub fn new(identity: &Keypair) -> Result<Self> {
        let cert = QuicClientCertificate::new(Some(identity));
        let mut crypto = tls_client_config_builder()
            .with_client_auth_cert(vec![cert.certificate.clone()], cert.key.clone_key())
            .map_err(|e| anyhow!("set client cert: {e}"))?;
        crypto.enable_early_data = true;
        crypto.alpn_protocols = vec![ALPN_TPU_PROTOCOL_ID.to_vec()];

        let mut config = ClientConfig::new(Arc::new(
            QuicClientConfig::try_from(crypto).context("quic client config")?,
        ));
        let mut transport = TransportConfig::default();
        transport.max_idle_timeout(Some(IdleTimeout::try_from(QUIC_MAX_TIMEOUT)?));
        transport.keep_alive_interval(Some(QUIC_KEEP_ALIVE));
        transport.send_fairness(QUIC_SEND_FAIRNESS);
        config.transport_config(Arc::new(transport));

        let socket =
            UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0)).context("bind client udp socket")?;
        let mut endpoint = Endpoint::new(
            EndpointConfig::default(),
            None,
            socket,
            Arc::new(TokioRuntime),
        )
        .context("create quic endpoint")?;
        endpoint.set_default_client_config(config);

        Ok(Self {
            endpoint,
            pool: Mutex::new(Pool {
                workers: HashMap::new(),
                order: VecDeque::new(),
            }),
            dropped: AtomicU64::new(0),
        })
    }

    fn worker_for(&self, tpu: SocketAddr) -> mpsc::Sender<Arc<Vec<u8>>> {
        let mut pool = self.pool.lock().unwrap();
        if let Some(sender) = pool.workers.get(&tpu) {
            return sender.clone();
        }
        let (tx, rx) = mpsc::channel(QUEUE_CAPACITY);
        tokio::spawn(run_leader_worker(self.endpoint.clone(), tpu, rx));
        pool.workers.insert(tpu, tx.clone());
        pool.order.push_back(tpu);
        while pool.workers.len() > MAX_CONNECTIONS {
            if let Some(evict) = pool.order.pop_front() {
                pool.workers.remove(&evict);
            }
        }
        tx
    }

    pub fn warm(&self, tpu: SocketAddr) {
        let _ = self.worker_for(tpu);
    }

    pub fn send(&self, tpu: SocketAddr, wire: Arc<Vec<u8>>) {
        if self.worker_for(tpu).try_send(wire).is_err() {
            self.dropped.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn send_to_all(&self, tpus: &[SocketAddr], wire: Arc<Vec<u8>>) {
        for &tpu in tpus {
            self.send(tpu, wire.clone());
        }
    }

    pub fn connection_count(&self) -> usize {
        self.pool.lock().unwrap().workers.len()
    }

    pub fn queue_dropped(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }

    pub async fn send_blocking(&self, tpu: SocketAddr, wire: &[u8]) -> Result<()> {
        let server_name = socket_addr_to_quic_server_name(tpu);
        let conn = timeout(HANDSHAKE_TIMEOUT, self.endpoint.connect(tpu, &server_name)?)
            .await
            .map_err(|_| anyhow!("handshake to {tpu} timed out"))?
            .with_context(|| format!("handshake to {tpu}"))?;
        let mut uni = conn.open_uni().await.context("open_uni")?;
        uni.write_all(wire).await.context("write tx")?;
        uni.finish().context("finish")?;
        let _ = timeout(ACK_TIMEOUT, uni.stopped()).await;
        Ok(())
    }

    pub async fn send_transaction(&self, tpu: SocketAddr, tx: &VersionedTransaction) -> Result<()> {
        let wire = bincode::serialize(tx).context("serialize transaction")?;
        self.send_blocking(tpu, &wire).await
    }

    pub async fn shutdown(&self) {
        self.endpoint.close(0u32.into(), b"shutdown");
        let _ = timeout(Duration::from_secs(2), self.endpoint.wait_idle()).await;
    }
}

async fn run_leader_worker(
    endpoint: Endpoint,
    tpu: SocketAddr,
    mut rx: mpsc::Receiver<Arc<Vec<u8>>>,
) {
    let server_name = socket_addr_to_quic_server_name(tpu);
    let mut conn = connect(&endpoint, tpu, &server_name).await;

    loop {
        match conn.clone() {
            Some(c) => {
                tokio::select! {
                    biased;
                    msg = rx.recv() => {
                        let Some(wire) = msg else { return };
                        if !send_one(&c, &wire).await {
                            conn = connect(&endpoint, tpu, &server_name).await;
                            if let Some(c2) = &conn {
                                let _ = send_one(c2, &wire).await;
                            }
                        }
                    }
                    _ = c.closed() => {
                        tokio::time::sleep(RECONNECT_BACKOFF).await;
                        conn = connect(&endpoint, tpu, &server_name).await;
                    }
                }
            }

            None => {
                tokio::select! {
                    biased;
                    msg = rx.recv() => {
                        let Some(wire) = msg else { return };
                        conn = connect(&endpoint, tpu, &server_name).await;
                        if let Some(c) = &conn {
                            let _ = send_one(c, &wire).await;
                        }
                    }
                    _ = tokio::time::sleep(RECONNECT_BACKOFF) => {
                        conn = connect(&endpoint, tpu, &server_name).await;
                    }
                }
            }
        }
    }
}

async fn send_one(conn: &Connection, wire: &[u8]) -> bool {
    match conn.open_uni().await {
        Ok(mut uni) => uni.write_all(wire).await.is_ok(),
        Err(_) => false,
    }
}

async fn connect(
    endpoint: &Endpoint,
    tpu: SocketAddr,
    server_name: &str,
) -> Option<Arc<Connection>> {
    let connecting = endpoint.connect(tpu, server_name).ok()?;
    let conn = match connecting.into_0rtt() {
        Ok((conn, _accepted)) => conn,
        Err(connecting) => timeout(HANDSHAKE_TIMEOUT, connecting).await.ok()?.ok()?,
    };
    Some(Arc::new(conn))
}
