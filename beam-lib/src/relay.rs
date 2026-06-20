use crate::metrics::{self, Metrics};
use crate::{ingest, spawn_confirmer, spawn_slot_tracker, Config, LeaderTracker, TpuSender};
use anyhow::{Context, Result};
use arc_swap::ArcSwap;
use solana_rpc_client::nonblocking::rpc_client::RpcClient;
use solana_sdk::commitment_config::CommitmentConfig;
use solana_sdk::pubkey::Pubkey;
use solana_sdk::signature::{Keypair, Signature};
use solana_sdk::signer::Signer;
use solana_sdk::transaction::VersionedTransaction;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

struct Pending {
    wire: Arc<Vec<u8>>,
    first_slot: u64,
    rebroadcasts: u64,
    payer: Pubkey,
    received: Instant,
}

pub struct Relay {
    cfg: Config,
    identity: Keypair,
    tracker: LeaderTracker,
    sender: Arc<TpuSender>,
    metrics: Arc<Metrics>,
}

impl Relay {
    pub async fn new(cfg: Config) -> Result<Self> {
        let identity = cfg.keypair()?;
        if cfg.keypair.is_none() {
            tracing::warn!(pubkey = %identity.pubkey(), "no keypair in config; using a fresh random identity (unstaked)");
        } else {
            tracing::info!(pubkey = %identity.pubkey(), "loaded identity");
        }

        let rpc = Arc::new(RpcClient::new_with_commitment(
            cfg.rpc_url.clone(),
            CommitmentConfig::confirmed(),
        ));
        log_stake(&rpc, &identity).await;

        let tracker = LeaderTracker::new(rpc.clone());
        let sender = Arc::new(TpuSender::new(&identity)?);
        let metrics = Metrics::new();

        Ok(Self {
            cfg,
            identity,
            tracker,
            sender,
            metrics,
        })
    }

    pub async fn run(mut self) -> Result<()> {
        let mut slot_rx =
            spawn_slot_tracker(self.cfg.grpc_url.clone(), self.cfg.grpc_token.clone());
        let (confirm_watch, mut landed_rx) =
            spawn_confirmer(self.cfg.grpc_url.clone(), self.cfg.grpc_token.clone());

        let targets: ingest::Targets = Arc::new(ArcSwap::from_pointee(Vec::new()));

        let listen: SocketAddr = self.cfg.listen.parse().context("invalid listen address")?;
        let allowed = self.cfg.allowed_pubkeys()?;
        if allowed.is_empty() {
            tracing::warn!(
                "no allowed_pubkeys configured; ingest will accept transactions from ANYONE"
            );
        } else {
            tracing::info!(
                pubkeys = allowed.len(),
                "ingest restricted to whitelisted pubkeys"
            );
        }
        let (mut ingest_rx, bound, ingest_endpoint) = ingest::bind(
            listen,
            &self.identity,
            allowed,
            self.sender.clone(),
            targets.clone(),
        )?;
        tracing::info!(%bound, "ingest QUIC server listening (submit transactions here)");

        let metrics_addr: SocketAddr = self
            .cfg
            .metrics_addr
            .parse()
            .context("invalid metrics_addr")?;
        metrics::serve(self.metrics.clone(), metrics_addr).await?;
        tracing::info!(
            fanout = self.cfg.fanout,
            max_rebroadcasts = self.cfg.max_rebroadcasts,
            "tracking leaders via gRPC; confirming via gRPC transaction stream"
        );

        let mut pending: HashMap<Signature, Pending> = HashMap::new();
        let mut payers: HashMap<Pubkey, u32> = HashMap::new();
        let mut payers_dirty = false;
        let mut stats = tokio::time::interval(Duration::from_secs(10));
        let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .context("install SIGTERM handler")?;

        loop {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => { tracing::info!("SIGINT received; shutting down"); break; }
                _ = sigterm.recv() => { tracing::info!("SIGTERM received; shutting down"); break; }

                _ = stats.tick() => {
                    self.metrics.connections.set(self.sender.connection_count() as i64);
                    self.metrics.pending.set(pending.len() as i64);
                    self.metrics.queue_dropped.set(self.sender.queue_dropped() as i64);
                    self.metrics.log_stats();
                }

                changed = slot_rx.changed() => {
                    changed?;
                    let slot = *slot_rx.borrow();
                    if slot == 0 {
                        continue;
                    }
                    let leaders = match self.tracker.next_distinct_leaders(slot, self.cfg.fanout).await {
                        Ok(l) if !l.is_empty() => l,
                        Ok(_) => { tracing::warn!(slot, "no upcoming leaders with a TPU"); continue; }
                        Err(e) => { tracing::warn!("resolve leaders for slot {slot}: {e:#}"); continue; }
                    };
                    for l in &leaders {
                        self.sender.warm(l.tpu_quic);
                    }
                    targets.store(Arc::new(leaders.iter().map(|l| l.tpu_quic).collect()));

                    let current = targets.load();
                    payers_dirty |= self.rebroadcast(&mut pending, &mut payers, current.as_slice(), slot);
                    if payers_dirty {
                        let _ = confirm_watch.send(payers.keys().copied().collect());
                        payers_dirty = false;
                    }
                }

                Some(landed) = landed_rx.recv() => {
                    if let Some(p) = pending.remove(&landed.signature) {
                        let slots_to_land = landed.slot.saturating_sub(p.first_slot);
                        if landed.failed {
                            self.metrics.failed.inc();
                            tracing::warn!(sig = %landed.signature, submit_slot = p.first_slot, landed_slot = landed.slot, slots_to_land, "landed but FAILED");
                        } else {
                            self.metrics.landed.inc();
                            tracing::info!(sig = %landed.signature, submit_slot = p.first_slot, landed_slot = landed.slot, slots_to_land, in_system_ms = p.received.elapsed().as_millis(), rebroadcasts = p.rebroadcasts, "LANDED");
                        }
                        payers_dirty |= dec_payer(&mut payers, p.payer);
                    }
                }

                Some(rx) = ingest_rx.recv() => {
                    let Some((sig, payer)) = parse_tx(&rx.wire) else {
                        tracing::debug!(from = %rx.from, "dropping malformed/unsigned tx");
                        continue;
                    };
                    self.metrics.submitted.inc();
                    let submit_slot = *slot_rx.borrow();
                    tracing::info!(%sig, submit_slot, from = %rx.from, "submitted");
                    let is_new = pending
                        .insert(sig, Pending { wire: rx.wire, first_slot: submit_slot, rebroadcasts: 0, payer, received: rx.received })
                        .is_none();
                    if is_new {
                        payers_dirty |= inc_payer(&mut payers, payer);
                    }
                }
            }
        }

        tracing::info!(pending = pending.len(), "closing connections");
        ingest_endpoint.close(0u32.into(), b"shutdown");
        self.sender.shutdown().await;
        tracing::info!("shutdown complete");
        Ok(())
    }

    fn rebroadcast(
        &self,
        pending: &mut HashMap<Signature, Pending>,
        payers: &mut HashMap<Pubkey, u32>,
        targets: &[SocketAddr],
        slot: u64,
    ) -> bool {
        if pending.is_empty() {
            return false;
        }
        let mut payers_changed = false;
        let expired: Vec<Signature> = pending
            .iter()
            .filter(|(_, p)| {
                p.rebroadcasts >= self.cfg.max_rebroadcasts
                    || slot.saturating_sub(p.first_slot) > self.cfg.rebroadcast_slots
            })
            .map(|(sig, _)| *sig)
            .collect();
        for sig in expired {
            if let Some(p) = pending.remove(&sig) {
                self.metrics.dropped.inc();
                tracing::warn!(%sig, rebroadcasts = p.rebroadcasts, "gave up (max rebroadcasts or blockhash expired)");
                payers_changed |= dec_payer(payers, p.payer);
            }
        }

        if !targets.is_empty() {
            for p in pending.values_mut() {
                p.rebroadcasts += 1;
                self.sender.send_to_all(targets, p.wire.clone());
            }
        }
        payers_changed
    }
}

fn inc_payer(payers: &mut HashMap<Pubkey, u32>, payer: Pubkey) -> bool {
    let count = payers.entry(payer).or_insert(0);
    *count += 1;
    *count == 1
}

fn dec_payer(payers: &mut HashMap<Pubkey, u32>, payer: Pubkey) -> bool {
    if let Some(count) = payers.get_mut(&payer) {
        *count -= 1;
        if *count == 0 {
            payers.remove(&payer);
            return true;
        }
    }
    false
}

fn parse_tx(wire: &[u8]) -> Option<(Signature, Pubkey)> {
    let tx: VersionedTransaction = bincode::deserialize(wire).ok()?;
    let sig = *tx.signatures.first()?;
    let payer = *tx.message.static_account_keys().first()?;
    Some((sig, payer))
}

async fn log_stake(rpc: &RpcClient, identity: &Keypair) {
    let id = identity.pubkey().to_string();
    match rpc.get_vote_accounts().await {
        Ok(va) => {
            let staked = va
                .current
                .iter()
                .chain(va.delinquent.iter())
                .find(|v| v.node_pubkey == id)
                .map(|v| v.activated_stake)
                .unwrap_or(0);
            if staked > 0 {
                tracing::info!(stake_sol = staked / 1_000_000_000, "identity is staked");
            } else {
                tracing::warn!(
                    "identity has 0 stake; expect dropped/disallowed and unreliable landing"
                );
            }
        }
        Err(e) => tracing::warn!("stake check failed: {e:#}"),
    }
}
