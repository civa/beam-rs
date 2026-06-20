use anyhow::{anyhow, Context, Result};
use solana_rpc_client::nonblocking::rpc_client::RpcClient;
use solana_sdk::epoch_schedule::EpochSchedule;
use solana_sdk::pubkey::Pubkey;
use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::str::FromStr;
use std::sync::Arc;

const NODE_REFRESH_SLOTS: u64 = 150;

#[derive(Debug, Clone)]
pub struct LeaderInfo {
    pub slot: u64,
    pub leader: Pubkey,
    pub tpu_quic: SocketAddr,
}

struct ScheduleCache {
    epoch_start_slot: u64,
    leaders: Vec<Pubkey>,
}

impl ScheduleCache {
    fn covers(&self, slot: u64) -> bool {
        slot >= self.epoch_start_slot && slot < self.epoch_start_slot + self.leaders.len() as u64
    }

    fn leader_at(&self, slot: u64) -> Option<Pubkey> {
        self.leaders
            .get((slot - self.epoch_start_slot) as usize)
            .copied()
    }
}

pub struct LeaderTracker {
    rpc: Arc<RpcClient>,
    epoch_schedule: Option<EpochSchedule>,
    schedule: Option<ScheduleCache>,
    tpu_map: HashMap<Pubkey, SocketAddr>,
    nodes_refreshed_slot: u64,
}

impl LeaderTracker {
    pub fn new(rpc: Arc<RpcClient>) -> Self {
        Self {
            rpc,
            epoch_schedule: None,
            schedule: None,
            tpu_map: HashMap::new(),
            nodes_refreshed_slot: 0,
        }
    }

    pub async fn leader_for_slot(&mut self, slot: u64) -> Result<Option<LeaderInfo>> {
        self.ensure_schedule(slot).await?;
        self.ensure_nodes(slot).await?;
        let leader = self
            .schedule
            .as_ref()
            .and_then(|s| s.leader_at(slot))
            .ok_or_else(|| anyhow!("no leader scheduled for slot {slot}"))?;
        Ok(self
            .tpu_map
            .get(&leader)
            .copied()
            .map(|tpu_quic| LeaderInfo {
                slot,
                leader,
                tpu_quic,
            }))
    }

    pub async fn upcoming(&mut self, slot: u64, n: u64) -> Result<Vec<LeaderInfo>> {
        let mut out: Vec<LeaderInfo> = Vec::new();
        for s in slot..slot + n {
            if let Some(info) = self.leader_for_slot(s).await?
                && out.last().map(|l| l.tpu_quic) != Some(info.tpu_quic)
            {
                out.push(info);
            }
        }
        Ok(out)
    }

    pub async fn next_distinct_leaders(
        &mut self,
        slot: u64,
        count: usize,
    ) -> Result<Vec<LeaderInfo>> {
        let mut out: Vec<LeaderInfo> = Vec::new();
        let mut seen: HashSet<SocketAddr> = HashSet::new();
        let max_scan = count as u64 * 4 + 8;
        for s in slot..slot + max_scan {
            if out.len() >= count {
                break;
            }
            if let Some(info) = self.leader_for_slot(s).await?
                && seen.insert(info.tpu_quic)
            {
                out.push(info);
            }
        }
        Ok(out)
    }

    pub async fn refresh_nodes(&mut self) -> Result<()> {
        let nodes = self
            .rpc
            .get_cluster_nodes()
            .await
            .context("get_cluster_nodes")?;
        let mut map = HashMap::new();
        for n in nodes {
            if let Some(addr) = n.tpu_quic.or(n.tpu)
                && let Ok(pk) = Pubkey::from_str(&n.pubkey)
            {
                map.insert(pk, addr);
            }
        }
        self.tpu_map = map;
        Ok(())
    }

    async fn ensure_nodes(&mut self, slot: u64) -> Result<()> {
        let need = self.tpu_map.is_empty();
        let stale = slot.saturating_sub(self.nodes_refreshed_slot) > NODE_REFRESH_SLOTS;
        if !need && !stale {
            return Ok(());
        }
        match self.refresh_nodes().await {
            Ok(()) => self.nodes_refreshed_slot = slot,
            Err(e) => {
                if need {
                    return Err(e);
                }
                tracing::debug!("node refresh failed, using cached map: {e:#}");
                self.nodes_refreshed_slot = slot;
            }
        }
        Ok(())
    }

    async fn ensure_schedule(&mut self, slot: u64) -> Result<()> {
        if self.schedule.as_ref().is_some_and(|s| s.covers(slot)) {
            return Ok(());
        }
        let epoch_schedule = match &self.epoch_schedule {
            Some(es) => es.clone(),
            None => {
                let es = self
                    .rpc
                    .get_epoch_schedule()
                    .await
                    .context("get_epoch_schedule")?;
                self.epoch_schedule = Some(es.clone());
                es
            }
        };
        let epoch = epoch_schedule.get_epoch(slot);
        let epoch_start_slot = epoch_schedule.get_first_slot_in_epoch(epoch);
        let slots_in_epoch = epoch_schedule.get_slots_in_epoch(epoch);

        let sched = self
            .rpc
            .get_leader_schedule(Some(slot))
            .await
            .context("get_leader_schedule")?
            .ok_or_else(|| anyhow!("no leader schedule available for slot {slot}"))?;

        let mut leaders = vec![Pubkey::default(); slots_in_epoch as usize];
        for (pubkey, offsets) in sched {
            let pk = Pubkey::from_str(&pubkey)
                .with_context(|| format!("bad pubkey in leader schedule: {pubkey}"))?;
            for off in offsets {
                if let Some(slot_leader) = leaders.get_mut(off) {
                    *slot_leader = pk;
                }
            }
        }
        self.schedule = Some(ScheduleCache {
            epoch_start_slot,
            leaders,
        });
        Ok(())
    }
}
