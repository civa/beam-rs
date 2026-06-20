use crate::keypair::load_keypair_flexible;
use anyhow::{Context, Result};
use serde::Deserialize;
use solana_sdk::pubkey::Pubkey;
use solana_sdk::signature::Keypair;
use std::collections::HashSet;
use std::path::Path;
use std::str::FromStr;

#[derive(Debug, Clone, Deserialize)]
pub struct Config {
    pub grpc_url: String,
    #[serde(default)]
    pub grpc_token: Option<String>,
    #[serde(default)]
    pub keypair: Option<String>,
    #[serde(default = "default_rpc_url")]
    pub rpc_url: String,
    #[serde(default = "default_listen")]
    pub listen: String,
    #[serde(default = "default_fanout")]
    pub fanout: usize,
    #[serde(default = "default_max_rebroadcasts")]
    pub max_rebroadcasts: u64,
    #[serde(default = "default_rebroadcast_slots")]
    pub rebroadcast_slots: u64,
    #[serde(default)]
    pub allowed_pubkeys: Vec<String>,
    #[serde(default = "default_metrics_addr")]
    pub metrics_addr: String,
}

fn default_rpc_url() -> String {
    "https://api.mainnet-beta.solana.com".to_string()
}

fn default_listen() -> String {
    "0.0.0.0:11222".to_string()
}

fn default_fanout() -> usize {
    4
}

fn default_max_rebroadcasts() -> u64 {
    5
}

fn default_metrics_addr() -> String {
    "0.0.0.0:9100".to_string()
}

fn default_rebroadcast_slots() -> u64 {
    150
}

impl Config {
    pub fn load(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        let raw = std::fs::read_to_string(path)
            .with_context(|| format!("failed to read config {}", path.display()))?;
        serde_yaml::from_str(&raw).with_context(|| format!("failed to parse {}", path.display()))
    }

    pub fn keypair(&self) -> Result<Keypair> {
        match &self.keypair {
            Some(value) => load_keypair_flexible(value),
            None => Ok(Keypair::new()),
        }
    }

    pub fn allowed_pubkeys(&self) -> Result<HashSet<Pubkey>> {
        self.allowed_pubkeys
            .iter()
            .map(|s| Pubkey::from_str(s).with_context(|| format!("invalid pubkey: {s}")))
            .collect()
    }
}
