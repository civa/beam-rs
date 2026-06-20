use anyhow::{anyhow, Context, Result};
use solana_sdk::signature::{read_keypair_file, Keypair};
use std::path::Path;

pub fn load_keypair(path: impl AsRef<Path>) -> Result<Keypair> {
    let path = path.as_ref();
    read_keypair_file(path)
        .map_err(|e| anyhow!("{e}"))
        .with_context(|| format!("failed to read keypair from {}", path.display()))
}

pub fn keypair_from_bytes(bytes: &[u8]) -> Result<Keypair> {
    Keypair::try_from(bytes).map_err(|e| anyhow!("invalid 64-byte keypair: {e}"))
}

pub fn load_keypair_flexible(value: &str) -> Result<Keypair> {
    let path = Path::new(value);
    if path.exists() {
        return load_keypair(path);
    }
    let bytes = bs58::decode(value.trim())
        .into_vec()
        .context("keypair is neither an existing path nor valid bs58")?;
    keypair_from_bytes(&bytes)
}
