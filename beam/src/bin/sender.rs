use anyhow::{Context, Result};
use beam_lib::{load_keypair_flexible, TpuSender};
use solana_rpc_client::nonblocking::rpc_client::RpcClient;
use solana_sdk::commitment_config::CommitmentConfig;
use solana_sdk::message::Message;
use solana_sdk::signer::Signer;
#[allow(deprecated)]
use solana_sdk::system_instruction;
use solana_sdk::transaction::{Transaction, VersionedTransaction};
use std::net::SocketAddr;

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();

    let key_src = std::env::var("PRIVATE_KEY").context("PRIVATE_KEY env var is required")?;
    let key = load_keypair_flexible(&key_src)?;

    let beam_addr: SocketAddr = std::env::var("BEAM_ADDR")
        .unwrap_or_else(|_| "127.0.0.1:11222".to_string())
        .parse()
        .context("invalid BEAM_ADDR")?;
    let rpc_url = std::env::var("RPC_URL")
        .unwrap_or_else(|_| "https://api.mainnet-beta.solana.com".to_string());

    let rpc = RpcClient::new_with_commitment(rpc_url, CommitmentConfig::confirmed());
    let blockhash = rpc
        .get_latest_blockhash()
        .await
        .context("fetch recent blockhash")?;
    let ix = system_instruction::transfer(&key.pubkey(), &key.pubkey(), 0);
    let msg = Message::new(&[ix], Some(&key.pubkey()));
    let tx = VersionedTransaction::from(Transaction::new(&[&key], msg, blockhash));
    let signature = tx.signatures[0];

    let sender = TpuSender::new(&key)?;
    sender
        .send_transaction(beam_addr, &tx)
        .await
        .context("send to beam")?;
    sender.shutdown().await;

    println!("sent {signature}");
    println!("  payer: {}", key.pubkey());
    println!("  beam:  {beam_addr}");
    Ok(())
}
