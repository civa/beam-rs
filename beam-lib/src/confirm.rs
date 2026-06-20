use anyhow::{Context, Result};
use futures::{sink::SinkExt, stream::StreamExt};
use solana_sdk::pubkey::Pubkey;
use solana_sdk::signature::Signature;
use std::collections::HashMap;
use std::time::Duration;
use tokio::sync::{mpsc, watch};
use yellowstone_grpc_client::{ClientTlsConfig, GeyserGrpcClient};
use yellowstone_grpc_proto::geyser::{
    subscribe_update::UpdateOneof, CommitmentLevel, SubscribeRequest,
    SubscribeRequestFilterTransactions, SubscribeRequestPing,
};

#[derive(Debug, Clone)]
pub struct Landed {
    pub signature: Signature,
    pub slot: u64,
    pub failed: bool,
}

pub fn spawn_confirmer(
    grpc_url: String,
    grpc_token: Option<String>,
) -> (watch::Sender<Vec<Pubkey>>, mpsc::Receiver<Landed>) {
    let (watch_tx, watch_rx) = watch::channel(Vec::new());
    let (landed_tx, landed_rx) = mpsc::channel(8192);
    tokio::spawn(async move {
        loop {
            if let Err(e) = run(&grpc_url, grpc_token.clone(), watch_rx.clone(), &landed_tx).await {
                tracing::warn!("confirmation stream ended: {e:#}; reconnecting in 1s");
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    });
    (watch_tx, landed_rx)
}

fn build_request(payers: &[Pubkey]) -> SubscribeRequest {
    let account_include = if payers.is_empty() {
        vec![Pubkey::new_from_array([255u8; 32]).to_string()]
    } else {
        payers.iter().map(|p| p.to_string()).collect()
    };
    let mut transactions = HashMap::new();
    transactions.insert(
        "beam".to_string(),
        SubscribeRequestFilterTransactions {
            vote: Some(false),
            account_include,
            ..Default::default()
        },
    );
    SubscribeRequest {
        transactions,
        commitment: Some(CommitmentLevel::Confirmed as i32),
        ..Default::default()
    }
}

async fn run(
    grpc_url: &str,
    grpc_token: Option<String>,
    mut watch_rx: watch::Receiver<Vec<Pubkey>>,
    landed_tx: &mpsc::Sender<Landed>,
) -> Result<()> {
    let mut client = GeyserGrpcClient::build_from_shared(grpc_url.to_string())?
        .x_token(grpc_token)?
        .tls_config(ClientTlsConfig::new().with_native_roots())?
        .connect()
        .await
        .context("connect to geyser gRPC")?;

    let initial = watch_rx.borrow().clone();
    let (mut sink, mut stream) = client
        .subscribe_with_request(Some(build_request(&initial)))
        .await?;
    tracing::info!("subscribed to gRPC confirmation stream");

    loop {
        tokio::select! {
            changed = watch_rx.changed() => {
                if changed.is_err() {
                    return Ok(());
                }
                let payers = watch_rx.borrow_and_update().clone();
                sink.send(build_request(&payers)).await?;
            }
            update = stream.next() => {
                let Some(update) = update else { return Ok(()); };
                match update?.update_oneof {
                    Some(UpdateOneof::Transaction(tx)) => {
                        let slot = tx.slot;
                        if let Some(info) = tx.transaction
                            && let Ok(signature) = Signature::try_from(info.signature.as_slice())
                        {
                            let failed = info.meta.map(|m| m.err.is_some()).unwrap_or(false);
                            let _ = landed_tx.try_send(Landed { signature, slot, failed });
                        }
                    }
                    Some(UpdateOneof::Ping(_)) => {
                        sink.send(SubscribeRequest {
                            ping: Some(SubscribeRequestPing { id: 1 }),
                            ..Default::default()
                        })
                        .await?;
                    }
                    _ => {}
                }
            }
        }
    }
}
