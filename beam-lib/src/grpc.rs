use anyhow::{Context, Result};
use futures::{sink::SinkExt, stream::StreamExt};
use std::collections::HashMap;
use std::time::Duration;
use tokio::sync::watch;
use yellowstone_grpc_client::{ClientTlsConfig, GeyserGrpcClient};
use yellowstone_grpc_proto::geyser::{
    subscribe_update::UpdateOneof, CommitmentLevel, SubscribeRequest, SubscribeRequestFilterSlots,
    SubscribeRequestPing,
};

pub fn spawn_slot_tracker(grpc_url: String, grpc_token: Option<String>) -> watch::Receiver<u64> {
    let (tx, rx) = watch::channel(0u64);
    tokio::spawn(async move {
        loop {
            if let Err(e) = run_slot_stream(&grpc_url, grpc_token.clone(), &tx).await {
                tracing::warn!("slot stream ended: {e:#}; reconnecting in 1s");
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    });
    rx
}

async fn run_slot_stream(
    grpc_url: &str,
    grpc_token: Option<String>,
    tx: &watch::Sender<u64>,
) -> Result<()> {
    let mut client = GeyserGrpcClient::build_from_shared(grpc_url.to_string())?
        .x_token(grpc_token)?
        .tls_config(ClientTlsConfig::new().with_native_roots())?
        .connect()
        .await
        .context("connect to geyser gRPC")?;

    let mut slots = HashMap::new();
    slots.insert(
        "beam".to_string(),
        SubscribeRequestFilterSlots {
            filter_by_commitment: Some(true),
            ..Default::default()
        },
    );
    let request = SubscribeRequest {
        slots,
        commitment: Some(CommitmentLevel::Processed as i32),
        ..Default::default()
    };

    let (mut sink, mut stream) = client.subscribe_with_request(Some(request)).await?;
    tracing::info!("subscribed to gRPC slot stream");

    while let Some(update) = stream.next().await {
        match update?.update_oneof {
            Some(UpdateOneof::Slot(slot)) => {
                tx.send_replace(slot.slot);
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
    Ok(())
}
