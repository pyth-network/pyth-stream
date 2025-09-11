use anyhow::Result;
use async_nats::jetstream::{self, stream};
use std::time::Duration;
use tracing::info;

pub async fn setup_jetstream(nats_client: &async_nats::Client) -> Result<jetstream::Context> {
    let jetstream = jetstream::new(nats_client.clone());

    let price_updates_stream_config = stream::Config {
        name: "PYTH_PRICE_UPDATES".to_string(),
        subjects: vec!["pyth.price.updates".to_string()],
        max_bytes: 1024 * 1024 * 40000,
        duplicate_window: Duration::from_secs(60),
        discard: stream::DiscardPolicy::Old,
        allow_direct: true,
        allow_rollup: true,
        ..Default::default()
    };

    let publisher_updates_stream_config = stream::Config {
        name: "PYTH_PUBLISHER_UPDATES".to_string(),
        subjects: vec!["pyth.publisher.updates".to_string()],
        max_bytes: 1024 * 1024 * 40000,
        max_messages: 1000000,
        duplicate_window: Duration::from_secs(60),
        discard: stream::DiscardPolicy::Old,
        allow_direct: true,
        allow_rollup: true,
        ..Default::default()
    };

    // Try to get the existing stream
    match jetstream.get_stream("PYTH_PRICE_UPDATES").await {
        Ok(_) => {
            // Stream exists, update its configuration
            jetstream.update_stream(price_updates_stream_config).await?;
            info!("JetStream stream updated: PYTH_PRICE_UPDATES");
        }
        Err(_) => {
            // Stream doesn't exist, create it
            jetstream.create_stream(price_updates_stream_config).await?;
            info!("JetStream stream created: PYTH_PRICE_UPDATES");
        }
    }

    match jetstream.get_stream("PYTH_PUBLISHER_UPDATES").await {
        Ok(_) => {
            // Stream exists, update its configuration
            jetstream
                .update_stream(publisher_updates_stream_config)
                .await?;
            info!("JetStream stream updated: PYTH_PUBLISHER_UPDATES");
        }
        Err(_) => {
            // Stream doesn't exist, create it
            jetstream
                .create_stream(publisher_updates_stream_config)
                .await?;
            info!("JetStream stream created: PYTH_PUBLISHER_UPDATES");
        }
    }

    Ok(jetstream)
}
