use anyhow::{Context, Result};
use async_nats::jetstream::{self};
use async_nats::HeaderMap;
use clap::Parser;
use config::Config;
use futures::future::join_all;
use pyth_sdk_solana::state::{load_price_account, PriceStatus, PythnetPriceAccount};
use pyth_stream::utils::setup_jetstream;
use serde::{Deserialize, Deserializer, Serialize};
use solana_account_decoder::UiAccountEncoding;
use solana_client::nonblocking::pubsub_client::PubsubClient;
use solana_client::rpc_config::{RpcAccountInfoConfig, RpcProgramAccountsConfig};
use solana_client::rpc_response::{Response, RpcKeyedAccount};
use solana_metrics::datapoint_info;
use solana_sdk::account::Account;
use solana_sdk::commitment_config::CommitmentConfig;
use solana_sdk::pubkey::Pubkey;
use std::collections::HashMap;
use std::collections::HashSet;
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::Mutex;
use tokio::task;
use tokio::time::Duration;
use tokio_stream::StreamExt;
use tracing::{debug, error, info, warn};
use tracing_subscriber::{fmt, EnvFilter};
use url::Url;

#[derive(Debug, Serialize, Deserialize)]
struct PriceUpdate {
    #[serde(rename = "type")]
    update_type: String,
    price_feed: PriceFeed,
}

#[derive(Debug, Serialize, Deserialize, bincode::Encode, bincode::Decode)]
struct PublisherPriceUpdate {
    publisher: String,
    feed_id: String,
    slot: u64, // Add this field
    price: String,
}

type PublisherKey = (String, String); // (feed_id, publisher)
type PublisherBuffer = HashMap<PublisherKey, PublisherPriceUpdate>;

#[derive(Debug, Serialize, Deserialize)]
struct PriceFeed {
    id: String,
    price: PriceInfo,
    ema_price: PriceInfo,
}

#[derive(Debug, Serialize, Deserialize)]
struct PriceInfo {
    price: String,
    conf: String,
    expo: i32,
    publish_time: i64,
    slot: u64, // Add this field
}

// Add this struct to deserialize the configuration
#[derive(Debug, Deserialize, Clone)]
struct AppConfig {
    nats: NatsConfig,
    pyth: PythConfig,
    price_update: PriceUpdateConfig,
}

#[derive(Debug, Deserialize, Clone)]
struct NatsConfig {
    url: Url,
}

fn deserialize_pubkey<'de, D>(deserializer: D) -> Result<Pubkey, D::Error>
where
    D: Deserializer<'de>,
{
    let s: String = Deserialize::deserialize(deserializer)?;
    Pubkey::from_str(&s).map_err(serde::de::Error::custom)
}

#[derive(Debug, Deserialize, Clone)]
struct PythConfig {
    websocket_addr: Url,
    #[serde(deserialize_with = "deserialize_pubkey")]
    program_key: Pubkey,
}

#[derive(Debug, Deserialize, Clone)]
struct PriceUpdateConfig {
    max_slot_difference: u64,
}

#[derive(Parser, Debug, Deserialize)]
#[command(author, version, about, long_about = None)]
struct Args {
    /// Path to the configuration file
    #[arg(short, long, env = "PYTH_READER_CONFIG_FILE", value_name = "FILE")]
    config: Option<PathBuf>,
}

fn get_price_account_from_update(
    update: &Response<RpcKeyedAccount>,
) -> Result<PythnetPriceAccount> {
    let account: Account = match update.value.account.decode() {
        Some(account) => account,
        _none => {
            warn!("Failed to decode account from update");
            return Err(anyhow::anyhow!("Failed to decode account from update"));
        }
    };

    let price_account: PythnetPriceAccount = match load_price_account(&account.data) {
        Ok(pyth_account) => *pyth_account,
        Err(_) => {
            debug!("Not a price account, skipping");
            return Err(anyhow::anyhow!("Not a price account, skipping"));
        }
    };

    Ok(price_account)
}

async fn publish_price_updates(
    jetstream: jetstream::Context,
    price_account: PythnetPriceAccount,
    update: &Response<RpcKeyedAccount>,
) {
    let price_update = PriceUpdate {
        update_type: "price_update".to_string(),
        price_feed: PriceFeed {
            id: update.value.pubkey.to_string(),
            price: PriceInfo {
                price: price_account.agg.price.to_string(),
                conf: price_account.agg.conf.to_string(),
                expo: price_account.expo,
                publish_time: price_account.timestamp,
                slot: update.context.slot,
            },
            ema_price: PriceInfo {
                price: price_account.ema_price.val.to_string(),
                conf: price_account.ema_conf.val.to_string(),
                expo: price_account.expo,
                publish_time: price_account.timestamp,
                slot: update.context.slot,
            },
        },
    };
    let price_update_message = serde_json::to_string(&price_update).unwrap();

    // Create a unique message ID
    let price_update_message_id = format!(
        "{}:{}",
        price_update.price_feed.id, price_update.price_feed.price.slot
    );

    // Create headers with the Nats-Msg-Id
    let mut price_update_headers = HeaderMap::new();
    price_update_headers.insert("Nats-Msg-Id", price_update_message_id.as_str());

    match jetstream
        .publish_with_headers(
            "pyth.price.updates",
            price_update_headers,
            price_update_message.into(),
        )
        .await
    {
        Ok(_) => debug!(
            "Published price update to JetStream with ID: {}",
            price_update_message_id
        ),
        Err(e) => warn!("Failed to publish price update to JetStream: {}", e),
    }
}

/**
 * Process the publisher price updates for a given price account and update
 * @param price_account: The price account
 * @param update: The update
 * @param publisher_buffer: The publisher buffer
 */
async fn process_publisher_price_updates(
    price_account: PythnetPriceAccount,
    update: &Response<RpcKeyedAccount>,
    publisher_buffer: &mut PublisherBuffer,
) {
    for component in price_account.comp {
        if component.publisher != Pubkey::default() {
            let publisher_price_update = PublisherPriceUpdate {
                feed_id: update.value.pubkey.to_string(),
                publisher: component.publisher.to_string(),
                price: price_account.agg.price.to_string(),
                slot: update.context.slot,
            };

            let key = (
                publisher_price_update.feed_id.clone(),
                publisher_price_update.publisher.clone(),
            );
            publisher_buffer.insert(key, publisher_price_update);
        }
    }
}

async fn fetch_price_updates(jetstream: jetstream::Context, config: &AppConfig) -> Result<()> {
    info!("Starting Pyth reader");
    let mut publisher_buffer: PublisherBuffer = HashMap::new();
    let client = PubsubClient::new(config.pyth.websocket_addr.as_str()).await?;
    info!(
        "Connected to Pyth WebSocket at {}",
        config.pyth.websocket_addr
    );

    let rpc_config = RpcProgramAccountsConfig {
        account_config: RpcAccountInfoConfig {
            commitment: Some(CommitmentConfig::confirmed()),
            encoding: Some(UiAccountEncoding::Base64Zstd),
            ..Default::default()
        },
        filters: None,
        with_context: Some(true),
        sort_results: Some(true),
    };

    let (mut notif, _unsub) = client
        .program_subscribe(&config.pyth.program_key, Some(rpc_config))
        .await?;

    let update_count = Arc::new(AtomicUsize::new(0));
    let duration_count = Arc::new(AtomicUsize::new(0));
    let jetstream_clone = jetstream.clone();
    let mut msg_id_counter = 0;

    let update_count_clone = update_count.clone();
    let duration_count_clone = duration_count.clone();
    // tokio::spawn(async move {
    //     loop {
    //         tokio::time::sleep(Duration::from_secs(1)).await;
    //         info!(
    //             "Total duration: {:?}, Update Count: {:?}",
    //             duration_count_clone.load(Ordering::Relaxed) as u128,
    //             update_count_clone.load(Ordering::Relaxed),
    //         );
    //         if update_count_clone.load(Ordering::Relaxed) > 0 {
    //             info!(
    //                 "Average duration: {:?}",
    //                 duration_count_clone.load(Ordering::Relaxed) as u128
    //                     / update_count_clone.load(Ordering::Relaxed) as u128
    //             );
    //         }
    //         duration_count_clone.store(0, Ordering::Relaxed);
    //         update_count_clone.store(0, Ordering::Relaxed);
    //     }
    // });

    let mut interval = tokio::time::interval(Duration::from_millis(100));
    let mut last_seen_slot = 0;

    loop {
        tokio::select! {
            _ = interval.tick() => {
                let instant = Instant::now();

                let updates: Vec<PublisherPriceUpdate> = {
                    if publisher_buffer.is_empty() {
                        continue;
                    }
                    publisher_buffer.drain().map(|(_, v)| v).collect()
                };
                info!("Drained publisher buffer, size: {}, elapsed time: {:?}", updates.len(), instant.elapsed());

                // Serialize as JSON array
                let body: Vec<u8> = bincode::encode_to_vec(&updates, bincode::config::standard()).unwrap();

                info!("Serialized publisher updates, size: {}, elapsed time: {:?}", body.len(), instant.elapsed());

                // Use a random ID as Nats-Msg-Id for the batch
                let msg_id = format!("publisher_batch:{}", msg_id_counter);
                msg_id_counter += 1;
                let mut headers = HeaderMap::new();
                headers.insert("Nats-Msg-Id", msg_id.as_str());
                info!("Publishing {} publisher updates in a batch, total size {}, elapsed time: {:?}", updates.len(), body.len(), instant.elapsed());
                if let Err(e) = jetstream_clone
                    .publish_with_headers("pyth.publisher.updates", headers, body.into())
                    .await
                {
                    warn!("Failed to publish batch publisher updates: {}", e);
                } else {
                    debug!("Published {} publisher updates in a batch", updates.len());
                }

                info!("Time taken to process publisher updates: {:?}", instant.elapsed());
            }
            maybe_update = notif.next() => {
                let update = match maybe_update {
                    None => {
                        let error_msg = "Pythnet network listener stream ended unexpectedly";
                        error!("{}", error_msg);
                        return Err(anyhow::anyhow!(error_msg));
                    },
                    Some(update) => update
                };

                let start_time = Instant::now();
                debug!("Received price update");
                let price_account: PythnetPriceAccount = match get_price_account_from_update(&update) {
                    Ok(account) => account,
                    _none => {
                        warn!("Failed to decode account from update");
                        continue;
                    }
                };

                // We want to send price updates whenever the aggregate changes but sometimes the accounts can change without the aggregate changing
                if price_account.agg.status == PriceStatus::Trading
                    && (update.context.slot - price_account.agg.pub_slot)
                        <= config.price_update.max_slot_difference
                {
                    debug!(
                        "Processing valid price update for product: {:?}",
                        price_account.prod
                    );

                    let jetstream_clone = jetstream.clone();
                    let update_count_clone = update_count.clone();
                    let duration_count_clone = duration_count.clone();
                    publish_price_updates(jetstream_clone, price_account, &update).await;
                    process_publisher_price_updates(price_account, &update, &mut publisher_buffer).await;

                    let end_time = Instant::now();
                    let duration = end_time.duration_since(start_time);
                    update_count_clone.fetch_add(1, Ordering::Relaxed);
                    duration_count_clone.fetch_add(duration.as_millis() as usize, Ordering::Relaxed);
                    if update.context.slot > last_seen_slot {
                        last_seen_slot = update.context.slot;
                        info!("Processing price update, slot: {}", update.context.slot);
                    }
                } else {
                    debug!("Skipping price update due to invalid status or slot difference");
                }
            }
        }
    }

    // If we exit the loop, it means the stream has ended
}

fn load_config(args: &Args) -> Result<AppConfig> {
    let mut builder = Config::builder();
    if let Some(config_path) = args.config.as_ref() {
        info!("Loading configuration from file: {:?}", config_path);
        builder = builder.add_source(config::File::from(config_path.clone()));
    } else {
        info!("No config file specified, using default 'config.toml'");
        builder = builder.add_source(config::File::with_name("config.toml").required(false));
    }

    // Add environment variables
    info!("Adding environment variables to configuration");
    builder = builder.add_source(config::Environment::with_prefix("PYTH").separator("__"));

    // Build the configuration
    info!("Building configuration");
    let config = builder.build()?;

    debug!("Raw config: {:?}", config);
    let app_config: AppConfig = config
        .try_deserialize()
        .context("Failed to deserialize configuration")?;

    debug!("Parsed config: {:?}", app_config);
    Ok(app_config)
}

#[tokio::main]
async fn main() -> Result<()> {
    fmt().with_env_filter(EnvFilter::from_default_env()).init();

    info!("Starting pyth-stream reader");

    // Parse command-line arguments
    let args = Args::parse();
    debug!("Parsed command-line arguments: {:?}", args);

    // Load configuration
    let config: AppConfig = load_config(&args)?;

    // Set panic hook to abort the process
    std::panic::set_hook(Box::new(|panic_info| {
        error!("Fatal error: {}", panic_info);
        std::process::abort();
    }));

    info!("Initializing NATS client");
    let nats_client = async_nats::connect(config.nats.url.as_str()).await?;

    info!("Setting up JetStream");
    let jetstream = setup_jetstream(&nats_client).await?;

    info!("Running Pyth reader");
    fetch_price_updates(jetstream, &config).await?;

    Ok(())
}
