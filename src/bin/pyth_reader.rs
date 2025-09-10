use anyhow::{Context, Result};
use async_nats::jetstream::{self};
use async_nats::HeaderMap;
use clap::Parser;
use config::Config;
use pyth_sdk_solana::state::{load_price_account, PriceStatus, PythnetPriceAccount};
use pyth_stream::utils::setup_jetstream;
use serde::{Deserialize, Deserializer, Serialize};
use solana_account_decoder::UiAccountEncoding;
use solana_client::nonblocking::pubsub_client::PubsubClient;
use solana_client::rpc_config::{RpcAccountInfoConfig, RpcProgramAccountsConfig};
use solana_metrics::datapoint_info;
use solana_sdk::account::Account;
use solana_sdk::commitment_config::CommitmentConfig;
use solana_sdk::pubkey::Pubkey;
use std::collections::HashMap;
use std::collections::HashSet;
use std::path::PathBuf;
use std::str::FromStr;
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

#[derive(Debug, Serialize, Deserialize)]
struct PublisherPriceUpdate {
    publisher: String,
    feed_id: String,
    slot: u64, // Add this field
    price: String,
}

type PublisherKey = (String, String); // (feed_id, publisher)
type PublisherBuffer = Arc<Mutex<HashMap<PublisherKey, PublisherPriceUpdate>>>;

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

async fn fetch_price_updates(jetstream: jetstream::Context, config: &AppConfig) -> Result<()> {
    info!("Starting Pyth reader");
    let publisher_buffer: PublisherBuffer = Arc::new(Mutex::new(HashMap::new()));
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

    let mut update_count = 0;
    let mut unique_price_feeds = HashSet::new();
    let mut last_report_time = Instant::now();
    let jetstream_clone = jetstream.clone();
    let buffer_clone = publisher_buffer.clone();
    let mut msg_id_counter = 0;
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_millis(100));
        loop {
            interval.tick().await;

            let updates: Vec<PublisherPriceUpdate> = {
                let mut buf = buffer_clone.lock().await;
                if buf.is_empty() {
                    continue;
                }
                buf.drain().map(|(_, v)| v).collect()
            }; // <- lock released here

            // Serialize as JSON array
            let body = match serde_json::to_string(&updates) {
                Ok(b) => b,
                Err(e) => {
                    warn!("Failed to serialize batch of publisher updates: {}", e);
                    continue;
                }
            };

            // Use a random ID as Nats-Msg-Id for the batch
            let msg_id = format!("publisher_batch:{}", msg_id_counter);
            msg_id_counter += 1;
            let mut headers = HeaderMap::new();
            headers.insert("Nats-Msg-Id", msg_id.as_str());
            info!("body: {:#?},msg_id: {}", body.len(), msg_id);
            if let Err(e) = jetstream_clone
                .publish_with_headers("pyth.publisher.updates", headers, body.into())
                .await
            {
                warn!("Failed to publish batch publisher updates: {}", e);
            } else {
                debug!("Published {} publisher updates in a batch", updates.len());
            }
        }
    });

    while let Some(update) = notif.next().await {
        debug!("Received price update");
        let account: Account = match update.value.account.decode() {
            Some(account) => account,
            _none => {
                warn!("Failed to decode account from update");
                continue;
            }
        };

        let price_account: PythnetPriceAccount = match load_price_account(&account.data) {
            Ok(pyth_account) => *pyth_account,
            Err(_) => {
                debug!("Not a price account, skipping");
                continue;
            }
        };

        // info!(
        //     "Price Account: {:#?}, account: {:#?} \n\n",
        //     price_account, account
        // );

        // We want to send price updates whenever the aggregate changes but sometimes the accounts can change without the aggregate changing
        if price_account.agg.status == PriceStatus::Trading
            && (update.context.slot - price_account.agg.pub_slot)
                <= config.price_update.max_slot_difference
        {
            debug!(
                "Processing valid price update for product: {:?}",
                price_account.prod
            );

            let price_update = PriceUpdate {
                update_type: "price_update".to_string(),
                price_feed: PriceFeed {
                    id: update.value.pubkey.to_string(),
                    price: PriceInfo {
                        price: price_account.agg.price.to_string(),
                        conf: price_account.agg.conf.to_string(),
                        expo: price_account.expo,
                        publish_time: price_account.timestamp,
                        slot: update.context.slot, // Add this field
                    },
                    ema_price: PriceInfo {
                        price: price_account.ema_price.val.to_string(),
                        conf: price_account.ema_conf.val.to_string(),
                        expo: price_account.expo,
                        publish_time: price_account.timestamp,
                        slot: update.context.slot, // Add this field
                    },
                },
            };

            let price_update_message = serde_json::to_string(&price_update)?;

            // Create a unique message ID
            let price_update_message_id = format!(
                "{}:{}",
                price_update.price_feed.id, price_update.price_feed.price.slot
            );

            // Create headers with the Nats-Msg-Id
            let mut price_update_headers = HeaderMap::new();
            price_update_headers.insert("Nats-Msg-Id", price_update_message_id.as_str());

            let jetstream_clone = jetstream.clone();
            task::spawn(async move {
                match jetstream_clone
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
            });

            for component in price_account.comp {
                let publisher = component.publisher.to_string();
                let publisher_price_update_message_id = format!(
                    "{}:{}:{}",
                    price_update.price_feed.id, price_update.price_feed.price.slot, publisher
                );

                let mut publisher_price_updates = HeaderMap::new();
                publisher_price_updates
                    .insert("Nats-Msg-Id", publisher_price_update_message_id.as_str());

                let publisher_price_update = PublisherPriceUpdate {
                    feed_id: update.value.pubkey.to_string(),
                    publisher: publisher.clone(),
                    price: price_account.agg.price.to_string(),
                    slot: update.context.slot, // Add this field
                };
                if publisher_price_update.feed_id == "7jAVut34sgRj6erznsYvLYvjc9GJwXTpN88ThZSDJ65G"
                    && publisher == "6DNocjFJjocPLZnKBZyEJAC5o2QaiT5Mx8AkphfxDm5i"
                {
                    info!("publisher_price_update: {:#?}", publisher_price_update);
                }
                let key = (publisher_price_update.feed_id.clone(), publisher);
                let mut buf = publisher_buffer.lock().await;
                buf.insert(key, publisher_price_update);
            }
            update_count += 1;
            unique_price_feeds.insert(price_account.prod);
        } else {
            debug!("Skipping price update due to invalid status or slot difference");
        }

        // Report aggregate information every minute and emit metrics
        if last_report_time.elapsed() >= Duration::from_secs(60) {
            info!(
                "Processed {} updates from {} unique price feeds in the last minute",
                update_count,
                unique_price_feeds.len()
            );
            update_count = 0;
            unique_price_feeds.clear();
            last_report_time = Instant::now();
        }
    }

    // If we exit the loop, it means the stream has ended
    let error_msg = "Pythnet network listener stream ended unexpectedly";
    error!("{}", error_msg);
    Err(anyhow::anyhow!(error_msg))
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
