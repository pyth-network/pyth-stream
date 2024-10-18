use anyhow::Result;
use async_nats::jetstream::{self, stream};
use clap::Parser;
use config::Config;
use pyth_sdk_solana::state::{
    load_mapping_account, load_price_account, load_product_account, PriceStatus,
    PythnetPriceAccount,
};
use serde::{Deserialize, Serialize};
use solana_account_decoder::UiAccountEncoding;
use solana_client::nonblocking::pubsub_client::PubsubClient;
use solana_client::nonblocking::rpc_client::RpcClient;
use solana_client::rpc_config::{RpcAccountInfoConfig, RpcProgramAccountsConfig};
use solana_sdk::account::Account;
use solana_sdk::commitment_config::CommitmentConfig;
use solana_sdk::pubkey::Pubkey;
use std::collections::HashMap;
use std::collections::HashSet;
use std::convert::TryFrom;
use std::path::PathBuf;
use std::time::Duration;
use std::time::Instant;
use tokio_stream::StreamExt;
use tracing::{debug, error, info, warn};
use tracing_subscriber::{fmt, EnvFilter};

#[derive(Debug, Serialize, Deserialize)]
struct PriceUpdate {
    #[serde(rename = "type")]
    update_type: String,
    price_feed: PriceFeed,
}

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
}

// Add this struct to deserialize the configuration
#[derive(Debug, Deserialize)]
struct AppConfig {
    nats: NatsConfig,
    pyth: PythConfig,
    price_update: PriceUpdateConfig,
}

#[derive(Debug, Deserialize)]
struct NatsConfig {
    url: String,
}

#[derive(Debug, Deserialize)]
struct PythConfig {
    http_addr: String,
    websocket_addr: String,
    program_key: String,
    mapping_key: String,
}

#[derive(Debug, Deserialize)]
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

async fn setup_jetstream(nats_client: &async_nats::Client) -> Result<jetstream::Context> {
    let jetstream = jetstream::new(nats_client.clone());

    // Configure the stream
    let stream_config = stream::Config {
        name: "PYTH_PRICE_UPDATES".to_string(),
        subjects: vec!["pyth.price.updates".to_string()],
        max_age: Duration::from_secs(300),
        max_bytes: 1024 * 1024 * 100,
        duplicate_window: Duration::from_secs(60),
        discard: stream::DiscardPolicy::New,
        max_messages_per_subject: 100,
        ..Default::default()
    };

    // Create the stream (or get it if it already exists)
    match jetstream.get_or_create_stream(stream_config).await {
        Ok(_) => {
            info!("JetStream stream created or already exists: PYTH_PRICE_UPDATES");
            Ok(jetstream)
        }
        Err(e) => {
            error!("Failed to create JetStream stream: {}", e);
            Err(anyhow::anyhow!("Failed to create JetStream stream"))
        }
    }
}

async fn fetch_product_mapping(
    http_addr: String,
    mapping_key: String,
) -> Result<HashMap<Pubkey, String>> {
    let client = RpcClient::new(http_addr);
    let mapping_data = client
        .get_account_data(&Pubkey::try_from(mapping_key.as_str()).unwrap())
        .await?;
    let map_acct = load_mapping_account(&mapping_data).unwrap();
    let products = map_acct.products[..map_acct.num as usize].to_vec();
    let chunk_size = 100;
    let chunked_products = products.chunks(chunk_size);
    let mut product_mapping = HashMap::<Pubkey, String>::new();
    for chunk in chunked_products {
        let accounts = client.get_multiple_accounts(chunk).await?;
        for (account_pubkey, account) in chunk.iter().zip(accounts) {
            if let Some(acc) = account {
                if let Ok(product_account) = load_product_account(&acc.data) {
                    for (key, val) in product_account.iter() {
                        if key == "symbol" {
                            product_mapping.insert(*account_pubkey, val.to_string());
                        }
                    }
                }
            }
        }
    }

    Ok(product_mapping)
}

#[tokio::main]
async fn main() -> Result<()> {
    fmt().with_env_filter(EnvFilter::from_default_env()).init();

    info!("Starting pyth-stream reader");

    // Parse command-line arguments
    let args = Args::parse();
    debug!("Parsed command-line arguments: {:?}", args);

    // Load configuration from file
    let mut config = Config::builder();
    if let Some(config_path) = args.config {
        info!("Loading configuration from file: {:?}", config_path);
        config = config.add_source(config::File::from(config_path));
    } else {
        info!("No config file specified, using default 'config.toml'");
        config = config.add_source(config::File::with_name("config.toml").required(false));
    }

    // Add environment variables
    info!("Adding environment variables to configuration");
    config = config.add_source(config::Environment::with_prefix("PYTH"));

    // Build the configuration
    info!("Building configuration");
    let config: AppConfig = match config.build()?.try_deserialize() {
        Ok(cfg) => {
            debug!("Configuration loaded successfully: {:?}", cfg);
            cfg
        }
        Err(e) => {
            error!("Failed to deserialize configuration: {}", e);
            return Err(anyhow::anyhow!("Configuration error: {}", e));
        }
    };

    // Initialize NATS client
    let nats_client = async_nats::connect(&config.nats.url).await?;

    // Setup JetStream
    let jetstream = setup_jetstream(&nats_client).await?;

    // Fetch product mapping
    let product_mapping = fetch_product_mapping(
        config.pyth.http_addr.clone(),
        config.pyth.mapping_key.clone(),
    )
    .await?;

    // Run Pyth reader
    match fetch_price_updates(jetstream, &config, product_mapping).await {
        Ok(_) => {
            // This should never happen, but just in case
            error!("Pyth reader exited unexpectedly with Ok status");
            Err(anyhow::anyhow!("Pyth reader exited unexpectedly"))
        }
        Err(e) => {
            error!("Pyth reader error: {}", e);
            // Log additional context if available
            if let Some(source) = e.source() {
                error!("Error source: {}", source);
            }
            Err(e)
        }
    }
}

async fn fetch_price_updates(
    jetstream: jetstream::Context,
    config: &AppConfig,
    _product_mapping: HashMap<Pubkey, String>,
) -> Result<()> {
    info!("Starting Pyth reader");
    let client = PubsubClient::new(&config.pyth.websocket_addr).await?;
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
        .program_subscribe(
            &Pubkey::try_from(config.pyth.program_key.as_str()).unwrap(),
            Some(rpc_config),
        )
        .await?;

    let mut update_count = 0;
    let mut unique_price_feeds = HashSet::new();
    let mut last_report_time = Instant::now();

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
                    },
                    ema_price: PriceInfo {
                        price: price_account.ema_price.val.to_string(),
                        conf: price_account.ema_conf.val.to_string(),
                        expo: price_account.expo,
                        publish_time: price_account.timestamp,
                    },
                },
            };

            let message = serde_json::to_string(&price_update)?;

            match jetstream
                .publish("pyth.price.updates", message.into())
                .await
            {
                Ok(_) => {
                    update_count += 1;
                    unique_price_feeds.insert(price_account.prod);
                    debug!("Published price update to JetStream");
                }
                Err(e) => warn!("Failed to publish price update to JetStream: {}", e),
            }
        } else {
            debug!("Skipping price update due to invalid status or slot difference");
        }

        // Report aggregate information every minute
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
