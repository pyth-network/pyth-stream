use anyhow::Result;
use async_nats::jetstream::{self, consumer, stream};
use clap::Parser;
use config::Config;
use futures::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::broadcast;
use tokio::sync::mpsc;
use tokio::sync::Mutex;
use tokio_tungstenite::tungstenite::Message;
use tracing::{error, info, warn};
use tracing_subscriber::{fmt, EnvFilter};

#[derive(Debug, Serialize, Deserialize)]
struct ClientMessage {
    #[serde(rename = "type")]
    message_type: String,
    ids: Vec<String>,
}

#[derive(Debug, Serialize, Deserialize)]
struct ServerResponse {
    #[serde(rename = "type")]
    message_type: String,
    status: String,
}

#[derive(Debug, Deserialize)]
struct AppConfig {
    nats: NatsConfig,
    websocket: WebSocketConfig,
}

#[derive(Debug, Deserialize)]
struct NatsConfig {
    url: String,
}

#[derive(Debug, Deserialize)]
struct WebSocketConfig {
    addr: String,
}

#[derive(Parser, Debug, Deserialize)]
#[command(author, version, about, long_about = None)]
struct Args {
    #[arg(short, long, env = "WEBSOCKET_SERVER_CONFIG_FILE", value_name = "FILE")]
    config: Option<PathBuf>,
}

type Clients = Arc<Mutex<HashMap<String, (HashSet<String>, broadcast::Sender<String>)>>>;

fn hex_to_base58(hex: &str) -> Result<String, anyhow::Error> {
    let hex = hex.trim_start_matches("0x");
    let bytes = hex::decode(hex)?;
    Ok(bs58::encode(bytes).into_string())
}

#[tokio::main]
async fn main() -> Result<()> {
    fmt().with_env_filter(EnvFilter::from_default_env()).init();

    info!("Starting WebSocket server");

    let args = Args::parse();
    let config: AppConfig = load_config(&args)?;

    let nats_client = async_nats::connect(&config.nats.url).await?;
    let jetstream = setup_jetstream(&nats_client).await?;

    let clients: Clients = Arc::new(Mutex::new(HashMap::new()));

    let server = TcpListener::bind(&config.websocket.addr).await?;
    info!("WebSocket server listening on: {}", config.websocket.addr);

    let jetstream_clone = jetstream.clone();
    let clients_clone = clients.clone();
    tokio::spawn(async move {
        handle_nats_messages(jetstream_clone, clients_clone).await;
    });

    while let Ok((stream, _)) = server.accept().await {
        tokio::spawn(handle_connection(stream, clients.clone()));
    }

    Ok(())
}

fn load_config(args: &Args) -> Result<AppConfig> {
    let mut config = Config::builder();
    if let Some(config_path) = &args.config {
        config = config.add_source(config::File::from(config_path.clone()));
    } else {
        config = config.add_source(config::File::with_name("config.toml").required(false));
    }
    config = config.add_source(config::Environment::with_prefix("WEBSOCKET"));
    Ok(config.build()?.try_deserialize()?)
}

async fn setup_jetstream(nats_client: &async_nats::Client) -> Result<jetstream::Context> {
    let jetstream = jetstream::new(nats_client.clone());
    let stream_config = stream::Config {
        name: "PYTH_PRICE_UPDATES".to_string(),
        subjects: vec!["pyth.price.updates".to_string()],
        max_age: std::time::Duration::from_secs(300),
        max_bytes: 1024 * 1024 * 100,
        duplicate_window: std::time::Duration::from_secs(60),
        discard: stream::DiscardPolicy::New,
        max_messages_per_subject: 100,
        ..Default::default()
    };
    jetstream.get_or_create_stream(stream_config).await?;
    Ok(jetstream)
}

async fn handle_connection(stream: TcpStream, clients: Clients) {
    let addr = stream.peer_addr().unwrap();
    let ws_stream = tokio_tungstenite::accept_async(stream).await.unwrap();
    let (ws_sender, mut ws_receiver) = ws_stream.split();

    info!(client_addr = %addr, "New WebSocket connection established");

    let (tx, mut rx) = broadcast::channel(100);
    let (outgoing_tx, mut outgoing_rx) = mpsc::channel(100);

    {
        let mut clients = clients.lock().await;
        clients.insert(addr.to_string(), (HashSet::new(), tx));
    }

    let clients_clone = clients.clone();
    let addr_clone = addr.to_string();

    let forward_task = tokio::spawn(async move {
        let mut ws_sender = ws_sender;
        while let Some(msg) = outgoing_rx.recv().await {
            if let Err(e) = ws_sender.send(msg).await {
                error!("WebSocket send error: {}", e);
                break;
            }
        }
    });

    let outgoing_tx_clone = outgoing_tx.clone();
    let broadcast_task = tokio::spawn(async move {
        while let Ok(msg) = rx.recv().await {
            if let Err(e) = outgoing_tx_clone.send(Message::Text(msg)).await {
                error!("Failed to send message to outgoing channel: {}", e);
                break;
            }
        }
    });

    while let Some(msg) = ws_receiver.next().await {
        let msg = match msg {
            Ok(msg) => msg,
            Err(e) => {
                error!("WebSocket error: {}", e);
                break;
            }
        };

        if let Message::Text(text) = msg {
            let client_msg: ClientMessage = match serde_json::from_str(&text) {
                Ok(msg) => msg,
                Err(e) => {
                    warn!("Failed to parse client message: {}", e);
                    continue;
                }
            };

            let response = match client_msg.message_type.as_str() {
                "subscribe" => handle_subscribe(&addr.to_string(), client_msg.ids, &clients).await,
                "unsubscribe" => {
                    handle_unsubscribe(&addr.to_string(), client_msg.ids, &clients).await
                }
                _ => ServerResponse {
                    message_type: "response".to_string(),
                    status: "error".to_string(),
                },
            };

            let response_json = serde_json::to_string(&response).unwrap();
            if let Err(e) = outgoing_tx.send(Message::Text(response_json)).await {
                error!("Failed to send response to outgoing channel: {}", e);
                break;
            }
        }
    }

    info!("WebSocket connection closed: {}", addr);
    clients_clone.lock().await.remove(&addr_clone);
    forward_task.abort();
    broadcast_task.abort();
}

async fn handle_subscribe(
    client_addr: &str,
    ids: Vec<String>,
    clients: &Clients,
) -> ServerResponse {
    let mut clients = clients.lock().await;
    let (subscriptions, _) = clients
        .entry(client_addr.to_string())
        .or_insert_with(|| (HashSet::new(), broadcast::channel(100).0));
    for id in ids {
        match hex_to_base58(&id) {
            Ok(base58_id) => {
                subscriptions.insert(base58_id);
            }
            Err(e) => {
                warn!("Failed to convert hex ID to base58: {}", e);
            }
        }
    }
    ServerResponse {
        message_type: "response".to_string(),
        status: "success".to_string(),
    }
}

async fn handle_unsubscribe(
    client_addr: &str,
    ids: Vec<String>,
    clients: &Clients,
) -> ServerResponse {
    let mut clients = clients.lock().await;
    if let Some((subscriptions, _)) = clients.get_mut(client_addr) {
        for id in ids {
            match hex_to_base58(&id) {
                Ok(base58_id) => {
                    subscriptions.remove(&base58_id);
                }
                Err(e) => {
                    warn!("Failed to convert hex ID to base58: {}", e);
                }
            }
        }
    }
    ServerResponse {
        message_type: "response".to_string(),
        status: "success".to_string(),
    }
}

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

async fn handle_nats_messages(jetstream: jetstream::Context, clients: Clients) {
    let stream_name = "PYTH_PRICE_UPDATES";
    let consumer_name = "websocket_server";

    let consumer_config = consumer::pull::Config {
        durable_name: Some(consumer_name.to_string()),
        ..Default::default()
    };

    let consumer = match jetstream
        .create_consumer_on_stream(consumer_config, stream_name)
        .await
    {
        Ok(consumer) => consumer,
        Err(e) => {
            error!(error = %e, stream = %stream_name, consumer = %consumer_name, "Failed to create NATS consumer");
            return;
        }
    };

    info!(stream = %stream_name, consumer = %consumer_name, "Started handling NATS messages");

    loop {
        let mut messages = consumer.messages().await.unwrap();

        while let Some(msg) = messages.next().await {
            match msg {
                Ok(msg) => {
                    let price_update: PriceUpdate = match serde_json::from_slice(&msg.payload) {
                        Ok(update) => update,
                        Err(e) => {
                            warn!(error = %e, "Failed to parse price update");
                            continue;
                        }
                    };

                    let clients = clients.lock().await;
                    for (client_addr, (subscriptions, sender)) in clients.iter() {
                        if subscriptions.contains(&price_update.price_feed.id) {
                            let update_json = serde_json::to_string(&price_update).unwrap();
                            if let Err(e) = sender.send(update_json) {
                                warn!(client_addr = %client_addr, error = %e, "Failed to send price update to client");
                            }
                        }
                    }

                    if let Err(e) = msg.ack().await {
                        warn!(error = %e, "Failed to acknowledge NATS message");
                    }
                }
                Err(e) => {
                    error!(error = %e, "Error receiving message from NATS");
                }
            }
        }
    }
}
