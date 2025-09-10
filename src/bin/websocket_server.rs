use anyhow::{Context, Result};
use async_nats::jetstream::{self, consumer};
use async_nats::Client;
use clap::Parser;
use config::Config;
use futures::{SinkExt, StreamExt};
use http_body_util::Full;
use hyper::body::Bytes;
use hyper::server::conn::http1;
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;
use pyth_stream::utils::setup_jetstream;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::clone::Clone;
use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::panic;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, Mutex};
use tokio::time::{sleep, Duration};
use tokio_tungstenite::tungstenite::Message;
use tracing::{debug, error, info, warn};
use tracing_subscriber::{fmt, EnvFilter};

#[derive(Debug, Deserialize)]
#[serde(tag = "type")]
enum ClientMessage {
    #[serde(rename = "subscribe_price")]
    SubscribePrice { ids: Vec<String> },
    #[serde(rename = "unsubscribe_price")]
    UnsubscribePrice { ids: Vec<String> },
    #[serde(rename = "subscribe_publisher")]
    SubscribePublisher { ids: Vec<String> },
    #[serde(rename = "unsubscribe_publisher")]
    UnsubscribePublisher { ids: Vec<String> },
}

#[derive(Debug, Serialize, Deserialize)]
struct ServerResponse {
    #[serde(rename = "type")]
    message_type: String,
    status: String,
}

#[derive(Debug, Deserialize, Clone)]
struct AppConfig {
    nats: NatsConfig,
    websocket: WebSocketConfig,
    healthcheck: HealthCheckConfig,
}

#[derive(Debug, Deserialize, Clone)]
struct NatsConfig {
    url: String,
}

#[derive(Debug, Deserialize, Clone)]
struct WebSocketConfig {
    addr: String,
}

#[derive(Debug, Deserialize, Clone)]
struct HealthCheckConfig {
    addr: String,
}

#[derive(Parser, Debug, Deserialize)]
#[command(author, version, about, long_about = None)]
struct Args {
    #[arg(short, long, env = "WEBSOCKET_SERVER_CONFIG_FILE", value_name = "FILE")]
    config: Option<PathBuf>,
}
#[derive(Debug)]
struct ClientData {
    price_subscriptions: HashSet<String>,
    publisher_subscriptions: HashSet<String>,
    sender: mpsc::UnboundedSender<Message>,
}

type Clients = Arc<Mutex<HashMap<String, ClientData>>>;

// type Clients = Arc<Mutex<HashMap<String, (HashSet<String>, mpsc::UnboundedSender<Message>)>>>;

static NATS_CONNECTED: AtomicBool = AtomicBool::new(false);
static WS_LISTENER_ACTIVE: AtomicBool = AtomicBool::new(false);

#[tokio::main]
async fn main() -> Result<()> {
    fmt().with_env_filter(EnvFilter::from_default_env()).init();

    info!("Starting WebSocket server");

    let args = Args::parse();
    let config: AppConfig = load_config(&args)?;

    // Set panic hook to abort the process
    panic::set_hook(Box::new(|panic_info| {
        error!("Fatal error: {}", panic_info);
        std::process::abort();
    }));

    let clients: Clients = Arc::new(Mutex::new(HashMap::new()));

    let server = TcpListener::bind(&config.websocket.addr).await?;
    WS_LISTENER_ACTIVE.store(true, Ordering::SeqCst);
    info!("WebSocket server listening on: {}", config.websocket.addr);

    // Start the health check server
    let health_addr: SocketAddr = config.healthcheck.addr.parse()?;
    tokio::spawn(start_health_check_server(health_addr));

    let nats_config = config.nats.clone();
    let clients_clone = clients.clone();
    tokio::spawn(async move {
        loop {
            match connect_and_handle_nats(&nats_config, clients_clone.clone()).await {
                Ok(()) => {
                    error!("NATS connection closed unexpectedly. Reconnecting...");
                }
                Err(e) => {
                    error!("Error in NATS connection: {}. Reconnecting...", e);
                }
            }
            sleep(Duration::from_secs(5)).await;
        }
    });

    while let Ok((stream, _)) = server.accept().await {
        tokio::spawn(handle_connection(stream, clients.clone()));
    }

    Ok(())
}

fn load_config(args: &Args) -> Result<AppConfig> {
    let mut builder = Config::builder();
    if let Some(config_path) = &args.config {
        builder = builder.add_source(config::File::from(config_path.clone()));
    } else {
        builder = builder.add_source(config::File::with_name("config.toml").required(false));
    }
    builder = builder.add_source(config::Environment::with_prefix("PYTH").separator("__"));

    let config = builder.build()?;
    let app_config: AppConfig = config
        .try_deserialize()
        .context("Failed to deserialize config")?;

    debug!("Parsed config: {:?}", app_config);
    Ok(app_config)
}

async fn handle_connection(stream: TcpStream, clients: Clients) -> Result<()> {
    let addr = stream
        .peer_addr()
        .with_context(|| "Failed to get peer address")?;
    let ws_stream = tokio_tungstenite::accept_async(stream)
        .await
        .with_context(|| "Failed to accept WebSocket connection")?;
    let (mut ws_sender, mut ws_receiver) = ws_stream.split();

    info!(client_addr = %addr, "New WebSocket connection established");

    let (tx, mut rx) = mpsc::unbounded_channel();

    {
        let mut clients = clients.lock().await;
        clients.insert(
            addr.to_string(),
            ClientData {
                price_subscriptions: HashSet::new(),
                publisher_subscriptions: HashSet::new(),
                sender: tx,
            },
        );
    }

    let clients_clone = clients.clone();
    let addr_clone = addr.to_string();

    // Spawn a task to forward messages from the channel to the WebSocket
    let forward_task = tokio::spawn(async move {
        while let Some(msg) = rx.recv().await {
            if let Err(e) = ws_sender.send(msg).await {
                error!("WebSocket send error: {}", e);
                break;
            }
        }
    });

    while let Some(msg) = ws_receiver.next().await {
        match msg {
            Ok(msg) => {
                if let Message::Text(text) = msg {
                    info!("Received message from client {}: {}", addr, text);
                    if let Err(e) = handle_client_message(&addr.to_string(), &text, &clients).await
                    {
                        error!("Error handling client message: {}, content: {}", e, text);
                        break;
                    }
                }
            }
            Err(e) => {
                error!("WebSocket receive error: {}", e);
                break;
            }
        }
    }

    info!("WebSocket connection closed: {}", addr);
    clients_clone.lock().await.remove(&addr_clone);
    forward_task.abort();
    Ok(())
}

async fn handle_client_message(addr: &str, text: &str, clients: &Clients) -> Result<()> {
    let client_msg: ClientMessage = serde_json::from_str(text)?;

    let response = match client_msg {
        ClientMessage::SubscribePrice { ids, .. } => {
            handle_subscribe_price(addr, ids, clients).await
        }
        ClientMessage::UnsubscribePrice { ids } => {
            handle_unsubscribe_price(addr, ids, clients).await
        }
        ClientMessage::SubscribePublisher { ids } => {
            handle_subscribe_publisher(addr, ids, clients).await
        }
        ClientMessage::UnsubscribePublisher { ids } => {
            handle_unsubscribe_publisher(addr, ids, clients).await
        }
    };

    let response_json = serde_json::to_string(&response)?;
    let clients = clients.lock().await;
    if let Some(client_data) = clients.get(addr) {
        if let Err(e) = client_data.sender.send(Message::Text(response_json)) {
            error!("Channel send error: {}", e);
        }
    }
    Ok(())
}

async fn handle_subscribe_price(addr: &str, ids: Vec<String>, clients: &Clients) -> ServerResponse {
    let mut clients = clients.lock().await;
    if let Some(client_data) = clients.get_mut(addr) {
        for mut hex_id in ids {
            if !hex_id.starts_with("0x") {
                hex_id = format!("0x{}", hex_id);
            }
            client_data.price_subscriptions.insert(hex_id.clone());
            info!("Client {} subscribed to feed ID: {}", addr, hex_id);
        }
    } else {
        warn!("Client {} not found in clients map", addr);
    }
    ServerResponse {
        message_type: "response".to_string(),
        status: "success".to_string(),
    }
}

async fn handle_unsubscribe_price(
    addr: &str,
    ids: Vec<String>,
    clients: &Clients,
) -> ServerResponse {
    let mut clients = clients.lock().await;
    if let Some(client_data) = clients.get_mut(addr) {
        for id in ids {
            client_data.price_subscriptions.remove(&id);
        }
    }
    ServerResponse {
        message_type: "response".to_string(),
        status: "success".to_string(),
    }
}

async fn handle_subscribe_publisher(
    addr: &str,
    ids: Vec<String>,
    clients: &Clients,
) -> ServerResponse {
    let mut clients = clients.lock().await;
    if let Some(client_data) = clients.get_mut(addr) {
        for publisher_id in ids {
            client_data
                .publisher_subscriptions
                .insert(publisher_id.clone());
            info!("Client {} subscribed to publisher: {}", addr, publisher_id);
        }
    } else {
        warn!("Client {} not found in clients map", addr);
    }
    ServerResponse {
        message_type: "response".to_string(),
        status: "success".to_string(),
    }
}

async fn handle_unsubscribe_publisher(
    addr: &str,
    ids: Vec<String>,
    clients: &Clients,
) -> ServerResponse {
    let mut clients = clients.lock().await;
    if let Some(client_data) = clients.get_mut(addr) {
        for id in ids {
            client_data.publisher_subscriptions.remove(&id);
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
struct PublisherPriceUpdate {
    publisher: String,
    feed_id: String,
    slot: u64,
    price: String,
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
    slot: u64, // Add this field
}

async fn handle_nats_publisher_updates_messages(
    jetstream: &jetstream::Context,
    clients: &Clients,
) -> Result<()> {
    let stream_name = "PYTH_PUBLISHER_UPDATES";

    let consumer_config = consumer::pull::Config {
        deliver_policy: consumer::DeliverPolicy::All,
        ack_policy: consumer::AckPolicy::None,
        ..Default::default()
    };

    let consumer = jetstream
        .create_consumer_on_stream(consumer_config, stream_name)
        .await
        .context("Failed to create NATS consumer")?;

    info!(stream = %stream_name, "Started handling NATS publisher updates messages");

    loop {
        let mut messages = consumer
            .messages()
            .await
            .context("Failed to get messages from NATS consumer")?;

        while let Some(msg) = messages.next().await {
            match msg {
                Ok(msg) => {
                    let updates: Vec<PublisherPriceUpdate> =
                        match serde_json::from_slice(&msg.payload) {
                            Ok(u) => u,
                            Err(e) => {
                                warn!(error = %e, "Failed to parse publisher price update batch");
                                continue;
                            }
                        };
                    debug!("Parsed {} publisher updates in batch", updates.len());
                    // Build per-client payloads while holding the lock,
                    // but DO NOT send while holding it.
                    let mut to_send: Vec<(String, mpsc::UnboundedSender<Message>, String)> =
                        Vec::new();
                    {
                        let clients = clients.lock().await;

                        for (client_addr, client_data) in clients.iter() {
                            // Filter only updates the client cares about
                            let filtered: Vec<_> = updates
                                .iter()
                                .filter(|u| {
                                    client_data.publisher_subscriptions.contains(&u.publisher)
                                })
                                .map(|u| {
                                    if u.feed_id == "7jAVut34sgRj6erznsYvLYvjc9GJwXTpN88ThZSDJ65G" {
                                        info!("publisher_price_update: {:#?}", u);
                                    }
                                    json!({
                                        "publisher": u.publisher,
                                        "feed_id": u.feed_id,
                                        "slot": u.slot,
                                        "price": u.price,
                                    })
                                })
                                .collect();
                            if filtered.is_empty() {
                                continue;
                            }

                            info!(
                                "Preparing batch for client {} ({} updates, subs={:?})",
                                client_addr,
                                filtered.len(),
                                client_data.publisher_subscriptions
                            );

                            let batch_json = serde_json::to_string(&json!({
                                "type": "publisher_price_update",
                                "updates": filtered
                            }))
                            .unwrap();

                            // Clone the sender so we can drop the lock before sending
                            to_send.push((
                                client_addr.clone(),
                                client_data.sender.clone(),
                                batch_json,
                            ));
                        }
                    } // lock dropped here

                    // Now send the prepared batches
                    for (client_addr, sender, batch_json) in to_send {
                        info!(
                            "Sending {}-byte batch to client {}",
                            batch_json.len(),
                            client_addr
                        );
                        if let Err(e) = sender.send(Message::Text(batch_json)) {
                            warn!(client_addr = %client_addr, error = %e, "Failed to send publisher batch");
                        } else {
                            info!(client_addr = %client_addr, "Successfully sent publisher batch");
                        }
                    }
                }
                Err(e) => {
                    error!(error = %e, "Error receiving message from NATS");
                    return Err(e.into());
                }
            }
        }
    }
}

async fn handle_nats_price_updates_messages(
    jetstream: &jetstream::Context,
    clients: &Clients,
) -> Result<()> {
    let stream_name = "PYTH_PRICE_UPDATES";

    let consumer_config = consumer::pull::Config {
        deliver_policy: consumer::DeliverPolicy::All,
        ack_policy: consumer::AckPolicy::None,
        ..Default::default()
    };

    let consumer = jetstream
        .create_consumer_on_stream(consumer_config, stream_name)
        .await
        .context("Failed to create NATS consumer")?;

    info!(stream = %stream_name, "Started handling NATS price updates messages");

    loop {
        let mut messages = consumer
            .messages()
            .await
            .context("Failed to get messages from NATS consumer")?;

        while let Some(msg) = messages.next().await {
            match msg {
                Ok(msg) => {
                    debug!("Received NATS message");
                    let mut price_update: PriceUpdate = match serde_json::from_slice(&msg.payload) {
                        Ok(update) => update,
                        Err(e) => {
                            warn!(error = %e, "Failed to parse price update");
                            continue;
                        }
                    };

                    // Convert base58 ID to hex
                    let hex_id = match base58_to_hex(&price_update.price_feed.id) {
                        Ok(hex) => hex,
                        Err(e) => {
                            warn!(error = %e, "Failed to convert base58 ID to hex");
                            continue;
                        }
                    };
                    price_update.price_feed.id = hex_id.clone();

                    debug!(
                        "Parsed price update for feed ID: {} at slot: {}",
                        hex_id, price_update.price_feed.price.slot
                    );

                    let clients = clients.lock().await;
                    debug!("Number of connected clients: {}", clients.len());
                    for (client_addr, client_data) in clients.iter() {
                        if client_data.price_subscriptions.contains(&hex_id) {
                            debug!("Sending update to client: {}", client_addr);
                            let update_json = serde_json::to_string(&price_update).unwrap();
                            if let Err(e) = client_data.sender.send(Message::Text(update_json)) {
                                warn!(client_addr = %client_addr, error = %e, "Failed to send price update to client");
                            } else {
                                debug!(
                                    "Successfully sent update to client: {} for slot: {}",
                                    client_addr, price_update.price_feed.price.slot
                                );
                            }
                        } else {
                            debug!(
                                "Client {} not subscribed to feed ID: {}",
                                client_addr, hex_id
                            );
                        }
                    }
                }
                Err(e) => {
                    error!(error = %e, "Error receiving message from NATS");
                    return Err(e.into());
                }
            }
        }
    }
}

fn base58_to_hex(base58: &str) -> Result<String, anyhow::Error> {
    let bytes = bs58::decode(base58).into_vec()?;
    Ok(format!("0x{}", hex::encode(bytes)))
}

async fn connect_and_handle_nats(config: &NatsConfig, clients: Clients) -> Result<()> {
    NATS_CONNECTED.store(false, Ordering::SeqCst);
    let nats_client = async_nats::connect(&config.url).await?;
    let jetstream = setup_jetstream(&nats_client).await?;

    NATS_CONNECTED.store(true, Ordering::SeqCst);
    info!("Connected to NATS server");

    // handle_nats_price_updates_messages(&jetstream, &clients).await?;
    handle_nats_publisher_updates_messages(&jetstream, &clients).await?;

    NATS_CONNECTED.store(false, Ordering::SeqCst);
    Ok(())
}
async fn start_health_check_server(addr: SocketAddr) {
    let listener = TcpListener::bind(addr).await.unwrap();
    info!("Health check server listening on http://{}", addr);

    loop {
        let (stream, _) = listener.accept().await.unwrap();
        tokio::spawn(handle_health_check_connection(stream));
    }
}

async fn handle_health_check_connection(stream: TcpStream) {
    let io = TokioIo::new(stream);

    if let Err(err) = http1::Builder::new()
        .serve_connection(io, hyper::service::service_fn(health_check))
        .await
    {
        error!("Error serving connection: {:?}", err);
    }
}

async fn health_check(
    req: Request<hyper::body::Incoming>,
) -> Result<Response<Full<Bytes>>, hyper::Error> {
    if req.uri().path() != "/health" {
        return Ok(Response::builder()
            .status(hyper::StatusCode::NOT_FOUND)
            .body(Full::new(Bytes::from("Not Found")))
            .unwrap());
    }

    let nats_status = if NATS_CONNECTED.load(Ordering::SeqCst) {
        "Connected"
    } else {
        "Disconnected"
    };

    let ws_status = if WS_LISTENER_ACTIVE.load(Ordering::SeqCst) {
        "Active"
    } else {
        "Inactive"
    };

    let body = format!("NATS: {}\nWebSocket Listener: {}", nats_status, ws_status);
    let status = if nats_status == "Connected" && ws_status == "Active" {
        hyper::StatusCode::OK
    } else {
        hyper::StatusCode::SERVICE_UNAVAILABLE
    };

    let response = Response::builder()
        .status(status)
        .body(Full::new(Bytes::from(body)))
        .unwrap();

    Ok(response)
}
