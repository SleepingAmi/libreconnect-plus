use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use axum::{
    extract::{Query},
    extract::ws::{WebSocketUpgrade, WebSocket, Message},
    routing::get,
    Router,
};
use futures::{SinkExt, StreamExt};
use serde::Deserialize;
use tokio::{net::TcpListener, sync::mpsc};
use axum::serve;

#[derive(Debug, Deserialize)]
struct Params {
    id: String,
}

type Tx = mpsc::UnboundedSender<Message>;
type Clients = Arc<Mutex<HashMap<String, Tx>>>;

#[tokio::main]
async fn main() {
    let clients: Clients = Arc::new(Mutex::new(HashMap::new()));

    let app = Router::new().route(
    "/ws",
    get({
        let clients = clients.clone();
        move |query: Query<Params>, ws: WebSocketUpgrade| {
            let clients = clients.clone();
            async move {
                ws.on_upgrade(move |socket| handle_socket(socket, query.id.clone(), clients))
            }
        }
    }),
);

    println!("relayd running on ws://0.0.0.0:8080/ws");

    let listener = TcpListener::bind("0.0.0.0:8080").await.unwrap();
    serve(listener, app).await.unwrap();
}

async fn handle_socket(stream: WebSocket, id: String, clients: Clients) {
    println!("Client connected: {}", id);

    let (mut ws_tx, mut ws_rx) = stream.split();
    let (tx, mut rx) = mpsc::unbounded_channel::<Message>();

    clients.lock().unwrap().insert(id.clone(), tx);

    // Send outbound messages to the WebSocket
    let outbound = tokio::spawn(async move {
        while let Some(msg) = rx.recv().await {
            ws_tx.send(msg).await.ok();
        }
    });

    // Receive inbound messages
    while let Some(Ok(msg)) = ws_rx.next().await {
        if let Message::Text(text) = msg {
            if let Some((dst, content)) = text.split_once('|') {
                let dst = dst.trim_start_matches("TO:");
                if let Some(tx) = clients.lock().unwrap().get(dst) {
                    let _ = tx.send(Message::Text(content.into()));
                }
            }
        }
    }

    outbound.await.ok();
    clients.lock().unwrap().remove(&id);
    println!("Client disconnected: {}", id);
}
