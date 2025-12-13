use futures::{SinkExt, StreamExt};
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;

#[tokio::main]
async fn main() {
    let url = "ws://localhost:8080/ws?id=connectd";
    println!("connectd connecting…");

    let (ws_stream, _) = connect_async(url).await.expect("failed to connect");
    let (mut write, mut read) = ws_stream.split();

    while let Some(Ok(msg)) = read.next().await {
        if let Message::Text(text) = msg {
            println!("connectd received: {}", text);

            if text == "ping" {
                write.send(Message::Text("TO:connectctl|pong".into()))
                    .await
                    .unwrap();
            }
        }
    }
}
