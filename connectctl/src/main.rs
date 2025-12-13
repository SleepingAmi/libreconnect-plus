use futures::{SinkExt, StreamExt};
use tokio_tungstenite::{connect_async, tungstenite::Message};

#[tokio::main]
async fn main() {
    let url = "ws://localhost:8080/ws?id=connectctl";
    println!("connectctl connecting…");

    let (ws_stream, _) = connect_async(url).await.expect("failed to connect");
    let (mut write, mut read) = ws_stream.split();

    println!("Sending ping to connectd…");
    write.send(Message::Text("TO:connectd|ping".into())).await.unwrap();

    while let Some(Ok(msg)) = read.next().await {
        if let Message::Text(text) = msg {
            println!("connectctl received: {}", text);
            break;
        }
    }
}
