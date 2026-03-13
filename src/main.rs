#![allow(unused_imports)]
use tokio::net::{TcpListener};
use std::io::Result;
use std::sync::Arc;
use kafka_rs::cluster_metadata::{parse_metadata_log_file, ClusterMetadata};
use kafka_rs::handle_connection;

#[tokio::main]
async fn main() -> Result<()> {
    let cluster_metadata = Arc::new(parse_metadata_log_file("/tmp/kraft-combined-logs/__cluster_metadata-0/00000000000000000000.log"));
    let listener = TcpListener::bind(format!("{}:{}", "127.0.0.1", 9092)).await?;
    loop {
        let socket = listener.accept().await?.0;

        let cluster_metadata_clone = Arc::clone(&cluster_metadata);
        tokio::spawn(async move {
            if let Err(e) = handle_connection(socket, cluster_metadata_clone).await {
                eprintln!("connection error: {:?}", e);
            }
        });
    }
}

