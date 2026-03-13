pub mod codec;
pub mod request_header;
pub mod cluster_metadata;

use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpStream};
use crate::cluster_metadata::ClusterMetadata;
use crate::codec::{KafkaReader, KafkaWriter};
use crate::request_header::{Request, Response};

pub async fn handle_connection(mut stream: TcpStream, cluster_metadata: Arc<ClusterMetadata>) -> std::io::Result<()> {
    loop {
        let mut size_buf = [0u8; 4];
        stream.read_exact(&mut size_buf).await?;
        let msg_size = i32::from_be_bytes(size_buf) as usize;

        let mut msg_buf = vec![0u8; msg_size];
        stream.read_exact(&mut msg_buf).await?;

        let mut reader = KafkaReader::new(&msg_buf);
        let request = Request::decode(&mut reader)?;

        let mut writer = KafkaWriter::new();
        let response = Response::new(&request, cluster_metadata.clone());

        response.encode(&mut writer);

        stream.write_all(&writer.finish()).await?;
    }
}