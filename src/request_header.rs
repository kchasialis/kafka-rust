use std::io::Write;
use std::sync::Arc;
use crate::cluster_metadata::{ClusterMetadata, PartitionMetadata};
use crate::codec::{KafkaReader, KafkaWriter, CodecError};
use crate::request_header::ApiKeyId::*;

type Result<T> = std::result::Result<T, CodecError>;

#[derive(Clone, Debug)]
pub enum ApiKeyId {
    ApiVersions,
    DescribeTopicPartitions,
    Fetch,
    Produce
}

impl ApiKeyId {
    fn api_key_id(&self) -> i16 {
        match self {
            ApiVersions => 18,
            DescribeTopicPartitions => 75,
            Fetch => 1,
            Produce => 0
        }
    }
}

impl TryFrom<i16> for ApiKeyId {
    type Error = CodecError;
    fn try_from(value: i16) -> Result<Self> {
        match value {
            18 => Ok(ApiVersions),
            75 => Ok(DescribeTopicPartitions),
            1 => Ok(Fetch),
            0 => Ok(Produce),
            _  => Err(CodecError::InvalidData),
        }
    }
}

pub struct RequestHeaderV1 {
    pub api_key: ApiKeyId,
    pub api_version: i16,
    pub correlation_id: i32,
}

pub struct RequestHeaderV2 {
    request_header_v1: RequestHeaderV1,
    client_id: String
}

pub enum RequestHeader {
    V1(RequestHeaderV1),
    V2(RequestHeaderV2),
}

impl RequestHeader {
    pub fn get_api_key(&self) -> ApiKeyId {
        match self {
            RequestHeader::V1(hdr) => {
                hdr.api_key.clone()
            }
            RequestHeader::V2(hdr) => {
                hdr.request_header_v1.api_key.clone()
            }
        }
    }

    pub fn get_api_version(&self) -> i16 {
        match self {
            RequestHeader::V1(hdr) => {
                hdr.api_version
            }
            RequestHeader::V2(hdr) => {
                hdr.request_header_v1.api_version
            }
        }
    }

    pub fn get_correlation_id(&self) -> i32 {
        match self {
            RequestHeader::V1(hdr) => {
                hdr.correlation_id
            }
            RequestHeader::V2(hdr) => {
                hdr.request_header_v1.correlation_id
            }
        }
    }

    pub fn get_client_id(&self) -> String {
        match self {
            RequestHeader::V1(_) => {
                panic!("client id does not exist in this header format")
            }
            RequestHeader::V2(hdr) => {
                hdr.client_id.clone()
            }
        }
    }
}

pub enum ResponseHeader {
    V0 { correlation_id: i32 },
    V1 { correlation_id: i32 },
}

impl ResponseHeader {
    pub fn encode(&self, writer: &mut KafkaWriter) {
        match self {
            ResponseHeader::V0 { correlation_id } => {
                writer.write_i32(*correlation_id);
            }
            ResponseHeader::V1 { correlation_id } => {
                writer.write_i32(*correlation_id);
                writer.write_u8(0x00);
            }
        }
    }
}

pub struct ApiVersionsRequestBody {}

pub struct DescribeTopicPartitionsRequestBody {
    topics: Vec<String>
}

pub struct FetchPartition {
    pub partition_index: i32,
}

pub struct FetchTopic {
    pub topic_id: [u8; 16],
    pub partitions: Vec<i32>,
}

pub struct FetchRequestBody {
    pub topics: Vec<FetchTopic>,
}

pub struct ProduceRecord {
    pub attributes: u8,
    pub timestamp_delta: i64,
    pub offset_delta: i64,
    pub key: Option<Vec<u8>>,
    pub value: Option<Vec<u8>>,
}

impl ProduceRecord {
    pub fn encode(&self) -> Vec<u8> {
        let mut body = KafkaWriter::new();
        body.write_u8(self.attributes);
        body.write_zigzag_varint(self.timestamp_delta);
        body.write_zigzag_varint(self.offset_delta);

        body.write_nullable_bytes(&self.key);
        body.write_nullable_bytes(&self.value);

        body.write_zigzag_varint(0);
        let body_bytes = body.finish();

        let mut w = KafkaWriter::new();
        w.write_zigzag_varint(body_bytes.len() as i64);
        w.write_bytes(&body_bytes);

        w.finish()
    }
}

pub struct ProduceRecordBatch {
    pub base_offset: i64,
    pub crc: u32,
    pub partition_leader_epoch: i32,
    pub attributes: i16,
    pub last_offset_delta: i32,
    pub base_timestamp: i64,
    pub max_timestamp: i64,
    pub producer_id: i64,
    pub producer_epoch: i16,
    pub base_sequence: i32,
    pub records: Vec<ProduceRecord>,
}

impl ProduceRecordBatch {
    pub fn encode(&self) -> Vec<u8> {
        let mut records_bytes = Vec::new();
        for record in &self.records {
            records_bytes.extend(record.encode());
        }

        let mut post_crc = KafkaWriter::new();
        post_crc.write_i16(self.attributes);
        post_crc.write_i32(self.last_offset_delta);
        post_crc.write_i64(self.base_timestamp);
        post_crc.write_i64(self.max_timestamp);
        post_crc.write_i64(self.producer_id);
        post_crc.write_i16(self.producer_epoch);
        post_crc.write_i32(self.base_sequence);
        post_crc.write_i32(self.records.len() as i32);
        post_crc.write_bytes(&records_bytes);
        let post_crc_bytes = post_crc.finish();

        let batch_length = (4 + 1 + 4 + post_crc_bytes.len()) as i32;

        let mut w = KafkaWriter::new();
        w.write_i64(self.base_offset);
        w.write_i32(batch_length);
        w.write_i32(self.partition_leader_epoch);
        w.write_u8(2);
        w.write_u32(self.crc);
        w.write_bytes(&post_crc_bytes);

        w.finish()
    }
}

pub struct ProducePartition {
    pub partition_index: i32,
    pub record_batches: Vec<ProduceRecordBatch>,
}

pub struct ProduceTopic {
    pub topic_name: String,
    pub partitions: Vec<ProducePartition>,
}

pub struct ProduceRequestBody {
    pub transactional_id: Option<String>,
    pub required_acks: i16,
    pub timeout: i32,
    pub topics: Vec<ProduceTopic>,
}

pub enum RequestBody {
    ApiVersions(ApiVersionsRequestBody),
    DescribeTopicPartitions(DescribeTopicPartitionsRequestBody),
    Fetch(FetchRequestBody),
    Produce(ProduceRequestBody)
}

pub struct Request {
    pub header: RequestHeader,
    pub body: RequestBody
}

struct ApiKey {
    api_key: ApiKeyId,
    min_version: i16,
    max_version: i16,
}

pub struct ApiVersionsResponseBody {
    error_code: i16,
    api_keys: Vec<ApiKey>,
    throttle_time_ms: i32
}

impl ApiVersionsResponseBody {
    pub fn from(request: &Request) -> Self {
        let mut error_code: i16 = 0;

        let api_version = match request.header {
            RequestHeader::V1(ref hdr) => hdr.api_version,
            RequestHeader::V2(ref hdr) => hdr.request_header_v1.api_version
        };

        if api_version < 0 || api_version > 4 {
            error_code = 35;
        }

        let mut api_keys = Vec::new();
        api_keys.push(ApiKey {
            api_key: ApiVersions,
            min_version: 0,
            max_version: 4
        });
        api_keys.push(ApiKey {
            api_key: DescribeTopicPartitions,
            min_version: 0,
            max_version: 0
        });
        api_keys.push(ApiKey {
            api_key: Fetch,
            min_version: 0,
            max_version: 16
        });
        api_keys.push(ApiKey {
            api_key: Produce,
            min_version: 0,
            max_version: 11
        });

        Self {
            error_code,
            api_keys,
            throttle_time_ms: 0
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut w = KafkaWriter::new();
        w.write_i16(self.error_code);
        w.write_u8(self.api_keys.len() as u8 + 1);
        for api_key in &self.api_keys {
            w.write_i16(api_key.api_key.api_key_id());
            w.write_i16(api_key.min_version);
            w.write_i16(api_key.max_version);
            w.write_u8(0x00);
        }
        w.write_i32(self.throttle_time_ms);
        w.write_u8(0x00);
        w.finish()
    }
}

pub struct PartitionResponse {
    error_code: i16,
    partition_index: i32,
    leader_id: i32,
    leader_epoch: i32,
    replica_nodes: Vec<i32>,
    isr_nodes: Vec<i32>,
    eligible_leader_replicas: Vec<i32>,
    last_known_elr: Vec<i32>,
    offline_replicas: Vec<i32>,
}

impl From<&PartitionMetadata> for PartitionResponse {
    fn from(p: &PartitionMetadata) -> Self {
        PartitionResponse {
            error_code: 0,
            partition_index: p.partition_index,
            leader_id: p.leader_id,
            leader_epoch: p.leader_epoch,
            replica_nodes: p.replica_nodes.clone(),
            isr_nodes: p.isr_nodes.clone(),
            eligible_leader_replicas: Vec::new(),
            last_known_elr: Vec::new(),
            offline_replicas: Vec::new(),
        }
    }
}

impl PartitionResponse {
    pub fn encode(&self) -> Vec<u8> {
        let mut w = KafkaWriter::new();
        w.write_i16(self.error_code);
        w.write_i32(self.partition_index);
        w.write_i32(self.leader_id);
        w.write_i32(self.leader_epoch);
        w.write_u8(self.replica_nodes.len() as u8 + 1);
        for id in &self.replica_nodes { w.write_i32(*id); }
        w.write_u8(self.isr_nodes.len() as u8 + 1);
        for id in &self.isr_nodes { w.write_i32(*id); }
        w.write_u8(self.eligible_leader_replicas.len() as u8 + 1);
        for id in &self.eligible_leader_replicas { w.write_i32(*id); }
        w.write_u8(self.last_known_elr.len() as u8 + 1);
        for id in &self.last_known_elr { w.write_i32(*id); }
        w.write_u8(self.offline_replicas.len() as u8 + 1);
        for id in &self.offline_replicas { w.write_i32(*id); }
        w.write_u8(0x00);
        w.finish()
    }
}

pub struct TopicResponse {
    error_code: i16,
    name: String,
    topic_id: [u8; 16],
    is_internal: bool,
    partitions: Vec<PartitionResponse>,
    topic_authorized_operations: i32,
}

impl TopicResponse {
    pub fn encode(&self) -> Vec<u8> {
        let mut w = KafkaWriter::new();
        w.write_i16(self.error_code);
        w.write_compact_string(self.name.clone());
        w.write_bytes(&self.topic_id);
        w.write_u8(self.is_internal as u8);
        w.write_u8(self.partitions.len() as u8 + 1);
        for partition in &self.partitions {
            w.write_bytes(&partition.encode());
        }
        w.write_i32(self.topic_authorized_operations);
        w.write_u8(0x00);
        w.finish()
    }
}

pub struct DescribeTopicPartitionsResponseBody {
    throttle_time_ms: i32,
    topics: Vec<TopicResponse>
}

impl DescribeTopicPartitionsResponseBody {
    pub fn from(request: &Request, cluster_metadata: Arc<ClusterMetadata>) -> Self {
        let mut topics_response = Vec::new();
        match request.body {
            RequestBody::DescribeTopicPartitions(ref body) => {
                for topic in body.topics.iter() {
                    let topic_response = if let Some(topic_id) = cluster_metadata.topics_name_id.get(topic) {
                        let topic_metadata = cluster_metadata.topics.get(topic_id).unwrap();
                        let partitions = topic_metadata.partitions.iter().map(PartitionResponse::from).collect();
                        TopicResponse {
                            error_code: 0,
                            name: topic.clone(),
                            topic_id: *topic_id,
                            is_internal: false,
                            partitions,
                            topic_authorized_operations: 0
                        }
                    } else {
                        TopicResponse {
                            error_code: 3,
                            name: topic.clone(),
                            topic_id: [0; 16],
                            is_internal: false,
                            partitions: Vec::new(),
                            topic_authorized_operations: 0
                        }
                    };
                    topics_response.push(topic_response);
                }
            },
            _ => panic!("Unreachable code")
        }

        topics_response.sort_by(|topic1, topic2| topic1.name.cmp(&topic2.name));

        Self {
            throttle_time_ms: 0,
            topics: topics_response,
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut w = KafkaWriter::new();
        w.write_i32(self.throttle_time_ms);
        w.write_u8(self.topics.len() as u8 + 1);
        for topic in &self.topics {
            w.write_bytes(&topic.encode());
        }
        w.write_u8(0xFF);
        w.write_u8(0x00);
        w.finish()
    }
}

pub struct FetchPartitionResponse {
    partition_index: i32,
    error_code: i16,
    high_watermark: i64,
    last_stable_offset: i64,
    log_start_offset: i64,
    preferred_read_replica: i32,
    records: Vec<u8>,
}

impl FetchPartitionResponse {
    pub fn encode(&self) -> Vec<u8> {
        let mut w = KafkaWriter::new();
        w.write_i32(self.partition_index);
        w.write_i16(self.error_code);
        w.write_i64(self.high_watermark);
        w.write_i64(self.last_stable_offset);
        w.write_i64(self.log_start_offset);
        w.write_u8(0x01);
        w.write_i32(self.preferred_read_replica);
        w.write_compact_bytes(&self.records);
        w.write_u8(0x00);
        w.finish()
    }
}

pub struct FetchTopicResponse {
    topic_id: [u8; 16],
    partitions: Vec<FetchPartitionResponse>,
}

impl FetchTopicResponse {
    pub fn encode(&self) -> Vec<u8> {
        let mut w = KafkaWriter::new();
        w.write_bytes(&self.topic_id);
        w.write_u8(self.partitions.len() as u8 + 1);
        for partition in &self.partitions {
            w.write_bytes(&partition.encode());
        }
        w.write_u8(0x00);
        w.finish()
    }
}

pub struct FetchResponseBody {
    throttle_time_ms: i32,
    error_code: i16,
    session_id: i32,
    responses: Vec<FetchTopicResponse>,
}

impl FetchResponseBody {
    pub fn from(request: &Request, cluster_metadata: Arc<ClusterMetadata>) -> Self {
        let mut responses = Vec::new();
        match request.body {
            RequestBody::Fetch(ref body) => {
                for topic in &body.topics {
                    let topic_exists = cluster_metadata.topics.contains_key(&topic.topic_id);

                    let partitions = topic.partitions.iter().map(|p| {
                        let (error_code, records) = if topic_exists {
                            let topic_name = &cluster_metadata.topics[&topic.topic_id].name;
                            let path = format!("/tmp/kraft-combined-logs/{}-{}/00000000000000000000.log", topic_name, p);
                            let records = std::fs::read(&path).unwrap_or_default();
                            (0, records)
                        } else {
                            (100, Vec::new())
                        };

                        FetchPartitionResponse {
                            partition_index: *p,
                            error_code,
                            high_watermark: 0,
                            last_stable_offset: 0,
                            log_start_offset: 0,
                            preferred_read_replica: -1,
                            records: records.clone()
                        }
                    }).collect();

                    responses.push(FetchTopicResponse { topic_id: topic.topic_id, partitions });
                }
            }
            _ => panic!("Should be unreachable")
        }

        Self { throttle_time_ms: 0, error_code: 0, session_id: 0, responses }
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut w = KafkaWriter::new();
        w.write_i32(self.throttle_time_ms);
        w.write_i16(self.error_code);
        w.write_i32(self.session_id);
        w.write_u8((self.responses.len() + 1) as u8);
        for topic in &self.responses {
            w.write_bytes(&topic.encode());
        }
        w.write_u8(0x00);
        w.finish()
    }
}

pub struct ProduceRecordError {
    pub batch_index: i32,
}

pub struct ProducePartitionResponse {
    pub partition_index: i32,
    pub error_code: i16,
    pub base_offset: i64,
    pub log_append_time: i64,
    pub log_start_offset: i64,
    pub record_errors: Vec<ProduceRecordError>,
    pub error_message: Option<String>
}

pub struct ProduceTopicResponse {
    pub topic_name: String,
    pub partitions: Vec<ProducePartitionResponse>,
}

pub struct ProduceResponseBody {
    pub throttle_time_ms: i32,
    pub topics: Vec<ProduceTopicResponse>,
}

impl ProduceResponseBody {
    pub fn from(request: &Request, cluster_metadata: Arc<ClusterMetadata>) -> Self {
        match &request.body {
            RequestBody::Produce(body) => {
                let topics = body.topics.iter().map(|topic| {
                    let partitions = if let Some(topic_id) = cluster_metadata.topics_name_id.get(&topic.topic_name) {
                        let topic_metadata = &cluster_metadata.topics[topic_id];

                        topic.partitions.iter().map(|partition| {
                            let partition_exists = topic_metadata.partitions.iter()
                                .any(|p| p.partition_index == partition.partition_index);

                            if partition_exists {
                                let path = format!("/tmp/kraft-combined-logs/{}-{}/00000000000000000000.log",
                                                   topic.topic_name, partition.partition_index);
                                for batch in &partition.record_batches {
                                    let bytes = batch.encode();

                                    match std::fs::OpenOptions::new()
                                        .create(true)
                                        .append(true)
                                        .open(&path) {
                                        Ok(mut file) => {
                                            file.write_all(&bytes).unwrap();
                                            file.flush().unwrap();
                                        }
                                        Err(e) => eprintln!("[DEBUG]: File open error: {}", e),
                                    }
                                }

                                ProducePartitionResponse {
                                    partition_index: partition.partition_index,
                                    error_code: 0,
                                    base_offset: 0,
                                    log_append_time: -1,
                                    log_start_offset: 0,
                                    record_errors: Vec::new(),
                                    error_message: None,
                                }
                            } else {
                                ProducePartitionResponse {
                                    partition_index: partition.partition_index,
                                    error_code: 3,
                                    base_offset: -1,
                                    log_append_time: -1,
                                    log_start_offset: -1,
                                    record_errors: Vec::new(),
                                    error_message: None,
                                }
                            }
                        }).collect()
                    } else {
                        topic.partitions.iter().map(|partition| {
                            ProducePartitionResponse {
                                partition_index: partition.partition_index,
                                error_code: 3,
                                base_offset: -1,
                                log_append_time: -1,
                                log_start_offset: -1,
                                record_errors: Vec::new(),
                                error_message: None
                            }
                        }).collect()
                    };

                    ProduceTopicResponse {
                        topic_name: topic.topic_name.clone(),
                        partitions,
                    }
                }).collect();

                Self {
                    topics,
                    throttle_time_ms: 0,
                }
            }
            _ => panic!("Should be unreachable"),
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut writer = KafkaWriter::new();

        writer.write_u8(self.topics.len() as u8 + 1);
        for topic in &self.topics {
            writer.write_compact_string(topic.topic_name.clone());

            writer.write_u8(topic.partitions.len() as u8 + 1);
            for p in &topic.partitions {
                writer.write_i32(p.partition_index);
                writer.write_i16(p.error_code);
                writer.write_i64(p.base_offset);
                writer.write_i64(p.log_append_time);
                writer.write_i64(p.log_start_offset);

                writer.write_u8(p.record_errors.len() as u8 + 1);
                for e in &p.record_errors {
                    writer.write_i32(e.batch_index);
                }

                writer.write_compact_nullable_string(p.error_message.clone());
                writer.write_u8(0x00);
            }

            writer.write_u8(0x00);
        }

        writer.write_i32(self.throttle_time_ms);
        writer.write_u8(0x00);

        writer.finish()
    }
}

pub enum ResponseBody {
    ApiVersions(ApiVersionsResponseBody),
    DescribeTopicPartitions(DescribeTopicPartitionsResponseBody),
    Fetch(FetchResponseBody),
    Produce(ProduceResponseBody)
}

pub struct Response {
    pub header: ResponseHeader,
    pub body: ResponseBody
}

impl RequestHeader {
    pub fn decode(reader: &mut KafkaReader) -> Result<Self> {
        let api_key = reader.read_i16()?.try_into()?;
        let api_version = reader.read_i16()?;
        let correlation_id = reader.read_i32()?;

        let req_hdr = match api_key {
            ApiVersions => {
                RequestHeader::V1(RequestHeaderV1 { api_key, api_version, correlation_id })
            }
            DescribeTopicPartitions | Fetch | Produce => {
                let client_id = reader.read_string()?;
                let _tag_buf = reader.read_u8()?;
                RequestHeader::V2(RequestHeaderV2 {
                    request_header_v1: RequestHeaderV1 { api_key, api_version, correlation_id },
                    client_id
                })
            }
        };

        Ok(req_hdr)
    }
}

impl Request {
    pub fn decode(reader: &mut KafkaReader) -> Result<Self> {
        let header = RequestHeader::decode(reader)?;

        let body = match header.get_api_key() {
            ApiVersions => {
                RequestBody::ApiVersions(ApiVersionsRequestBody{})
            }
            DescribeTopicPartitions => {
                let topics = reader.read_compact_array(|r| {
                    let topic = r.read_compact_string()?;
                    let _tag_buf = r.read_u8()?;
                    Ok(topic)
                })?;
                RequestBody::DescribeTopicPartitions(DescribeTopicPartitionsRequestBody { topics })
            },
            Fetch => {
                let _max_wait_ms    = reader.read_i32()?;
                let _min_bytes      = reader.read_i32()?;
                let _max_bytes      = reader.read_i32()?;
                let _isolation_level = reader.read_u8()?;
                let _session_id     = reader.read_i32()?;
                let _session_epoch  = reader.read_i32()?;

                let topics = reader.read_compact_array(|r| {
                    let topic_id = r.read_uuid()?;
                    let partitions = r.read_compact_array(|r| {
                        let partition        = r.read_i32()?;
                        let _current_epoch   = r.read_i32()?;
                        let _fetch_offset    = r.read_i64()?;
                        let _last_fetched_epoch = r.read_i32()?;
                        let _log_start_offset = r.read_i64()?;
                        let _max_bytes       = r.read_i32()?;
                        let _tagged_fields   = r.read_varint()?;
                        Ok(partition)
                    })?;
                    let _tagged_fields = r.read_varint()?;
                    Ok(FetchTopic { topic_id, partitions })
                })?;

                RequestBody::Fetch(FetchRequestBody { topics })
            },
            Produce => {
                let transactional_id = reader.read_compact_nullable_string()?;
                let required_acks    = reader.read_i16()?;
                let timeout          = reader.read_i32()?;

                let topics = reader.read_compact_array(|r| {
                    let topic_name = r.read_compact_string()?;

                    let partitions = r.read_compact_array(|r| {
                        let partition_index    = r.read_i32()?;
                        let record_batch_size  = r.read_varint()? as usize - 1;
                        let end_pos            = r.pos() + record_batch_size;

                        let mut record_batches = Vec::new();
                        while r.pos() < end_pos {
                            let base_offset            = r.read_i64()?;
                            let _batch_size            = r.read_i32()?;
                            let partition_leader_epoch = r.read_i32()?;
                            let _magic_byte            = r.read_u8()?;
                            let crc         = r.read_u32()?;
                            let attributes             = r.read_i16()?;
                            let last_offset_delta      = r.read_i32()?;
                            let base_timestamp         = r.read_i64()?;
                            let max_timestamp          = r.read_i64()?;
                            let producer_id            = r.read_i64()?;
                            let producer_epoch         = r.read_i16()?;
                            let base_sequence          = r.read_i32()?;

                            let records_count = r.read_i32()?;
                            let mut records = Vec::new();
                            for _ in 0..records_count {
                                let _record_size    = r.read_varint()?;
                                let attributes      = r.read_u8()?;
                                let timestamp_delta = r.read_varint()?;
                                let offset_delta    = r.read_varint()?;

                                let key_length = r.read_varint()?;
                                let key = if key_length < 0 || key_length == 1 {
                                    None
                                } else {
                                    let mut buf = vec![0u8; key_length as usize];
                                    for b in buf.iter_mut() { *b = r.read_u8()?; }
                                    Some(buf)
                                };

                                let value_length = r.read_zigzag_varint()?;
                                let value = if value_length <= 0 {
                                    None
                                } else {
                                    let mut buf = vec![0u8; value_length as usize];
                                    for b in buf.iter_mut() { *b = r.read_u8()?; }
                                    Some(buf)
                                };

                                let _headers_count = r.read_varint()?;
                                records.push(ProduceRecord { attributes, timestamp_delta, offset_delta, key, value });
                            }

                            record_batches.push(ProduceRecordBatch {
                                base_offset,
                                crc,
                                partition_leader_epoch,
                                attributes,
                                last_offset_delta,
                                base_timestamp,
                                max_timestamp,
                                producer_id,
                                producer_epoch,
                                base_sequence,
                                records,
                            });
                        }

                        let _tag_buf = r.read_varint()?;
                        Ok(ProducePartition { partition_index, record_batches })
                    })?;

                    let _tag_buf = r.read_varint()?;

                    Ok(ProduceTopic { topic_name, partitions })
                })?;

                let _tag_buf = reader.read_varint()?;

                RequestBody::Produce(ProduceRequestBody {
                    transactional_id,
                    required_acks,
                    timeout,
                    topics,
                })
            }
        };

        Ok(Request {
            header,
            body
        })
    }
}
impl Response {
    pub fn new(request: &Request, cluster_metadata: Arc<ClusterMetadata>) -> Self {
        let body = match request.header.get_api_key() {
            ApiVersions => {
                ResponseBody::ApiVersions(ApiVersionsResponseBody::from(request))
            },
            DescribeTopicPartitions => {
                ResponseBody::DescribeTopicPartitions(DescribeTopicPartitionsResponseBody::from(request, cluster_metadata))
            },
            Fetch => {
                ResponseBody::Fetch(FetchResponseBody::from(request, cluster_metadata))
            }
            Produce => {
                ResponseBody::Produce(ProduceResponseBody::from(request, cluster_metadata))
            }
        };

        let header = match request.header.get_api_key() {
            ApiVersions => ResponseHeader::V0 { correlation_id: request.header.get_correlation_id() },
            DescribeTopicPartitions | Fetch | Produce => ResponseHeader::V1 { correlation_id: request.header.get_correlation_id() },
        };

        Response {
            header,
            body
        }
    }

    pub fn encode(&self, writer: &mut KafkaWriter) {
        let body_bytes = match self.body {
            ResponseBody::ApiVersions(ref body) => {
                body.encode()
            },
            ResponseBody::DescribeTopicPartitions(ref body) => {
                body.encode()
            }
            ResponseBody::Fetch(ref body) => {
                body.encode()
            },
            ResponseBody::Produce(ref body) => {
                body.encode()
            }
        };

        let header_bytes = {
            let mut w = KafkaWriter::new();
            self.header.encode(&mut w);
            w.finish()
        };

        let payload_size = (header_bytes.len() + body_bytes.len()) as i32;
        writer.write_i32(payload_size);
        writer.write_bytes(&header_bytes);
        writer.write_bytes(&body_bytes);
    }
}
