use std::collections::HashMap;
use std::fs::File;
use std::io::Read;
use crate::codec::KafkaReader;

pub struct PartitionMetadata {
    pub partition_index: i32,
    pub leader_id: i32,
    pub leader_epoch: i32,
    pub replica_nodes: Vec<i32>,
    pub isr_nodes: Vec<i32>,
}

pub struct TopicMetadata {
    pub name: String,
    pub is_internal: bool,
    pub partitions: Vec<PartitionMetadata>,
}

pub struct ClusterMetadata {
    pub topics: HashMap<[u8; 16], TopicMetadata>,
    pub topics_name_id: HashMap<String, [u8; 16]>
}

const TOPIC_RECORD_TYPE: u8 = 2;
const PARTITION_RECORD_TYPE: u8 = 3;
const FEATURE_LEVEL_RECORD_TYPE: u8 = 12;

pub fn parse_metadata_log_file(fname: &str) -> ClusterMetadata {
    let mut file = match File::open(fname) {
        Ok(f) => f,
        Err(_) => return ClusterMetadata { topics: HashMap::new(), topics_name_id: HashMap::new() },
    };
    let mut buf = Vec::new();
    file.read_to_end(&mut buf).unwrap();

    let mut topics = HashMap::new();
    let mut topics_name_id = HashMap::new();

    let mut pos = 0;
    while pos < buf.len() {
        let mut reader = KafkaReader::new(&buf[pos..]);

        let _base_offset        = reader.read_i64().unwrap();
        let batch_length        = reader.read_i32().unwrap() as usize;
        let _partition_leader_epoch = reader.read_i32().unwrap();
        let _magic_byte         = reader.read_u8().unwrap();
        let _crc                = reader.read_i32().unwrap();
        let _attributes         = reader.read_i16().unwrap();
        let _last_offset_delta  = reader.read_i32().unwrap();
        let _base_timestamp     = reader.read_i64().unwrap();
        let _max_timestamp      = reader.read_i64().unwrap();
        let _producer_id        = reader.read_i64().unwrap();
        let _producer_epoch     = reader.read_i16().unwrap();
        let _base_sequence      = reader.read_i32().unwrap();
        let records_length      = reader.read_i32().unwrap();

        for _ in 0..records_length {
            let _length          = reader.read_varint().unwrap();
            let _attributes      = reader.read_u8().unwrap();
            let _timestamp_delta = reader.read_varint().unwrap();
            let _offset_delta    = reader.read_varint().unwrap();

            let key_length = reader.read_varint().unwrap();
            if key_length != 1 {
                for _ in 0..key_length { reader.read_u8().unwrap(); }
            }
            let _value_length = reader.read_varint().unwrap();

            let _frame_version = reader.read_u8().unwrap();
            let record_type    = reader.read_u8().unwrap();
            let _version       = reader.read_u8().unwrap();

            match record_type {
                TOPIC_RECORD_TYPE => {
                    let name_len = reader.read_varint().unwrap() as usize - 1;
                    let name = reader.read_string_of_length(name_len).unwrap();
                    let topic_id = reader.read_uuid().unwrap();
                    let _tagged_fields = reader.read_varint().unwrap();

                    topics.insert(topic_id, TopicMetadata {
                        name: name.clone(),
                        is_internal: false,
                        partitions: Vec::new(),
                    });
                    topics_name_id.insert(name.clone(), topic_id);
                }
                PARTITION_RECORD_TYPE => {
                    let partition_index  = reader.read_i32().unwrap();
                    let topic_id         = reader.read_uuid().unwrap();
                    let replica_nodes    = reader.read_compact_array(KafkaReader::read_i32).unwrap();
                    let isr_nodes        = reader.read_compact_array(KafkaReader::read_i32).unwrap();
                    let _removing        = reader.read_compact_array(KafkaReader::read_i32).unwrap();
                    let _adding          = reader.read_compact_array(KafkaReader::read_i32).unwrap();
                    let leader_id        = reader.read_i32().unwrap();
                    let leader_epoch     = reader.read_i32().unwrap();
                    let _partition_epoch = reader.read_i32().unwrap();
                    let _directories     = reader.read_compact_array(KafkaReader::read_uuid);
                    let _tagged_fields   = reader.read_varint().unwrap();

                    if let Some(topic) = topics.get_mut(&topic_id) {
                        topic.partitions.push(PartitionMetadata {
                            partition_index,
                            leader_id,
                            leader_epoch,
                            replica_nodes,
                            isr_nodes,
                        });
                    }
                }
                FEATURE_LEVEL_RECORD_TYPE => {
                    let name_len = reader.read_varint().unwrap() as usize - 1;
                    reader.read_string_of_length(name_len).unwrap();
                    let _feature_level = reader.read_i16().unwrap();
                    let _tagged_fields = reader.read_varint().unwrap();
                }
                _ => {}
            }

            let _headers_count = reader.read_varint().unwrap();
        }

        pos += 8 + 4 + batch_length;
    }

    ClusterMetadata { topics, topics_name_id }
}
