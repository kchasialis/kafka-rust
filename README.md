# Kafka Server Clone

A Kafka broker clone implemented from scratch in Rust. The server implements the Kafka wire protocol (binary, big-endian framing) and handles multiple concurrent clients via an asynchronous event loop using [Tokio](https://tokio.rs/).

## Architecture

- **Async I/O** — Each client connection runs in its own Tokio task and yields CPU when waiting for I/O to other tasks.
- **Cluster metadata** — Topic and partition metadata is parsed at startup from Kafka's internal `__cluster_metadata` log file, which uses the RecordBatch format with `TOPIC_RECORD` (type 2) and `PARTITION_RECORD` (type 3) payloads. Metadata is stored in a `HashMap` wrapped in `Arc` for safe sharing across tasks.
- **Kafka wire protocol** — A handwritten binary codec (`KafkaReader` / `KafkaWriter`) handles all serialization and deserialization, including big-endian integers, unsigned varints, zigzag-encoded varints, compact arrays, compact strings, nullable strings, and UUIDs.
- **On-disk storage** — Produce requests write RecordBatches directly to partition log files at `<log-dir>/<topic>-<partition>/00000000000000000000.log`, preserving the original CRC from the client request.

## Supported APIs

### ApiVersions (v0–v4)

| API | Key |
|-----|-----|
| ApiVersions | 18 |
| DescribeTopicPartitions | 75 |
| Fetch | 1 |
| Produce | 0 |

Returns the list of supported APIs and their supported version ranges. Returns error code `35` (`UNSUPPORTED_VERSION`) for unsupported API versions.

### DescribeTopicPartitions (v0)

Client sends a list of topic names. For each topic the broker looks it up in the cluster metadata and returns:

- Topic ID (UUID), partition layout, leader ID, leader epoch, replica nodes, ISR nodes — on success (error code `0`)
- Error code `3` (`UNKNOWN_TOPIC_OR_PARTITION`) if the topic does not exist

### Fetch (v16)

Client requests records from a set of topic/partition pairs identified by topic UUID. The broker reads the raw RecordBatch bytes directly from the partition log file on disk and returns them. Returns error code `100` (`UNKNOWN_TOPIC_ID`) if the topic UUID is not found in cluster metadata.

### Produce (v11)

Client sends one or more RecordBatches targeting specific topic/partition pairs. The broker:

1. Validates that the topic exists in cluster metadata
2. Validates that the requested partition exists within that topic
3. Writes each RecordBatch to the appropriate partition log file on disk
4. Returns error code `0` (`NO_ERROR`) on success, or error code `3` (`UNKNOWN_TOPIC_OR_PARTITION`) for invalid topics or partitions

Supports producing to multiple topics and multiple partitions in a single request, with independent validation and persistence per partition.

## Key Implementation Details

- **RecordBatch format** — The on-disk format follows the Kafka RecordBatch specification: `baseOffset`, `batchLength`, `partitionLeaderEpoch`, magic byte (`2`), CRC32C, `attributes`, `lastOffsetDelta`, timestamps, producer metadata, and a records array. CRC is preserved verbatim from the client request rather than recomputed.
- **Record encoding** — Individual records use zigzag-encoded varints for `timestampDelta`, `offsetDelta`, key length, and value length, consistent with the Kafka wire format spec.
- **Compact arrays** — Most arrays in the protocol use a compact encoding where the length is stored as `N+1` (so `0` means null/empty and `N` means `N-1` elements). Record batch arrays inside Produce requests are an exception — they are bounded by a byte-size prefix rather than an element count.
- **Request headers** — `ApiVersions` uses request header v1 (no client ID). All other APIs use request header v2 (includes client ID and tag buffer).
- **Response headers** — `ApiVersions` uses response header v0 (correlation ID only). All other APIs use response header v1 (correlation ID + tag buffer).

## Build & Run

```bash
git clone https://github.com/kchasialis/kafka-rust.git
cd kafka-rust
cargo build --release

# Start the broker (reads cluster metadata from the default KRaft log location)
./target/release/kafka-rust
```

The broker listens on `127.0.0.1:9092` by default. It expects Kafka's KRaft metadata log at:

```
/tmp/kraft-combined-logs/__cluster_metadata-0/00000000000000000000.log
```

## License

MIT