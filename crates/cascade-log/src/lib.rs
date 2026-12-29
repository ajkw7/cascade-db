//! A partitioned, append-only log on local disk, with durable offsets for consumer groups.
//!
//! ```text
//! <log>/log.json                      partitions, segment size and identity; only the format
//!                                     version changes, with the first batch of a producer
//! <log>/writer.lock                   held by the one process that may write
//! <log>/p-0000/<base offset>.log      segments: batches of records, one after the other
//! <log>/p-0000/committed              end of the records that readers may see
//! <log>/p-0000/producers.json         persisted idempotent producer state across trimming
//! <log>/groups/g-<group>.json         next offset of the group in each partition
//! <log>/groups/g-<group>.lock         held by the group's one consumer
//! ```
//!
//! Records with the same key are in the same partition, in the order in which they were
//! appended. There is no order between partitions.

mod batch;
mod digest;
mod group;
mod meta;
mod producer;
mod reader;
mod writer;

pub use batch::{BatchProducer, MAX_PRODUCER_ID_LEN, validate_producer_id};
pub use digest::ContentDigest;
pub use group::{ConsumerGroup, group_offsets, remove_group};
pub use meta::{DEFAULT_SEGMENT_BYTES, LogInfo, MAX_PARTITIONS, partition_of};
pub use producer::{
    MAX_DIGESTS, MAX_OFFSET_RUNS, OffsetRun, PartitionProducerState, ProducerAppendOutcome,
    ProducerState, producer_states,
};
pub use reader::{LogReader, PartitionReader};
pub use writer::{LogWriter, RetryCheck, TrimReport};

/// One entry of a partition.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogRecord {
    pub offset: u64,
    pub key: Vec<u8>,
    pub value: Vec<u8>,
}
