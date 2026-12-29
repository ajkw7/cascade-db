//! Reads all partitions of a `cascade-log` as one stream.

use std::collections::VecDeque;
use std::path::PathBuf;

use cascade_core::{CascadeError, CdcOp, Result, StreamRecord};
use cascade_log::{ConsumerGroup, LogReader, LogRecord, PartitionReader};
use serde::{Deserialize, Serialize};

use crate::source::{StreamSource, message_of, parse_event};

/// What a `LogSource` reads, and how it interprets the records.
#[derive(Clone, Debug)]
pub struct LogSourceConfig {
    pub log_dir: PathBuf,
    /// The consumer group that keeps the log from deleting what a checkpoint still needs.
    pub group: String,
    /// Field that the stream is keyed by.
    pub key_field: String,
    /// Field with the event time of records that are not CDC envelopes.
    pub ts_field: String,
    /// Field that identifies a row. Needed for updates and deletes, and must be the key of the
    /// records in the log. The stream must then pass through a `CdcNormalizerOperator`.
    pub primary_key: Option<String>,
}

/// Reads JSON events (as `JsonlCdcSource` does) from a log, up to the end that it had when the
/// source was made.
///
/// Of the next records of all partitions, the one with the earliest event time comes first.
/// The order thus depends on nothing but the contents of the log, and stays the same after a
/// restart.
pub struct LogSource {
    id: String,
    config: LogSourceConfig,
    reader: LogReader,
    group: ConsumerGroup,
    partitions: Vec<Partition>,
    /// The partition that has delivered some, but not all records of its next event.
    unfinished: Option<usize>,
    /// How many records have been delivered since the beginning.
    offset: u64,
    /// Positions of checkpoints that have not been committed yet, by source offset.
    uncommitted: VecDeque<(u64, Vec<u64>)>,
}

struct Partition {
    number: u32,
    reader: PartitionReader,
    /// The log offset of the next event.
    position: u64,
    /// The records of the next event, and how many of them were delivered.
    event: Vec<StreamRecord>,
    delivered: usize,
}

/// Where a `LogSource` continues, as saved in checkpoints.
#[derive(Debug, Serialize, Deserialize)]
struct LogPosition {
    log_id: String,
    offsets: Vec<u64>,
    /// A partition, and how many records of its next event were delivered.
    unfinished: Option<(usize, usize)>,
}

impl LogSource {
    /// Joins the group and starts with the oldest records of the log.
    pub fn open(id: impl Into<String>, config: LogSourceConfig) -> Result<Self> {
        let reader = LogReader::open(&config.log_dir)?;
        let group = ConsumerGroup::join(&config.log_dir, &config.group)?;
        let partitions = (0..reader.info().partitions)
            .map(|p| Partition::open(&reader, p, None))
            .collect::<Result<_>>()?;
        Ok(Self {
            id: id.into(),
            config,
            reader,
            group,
            partitions,
            unfinished: None,
            offset: 0,
            uncommitted: VecDeque::new(),
        })
    }

    /// The log offset of the next event in each partition.
    pub fn positions(&self) -> Vec<u64> {
        self.partitions.iter().map(|p| p.position).collect()
    }

    /// The partition whose record comes next.
    fn next_partition(&mut self) -> Result<Option<usize>> {
        if self.unfinished.is_some() {
            return Ok(self.unfinished);
        }
        let mut next: Option<(i64, usize)> = None;
        for (i, partition) in self.partitions.iter_mut().enumerate() {
            partition.fill(&self.config)?;
            if let Some(record) = partition.event.first()
                && next.is_none_or(|(ts, _)| record.event_time_ms < ts)
            {
                next = Some((record.event_time_ms, i));
            }
        }
        Ok(next.map(|(_, i)| i))
    }
}

impl Partition {
    fn open(reader: &LogReader, number: u32, from: Option<u64>) -> Result<Self> {
        let from = match from {
            Some(offset) => offset,
            None => reader.offsets(number)?.0,
        };
        Ok(Self {
            number,
            reader: reader.read(number, from)?,
            position: from,
            event: Vec::new(),
            delivered: 0,
        })
    }

    /// Reads the next event, if none is waiting and there is one.
    fn fill(&mut self, config: &LogSourceConfig) -> Result<()> {
        if self.event.is_empty()
            && let Some(record) = self.reader.next_record()?
        {
            self.event = parse_record(&record, config).map_err(|e| {
                CascadeError::Stream(format!(
                    "partition {} offset {} of {}: {}",
                    self.number,
                    record.offset,
                    config.log_dir.display(),
                    message_of(&e)
                ))
            })?;
        }
        Ok(())
    }
}

/// Reads an event, and makes sure that the order within a partition is enough for it.
fn parse_record(record: &LogRecord, config: &LogSourceConfig) -> Result<Vec<StreamRecord>> {
    let primary_key = config.primary_key.as_deref();
    let records = parse_event(
        &record.value,
        &config.key_field,
        &config.ts_field,
        primary_key,
        0,
    )?;
    let Some(primary_key) = primary_key else {
        // Without the earlier row, it is unknown in which window it was counted.
        if records.iter().any(|r| r.op != CdcOp::Insert) {
            return Err(CascadeError::Stream(
                "updates and deletes from a log need the field that identifies a row \
                 (--primary-key)"
                    .to_string(),
            ));
        }
        return Ok(records);
    };
    for r in &records {
        let value = r.payload.get(primary_key).map(|v| v.to_key_string());
        if value.as_deref().map(str::as_bytes) != Some(record.key.as_slice()) {
            return Err(CascadeError::Stream(format!(
                "the key '{}' of the record is not the value of the primary key '{primary_key}'; \
                 without that, the changes of a row can be in several partitions and get out of \
                 order",
                String::from_utf8_lossy(&record.key)
            )));
        }
    }
    Ok(records)
}

impl StreamSource for LogSource {
    fn id(&self) -> &str {
        &self.id
    }

    fn next_record(&mut self) -> Result<Option<StreamRecord>> {
        let Some(i) = self.next_partition()? else {
            return Ok(None);
        };
        let partition = &mut self.partitions[i];
        partition.fill(&self.config)?;
        let Some(record) = partition.event.get(partition.delivered) else {
            return Err(CascadeError::Checkpoint(format!(
                "the checkpoint is within an event of partition {} that is no longer there",
                partition.number
            )));
        };
        let mut record = record.clone();
        partition.delivered += 1;
        if partition.delivered == partition.event.len() {
            partition.event.clear();
            partition.delivered = 0;
            partition.position += 1;
            self.unfinished = None;
        } else {
            self.unfinished = Some(i);
        }
        self.offset += 1;
        record.sequence_id = self.offset;
        Ok(Some(record))
    }

    fn current_offset(&self) -> u64 {
        self.offset
    }

    fn restore_offset(&mut self, _offset: u64) -> Result<()> {
        Err(CascadeError::Checkpoint(
            "the checkpoint does not say where to continue in the log".to_string(),
        ))
    }

    fn checkpoint_state(&mut self) -> Result<Option<Vec<u8>>> {
        let position = LogPosition {
            log_id: self.reader.info().id.clone(),
            offsets: self.positions(),
            unfinished: self.unfinished.map(|i| (i, self.partitions[i].delivered)),
        };
        let state = serde_json::to_vec(&position)?;
        self.uncommitted.push_back((self.offset, position.offsets));
        Ok(Some(state))
    }

    fn restore(&mut self, offset: u64, state: Option<&[u8]>) -> Result<()> {
        let Some(state) = state else {
            return self.restore_offset(offset);
        };
        let position: LogPosition = serde_json::from_slice(state)?;
        if position.log_id != self.reader.info().id
            || position.offsets.len() != self.partitions.len()
        {
            return Err(CascadeError::Checkpoint(format!(
                "the checkpoint belongs to another log than the one in {}",
                self.config.log_dir.display()
            )));
        }
        let mut partitions = (0..self.reader.info().partitions)
            .zip(&position.offsets)
            .map(|(p, from)| Partition::open(&self.reader, p, Some(*from)))
            .collect::<Result<Vec<_>>>()?;
        if let Some((i, delivered)) = position.unfinished {
            let partition = partitions.get_mut(i).ok_or_else(|| {
                CascadeError::Checkpoint(format!("the checkpoint names a partition {i}"))
            })?;
            partition.delivered = delivered;
        }
        self.partitions = partitions;
        self.unfinished = position.unfinished.map(|(i, _)| i);
        self.offset = offset;
        self.uncommitted.clear();
        Ok(())
    }

    fn on_checkpoint_committed(
        &mut self,
        _checkpoint_id: u64,
        committed_offset: u64,
    ) -> Result<()> {
        // This may run ahead of the checkpoint, so only what it recorded counts.
        while let Some((offset, positions)) = self.uncommitted.pop_front() {
            if offset == committed_offset {
                return self.group.commit(&positions);
            }
        }
        Ok(())
    }
}
