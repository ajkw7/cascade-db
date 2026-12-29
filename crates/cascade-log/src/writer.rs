use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use cascade_core::durable::sync_dir;
use cascade_core::{CascadeError, Result};

use crate::batch::{
    self, BatchProducer, HEADER_LEN, MAX_BODY_LEN, PRODUCER_MIN_OVERHEAD, RECORD_OVERHEAD,
    validate_producer_id,
};
use crate::digest::ContentDigest;
use crate::group;
use crate::meta::{
    LogInfo, lock, partition_dir, partition_of, read_committed, segment_path, segments,
    write_committed,
};
use crate::producer::{self, OffsetRun, ProducerAppendOutcome, ProducerState};
use crate::reader::LogReader;

/// Appends to a log. Only one can be open at a time, in any process.
pub struct LogWriter {
    dir: PathBuf,
    info: LogInfo,
    partitions: Vec<PartitionWriter>,
    _lock: File,
}

/// What `LogWriter::trim_consumed` deleted.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TrimReport {
    pub segments: usize,
    pub bytes: u64,
}

#[derive(Default)]
struct PartitionPlan {
    skip: usize,
    write_base_seq: u64,
    /// Whether the duplicates could not be compared with what is stored.
    unverified: bool,
    replay: Option<Replay>,
}

/// How far a producer has sent records again that are already stored.
#[derive(Clone, Debug)]
struct Replay {
    epoch: u64,
    sequence: u64,
    digest: ContentDigest,
}

impl Replay {
    /// Goes on with a record. Returns `false` if other records are known to be stored.
    fn add(&mut self, stored: &ProducerState, key: &[u8], value: &[u8]) -> bool {
        self.digest = self.digest.with_record(key, value);
        self.sequence += 1;
        stored
            .digest_at(self.sequence)
            .is_none_or(|digest| digest == self.digest)
    }
}

/// Finds out whether input that starts with a producer's first record is a retry, before any of
/// it is appended. Made by `LogWriter::check_retry`.
pub struct RetryCheck<'a> {
    log: &'a LogWriter,
    producer_id: &'a str,
    replays: Vec<Replay>,
    /// How many partitions have stored records that the input did not have so far.
    incomplete: usize,
    has_new: bool,
}

impl RetryCheck<'_> {
    /// Takes the next record of the input. Fails if other records are stored in its place.
    pub fn add(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        let partition = partition_of(key, self.log.info.partitions);
        let replay = &mut self.replays[partition as usize];
        let stored = self.log.stored(partition as usize, self.producer_id);
        match stored.filter(|s| s.epoch == replay.epoch && replay.sequence < s.next_sequence) {
            None => self.has_new = true,
            Some(stored) => {
                if !replay.add(stored, key, value) {
                    return Err(other_content(self.producer_id, replay, partition));
                }
                if replay.sequence == stored.next_sequence {
                    self.incomplete -= 1;
                }
            }
        }
        Ok(())
    }

    /// Whether the input had every record that the producer has stored. It is a retry then,
    /// whatever follows.
    pub fn is_complete(&self) -> bool {
        self.incomplete == 0
    }

    /// The partitions that are still incomplete.
    fn missing(&self) -> impl Iterator<Item = (usize, &ProducerState, &Replay)> {
        self.replays.iter().enumerate().filter_map(|(p, replay)| {
            let stored = self.log.stored(p, self.producer_id)?;
            (stored.epoch == replay.epoch && replay.sequence < stored.next_sequence)
                .then_some((p, stored, replay))
        })
    }

    /// Call at the end of the input. Input that ends before the stored records do is only
    /// accepted if it has nothing new and can be compared.
    pub fn finish(self) -> Result<()> {
        for (p, stored, replay) in self.missing() {
            match self.log.stored_digest(p, stored, replay.sequence)? {
                Some(digest) if digest != replay.digest => {
                    return Err(other_content(self.producer_id, replay, p as u32));
                }
                Some(_) if !self.has_new => {}
                known => {
                    let why = match known {
                        Some(_) => "but also new ones",
                        None => "and the log no longer has the records to compare it with",
                    };
                    return Err(CascadeError::Stream(format!(
                        "this is not a retry: the input has only {} of the {} records that \
                         producer '{}' with epoch {} has stored in partition {p}, {why}. \
                         {OTHER_INPUT_HINT}",
                        replay.sequence, stored.next_sequence, self.producer_id, replay.epoch
                    )));
                }
            }
        }
        Ok(())
    }
}

const OTHER_INPUT_HINT: &str = "Nothing was stored. To append other input, use another producer \
                                ID (--producer) or a higher --epoch";

fn other_content(producer_id: &str, replay: &Replay, partition: u32) -> CascadeError {
    CascadeError::Stream(format!(
        "this is not a retry: producer '{producer_id}' with epoch {} has stored other records \
         before sequence {} of partition {partition}. {OTHER_INPUT_HINT}",
        replay.epoch, replay.sequence
    ))
}

type IndexedRecord<'a> = (usize, &'a [u8], &'a [u8]);

impl LogWriter {
    /// Creates a log in `dir`, which must not have one yet.
    pub fn create(dir: impl AsRef<Path>, partitions: u32, segment_bytes: u64) -> Result<Self> {
        let dir = dir.as_ref();
        fs::create_dir_all(dir)?;
        let guard = Self::lock(dir)?;
        LogInfo::create(dir, partitions, segment_bytes)?;
        Self::open_locked(dir, guard)
    }

    /// Opens a log, and removes a batch that a crash left incomplete.
    pub fn open(dir: impl AsRef<Path>) -> Result<Self> {
        let dir = dir.as_ref();
        LogInfo::open(dir)?;
        let guard = Self::lock(dir)?;
        Self::open_locked(dir, guard)
    }

    fn lock(dir: &Path) -> Result<File> {
        let in_use = format!("another process is writing to the log {}", dir.display());
        lock(&dir.join("writer.lock"), &in_use)
    }

    fn open_locked(dir: &Path, guard: File) -> Result<Self> {
        let info = LogInfo::open(dir)?;
        let partitions = (0..info.partitions)
            .map(|p| PartitionWriter::open(partition_dir(dir, p)))
            .collect::<Result<_>>()?;
        Ok(Self {
            dir: dir.to_path_buf(),
            info,
            partitions,
            _lock: guard,
        })
    }

    pub fn info(&self) -> &LogInfo {
        &self.info
    }

    /// Appends `(key, value)` records and returns the partition and offset of each. They are on
    /// disk once this returns.
    ///
    /// If it fails, some of the records may have been appended, but then each partition has
    /// the first ones that belong to it, without gaps. Open the log again to go on.
    pub fn append<K: AsRef<[u8]>, V: AsRef<[u8]>>(
        &mut self,
        records: &[(K, V)],
    ) -> Result<Vec<(u32, u64)>> {
        let mut by_partition: Vec<Vec<(&[u8], &[u8])>> = vec![Vec::new(); self.partitions.len()];
        let mut placed = Vec::with_capacity(records.len());
        for (key, value) in records {
            let (key, value) = (key.as_ref(), value.as_ref());
            // Checked for all records before any is written.
            if key.len().saturating_add(value.len()) > MAX_BODY_LEN - RECORD_OVERHEAD {
                return Err(CascadeError::Stream(format!(
                    "a record of {} bytes is too large (at most {})",
                    key.len().saturating_add(value.len()),
                    MAX_BODY_LEN - RECORD_OVERHEAD
                )));
            }
            let partition = partition_of(key, self.info.partitions);
            let batch = &mut by_partition[partition as usize];
            let next = self.partitions[partition as usize].next_offset;
            placed.push((partition, next + batch.len() as u64));
            batch.push((key, value));
        }
        for (partition, records) in self.partitions.iter_mut().zip(&by_partition) {
            partition.append(records, self.info.segment_bytes)?;
        }
        Ok(placed)
    }

    /// Idempotently appends `(key, value)` records tagged with `(producer_id, epoch)` using
    /// per-partition starting sequences `base_sequences`.
    ///
    /// All target partitions are validated for fencing, sequence ordering and the content of
    /// duplicates before any write occurs. Duplicates (including partial overlaps) are suppressed
    /// and return their original offsets if still retained in the producer's offset run cache.
    /// Other records with the sequences of stored ones are an error; see also
    /// `ProducerAppendOutcome::unverified`.
    pub fn append_from_producer<K: AsRef<[u8]>, V: AsRef<[u8]>>(
        &mut self,
        producer_id: &str,
        epoch: u64,
        base_sequences: &[u64],
        records: &[(K, V)],
    ) -> Result<ProducerAppendOutcome> {
        validate_producer_id(producer_id)?;
        if base_sequences.len() != self.partitions.len() {
            return Err(CascadeError::Stream(format!(
                "expected {} base sequences for {} partitions, got {}",
                self.partitions.len(),
                self.partitions.len(),
                base_sequences.len()
            )));
        }
        let max_record = max_producer_record_len(producer_id);
        let mut by_partition: Vec<Vec<IndexedRecord<'_>>> = vec![Vec::new(); self.partitions.len()];
        for (idx, (key, value)) in records.iter().enumerate() {
            let (key, value) = (key.as_ref(), value.as_ref());
            validate_record_size(key, value, max_record)?;
            let p = partition_of(key, self.info.partitions) as usize;
            by_partition[p].push((idx, key, value));
        }
        let plans = self.plan_all_partitions(producer_id, epoch, base_sequences, &by_partition)?;
        self.execute_producer_plans(
            producer_id,
            epoch,
            base_sequences,
            records.len(),
            &by_partition,
            &plans,
        )
    }

    /// Idempotently appends records directly to a single partition.
    pub fn append_partition_from_producer<K: AsRef<[u8]>, V: AsRef<[u8]>>(
        &mut self,
        partition: u32,
        producer_id: &str,
        epoch: u64,
        base_sequence: u64,
        records: &[(K, V)],
    ) -> Result<ProducerAppendOutcome> {
        validate_producer_id(producer_id)?;
        if partition >= self.info.partitions {
            return Err(CascadeError::Stream(format!(
                "there is no partition {partition}, only 0 to {}",
                self.info.partitions - 1
            )));
        }
        let max_record = max_producer_record_len(producer_id);
        let mut by_partition: Vec<Vec<IndexedRecord<'_>>> = vec![Vec::new(); self.partitions.len()];
        for (idx, (key, value)) in records.iter().enumerate() {
            let (key, value) = (key.as_ref(), value.as_ref());
            validate_record_size(key, value, max_record)?;
            by_partition[partition as usize].push((idx, key, value));
        }
        let mut base_sequences = vec![0; self.partitions.len()];
        base_sequences[partition as usize] = base_sequence;
        let plans = self.plan_all_partitions(producer_id, epoch, &base_sequences, &by_partition)?;
        self.execute_producer_plans(
            producer_id,
            epoch,
            &base_sequences,
            records.len(),
            &by_partition,
            &plans,
        )
    }

    /// Returns the next expected sequence number per partition for `(producer_id, epoch)`.
    /// Returns an error if `epoch` is fenced by a newer epoch on any partition.
    pub fn producer_next_sequences(&self, producer_id: &str, epoch: u64) -> Result<Vec<u64>> {
        validate_producer_id(producer_id)?;
        self.check_not_fenced(producer_id, epoch)?;
        let next = |p| {
            self.stored(p, producer_id)
                .filter(|state| state.epoch == epoch)
                .map_or(0, |state| state.next_sequence)
        };
        Ok((0..self.partitions.len()).map(next).collect())
    }

    /// Starts to compare input with what the producer has stored. The input must start with the
    /// producer's first record in this epoch.
    pub fn check_retry<'a>(&'a self, producer_id: &'a str, epoch: u64) -> Result<RetryCheck<'a>> {
        validate_producer_id(producer_id)?;
        self.check_not_fenced(producer_id, epoch)?;
        let start = Replay {
            epoch,
            sequence: 0,
            digest: ContentDigest::EMPTY,
        };
        let mut check = RetryCheck {
            log: self,
            producer_id,
            replays: vec![start; self.partitions.len()],
            incomplete: 0,
            has_new: false,
        };
        check.incomplete = check.missing().count();
        Ok(check)
    }

    /// A newer epoch fences older ones on all partitions, also on those that it has not written
    /// to. Its records are on disk before it counts, so a crash cannot take the fence back.
    fn check_not_fenced(&self, producer_id: &str, epoch: u64) -> Result<()> {
        for partition in 0..self.partitions.len() {
            if let Some(state) = self.stored(partition, producer_id)
                && epoch < state.epoch
            {
                return Err(CascadeError::Stream(format!(
                    "producer '{producer_id}' epoch {epoch} is fenced by newer epoch {} on partition {partition}",
                    state.epoch
                )));
            }
        }
        Ok(())
    }

    fn stored(&self, partition: usize, producer_id: &str) -> Option<&ProducerState> {
        self.partitions[partition].producers.get(producer_id)
    }

    /// The digest of the producer's records before `sequence`. `None` if it is not known and the
    /// records to compute it from are no longer in the log.
    fn stored_digest(
        &self,
        partition: usize,
        state: &ProducerState,
        sequence: u64,
    ) -> Result<Option<ContentDigest>> {
        if let Some(digest) = state.digest_at(sequence) {
            return Ok(Some(digest));
        }
        let known = state.digests.range(..sequence).next_back();
        let (mut at, mut digest) = known.map_or((0, ContentDigest::EMPTY), |(s, d)| (*s, *d));
        let reader = LogReader::open(&self.dir)?;
        let (oldest, _) = reader.offsets(partition as u32)?;
        while at < sequence {
            let holds =
                |run: &&OffsetRun| run.base_sequence <= at && at - run.base_sequence < run.count;
            let Some(run) = state.runs.iter().find(holds) else {
                return Ok(None);
            };
            let offset = run.base_offset + (at - run.base_sequence);
            if offset < oldest {
                return Ok(None);
            }
            let end = sequence.min(run.base_sequence + run.count);
            let mut records = reader.read(partition as u32, offset)?;
            while at < end {
                let Some(record) = records.next_record()? else {
                    return Ok(None);
                };
                digest = digest.with_record(&record.key, &record.value);
                at += 1;
            }
        }
        Ok(Some(digest))
    }

    /// Compares `records`, which the producer has already stored from `base_seq` on.
    fn compare_duplicates(
        &self,
        partition: usize,
        producer_id: &str,
        state: &ProducerState,
        base_seq: u64,
        records: &[IndexedRecord<'_>],
    ) -> Result<PartitionPlan> {
        let mut plan = PartitionPlan {
            skip: records.len(),
            write_base_seq: state.next_sequence,
            ..PartitionPlan::default()
        };
        let earlier = self.partitions[partition].replays.get(producer_id);
        let start = match (state.digest_at(base_seq), earlier) {
            (Some(digest), _) => Some(digest),
            (None, Some(r)) if r.epoch == state.epoch && r.sequence == base_seq => Some(r.digest),
            _ => self.stored_digest(partition, state, base_seq)?,
        };
        let Some(digest) = start else {
            plan.unverified = true;
            return Ok(plan);
        };
        let mut replay = Replay {
            epoch: state.epoch,
            sequence: base_seq,
            digest,
        };
        for (_, key, value) in records {
            if !replay.add(state, key, value) {
                return Err(other_content(producer_id, &replay, partition as u32));
            }
        }
        match self.stored_digest(partition, state, replay.sequence)? {
            Some(digest) if digest != replay.digest => {
                return Err(other_content(producer_id, &replay, partition as u32));
            }
            Some(_) => {}
            None => {
                plan.unverified = true;
                plan.replay = Some(replay);
            }
        }
        Ok(plan)
    }

    fn plan_all_partitions(
        &self,
        producer_id: &str,
        epoch: u64,
        base_sequences: &[u64],
        by_partition: &[Vec<IndexedRecord<'_>>],
    ) -> Result<Vec<Option<PartitionPlan>>> {
        self.check_not_fenced(producer_id, epoch)?;
        let mut plans = Vec::with_capacity(self.partitions.len());
        for (p_idx, part_records) in by_partition.iter().enumerate() {
            if part_records.is_empty() {
                plans.push(None);
                continue;
            }
            let base_seq = base_sequences[p_idx];
            let plan = self.plan_partition(p_idx, producer_id, epoch, base_seq, part_records)?;
            plans.push(Some(plan));
        }
        Ok(plans)
    }

    fn plan_partition(
        &self,
        p_idx: usize,
        producer_id: &str,
        epoch: u64,
        base_seq: u64,
        records: &[IndexedRecord<'_>],
    ) -> Result<PartitionPlan> {
        let partition = &self.partitions[p_idx];
        if partition.failed {
            return Err(CascadeError::Stream(format!(
                "an earlier write to {} failed; open the log again",
                partition.dir.display()
            )));
        }
        if base_seq.checked_add(records.len() as u64).is_none() {
            return Err(CascadeError::Stream(
                "producer sequence number overflow".to_string(),
            ));
        }
        let state = match self.stored(p_idx, producer_id) {
            Some(state) if state.epoch == epoch => state,
            _ if base_seq == 0 => return Ok(PartitionPlan::default()),
            older => {
                let new_epoch = older.map_or(String::new(), |_| format!(" new epoch {epoch}"));
                return Err(CascadeError::Stream(format!(
                    "producer '{producer_id}'{new_epoch} on partition {p_idx} must start at sequence 0, not {base_seq}"
                )));
            }
        };
        let Some(stored) = state.next_sequence.checked_sub(base_seq) else {
            return Err(CascadeError::Stream(format!(
                "producer '{producer_id}' out-of-order sequence {base_seq} on partition {p_idx} (expected <= {})",
                state.next_sequence
            )));
        };
        if stored == 0 {
            return Ok(PartitionPlan {
                write_base_seq: state.next_sequence,
                ..PartitionPlan::default()
            });
        }
        let skip = records
            .len()
            .min(usize::try_from(stored).unwrap_or(usize::MAX));
        let plan =
            self.compare_duplicates(p_idx, producer_id, state, base_seq, &records[..skip])?;
        if plan.unverified && skip < records.len() {
            return Err(CascadeError::Stream(format!(
                "producer '{producer_id}' sent sequence {base_seq} of partition {p_idx} again, and \
                 the log no longer has the records to compare it with. Nothing was stored. Send \
                 all records from sequence 0 on, or go on at sequence {}",
                state.next_sequence
            )));
        }
        Ok(plan)
    }

    fn execute_producer_plans(
        &mut self,
        producer_id: &str,
        epoch: u64,
        base_sequences: &[u64],
        total_records: usize,
        by_partition: &[Vec<IndexedRecord<'_>>],
        plans: &[Option<PartitionPlan>],
    ) -> Result<ProducerAppendOutcome> {
        let mut offsets = vec![(0u32, None); total_records];
        let mut appended = 0usize;
        let mut deduplicated = 0usize;
        let mut unverified = 0usize;
        let writes = |(records, plan): (&Vec<_>, &Option<PartitionPlan>)| {
            plan.as_ref().is_some_and(|plan| plan.skip < records.len())
        };
        if by_partition.iter().zip(plans).any(writes) {
            self.info.allow_producers(&self.dir)?;
        }
        for (p_idx, (part_records, plan)) in by_partition.iter().zip(plans).enumerate() {
            let Some(plan) = plan else {
                continue;
            };
            let part_id = p_idx as u32;
            let base_seq = base_sequences[p_idx];
            if plan.unverified {
                unverified += plan.skip;
            }
            if let Some(replay) = &plan.replay {
                let replays = &mut self.partitions[p_idx].replays;
                replays.insert(producer_id.to_string(), replay.clone());
            }
            for (i, &(orig_idx, _, _)) in part_records[..plan.skip].iter().enumerate() {
                let orig = self.partitions[p_idx]
                    .producers
                    .get(producer_id)
                    .and_then(|s| s.offset_for_sequence(base_seq + i as u64));
                offsets[orig_idx] = (part_id, orig);
                deduplicated += 1;
            }
            if plan.skip < part_records.len() {
                let to_write: Vec<(&[u8], &[u8])> = part_records[plan.skip..]
                    .iter()
                    .map(|&(_, k, v)| (k, v))
                    .collect();
                let start_offset = self.partitions[p_idx].next_offset;
                self.partitions[p_idx].append_producer(
                    producer_id,
                    epoch,
                    plan.write_base_seq,
                    &to_write,
                    self.info.segment_bytes,
                )?;
                for (j, &(orig_idx, _, _)) in part_records[plan.skip..].iter().enumerate() {
                    offsets[orig_idx] = (part_id, Some(start_offset + j as u64));
                    appended += 1;
                }
            }
        }
        Ok(ProducerAppendOutcome {
            offsets,
            appended,
            deduplicated,
            unverified,
        })
    }

    /// The offset that the next record of each partition gets.
    pub fn next_offsets(&self) -> Vec<u64> {
        self.partitions.iter().map(|p| p.next_offset).collect()
    }

    /// Deletes the segments whose records every group has consumed, except the newest segment of
    /// each partition. Without groups, nothing counts as consumed.
    pub fn trim_consumed(&mut self) -> Result<TrimReport> {
        let mut report = TrimReport::default();
        let mut consumed: Option<Vec<u64>> = None;
        for (_, offsets) in group::group_offsets(&self.dir)? {
            consumed = Some(match consumed {
                Some(least) => least
                    .into_iter()
                    .zip(offsets)
                    .map(|(a, b)| a.min(b))
                    .collect(),
                None => offsets,
            });
        }
        for (partition, consumed) in self.partitions.iter().zip(consumed.unwrap_or_default()) {
            let bases = segments(&partition.dir)?;
            let to_delete: Vec<u64> = bases
                .windows(2)
                .take_while(|pair| pair[1] <= consumed)
                .map(|pair| pair[0])
                .collect();
            // Persist producer state before deleting any segment so deduplication survives trim.
            if !to_delete.is_empty() && !partition.producers.is_empty() {
                producer::save_snapshot(&partition.dir, &partition.producers)?;
            }
            for base in to_delete {
                let path = segment_path(&partition.dir, base);
                report.bytes += fs::metadata(&path)?.len();
                fs::remove_file(&path)?;
                sync_dir(&partition.dir)?;
                report.segments += 1;
            }
        }
        Ok(report)
    }
}

fn max_producer_record_len(producer_id: &str) -> usize {
    MAX_BODY_LEN - RECORD_OVERHEAD - PRODUCER_MIN_OVERHEAD - producer_id.len()
}

fn validate_record_size(key: &[u8], value: &[u8], max_record: usize) -> Result<()> {
    let size = key.len().saturating_add(value.len());
    if size > max_record {
        return Err(CascadeError::Stream(format!(
            "a record of {size} bytes is too large (at most {max_record})"
        )));
    }
    Ok(())
}

struct PartitionWriter {
    dir: PathBuf,
    /// The newest segment.
    file: File,
    len: u64,
    next_offset: u64,
    /// Set by a failed write. What the file holds is then unknown until it is read again.
    failed: bool,
    producers: BTreeMap<String, ProducerState>,
    /// Records that producers sent again and that could not be compared yet.
    replays: BTreeMap<String, Replay>,
}

impl PartitionWriter {
    fn open(dir: PathBuf) -> Result<Self> {
        let base = segments(&dir)?.last().copied().unwrap_or(0);
        let path = segment_path(&dir, base);
        let data = fs::read(&path)?;
        let (len, next_offset) = valid_end(&data, base);
        let damaged = |what: &str| {
            Err(CascadeError::Corruption(format!(
                "{} is damaged at byte {len} (offset {next_offset}): {what}",
                path.display()
            )))
        };
        if read_committed(&dir)?.is_some_and(|committed| committed > next_offset) {
            return damaged("records are missing that were already confirmed");
        }
        let tail = data.get(len..).unwrap_or_default();
        if has_later_batch(tail, next_offset) {
            return damaged("more records follow");
        }

        // Not opened in append mode: Windows refuses `set_len` on append-only handles.
        let mut file = OpenOptions::new().write(true).open(&path)?;
        file.set_len(len as u64)?;
        // The last batch may have been written completely, but not have been flushed.
        file.sync_all()?;
        file.seek(SeekFrom::Start(len as u64))?;
        write_committed(&dir, next_offset)?;
        let producers = producer::recover_partition_producers(&dir, Some(len as u64), None)?;
        Ok(Self {
            dir,
            file,
            len: len as u64,
            next_offset,
            failed: false,
            producers,
            replays: BTreeMap::new(),
        })
    }

    fn append(&mut self, mut records: &[(&[u8], &[u8])], segment_bytes: u64) -> Result<()> {
        while !records.is_empty() {
            let mut size = 0;
            let fits = records.iter().take_while(|(key, value)| {
                size += RECORD_OVERHEAD + key.len() + value.len();
                size <= MAX_BODY_LEN
            });
            let (batch, rest) = records.split_at(fits.count().max(1));
            self.append_batch(batch, segment_bytes)?;
            records = rest;
        }
        Ok(())
    }

    fn append_batch(&mut self, records: &[(&[u8], &[u8])], segment_bytes: u64) -> Result<()> {
        if self.failed {
            return Err(CascadeError::Stream(format!(
                "an earlier write to {} failed; open the log again",
                self.dir.display()
            )));
        }
        let data = batch::encode(self.next_offset, records)?;
        self.write_encoded_batch(&data, records.len() as u64, segment_bytes)
    }

    fn append_producer(
        &mut self,
        producer_id: &str,
        epoch: u64,
        mut base_sequence: u64,
        mut records: &[(&[u8], &[u8])],
        segment_bytes: u64,
    ) -> Result<()> {
        let overhead = PRODUCER_MIN_OVERHEAD + producer_id.len();
        let mut digest = match self.producers.get(producer_id) {
            Some(state) if state.epoch == epoch => state.digest,
            _ => ContentDigest::EMPTY,
        };
        while !records.is_empty() {
            let mut size = overhead;
            let mut count = 0usize;
            for (key, value) in records {
                let rec = RECORD_OVERHEAD + key.len() + value.len();
                if count > 0 && size + rec > MAX_BODY_LEN {
                    break;
                }
                size += rec;
                count += 1;
            }
            let (chunk, rest) = records.split_at(count);
            let meta = BatchProducer {
                producer_id: producer_id.to_string(),
                epoch,
                base_sequence,
                digest,
            };
            digest = chunk.iter().fold(digest, |d, (k, v)| d.with_record(k, v));
            let base_offset = self.next_offset;
            let data = batch::encode_producer(base_offset, &meta, chunk)?;
            self.write_encoded_batch(&data, chunk.len() as u64, segment_bytes)?;
            self.producers
                .entry(producer_id.to_string())
                .or_insert_with(|| ProducerState::new(epoch))
                .record_batch(&meta, base_offset, chunk.len() as u64, digest);
            base_sequence += chunk.len() as u64;
            records = rest;
        }
        Ok(())
    }

    fn write_encoded_batch(
        &mut self,
        data: &[u8],
        record_count: u64,
        segment_bytes: u64,
    ) -> Result<()> {
        if self.failed {
            return Err(CascadeError::Stream(format!(
                "an earlier write to {} failed; open the log again",
                self.dir.display()
            )));
        }
        self.failed = true;
        if self.len >= segment_bytes {
            let path = segment_path(&self.dir, self.next_offset);
            self.file = OpenOptions::new().create_new(true).write(true).open(path)?;
            self.len = 0;
            sync_dir(&self.dir)?;
        }
        self.file.write_all(data)?;
        self.file.sync_data()?;
        let next_offset = self.next_offset + record_count;
        write_committed(&self.dir, next_offset)?;
        self.len += data.len() as u64;
        self.next_offset = next_offset;
        self.failed = false;
        Ok(())
    }
}

/// Up to where `data`, a segment that starts at offset `base`, holds valid batches, in bytes and
/// as an offset.
fn valid_end(data: &[u8], base: u64) -> (usize, u64) {
    let (mut pos, mut offset) = (0, base);
    while let Some((header, _)) = data.get(pos..).and_then(batch::decode) {
        if header.base_offset != offset {
            break;
        }
        pos += header.total_len();
        offset = header.end_offset();
    }
    (pos, offset)
}

/// Whether a valid batch follows somewhere in `tail`, which starts with an invalid one. Batches
/// are flushed one by one, so the invalid one was then complete once, and was damaged later.
fn has_later_batch(tail: &[u8], offset: u64) -> bool {
    (1..tail.len().saturating_sub(HEADER_LEN)).any(|pos| {
        let rest = &tail[pos..];
        // Compares the offset first: a checksum for each byte would take too long.
        batch::decode_header(rest)
            .is_some_and(|h| h.base_offset > offset && h.base_offset - offset <= tail.len() as u64)
            && batch::decode(rest).is_some()
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_batch_inside_a_torn_record_is_not_a_later_batch() -> Result<()> {
        // The value of the torn record is itself a batch, but of an offset long past.
        let inner = batch::encode(0, &[("k", "v")])?;
        let torn = batch::encode(7, &[(b"k".to_vec(), [inner, vec![1; 50]].concat())])?;
        assert!(!has_later_batch(&torn[..torn.len() - 1], 7));

        let mut damaged = batch::encode(7, &[("k", "v")])?;
        damaged[HEADER_LEN] ^= 1;
        damaged.extend(batch::encode(8, &[("k", "v")])?);
        assert!(has_later_batch(&damaged, 7));
        Ok(())
    }

    #[test]
    fn partitions_of_keys_stay_the_same() {
        let of = |key: &str| partition_of(key.as_bytes(), 8);
        assert_eq!(["", "a", "order-1", "né"].map(of), [0, 3, 7, 1]);
    }
}
