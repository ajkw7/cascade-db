use std::collections::VecDeque;
use std::fs::File;
use std::io::{BufRead, BufReader, ErrorKind, Read};
use std::path::{Path, PathBuf};
use std::time::Duration;

use cascade_core::{CascadeError, Result};

use crate::LogRecord;
use crate::batch::{self, HEADER_LEN};
use crate::meta::{LogInfo, partition_dir, read_committed, segment_path, segments};

/// Reads a log, also while a writer appends to it.
pub struct LogReader {
    dir: PathBuf,
    info: LogInfo,
}

impl LogReader {
    pub fn open(dir: impl AsRef<Path>) -> Result<Self> {
        let dir = dir.as_ref().to_path_buf();
        let info = LogInfo::open(&dir)?;
        Ok(Self { dir, info })
    }

    pub fn info(&self) -> &LogInfo {
        &self.info
    }

    /// The offsets of the oldest record of a partition and after its newest one.
    pub fn offsets(&self, partition: u32) -> Result<(u64, u64)> {
        let dir = partition_dir(&self.dir, partition);
        let start = segments(&dir)?.first().copied().unwrap_or(0);
        for _ in 0..20 {
            if let Some(end) = read_committed(&dir)? {
                return Ok((start, end));
            }
            // A writer may be changing the file right now.
            std::thread::sleep(Duration::from_millis(5));
        }
        Err(CascadeError::Corruption(format!(
            "{} is missing or damaged; opening the log for writing restores it",
            dir.join("committed").display()
        )))
    }

    /// Reads a partition from the offset `from` up to its current end. Fails if records from
    /// there on have been deleted, or `from` is after the end.
    pub fn read(&self, partition: u32, from: u64) -> Result<PartitionReader> {
        let (start, end) = self.offsets(partition)?;
        if from < start || from > end {
            return Err(CascadeError::Stream(format!(
                "partition {partition} of {} has the offsets {start} to {end}, so it cannot be \
                 read from {from}",
                self.dir.display()
            )));
        }
        Ok(PartitionReader {
            dir: partition_dir(&self.dir, partition),
            segment: None,
            next_offset: from,
            end,
            batch: VecDeque::new(),
        })
    }
}

/// An open segment, and the offset of the batch that comes next in it.
struct Segment {
    path: PathBuf,
    file: BufReader<File>,
    offset: u64,
}

/// The records of a partition up to the end that it had when the reader was made.
pub struct PartitionReader {
    dir: PathBuf,
    segment: Option<Segment>,
    next_offset: u64,
    end: u64,
    batch: VecDeque<LogRecord>,
}

impl PartitionReader {
    /// The offset of the record that `next_record` returns next.
    pub fn next_offset(&self) -> u64 {
        self.next_offset
    }

    pub fn end(&self) -> u64 {
        self.end
    }

    pub fn next_record(&mut self) -> Result<Option<LogRecord>> {
        loop {
            if self.next_offset >= self.end {
                return Ok(None);
            }
            while let Some(record) = self.batch.pop_front() {
                if record.offset == self.next_offset {
                    self.next_offset += 1;
                    return Ok(Some(record));
                }
            }
            self.read_batch()?;
        }
    }

    /// Reads the batch with `next_offset`.
    fn read_batch(&mut self) -> Result<()> {
        loop {
            let segment = match &mut self.segment {
                Some(segment) => segment,
                None => {
                    let base = segments(&self.dir)?
                        .into_iter()
                        .rfind(|base| *base <= self.next_offset);
                    let Some(base) = base else {
                        return Err(CascadeError::Stream(format!(
                            "the records of {} from offset {} on were deleted",
                            self.dir.display(),
                            self.next_offset
                        )));
                    };
                    let path = segment_path(&self.dir, base);
                    let file = BufReader::new(File::open(&path)?);
                    self.segment.insert(Segment {
                        path,
                        file,
                        offset: base,
                    })
                }
            };
            let damaged = |segment: &Segment| {
                CascadeError::Corruption(format!(
                    "{} is damaged at offset {}",
                    segment.path.display(),
                    segment.offset
                ))
            };

            let mut data = vec![0; HEADER_LEN];
            // Everything before `end` is on disk, so a missing batch is in the next segment.
            if segment.file.fill_buf()?.is_empty() {
                if segment.offset != self.next_offset
                    || !segment_path(&self.dir, segment.offset).exists()
                    || segment.path == segment_path(&self.dir, segment.offset)
                {
                    return Err(damaged(segment));
                }
                self.segment = None;
                continue;
            }
            read_exact(&mut segment.file, &mut data).map_err(|e| e.unwrap_or(damaged(segment)))?;
            let header = batch::decode_header(&data)
                .filter(|h| h.base_offset == segment.offset)
                .ok_or_else(|| damaged(segment))?;
            if header.end_offset() <= self.next_offset {
                let skip = i64::try_from(header.body_len).map_err(|_| damaged(segment))?;
                segment.file.seek_relative(skip)?;
                segment.offset = header.end_offset();
                continue;
            }
            data.resize(header.total_len(), 0);
            read_exact(&mut segment.file, &mut data[HEADER_LEN..])
                .map_err(|e| e.unwrap_or(damaged(segment)))?;
            let (header, records) = batch::decode(&data).ok_or_else(|| damaged(segment))?;
            segment.offset = header.end_offset();
            self.batch = records.into();
            return Ok(());
        }
    }
}

/// Fails with `None` if the file ends too early.
fn read_exact(
    file: &mut BufReader<File>,
    buf: &mut [u8],
) -> std::result::Result<(), Option<CascadeError>> {
    file.read_exact(buf).map_err(|e| match e.kind() {
        ErrorKind::UnexpectedEof => None,
        _ => Some(e.into()),
    })
}
