//! `cascade log`: creating, filling, inspecting and trimming a partitioned log.

use std::fs::File;
use std::io::{BufRead, BufReader, Read, Seek, Write};
use std::path::{Path, PathBuf};

use cascade_core::{CascadeError, Result, Scalar};
use cascade_log::{
    DEFAULT_SEGMENT_BYTES, LogReader, LogWriter, group_offsets, partition_of, producer_states,
    remove_group, validate_producer_id,
};
use clap::Subcommand;

/// A batch is written once its records have this many bytes, however few they are.
const MAX_BATCH_BYTES: usize = 4 * 1024 * 1024;

#[derive(Subcommand)]
pub enum LogCommand {
    /// Create an empty log.
    Create {
        #[arg(long)]
        dir: PathBuf,
        /// Cannot be changed later.
        #[arg(long, default_value_t = 4)]
        partitions: u32,
        /// Size after which a partition starts a new file. Old records are deleted by file.
        #[arg(long, default_value_t = DEFAULT_SEGMENT_BYTES)]
        segment_bytes: u64,
    },
    /// Append the lines of a JSONL file. With `--producer`, duplicate retries are suppressed.
    Append {
        #[arg(long)]
        dir: PathBuf,
        /// The file, or `-` for the standard input.
        #[arg(long)]
        input: PathBuf,
        /// Field that decides the partition. Events with the same value keep their order. For
        /// input with updates or deletes, use the primary key.
        #[arg(long)]
        key_field: String,
        /// Records that are written to disk together.
        #[arg(long, default_value_t = 1000, value_parser = clap::value_parser!(u32).range(1..))]
        batch_size: u32,
        /// Idempotent producer identifier. Retrying the same file (or a grown file) skips duplicates.
        /// The input must start with everything that this producer has stored in this epoch:
        /// other content is refused, and none of it is stored. Use another identifier or a higher
        /// --epoch for it. Earlier versions cannot open a log that a producer has written to.
        #[arg(long)]
        producer: Option<String>,
        /// Monotonic producer epoch. A higher epoch starts over with new content, and once it has
        /// stored a record, older epochs of the producer are refused on all partitions.
        #[arg(long, default_value_t = 0, requires = "producer")]
        epoch: u64,
    },
    /// Show the offsets of a log, consumer groups, and idempotent producers.
    Describe {
        #[arg(long)]
        dir: PathBuf,
    },
    /// Print the records of a partition.
    Read {
        #[arg(long)]
        dir: PathBuf,
        #[arg(long)]
        partition: u32,
        /// First offset. Without it, starts with the oldest record.
        #[arg(long)]
        from: Option<u64>,
        #[arg(long)]
        limit: Option<usize>,
    },
    /// Delete files whose records all consumer groups have consumed.
    Trim {
        #[arg(long)]
        dir: PathBuf,
    },
    /// Forget a consumer group, so that it no longer keeps records from being deleted.
    RemoveGroup {
        #[arg(long)]
        dir: PathBuf,
        #[arg(long)]
        group: String,
    },
}

pub fn run(command: LogCommand) -> Result<()> {
    match command {
        LogCommand::Create {
            dir,
            partitions,
            segment_bytes,
        } => {
            LogWriter::create(&dir, partitions, segment_bytes)?;
            println!("Created {} with {partitions} partitions", dir.display());
            Ok(())
        }
        LogCommand::Append {
            dir,
            input,
            key_field,
            batch_size,
            producer,
            epoch,
        } => append(
            &dir,
            &input,
            &key_field,
            batch_size as usize,
            producer.as_deref(),
            epoch,
        ),
        LogCommand::Describe { dir } => describe(&dir),
        LogCommand::Read {
            dir,
            partition,
            from,
            limit,
        } => read_partition(&dir, partition, from, limit),
        LogCommand::Trim { dir } => {
            let report = LogWriter::open(&dir)?.trim_consumed()?;
            println!("Deleted {} files ({} bytes)", report.segments, report.bytes);
            Ok(())
        }
        LogCommand::RemoveGroup { dir, group } => {
            remove_group(&dir, &group)?;
            println!("Removed the group '{group}'");
            Ok(())
        }
    }
}

fn read_partition(
    dir: &Path,
    partition: u32,
    from: Option<u64>,
    limit: Option<usize>,
) -> Result<()> {
    let log = LogReader::open(dir)?;
    if partition >= log.info().partitions {
        return Err(CascadeError::Stream(format!(
            "there is no partition {partition}, only 0 to {}",
            log.info().partitions - 1
        )));
    }
    let from = match from {
        Some(from) => from,
        None => log.offsets(partition)?.0,
    };
    let mut records = log.read(partition, from)?;
    let mut left = limit.unwrap_or(usize::MAX);
    while left > 0
        && let Some(record) = records.next_record()?
    {
        println!(
            "{}\t{}\t{}",
            record.offset,
            String::from_utf8_lossy(&record.key),
            String::from_utf8_lossy(&record.value)
        );
        left -= 1;
    }
    Ok(())
}

struct AppendSession<'a> {
    log: LogWriter,
    producer: Option<&'a str>,
    epoch: u64,
    base_sequences: Vec<u64>,
    appended: usize,
    deduplicated: usize,
}

impl<'a> AppendSession<'a> {
    fn open(dir: &Path, producer: Option<&'a str>, epoch: u64) -> Result<Self> {
        if let Some(id) = producer {
            validate_producer_id(id)?;
        }
        let log = LogWriter::open(dir)?;
        let partitions = log.info().partitions as usize;
        Ok(Self {
            log,
            producer,
            epoch,
            base_sequences: vec![0u64; partitions],
            appended: 0,
            deduplicated: 0,
        })
    }

    /// Compares the start of `input` with what the producer has stored, before anything is
    /// appended. Copies the lines that it reads to `copy`.
    fn check_retry(
        &self,
        input: &mut dyn BufRead,
        key_field: &str,
        copy: &mut dyn Write,
    ) -> Result<()> {
        let Some(producer_id) = self.producer else {
            return Ok(());
        };
        let mut check = self.log.check_retry(producer_id, self.epoch)?;
        let mut line = Vec::new();
        while !check.is_complete() {
            line.clear();
            if input.read_until(b'\n', &mut line)? == 0 {
                break;
            }
            copy.write_all(&line)?;
            let text = line.strip_suffix(b"\n").unwrap_or(&line);
            let text = text.strip_suffix(b"\r").unwrap_or(text);
            // An invalid line ends the input. It is reported once the lines before it are appended.
            let Ok(text) = std::str::from_utf8(text) else {
                break;
            };
            if text.trim().is_empty() {
                continue;
            }
            let Ok(key) = event_key(text, key_field) else {
                break;
            };
            check.add(key.as_bytes(), text.as_bytes())?;
        }
        check.finish()
    }

    /// What has become of the lines that were flushed. Counts the skipped ones, too, as a user
    /// needs to know how far the input is in the log.
    fn progress(&self, before: &str) -> String {
        let (appended, skipped) = (self.appended, self.deduplicated);
        match skipped {
            0 if before.is_empty() => format!("{appended} lines were appended"),
            0 => format!("the {appended} lines {before}were appended"),
            _ => format!(
                "all {} lines {before}(not counting blank ones) are in the log: {appended} \
                 appended now, {skipped} already there. To go on, run the same command again: \
                 it skips them",
                appended + skipped
            ),
        }
    }

    fn flush(&mut self, batch: &mut Vec<(String, String)>) -> Result<()> {
        if batch.is_empty() {
            return Ok(());
        }
        let result = match self.producer {
            None => self.log.append(batch).map(|_| (batch.len(), 0)),
            Some(producer_id) => self
                .log
                .append_from_producer(producer_id, self.epoch, &self.base_sequences, batch)
                .map(|outcome| (outcome.appended, outcome.deduplicated)),
        };
        let (appended, deduplicated) = result.map_err(|e| {
            CascadeError::Stream(format!(
                "{e}; before that, {}. Some of the next {} may be in the log, too",
                self.progress(""),
                batch.len()
            ))
        })?;
        let partitions = self.log.info().partitions;
        for (key, _) in batch.iter() {
            self.base_sequences[partition_of(key.as_bytes(), partitions) as usize] += 1;
        }
        self.appended += appended;
        self.deduplicated += deduplicated;
        batch.clear();
        Ok(())
    }
}

/// Opens the input, after `session` has checked that it is a retry if its producer has stored
/// records before.
fn open_input(
    input: &Path,
    session: &AppendSession<'_>,
    key_field: &str,
) -> Result<Box<dyn BufRead>> {
    let stored = match session.producer {
        Some(id) => session.log.producer_next_sequences(id, session.epoch)?,
        None => Vec::new(),
    };
    let is_retry = stored.iter().any(|next| *next > 0);
    let mut lines: Box<dyn BufRead> = if input == Path::new("-") {
        Box::new(std::io::stdin().lock())
    } else {
        let mut file = File::open(input)?;
        if is_retry && file.metadata()?.is_file() {
            let mut start = BufReader::new(&file);
            session.check_retry(&mut start, key_field, &mut std::io::sink())?;
            file.rewind()?;
            return Ok(Box::new(BufReader::new(file)));
        }
        Box::new(BufReader::new(file))
    };
    if !is_retry {
        return Ok(lines);
    }
    // A pipe cannot be read twice.
    let mut copy = std::io::BufWriter::new(tempfile::tempfile()?);
    session.check_retry(&mut lines, key_field, &mut copy)?;
    let mut copy = copy.into_inner().map_err(|e| e.into_error())?;
    copy.rewind()?;
    Ok(Box::new(BufReader::new(copy).chain(lines)))
}

fn append(
    dir: &Path,
    input: &Path,
    key_field: &str,
    batch_size: usize,
    producer: Option<&str>,
    epoch: u64,
) -> Result<()> {
    let mut session = AppendSession::open(dir, producer, epoch)?;
    let lines = open_input(input, &session, key_field)?;
    let mut batch: Vec<(String, String)> = Vec::new();
    let mut batch_bytes = 0usize;
    for (i, line) in lines.lines().enumerate() {
        let entry = line.map_err(CascadeError::from).and_then(|line| {
            if line.trim().is_empty() {
                return Ok(None);
            }
            Ok(Some((event_key(&line, key_field)?, line)))
        });
        match entry {
            Ok(None) => continue,
            Ok(Some((key, line))) => {
                batch_bytes += key.len() + line.len();
                batch.push((key, line));
            }
            Err(e) => {
                session.flush(&mut batch)?;
                return Err(CascadeError::Stream(format!(
                    "line {}: {e}; {}",
                    i + 1,
                    session.progress("before it ")
                )));
            }
        }
        if batch.len() >= batch_size || batch_bytes >= MAX_BATCH_BYTES {
            session.flush(&mut batch)?;
            batch_bytes = 0;
        }
    }
    session.flush(&mut batch)?;
    if session.deduplicated == 0 {
        println!("Appended {} records", session.appended);
    } else {
        println!(
            "Appended {} records ({} duplicates skipped)",
            session.appended, session.deduplicated
        );
    }
    Ok(())
}

/// The value of `key_field` in an event: a CDC envelope, or a plain JSON object.
fn event_key(line: &str, key_field: &str) -> Result<String> {
    let event: serde_json::Value = serde_json::from_str(line)?;
    let images = if event.get("op").is_some() && event.get("ts_ms").is_some() {
        vec![event.get("before"), event.get("after")]
    } else {
        vec![Some(&event)]
    };
    let mut keys = images
        .into_iter()
        .flatten()
        .filter(|image| !image.is_null())
        .map(|image| image.get(key_field).filter(|v| !v.is_null()));
    let missing = || CascadeError::Stream(format!("missing key field '{key_field}'"));
    let key = keys.next().flatten().ok_or_else(missing)?;
    // An update across partitions could overtake others.
    if let Some(after) = keys.next()
        && after.ok_or_else(missing)? != key
    {
        return Err(CascadeError::Stream(format!(
            "the update changes the key field '{key_field}'; write it as a delete and an insert"
        )));
    }
    Ok(Scalar::from_json(key).to_key_string())
}

fn describe(dir: &Path) -> Result<()> {
    let log = LogReader::open(dir)?;
    let info = log.info();
    println!(
        "Log {}: {} partitions, segments of {} bytes",
        info.id, info.partitions, info.segment_bytes
    );
    let mut ends = Vec::new();
    for partition in 0..info.partitions {
        let (start, end) = log.offsets(partition)?;
        println!("  partition {partition}: offsets {start} to {end}");
        ends.push(end);
    }
    for (group, offsets) in group_offsets(dir)? {
        let lag: u64 = ends
            .iter()
            .zip(&offsets)
            .map(|(e, o)| e.saturating_sub(*o))
            .sum();
        println!("Group {group}: at {offsets:?}, {lag} records behind");
    }
    for (producer, states) in producer_states(dir)? {
        let parts: Vec<String> = states
            .iter()
            .map(|(p, epoch, next_seq)| format!("p{p}(epoch={epoch}, next_seq={next_seq})"))
            .collect();
        println!("Producer {producer}: {}", parts.join(", "));
    }
    Ok(())
}
