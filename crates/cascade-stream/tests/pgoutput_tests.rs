use std::cell::RefCell;
use std::collections::HashSet;
use std::rc::Rc;

use cascade_core::{AlignmentMode, CdcOp, OrderedF64, Result, Scalar, StreamRecord};
use cascade_state::LsmConfig;
use cascade_stream::pgoutput::encoder;
use cascade_stream::{
    AggSpec, CdcNormalizerOperator, LateDataConfig, MemorySink, MockPgSlot, PgCdcConfig,
    PgCdcSource, PgColumn, PgLsn, PgOutputDecoder, PgOutputEvent, PgOutputFileSlot, PgPeekBatch,
    PgRelation, PgReplicationSlot, PgTupleCol, PipelineConfig, StreamPipeline, StreamSource,
    WindowAggregateOperator, WindowAssigner, decode_pg_value, decode_records, pg_us_to_unix_ms,
    unix_ms_to_pg_us,
};
use tempfile::TempDir;

fn orders_relation(oid: u32, extra_col: bool) -> PgRelation {
    let mut columns = vec![
        PgColumn {
            flags: 1,
            name: "order_id".to_string(),
            type_oid: 23, // int4
            type_mod: -1,
        },
        PgColumn {
            flags: 0,
            name: "region".to_string(),
            type_oid: 25, // text
            type_mod: -1,
        },
        PgColumn {
            flags: 0,
            name: "amount".to_string(),
            type_oid: 701, // float8
            type_mod: -1,
        },
        PgColumn {
            flags: 0,
            name: "ts".to_string(),
            type_oid: 1184, // timestamptz
            type_mod: -1,
        },
    ];
    if extra_col {
        columns.push(PgColumn {
            flags: 0,
            name: "note".to_string(),
            type_oid: 25,
            type_mod: -1,
        });
    }
    PgRelation {
        oid,
        namespace: "public".to_string(),
        name: "orders".to_string(),
        replica_identity: b'd',
        columns,
    }
}

fn txt(s: &str) -> PgTupleCol {
    PgTupleCol::Text(s.to_string())
}

#[test]
fn lsn_parse_and_display_roundtrip() -> Result<()> {
    let lsn = PgLsn::parse("0/16B6C50")?;
    assert_eq!(lsn.0, 0x16B6C50);
    assert_eq!(lsn.to_string(), "0/16B6C50");

    let hi = PgLsn::parse("1A/0000FF00")?;
    assert_eq!(hi.0, (0x1Au64 << 32) | 0xFF00);
    assert_eq!(hi.to_string(), "1A/FF00");

    assert!(PgLsn::parse("bad").is_err());
    assert!(PgLsn::parse("1/2/3").is_err());
    assert!(PgLsn::parse("ZZ/0").is_err());
    Ok(())
}

#[test]
fn epoch_conversion_roundtrip() {
    let unix_ms = 1_700_000_000_000i64;
    let pg_us = unix_ms_to_pg_us(unix_ms);
    assert_eq!(pg_us_to_unix_ms(pg_us), unix_ms);
    assert_eq!(pg_us_to_unix_ms(0), 946_684_800_000);
}

#[test]
fn decoder_handles_all_v1_messages_and_ddl_update() -> Result<()> {
    let mut dec = PgOutputDecoder::new();
    let rel_v1 = orders_relation(100, false);
    let rel_v2 = orders_relation(100, true);

    assert!(matches!(
        dec.decode_frame(&encoder::encode_begin(PgLsn(100), 1_700_000_000_000, 42))?,
        PgOutputEvent::Begin { xid: 42, .. }
    ));
    assert_eq!(dec.current_tx_xid(), Some(42));

    assert!(matches!(
        dec.decode_frame(&encoder::encode_relation(&rel_v1))?,
        PgOutputEvent::Relation(_)
    ));
    assert_eq!(dec.relation(100).map(|r| r.columns.len()), Some(4));

    assert!(matches!(
        dec.decode_frame(&encoder::encode_origin(PgLsn(50), "pg_origin"))?,
        PgOutputEvent::Origin { .. }
    ));
    assert!(matches!(
        dec.decode_frame(&encoder::encode_type(999, "public", "my_enum"))?,
        PgOutputEvent::Type { oid: 999, .. }
    ));
    assert!(matches!(
        dec.decode_frame(&encoder::encode_message(1, PgLsn(75), "cdc", b"hi"))?,
        PgOutputEvent::Message { .. }
    ));

    // Insert
    let ins = encoder::encode_insert(
        100,
        &[
            txt("1"),
            txt("us"),
            txt("10.5"),
            txt("2024-01-01 00:00:01+00"),
        ],
    );
    assert!(matches!(
        dec.decode_frame(&ins)?,
        PgOutputEvent::Insert { .. }
    ));

    // Update with 'K'
    let upd_k = encoder::encode_update(
        100,
        Some((
            b'K',
            &[
                txt("1"),
                PgTupleCol::Null,
                PgTupleCol::Null,
                PgTupleCol::Null,
            ],
        )),
        &[
            txt("1"),
            txt("eu"),
            txt("20.0"),
            txt("2024-01-01 00:00:02+00"),
        ],
    );
    assert!(matches!(
        dec.decode_frame(&upd_k)?,
        PgOutputEvent::Update {
            old_tuple_kind: Some(b'K'),
            ..
        }
    ));

    // Update with 'O'
    let upd_o = encoder::encode_update(
        100,
        Some((
            b'O',
            &[
                txt("1"),
                txt("eu"),
                txt("20.0"),
                txt("2024-01-01 00:00:02+00"),
            ],
        )),
        &[
            txt("1"),
            txt("eu"),
            txt("30.0"),
            txt("2024-01-01 00:00:03+00"),
        ],
    );
    assert!(matches!(
        dec.decode_frame(&upd_o)?,
        PgOutputEvent::Update {
            old_tuple_kind: Some(b'O'),
            ..
        }
    ));

    // Update without old tuple
    let upd_none = encoder::encode_update(
        100,
        None,
        &[
            txt("1"),
            txt("ap"),
            txt("40.0"),
            txt("2024-01-01 00:00:04+00"),
        ],
    );
    assert!(matches!(
        dec.decode_frame(&upd_none)?,
        PgOutputEvent::Update {
            old_tuple_kind: None,
            old_tuple: None,
            ..
        }
    ));

    // Delete
    let del = encoder::encode_delete(
        100,
        b'K',
        &[
            txt("1"),
            PgTupleCol::Null,
            PgTupleCol::Null,
            PgTupleCol::Null,
        ],
    );
    assert!(matches!(
        dec.decode_frame(&del)?,
        PgOutputEvent::Delete {
            old_tuple_kind: b'K',
            ..
        }
    ));

    // DDL ALTER TABLE re-emits Relation with updated column count.
    dec.decode_frame(&encoder::encode_relation(&rel_v2))?;
    assert_eq!(dec.relation(100).map(|r| r.columns.len()), Some(5));

    // Truncate
    assert!(matches!(
        dec.decode_frame(&encoder::encode_truncate(1, &[100]))?,
        PgOutputEvent::Truncate { options: 1, .. }
    ));

    // Commit clears tx state
    assert!(matches!(
        dec.decode_frame(&encoder::encode_commit(
            0,
            PgLsn(100),
            PgLsn(110),
            1_700_000_001_000
        ))?,
        PgOutputEvent::Commit {
            end_lsn: PgLsn(110),
            ..
        }
    ));
    assert_eq!(dec.current_tx_xid(), None);
    Ok(())
}

#[test]
fn postgres_type_decoding_special_values_and_toast() -> Result<()> {
    let col = |name: &str, type_oid: u32| PgColumn {
        flags: 0,
        name: name.to_string(),
        type_oid,
        type_mod: -1,
    };

    // Unchanged TOAST must return Ok(None), NOT Scalar::Null.
    assert_eq!(
        decode_pg_value(&col("body", 25), &PgTupleCol::UnchangedToast)?,
        None
    );
    assert_eq!(
        decode_pg_value(&col("body", 25), &PgTupleCol::Null)?,
        Some(Scalar::Null)
    );

    assert_eq!(
        decode_pg_value(&col("b", 16), &txt("t"))?,
        Some(Scalar::Bool(true))
    );
    assert_eq!(
        decode_pg_value(&col("b", 16), &txt("f"))?,
        Some(Scalar::Bool(false))
    );
    assert_eq!(
        decode_pg_value(&col("i", 20), &txt("-42"))?,
        Some(Scalar::Int64(-42))
    );
    assert_eq!(
        decode_pg_value(&col("f", 701), &txt("NaN"))?,
        Some(Scalar::Float64(OrderedF64(f64::NAN)))
    );
    assert_eq!(
        decode_pg_value(&col("f", 701), &txt("Infinity"))?,
        Some(Scalar::Float64(OrderedF64(f64::INFINITY)))
    );
    assert_eq!(
        decode_pg_value(&col("f", 701), &txt("-Infinity"))?,
        Some(Scalar::Float64(OrderedF64(f64::NEG_INFINITY)))
    );
    assert_eq!(
        decode_pg_value(&col("n", 1700), &txt("12.5"))?,
        Some(Scalar::Float64(OrderedF64(12.5)))
    );
    assert_eq!(
        decode_pg_value(&col("d", 1082), &txt("1970-01-02"))?,
        Some(Scalar::TimestampMs(86_400_000))
    );
    assert_eq!(
        decode_pg_value(&col("ts", 1114), &txt("1970-01-01 00:00:05.250"))?,
        Some(Scalar::TimestampMs(5_250))
    );
    assert_eq!(
        decode_pg_value(&col("tstz", 1184), &txt("1970-01-01 00:00:05.5+00"))?,
        Some(Scalar::TimestampMs(5_500))
    );
    Ok(())
}

#[test]
fn unchanged_toast_on_required_column_errors() -> Result<()> {
    let rel = orders_relation(10, false);
    let frames = vec![
        (PgLsn(1), encoder::encode_begin(PgLsn(10), 1_000, 1)),
        (PgLsn(2), encoder::encode_relation(&rel)),
        (
            PgLsn(3),
            encoder::encode_insert(
                10,
                &[
                    txt("1"),
                    PgTupleCol::UnchangedToast, // key_field!
                    txt("10.0"),
                    txt("1970-01-01 00:00:01+00"),
                ],
            ),
        ),
        (
            PgLsn(4),
            encoder::encode_commit(0, PgLsn(10), PgLsn(20), 1_000),
        ),
    ];
    let slot = MockPgSlot::new(frames);
    let mut src = PgCdcSource::new("pg", slot, PgCdcConfig::new("region"));
    let err = src.next_record();
    assert!(err.is_err());
    assert!(
        err.err()
            .is_some_and(|e| e.to_string().contains("unchanged TOAST"))
    );
    Ok(())
}

#[test]
fn truncate_errors_so_state_cannot_diverge() -> Result<()> {
    let rel = orders_relation(10, false);
    let frames = vec![
        (PgLsn(1), encoder::encode_begin(PgLsn(10), 1_000, 1)),
        (PgLsn(2), encoder::encode_relation(&rel)),
        (PgLsn(3), encoder::encode_truncate(0, &[10])),
        (
            PgLsn(4),
            encoder::encode_commit(0, PgLsn(10), PgLsn(20), 1_000),
        ),
    ];
    let slot = MockPgSlot::new(frames);
    let mut src = PgCdcSource::new("pg", slot, PgCdcConfig::new("region"));
    assert!(src.next_record().is_err());
    Ok(())
}

#[test]
fn slot_lsn_advances_only_on_durable_checkpoint_at_tx_boundaries() -> Result<()> {
    let rel = orders_relation(10, false);
    let frames = vec![
        // Tx 1: 2 inserts, end_lsn = 100
        (PgLsn(10), encoder::encode_begin(PgLsn(90), 1_000, 1)),
        (PgLsn(11), encoder::encode_relation(&rel)),
        (
            PgLsn(12),
            encoder::encode_insert(
                10,
                &[
                    txt("1"),
                    txt("us"),
                    txt("10.0"),
                    txt("1970-01-01 00:00:01+00"),
                ],
            ),
        ),
        (
            PgLsn(13),
            encoder::encode_insert(
                10,
                &[
                    txt("2"),
                    txt("us"),
                    txt("20.0"),
                    txt("1970-01-01 00:00:02+00"),
                ],
            ),
        ),
        (
            PgLsn(14),
            encoder::encode_commit(0, PgLsn(90), PgLsn(100), 1_000),
        ),
        // Tx 2: 1 insert, end_lsn = 200
        (PgLsn(20), encoder::encode_begin(PgLsn(190), 2_000, 2)),
        (
            PgLsn(21),
            encoder::encode_insert(
                10,
                &[
                    txt("3"),
                    txt("eu"),
                    txt("30.0"),
                    txt("1970-01-01 00:00:03+00"),
                ],
            ),
        ),
        (
            PgLsn(22),
            encoder::encode_commit(0, PgLsn(190), PgLsn(200), 2_000),
        ),
    ];

    let slot = MockPgSlot::new(frames).with_wal_flush_lsn(PgLsn(300));
    let cfg = PgCdcConfig::new("region").with_event_time_column("ts");
    let mut src = PgCdcSource::new("pg", slot, cfg);

    // Read 1 record (mid-tx 1). Slot must NOT advance.
    let r1 = src.next_record()?;
    assert!(r1.is_some());
    assert!(src.slot().advanced_lsns.is_empty());

    // Commit at offset 1 (mid-tx 1). Slot must STILL NOT advance!
    src.on_checkpoint_committed(1, 1)?;
    assert!(src.slot().advanced_lsns.is_empty());

    // Read record 2 (end of tx 1) and record 3 (tx 2). Still no advance during next_record.
    assert!(src.next_record()?.is_some());
    assert!(src.next_record()?.is_some());
    assert!(src.slot().advanced_lsns.is_empty());

    // Commit at offset 2 (simulating unaligned checkpoint where current_offset=3 > committed=2).
    // Slot must advance to 100 ONLY (NOT 200!).
    src.on_checkpoint_committed(2, 2)?;
    assert_eq!(src.slot().advanced_lsns, vec![PgLsn(100)]);

    // Commit at offset 3 -> advances to 200.
    src.on_checkpoint_committed(3, 3)?;
    assert_eq!(src.slot().advanced_lsns, vec![PgLsn(100), PgLsn(200)]);

    // EOF observes idle wal_flush_lsn=300; committing at offset 3 advances idle slot to 300.
    assert!(src.next_record()?.is_none());
    src.on_checkpoint_committed(4, 3)?;
    assert_eq!(
        src.slot().advanced_lsns,
        vec![PgLsn(100), PgLsn(200), PgLsn(300)]
    );
    Ok(())
}

/// What Postgres keeps of a slot. A new session gets the transactions that end after the
/// confirmed LSN, and no others.
#[derive(Default)]
struct Server {
    /// End LSN and frames of each transaction.
    transactions: Vec<(PgLsn, Vec<Vec<u8>>)>,
    confirmed: PgLsn,
    flushed: PgLsn,
}

impl Server {
    /// Adds a transaction that ends at `end` and inserts orders with these ids.
    fn insert(&mut self, end: u64, ids: &[u32]) {
        let end = PgLsn(end);
        let mut frames = vec![
            encoder::encode_begin(end, 1_000, 1),
            encoder::encode_relation(&orders_relation(10, false)),
        ];
        for id in ids {
            let values = [
                txt(&id.to_string()),
                txt("us"),
                txt("1.0"),
                txt("1970-01-01 00:00:01+00"),
            ];
            frames.push(encoder::encode_insert(10, &values));
        }
        frames.push(encoder::encode_commit(0, end, end, 1_000));
        self.transactions.push((end, frames));
        self.flushed = end;
    }
}

struct Session {
    server: Rc<RefCell<Server>>,
    sent: PgLsn,
}

impl PgReplicationSlot for Session {
    fn peek_changes(&mut self, _max_frames: usize) -> Result<PgPeekBatch> {
        let server = self.server.borrow_mut();
        let from = self.sent.max(server.confirmed);
        let next = server.transactions.iter().find(|(end, _)| *end > from);
        let frames = match next {
            Some((end, frames)) => {
                self.sent = *end;
                frames.iter().map(|frame| (*end, frame.clone())).collect()
            }
            None => Vec::new(),
        };
        Ok(PgPeekBatch {
            frames,
            wal_flush_lsn: server.flushed,
        })
    }

    fn advance_slot(&mut self, confirmed_lsn: PgLsn) -> Result<()> {
        self.server.borrow_mut().confirmed = confirmed_lsn;
        Ok(())
    }

    fn confirmed_flush_lsn(&mut self) -> Result<PgLsn> {
        Ok(self.server.borrow_mut().confirmed)
    }
}

fn connect(server: &Rc<RefCell<Server>>) -> PgCdcSource<Session> {
    let session = Session {
        server: server.clone(),
        sent: PgLsn(0),
    };
    let config = PgCdcConfig::new("order_id").with_event_time_column("ts");
    PgCdcSource::new("pg", session, config)
}

fn read(src: &mut PgCdcSource<Session>, max: usize) -> Result<Vec<String>> {
    let mut keys = Vec::new();
    while keys.len() < max
        && let Some(rec) = src.next_record()?
    {
        keys.push(rec.key);
    }
    Ok(keys)
}

#[test]
fn restart_continues_after_what_the_slot_has_dropped() -> Result<()> {
    let server = Rc::new(RefCell::new(Server::default()));
    server.borrow_mut().insert(100, &[1]);
    server.borrow_mut().insert(200, &[2, 3]);

    let mut src = connect(&server);
    assert_eq!(read(&mut src, 9)?, ["1", "2", "3"]);
    let (offset, state) = (src.current_offset(), src.checkpoint_state()?);
    src.on_checkpoint_committed(1, offset)?;
    assert_eq!(server.borrow_mut().confirmed, PgLsn(200));

    server.borrow_mut().insert(300, &[4]);
    server.borrow_mut().insert(400, &[5, 6]);
    let mut src = connect(&server);
    src.restore(offset, state.as_deref())?;
    let first = src.next_record()?;
    assert_eq!(
        first.map(|r| (r.key, r.sequence_id)),
        Some(("4".to_string(), 4))
    );
    assert_eq!(read(&mut src, 9)?, ["5", "6"]);
    assert_eq!(src.current_offset(), 6);
    Ok(())
}

#[test]
fn restart_continues_within_a_transaction() -> Result<()> {
    let server = Rc::new(RefCell::new(Server::default()));
    server.borrow_mut().insert(100, &[1, 2]);
    server.borrow_mut().insert(200, &[3, 4, 5]);

    let mut src = connect(&server);
    assert_eq!(read(&mut src, 4)?, ["1", "2", "3", "4"]);
    let state = src.checkpoint_state()?;
    src.on_checkpoint_committed(1, 4)?;
    // The second transaction is still needed.
    assert_eq!(server.borrow_mut().confirmed, PgLsn(100));

    let mut src = connect(&server);
    src.restore(4, state.as_deref())?;
    assert_eq!(read(&mut src, 9)?, ["5"]);
    Ok(())
}

#[test]
fn restore_finishes_a_slot_advance_that_a_crash_prevented() -> Result<()> {
    let server = Rc::new(RefCell::new(Server::default()));
    server.borrow_mut().insert(100, &[1]);
    server.borrow_mut().insert(200, &[2]);

    let mut src = connect(&server);
    assert_eq!(read(&mut src, 1)?, ["1"]);
    let state = src.checkpoint_state()?;

    let mut src = connect(&server);
    src.restore(1, state.as_deref())?;
    assert_eq!(server.borrow_mut().confirmed, PgLsn(100));
    assert_eq!(read(&mut src, 9)?, ["2"]);
    Ok(())
}

#[test]
fn restore_refuses_to_leave_a_gap() -> Result<()> {
    let server = Rc::new(RefCell::new(Server::default()));
    server.borrow_mut().insert(100, &[1]);
    server.borrow_mut().insert(200, &[2]);

    let mut src = connect(&server);
    read(&mut src, 1)?;
    let older = src.checkpoint_state()?;
    src.on_checkpoint_committed(1, 1)?;
    read(&mut src, 1)?;
    src.checkpoint_state()?;
    src.on_checkpoint_committed(2, 2)?;

    // Record 2 is no longer in the slot, and was not in the first checkpoint.
    assert!(connect(&server).restore(1, older.as_deref()).is_err());
    // A checkpoint from before positions were stored.
    assert!(connect(&server).restore_offset(2).is_err());
    Ok(())
}

#[test]
fn a_slot_in_use_before_can_be_restored_from_the_first_checkpoint() -> Result<()> {
    let server = Rc::new(RefCell::new(Server::default()));
    server.borrow_mut().insert(100, &[1]);
    server.borrow_mut().confirmed = PgLsn(100);

    let state = connect(&server).checkpoint_state()?;
    server.borrow_mut().insert(200, &[2]);
    let mut src = connect(&server);
    src.restore(0, state.as_deref())?;
    assert_eq!(read(&mut src, 9)?, ["2"]);
    Ok(())
}

#[test]
fn slot_does_not_get_ahead_of_the_position_in_the_checkpoint() -> Result<()> {
    let server = Rc::new(RefCell::new(Server::default()));
    server.borrow_mut().insert(100, &[1]);
    server.borrow_mut().flushed = PgLsn(500);

    let mut src = connect(&server);
    assert_eq!(read(&mut src, 1)?, ["1"]);
    let state = src.checkpoint_state()?;
    // An unaligned checkpoint reads on before it is committed, here up to the idle LSN.
    assert!(src.next_record()?.is_none());
    src.on_checkpoint_committed(1, 1)?;
    assert_eq!(server.borrow_mut().confirmed, PgLsn(100));
    connect(&server).restore(1, state.as_deref())?;

    let state = src.checkpoint_state()?;
    src.on_checkpoint_committed(2, 1)?;
    assert_eq!(server.borrow_mut().confirmed, PgLsn(500));
    server.borrow_mut().insert(600, &[2]);
    let mut src = connect(&server);
    src.restore(1, state.as_deref())?;
    assert_eq!(read(&mut src, 9)?, ["2"]);
    Ok(())
}

#[test]
fn pipeline_restart_counts_every_row_once() -> Result<()> {
    for mode in [AlignmentMode::Aligned, AlignmentMode::Unaligned] {
        let tmp = TempDir::new()?;
        let server = Rc::new(RefCell::new(Server::default()));
        let mut count = None;
        for run in 0..3u32 {
            let ids: Vec<u32> = (run * 5..run * 5 + 5).collect();
            let end = u64::from(run) * 1_000;
            server.borrow_mut().insert(end + 100, &ids[..3]);
            server.borrow_mut().insert(end + 200, &ids[3..]);

            let config = PgCdcConfig::new("region").with_event_time_column("ts");
            let session = Session {
                server: server.clone(),
                sent: PgLsn(0),
            };
            let op = WindowAggregateOperator::new(
                "win",
                tmp.path().join("state"),
                LsmConfig::default(),
                "region",
                WindowAssigner::tumbling(10_000),
                vec![AggSpec::count("cnt")],
                LateDataConfig::default(),
                1,
            )?;
            let mut pipe = StreamPipeline::new(
                PipelineConfig {
                    checkpoint_mode: mode,
                    checkpoint_every_n_records: 2,
                    max_out_of_orderness_ms: 0,
                    max_retained_checkpoints: 2,
                },
                vec![Box::new(PgCdcSource::new("pg", session, config))],
                op,
                Box::new(MemorySink::new("sink")),
                None,
                tmp.path().join("ckpt"),
            )?;
            assert_eq!(pipe.restore_from_latest_checkpoint()?.is_some(), run > 0);
            // Ends within a transaction, after the last checkpoint.
            pipe.run_until_eof()?;
            let (_, mut sink, _) = pipe.into_parts();
            let out: Vec<StreamRecord> = decode_records(&sink.on_checkpoint_barrier(99)?)?;
            count = out.last().and_then(|r| r.payload.get_i64("cnt"));
        }
        assert_eq!(count, Some(15), "{mode:?}");
    }
    Ok(())
}

#[test]
fn table_filter_and_file_source_roundtrip() -> Result<()> {
    let tmp = TempDir::new()?;
    let path = tmp.path().join("wal.pgbin");
    let orders = orders_relation(10, false);
    let audit = PgRelation {
        oid: 20,
        namespace: "public".to_string(),
        name: "audit".to_string(),
        replica_identity: b'd',
        columns: vec![PgColumn {
            flags: 1,
            name: "id".to_string(),
            type_oid: 23,
            type_mod: -1,
        }],
    };
    let frames = vec![
        (PgLsn(1), encoder::encode_begin(PgLsn(50), 1_000, 1)),
        (PgLsn(2), encoder::encode_relation(&orders)),
        (PgLsn(3), encoder::encode_relation(&audit)),
        (PgLsn(4), encoder::encode_insert(20, &[txt("99")])),
        (
            PgLsn(5),
            encoder::encode_insert(
                10,
                &[
                    txt("1"),
                    txt("us"),
                    txt("15.0"),
                    txt("1970-01-01 00:00:01+00"),
                ],
            ),
        ),
        (
            PgLsn(6),
            encoder::encode_commit(0, PgLsn(50), PgLsn(60), 1_000),
        ),
    ];
    std::fs::write(&path, encoder::pack_frames(&frames))?;

    let mut filter = HashSet::new();
    filter.insert("public.orders".to_string());
    let cfg = PgCdcConfig::new("region")
        .with_table_filter(filter)
        .with_event_time_column("ts");
    let slot = PgOutputFileSlot::open(&path)?;
    let mut src = PgCdcSource::new("pgfile", slot, cfg);

    let rec = src.next_record()?;
    assert_eq!(rec.as_ref().map(|r| r.key.as_str()), Some("us"));
    assert_eq!(rec.as_ref().map(|r| r.event_time_ms), Some(1_000));
    assert!(src.next_record()?.is_none());
    src.on_checkpoint_committed(1, 1)?;
    assert_eq!(src.slot().confirmed_lsn(), PgLsn(60));
    Ok(())
}

#[test]
fn pipeline_unaligned_checkpoint_gates_slot_lsn_safely() -> Result<()> {
    let tmp = TempDir::new()?;
    let rel = orders_relation(10, false);
    let frames = vec![
        (PgLsn(1), encoder::encode_begin(PgLsn(90), 1_000, 1)),
        (PgLsn(2), encoder::encode_relation(&rel)),
        (
            PgLsn(3),
            encoder::encode_insert(
                10,
                &[
                    txt("1"),
                    txt("us"),
                    txt("10.0"),
                    txt("1970-01-01 00:00:01+00"),
                ],
            ),
        ),
        (
            PgLsn(4),
            encoder::encode_commit(0, PgLsn(90), PgLsn(100), 1_000),
        ),
        (PgLsn(5), encoder::encode_begin(PgLsn(190), 2_000, 2)),
        (
            PgLsn(6),
            encoder::encode_update(
                10,
                Some((
                    b'K',
                    &[
                        txt("1"),
                        PgTupleCol::Null,
                        PgTupleCol::Null,
                        PgTupleCol::Null,
                    ],
                )),
                &[
                    txt("1"),
                    txt("us"),
                    txt("25.0"),
                    txt("1970-01-01 00:00:01+00"),
                ],
            ),
        ),
        (
            PgLsn(7),
            encoder::encode_commit(0, PgLsn(190), PgLsn(200), 2_000),
        ),
    ];

    let cfg = PgCdcConfig::new("region")
        .with_primary_key("order_id")
        .with_event_time_column("ts");
    let src = PgCdcSource::new("pg", MockPgSlot::new(frames), cfg);

    let op = WindowAggregateOperator::new(
        "win",
        tmp.path().join("state"),
        LsmConfig::default(),
        "region",
        WindowAssigner::tumbling(10_000),
        vec![AggSpec::count("cnt"), AggSpec::sum("revenue", "amount")],
        LateDataConfig::default(),
        1,
    )?;
    let norm = CdcNormalizerOperator::new(
        "norm",
        tmp.path().join("norm"),
        LsmConfig::default(),
        "order_id",
    )?;
    let mut pipe = StreamPipeline::new(
        PipelineConfig {
            checkpoint_mode: AlignmentMode::Unaligned,
            checkpoint_every_n_records: 0,
            max_out_of_orderness_ms: 0,
            max_retained_checkpoints: 2,
        },
        vec![Box::new(src)],
        op,
        Box::new(MemorySink::new("sink")),
        None,
        tmp.path().join("ckpt"),
    )?
    .with_normalizer(norm);

    pipe.run_until_eof()?;
    pipe.trigger_checkpoint()?;
    let (_, mut sink, _) = pipe.into_parts();
    let out: Vec<StreamRecord> = decode_records(&sink.on_checkpoint_barrier(9)?)?;
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].op, CdcOp::Insert);
    assert_eq!(out[0].payload.get_i64("cnt"), Some(1));
    assert_eq!(out[0].payload.get_f64("revenue"), Some(25.0));
    Ok(())
}
