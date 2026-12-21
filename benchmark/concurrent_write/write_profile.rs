//! Per-thread timestamps for the concurrent_write benchmark. Never aggregate under write_lock.
use std::cell::Cell;
use std::time::{Duration, Instant};

macro_rules! write_mark {
    ($point:ident) => {
        crate::write_profile::mark(crate::write_profile::Point::$point);
    };
}

pub(crate) enum Point {
    Enter,
    BeforeLock,
    Locked,
    Prepared,
    Validated,
    Inserted,
    BeforePublish,
    Published,
}

const POINTS: usize = Point::Published as usize + 1;
thread_local! {
    static MARKS: [Cell<Option<Instant>>; POINTS] = const { [const { Cell::new(None) }; POINTS] };
}

#[inline]
pub(crate) fn mark(point: Point) {
    MARKS.with(|marks| marks[point as usize].set(Some(Instant::now())));
}

pub struct WriteProfile {
    pub gate: Duration,
    pub wait: Duration,
    pub prepare: Duration,
    pub wal_or_validate: Duration,
    pub insert: Duration,
    pub size_and_freeze: Duration,
    pub publish: Duration,
    pub locked_to_publish: Duration,
}

/// Consume the last successful write on this thread, immediately after the timed put.
pub fn take_write_profile() -> WriteProfile {
    let [
        enter,
        before,
        locked,
        prepared,
        validated,
        inserted,
        publish,
        end,
    ] = MARKS.with(|marks| {
        marks
            .each_ref()
            .map(|m| m.take().expect("missing write probe"))
    });
    WriteProfile {
        gate: before - enter,
        wait: locked - before,
        prepare: prepared - locked,
        wal_or_validate: validated - prepared,
        insert: inserted - validated,
        size_and_freeze: publish - inserted,
        publish: end - publish,
        locked_to_publish: end - locked,
    }
}

#[test]
fn write_probes_partition_the_timed_call() -> anyhow::Result<()> {
    use std::time::Instant;
    let dir = tempfile::tempdir()?;
    let db = crate::MiniLsm::open(
        &dir,
        crate::LsmStorageOptions {
            block_size: 4096,
            target_sst_size: 16 << 20,
            num_memtable_limit: 4,
            compaction_options: crate::CompactionOptions::NoCompaction,
            enable_wal: true,
            serializable: false,
        },
    )?;
    for value in [b"1", b"2"] {
        let start = Instant::now();
        db.put(b"key", value)?;
        let elapsed = start.elapsed();
        let p = take_write_profile();
        assert_eq!(
            p.prepare + p.wal_or_validate + p.insert + p.size_and_freeze + p.publish,
            p.locked_to_publish
        );
        assert!(p.gate + p.wait + p.locked_to_publish <= elapsed);
    }
    db.close()
}
