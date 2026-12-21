//! Run the coordinator with controlled installers without adding hooks to the engine.
#[path = "../src/db/ordered_write.rs"]
mod ordered_write;

use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use anyhow::{Result, bail};
use ordered_write::WriteOrder;

const TIMEOUT: Duration = Duration::from_secs(5);

#[test]
fn later_batch_installs_but_cannot_publish_or_return_across_a_gap() {
    for rotate in [false, true] {
        let order = WriteOrder::new(41);
        let visible = AtomicU64::new(41);
        let (started, first) = mpsc::channel();
        let (resume, release) = mpsc::channel();
        let (installed, second) = mpsc::channel();
        let (finished, result) = mpsc::channel();
        let rotations = AtomicU64::new(0);
        let freeze = || {
            assert!(rotate);
            assert_eq!(visible.load(SeqCst), 41);
            rotations.fetch_add(1, SeqCst);
            Ok(())
        };
        let publish = |ts| {
            visible.store(ts, SeqCst);
        };
        thread::scope(|scope| {
            let order = &order;
            let slow = scope.spawn(move || {
                order.submit(
                    |ts| {
                        assert_eq!(ts, 42);
                        Ok(move || {
                            started.send(()).unwrap();
                            release.recv_timeout(TIMEOUT).unwrap();
                            false
                        })
                    },
                    freeze,
                    publish,
                )
            });
            first.recv_timeout(TIMEOUT).unwrap();
            scope.spawn(move || {
                let outcome = order.submit(
                    |ts| {
                        assert_eq!(ts, 43);
                        Ok(|| {
                            installed.send(()).unwrap();
                            rotate
                        })
                    },
                    freeze,
                    publish,
                );
                finished.send(outcome).unwrap();
            });
            second.recv_timeout(TIMEOUT).unwrap();
            assert!(matches!(
                result.recv_timeout(Duration::from_millis(30)),
                Err(mpsc::RecvTimeoutError::Timeout)
            ));
            assert_eq!(visible.load(SeqCst), 41);
            assert_eq!(rotations.load(SeqCst), 0);
            resume.send(()).unwrap();
            assert_eq!(slow.join().unwrap().unwrap(), 42);
            assert_eq!(result.recv_timeout(TIMEOUT).unwrap().unwrap(), 43);
        });
        assert_eq!(visible.load(SeqCst), 43);
        assert_eq!(rotations.load(SeqCst), u64::from(rotate));
        assert_eq!(order.barrier(|| Ok(visible.load(SeqCst))).unwrap(), 43);
    }
}

#[test]
fn failed_append_stops_admission_but_does_not_cancel_earlier_writes() {
    let order = WriteOrder::new(0);
    let (entered, first) = mpsc::channel();
    let (resume, release) = mpsc::channel();
    let visible = AtomicU64::new(0);
    let publish = |ts| {
        visible.store(ts, SeqCst);
    };
    thread::scope(|scope| {
        let order = &order;
        let slow = scope.spawn(move || {
            order.submit(
                |_| {
                    Ok(move || {
                        entered.send(()).unwrap();
                        release.recv_timeout(TIMEOUT).unwrap();
                        false
                    })
                },
                || Ok(()),
                publish,
            )
        });
        first.recv_timeout(TIMEOUT).unwrap();
        let failed = order.submit(
            |ts| -> Result<fn() -> bool> {
                assert_eq!(ts, 2);
                bail!("WAL append failed")
            },
            || Ok(()),
            publish,
        );
        assert!(failed.is_err());
        assert_eq!(visible.load(SeqCst), 0);
        resume.send(()).unwrap();
        assert_eq!(slow.join().unwrap().unwrap(), 1);
    });
    assert_eq!(visible.load(SeqCst), 1);
    assert!(order.submit(|_| Ok(|| false), || Ok(()), publish).is_err());
}

#[test]
fn rotation_failure_wakes_later_writers_without_publishing() {
    let order = WriteOrder::new(3);
    let (entered, first) = mpsc::channel();
    let (resume, release) = mpsc::channel();
    thread::scope(|scope| {
        let order = &order;
        let slow = scope.spawn(move || {
            order.submit(
                |_| {
                    Ok(move || {
                        entered.send(()).unwrap();
                        release.recv_timeout(TIMEOUT).unwrap();
                        true
                    })
                },
                || bail!("rotation failed"),
                |_| panic!("unexpected publication"),
            )
        });
        first.recv_timeout(TIMEOUT).unwrap();
        let later = order.submit(
            |_| {
                Ok(|| {
                    resume.send(()).unwrap();
                    false
                })
            },
            || bail!("rotation failed"),
            |_| panic!("unexpected publication"),
        );
        assert!(later.is_err());
        assert!(slow.join().unwrap().is_err());
    });
    assert!(order.barrier(|| Ok(())).is_err());
}

#[test]
fn installer_panic_does_not_leave_a_gap_that_can_be_reused() {
    let order = WriteOrder::new(7);
    let outcome = thread::scope(|scope| {
        scope
            .spawn(|| {
                order.submit(
                    |_| Ok(|| panic!("installation failed")),
                    || Ok(()),
                    |_| panic!("unexpected publication"),
                )
            })
            .join()
    });
    assert!(outcome.is_err());
    assert!(
        order
            .submit(
                |_| Ok(|| false),
                || Ok(()),
                |_| panic!("unexpected publication")
            )
            .is_err()
    );
    assert!(order.barrier(|| Ok(())).is_err());
}

#[test]
fn publication_can_finish_while_the_next_wal_append_is_blocked() {
    let order = WriteOrder::new(40);
    let (started, installing) = mpsc::channel();
    let (appending, next_append) = mpsc::channel();
    let (published, visible) = mpsc::channel();
    thread::scope(|scope| {
        let order = &order;
        let first = scope.spawn(move || {
            order.submit(
                |_| {
                    Ok(move || {
                        started.send(()).unwrap();
                        next_append.recv_timeout(TIMEOUT).unwrap();
                        false
                    })
                },
                || unreachable!(),
                |ts| published.send(ts).unwrap(),
            )
        });
        installing.recv_timeout(TIMEOUT).unwrap();
        let second = order.submit(
            |ts| {
                assert_eq!(ts, 42);
                appending.send(()).unwrap();
                assert_eq!(visible.recv_timeout(TIMEOUT).unwrap(), 41);
                Ok(|| false)
            },
            || unreachable!(),
            |ts| assert_eq!(ts, 42),
        );
        assert_eq!(first.join().unwrap().unwrap(), 41);
        assert_eq!(second.unwrap(), 42);
    });
}

#[test]
fn manual_flush_drains_even_when_no_installer_has_reported_completion() {
    let order = WriteOrder::new(0);
    let (started, installing) = mpsc::channel();
    let (resume, release) = mpsc::channel();
    let (flushed, done) = mpsc::channel();
    let visible = AtomicU64::new(0);
    thread::scope(|scope| {
        let order = &order;
        let visible = &visible;
        let writer = scope.spawn(move || {
            order.submit(
                |_| {
                    Ok(move || {
                        started.send(()).unwrap();
                        release.recv_timeout(TIMEOUT).unwrap();
                        true
                    })
                },
                || Ok(()),
                |ts| visible.store(ts, SeqCst),
            )
        });
        installing.recv_timeout(TIMEOUT).unwrap();
        let flush = scope.spawn(move || {
            order.barrier(|| {
                flushed.send(visible.load(SeqCst)).unwrap();
                Ok(())
            })
        });
        assert!(matches!(
            done.recv_timeout(Duration::from_millis(30)),
            Err(mpsc::RecvTimeoutError::Timeout)
        ));
        resume.send(()).unwrap();
        assert_eq!(done.recv_timeout(TIMEOUT).unwrap(), 1);
        assert_eq!(writer.join().unwrap().unwrap(), 1);
        flush.join().unwrap().unwrap();
    });
}

#[test]
fn successful_writers_observe_publication_across_short_and_long_gaps() {
    use std::sync::Barrier;
    use std::sync::atomic::Ordering::Relaxed;

    const WRITERS: usize = 8;
    const ROUNDS: u64 = 500;
    let recovered = u64::from(u32::MAX) - 1;
    let order = WriteOrder::new(recovered);
    let published = AtomicU64::new(recovered);
    let start = Barrier::new(WRITERS);
    thread::scope(|scope| {
        for _ in 0..WRITERS {
            scope.spawn(|| {
                start.wait();
                for _ in 0..ROUNDS {
                    let ts = order
                        .submit(
                            |ts| {
                                Ok(move || {
                                    if ts % 31 == 0 {
                                        thread::yield_now();
                                    }
                                    false
                                })
                            },
                            || unreachable!(),
                            |ts| {
                                thread::yield_now();
                                published.store(ts, Relaxed);
                            },
                        )
                        .unwrap();
                    // Synchronization must come from the coordinator, even
                    // when the caller returns without reacquiring its mutex.
                    assert!(published.load(Relaxed) >= ts);
                }
            });
        }
    });
    assert_eq!(published.load(Relaxed), recovered + WRITERS as u64 * ROUNDS);
}

#[test]
fn publication_stops_at_each_gap_and_wakes_the_next_waiters() {
    let order = WriteOrder::new(0);
    let visible = AtomicU64::new(0);
    thread::scope(|scope| {
        let mut releases = Vec::new();
        let mut results = Vec::new();
        for expected in 1..=4 {
            let (entered, started) = mpsc::channel();
            let (release, resume) = mpsc::channel();
            let (sent, result) = mpsc::channel();
            let order = &order;
            let visible = &visible;
            scope.spawn(move || {
                let ts = order
                    .submit(
                        |ts| {
                            assert_eq!(ts, expected);
                            Ok(move || {
                                entered.send(()).unwrap();
                                if ts % 2 == 1 {
                                    resume.recv_timeout(TIMEOUT).unwrap();
                                }
                                false
                            })
                        },
                        || unreachable!(),
                        |ts| visible.store(ts, SeqCst),
                    )
                    .unwrap();
                sent.send(ts).unwrap();
            });
            started.recv_timeout(TIMEOUT).unwrap();
            releases.push(release);
            results.push(result);
        }
        // Let writers 2 and 4 exhaust their short waits behind different gaps.
        assert!(matches!(
            results[3].recv_timeout(Duration::from_millis(30)),
            Err(mpsc::RecvTimeoutError::Timeout)
        ));
        assert_eq!(visible.load(SeqCst), 0);
        for i in [0, 2] {
            releases[i].send(()).unwrap();
            for j in [i, i + 1] {
                assert_eq!(results[j].recv_timeout(TIMEOUT).unwrap(), j as u64 + 1);
            }
            assert_eq!(visible.load(SeqCst), i as u64 + 2);
        }
    });
}

#[test]
fn installer_failure_releases_blocked_writer_without_advancing_visibility() {
    let order = WriteOrder::new(17);
    let (entered, first) = mpsc::channel();
    let (fail, release) = mpsc::channel();
    let (installed, second) = mpsc::channel();
    let (finished, result) = mpsc::channel();
    thread::scope(|scope| {
        let order = &order;
        let broken = scope.spawn(move || {
            order.submit(
                |_| {
                    Ok(move || {
                        entered.send(()).unwrap();
                        release.recv_timeout(TIMEOUT).unwrap();
                        panic!("failed installation");
                    })
                },
                || unreachable!(),
                |_| unreachable!(),
            )
        });
        first.recv_timeout(TIMEOUT).unwrap();
        scope.spawn(move || {
            let outcome = order.submit(
                |_| {
                    Ok(|| {
                        installed.send(()).unwrap();
                        false
                    })
                },
                || unreachable!(),
                |_| unreachable!(),
            );
            finished.send(outcome).unwrap();
        });
        second.recv_timeout(TIMEOUT).unwrap();
        assert!(matches!(
            result.recv_timeout(Duration::from_millis(30)),
            Err(mpsc::RecvTimeoutError::Timeout)
        ));
        fail.send(()).unwrap();
        assert!(broken.join().is_err());
        assert!(result.recv_timeout(TIMEOUT).unwrap().is_err());
    });
}
