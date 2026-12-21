//! A writer can commit a bounded number of queued requests under one MVCC lock.
//! Each request still has its own timestamp, WAL frame and completion.
use std::collections::VecDeque;

use anyhow::{Result, bail};
use bytes::Bytes;
use crossbeam_channel::{Sender, bounded};
use parking_lot::Mutex;

// Keep the common one-record request inline, including when ownership changes.
pub(super) type Batch = smallvec::SmallVec<[(Bytes, Bytes); 1]>;
const MAX_GROUP: usize = 16;

#[derive(Default)]
pub(super) struct WriteQueue {
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    active: bool,
    waiting: VecDeque<(Batch, Sender<Reply>)>,
}

enum Reply {
    Done(Result<u64>),
    Lead(Batch),
}

struct Leader<'a>(&'a WriteQueue);

impl WriteQueue {
    pub(super) fn submit(
        &self,
        batch: Batch,
        write_lock: &Mutex<Option<String>>,
        apply: impl Fn(Batch) -> Result<u64>,
    ) -> Result<u64> {
        let (leader, batch) = if cfg!(feature = "group-commit") {
            match self.enqueue(batch)? {
                Reply::Done(result) => return result,
                Reply::Lead(batch) => (Some(Leader(self)), batch),
            }
        } else {
            (None, batch)
        };

        let mut failure = write_lock.lock();
        let mut commit = |batch| {
            if let Some(error) = failure.as_ref() {
                bail!("writes stopped after failed commit: {error}");
            }
            apply(batch).inspect_err(|error| {
                // I/O failure may leave a partial WAL frame or an installed but
                // unpublished batch. Never reuse its timestamp.
                *failure = Some(format!("{error:#}"));
            })
        };
        let own = commit(batch);
        if leader.is_some() {
            for _ in 1..MAX_GROUP {
                let next = self.state.lock().waiting.pop_front();
                let Some((batch, completion)) = next else {
                    break;
                };
                let _ = completion.send(Reply::Done(commit(batch)));
            }
        }
        // Drop the write lock before handing off leadership.
        own
    }

    fn enqueue(&self, batch: Batch) -> Result<Reply> {
        let mut state = self.state.lock();
        if !state.active {
            state.active = true;
            return Ok(Reply::Lead(batch));
        }
        let (tx, rx) = bounded(1);
        state.waiting.push_back((batch, tx));
        drop(state);
        Ok(rx.recv()?)
    }
}

impl Drop for Leader<'_> {
    fn drop(&mut self) {
        // Hand off to the oldest waiter, even on early return. Keep active set
        // through the handoff so a new arrival cannot jump the queue.
        let mut state = self.0.state.lock();
        if let Some((batch, completion)) = state.waiting.pop_front() {
            drop(state);
            completion
                .send(Reply::Lead(batch))
                .expect("queued writer must be waiting");
        } else {
            state.active = false;
        }
    }
}
