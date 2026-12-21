//! Reserve in WAL order, install concurrently, publish a contiguous prefix.
use std::collections::VecDeque;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use anyhow::{Result, bail};
use parking_lot::{Condvar, Mutex, MutexGuard};

pub(crate) struct WriteOrder {
    // When both locks are needed, always take admission before publication.
    pub(super) write_lock: Mutex<State>,
    paused: AtomicBool,
    publication: Mutex<Publication>,
    // Read by writers outside the lock only after MVCC publication.
    visible: AtomicU64,
    changed: Condvar,
}

#[derive(Default)]
pub(super) struct State {
    pub(super) failure: Option<String>,
    reserved: u64,
}

#[derive(Default)]
struct Publication {
    published: u64,
    // Allocate slots lazily on completion, so admission need not touch this queue.
    pending: VecDeque<bool>,
    ready: usize,
    rotate_at: Option<u64>,
    barriers: usize,
    // Lowest timestamp registered for a blocking wait, reset on broadcast.
    first_waiter: Option<u64>,
    aborted: Option<String>,
}

impl State {
    pub(super) fn check(&self) -> Result<()> {
        if let Some(error) = &self.failure {
            bail!("writes stopped after failed commit: {error}");
        }
        Ok(())
    }
}

impl Publication {
    fn record(&mut self, ts: u64) {
        let index = (ts - self.published - 1) as usize;
        if index >= self.pending.len() {
            self.pending.resize(index + 1, false);
        }
        self.pending[index] = true;
        self.ready += 1;
    }

    fn advance(&mut self) {
        if self.ready == self.pending.len() {
            self.published += self.ready as u64;
            self.ready = 0;
            self.pending.clear();
            return;
        }
        while self.pending.front() == Some(&true) {
            self.pending.pop_front();
            self.published += 1;
            self.ready -= 1;
        }
    }

    fn check(&self) -> Result<()> {
        if let Some(error) = &self.aborted {
            bail!("publication aborted: {error}");
        }
        Ok(())
    }
}

impl WriteOrder {
    pub(crate) fn new(recovered: u64) -> Self {
        Self {
            write_lock: Mutex::new(State {
                reserved: recovered,
                ..State::default()
            }),
            paused: AtomicBool::new(false),
            publication: Mutex::new(Publication {
                published: recovered,
                ..Publication::default()
            }),
            visible: AtomicU64::new(recovered),
            changed: Condvar::new(),
        }
    }

    // Briefly poll the publication lock before joining the blocking queue.
    // Avoid repeatedly writing the lock word while another writer owns it.
    fn lock_publication(&self) -> MutexGuard<'_, Publication> {
        for _ in 0..8 {
            if !self.publication.is_locked()
                && let Some(guard) = self.publication.try_lock()
            {
                return guard;
            }
            std::hint::spin_loop();
        }
        self.publication.lock()
    }

    fn admit(&self) -> Result<MutexGuard<'_, State>> {
        loop {
            let admission = self.write_lock.lock();
            admission.check()?;
            if !self.paused.load(Ordering::Acquire) {
                return Ok(admission);
            }
            // An installer may need admission to request rotation while we wait.
            drop(admission);
            let mut state = self.publication.lock();
            while self.paused.load(Ordering::Acquire) {
                state.check()?;
                self.changed.wait(&mut state);
            }
        }
    }

    /// The prepare callback appends one WAL frame and pins the target table.
    pub(super) fn submit<I>(
        &self,
        prepare: impl FnOnce(u64) -> Result<I>,
        rotate: impl FnOnce() -> Result<()>,
        publish: impl FnOnce(u64),
    ) -> Result<u64>
    where
        I: FnOnce() -> bool,
    {
        let mut admission = self.admit()?;
        let ts = admission
            .reserved
            .checked_add(1)
            .ok_or_else(|| anyhow::anyhow!("commit timestamp overflow"))?;
        // A failed append must not leave a hole in the range to drain.
        let install = prepare(ts).inspect_err(|err| {
            admission.failure = Some(format!("{err:#}"));
        })?;
        admission.reserved = ts;
        drop(admission);

        let full = match catch_unwind(AssertUnwindSafe(install)) {
            Ok(full) => full,
            Err(panic) => {
                self.abort(
                    &mut self.publication.lock(),
                    "memtable installation panicked".into(),
                );
                resume_unwind(panic);
            }
        };

        let mut state = if full {
            // Include any WAL append already underway in the table being sealed.
            let admission = self.write_lock.lock();
            let mut state = self.publication.lock();
            self.paused.store(true, Ordering::Release);
            state.rotate_at = Some(admission.reserved);
            state
        } else {
            self.lock_publication()
        };
        state.check()?;
        let rotating = state.rotate_at.is_some();
        if !rotating && ts == state.published + 1 && state.pending.is_empty() {
            // Common in-order completion needs no queue entry.
            state.published = ts;
        } else {
            state.record(ts);
            if !rotating {
                state.advance();
            } else if state.rotate_at == Some(state.published + state.ready as u64) {
                rotate().inspect_err(|err| self.abort(&mut state, format!("{err:#}")))?;
                state.rotate_at = None;
                self.paused.store(state.barriers != 0, Ordering::Release);
                state.advance();
            }
        }
        if state.published >= ts {
            publish(state.published);
            self.visible.store(state.published, Ordering::Release);
            if rotating
                || state.barriers != 0
                || state.first_waiter.is_some_and(|ts| ts <= state.published)
            {
                state.first_waiter = None;
                self.changed.notify_all();
            }
            return Ok(ts);
        }
        drop(state);
        // Short gaps often close before parking. Never spin indefinitely if an
        // earlier installer is descheduled, rotating the table, or has failed.
        for _ in 0..128 {
            if self.visible.load(Ordering::Acquire) >= ts {
                return Ok(ts);
            }
            std::hint::spin_loop();
        }
        // Recheck under the notifier's lock to cover publication or abort
        // between the last atomic load and registering the wait.
        let mut state = self.publication.lock();
        while state.published < ts {
            state.check()?;
            state.first_waiter = Some(state.first_waiter.map_or(ts, |first| first.min(ts)));
            self.changed.wait(&mut state);
        }
        Ok(ts)
    }

    fn abort(&self, state: &mut Publication, error: String) {
        self.paused.store(true, Ordering::Release);
        state.aborted = Some(error);
        self.changed.notify_all();
    }

    /// Close admission before taking state_lock. Installers must be able to
    /// finish (including automatic rotation) while a manual flush waits.
    pub(super) fn barrier<T>(&self, action: impl FnOnce() -> Result<T>) -> Result<T> {
        let admission = self.write_lock.lock();
        let target = admission.reserved;
        let admitted = admission.check();
        let mut state = self.publication.lock();
        state.barriers += 1;
        self.paused.store(true, Ordering::Release);
        drop(admission);
        while state.published < target && state.aborted.is_none() {
            self.changed.wait(&mut state);
        }
        state.barriers -= 1;
        state.check()?;
        let result = admitted.and_then(|_| action());
        if let Err(err) = &result {
            self.abort(&mut state, format!("{err:#}"));
        } else {
            self.paused.store(state.barriers != 0, Ordering::Release);
            self.changed.notify_all();
        }
        result
    }
}
