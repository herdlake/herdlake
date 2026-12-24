//! Decoded changes waiting for a commit, bounded by memory.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::decode::{DbKey, Decoded};

/// The buffer is full; nothing of the push was kept.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the change buffer is full")]
pub struct BufferFull;

/// How often each database was reset. Shared by a buffer and the batches
/// taken from it, so a commit can tell that a batch predates a reset.
#[derive(Debug, Clone, Default)]
pub(crate) struct Epochs(Arc<Mutex<HashMap<DbKey, u64>>>);

impl Epochs {
    fn get(&self, key: &DbKey) -> u64 {
        let map = self.0.lock().unwrap_or_else(|e| e.into_inner());
        map.get(key).copied().unwrap_or(0)
    }

    fn bump(&self, key: &DbKey) {
        let mut map = self.0.lock().unwrap_or_else(|e| e.into_inner());
        *map.entry(key.clone()).or_insert(0) += 1;
    }
}

/// Changes taken for one commit. A clone keeps the reset check, so a
/// failed commit can be retried with a copy; the changes are shared with
/// the buffer's in-flight list, never copied.
#[derive(Debug, Default, Clone)]
pub struct Batch {
    pub changes: Vec<Arc<Decoded>>,
    /// Per database, the `seq` and `nonce` of its last change in the batch.
    pub positions: HashMap<DbKey, (i64, String)>,
    /// Per database, its reset count when the batch was taken, and the
    /// buffer's live counts. Empty for batches built by hand.
    taken_epochs: HashMap<DbKey, u64>,
    epochs: Option<Epochs>,
}

impl Batch {
    /// Whether the database was reset (see [`Buffer::reset`]) after this
    /// batch was taken: its changes belong to a timeline a snapshot
    /// replaced and must not be committed.
    pub fn is_stale(&self, key: &DbKey) -> bool {
        match (&self.epochs, self.taken_epochs.get(key)) {
            (Some(live), Some(taken)) => live.get(key) != *taken,
            _ => false,
        }
    }

    /// Per database in the batch, its reset count when the batch was taken
    /// (see [`Buffer::epoch`]). Keep it before the commit consumes the
    /// batch, to publish the committed positions
    /// ([`crate::CommitFeed::publish`]).
    pub fn epochs(&self) -> HashMap<DbKey, u64> {
        self.taken_epochs.clone()
    }
}

#[derive(Default)]
struct Inner {
    queues: BTreeMap<DbKey, VecDeque<Decoded>>,
    /// The changes taken for a commit that is not known to be in the lake
    /// yet (see [`Buffer::release_taken`]), shared with the batch. Queries
    /// still see them ([`Buffer::pending`]) and they count in `bytes`.
    taken: BTreeMap<DbKey, Vec<Arc<Decoded>>>,
    /// The highest seq accepted per database, kept after a take so that
    /// replayed changes are still refused.
    last: HashMap<DbKey, i64>,
    /// Queued and taken changes.
    bytes: usize,
    dropped: u64,
    /// Moves whenever [`Buffer::pending`] changes (see
    /// [`Buffer::generation`]).
    generation: u64,
    /// Per database, when each push still queued arrived and how many of
    /// its changes are left, oldest first (see [`Buffer::oldest_age`]).
    arrived: BTreeMap<DbKey, VecDeque<(Instant, usize)>>,
    /// Per database, when the oldest change taken and not released yet
    /// arrived.
    taken_since: BTreeMap<DbKey, Instant>,
}

pub struct Buffer {
    max_bytes: usize,
    inner: Mutex<Inner>,
    epochs: Epochs,
}

impl Buffer {
    pub fn new(max_bytes: usize) -> Self {
        Self {
            max_bytes,
            inner: Mutex::new(Inner::default()),
            epochs: Epochs::default(),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        // A panic elsewhere leaves the data consistent: every method
        // updates it in one step.
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Appends changes of one database. Changes whose `seq` is not above the
    /// last one accepted by an earlier push are dropped and counted, and so
    /// are changes whose `seq` goes down within the push. Within one push a
    /// `seq` may repeat: the rechecks of a poll all share its newest `seq`.
    /// The push is refused whole when it would take the buffer past its
    /// limit, unless the buffer is empty: a single poll larger than the
    /// limit must still get through. The batch being committed counts
    /// until it is released ([`Buffer::release_taken`]).
    pub fn push(&self, key: &DbKey, changes: Vec<Decoded>) -> Result<(), BufferFull> {
        let mut inner = self.lock();
        let before = inner.last.get(key).copied();
        let mut last = before;
        let mut kept = Vec::with_capacity(changes.len());
        let mut dropped = 0;
        let mut size = 0;
        for c in changes {
            if before.is_some_and(|b| c.seq <= b) || last.is_some_and(|l| c.seq < l) {
                dropped += 1;
                continue;
            }
            last = Some(c.seq);
            size += c.approx_bytes();
            kept.push(c);
        }
        if inner.bytes > 0 && inner.bytes.saturating_add(size) > self.max_bytes {
            return Err(BufferFull);
        }
        inner.dropped += dropped;
        if let Some(l) = last {
            inner.last.insert(key.clone(), l);
        }
        if !kept.is_empty() {
            inner
                .arrived
                .entry(key.clone())
                .or_default()
                .push_back((Instant::now(), kept.len()));
            inner.generation += 1;
            inner.bytes += size;
            inner.queues.entry(key.clone()).or_default().extend(kept);
        }
        Ok(())
    }

    /// Up to `per_db_max` changes of every database, oldest first, plus any
    /// that share the `seq` of the last one taken: the committer drops
    /// changes at or below a committed `seq`, so a `seq` is never split
    /// between batches. The rest stays for the next batch. The taken
    /// changes still count in [`Buffer::bytes`] and are still listed by
    /// [`Buffer::pending`], in the same order, until
    /// [`Buffer::release_taken`]: so a take leaves the generation alone.
    pub fn take(&self, per_db_max: usize) -> Batch {
        let mut inner = self.lock();
        let mut batch = Batch {
            epochs: Some(self.epochs.clone()),
            ..Batch::default()
        };
        let mut emptied = Vec::new();
        let inner = &mut *inner;
        for (key, queue) in &mut inner.queues {
            let mut n = queue.len().min(per_db_max);
            while n > 0 && n < queue.len() && queue[n].seq == queue[n - 1].seq {
                n += 1;
            }
            if n > 0 {
                take_arrivals(&mut inner.arrived, &mut inner.taken_since, key, n);
                let shared = inner.taken.entry(key.clone()).or_default();
                for c in queue.drain(..n) {
                    let c = Arc::new(c);
                    shared.push(Arc::clone(&c));
                    batch.changes.push(c);
                }
            }
            if n > 0 {
                batch.taken_epochs.insert(key.clone(), self.epochs.get(key));
            }
            if let Some(c) = batch.changes.last().filter(|_| n > 0) {
                batch
                    .positions
                    .insert(key.clone(), (c.seq, c.nonce.clone()));
            }
            if queue.is_empty() {
                emptied.push(key.clone());
            }
        }
        for key in emptied {
            inner.queues.remove(&key);
            inner.arrived.remove(&key);
        }
        batch
    }

    /// Forgets a database: its queued changes and its order check. For a
    /// database that restarts from a new snapshot. Batches taken before
    /// become stale for it (see [`Batch::is_stale`]).
    pub fn reset(&self, key: &DbKey) {
        let mut inner = self.lock();
        self.epochs.bump(key);
        if let Some(queue) = inner.queues.remove(key) {
            let size: usize = queue.iter().map(Decoded::approx_bytes).sum();
            inner.bytes -= size;
            inner.generation += 1;
        }
        // A stale batch never commits the database's changes.
        if let Some(taken) = inner.taken.remove(key) {
            inner.bytes -= taken.iter().map(|c| c.approx_bytes()).sum::<usize>();
            inner.generation += 1;
        }
        inner.arrived.remove(key);
        inner.taken_since.remove(key);
        inner.last.remove(key);
    }

    /// How often the database was reset (see [`Buffer::reset`]).
    pub fn epoch(&self, key: &DbKey) -> u64 {
        self.epochs.get(key)
    }

    pub fn max_bytes(&self) -> usize {
        self.max_bytes
    }

    /// Bytes of the queued changes and of those taken and not released
    /// yet: what counts against [`Buffer::max_bytes`].
    pub fn bytes(&self) -> usize {
        self.lock().bytes
    }

    /// Changes dropped because their `seq` did not increase.
    pub fn dropped(&self) -> u64 {
        self.lock().dropped
    }

    /// Test hook: every buffered change, in database order and then seq
    /// order. Not those taken already, so never what a query may merge:
    /// that is [`Buffer::pending`].
    #[cfg(feature = "test-hooks")]
    #[doc(hidden)]
    pub fn copy(&self) -> Vec<Decoded> {
        self.lock().queues.values().flatten().cloned().collect()
    }

    /// Every change not known to be in the lake: the buffered ones and
    /// those taken for a commit not released yet
    /// ([`Buffer::release_taken`]), in database order and then seq order.
    /// What queries merge over the lake: a change leaves this list only
    /// once a lake snapshot taken afterwards holds it.
    pub fn pending(&self) -> Vec<Decoded> {
        let inner = self.lock();
        let keys: std::collections::BTreeSet<&DbKey> =
            inner.taken.keys().chain(inner.queues.keys()).collect();
        let mut out = Vec::new();
        for key in keys {
            if let Some(t) = inner.taken.get(key) {
                out.extend(t.iter().map(|c| Decoded::clone(c)));
            }
            if let Some(q) = inner.queues.get(key) {
                out.extend(q.iter().cloned());
            }
        }
        out
    }

    /// Forgets the copies of every batch taken so far: call it once their
    /// commit is visible in the lake (or once they will never be
    /// committed). Until then [`Buffer::pending`] still lists them, so a
    /// query never misses a change between its take and its commit. Their
    /// bytes stop counting against the limit.
    pub fn release_taken(&self) {
        let mut inner = self.lock();
        if !inner.taken.is_empty() {
            let size: usize = inner
                .taken
                .values()
                .flatten()
                .map(|c| c.approx_bytes())
                .sum();
            inner.bytes -= size;
            inner.taken.clear();
            inner.generation += 1;
        }
        inner.taken_since.clear();
    }

    /// How long the oldest change not known to be in the lake (queued, or
    /// taken for a commit not released yet) has waited; `None` when there
    /// is none.
    pub fn oldest_age(&self) -> Option<Duration> {
        let inner = self.lock();
        let queued = inner
            .arrived
            .values()
            .filter_map(|q| q.front().map(|(at, _)| *at));
        let oldest = queued.chain(inner.taken_since.values().copied()).min()?;
        Some(oldest.elapsed())
    }

    /// A counter that moves whenever a push, release or reset changes
    /// [`Buffer::pending`], so a reader can skip copying an unchanged one.
    /// A take moves changes from the queue to the in-flight list without
    /// changing what `pending` lists, so it does not move it.
    pub fn generation(&self) -> u64 {
        self.lock().generation
    }
}

/// Moves the arrival times of the first `n` queued changes of `key` out of
/// `arrived`, keeping the oldest in `taken_since`.
fn take_arrivals(
    arrived: &mut BTreeMap<DbKey, VecDeque<(Instant, usize)>>,
    taken_since: &mut BTreeMap<DbKey, Instant>,
    key: &DbKey,
    mut n: usize,
) {
    let Some(queue) = arrived.get_mut(key) else {
        return;
    };
    if let Some((at, _)) = queue.front() {
        let since = taken_since.entry(key.clone()).or_insert(*at);
        *since = (*since).min(*at);
    }
    while n > 0 {
        let Some(front) = queue.front_mut() else {
            break;
        };
        if front.1 > n {
            front.1 -= n;
            break;
        }
        n -= front.1;
        queue.pop_front();
    }
    if queue.is_empty() {
        arrived.remove(key);
    }
}
