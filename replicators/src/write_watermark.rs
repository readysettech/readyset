//! The write watermark lets a writer learn when the replicator has applied its commit. On Postgres
//! the writer emits a logical decoding message right after committing; the replicator meets that
//! message in the WAL stream after the commit, and publishes its LSN once everything before it is
//! applied and has reached the caches. On MySQL the writer learns its transaction's GTID from the
//! upstream, and the replicator publishes the GTIDs it has applied once they have reached the
//! caches.

use std::collections::HashSet;
use std::mem;
use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;
use readyset_client::ReadySetHandle;
use readyset_sql::ast::Relation;
use readyset_util::logging::{rate_limit, REPLICATOR_WRITE_BARRIER};
use replication_offset::postgres::Lsn;
use replication_offset::{WritePosition, WriteWait};
use tokio::sync::{watch, Notify};
use tokio::task::JoinHandle;
use tracing::warn;

/// The writes the replicator has applied, with the caches over their tables current.
#[derive(Debug, Clone, Default)]
struct Applied {
    /// The latest Postgres write marker, or the MySQL transactions.
    position: Option<WritePosition>,
    /// Whether the replication stream publishes the MySQL transactions it applies.
    tracks_gtids: bool,
}

impl Applied {
    /// Whether every write at `position` is applied.
    fn covers(&self, position: &WritePosition) -> bool {
        self.position
            .as_ref()
            .is_some_and(|cur| cur.covers(position))
    }
}

/// Adds the writes at `position` to `applied`. Returns whether that added any. A GTID stream
/// reports every transaction it has applied, so its latest report replaces the ones before it. A
/// position of the other kind replaces `applied`, as only a new replication stream can bring one.
fn add(applied: &mut Option<WritePosition>, position: WritePosition) -> bool {
    match (applied.as_ref(), &position) {
        (Some(WritePosition::Lsn(cur)), WritePosition::Lsn(lsn)) if cur >= lsn => false,
        (_, WritePosition::Gtids(gtids)) if gtids.is_empty() => false,
        (Some(WritePosition::Gtids(cur)), WritePosition::Gtids(gtids)) if cur == gtids => false,
        _ => {
            *applied = Some(position);
            true
        }
    }
}

/// The writes the replicator has applied. Shared between the replicator, which advances it, and
/// the tasks that wait on it.
#[derive(Debug, Clone)]
pub struct WriteWatermark {
    applied: watch::Sender<Applied>,
    /// Woken when a writer starts to wait, so that writes reached while nobody waited get
    /// published.
    waiter_arrived: Arc<Notify>,
}

impl Default for WriteWatermark {
    fn default() -> Self {
        Self {
            applied: watch::Sender::new(Applied::default()),
            waiter_arrived: Arc::default(),
        }
    }
}

impl WriteWatermark {
    /// Records that every write at `position` is applied.
    pub fn advance(&self, position: &WritePosition) {
        self.applied
            .send_if_modified(|cur| add(&mut cur.position, position.clone()));
    }

    /// Forgets the watermark. Positions of one upstream do not compare with those of another,
    /// so each replication stream starts from nothing.
    pub fn reset(&self) {
        self.applied.send_replace(Applied::default());
    }

    /// Records that the replication stream publishes the MySQL transactions it applies.
    pub fn track_gtids(&self) {
        self.applied.send_modify(|cur| cur.tracks_gtids = true);
    }

    /// The LSN of the latest applied marker, if any.
    pub fn current_lsn(&self) -> Option<Lsn> {
        match self.applied.borrow().position {
            Some(WritePosition::Lsn(lsn)) => Some(lsn),
            _ => None,
        }
    }

    /// Whether every write at `position` is applied.
    pub fn covers(&self, position: &WritePosition) -> bool {
        self.applied.borrow().covers(position)
    }

    /// Whether a writer is waiting.
    fn has_waiters(&self) -> bool {
        self.applied.receiver_count() > 0
    }

    /// Waits until every write at `position` is applied, for at most `timeout`.
    pub async fn wait_for(&self, position: &WritePosition, timeout: Duration) -> WriteWait {
        if matches!(position, WritePosition::Gtids(_)) && !self.applied.borrow().tracks_gtids {
            return WriteWait::Untracked;
        }
        let mut rx = self.applied.subscribe();
        self.waiter_arrived.notify_one();
        let applied = tokio::time::timeout(timeout, rx.wait_for(|cur| cur.covers(position)))
            .await
            .is_ok_and(|reached| reached.is_ok());
        if applied {
            WriteWait::Applied
        } else {
            WriteWait::TimedOut
        }
    }
}

/// Publishes the writes the replicator applies. Applying a commit updates the base tables, and the
/// caches over them follow a moment later, so writes are published only after a write barrier
/// over the tables they wrote. Writes reached while a barrier is running share the next one, and
/// barriers run only while a writer waits.
#[derive(Debug)]
pub(crate) struct WriteWatermarkPublisher {
    reached: Arc<Reached>,
    task: JoinHandle<()>,
}

#[derive(Debug, Default)]
struct Reached {
    /// The writes waiting for a barrier, and the tables they wrote. The lock is a leaf, and is
    /// released before any `.await`.
    pending: Mutex<(Option<WritePosition>, HashSet<Relation>)>,
    changed: Notify,
}

impl WriteWatermarkPublisher {
    pub(crate) fn new(noria: ReadySetHandle, watermark: WriteWatermark) -> Self {
        let reached = Arc::<Reached>::default();
        let task = tokio::spawn(publish(noria, watermark, Arc::clone(&reached)));
        Self { reached, task }
    }

    /// Queues the writes at `position`, reached with every commit before them applied. `tables`
    /// are the tables written since the position before it.
    pub(crate) fn reached(
        &self,
        position: WritePosition,
        tables: impl IntoIterator<Item = Relation>,
    ) {
        {
            let mut pending = self.reached.pending.lock();
            add(&mut pending.0, position);
            pending.1.extend(tables);
        }
        self.reached.changed.notify_one();
    }
}

impl Drop for WriteWatermarkPublisher {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn publish(mut noria: ReadySetHandle, watermark: WriteWatermark, reached: Arc<Reached>) {
    // The tables of a failed barrier stay here, so the next barrier covers them again.
    let mut tables = HashSet::new();
    loop {
        tokio::select! {
            _ = reached.changed.notified() => {}
            _ = watermark.waiter_arrived.notified() => {}
        }
        // Writes reached while nobody waits stay pending until a writer starts to wait.
        if !watermark.has_waiters() {
            continue;
        }
        let applied = {
            let mut pending = reached.pending.lock();
            tables.extend(pending.1.drain());
            mem::take(&mut pending.0)
        };
        let Some(applied) = applied else { continue };
        match noria.write_barrier(tables.iter().cloned().collect()).await {
            Ok(()) => {
                tables.clear();
                watermark.advance(&applied);
            }
            Err(error) => rate_limit(
                true,
                REPLICATOR_WRITE_BARRIER,
                || warn!(%error, "Write barrier failed, the writes stay unpublished"),
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::pin::pin;

    use futures::FutureExt;
    use replication_offset::GtidSet;

    use super::*;

    fn lsn(lsn: i64) -> WritePosition {
        WritePosition::Lsn(Lsn::from(lsn))
    }

    fn gtids(set: &str) -> WritePosition {
        WritePosition::Gtids(GtidSet::parse(set).unwrap())
    }

    const SOURCE: &str = "3E11FA47-71CA-11E1-9E33-C80AA9429562";

    #[tokio::test]
    async fn wait_returns_once_a_marker_at_or_past_the_lsn_is_applied() {
        let watermark = WriteWatermark::default();
        let target = lsn(20);
        let mut waiter = pin!(watermark.wait_for(&target, Duration::from_secs(30)));
        assert_eq!(waiter.as_mut().now_or_never(), None);

        watermark.advance(&lsn(10));
        assert_eq!(waiter.as_mut().now_or_never(), None);

        watermark.advance(&lsn(25));
        assert_eq!(waiter.await, WriteWait::Applied);
    }

    #[tokio::test]
    async fn wait_for_an_applied_marker_returns_at_once() {
        let watermark = WriteWatermark::default();
        watermark.advance(&lsn(10));
        assert_eq!(
            watermark
                .wait_for(&lsn(10), Duration::from_secs(30))
                .now_or_never(),
            Some(WriteWait::Applied)
        );
    }

    #[tokio::test]
    async fn wait_gives_up_after_the_timeout() {
        let watermark = WriteWatermark::default();
        watermark.advance(&lsn(10));
        assert_eq!(
            watermark
                .wait_for(&lsn(11), Duration::from_millis(10))
                .await,
            WriteWait::TimedOut
        );
    }

    #[test]
    fn advance_keeps_the_highest_lsn() {
        let watermark = WriteWatermark::default();
        watermark.advance(&lsn(10));
        watermark.advance(&lsn(5));
        assert_eq!(watermark.current_lsn(), Some(Lsn::from(10)));
    }

    #[test]
    fn gtids_are_covered_once_each_of_them_is_applied() {
        let watermark = WriteWatermark::default();
        watermark.advance(&gtids(&format!("{SOURCE}:1-5")));
        watermark.advance(&gtids(&format!("{SOURCE}:1-5:8")));
        assert!(watermark.covers(&gtids(&format!("{SOURCE}:3:8"))));
        assert!(!watermark.covers(&gtids(&format!("{SOURCE}:5-6"))));
    }

    #[tokio::test]
    async fn gtids_are_untracked_until_the_stream_tracks_them() {
        let watermark = WriteWatermark::default();
        let position = gtids(&format!("{SOURCE}:1"));
        watermark.advance(&position);
        assert_eq!(
            watermark
                .wait_for(&position, Duration::from_secs(30))
                .now_or_never(),
            Some(WriteWait::Untracked)
        );
        watermark.track_gtids();
        assert_eq!(
            watermark
                .wait_for(&position, Duration::from_secs(30))
                .now_or_never(),
            Some(WriteWait::Applied)
        );
        watermark.reset();
        assert_eq!(
            watermark
                .wait_for(&position, Duration::from_secs(30))
                .now_or_never(),
            Some(WriteWait::Untracked)
        );
    }

    #[test]
    fn a_position_of_the_other_kind_replaces_the_watermark() {
        let watermark = WriteWatermark::default();
        watermark.advance(&lsn(10));
        watermark.advance(&gtids(&format!("{SOURCE}:1")));
        assert_eq!(watermark.current_lsn(), None);
        assert!(watermark.covers(&gtids(&format!("{SOURCE}:1"))));
    }

    #[test]
    fn reset_forgets_the_watermark() {
        let watermark = WriteWatermark::default();
        watermark.advance(&lsn(10));
        watermark.advance(&gtids(&format!("{SOURCE}:1")));
        watermark.reset();
        assert_eq!(watermark.current_lsn(), None);
        assert!(!watermark.covers(&gtids(&format!("{SOURCE}:1"))));
    }
}
