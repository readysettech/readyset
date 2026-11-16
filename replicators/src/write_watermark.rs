//! Write markers let a writer learn when the replicator has applied its commit. The writer emits
//! a logical decoding message right after committing; the replicator meets that message in the
//! WAL stream after the commit, and publishes its LSN once everything before it is applied and
//! has reached the caches.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;
use readyset_client::ReadySetHandle;
use readyset_sql::ast::Relation;
use readyset_util::logging::{rate_limit, REPLICATOR_WRITE_BARRIER};
use replication_offset::postgres::Lsn;
use tokio::sync::{watch, Notify};
use tokio::task::JoinHandle;
use tracing::warn;

/// The LSN of the latest write marker whose preceding commits the replicator has applied. Shared
/// between the replicator, which advances it, and the tasks that wait on it.
#[derive(Debug, Clone)]
pub struct WriteWatermark(watch::Sender<Option<Lsn>>);

impl Default for WriteWatermark {
    fn default() -> Self {
        Self(watch::Sender::new(None))
    }
}

impl WriteWatermark {
    /// Records that every commit logged before the marker at `lsn` is applied.
    pub fn advance(&self, lsn: Lsn) {
        self.0.send_if_modified(|cur| {
            let advanced = cur.is_none_or(|cur| cur < lsn);
            if advanced {
                *cur = Some(lsn);
            }
            advanced
        });
    }

    /// Forgets the watermark. LSNs of one upstream do not compare with those of another, so each
    /// replication stream starts from nothing.
    pub fn reset(&self) {
        self.0.send_replace(None);
    }

    /// The LSN of the latest applied marker, if any.
    pub fn current(&self) -> Option<Lsn> {
        *self.0.borrow()
    }

    /// Waits until a marker at or past `lsn` is applied. Returns whether that happened within
    /// `timeout`.
    pub async fn wait_for(&self, lsn: Lsn, timeout: Duration) -> bool {
        let mut rx = self.0.subscribe();
        tokio::time::timeout(
            timeout,
            rx.wait_for(|cur| cur.is_some_and(|cur| cur >= lsn)),
        )
        .await
        .is_ok_and(|reached| reached.is_ok())
    }
}

/// Publishes the write markers the replicator reaches. Applying a commit updates the base
/// tables, and the caches over them follow a moment later, so a marker is published only after a
/// write barrier over the tables written before it. Markers reached while a barrier is running
/// share the next one.
#[derive(Debug)]
pub(crate) struct WriteWatermarkPublisher {
    reached: Arc<Reached>,
    task: JoinHandle<()>,
}

#[derive(Debug, Default)]
struct Reached {
    /// The latest marker waiting for a barrier, and the tables written before it. The lock is a
    /// leaf, and is released before any `.await`.
    pending: Mutex<(Option<Lsn>, HashSet<Relation>)>,
    changed: Notify,
}

impl WriteWatermarkPublisher {
    pub(crate) fn new(noria: ReadySetHandle, watermark: WriteWatermark) -> Self {
        let reached = Arc::<Reached>::default();
        let task = tokio::spawn(publish(noria, watermark, Arc::clone(&reached)));
        Self { reached, task }
    }

    /// Queues the marker at `lsn`, reached with every commit before it applied. `tables` are the
    /// tables written since the marker before it.
    pub(crate) fn reached(&self, lsn: Lsn, tables: impl IntoIterator<Item = Relation>) {
        {
            let mut pending = self.reached.pending.lock();
            pending.0 = pending.0.max(Some(lsn));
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
        reached.changed.notified().await;
        let lsn = {
            let mut pending = reached.pending.lock();
            tables.extend(pending.1.drain());
            pending.0.take()
        };
        let Some(lsn) = lsn else { continue };
        match noria.write_barrier(tables.iter().cloned().collect()).await {
            Ok(()) => {
                tables.clear();
                watermark.advance(lsn);
            }
            Err(error) => rate_limit(
                true,
                REPLICATOR_WRITE_BARRIER,
                || warn!(%error, "Write barrier failed, the write marker stays unpublished"),
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::pin::pin;

    use futures::FutureExt;

    use super::*;

    #[tokio::test]
    async fn wait_returns_once_a_marker_at_or_past_the_lsn_is_applied() {
        let watermark = WriteWatermark::default();
        let mut waiter = pin!(watermark.wait_for(Lsn::from(20), Duration::from_secs(30)));
        assert_eq!(waiter.as_mut().now_or_never(), None);

        watermark.advance(Lsn::from(10));
        assert_eq!(waiter.as_mut().now_or_never(), None);

        watermark.advance(Lsn::from(25));
        assert!(waiter.await);
    }

    #[tokio::test]
    async fn wait_for_an_applied_marker_returns_at_once() {
        let watermark = WriteWatermark::default();
        watermark.advance(Lsn::from(10));
        assert_eq!(
            watermark
                .wait_for(Lsn::from(10), Duration::from_secs(30))
                .now_or_never(),
            Some(true)
        );
    }

    #[tokio::test]
    async fn wait_gives_up_after_the_timeout() {
        let watermark = WriteWatermark::default();
        watermark.advance(Lsn::from(10));
        assert!(
            !watermark
                .wait_for(Lsn::from(11), Duration::from_millis(10))
                .await
        );
    }

    #[test]
    fn advance_keeps_the_highest_lsn() {
        let watermark = WriteWatermark::default();
        watermark.advance(Lsn::from(10));
        watermark.advance(Lsn::from(5));
        assert_eq!(watermark.current(), Some(Lsn::from(10)));
    }

    #[test]
    fn reset_forgets_the_watermark() {
        let watermark = WriteWatermark::default();
        watermark.advance(Lsn::from(10));
        watermark.reset();
        assert_eq!(watermark.current(), None);
    }
}
