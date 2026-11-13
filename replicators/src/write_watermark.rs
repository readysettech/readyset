//! Write markers let a writer learn when the replicator has applied its commit. The writer emits
//! a logical decoding message right after committing; the replicator meets that message in the
//! WAL stream after the commit, and publishes its LSN once everything before it is applied.

use std::time::Duration;

use replication_offset::postgres::Lsn;
use tokio::sync::watch;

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
