//! Holds the acknowledgement of a committed write until the replicator has applied it.
//!
//! One task serves every session. For each batch of waiting writes it asks the controller when
//! the replicator has applied them: at their own positions when the upstream named them, as
//! MySQL does with GTIDs, and otherwise at a write marker the task emits on its own upstream
//! connection, which lands in the upstream's change log after all of their commits. A few
//! batches can wait for the replicator at once, so a write that commits during a wait gets the
//! next one.

use std::mem;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use database_utils::{SharedUpstreamRegistry, UpstreamConfig};
use metric::{WRITE_ACK_UNCONFIRMED, WRITE_ACK_WAIT_DURATION};
use metrics::{Counter, Histogram, counter, histogram};
use readyset_client::ReadySetHandle;
use readyset_client::consensus::Authority;
use readyset_errors::ReadySetError;
use readyset_util::logging::{ADAPTER_WRITE_ACK, rate_limit};
use replication_offset::postgres::Lsn;
use replication_offset::{GtidSet, WritePosition, WriteWait};
use tokio::sync::{OwnedSemaphorePermit, RwLock, Semaphore, mpsc, oneshot};
use tokio::time::timeout;
use tracing::warn;

use crate::upstream_database::UpstreamDatabase;
use crate::upstream_servers;

/// How many writes can wait for the task at once. A write beyond that waits for room, within
/// its own limit.
const QUEUE_CAPACITY: usize = 1024;

/// How many batches of writes can wait for the replicator at once. Batches start one at a time,
/// so this bounds the controller requests that wait at once rather than how often batches start.
/// Writes that commit while all of them are waiting share the next batch.
const MAX_BATCHES_IN_FLIGHT: usize = 32;

/// Program name of the task's upstream connection.
const READYSET_WRITE_ACK: &str = "READYSET_WRITE_ACK";

/// Handle to the task that confirms committed writes with the replicator. All sessions share
/// one task through clones of this handle.
#[derive(Debug, Clone)]
pub(crate) struct WriteAcks {
    waiters: mpsc::Sender<Waiter>,
    wait_duration: Histogram,
    unconfirmed: Counter,
}

/// The write-ack task of one adapter, started by the first session that holds a write. Give a
/// clone to the builder of every session so that all of them share the task.
#[derive(Debug, Clone, Default)]
pub struct SharedWriteAcks(pub(crate) Arc<OnceLock<WriteAcks>>);

/// How the task answered a committed write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WriteAck {
    /// The replicator applied the write.
    Applied,
    /// The write was released without the replicator confirming it.
    Unconfirmed,
    /// The upstream has no write markers, so the write was not held.
    NotHeld,
}

/// A committed write waiting for the task.
#[derive(Debug)]
struct Waiter {
    /// Receives how the task answered the write.
    ack: oneshot::Sender<WriteAck>,
    /// How long the write can be held.
    limit: Duration,
    /// Where the write is in the upstream's change log, when the upstream named it.
    position: Option<WritePosition>,
}

/// The writes that wait on one marker.
#[derive(Debug)]
struct Batch {
    waiters: Vec<Waiter>,
    /// Where the writes are in the upstream's change log.
    position: WritePosition,
    /// Keeps one of the batches that can wait at once taken until the batch is released.
    _slot: OwnedSemaphorePermit,
}

impl WriteAcks {
    /// Starts the task.
    pub(crate) fn spawn<DB: UpstreamDatabase + 'static>(
        upstream_config: Arc<RwLock<UpstreamConfig>>,
        upstream_registry: Option<Arc<SharedUpstreamRegistry>>,
        authority: Arc<Authority>,
    ) -> Self {
        let (waiters, queue) = mpsc::channel(QUEUE_CAPACITY);
        tokio::spawn(run::<DB>(
            queue,
            upstream_config,
            upstream_registry,
            authority,
        ));
        Self {
            waiters,
            wait_duration: histogram!(WRITE_ACK_WAIT_DURATION),
            unconfirmed: counter!(WRITE_ACK_UNCONFIRMED),
        }
    }

    /// Waits until the replicator has applied the write at `position`, or without one every
    /// write that committed before this call, for at most `limit`.
    pub(crate) async fn wait_applied(
        &self,
        limit: Duration,
        position: Option<WritePosition>,
    ) -> WriteAck {
        let start = Instant::now();
        let (ack, outcome) = oneshot::channel();
        let ack = timeout(limit, async {
            let waiter = Waiter {
                ack,
                limit,
                position,
            };
            self.waiters.send(waiter).await.ok()?;
            outcome.await.ok()
        })
        .await
        .ok()
        .flatten()
        .unwrap_or(WriteAck::Unconfirmed);
        self.wait_duration
            .record(start.elapsed().as_micros() as f64);
        if ack == WriteAck::Unconfirmed {
            self.unconfirmed.increment(1);
        }
        ack
    }
}

async fn run<DB: UpstreamDatabase>(
    mut queue: mpsc::Receiver<Waiter>,
    upstream_config: Arc<RwLock<UpstreamConfig>>,
    upstream_registry: Option<Arc<SharedUpstreamRegistry>>,
    authority: Arc<Authority>,
) {
    let controller = ReadySetHandle::new(authority).await;
    let mut upstream: Option<DB> = None;
    let slots = Arc::new(Semaphore::new(MAX_BATCHES_IN_FLIGHT));
    let (overdue_tx, mut overdue_rx) = mpsc::channel(MAX_BATCHES_IN_FLIGHT);
    let mut waiters = Vec::new();
    let mut batches: Vec<(Batch, Duration)> = Vec::new();
    loop {
        tokio::select! {
            // One more marker follows every batch whose own marker is overdue.
            _ = overdue_rx.recv_many(&mut batches, MAX_BATCHES_IN_FLIGHT) => {
                let patience = batches.iter().map(|(_, wait)| *wait).max().unwrap_or_default();
                if let Some(conn) = upstream.as_mut()
                    && !matches!(timeout(patience, conn.emit_write_marker()).await, Ok(Ok(_)))
                {
                    rate_limit(true, ADAPTER_WRITE_ACK, || {
                        warn!("Failed to follow an unconfirmed write marker with another")
                    });
                    upstream = None;
                }
                for (batch, wait) in batches.drain(..) {
                    tokio::spawn(confirm(controller.clone(), batch, wait, None));
                }
            }
            slot = next_waiters(&slots, &mut queue, &mut waiters) => {
                let Some(slot) = slot else { break };
                // The batch is served for as long as its most patient write can be held.
                let limit = waiters
                    .iter()
                    .map(|waiter| waiter.limit)
                    .max()
                    .unwrap_or_default();
                if let Some(position) = named_position(&waiters) {
                    let batch = Batch {
                        waiters: mem::take(&mut waiters),
                        position,
                        _slot: slot,
                    };
                    tokio::spawn(confirm(controller.clone(), batch, limit, None));
                    continue;
                }
                let marker = emit_marker(
                    &mut upstream,
                    &upstream_config,
                    upstream_registry.as_deref(),
                );
                // Every write of the batch committed before its marker is emitted, so the
                // marker follows all of them in the upstream's change log.
                match timeout(limit, marker).await {
                    Ok(Ok(Some(lsn))) => {
                        let [first, second] = marker_waits(limit);
                        let batch = Batch {
                            waiters: mem::take(&mut waiters),
                            position: WritePosition::Lsn(lsn),
                            _slot: slot,
                        };
                        let second_try = Some((second, overdue_tx.clone()));
                        tokio::spawn(confirm(controller.clone(), batch, first, second_try));
                        continue;
                    }
                    Ok(Ok(None)) => {
                        rate_limit(true, ADAPTER_WRITE_ACK, || {
                            warn!("The upstream database has no write markers, writes are not held")
                        });
                        release(waiters.drain(..), WriteAck::NotHeld);
                        continue;
                    }
                    Ok(Err(error)) => {
                        rate_limit(true, ADAPTER_WRITE_ACK, || {
                            warn!(%error, "Failed to emit a write marker")
                        });
                        upstream = None;
                    }
                    // No waiter is left by now, and the connection may be dead.
                    Err(_) => {
                        rate_limit(true, ADAPTER_WRITE_ACK, || {
                            warn!("Timed out emitting a write marker")
                        });
                        upstream = None;
                    }
                }
                release(waiters.drain(..), WriteAck::Unconfirmed);
            }
        }
    }
}

/// Waits for room for one more marker, then for writes to put behind it. Returns `None` once
/// no session is left to send any.
async fn next_waiters(
    slots: &Arc<Semaphore>,
    queue: &mut mpsc::Receiver<Waiter>,
    waiters: &mut Vec<Waiter>,
) -> Option<OwnedSemaphorePermit> {
    let slot = Arc::clone(slots).acquire_owned().await.ok()?;
    (queue.recv_many(waiters, QUEUE_CAPACITY).await > 0).then_some(slot)
}

/// Waits up to `wait` for the replicator to apply a batch's marker, then releases its writes.
///
/// An upstream can leave a flushed marker unsent until more of its log is flushed. With
/// `second_try` set, a batch still unconfirmed after `wait` goes to its channel to be followed by
/// one more marker, and is given the time that comes with it.
async fn confirm(
    mut controller: ReadySetHandle,
    batch: Batch,
    wait: Duration,
    second_try: Option<(Duration, mpsc::Sender<(Batch, Duration)>)>,
) {
    let ack = match (
        controller
            .wait_for_write(batch.position.clone(), wait)
            .await,
        second_try,
    ) {
        (Ok(WriteWait::TimedOut), Some((second, overdue_tx))) => {
            match overdue_tx.send((batch, second)).await {
                Ok(()) => return,
                Err(mpsc::error::SendError((batch, _))) => {
                    return release(batch.waiters, WriteAck::Unconfirmed);
                }
            }
        }
        (Ok(WriteWait::Applied), _) => WriteAck::Applied,
        (Ok(WriteWait::TimedOut), _) => WriteAck::Unconfirmed,
        (Ok(WriteWait::Untracked), _) => WriteAck::NotHeld,
        (Err(error), _) => {
            rate_limit(
                true,
                ADAPTER_WRITE_ACK,
                || warn!(%error, "Failed to wait for the replicator to apply a write marker"),
            );
            WriteAck::Unconfirmed
        }
    };
    release(batch.waiters, ack);
}

/// Tells each write how the task answered it.
fn release(waiters: impl IntoIterator<Item = Waiter>, ack: WriteAck) {
    for waiter in waiters {
        // A write that reached its limit is gone.
        let _ = waiter.ack.send(ack);
    }
}

/// The position of every write in `waiters`, when the upstream named each of them.
fn named_position(waiters: &[Waiter]) -> Option<WritePosition> {
    let mut gtids = GtidSet::new();
    for waiter in waiters {
        match waiter.position.as_ref()? {
            WritePosition::Gtids(own) => gtids.union_with(own),
            WritePosition::Lsn(_) => return None,
        }
    }
    Some(WritePosition::Gtids(gtids))
}

/// How long to wait on the first marker and on the one that follows it. Together they last
/// `limit`.
fn marker_waits(limit: Duration) -> [Duration; 2] {
    let first = limit / 2;
    [first, limit - first]
}

/// Emits a write marker on `upstream`, connecting first when there is no connection.
async fn emit_marker<DB: UpstreamDatabase>(
    upstream: &mut Option<DB>,
    upstream_config: &RwLock<UpstreamConfig>,
    upstream_registry: Option<&SharedUpstreamRegistry>,
) -> Result<Option<Lsn>, DB::Error> {
    let conn = match upstream {
        Some(conn) => conn,
        None => {
            let mut config = upstream_config.read().await.clone();
            config.program_name = Some(READYSET_WRITE_ACK.to_string());
            let registry = upstream_servers::registry_for(upstream_registry, &config)
                .ok_or(ReadySetError::InvalidUpstreamDatabase)?;
            let (conn, _) =
                upstream_servers::connect_picked::<DB>(&registry, &config, None, None, None, false)
                    .await?;
            upstream.insert(conn)
        }
    };
    conn.emit_write_marker().await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn waiter(position: Option<&str>) -> Waiter {
        Waiter {
            ack: oneshot::channel().0,
            limit: Duration::from_secs(1),
            position: position.map(|gtids| WritePosition::Gtids(GtidSet::parse(gtids).unwrap())),
        }
    }

    #[test]
    fn named_position_covers_every_waiter_once_each_names_its_own() {
        let uuid = "3E11FA47-71CA-11E1-9E33-C80AA9429562";
        let (one, two) = (format!("{uuid}:1"), format!("{uuid}:5"));
        assert_eq!(
            named_position(&[waiter(Some(&one)), waiter(Some(&two))]),
            Some(WritePosition::Gtids(
                GtidSet::parse(&format!("{uuid}:1:5")).unwrap()
            ))
        );
        assert_eq!(named_position(&[waiter(Some(&one)), waiter(None)]), None);
    }

    #[test]
    fn second_marker_follows_at_half_of_the_limit() {
        let ms = Duration::from_millis;
        assert_eq!(marker_waits(ms(1000)), [ms(500), ms(500)]);
        assert_eq!(marker_waits(ms(5)), [Duration::from_micros(2500); 2]);
        let odd = Duration::from_nanos(3);
        assert_eq!(marker_waits(odd).iter().sum::<Duration>(), odd);
    }
}
