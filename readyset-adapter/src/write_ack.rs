//! Holds the acknowledgement of a committed write, or the read that follows it, until the
//! replicator has applied the write.
//!
//! One task serves every session. For each batch of waiters it asks the controller when the
//! replicator has applied them: at their own positions when they name them, as MySQL does with
//! GTIDs and as a read does with the position of the write before it, and otherwise at a write
//! marker the task emits on its own upstream connection, which lands in the upstream's change
//! log after all of their commits. A write can also ask only for the position of such a marker,
//! for its session's next read to wait on. A few batches can wait for the replicator at once, so
//! a write that commits during a wait gets the next one.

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
use replication_offset::{WritePosition, WriteWait};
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

/// A committed write, or a read after one, waiting for the task.
#[derive(Debug)]
struct Waiter {
    /// Receives the task's answer.
    reply: Reply,
    /// How long the waiter can be held.
    limit: Duration,
    /// Where the write is in the upstream's change log, when the waiter named it.
    position: Option<WritePosition>,
}

/// What a waiter asks the task for.
#[derive(Debug)]
enum Reply {
    /// Whether the replicator applied the write.
    Ack(oneshot::Sender<WriteAck>),
    /// The position of a marker that follows the write, or why there is none.
    Position(oneshot::Sender<Result<Lsn, WriteAck>>),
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

    /// Holds a committed write until the replicator has applied it, as [`Self::wait_applied`]
    /// does, and records the hold.
    pub(crate) async fn hold_write(
        &self,
        limit: Duration,
        position: Option<WritePosition>,
    ) -> WriteAck {
        let start = Instant::now();
        let ack = self.wait_applied(limit, position).await;
        self.record_hold(start, ack);
        ack
    }

    /// Waits until the replicator has applied the write at `position`, or without one every
    /// write that committed before this call, for at most `limit`.
    pub(crate) async fn wait_applied(
        &self,
        limit: Duration,
        position: Option<WritePosition>,
    ) -> WriteAck {
        (self.ask(limit, position, Reply::Ack).await).unwrap_or(WriteAck::Unconfirmed)
    }

    /// Returns the position of a write marker that follows every write that committed before
    /// this call, without waiting for the replicator, within `limit`, and records the hold of
    /// the write before it. Otherwise says why there is none: [`WriteAck::NotHeld`] when the
    /// upstream has no write markers.
    pub(crate) async fn marker_position(&self, limit: Duration) -> Result<Lsn, WriteAck> {
        let start = Instant::now();
        let position = self.ask(limit, None, Reply::Position).await;
        let position = position.unwrap_or(Err(WriteAck::Unconfirmed));
        self.record_hold(start, position.err().unwrap_or(WriteAck::Applied));
        position
    }

    /// Sends the task a waiter, and returns its answer if it comes within `limit`.
    async fn ask<T>(
        &self,
        limit: Duration,
        position: Option<WritePosition>,
        reply: fn(oneshot::Sender<T>) -> Reply,
    ) -> Option<T> {
        let (sender, answer) = oneshot::channel();
        let waiter = Waiter {
            reply: reply(sender),
            limit,
            position,
        };
        let ask = async {
            self.waiters.send(waiter).await.ok()?;
            answer.await.ok()
        };
        timeout(limit, ask).await.ok().flatten()
    }

    fn record_hold(&self, start: Instant, ack: WriteAck) {
        self.wait_duration
            .record(start.elapsed().as_micros() as f64);
        if ack == WriteAck::Unconfirmed {
            self.unconfirmed.increment(1);
        }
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
                // The marker is emitted for as long as the batch's most patient waiter can wait.
                let limit = longest_limit(&waiters);
                // Waiters that each named a position wait on it, and the others on a marker,
                // which follows every write of the batch in the upstream's change log, as they
                // all committed before it is emitted.
                let position = match named_position(&waiters) {
                    Some(position) => position,
                    None => {
                        let marker = emit_marker(
                            &mut upstream,
                            &upstream_config,
                            upstream_registry.as_deref(),
                        );
                        let marker = match timeout(limit, marker).await {
                            Ok(Ok(Some(lsn))) => Ok(lsn),
                            Ok(Ok(None)) => {
                                rate_limit(true, ADAPTER_WRITE_ACK, || {
                                    warn!(
                                        "The upstream database has no write markers, writes are \
                                         not held"
                                    )
                                });
                                Err(WriteAck::NotHeld)
                            }
                            Ok(Err(error)) => {
                                rate_limit(true, ADAPTER_WRITE_ACK, || {
                                    warn!(%error, "Failed to emit a write marker")
                                });
                                upstream = None;
                                Err(WriteAck::Unconfirmed)
                            }
                            // No waiter is left by now, and the connection may be dead.
                            Err(_) => {
                                rate_limit(true, ADAPTER_WRITE_ACK, || {
                                    warn!("Timed out emitting a write marker")
                                });
                                upstream = None;
                                Err(WriteAck::Unconfirmed)
                            }
                        };
                        match marker {
                            Ok(lsn) => WritePosition::Lsn(lsn),
                            Err(ack) => {
                                release(waiters.drain(..), ack);
                                continue;
                            }
                        }
                    }
                };
                if let WritePosition::Lsn(lsn) = position {
                    let asked = waiters.extract_if(.., |w| matches!(w.reply, Reply::Position(_)));
                    for Waiter { reply, .. } in asked {
                        if let Reply::Position(reply) = reply {
                            let _ = reply.send(Ok(lsn));
                        }
                    }
                }
                if waiters.is_empty() {
                    continue;
                }
                // The rest are confirmed for as long as the most patient of them can wait.
                let limit = longest_limit(&waiters);
                // The upstream can leave a marker unsent, while a GTID is a commit's own.
                let (wait, second_try) = match position {
                    WritePosition::Lsn(_) => {
                        let [first, second] = marker_waits(limit);
                        (first, Some((second, overdue_tx.clone())))
                    }
                    WritePosition::Gtids(_) => (limit, None),
                };
                let batch = Batch {
                    waiters: mem::take(&mut waiters),
                    position,
                    _slot: slot,
                };
                tokio::spawn(confirm(controller.clone(), batch, wait, second_try));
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

/// Tells each waiter how the task answered it.
fn release(waiters: impl IntoIterator<Item = Waiter>, ack: WriteAck) {
    for waiter in waiters {
        // A waiter that reached its limit is gone.
        match waiter.reply {
            Reply::Ack(reply) => drop(reply.send(ack)),
            Reply::Position(reply) => drop(reply.send(Err(ack))),
        }
    }
}

/// The longest any of `waiters` can wait.
fn longest_limit(waiters: &[Waiter]) -> Duration {
    waiters
        .iter()
        .map(|waiter| waiter.limit)
        .max()
        .unwrap_or_default()
}

/// A position that covers every write in `waiters`, when each of them named its own.
fn named_position(waiters: &[Waiter]) -> Option<WritePosition> {
    let mut positions = waiters.iter().map(|waiter| waiter.position.as_ref());
    let mut named = positions.next()??.clone();
    for position in positions {
        if let Err(error) = named.union_with(position?) {
            warn!(%error, "Failed to combine the positions of waiting writes");
            return None;
        }
    }
    Some(named)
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
    use replication_offset::GtidSet;

    use super::*;

    fn waiter(position: Option<&str>) -> Waiter {
        lsn_waiter(position.map(|gtids| WritePosition::Gtids(GtidSet::parse(gtids).unwrap())))
    }

    fn lsn_waiter(position: Option<WritePosition>) -> Waiter {
        Waiter {
            reply: Reply::Ack(oneshot::channel().0),
            limit: Duration::from_secs(1),
            position,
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
    fn named_position_of_lsns_is_the_highest() {
        let lsn = |lsn: i64| Some(WritePosition::Lsn(Lsn::from(lsn)));
        assert_eq!(
            named_position(&[lsn_waiter(lsn(0x200)), lsn_waiter(lsn(0x100))]),
            lsn(0x200)
        );
        assert_eq!(
            named_position(&[lsn_waiter(lsn(0x200)), lsn_waiter(None)]),
            None
        );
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
