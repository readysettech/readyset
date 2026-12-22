pub(crate) mod channel;
mod domain_metrics;
mod remapped_keys;
mod replay_constants;
pub mod replay_paths;

use remapped_keys::RemappedKeys;
use strum::IntoStaticStr;

use std::borrow::Cow;
use std::cell::{OnceCell, RefMut};
use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::convert::{TryFrom, TryInto};
use std::fmt::Debug;
use std::ops::Bound;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use std::{cell, cmp, mem, process, time};

use ahash::RandomState;
use antithesis_sdk::assert_reachable;
use common::LenMetric;
use dataflow_state::{
    BaseTableState, EvictBytesResult, EvictKeysResult, EvictRandomResult, IndexBuildStatus,
    MaterializedNodeState, PersistenceType, PointKey, RangeKey, RangeLookupResult, SizeReader,
};
use exponential_backoff::Backoff;
use failpoint_macros::set_failpoint;
use futures_util::TryFutureExt;
use futures_util::future::FutureExt;
use futures_util::stream::StreamExt;
pub use internal::DomainIndex;
use itertools::Itertools;
use merging_interval_tree::IntervalTreeSet;
use metrics::{Gauge, counter, gauge, histogram};
use petgraph::graph::NodeIndex;
use readyset_alloc::StdThreadBuildWrapper;
use readyset_client::debug::info::{KeyCount, NodeMaterializedSize, NodeSize};
use readyset_client::internal::{self, Index};
use readyset_client::{
    KeyComparison, KeyComparisonRef, PersistencePoint, ReaderAddress, ReplayKeys, TableStatus,
};
use readyset_data::DfType;
use readyset_errors::{ReadySetError, ReadySetResult, internal, internal_err};
use readyset_sql::ast::{Relation, SqlIdentifier};
use readyset_util::SizeOf;
#[cfg(feature = "failure_injection")]
use readyset_util::failpoints;
use readyset_util::futures::abort_on_panic;
use readyset_util::progress::report_progress_with;
use readyset_util::ranges::{BoundedRange, RangeBounds};
use readyset_util::redacted::Sensitive;
use readyset_util::{Indices, time_scope};
use replication_offset::ReplicationOffset;
use serde::{Deserialize, Serialize};
use timekeeper::{RealTime, SimpleTracker, ThreadTime, Timer, TimerSet};
use tokio::sync::mpsc::{Sender, UnboundedSender};
use tokio_stream::wrappers::UnboundedReceiverStream;
use tracing::{Instrument, debug, error, info, info_span, trace, warn};
use vec1::Vec1;

pub use self::replay_constants::ReplayConstants;
use self::replay_paths::{Destination, ReplayPathSpec, ReplayPaths, Target};
pub use self::replay_paths::{ReplayPath, ReplayPathWithContext};
use crate::domain::NodeOperator::Join;
use crate::domain::channel::{
    ChannelCoordinator, DomainReceiver, DomainSender, ReplayReceiver, ReplaySender,
};
use crate::node::special::EgressTx;
use crate::node::{Column, NodeProcessingResult, ProcessEnv};
use crate::ops::Side;
use crate::payload::{
    self, Eviction, MaterializedState, PacketDiscriminants, PrepareStateKind, PrettyReplayPath,
    ReplayPieceContext,
};
use crate::prelude::*;
use crate::processing::{ColumnMiss, IngredientLookupResult, LookupMode};
use crate::{DomainRequest, Readers, backlog};

const SLOW_LOOP_THRESHOLD: Duration = Duration::from_secs(1);

/// A stub for the cache name used for domain metrics that are emitted during a migration.
const MIGRATION_CACHE_NAME_STUB: &str = "migration";

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Config {
    /// The amount of time to wait before timing out a view request to the domain.
    pub view_request_timeout: time::Duration,

    /// The amount of time to wait before timing out a table request to the domain.
    pub table_request_timeout: time::Duration,

    #[serde(default)]
    pub eviction_kind: crate::EvictionKind,

    /// Whether to emit verbose metrics for the domain.
    #[serde(default)]
    pub verbose_metrics: bool,

    /// Allow fully materialized nodes to be persisted to disk.
    #[serde(default)]
    pub materialization_persistence: bool,
}

const BATCH_SIZE: usize = 256;

#[derive(Debug)]
enum DomainMode {
    Forwarding,
    Replaying {
        to: LocalNodeIndex,
        buffered: VecDeque<Packet>,
        passes: usize,
    },
}

impl PartialEq for DomainMode {
    fn eq(&self, other: &Self) -> bool {
        matches!(
            (self, other),
            (&DomainMode::Forwarding, &DomainMode::Forwarding)
        )
    }
}

#[derive(IntoStaticStr, Serialize, Deserialize, Clone)]
enum TriggerEndpoint {
    None,
    Start(Index),
    End { options: Vec<DomainIndex> },
    Local(Index),
}

impl TriggerEndpoint {
    /// Returns `true` if the trigger endpoint is [`Local`].
    ///
    /// [`Local`]: TriggerEndpoint::Local
    fn is_local(&self) -> bool {
        matches!(self, Self::Local(..))
    }

    /// Returns `true` if the trigger endpoint is [`End`].
    ///
    /// [`End`]: TriggerEndpoint::End
    fn is_end(&self) -> bool {
        matches!(self, Self::End { .. })
    }

    /// Get the trigger index if applicable (for Start and Local variants)
    pub fn trigger_index(&self) -> Option<String> {
        match self {
            Self::Start(idx) | Self::Local(idx) => Some(idx.to_string()),
            _ => None,
        }
    }

    /// Get the trigger source/options (for End variant)
    pub fn trigger_source_options(&self) -> String {
        match self {
            Self::End { options } => {
                format!(
                    "options: [{}]",
                    options
                        .iter()
                        .map(|o| format!("Domain {}", o.index()))
                        .collect::<Vec<_>>()
                        .join(", ")
                )
            }
            _ => String::new(),
        }
    }
}

impl std::fmt::Display for TriggerEndpoint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.into())
    }
}

impl Debug for TriggerEndpoint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::None => write!(f, "None"),
            Self::Start(index) => f.debug_tuple("Start").field(index).finish(),

            Self::End { options } => f
                .debug_struct("End")
                .field(
                    "options",
                    &options
                        .iter()
                        .map(|o| format!("Domain {}", o.index()))
                        .collect::<Vec<_>>(),
                )
                .finish(),
            Self::Local(index) => f.debug_tuple("Local").field(index).finish(),
        }
    }
}

/// A missed key from a partial-state lookup, pairing the replay key (sent upstream)
/// with the miss key (the specific key that missed locally).
///
/// For point lookups in `do_lookup_iter` these are always identical, so `Point` stores
/// the key once. In all other cases (range lookups, or misses during replay processing
/// where a node may transform the key), replay key and miss key can differ.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum ReplayMiss {
    Point(KeyComparison),
    Distinct {
        replay_key: KeyComparison,
        miss_key: KeyComparison,
    },
}

/// The result of `do_lookup`: the records found, the [`ReplayKeys`] of fulfilled keys (Equal
/// and Range partitioned), and the set of replay keys that missed.
struct StateLookupResult<'a> {
    /// Records returned by the lookup
    records: Vec<RecordResult<'a>>,
    /// Keys for which records were found
    found_keys: ReplayKeys,
    /// Keys that missed in partial state, triggering upstream replays.
    replay_keys: HashSet<ReplayMiss>,
}

/// Key for grouping replay misses that can be batched into a single `on_replay_misses` call.
///
/// Within one `handle_replay` call, `tag` is constant (from the replay piece context), so only
/// `idx`, `lookup_columns`, and whether the replay key is a range vary per miss.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct ReplayMissGroup {
    idx: LocalNodeIndex,
    /// Index into [`ReplayMissCollector::columns`].
    lookup_columns: usize,
    is_range: bool,
}

/// Collects and groups replay misses, interning lookup columns to avoid redundant clones.
///
/// During replay processing, hundreds of misses often share the same lookup columns. Rather than
/// cloning the `Vec<usize>` for each miss into the [`ReplayMissGroup`] key, we intern unique
/// column lists here and store a cheap index.
#[derive(Debug, Default)]
struct ReplayMissCollector {
    /// Deduplicated lookup column lists. Typically 1-3 entries per `handle_replay` call.
    columns: Vec<Vec<usize>>,
    /// Grouped misses keyed by (node, interned column index, is_range).
    groups: HashMap<ReplayMissGroup, HashSet<ReplayMiss>>,
}

impl ReplayMissCollector {
    /// Intern a lookup column slice, returning its index.
    fn intern_columns(columns: &mut Vec<Vec<usize>>, cols: &[usize]) -> usize {
        for (i, existing) in columns.iter().enumerate() {
            if existing.as_slice() == cols {
                return i;
            }
        }
        let idx = columns.len();
        columns.push(cols.to_vec());
        idx
    }

    fn make_group(
        columns: &mut Vec<Vec<usize>>,
        miss: &Miss,
        replay_key: &KeyComparison,
    ) -> ReplayMissGroup {
        let cols_idx = Self::intern_columns(columns, &miss.lookup_idx);
        ReplayMissGroup {
            idx: miss.on,
            lookup_columns: cols_idx,
            is_range: replay_key.is_range(),
        }
    }

    /// Add a batch of misses to the collector. We know this is a partial replay.
    /// Consecutive misses typically share the same group, so we hold the HashSet entry open
    /// and only re-traverse the HashMap when the group changes.
    fn insert(&mut self, misses: &[Miss]) {
        let len = misses.len();
        let Self { columns, groups } = self;
        let mut misses = misses.iter();

        let Some(mut miss) = misses.next() else {
            return;
        };
        let mut replay_key = miss
            .replay_key()
            .expect("miss must have replay key in partial replay");
        let mut group = Self::make_group(columns, miss, replay_key);

        'outer: loop {
            let entry = groups
                .entry(group)
                .or_insert_with(|| HashSet::with_capacity(len));

            loop {
                entry.insert(ReplayMiss::Distinct {
                    replay_key: replay_key.clone(),
                    miss_key: miss.lookup_key().clone(),
                });

                let Some(next) = misses.next() else {
                    break 'outer;
                };
                miss = next;
                let rk = miss
                    .replay_key()
                    .expect("miss must have replay key in partial replay");
                let g = Self::make_group(columns, miss, rk);
                replay_key = rk;
                if group != g {
                    group = g;
                    break;
                }
            }
        }
    }

    fn is_empty(&self) -> bool {
        self.groups.is_empty()
    }
}

/// Tracks a replay that needs to be re-issued once the holes that originally
/// caused it to miss have been filled.
///
/// # Invariant
///
/// **Every field MUST participate in `Hash` and `Eq`.** `Domain::handle_replay`
/// dispatches via `waiting.holes.entry(redo).remove_entry()` and then reads
/// `tag` and `replay_key` from the key that `remove_entry` returns — which is
/// the *stored* key, not the lookup key. If any field is excluded from
/// `Hash`/`Eq` (manual impl, `derivative(Hash = "ignore")`, etc.), those reads
/// will silently return values from a different in-flight request,
/// mis-routing replays. If you need to ignore a field, audit
/// `Domain::handle_replay` first.
#[derive(Debug, Eq, PartialEq, Hash, Clone)]
struct Redo {
    tag: Tag,
    replay_key: KeyComparison,
}

/// Map from (node, column_indices) to (key -> redos waiting on that hole).
type RedoMap = HashMap<(LocalNodeIndex, Arc<[usize]>), HashMap<KeyComparison, HashSet<Redo>>>;

/// When a replay misses while being processed, it triggers a replay to backfill the hole that it
/// missed in. We need to ensure that when this happens, we re-run the original replay to fill the
/// hole we *originally* were trying to fill.
///
/// This comes with some complexity:
///
///  - If two replays both hit the *same* hole, we should only request a backfill of it once, but
///    need to re-run *both* replays when the hole is filled.
///  - If one replay hits two *different* holes, we should backfill both holes, but we must ensure
///    that we only re-run the replay once when both holes have been filled.
///
/// To keep track of this, we use the `Waiting` structure below. One is created for every node with
/// at least one outstanding backfill, and contains the necessary bookkeeping to ensure the two
/// behaviors outlined above.
///
/// Note that in the type aliases above, we have chosen to use Vec<usize> instead of Tag to
/// identify a hole. This is because there may be more than one Tag used to fill a given hole, and
/// the set of columns uniquely identifies the set of tags.
#[derive(Debug, Default)]
struct Waiting {
    /// For each eventual redo, how many holes are we waiting for?
    holes: HashMap<Redo, usize>,
    /// For each hole, which redos do we expect we'll have to do?
    /// Outer key is (node, column_indices), inner key is the specific key comparison.
    ///
    /// Note that for extended replay paths, the node is the *target* of the path, *not* the
    /// destination
    redos: RedoMap,
}

impl Waiting {
    /// Record a miss for a given hole and redo. Returns `true` if this is a new hole (i.e. a
    /// replay needs to be dispatched for it).
    fn record_miss(
        &mut self,
        node: LocalNodeIndex,
        column_indices: Arc<[usize]>,
        key: KeyComparison,
        redo: &Redo,
        reserve: Option<usize>,
    ) -> bool {
        let inner = self
            .redos
            .entry((node, column_indices))
            .or_insert_with(|| HashMap::with_capacity(reserve.unwrap_or_default()));
        match inner.entry(key) {
            Entry::Occupied(e) => {
                let redos = e.into_mut();
                if !redos.contains(redo) {
                    redos.insert(redo.clone());
                    *self.holes.entry(redo.clone()).or_default() += 1;
                }
                false
            }
            Entry::Vacant(e) => {
                e.insert(HashSet::from([redo.clone()]));
                *self.holes.entry(redo.clone()).or_default() += 1;
                true
            }
        }
    }
}

/// Data structure representing the set of keys that have been requested by a reader.
///
/// As an optimization, this structure is backed by either a [`HashSet`] if the reader's index is a
/// [`HashMap`], or an [`IntervalTreeSet`] if the reader's index is a [`BTreeMap`] - interval trees
/// can act as sets of points, but are much slower than hash sets for that purpose.
///
/// [`HashMap`]: IndexType::HashMap
/// [`BTreeMap`]: IndexType::BTreeMap
enum RequestedKeys {
    Points(HashSet<Vec1<DfValue>, RandomState>),
    Ranges(IntervalTreeSet<Vec1<DfValue>>),
}

impl RequestedKeys {
    /// Create a new set of requested keys for storing requests to the given [`IndexType`].
    fn new(index_type: IndexType) -> Self {
        match index_type {
            IndexType::HashMap => Self::Points(Default::default()),
            IndexType::BTreeMap => Self::Ranges(Default::default()),
        }
    }

    /// Returns true if `self` contains no keys
    pub(crate) fn is_empty(&self) -> bool {
        match self {
            RequestedKeys::Points(requested) => requested.is_empty(),
            RequestedKeys::Ranges(requested) => requested.is_empty(),
        }
    }

    /// Extend `self` with the given `keys`, mutating `keys` in-place such that it contains only
    /// those keys or subranges of keys that were not already in `self`.
    ///
    /// # Panics
    ///
    /// Panics if `self` is a set of keys for a [`HashMap`] index and any of the keys in `keys` are
    /// ranges.
    ///
    /// [`HashMap`]: IndexType::HashMap`
    fn extend(&mut self, keys: &mut Vec<KeyComparison>) {
        match self {
            RequestedKeys::Points(requested) => keys.retain(|key| {
                requested.insert(
                    key.equal()
                        .expect("RequestedKeys::Points received range key")
                        .clone(),
                )
            }),
            RequestedKeys::Ranges(requested) => {
                *keys = keys
                    .iter()
                    .flat_map(|key| {
                        let diff = requested
                            .get_interval_difference(&key.as_std_range())
                            .map(
                                |(lower, upper): (Bound<&Vec1<DfValue>>, Bound<&Vec1<DfValue>>)| {
                                    (lower.cloned(), upper.cloned())
                                },
                            )
                            .collect::<Vec<_>>();
                        requested.insert_interval::<Vec1<_>, _>(key.as_std_range());
                        diff
                    })
                    .map(|(lower, upper)| {
                        // It is safe to unwrap here because we know we will never get a
                        // `std::ops::Bound::Unbounded` back from the interval tree, since we're
                        // never passing in unbounded bounds
                        let expect_message =
                            "we should never get unbounded bounds back from the interval tree";

                        KeyComparison::Range((
                            lower.try_into().expect(expect_message),
                            upper.try_into().expect(expect_message),
                        ))
                    })
                    .collect()
            }
        }
    }

    /// Mutate `keys` in place such that it only contains keys or subranges of keys that are already
    /// in `self`
    ///
    /// # Panics
    ///
    /// Panics if `self` is a set of keys for a [`HashMap`] index and any of the keys in `keys` are
    /// ranges.
    ///
    /// [`HashMap`]: IndexType::HashMap`
    fn filter_keys(&self, keys: &mut ReplayKeys) {
        match self {
            RequestedKeys::Points(requested) => keys.retain(|key| {
                requested.contains(
                    key.equal()
                        .expect("RequestedKeys::Points received range key"),
                )
            }),
            RequestedKeys::Ranges(requested) => {
                // The interval tree borrows from the key passed to `get_interval_overlaps`, so
                // build a fresh `ReplayKeys` in two passes (equals + ranges) rather than via a
                // chained iterator.
                let expect_bound = "interval tree returned an unbounded bound, but we never pass unbounded \
                     bounds in";
                let expect_empty = "interval tree returned an empty key vector";
                let mut out = ReplayKeys::default();
                let mut consume = |key: KeyComparison| {
                    for (lower, upper) in requested.get_interval_overlaps(&key) {
                        out.insert(KeyComparison::Range((
                            lower
                                .cloned()
                                .map(|l| Vec1::try_from(l).expect(expect_empty))
                                .try_into()
                                .expect(expect_bound),
                            upper
                                .cloned()
                                .map(|u| Vec1::try_from(u).expect(expect_empty))
                                .try_into()
                                .expect(expect_bound),
                        )));
                    }
                };
                for eq in keys.equals() {
                    consume(KeyComparison::Equal(eq.clone()));
                }
                for r in keys.ranges() {
                    consume(KeyComparison::Range(r.clone()));
                }
                *keys = out;
            }
        }
    }

    /// Remove `key` from `self`
    ///
    /// # Panics
    ///
    /// Panics if `self` is a set of keys for a [`HashMap`] index and `key` is a range
    pub(crate) fn remove(&mut self, key: &KeyComparison) {
        match self {
            RequestedKeys::Points(requested) => {
                requested.remove(
                    key.equal()
                        .expect("RequestedKeys::Points received range key"),
                );
            }
            RequestedKeys::Ranges(requested) => {
                requested.remove_interval::<Vec1<_>, _>(&key.as_std_range());
            }
        }
    }
}

/// Struct sent to a worker to start a domain.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DomainBuilder {
    /// The domain's index.
    pub index: DomainIndex,
    /// The shard ID represented by this `DomainBuilder`.
    pub shard: Option<usize>,
    /// The number of shards in the domain.
    pub nshards: usize,
    /// The nodes in the domain.
    pub nodes: DomainNodes,
    /// The domain's persistence setting.
    pub persistence_parameters: PersistenceParameters,
    /// Configuration parameters for the domain.
    pub config: Config,
}

impl DomainBuilder {
    pub fn shard(&self) -> usize {
        self.shard.unwrap_or(0)
    }

    pub fn address(&self) -> DomainIndex {
        self.index
    }

    /// Starts up the domain represented by this `DomainBuilder`.
    /// Returns the Domain and a [`ReplayReceiver`] that should be polled by the Replica
    /// event loop to receive chunked replay packets with backpressure.
    pub fn build(
        self,
        readers: Readers,
        channel_coordinator: Arc<ChannelCoordinator>,
        init_state_tx: Sender<MaterializedState>,
        unquery: bool,
        table_status_tx: UnboundedSender<(Relation, TableStatus)>,
    ) -> (Domain, ReplayReceiver) {
        for n in self.nodes.values() {
            n.borrow_mut().post_deserialize();
        }

        // initially, all nodes are not ready
        let not_ready = self
            .nodes
            .values()
            .map(|n| n.borrow().local_addr())
            .collect::<HashSet<_>>();

        let meta = vec![
            ("index", self.index.to_string()),
            ("shard", self.shard.unwrap_or_default().to_string()),
        ];

        let (replay_sender, replay_receiver) = channel::replay_channel();

        let domain = Domain {
            index: self.index,
            shard: self.shard,
            _nshards: self.nshards,
            persistence_parameters: self.persistence_parameters,
            state: LenMetric::new_meta("state", &meta),
            auxiliary_node_states: LenMetric::new_from(
                self.nodes
                    .iter()
                    .filter_map(|(n, node)| {
                        node.borrow()
                            .initial_auxiliary_state()
                            .map(|state| (n, state))
                    })
                    .collect(),
                "auxillary_node_states",
                &meta,
            ),
            nodes: LenMetric::new_from(self.nodes, "nodes", &meta),
            reader_write_handles: LenMetric::new_meta("reader_write_handles", &meta),
            not_ready: LenMetric::new_from(not_ready, "not_ready", &meta),
            mode: DomainMode::Forwarding,
            waiting: LenMetric::new_meta("waiting", &meta),
            reader_triggered: LenMetric::new_meta("reader_triggered", &meta),
            replay_paths: Default::default(),
            trigger_addresses: Default::default(),
            ingress_inject: LenMetric::new_meta("ingress_inject", &meta),
            readers,
            channel_coordinator,
            timed_purges: LenMetric::new_meta("timed_purges", &meta),
            pending_publishes: HashSet::new(),
            delayed_for_self: LenMetric::new_meta("delayed_for_self", &meta),
            published: Default::default(),
            total_time: Timer::new(),
            total_ptime: Timer::new(),
            wait_time: Timer::new(),
            process_times: TimerSet::new(),
            process_ptimes: TimerSet::new(),
            total_replay_time: Timer::new(),
            total_forward_time: Timer::new(),
            metrics: domain_metrics::DomainMetrics::new(self.config.verbose_metrics),
            eviction_kind: self.config.eviction_kind,
            unquery_after_eviction: unquery,
            remapped_keys: LenMetric::new_meta("remapped_keys", &meta),
            init_state_tx,
            materialization_persistence: self.config.materialization_persistence,
            table_status_tx,
            replay_sender,
            replay_buffered_writes: gauge!(
                metric::DOMAIN_REPLAY_BUFFERED_WRITES,
                "index" => self.index.to_string(),
                "shard" => self.shard.unwrap_or_default().to_string(),
            ),
        };
        // Publish first. Otherwise, the controller could read an empty map of replication offsets
        // before the base tables open.
        domain.publish_state();
        domain
            .channel_coordinator
            .insert_published_state(domain.index, &domain.published);

        (domain, replay_receiver)
    }
}

#[derive(Clone, Debug)]
struct TimedPurge {
    time: time::Instant,
    view: LocalNodeIndex,
    keys: ReplayKeys,
}

#[derive(Clone)]
enum PublishedNodeSize {
    InMemory(NodeSize),
    /// The size of a node with state in RocksDB. The estimate is slow, so only compute it when the
    /// size is read.
    Persistent {
        reader: Arc<SizeReader>,
        auxiliary_bytes: usize,
    },
}

impl PublishedNodeSize {
    fn read(&self) -> Option<NodeSize> {
        match self {
            Self::InMemory(size) => Some(*size),
            Self::Persistent {
                reader,
                auxiliary_bytes,
            } => {
                let mut size = reader.read()?;
                size.bytes.0 += auxiliary_bytes;
                Some(size)
            }
        }
    }
}

/// State of a domain that other threads can read without waiting for the domain.
#[derive(Default)]
pub struct PublishedState {
    /// Bytes of in-memory state that is partially materialized. Eviction can free it.
    pub partial: AtomicUsize,
    /// Bytes of in-memory state that is fully materialized. Eviction can't free it.
    pub full: AtomicUsize,
    replication_offsets: Mutex<NodeMap<BaseTableState<Option<ReplicationOffset>>>>,
    node_sizes: Mutex<Vec<(NodeIndex, PublishedNodeSize)>>,
}

impl PublishedState {
    pub fn replication_offsets(&self) -> NodeMap<BaseTableState<Option<ReplicationOffset>>> {
        self.replication_offsets
            .lock()
            .expect("poisoned mutex")
            .clone()
    }

    /// Return the sizes of the nodes that have state. This reads from RocksDB, so it can block.
    pub fn node_sizes(&self) -> Vec<(NodeIndex, NodeSize)> {
        // Copy the entries so that the domain can publish during the reads
        let node_sizes = self.node_sizes.lock().expect("poisoned mutex").clone();
        node_sizes
            .iter()
            .filter_map(|(node, size)| Some((*node, size.read()?)))
            .collect()
    }
}

/// A [`Domain`] is a well-connected sub-graph of the overall dataflow graph, used as the unit
/// of execution of the dataflow engine. The dataflow graph is split up into domains using
/// [heuristics](../src/readyset_server/controller/migrate/assignment.rs.html)
/// Domains are [scheduled](../src/readyset_server/controller/migrate/scheduling.rs.html)
/// onto workers.
pub struct Domain {
    /// This must be the first field so that it is dropped as soon as the domain exits. Fields are
    /// dropped in order, and `state` is slow to drop because it closes RocksDB.
    published: Arc<PublishedState>,
    index: DomainIndex,
    shard: Option<usize>,
    _nshards: usize,
    /// Map of nodes managed by this domain
    ///
    /// # Invariants
    ///
    /// * All nodes mentioned in `self.replay_paths` and `self.not_ready` must exist in
    ///   `self.nodes`
    /// * All keys of `self.state` and `self.auxiliary_node_states` must also be keys in
    ///   `self.nodes` * `nodes` cannot be empty
    nodes: LenMetric<DomainNodes>,
    /// State for all materialized non-reader nodes managed by this domain
    ///
    /// Invariant: All keys of `self.state` must also be keys in `self.nodes`
    state: LenMetric<StateMap>,
    /// State for internal nodes managed by this domain
    ///
    /// Invariant: All keys of `self.auxiliary_node_states` must also be keys in
    /// `self.nodes`
    auxiliary_node_states: LenMetric<AuxiliaryNodeStateMap>,
    /// State for all reader nodes managed by this domain
    ///
    /// Invariant: All keys of `self.reader_write_handles` must also be keys in `self.nodes`
    reader_write_handles: LenMetric<NodeMap<backlog::WriteHandle>>,
    not_ready: LenMetric<HashSet<LocalNodeIndex>>,
    ingress_inject: LenMetric<NodeMap<(usize, Vec<DfValue>)>>,
    persistence_parameters: PersistenceParameters,
    mode: DomainMode,
    waiting: LenMetric<NodeMap<Waiting>>,
    remapped_keys: LenMetric<RemappedKeys>,
    trigger_addresses: NodeMap<Vec<DomainIndex>>,
    /// Replay paths that go through this domain
    replay_paths: ReplayPaths,
    /// Map from node ID to an interval tree of the keys of all current pending upqueries to that
    /// node
    reader_triggered: LenMetric<NodeMap<RequestedKeys>>,
    /// Queue of purge operations to be performed on reader nodes at some point in the future, used
    /// as part of the implementation of materialization frontiers
    ///
    /// # Invariants
    ///
    /// * Each node referenced by a `view` of a TimedPurge must be in `self.nodes`
    /// * Each node referenced by a `view` of a TimedPurge must be a reader node
    timed_purges: LenMetric<VecDeque<TimedPurge>>,
    /// Reader nodes with a pending background publish to drain accumulated writes
    /// and keep the upquery publish path fast.
    pending_publishes: HashSet<LocalNodeIndex>,
    readers: Readers,
    channel_coordinator: Arc<ChannelCoordinator>,
    delayed_for_self: LenMetric<VecDeque<Packet>>,
    total_time: Timer<SimpleTracker, RealTime>,
    total_ptime: Timer<SimpleTracker, ThreadTime>,
    wait_time: Timer<SimpleTracker, RealTime>,
    process_times: TimerSet<LocalNodeIndex, SimpleTracker, RealTime>,
    process_ptimes: TimerSet<LocalNodeIndex, SimpleTracker, ThreadTime>,
    /// time spent processing replays
    total_replay_time: Timer<SimpleTracker, RealTime>,
    /// time spent processing ordinary, forward updates
    total_forward_time: Timer<SimpleTracker, RealTime>,
    metrics: domain_metrics::DomainMetrics,
    eviction_kind: crate::EvictionKind,
    unquery_after_eviction: bool,
    /// This channel is used to notify the replica that a base node has its persistent state
    /// initialized.
    /// This allow us to asynchronously run that process, and avoid any bottlenecks on the
    /// initialization of their state.
    init_state_tx: tokio::sync::mpsc::Sender<MaterializedState>,
    materialization_persistence: bool,
    /// Any TableStatus updates sent here will be sent to the current controller.
    table_status_tx: UnboundedSender<(Relation, TableStatus)>,
    /// Sender for the bounded replay channel. Cloned and moved into the replay thread
    /// for backpressure during full materialization replays.
    replay_sender: ReplaySender,
    /// Gauge handle for live writes buffered behind an in-progress full replay (REA-6688),
    /// resolved once at build time so the per-dispatch buffering path avoids re-hashing labels.
    replay_buffered_writes: Gauge,
}

/// Escape `-`, which separates the parts of a base table's RocksDB directory name, `/`, which
/// separates path components, and `=`, the escape character, as `=` and the character's hex code.
fn escape_file_name_part(s: &str) -> Cow<'_, str> {
    if !s.contains(['=', '-', '/']) {
        return Cow::Borrowed(s);
    }
    let mut escaped = String::with_capacity(s.len() + 4);
    for c in s.chars() {
        match c {
            '=' => escaped.push_str("=3D"),
            '-' => escaped.push_str("=2D"),
            '/' => escaped.push_str("=2F"),
            c => escaped.push(c),
        }
    }
    Cow::Owned(escaped)
}

/// Return the name of a base table's RocksDB directory, with each part escaped so that `-` only
/// appears between parts.
///
/// A table in a catalog always has a schema part, and a lone `=` stands for no schema, since
/// escaping never produces it.
fn base_table_file_name(prefix: &str, table: &Relation, shard: usize) -> String {
    let prefix = prefix.replace('-', "_");
    let name = escape_file_name_part(&table.name);
    let schema = table.schema.as_deref().map(escape_file_name_part);
    match (&table.catalog, schema) {
        (Some(catalog), schema) => format!(
            "{prefix}-{}-{}-{name}-{shard}",
            escape_file_name_part(catalog),
            schema.unwrap_or(Cow::Borrowed("="))
        ),
        (None, Some(schema)) => format!("{prefix}-{schema}-{name}-{shard}"),
        (None, None) => format!("{prefix}-{name}-{shard}"),
    }
}

/// Return the name of a base table's RocksDB directory from before schema and table names were
/// escaped, or `None` for a table in a catalog, which never had such a name.
fn legacy_base_table_file_name(prefix: &str, table: &Relation, shard: usize) -> Option<String> {
    if table.catalog.is_some() {
        return None;
    }
    let prefix = prefix.replace('-', "_");
    Some(match &table.schema {
        Some(schema) => format!("{prefix}-{schema}-{}-{shard}", table.name),
        None => format!("{prefix}-{}-{shard}", table.name),
    })
}

/// Creates the materialized node state for the given node.
/// This is used to deferred the creation of the persistent state to a separate task, as we know
/// it takes a lot of time for large tables.
/// Upon completion, this method will send the node index and the pointer to the new
/// `PersistentState` through the `sender`.
#[allow(clippy::too_many_arguments)]
async fn initialize_state(
    node_idx: LocalNodeIndex,
    indices: HashSet<Index>,
    base_name: String,
    legacy_name: Option<String>,
    table: Relation,
    unique_keys: Vec<Box<[usize]>>,
    persistence_params: PersistenceParameters,
    sender: Sender<MaterializedState>,
    table_status_tx: UnboundedSender<(Relation, TableStatus)>,
) -> ReadySetResult<()> {
    trace!("running separate task to initialize base node persistent state");
    let reported_once = Arc::new(AtomicBool::new(false));
    let mut s = MaterializedNodeState::Persistent(
        report_progress_with(
            Backoff::new(
                u32::MAX,
                Duration::from_secs(10),
                Some(Duration::from_secs(300)),
            ),
            {
                let base_name = base_name.clone();
                let reported_once = Arc::clone(&reported_once);
                move || {
                    reported_once.store(true, Ordering::Relaxed);
                    let base_name = base_name.clone();
                    async move {
                        info!(%base_name, %node_idx, "Still initializing state");
                    }
                }
            },
            {
                let base_name = base_name.clone();
                tokio::task::spawn_blocking(move || {
                    if let Some(legacy_name) = legacy_name.filter(|n| *n != base_name) {
                        match persistence_params.rename_legacy_db(&legacy_name, &base_name) {
                            Ok(true) => info!(%legacy_name, %base_name, "Renamed base table state"),
                            Ok(false) => {}
                            Err(error) => warn!(
                                %error,
                                %legacy_name,
                                %base_name,
                                "Failed to rename base table state"
                            ),
                        }
                    }
                    PersistentState::new(
                        base_name,
                        Some(table),
                        unique_keys,
                        &persistence_params,
                        PersistenceType::BaseTable,
                        Some(table_status_tx),
                    )
                    .map_err(|e| ReadySetError::from(e))
                })
            }
            .fuse(),
        )
        .await
        .unwrap()?,
    );
    for idx in indices {
        s.add_index(idx, None);
    }
    if reported_once.load(Ordering::Relaxed) {
        info!(%base_name, %node_idx, "Finished initializing state");
    } else {
        trace!("done initializing persistent state! notifying replica");
    }
    let state = MaterializedState {
        node: node_idx,
        state: Box::new(s),
    };
    // The receiver is gone once the domain has exited, as at shutdown; no one reads the state then.
    if sender.send(state).await.is_err() {
        info!(%base_name, %node_idx, "Domain exited before its base table state was initialized");
    }
    Ok(())
}

impl Domain {
    /// Return the unique index for this domain
    pub fn index(&self) -> DomainIndex {
        self.index
    }

    /// Return this domain's shard
    pub fn shard(&self) -> usize {
        self.shard.unwrap_or(0)
    }

    fn snapshotting_base_nodes(&self) -> Vec<LocalNodeIndex> {
        self.state
            .iter()
            .filter_map(|(idx, s)| match s.as_persistent() {
                Some(p_state) if p_state.is_snapshotting() => Some(idx),
                _ => None,
            })
            .collect()
    }

    fn find_tags(
        &self,
        keys: &[KeyComparison],
        cols: &[usize],
        dst: Destination,
        target: Target,
        dst_index: Option<&Index>,
        context: &str,
    ) -> ReadySetResult<HashSet<Tag>> {
        let index = Index::new(IndexType::best_for_keys(keys), cols.to_vec());
        let candidate_tags = self
            .replay_paths
            .tags_for_index(dst, target, &index)
            .cloned()
            .unwrap_or_default();

        // If dst_index is provided (for extended replay paths), filter tags to only those
        // whose destination_index matches the queried index
        let tags = if let Some(dst_idx) = dst_index {
            candidate_tags
                .into_iter()
                .filter(|&tag| {
                    if let Some(path) = self.replay_paths.get(tag) {
                        // For extended replay paths, check if destination_index matches
                        if dst.0 != target.0 {
                            path.destination_index
                                .as_ref()
                                .map(|di| di.columns == dst_idx.columns)
                                .unwrap_or(false)
                        } else {
                            // For normal replay paths, no filtering needed
                            true
                        }
                    } else {
                        false
                    }
                })
                .collect::<HashSet<_>>()
        } else {
            candidate_tags
        };

        invariant!(
            !tags.is_empty(),
            "no tag found for value {:?} in {}.{:?}{}{} [context: {}]",
            Sensitive(&keys),
            dst.0,
            index,
            if dst.0 == target.0 {
                "".to_owned()
            } else {
                format!(" (targeting {})", target.0)
            },
            if let Some(dst_idx) = dst_index {
                format!(" (from destination index {:?})", dst_idx)
            } else {
                "".to_owned()
            },
            context
        );
        Ok(tags)
    }

    /// Initiate a replay for a miss represented by the given keys and column indices in the given
    /// node.
    ///
    /// Passed both the *destination* node (the node which must be the final node in the replay
    /// path) in addition to the *target* node (the node containing the index which must be filled).
    /// Usually, these will be the same node, except in  the case of *extended* replay paths. See
    /// [the docs section on straddled joins][straddled-joins] for more information about extended
    /// replay paths
    ///
    /// [straddled-joins]: http://docs/dataflow/replay_paths.html#straddled-joins
    ///
    /// # Invariants
    ///
    /// * `miss_columns` must not be empty
    /// * `dst` and `target` must both be nodes in this domain
    #[allow(clippy::too_many_arguments)]
    fn find_tags_and_replay(
        &mut self,
        ex: &mut dyn Executor,
        miss_keys: Vec<KeyComparison>,
        miss_columns: &[usize],
        dst: Destination,
        target: Target,
        cache_name: Relation,
        dst_index: Option<&Index>,
    ) -> ReadySetResult<()> {
        let tags = self
            .find_tags(&miss_keys, miss_columns, dst, target, dst_index, "upquery")
            .inspect_err(|_| {
                antithesis_sdk::assert_unreachable!(
                    "upquery found no replay path for a miss",
                    &serde_json::json!({
                        "node": dst.0.id(),
                        "target": target.0.id(),
                        "cols": miss_columns,
                        "extended": dst_index.is_some(),
                    })
                );
            })?;

        for &tag in &tags {
            let (miss_keys, cache_name) = (miss_keys.clone(), cache_name.clone());
            if self.replay_paths[tag].trigger.is_local() {
                self.request_partial_replay_local(tag, miss_keys, cache_name);
            } else {
                self.request_partial_replay(ex, tag, miss_keys, cache_name)?;
            }
        }

        Ok(())
    }

    /// For generated columns (e.g. straddled joins), remap a single miss through the node's
    /// `handle_upquery` and record any upstream key mappings needed for eviction translation.
    /// Returns the list of remapped `ColumnMiss`es to replay.
    fn remap_generated_miss(
        &mut self,
        miss_in: LocalNodeIndex,
        miss_columns: Arc<[usize]>,
        replay_key: &KeyComparison,
        miss_key: KeyComparison,
    ) -> ReadySetResult<Vec<ColumnMiss>> {
        let miss = ColumnMiss {
            node: miss_in,
            column_indices: Arc::clone(&miss_columns),
            missed_keys: vec1![miss_key],
        };
        let remapped = self.nodes[miss_in].borrow_mut().handle_upquery(miss)?;
        trace!(?remapped, "Remapped misses on generated columns");

        // Record that we remapped these keys, so that any evictions on the upstream keys can
        // be translated into the original keys. If the node we missed in is fully materialized,
        // we don't need to record the remaps, since we're guaranteed not to get any evictions
        // on the upstream keys.
        for upstream_miss in &remapped {
            let Some(state) = self.state.get(upstream_miss.node) else {
                continue;
            };
            if state.is_partial() {
                self.remapped_keys.insert(
                    miss_in,
                    Arc::clone(&miss_columns),
                    replay_key.clone(),
                    upstream_miss.clone(),
                )
            }
        }

        // For straddled joins, handle_upquery returns a pair of misses. One from left and one
        // for right. We only take the first miss/upquery path (left) and the other side will
        // be triggered in on_input when we have the join conditions.
        let lhs_misses =
            if let Join(join) = self.nodes[miss_in].borrow_mut().as_mut_internal().unwrap() {
                if !join.is_rhs_full_mat() {
                    remapped.clone()
                } else {
                    debug_assert!(remapped.len() == 2);
                    let side = join.side_to_trigger_upquery();
                    let (this_key, other_key) = match side {
                        Side::Left => (remapped[0].clone(), remapped[1].clone()),
                        Side::Right => (remapped[1].clone(), remapped[0].clone()),
                    };

                    // Handle the case where multiple entries for the same column may exist in
                    // an IN(?, ?, ?)
                    join.add_missing_upquery(
                        this_key.missed_keys.clone().to_vec(),
                        side,
                        &miss_columns,
                        other_key,
                    );
                    vec![this_key]
                }
            } else {
                remapped
            };

        invariant!(
            !lhs_misses.is_empty(),
            "columns {:?} in {} are generated, but could not remap an upquery",
            miss_columns,
            miss_in
        );
        Ok(lhs_misses)
    }

    /// Record a single column miss into `Waiting` and collect keys that need replays.
    fn record_column_miss(
        w: &mut Waiting,
        needed_replays: &mut HashMap<(Target, Arc<[usize]>), Vec<KeyComparison>>,
        miss: ColumnMiss,
        redo: &Redo,
        reserve: Option<usize>,
    ) {
        let ColumnMiss {
            node,
            column_indices,
            missed_keys,
        } = miss;
        let replays = needed_replays
            .entry((Target(node), Arc::clone(&column_indices)))
            .or_insert_with(|| Vec::with_capacity(reserve.unwrap_or_default()));
        for miss_key in missed_keys {
            if w.record_miss(
                node,
                Arc::clone(&column_indices),
                miss_key.clone(),
                redo,
                reserve,
            ) {
                replays.push(miss_key);
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn on_replay_misses(
        &mut self,
        ex: &mut dyn Executor,
        miss_in: LocalNodeIndex,
        miss_columns: &[usize],
        missed_keys: HashSet<ReplayMiss>,
        needed_for: Tag,
        cache_name: Relation,
    ) -> ReadySetResult<()> {
        let num_keys = missed_keys.len();

        // when the replay eventually succeeds, we want to re-do the replay.
        let mut w = self.waiting.remove(miss_in).unwrap_or_default();
        w.holes.reserve(num_keys);

        self.metrics.inc_replay_misses(&cache_name, num_keys);

        let is_generated = self
            .replay_paths
            .columns_are_generated(miss_in, miss_columns);

        // Map of replays we need to do, grouped by the set of columns at the *target* of the replay
        // (which in the case of remapped upqueries might be different than the columns we missed
        // on!)
        let mut needed_replays: HashMap<(Target, Arc<[usize]>), Vec<KeyComparison>> =
            Default::default();

        let miss_columns_arc: Arc<[usize]> = Arc::from(miss_columns);

        for replay_miss in missed_keys {
            let (replay_key, miss_key) = match replay_miss {
                ReplayMiss::Point(key) => {
                    let miss_key = key.clone();
                    (key, miss_key)
                }
                ReplayMiss::Distinct {
                    replay_key,
                    miss_key,
                } => (replay_key, miss_key),
            };
            let redo = Redo {
                tag: needed_for,
                replay_key,
            };

            if is_generated {
                let misses = self.remap_generated_miss(
                    miss_in,
                    Arc::clone(&miss_columns_arc),
                    &redo.replay_key,
                    miss_key,
                )?;
                for miss in misses {
                    Self::record_column_miss(&mut w, &mut needed_replays, miss, &redo, None);
                }
            } else {
                Self::record_column_miss(
                    &mut w,
                    &mut needed_replays,
                    ColumnMiss {
                        node: miss_in,
                        column_indices: Arc::clone(&miss_columns_arc),
                        missed_keys: vec1![miss_key],
                    },
                    &redo,
                    Some(num_keys),
                );
            }
        }

        self.waiting.insert(miss_in, w);

        // For extended replay paths (straddled joins), we need to pass the destination index
        // so we can filter tags to only those that match the original queried index.
        // Only use dst_index filtering if columns were generated (is_generated), meaning this
        // is a node with multiple indices that might share upstream keys.
        let dst_index = if is_generated {
            Some(Index::new(IndexType::HashMap, miss_columns.to_vec()))
        } else {
            None
        };

        for ((target, columns), keys) in needed_replays {
            // Only pass dst_index if this is an extended replay path (dst != target) AND
            // the columns were generated (is_generated)
            let dst_idx_param = if miss_in != target.0 && dst_index.is_some() {
                dst_index.as_ref()
            } else {
                None
            };
            self.find_tags_and_replay(
                ex,
                keys,
                &columns,
                Destination(miss_in),
                target,
                cache_name.clone(),
                dst_idx_param,
            )?
        }

        Ok(())
    }

    /// Send a partial replay request to oneself.
    ///
    /// In theory we could just call self.seed_all, and everything would be good.  However,
    /// then we start recursing, which could get us into sad situations where we break
    /// invariants where some piece of code is assuming that it is the only thing processing
    /// at the time (think, e.g., borrow_mut()).
    ///
    /// For example, consider the case where two misses occurred on the same key.  Normally,
    /// those requests would be deduplicated so that we don't get two replay responses for the
    /// same key later.  However, the way we do that is by tracking keys we have requested in
    /// self.waiting.redos (see `redundant` in `on_replay_miss`).  In particular, on_replay_miss
    /// is called while looping over all the misses that need replays, and while the first miss
    /// of a given key will trigger a replay, the second will not.  If we call `seed_all`
    /// directly here, that might immediately fill in this key and remove the entry. when the
    /// next miss (for the same key) is then hit in the outer iteration, it will *also* request
    /// a replay of that same key, which gets us into trouble with `State::mark_filled`.
    ///
    /// So instead, we simply keep track of the fact that we have a replay to handle, and then
    /// get back to it after all processing has finished (at the bottom of `Self::handle()`).
    fn request_partial_replay_local(
        &mut self,
        tag: Tag,
        keys: Vec<KeyComparison>,
        cache_name: Relation,
    ) {
        trace!(?tag, ?keys, "sending replay request to self");
        self.delayed_for_self
            .push_back(Packet::RequestPartialReplay(RequestPartialReplay {
                tag,
                keys,
                cache_name,
            }));
    }

    /// Send a partial replay request for keys to the replay path indicated by tag
    ///
    /// # Invariants
    ///
    /// * `tag` must be a tag for a valid replay path
    fn request_partial_replay(
        &mut self,
        ex: &mut dyn Executor,
        tag: Tag,
        keys: Vec<KeyComparison>,
        cache_name: Relation,
    ) -> ReadySetResult<()> {
        let pkt = |keys| {
            Packet::RequestPartialReplay(RequestPartialReplay {
                tag,
                keys,
                cache_name: cache_name.clone(),
            })
        };

        self.send_to_tag(ex, tag, keys, pkt)
    }

    fn send_to_tag<P>(
        &mut self,
        ex: &mut dyn Executor,
        tag: Tag,
        keys: Vec<KeyComparison>,
        pkt: P,
    ) -> ReadySetResult<()>
    where
        P: Fn(Vec<KeyComparison>) -> Packet,
    {
        let TriggerEndpoint::End { ref mut options } =
            self.replay_paths.get_mut(tag).unwrap().trigger
        else {
            internal!("asked to replay along non-existing path");
        };

        // sharding is gone, so there is exactly one source domain shard
        invariant_eq!(options.len(), 1);
        trace!(?tag, ?keys, "sending replay request");
        ex.send(options[0], pkt(keys));

        Ok(())
    }

    /// Called when a partial replay has been completed
    ///
    /// # Invariants
    ///
    /// * `tag` must be a valid replay tag
    fn finished_partial_replay(&mut self, tag: Tag, num: usize) -> ReadySetResult<()> {
        match self.replay_paths[tag].trigger {
            TriggerEndpoint::End { .. } => {
                // A backfill request we made to another domain was just satisfied!
                let mut requests_satisfied = 0;
                let last = self.replay_paths[tag].last_segment();
                if let Some(target) = self.replay_paths[tag].target_node() {
                    if let Some(tags) = self.replay_paths.tags_for_index(
                        Destination(last.node),
                        Target(target),
                        // We already know it's a partial replay path, so it must have a partial
                        // key
                        last.partial_index.as_ref().unwrap(),
                    ) {
                        requests_satisfied = tags
                            .iter()
                            .filter(|tag| self.replay_paths[**tag].trigger.is_end())
                            .count();
                    }
                } else {
                    internal!(
                        "Finished replay to a domain that does not contain the target of the replay path (tag: {:?})",
                        tag
                    );
                }

                // we also sent that many requests *per key*.
                requests_satisfied *= num;
                trace!(num_done = requests_satisfied, "notified of finished replay");
                Ok(())
            }
            TriggerEndpoint::Local(..) => {
                // didn't count against our quote, so we're also not decrementing
                Ok(())
            }
            TriggerEndpoint::Start(..) | TriggerEndpoint::None => {
                internal!();
            }
        }
    }

    fn dispatch(&mut self, m: Packet, executor: &mut dyn Executor) -> ReadySetResult<()> {
        let src = m.src();
        let me = m.dst();

        if !self.nodes.contains_key(me) {
            error!(%src, %me, "Packet destined for node that does not exist");
            return Ok(());
        }

        match self.mode {
            DomainMode::Forwarding => (),
            DomainMode::Replaying {
                ref to,
                ref mut buffered,
                ..
            } if to == &me => {
                // Write to the target after its snapshot, before the replay finishes. The barrier
                // already flipped us to `Replaying`, so it buffers here instead of falling to the
                // not-ready guard below and being dropped (REA-6688). Drained by `finish_replay`.
                assert_reachable!("live write buffered for a node migrating its reader (REA-6688)");
                buffered.push_back(m);
                self.replay_buffered_writes.set(buffered.len() as f64);
                return Ok(());
            }
            DomainMode::Replaying { .. } => (),
        }

        if !self.not_ready.is_empty() && self.not_ready.contains(&me) {
            // Writes to base nodes should never arrive before the node is ready.
            // If this happens, something is fundamentally broken in initialization
            // ordering. Fail fast rather than silently dropping data.
            if matches!(m, Packet::Input(_)) && self.nodes[me].borrow().is_base() {
                internal!(
                    "Packet::Input arrived at not-ready base node {}; this would silently \
                     drop data. This indicates a bug in initialization ordering.",
                    me
                );
            }
            return Ok(());
        }

        let (mut m, evictions) = {
            let mut n = self.nodes[me].borrow_mut();
            self.process_times.start(me);
            self.process_ptimes.start(me);
            let mut m = Some(m);
            let NodeProcessingResult {
                misses, captured, ..
            } = n.process(
                &mut m,
                None,
                true,
                ProcessEnv {
                    state: &mut self.state,
                    reader_write_handles: &mut self.reader_write_handles,
                    nodes: &self.nodes,
                    executor,
                    shard: self.shard,
                    auxiliary_node_states: &mut self.auxiliary_node_states,
                },
            )?;
            assert_eq!(captured.len(), 0);
            self.process_ptimes.stop();
            self.process_times.stop();

            if m.is_none() {
                // no need to deal with our children if we're not sending them anything
                return Ok(());
            }

            // normally, we ignore misses during regular forwarding.
            // however, we have to be a little careful in the case of joins.
            let evictions = if n.is_internal() && n.is_join()? && !misses.is_empty() {
                // [note: downstream-join-evictions]
                //
                // there are two possible cases here:
                //
                //  - this is a write that will hit a hole in every downstream materialization.
                //    dropping it is totally safe!
                //  - this is a write that will update an entry in some downstream materialization.
                //    this is *not* allowed! we *must* ensure that downstream remains up to date.
                //    but how can we? we missed in the other side of the join, so we can't produce
                //    the necessary output record... what we *can* do though is evict from any
                //    downstream, and then we guarantee that we're in case 1!
                //
                // if you're curious about how we may have ended up in case 2 above, here are two
                // ways:
                //
                //  - some downstream view is partial over the join key. some time in the past, it
                //    requested a replay of key k. that replay produced *no* rows from the side that
                //    was replayed. this in turn means that no lookup was performed on the other
                //    side of the join, and so k wasn't replayed to that other side (which then
                //    still has a hole!). in that case, any subsequent write with k in the join
                //    column from the replay side will miss in the other side.
                //  - some downstream view is partial over a column that is *not* the join key. in
                //    the past, it replayed some key k, which means that we aren't allowed to drop
                //    any write with k in that column. now, a write comes along with k in that
                //    replay column, but with some hitherto unseen key z in the join column. if the
                //    replay of k never caused a lookup of z in the other side of the join, then the
                //    other side will have a hole. thus, we end up in the situation where we need to
                //    forward a write through the join, but we miss.
                //
                // unfortunately, we can't easily distinguish between the case where we have to
                // evict and the case where we don't (at least not currently), so we *always* need
                // to evict when this happens. this shouldn't normally be *too* bad, because writes
                // are likely to be dropped before they even reach the join in most benign cases
                // (e.g., in an ingress). this can be remedied somewhat in the future by ensuring
                // that the first of the two causes outlined above can't happen (by always doing a
                // lookup on the replay key, even if there are now rows). then we know that the
                // *only* case where we have to evict is when the replay key != the join key.
                let from = self
                    .nodes
                    .get(src)
                    .ok_or_else(|| ReadySetError::NoSuchNode(src.id()))?
                    .borrow()
                    .global_addr();
                // first, what partial replay paths go through this node, from the parent we
                // originally received the update from?
                let deps: Vec<(Tag, Vec<usize>)> = self.replay_paths.paths_through(&n, from);
                let mut evictions: HashMap<Tag, HashSet<KeyComparison>> = HashMap::new();
                for miss in misses {
                    for (tag, cols) in &deps {
                        evictions.entry(*tag).or_default().insert(
                            miss.record
                                .cloned_indices(cols.iter().copied())
                                .unwrap()
                                .try_into()
                                .unwrap(),
                        );
                    }
                }

                Some(evictions)
            } else {
                None
            };

            (m, evictions)
        };

        if let Some(evictions) = evictions {
            // now send evictions for all the (tag, [key]) things in evictions
            for (tag, keys) in evictions {
                self.handle_eviction(
                    Eviction::Keys {
                        keys: keys.into_iter().collect(),
                        link: Link::new(src, me),
                        tag,
                    },
                    executor,
                    None,
                )?;
            }
        }

        match m.as_ref().unwrap() {
            Packet::Update(x) if x.is_empty() => {
                // no need to deal with our children if we're not sending them anything
                return Ok(());
            }
            Packet::Update(_) => {}
            Packet::ReplayPiece { .. } => {
                internal!("Replay should never go through dispatch.");
            }
            m => {
                internal!("dispatch process got {:?}", m);
            }
        }

        // NOTE: we can't directly iterate over .children due to self.dispatch in the loop
        let nchildren = self.nodes[me].borrow().children().len();
        for i in 0..nchildren {
            // avoid cloning if we can
            let mut m = if i == nchildren - 1 {
                m.take().unwrap()
            } else {
                m.clone().unwrap()
            };

            let childi = self.nodes[me].borrow().children()[i];

            m.link_mut().src = me;
            m.link_mut().dst = childi;

            self.dispatch(m, executor)?;
        }
        Ok(())
    }

    #[inline(always)]
    fn handle_add_node(
        &mut self,
        mut node: Node,
        parents: Vec<LocalNodeIndex>,
    ) -> ReadySetResult<Option<Vec<u8>>> {
        node.post_deserialize();
        let addr = node.local_addr();
        let aux_state = node.initial_auxiliary_state();
        self.not_ready.insert(addr);

        for p in parents {
            self.nodes
                .get_mut(p)
                .unwrap()
                .borrow_mut()
                .add_child(node.local_addr());
        }
        self.nodes.insert(addr, cell::RefCell::new(node));
        if let Some(aux_state) = aux_state {
            self.auxiliary_node_states.insert(addr, aux_state);
        }
        trace!(local = addr.id(), "new node incorporated");
        Ok(None)
    }

    #[inline(always)]
    fn handle_remove_nodes(
        &mut self,
        nodes: Vec<LocalNodeIndex>,
    ) -> ReadySetResult<Option<Vec<u8>>> {
        for &node in &nodes {
            self.nodes
                .get(node)
                .ok_or_else(|| ReadySetError::NoSuchNode(node.id()))?
                .borrow_mut()
                .remove();
            if let Some(state) = self.state.remove(node) {
                state.tear_down()?;
            };
            self.auxiliary_node_states.remove(node);
            self.reader_write_handles.remove(node);
            trace!(local = node.id(), "node removed");
        }

        for node in nodes {
            for cn in self.nodes.iter_mut() {
                cn.1.borrow_mut().try_remove_child(node);
                // NOTE: since nodes are always removed leaves-first, it's not
                // important to update parent pointers here
            }
        }
        Ok(None)
    }

    #[inline(always)]
    fn handle_add_base_column(
        &mut self,
        node: LocalNodeIndex,
        column: Column,
        default: DfValue,
    ) -> ReadySetResult<Option<Vec<u8>>> {
        let mut n = self
            .nodes
            .get(node)
            .ok_or_else(|| ReadySetError::NoSuchNode(node.id()))?
            .borrow_mut();
        n.add_column(column);
        if let Some(b) = n.get_base_mut() {
            b.add_column(default)?;
        } else if n.is_ingress() {
            self.ingress_inject
                .entry(node)
                .or_insert_with(|| (n.columns().len(), Vec::new()))
                .1
                .push(default);
        } else {
            internal!("node unrelated to base got AddBaseColumn");
        }
        Ok(None)
    }

    #[inline(always)]
    fn handle_drop_base_column(
        &mut self,
        node: LocalNodeIndex,
        column: usize,
    ) -> ReadySetResult<Option<Vec<u8>>> {
        let mut n = self
            .nodes
            .get(node)
            .ok_or_else(|| ReadySetError::NoSuchNode(node.id()))?
            .borrow_mut();
        n.get_base_mut()
            .ok_or_else(|| internal_err!("told to drop base column from non-base node"))?
            .drop_column(column)?;
        Ok(None)
    }

    #[inline(always)]
    fn handle_set_column_type(
        &mut self,
        node: LocalNodeIndex,
        column: usize,
        new_type: DfType,
    ) -> ReadySetResult<Option<Vec<u8>>> {
        trace!(%node, %column, %new_type, "Setting column type");
        self.nodes
            .get(node)
            .ok_or_else(|| ReadySetError::NoSuchNode(node.id()))?
            .borrow_mut()
            .set_column_type(column, new_type)?;
        Ok(None)
    }

    #[inline(always)]
    fn handle_add_egress_tx(
        &mut self,
        egress_node: LocalNodeIndex,
        ingress_node_global: NodeIndex,
        ingress_node_local: LocalNodeIndex,
        target_domain: DomainIndex,
        target_shard: usize,
    ) -> ReadySetResult<Option<Vec<u8>>> {
        let mut n = self
            .nodes
            .get(egress_node)
            .ok_or_else(|| ReadySetError::NoSuchNode(egress_node.id()))?
            .borrow_mut();

        let e = n.as_mut_egress().ok_or(ReadySetError::InvalidNodeType {
            node_index: egress_node.id(),
            expected_type: ErrorNodeType::Egress,
        })?;

        e.add_tx(EgressTx::new(
            ingress_node_global,
            ingress_node_local,
            target_domain,
            target_shard,
        ));

        Ok(None)
    }

    #[inline(always)]
    fn handle_add_egress_tag(
        &mut self,
        egress_node: LocalNodeIndex,
        tag: Tag,
        ingress_node: NodeIndex,
    ) -> ReadySetResult<Option<Vec<u8>>> {
        let mut n = self
            .nodes
            .get(egress_node)
            .ok_or_else(|| ReadySetError::NoSuchNode(egress_node.id()))?
            .borrow_mut();

        let e = n.as_mut_egress().ok_or(ReadySetError::InvalidNodeType {
            node_index: egress_node.id(),
            expected_type: ErrorNodeType::Egress,
        })?;

        e.add_tag(tag, ingress_node);
        Ok(None)
    }

    #[inline(always)]
    fn handle_add_egress_filter(
        &mut self,
        egress_node: LocalNodeIndex,
        target_node: NodeIndex,
    ) -> ReadySetResult<Option<Vec<u8>>> {
        let mut n = self
            .nodes
            .get(egress_node)
            .ok_or_else(|| ReadySetError::NoSuchNode(egress_node.id()))?
            .borrow_mut();

        n.as_mut_egress()
            .ok_or(ReadySetError::InvalidNodeType {
                node_index: egress_node.id(),
                expected_type: ErrorNodeType::Egress,
            })?
            .add_for_filtering(target_node);
        Ok(None)
    }

    fn send_up<P, S>(keys: &mut dyn Iterator<Item = KeyComparison>, pkt: P, mut send: S) -> bool
    where
        P: Fn(Vec<KeyComparison>) -> Packet,
        S: FnMut(Packet) -> bool,
    {
        let all: Vec<KeyComparison> = keys.collect();
        if all.is_empty() { true } else { send(pkt(all)) }
    }

    fn prepare_partial(
        &mut self,
        node: LocalNodeIndex,
        strict_indices: Vec<(Index, Vec<Tag>)>,
        weak_indices: HashSet<Index>,
    ) {
        if !self.state.contains_key(node) {
            self.state
                .insert(node, MaterializedNodeState::Memory(MemoryState::default()));
        }
        let state = self.state.get_mut(node).unwrap();
        let strict = strict_indices
            .into_iter()
            .map(|(i, t)| (i, Some(t)))
            .collect();
        let weak = weak_indices.into_iter().collect();
        state.add_index_multi(strict, weak);
    }

    fn prepare_full(
        &mut self,
        node: LocalNodeIndex,
        strict_indices: HashSet<Index>,
        weak_indices: HashSet<Index>,
        use_online_build: bool,
    ) -> ReadySetResult<()> {
        // base tables will already be registered in self.state,
        // so this only looking up for interior dataflow nodes.
        if !self.state.contains_key(node) {
            if self.materialization_persistence {
                let name = format!("full_mat-{}-{}", self.index(), node.id());
                // we'll add indices a little further down, so empty keys here is fine.
                let keys: Vec<Box<[usize]>> = vec![];
                self.state.insert(
                    node,
                    MaterializedNodeState::Persistent(PersistentState::new(
                        name,
                        None,
                        keys,
                        &self.persistence_parameters,
                        PersistenceType::FullMaterialization,
                        None,
                    )?),
                );
            } else {
                self.state
                    .insert(node, MaterializedNodeState::Memory(MemoryState::default()));
            }
        }

        // If there are no indices to add, we're done
        if strict_indices.is_empty() && weak_indices.is_empty() {
            return Ok(());
        }

        let state = self.state.get_mut(node).ok_or_else(|| {
            internal_err!("Node {} must have state after initialization", node.id())
        })?;

        // Index builds must not arrive while the table is snapshotting:
        // the controller rejects extend_recipe (require_leader_ready) until
        // SnapshotDone.  Snapshot mode disables WAL, which would break
        // WAL catch-up and corrupt the new indices.
        if let Some(persistent) = state.as_persistent() {
            antithesis_sdk::assert_always!(
                !persistent.is_snapshotting(),
                "no index build during snapshotting",
                &serde_json::json!({ "node": node.id() })
            );
            if persistent.is_snapshotting() {
                return Err(internal_err!(
                    "cannot build indices for node {} while snapshotting is in progress",
                    node.id()
                ));
            }
        }

        let strict: Vec<_> = strict_indices.into_iter().map(|x| (x, None)).collect();
        let weak: Vec<_> = weak_indices.into_iter().collect();

        // Online index build is only valid for base tables. Non-base nodes with persistent
        // state (FullMaterialization via materialization_persistence) uses the older
        // blocking index buid.
        let is_base = self.nodes[node].borrow().is_base();
        if use_online_build
            && is_base
            && let Some(persistent) = state.as_persistent_mut()
        {
            if persistent.index_build_status() == IndexBuildStatus::InProgress {
                warn!(
                    node = %node.id(),
                    "received index build request while a build is already in progress"
                );
                return Err(internal_err!(
                    "index build already in progress for node {}",
                    node.id()
                ));
            }

            // Prepare indices: filter existing, create primary if needed, return filtered list
            let Some(indices) = persistent.prepare_indices_for_build(strict, weak)? else {
                // No indices to build after filtering
                return Ok(());
            };

            persistent.mark_index_build_in_progress()?;
            let ctx = persistent.create_index_build_context();

            tokio::task::spawn_blocking(move || {
                // catch_unwind prevents a panic in the build thread from
                // tearing down the entire tokio runtime. IndexBuildGuard's
                // Drop impl will mark the build as Failed on unwind, so the
                // migration controller's status poll will see the failure.
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    ctx.build_indices(indices)
                }));
                match result {
                    Ok(Ok(())) => {}
                    Ok(Err(e)) => error!(error = %e, "Background index build failed"),
                    Err(panic_payload) => {
                        let msg = panic_payload
                            .downcast_ref::<String>()
                            .map(|s| s.as_str())
                            .or_else(|| panic_payload.downcast_ref::<&str>().copied())
                            .unwrap_or("unknown panic");
                        error!(panic = %msg, "Background index build panicked");
                    }
                }
            });

            return Ok(());
        }

        state.add_index_multi(strict, weak);

        // If this is a Constant node, populate its state with the constant rows.
        // Guard against double-population if initialize_state is called more than once.
        if state.row_count() == 0 {
            // Build Records from the constant rows while holding the node borrow,
            // then drop the borrow before calling process_records.
            let records = self.nodes.get(node).and_then(|n| {
                let node_ref = n.borrow();
                node_ref.constant_rows().map(|rows| {
                    let mut records = Records::default();
                    for row in rows {
                        // this clone is unfortunate
                        records.push((row.clone(), true).into());
                    }
                    records
                })
            });
            if let Some(mut records) = records {
                let num_rows = records.len();
                state.process_records(&mut records, None, None)?;
                trace!(
                    local = node.id(),
                    "populated constant node with {} initial rows", num_rows
                );
            }
        }

        Ok(())
    }

    fn upquery(
        txs: &[UnboundedSender<Result<Packet, Box<bincode::ErrorKind>>>],
        node: LocalNodeIndex,
        cache_name: &Relation,
        cols: &[usize],
        misses: &mut dyn Iterator<Item = KeyComparison>,
    ) -> bool {
        let pkt = |keys| {
            Packet::RequestReaderReplay(RequestReaderReplay {
                node,
                cols: cols.to_vec(),
                keys,
                cache_name: cache_name.clone(),
            })
        };
        let send = |pkt| txs[0].send(Ok(pkt)).is_ok();
        Self::send_up(misses, pkt, send)
    }

    fn unquery(
        ex: &mut dyn Executor,
        addrs: &[DomainIndex],
        node: LocalNodeIndex,
        cols: &[usize],
        keys: &mut dyn Iterator<Item = KeyComparison>,
    ) -> bool {
        let pkt = |keys| {
            Packet::RequestEvictionFromReader(RequestEvictionFromReader::new(
                node,
                cols.to_vec(),
                keys,
            ))
        };
        let send = |pkt| {
            ex.send(addrs[0], pkt);
            true
        };
        Self::send_up(keys, pkt, send)
    }

    fn prepare_partial_reader(
        &mut self,
        node: LocalNodeIndex,
        node_index: petgraph::graph::NodeIndex,
        num_columns: usize,
        index: Index,
        trigger_domain: DomainIndex,
    ) -> ReadySetResult<()> {
        if !self
            .nodes
            .get(node)
            .ok_or_else(|| ReadySetError::NoSuchNode(node.id()))?
            .borrow()
            .is_reader()
        {
            return Err(ReadySetError::InvalidNodeType {
                node_index: node.id(),
                expected_type: ErrorNodeType::Reader,
            });
        }

        let addrs = vec![trigger_domain];
        let txs = addrs
            .iter()
            .map(|addr| {
                let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
                let sender = self.channel_coordinator.connect_to(addr)?;

                tokio::spawn(UnboundedReceiverStream::new(rx).forward(sender).map(|r| {
                    if let Err(e) = r {
                        // domain went away?
                        error!(error = %e, "replay source went away");
                    }
                }));
                Ok(tx)
            })
            .collect::<ReadySetResult<Vec<_>>>()?;
        self.trigger_addresses.insert(node, addrs);

        let mut n = self.nodes[node].borrow_mut();
        let name = n.name().clone();
        let cols = index.columns.clone();
        let r = n.as_mut_reader().unwrap();

        let name2 = name.clone();
        let (read, mut write) = backlog::new_partial(
            num_columns,
            index,
            move |misses| Self::upquery(&txs, node, &name2, &cols, misses),
            self.eviction_kind,
            r.reader_processing().clone(),
            node_index,
        );
        write.set_size_gauge(self.metrics.reader_state_size_gauge(&name));

        // TODO(ENG-838): Don't recreate every single node on leader failure.
        // This requires us to overwrite the existing reader.
        let mut readers = self.readers.lock().unwrap();
        let addr = ReaderAddress {
            node: node_index,
            name: name.clone(),
        };
        if readers.insert(addr, read).is_some() {
            warn!(
                ?node_index,
                name = %name.display_unquoted(),
                "Overwrote existing reader at worker"
            );
        }

        self.reader_write_handles.insert(node, write);
        Ok(())
    }

    fn prepare_full_reader(
        &mut self,
        node: LocalNodeIndex,
        node_index: petgraph::graph::NodeIndex,
        num_columns: usize,
        index: Index,
    ) -> ReadySetResult<()> {
        let mut n = self
            .nodes
            .get(node)
            .ok_or_else(|| ReadySetError::NoSuchNode(node.id()))?
            .borrow_mut();
        let name = n.name().clone();

        let r = n
            .as_mut_reader()
            .ok_or_else(|| ReadySetError::InvalidNodeType {
                node_index: node.id(),
                expected_type: ErrorNodeType::Reader,
            })?;

        let (read, mut write) = backlog::new(
            num_columns,
            index,
            r.reader_processing().clone(),
            node_index,
        );
        write.set_size_gauge(self.metrics.reader_state_size_gauge(&name));

        // TODO(ENG-838): Don't recreate every single node on leader failure.
        // This requires us to overwrite the existing reader.
        let mut readers = self.readers.lock().unwrap();
        let addr = ReaderAddress {
            node: node_index,
            name,
        };
        if readers.insert(addr, read).is_some() {
            warn!(?node_index, "Overwrote existing reader at worker");
        }

        // make sure Reader is actually prepared to receive state
        self.reader_write_handles.insert(node, write);
        Ok(())
    }

    #[inline(always)]
    fn handle_prepare_state(
        &mut self,
        node: LocalNodeIndex,
        state: PrepareStateKind,
        use_online_build: bool,
    ) -> ReadySetResult<Option<Vec<u8>>> {
        match state {
            PrepareStateKind::Partial {
                strict_indices,
                weak_indices,
            } => self.prepare_partial(node, strict_indices, weak_indices),
            PrepareStateKind::Full {
                strict_indices,
                weak_indices,
            } => self.prepare_full(node, strict_indices, weak_indices, use_online_build)?,
            PrepareStateKind::PartialReader {
                node_index,
                num_columns,
                index,
                trigger_domain,
            } => {
                self.prepare_partial_reader(node, node_index, num_columns, index, trigger_domain)?
            }
            PrepareStateKind::FullReader {
                node_index,
                num_columns,
                index,
            } => self.prepare_full_reader(node, node_index, num_columns, index)?,
        }
        Ok(None)
    }

    #[inline(always)]
    #[allow(clippy::too_many_arguments)]
    fn handle_setup_replay_path(
        &mut self,
        tag: Tag,
        source: Option<LocalNodeIndex>,
        source_index: Option<Index>,
        path: Vec1<ReplayPathSegment>,
        notify_done: bool,
        trigger: crate::payload::TriggerEndpoint,
        constants: Option<ReplayConstants>,
    ) -> ReadySetResult<Option<Vec<u8>>> {
        if notify_done {
            debug!(
                ?tag,
                ?source,
                ?source_index,
                path = %PrettyReplayPath(&path),
                ?constants,
                "told about terminating replay path",
            );
            // NOTE: we set self.replaying_to when we first receive a replay with
            // this tag
        } else {
            debug!(
                ?tag,
                ?source,
                ?source_index,
                path = %PrettyReplayPath(&path),
                ?constants,
                "told about replay path"
            );
        }

        let trigger = match trigger {
            payload::TriggerEndpoint::None => TriggerEndpoint::None,
            payload::TriggerEndpoint::Start(index) => TriggerEndpoint::Start(index),
            payload::TriggerEndpoint::Local(index) => TriggerEndpoint::Local(index),
            payload::TriggerEndpoint::End(domain_index) => {
                let options = vec![domain_index];

                TriggerEndpoint::End { options }
            }
        };

        self.replay_paths.insert(ReplayPathSpec {
            tag,
            source,
            source_index,
            path,
            notify_done,
            trigger,
            constants,
        })?;
        Ok(None)
    }

    #[inline(always)]
    fn handle_start_replay(
        &mut self,
        executor: &mut dyn Executor,
        tag: Tag,
        from: LocalNodeIndex,
    ) -> ReadySetResult<Option<Vec<u8>>> {
        // if the node's state was not initialized yet, then just return and do nothing.
        // we should only hit this for base nodes which are in the process of having their
        // persistent state initialized.
        // it is ok to do nothing as this will cause the reader to keep on retrying later
        // on, so that will act as a polling mechanism.
        // this should also rarely happen, since the persistent state is initialized almost
        // instantly (when opening a table for the first time, likely during runtime), or
        // might take a huge amount of time but during a period of recovery (where we are
        // still in a deployment stage).
        if self.not_ready.contains(&from) {
            debug!(%from, "attempted to start a replay, but node is not ready yet");
            return Ok(None);
        }
        invariant_eq!(
            self.replay_paths
                .get(tag)
                .ok_or_else(|| ReadySetError::NoSuchReplayPath(tag.into()))?
                .source,
            Some(from)
        );

        let start = time::Instant::now();
        self.total_replay_time.start();
        debug!(%from, "starting replay");

        if self
            .nodes
            .get(from)
            .filter(|n| n.borrow().is_dropped())
            .is_some()
        {
            warn!(node = ?from, domain = ?self.index, "replay path started with removed node; ignoring...");
            return Ok(None);
        }

        // we know that the node is materialized, as the migration coordinator
        // picks path that originate with materialized nodes. if this weren't the
        // case, we wouldn't be able to do the replay, and the entire migration
        // would fail.
        //
        // In the case of memory state, we clone the entire state so that we can continue to
        // occasionally process incoming updates to the domain without disturbing the state
        // that is being replayed. For persistent state, we can stream records from a
        // consistent snapshot and avoid the allocations
        let state = self
            .state
            .get(from)
            .expect("migration replay path started with non-materialized node");
        let mut all_records = state.all_records();

        debug!(
            μs = %start.elapsed().as_micros(),
            "current state cloned for replay"
        );

        let link = Link::new(from, self.replay_paths[tag].path[0].node);

        // we're been given an entire state snapshot, but we need to digest it
        // piece by piece spawn off a thread to do that chunking. however, before
        // we spin off that thread, we need to send a single Replay message to tell
        // the target domain to start buffering everything that follows. we can't
        // do that inside the thread, because by the time that thread is scheduled,
        // we may already have processed some other messages that are not yet a
        // part of state.
        let data = Default::default();
        let cache_name = MIGRATION_CACHE_NAME_STUB.into();

        let added_cols = self.ingress_inject.get(from).cloned();
        let default = {
            let n = self
                .nodes
                .get(from)
                .ok_or_else(|| ReadySetError::NoSuchNode(from.id()))?
                .borrow();
            let mut default = None;
            if let Some(b) = n.get_base() {
                let mut row = Vec::new();
                b.fix(&mut row);
                default = Some(row);
            }
            default
        };
        let fix = move |mut r: Vec<DfValue>| -> Vec<DfValue> {
            if let Some((start, ref added)) = added_cols {
                let rlen = r.len();
                r.extend(added.iter().skip(rlen - start).cloned());
            } else if let Some(ref defaults) = default {
                let rlen = r.len();
                r.extend(defaults.iter().skip(rlen).cloned());
            }
            r
        };

        let replay_tx = self.replay_sender.clone();

        // The chunker signals here once it has pinned the snapshot, gating the barrier below.
        // Capacity 1 so the send never blocks; a dropped receiver makes it a no-op.
        let (pin_tx, pin_rx) = std::sync::mpsc::sync_channel::<()>(1);

        let address = self.address();
        std::thread::Builder::new()
            .name(format!("replay{}.{}", self.index(), link.src))
            .spawn_wrapper(move || {
                let span = info_span!("full_replay", %address, src = %link.src);
                let _guard = span.enter();

                let start = time::Instant::now();
                debug!(node = %link.dst, "starting state chunker");

                let mut guard = all_records.read();
                let iter = guard.iter().chunks(BATCH_SIZE);
                let mut iter = iter
                    .into_iter()
                    .map(|chunk| Records::from_iter(chunk.map(&fix)))
                    .enumerate()
                    .peekable();

                // `iter()` has pinned the snapshot; signal the main thread to emit the barrier. A
                // send error means the main thread dropped the receiver (it timed out and is failing
                // the domain), so this replay is unwanted: abandon it rather than finish behind a
                // domain that is being torn down.
                if pin_tx.send(()).is_err() {
                    debug!(node = %link.dst, "main thread abandoned replay; stopping chunker");
                    return;
                }

                // REA-6688 repro pause point: after `iter()` pins the snapshot above and before the
                // chunker starts sending below. A pause holds a RocksDB superversion open, so keep
                // it bounded.
                set_failpoint!(failpoints::FULL_REPLAY_POST_SNAPSHOT);

                // process all records in state to completion within domain and then
                // forward via the bounded replay channel (provides backpressure)
                let mut sent_last = false;
                while let Some((i, chunk)) = iter.next() {
                    let len = chunk.len();
                    let last = iter.peek().is_none();
                    sent_last = last;
                    let p = Packet::ReplayPiece(ReplayPiece {
                        tag,
                        link, // to is overwritten by receiver
                        context: ReplayPieceContext::Full { last },
                        data: chunk,
                        cache_name: MIGRATION_CACHE_NAME_STUB.into(),
                    });

                    trace!(num = i, len, "sending batch");
                    if let Err(error) = replay_tx.blocking_send(p) {
                        warn!(%error, "replayer noticed domain shutdown");
                        break;
                    }
                }

                // The barrier only flips the target; it is never terminal. If the source had no
                // records the loop sent nothing, so send an empty `last: true` to end the replay.
                if !sent_last {
                    trace!("Sending empty last batch");
                    if let Err(error) = replay_tx.blocking_send(Packet::ReplayPiece(ReplayPiece {
                        tag,
                        link,
                        context: ReplayPieceContext::Full { last: true },
                        data: Default::default(),
                        cache_name: MIGRATION_CACHE_NAME_STUB.into(),
                    })) {
                        warn!(%error, "replayer noticed domain shutdown");
                    }
                }

                debug!(
                   node = %link.dst,
                   μs = %start.elapsed().as_micros(),
                   "state chunker finished"
                );

                let time = start.elapsed();
                counter!(metric::DOMAIN_TOTAL_CHUNKED_REPLAY_TIME)
                    .increment(time.as_micros() as u64);
                histogram!(metric::DOMAIN_CHUNKED_REPLAY_TIME).record(time.as_micros() as f64);
            })?;

        // Replay-start barrier (REA-6688). It orders ahead of post-snapshot writes only because the
        // reader has its own domain, so writes and replay pieces share one egress FIFO; the
        // `reader_lands_in_own_domain_distinct_from_base` test guards that placement.
        let context = ReplayPieceContext::FullStart;

        // Emit the barrier only after the chunker pins the snapshot, ordering it (and the writes
        // this single-threaded loop processes next) after the snapshot. Bounded: the chunker's
        // `read()` can queue behind a WAL-flush lock. If we can't confirm the pin -- a timeout, or
        // a dead chunker that dropped the sender -- the barrier can't be safely ordered and the
        // detached chunker can't be cancelled, so fail the whole domain (the controller rebuilds
        // it) rather than silently reopening the drop window.
        const SNAPSHOT_PIN_TIMEOUT: time::Duration = time::Duration::from_secs(30);
        match pin_rx.recv_timeout(SNAPSHOT_PIN_TIMEOUT) {
            Ok(()) => self.handle_replay(link, tag, data, context, cache_name, executor)?,
            Err(error) => internal!("replay snapshot pin unconfirmed ({error}); failing domain"),
        }

        self.total_replay_time.stop();
        self.metrics.rec_chunked_replay_start_time(start.elapsed());
        Ok(None)
    }

    #[inline(always)]
    fn handle_ready(
        &mut self,
        node_idx: LocalNodeIndex,
        purge: bool,
        index: HashSet<Index>,
    ) -> ReadySetResult<Option<Vec<u8>>> {
        invariant_eq!(self.mode, DomainMode::Forwarding);

        let node_ref = self
            .nodes
            .get(node_idx)
            .ok_or_else(|| ReadySetError::NoSuchNode(node_idx.id()))?;

        node_ref.borrow_mut().purge = purge;

        let is_ready = if !index.is_empty() {
            match (
                node_ref.borrow().get_base(),
                &self.persistence_parameters.mode,
            ) {
                (Some(base), &DurabilityMode::DeleteOnExit)
                | (Some(base), &DurabilityMode::Permanent) => {
                    let node = node_ref.borrow();
                    let node_name = node.name();
                    let prefix = &self.persistence_parameters.db_filename_prefix;
                    let shard = self.shard.unwrap_or(0);
                    let base_name = base_table_file_name(prefix, node_name, shard);
                    let legacy_name = legacy_base_table_file_name(prefix, node_name, shard);

                    let persistence_params = self.persistence_parameters.clone();
                    let init_state_tx = self.init_state_tx.clone();
                    let unique_keys = base.all_unique_keys();

                    // run the base table initialization in a separate task, as we know
                    // this might take a lot of time for large
                    // tables. upon completion, we'll notify the
                    // domain and set the materialized state for
                    // this node.
                    // TODO(fran): Avoid panicking the whole process and instead just fail
                    //  the domain thread (ENG-2752).
                    tokio::spawn(abort_on_panic(
                        initialize_state(
                            node_idx,
                            index,
                            base_name.clone(),
                            legacy_name,
                            node_name.clone(),
                            unique_keys,
                            persistence_params,
                            init_state_tx,
                            self.table_status_tx.clone(),
                        )
                        .instrument(tracing::trace_span!(
                            "initialize_state",
                            name = %base_name,
                            node = %node_idx,
                        ))
                        .map_err(move |e| {
                            error!(error = %e, "Domain failed while initializing base table");
                            process::abort();
                        }),
                    ));
                    false
                }
                _ => {
                    let mut s = MaterializedNodeState::Memory(MemoryState::default());
                    for idx in index {
                        s.add_index(idx, None);
                    }
                    assert!(self.state.insert(node_idx, s).is_none());
                    true
                }
            }
        } else {
            // NOTE: just because index_on is None does *not* mean we're not
            // materialized
            true
        };

        if is_ready && self.not_ready.remove(&node_idx) {
            trace!(local = node_idx.id(), "readying empty node");
        }

        // publish replayed reader nodes to expose new state
        if let Some(state) = self.reader_write_handles.get_mut(node_idx) {
            trace!(local = %node_idx, "publishing state");
            state.publish();
            trace!(local = %node_idx, "state published");
        }

        Ok(Some(bincode::serialize(&is_ready)?))
    }

    #[inline(always)]
    fn handle_get_statistics(&mut self) -> ReadySetResult<Option<Vec<u8>>> {
        let domain_stats = readyset_client::debug::stats::DomainStats {
            total_time: self.total_time.num_nanoseconds(),
            total_ptime: self.total_ptime.num_nanoseconds(),
            total_replay_time: self.total_replay_time.num_nanoseconds(),
            total_forward_time: self.total_forward_time.num_nanoseconds(),
            wait_time: self.wait_time.num_nanoseconds(),
        };

        let node_stats: HashMap<
            petgraph::graph::NodeIndex,
            readyset_client::debug::stats::NodeStats,
        > = self
            .nodes
            .values()
            .filter_map(|nd| {
                let n = &*nd.borrow();
                let local_index = n.local_addr();
                let node_index: NodeIndex = n.global_addr();

                let time = self.process_times.num_nanoseconds(local_index);
                let ptime = self.process_ptimes.num_nanoseconds(local_index);
                let mem_size = self
                    .reader_write_handles
                    .get(local_index)
                    .map(|wh| wh.deep_size_of())
                    .unwrap_or_else(|| {
                        self.state
                            .get(local_index)
                            .map(|s| s.deep_size_of())
                            .unwrap_or(0)
                            + self
                                .auxiliary_node_states
                                .get(local_index)
                                .map_or(0, SizeOf::deep_size_of)
                    });

                let mat_state = self
                    .reader_write_handles
                    .get(local_index)
                    .map(|wh| {
                        if wh.is_partial() {
                            MaterializationStatus::Partial {
                                beyond_materialization_frontier: n.purge,
                            }
                        } else {
                            MaterializationStatus::Full
                        }
                    })
                    .unwrap_or_else(|| match self.state.get(local_index) {
                        Some(s) => {
                            if s.is_partial() {
                                MaterializationStatus::Partial {
                                    beyond_materialization_frontier: n.purge,
                                }
                            } else {
                                MaterializationStatus::Full
                            }
                        }
                        None => MaterializationStatus::Not,
                    });

                let probe_result = if let Some(n) = n.as_internal() {
                    n.probe()
                } else {
                    Default::default()
                };

                if let (Some(time), Some(ptime)) = (time, ptime) {
                    Some((
                        node_index,
                        readyset_client::debug::stats::NodeStats {
                            desc: format!("{n:?}"),
                            process_time: time,
                            process_ptime: ptime,
                            mem_size: mem_size as _,
                            materialized: mat_state,
                            probe_result,
                        },
                    ))
                } else {
                    None
                }
            })
            .collect();

        let ret = (domain_stats, node_stats);
        Ok(Some(bincode::serialize(&ret)?))
    }

    #[inline(always)]
    fn handle_query_replay_done(
        &mut self,
        node: LocalNodeIndex,
    ) -> ReadySetResult<Option<Vec<u8>>> {
        let ret = self
            .state
            .get(node)
            .map(|s| s.replay_done())
            .or_else(|| {
                self.reader_write_handles
                    .get(node)
                    .map(|rwh| rwh.replay_done())
            })
            .unwrap_or_else(|| {
                error!(%node, "Received QueryReplayDone for non-materialized node");
                true
            });
        Ok(Some(bincode::serialize(&ret)?))
    }

    #[inline(always)]
    fn handle_generated_columns(
        &mut self,
        node: LocalNodeIndex,
        index: Index,
        tag: Tag,
    ) -> ReadySetResult<Option<Vec<u8>>> {
        // Record that these columns are generated...
        self.replay_paths
            .insert_generated_columns(node, index.columns.clone(), tag);
        // ...and also make sure we use that tag to index those columns in this node, so we
        // know what hole to fill when we've satisfied replays to those columns
        self.state
            .entry(node)
            .or_insert_with(|| MaterializedNodeState::Memory(MemoryState::default()))
            .add_index(index, Some(vec![tag]));
        Ok(None)
    }

    #[inline(always)]
    fn handle_all_tables_compacted(&mut self) -> ReadySetResult<Option<Vec<u8>>> {
        let finished = self
            .state
            .values_mut()
            .filter_map(|state| state.as_persistent_mut())
            .all(|state| state.compaction_finished());
        Ok(Some(bincode::serialize(&finished)?))
    }

    #[inline(always)]
    fn handle_external_eviction(
        &mut self,
        executor: &mut dyn Executor,
        req: Eviction,
    ) -> ReadySetResult<Option<Vec<u8>>> {
        // Handle an external request for an eviction. Returns the evicted key unless no
        // eviction occurred.
        let key = self.handle_eviction(req, executor, None)?;
        Ok(Some(bincode::serialize(&key)?))
    }

    #[inline(always)]
    fn handle_shutdown(&mut self) -> ReadySetResult<Option<Vec<u8>>> {
        self.state.values_mut().for_each(|s| {
            let err = s.shut_down();
            if let Err(e) = err {
                warn!(error = %e, "error on shutting down domains");
            }
        });
        Ok(None)
    }

    pub fn domain_request(
        &mut self,
        req: DomainRequest,
        executor: &mut dyn Executor,
    ) -> ReadySetResult<Option<Vec<u8>>> {
        trace!(?req, "processing domain request");
        let ret = match req {
            DomainRequest::AddNode { node, parents } => self.handle_add_node(node, parents),
            DomainRequest::RemoveNodes { nodes } => self.handle_remove_nodes(nodes),
            DomainRequest::AddBaseColumn {
                node,
                column,
                default,
            } => self.handle_add_base_column(node, column, default),
            DomainRequest::DropBaseColumn { node, column } => {
                self.handle_drop_base_column(node, column)
            }
            DomainRequest::SetColumnType {
                node,
                column,
                new_type,
            } => self.handle_set_column_type(node, column, new_type),
            DomainRequest::AddEgressTx {
                egress_node,
                ingress_node: (ingress_node_global, ingress_node_local),
                target_domain,
                target_shard,
            } => self.handle_add_egress_tx(
                egress_node,
                ingress_node_global,
                ingress_node_local,
                target_domain,
                target_shard,
            ),
            DomainRequest::AddEgressTag {
                egress_node,
                tag,
                ingress_node,
            } => self.handle_add_egress_tag(egress_node, tag, ingress_node),
            DomainRequest::AddEgressFilter {
                egress_node,
                target_node,
            } => self.handle_add_egress_filter(egress_node, target_node),
            DomainRequest::PrepareState { node, state } => {
                self.handle_prepare_state(node, state, false)
            }
            DomainRequest::PrepareStateNonBlocking { node, state } => {
                self.handle_prepare_state(node, state, true) // use online build path
            }
            DomainRequest::SetupReplayPath {
                tag,
                source,
                source_index,
                path,
                notify_done,
                trigger,
                constants,
            } => self.handle_setup_replay_path(
                tag,
                source,
                source_index,
                path,
                notify_done,
                trigger,
                constants,
            ),
            DomainRequest::StartReplay {
                tag,
                from,
                targeting_domain: _,
            } => self.handle_start_replay(executor, tag, from),
            DomainRequest::Ready {
                node: node_idx,
                purge,
                index,
            } => self.handle_ready(node_idx, purge, index),
            DomainRequest::GetStatistics => self.handle_get_statistics(),
            DomainRequest::RequestMinPersistedReplicationOffset { catalog } => Ok(Some(
                bincode::serialize(&self.min_persisted_replication_offset(catalog.as_ref())?)?,
            )),
            DomainRequest::RequestReplicationOffsets => {
                Ok(Some(bincode::serialize(&self.replication_offsets())?))
            }
            DomainRequest::RequestSnapshottingTables => {
                Ok(Some(bincode::serialize(&self.snapshotting_base_nodes())?))
            }
            DomainRequest::RequestReplayPaths => {
                let paths: BTreeMap<Tag, ReplayPath> = (&self.replay_paths)
                    .into_iter()
                    .map(|(tag, path)| {
                        (
                            *tag,
                            ReplayPath {
                                source: path.source,
                                destination_index: path.destination_index.clone(),
                                target_index: path.target_index.clone(),
                                path: path.path.clone(),
                                notify_done: path.notify_done,
                                trigger: path.trigger.clone(),
                                constants: path.constants.clone(),
                            },
                        )
                    })
                    .collect();
                Ok(Some(bincode::serialize(&paths)?))
            }
            DomainRequest::Packet(pkt) => {
                self.handle_packet(pkt, executor)?;
                Ok(None)
            }
            DomainRequest::QueryReplayDone { node } => self.handle_query_replay_done(node),
            DomainRequest::GeneratedColumns { node, index, tag } => {
                self.handle_generated_columns(node, index, tag)
            }
            DomainRequest::IsReady { node } => {
                Ok(Some(bincode::serialize(&!self.not_ready.contains(&node))?))
            }
            DomainRequest::PrepareStateStatus { node } => {
                let status = if let Some(state) = self.state.get(node) {
                    state.index_build_status()
                } else {
                    // State doesn't exist (shouldn't happen), consider ready
                    IndexBuildStatus::Succeeded
                };
                Ok(Some(bincode::serialize(&status)?))
            }
            DomainRequest::AllTablesCompacted => self.handle_all_tables_compacted(),
            DomainRequest::Evict { req } => self.handle_external_eviction(executor, req),
            DomainRequest::Shutdown => self.handle_shutdown(),
        };

        // What we just did might have done things like insert into `self.delayed_for_self`, so
        // run the event loop before returning to make sure that gets processed.
        //
        // Not doing this leads to complete insanity, as things just don't replay sometimes and
        // you aren't sure why.
        self.handle_packet(Packet::Spin, executor)?;
        ret
    }

    fn get_node(
        nodes: &DomainNodes,
        node: LocalNodeIndex,
    ) -> ReadySetResult<Option<RefMut<'_, Node>>> {
        let n = nodes
            .get(node)
            .ok_or_else(|| ReadySetError::NoSuchNode(node.id()))?
            .borrow_mut();
        if n.is_dropped() {
            return Ok(None);
        }
        Ok(Some(n))
    }

    fn find_tags_and_evict(
        &mut self,
        ex: &mut dyn Executor,
        keys: Vec<KeyComparison>,
        cols: &[usize],
        node: LocalNodeIndex,
    ) -> ReadySetResult<()> {
        let Some(_) = Self::get_node(&self.nodes, node)? else {
            return Ok(());
        };

        let tags = self
            .find_tags(
                &keys,
                cols,
                Destination(node),
                Target(node),
                None,
                "eviction",
            )
            .inspect_err(|_| {
                antithesis_sdk::assert_unreachable!(
                    "eviction found no replay path for a key",
                    &serde_json::json!({ "node": node.id(), "cols": cols })
                );
            })?;

        for tag in tags {
            if self.replay_paths[tag].trigger.is_local() {
                // recursing since we're just forwarding the message, not taking action
                self.handle_request_eviction(ex, RequestEviction::new(tag, keys.clone()))?;
            } else {
                let out = |keys| Packet::RequestEviction(RequestEviction::new(tag, keys));
                self.send_to_tag(ex, tag, keys.clone(), out)?;
            }
        }

        Ok(())
    }

    fn handle_request_eviction_reader(
        &mut self,
        ex: &mut dyn Executor,
        pkt: RequestEvictionFromReader,
    ) -> ReadySetResult<()> {
        let barrier = pkt.barrier.map(|c| Barrier::new(ex, c));
        let res = self.find_tags_and_evict(ex, pkt.keys, &pkt.cols, pkt.node);
        barrier.map(|b| b.flush(ex));
        res
    }

    fn handle_request_eviction_in_barrier(
        &mut self,
        ex: &mut dyn Executor,
        tag: Tag,
        keys: Vec<KeyComparison>,
    ) -> ReadySetResult<()> {
        let (src, index, dst, _) = Self::lookup_replay(&self.replay_paths, tag)?;

        // A source whose state is not partial (a base table or a fully materialized node) holds
        // every key, so it is never a target of eviction: only the path below it evicts.
        let source_is_partial = self.state.get(src).is_some_and(|state| state.is_partial());
        if !source_is_partial {
            self.handle_eviction_keys(ex, dst, tag, keys)?;
        } else {
            let column_indices: Arc<[_]> = Arc::from(index.columns.as_slice());
            let mut misses = keys
                .into_iter()
                .map(|key| ColumnMiss {
                    node: src,
                    column_indices: Arc::clone(&column_indices),
                    missed_keys: vec1![key],
                })
                .collect::<Vec<_>>();
            let mut evictions: HashMap<_, Vec<KeyComparison>> = Default::default();

            // Replay paths fill columns that a node generates from that node's inputs, so a key
            // in such columns is split, as an upquery splits it, until each part is in an index
            // that replay paths fill. A join upqueries each input whose state is partial on that
            // input's part of a straddled key, so that part is the key to evict there. The input
            // can be a straddled join that generates the columns of its part in turn.
            while let Some(m) = misses.pop() {
                let node = m.node;
                if !self
                    .replay_paths
                    .columns_are_generated(node, &*m.column_indices)
                {
                    let e = evictions.entry((node, m.column_indices)).or_default();
                    e.extend(m.missed_keys);
                    continue;
                }
                if node != src {
                    assert_reachable!("an eviction splits the part of a straddled key again");
                }
                // No need to store remapping; if it's not there, we don't have the key.
                let mut missed_keys = self.nodes[node].borrow_mut().handle_upquery(m)?;
                missed_keys.retain(|upstream_miss| {
                    self.state
                        .get(upstream_miss.node)
                        .map(|state| state.is_partial())
                        .unwrap_or(false)
                });
                if !missed_keys.is_empty() && self.nodes[node].borrow().is_join().unwrap_or(false) {
                    assert_reachable!("an eviction splits a straddled key onto a join input");
                }
                misses.extend(missed_keys);
            }

            for ((target, cols), keys) in evictions {
                self.find_tags_and_evict(ex, keys, &cols, target)?;
            }
        }

        Ok(())
    }

    fn handle_request_eviction(
        &mut self,
        ex: &mut dyn Executor,
        pkt: RequestEviction,
    ) -> ReadySetResult<()> {
        let barrier = pkt.barrier.map(|c| Barrier::new(ex, c));
        let res = self.handle_request_eviction_in_barrier(ex, pkt.tag, pkt.keys);
        barrier.map(|b| b.flush(ex));
        res
    }

    #[allow(clippy::cognitive_complexity)]
    fn handle(&mut self, m: Packet, executor: &mut dyn Executor) -> ReadySetResult<()> {
        // TODO(eta): better error handling here.
        // In particular one dodgy packet can kill the whole domain, which is probably not what we
        // want.

        self.metrics.inc_packets_sent(&m);

        match m {
            Packet::Update(_) | Packet::Input(_) => {
                assert_reachable!("domain receive Update or Input");
                let start = time::Instant::now();
                let d: PacketDiscriminants = (&m).into();
                self.total_forward_time.start();
                self.dispatch(m, executor)?;
                self.total_forward_time.stop();

                if matches!(d, PacketDiscriminants::Update) {
                    self.metrics.rec_forward_time_message(start.elapsed());
                } else {
                    self.metrics.rec_forward_time_input(start.elapsed());
                }
            }
            Packet::ReplayPiece(x) => {
                assert_reachable!("domain receive ReplayPiece");
                let start = time::Instant::now();
                let name = x.cache_name.clone();
                self.total_replay_time.start();
                self.handle_replay(x.link, x.tag, x.data, x.context, x.cache_name, executor)?;
                self.total_replay_time.stop();
                self.metrics.rec_replay_time(&name, start.elapsed());
            }
            Packet::Evict(e) => {
                assert_reachable!("domain receive Evict");
                if let Some(c) = e.barrier {
                    debug!(
                        "{} evicting in barrier {:x}, credits: {:x}",
                        self.address(),
                        c.id,
                        c.credits
                    );
                }
                self.handle_eviction(e.req, executor, e.barrier)?;
            }
            Packet::RequestReaderReplay(RequestReaderReplay {
                mut keys,
                cols,
                node,
                cache_name,
            }) => {
                assert_reachable!("domain receive RequestReaderReplay");
                let start = time::Instant::now();
                self.total_replay_time.start();
                set_failpoint!(failpoints::UPQUERY_START);

                let Some(mut n) = Self::get_node(&self.nodes, node)? else {
                    return Ok(());
                };

                let r = n.as_mut_reader().ok_or(ReadySetError::InvalidNodeType {
                    node_index: node.id(),
                    expected_type: ErrorNodeType::Reader,
                })?;

                // the reader could have raced with us filling in the key after some
                // *other* reader requested it, so let's double check that it indeed still
                // misses!
                let w = self.reader_write_handles.get_mut(node).ok_or_else(|| {
                    internal_err!("reader replay requested for non-materialized reader")
                })?;
                // ensure that all writes have been applied
                w.publish();

                // don't request keys that have been filled since the request was sent
                let mut keys = keys
                    .drain(..)
                    .filter_map(|k| match k {
                        key @ KeyComparison::Equal(_) if w.contains(&key) == Ok(true) => None,
                        key @ KeyComparison::Equal(_) => Some(vec![key]),
                        key @ KeyComparison::Range(_) => w.interval_difference(key),
                    })
                    .flatten()
                    .collect();

                let reader_index_type = r.index_type().ok_or_else(|| {
                    internal_err!("reader replay requested for non-indexed reader")
                })?;
                drop(n);

                // ensure that we haven't already requested a replay of this key
                let already_requested = self
                    .reader_triggered
                    .entry(node)
                    .or_insert_with(|| RequestedKeys::new(reader_index_type));
                already_requested.extend(&mut keys);
                if !keys.is_empty() {
                    self.find_tags_and_replay(
                        executor,
                        keys,
                        &cols,
                        // Destination and target are the same since readers can't generate columns
                        Destination(node),
                        Target(node),
                        cache_name.clone(),
                        None, // Readers don't have extended replay paths
                    )?;
                }

                self.total_replay_time.stop();
                self.metrics
                    .rec_reader_replay_time(&cache_name, start.elapsed());
            }
            Packet::RequestPartialReplay(pkt) => {
                assert_reachable!("domain receive RequestPartialReplay");
                trace!(%pkt.tag, ?pkt.keys, "got replay request");
                let start = time::Instant::now();
                let cache_name = pkt.cache_name.clone();
                self.total_replay_time.start();
                self.seed_all(executor, pkt)?;
                self.total_replay_time.stop();
                self.metrics
                    .rec_seed_replay_time(&cache_name, start.elapsed());
            }
            Packet::Finish(pkt) => {
                assert_reachable!("domain receive Finish");
                let start = time::Instant::now();
                self.total_replay_time.start();
                self.finish_replay(pkt.tag, pkt.node, &pkt.cache_name, executor)?;
                self.total_replay_time.stop();
                self.metrics
                    .rec_finish_replay_time(&pkt.cache_name, start.elapsed());
            }
            Packet::Spin => {}
            Packet::RequestEvictionFromReader(pkt) => {
                self.handle_request_eviction_reader(executor, pkt)?;
            }
            Packet::RequestEviction(pkt) => {
                self.handle_request_eviction(executor, pkt)?;
            }
            Packet::WriteBarrier(pkt) => self.handle_write_barrier(executor, pkt)?,
            Packet::RemoveEgressTx(pkt) => {
                // A later request can drop the egress node before this packet arrives.
                let mut node = Self::get_node(&self.nodes, pkt.egress_node)?;
                if let Some(egress) = node.as_mut().and_then(|n| n.as_mut_egress()) {
                    egress.remove_tx(pkt.ingress_node);
                }
            }
        }

        Ok(())
    }

    /// Passes a write barrier on to every domain fed by its node. Updates leave this domain
    /// through the same egresses, in order, so each of those domains has applied them by the time
    /// the barrier reaches it.
    fn handle_write_barrier(
        &mut self,
        ex: &mut dyn Executor,
        pkt: WriteBarrier,
    ) -> ReadySetResult<()> {
        let barrier = pkt.barrier.map(|c| Barrier::new(ex, c));

        let mut seen = HashSet::new();
        let mut pending = vec![pkt.node];
        while let Some(node) = pending.pop() {
            let Some(n) = self.nodes.get(node).filter(|_| seen.insert(node)) else {
                continue;
            };
            let n = n.borrow();
            if let Some(egress) = n.as_egress() {
                egress.send_write_barrier(ex);
            }
            pending.extend_from_slice(n.children());
        }

        barrier.map_or(Ok(()), |b| b.flush(ex))
    }

    /// Timed purges happen when [`FrontierStrategy`] is not None, in which case all keys
    /// are purged from the node after a given amount of time
    fn handle_timed_purges(&mut self) -> ReadySetResult<()> {
        let mut publish = HashSet::new();
        while let Some(tp) = self.timed_purges.front() {
            let now = time::Instant::now();
            if tp.time <= now {
                let tp = self.timed_purges.pop_front().unwrap();
                // nodes in tp.view must reference nodes in self
                let node = self.nodes[tp.view].borrow_mut();
                trace!(
                    node = node.global_addr().index(),
                    "eagerly purging state from reader"
                );
                if let Some(wh) = self.reader_write_handles.get_mut(tp.view) {
                    for key in tp.keys {
                        wh.mark_hole(&key)?;
                    }
                    publish.insert(tp.view);
                }
            } else {
                break;
            }
        }

        for node in publish {
            if let Some(wh) = self.reader_write_handles.get_mut(node) {
                wh.publish();
            }
        }

        Ok(())
    }

    fn seed_row(&self, source: LocalNodeIndex, row: Cow<[DfValue]>) -> ReadySetResult<Record> {
        if let Some(&(start, ref defaults)) = self.ingress_inject.get(source) {
            let mut v = Vec::with_capacity(start + defaults.len());
            v.extend(row.iter().cloned());
            v.extend(defaults.iter().cloned());
            return Ok(v.into());
        }

        let n = self
            .nodes
            .get(source)
            .ok_or_else(|| ReadySetError::NoSuchNode(source.id()))?
            .borrow();
        if let Some(b) = n.get_base() {
            let mut row = row.into_owned();
            b.fix(&mut row);
            return Ok(row.into());
        }

        Ok(row.into_owned().into())
    }

    /// Lookup the provided keys, returns a vector of results
    /// Assuming that this is a persistent state, we can do an efficient multi-key
    /// lookup for equal keys
    fn do_lookup_multi<'a>(
        &self,
        state: &'a PersistentState,
        cols: &[usize],
        keys: &ReplayKeys,
    ) -> Vec<RecordResult<'a>> {
        let mut range_records = Vec::new();
        for range in keys.ranges() {
            // TODO: aggregate ranges to optimize range lookups too?
            match state.lookup_range(cols, &RangeKey::from(range)) {
                RangeLookupResult::Some(res) => range_records.push(res),
                RangeLookupResult::Missing(_) => {
                    unreachable!("Can't miss in persistent state")
                }
            }
        }
        let equal_keys: Vec<_> = keys
            .equals()
            .map(|equal| PointKey::from(equal.clone()))
            .collect();

        let mut records = state.lookup_multi(cols, &equal_keys);
        records.append(&mut range_records);
        records
    }

    /// Lookup the provided keys one by one, returns a vector of results, the set of the hit keys
    /// and a set of the misses
    ///
    /// Where a replay path fills `index`, a key misses at a hole there even if an index on a subset
    /// of its columns holds the key's rows: an eviction from that other index would not reach the
    /// entries this replay fills, while one from `index` does. An index that no replay path fills,
    /// as one on the columns a node generates from another of its own indexes, is read through the
    /// indexes under it.
    fn do_lookup_iter<'a>(
        &self,
        state: &'a MaterializedNodeState,
        source: LocalNodeIndex,
        index: &Index,
        mut keys: ReplayKeys,
    ) -> ReadySetResult<StateLookupResult<'a>> {
        let cols = &index.columns[..];
        let filled_by_replay = OnceCell::new();
        let mut records = Vec::new();
        let mut replay_keys = HashSet::new();
        // Drain misses, and keep the hits
        keys.retain(|key| match key {
            KeyComparisonRef::Equal(equal) => {
                let point = PointKey::from((*equal).clone());
                let mut subset_probed = false;
                let found = match state.lookup_in_index(cols, &point) {
                    LookupResult::Missing
                        if !*filled_by_replay
                            .get_or_init(|| self.replay_paths.fills(source, index)) =>
                    {
                        if self.nodes[source].borrow().is_join().unwrap_or(false) {
                            antithesis_sdk::assert_unreachable!(
                                "a join's unfilled index is read through a subset index",
                                &serde_json::json!({ "node": source.id(), "columns": cols })
                            );
                        }
                        subset_probed = true;
                        state.lookup(cols, &point)
                    }
                    found => found,
                };
                match found {
                    LookupResult::Some(record) => {
                        records.push(record);
                        true
                    }
                    LookupResult::Missing => {
                        // Only failure-injection builds run this probe, because it only feeds
                        // the assertion.
                        if cfg!(feature = "failure_injection")
                            && !subset_probed
                            && state.lookup(cols, &point).is_some()
                        {
                            assert_reachable!(
                                "replay missed at its index while a subset index held the key"
                            );
                        }
                        replay_keys
                            .insert(ReplayMiss::Point(KeyComparison::Equal((*equal).clone())));
                        false
                    }
                }
            }
            KeyComparisonRef::Range(range) => {
                let range_ref: &BoundedRange<Vec1<DfValue>> = range;
                match state.lookup_range(cols, &RangeKey::from(range_ref)) {
                    RangeLookupResult::Some(record) => {
                        records.push(record);
                        true
                    }
                    RangeLookupResult::Missing(ms) => {
                        // FIXME(eta): error handling impl here adds overhead
                        let replay_key = KeyComparison::Range((*range).clone());
                        let ms = ms.into_iter().map(|m| ReplayMiss::Distinct {
                            replay_key: replay_key.clone(),
                            miss_key: KeyComparison::try_from(m).unwrap(),
                        });
                        replay_keys.extend(ms);
                        false
                    }
                }
            }
        });

        Ok(StateLookupResult {
            records,
            found_keys: keys,
            replay_keys,
        })
    }

    fn do_lookup(
        &self,
        state: &MaterializedNodeState,
        source: LocalNodeIndex,
        index: &Index,
        keys: ReplayKeys,
    ) -> ReadySetResult<(Vec<Record>, ReplayKeys, HashSet<ReplayMiss>)> {
        let (records, found_keys, replay_keys) = if let Some(state) = state.as_persistent() {
            let records = self.do_lookup_multi(state, &index.columns, &keys);
            (records, keys, HashSet::new()) // can't miss
        } else {
            let StateLookupResult {
                records,
                found_keys,
                replay_keys,
            } = self.do_lookup_iter(state, source, index, keys)?;
            (records, found_keys, replay_keys)
        };

        let total: usize = records.iter().map(|rr| rr.len()).sum();
        let mut seeded = Vec::with_capacity(total);
        for rr in records {
            for r in rr {
                seeded.push(self.seed_row(source, r)?);
            }
        }
        Ok((seeded, found_keys, replay_keys))
    }

    // returns (src, index, dst, constants)
    fn lookup_replay(
        paths: &ReplayPaths,
        tag: Tag,
    ) -> ReadySetResult<(
        LocalNodeIndex,
        Index,
        LocalNodeIndex,
        Option<&ReplayConstants>,
    )> {
        match &paths[tag] {
            ReplayPath {
                source: Some(src),
                trigger: TriggerEndpoint::Start(index) | TriggerEndpoint::Local(index),
                path,
                constants,
                ..
            } => Ok((*src, index.clone(), path[0].node, constants.as_ref())),
            _ => internal!(),
        }
    }

    fn seed_all(&mut self, ex: &mut dyn Executor, pkt: RequestPartialReplay) -> ReadySetResult<()> {
        let (src, index, dst, constants) = Self::lookup_replay(&self.replay_paths, pkt.tag)?;
        let Some(node) = Self::get_node(&self.nodes, src)? else {
            return Ok(());
        };

        let Some(state) = self.state.get(src) else {
            internal!(
                "replay requested ({:?}) from non-materialized node",
                pkt.tag
            );
        };

        if node.is_base() {
            self.metrics
                .inc_base_table_lookups(&pkt.cache_name, node.name());
            if let Some(constants) = constants {
                let lookups = constants.lookups_per_key() * pkt.keys.len();
                self.metrics
                    .inc_base_table_constant_lookups(&pkt.cache_name, node.name(), lookups);
            }
        }
        drop(node);

        let keys = pkt.keys.into_iter().collect();
        let (records, found_keys, replay_keys) = match constants {
            // Look up each key once per combination of the constants
            Some(constants) => {
                let prefixed = constants.prefixed_keys(&keys);
                let (records, ..) = self.do_lookup(state, src, constants.index(), prefixed)?;
                // Only a base table gets constants, and a base table has all its rows, so nothing
                // misses and all requested keys count as found
                (records, keys, HashSet::new())
            }
            None => self.do_lookup(state, src, &index, keys)?,
        };

        if !replay_keys.is_empty() {
            trace!(%pkt.tag, ?replay_keys, "replay request miss");

            self.on_replay_misses(
                ex,
                src,
                &index.columns,
                replay_keys,
                pkt.tag,
                pkt.cache_name.clone(),
            )?;
        }

        if !found_keys.is_empty() {
            trace!(%pkt.tag, ?found_keys, ?records, "replay request hit");

            self.handle_replay(
                Link::new(src, dst),
                pkt.tag,
                records.into(),
                ReplayPieceContext::Partial {
                    for_keys: found_keys,
                },
                pkt.cache_name,
                ex,
            )?;
        }

        Ok(())
    }

    #[allow(clippy::cognitive_complexity)]
    fn handle_replay(
        &mut self,
        link: Link,
        tag: Tag,
        mut data: Records,
        mut context: ReplayPieceContext,
        cache_name: Relation,
        ex: &mut dyn Executor,
    ) -> ReadySetResult<()> {
        let path = self
            .replay_paths
            .get(tag)
            .ok_or_else(|| internal_err!("Replay path not found with tag {tag:?}"))?;

        if self.nodes[path.last_segment().node].borrow().is_dropped() {
            return Ok(());
        }

        let mut finished = None;
        let mut need_replay = ReplayMissCollector::default();
        let mut partial_replay_seen = false;
        let mut finished_partial = 0;

        // this loop is just here so we have a way of giving up the borrow of self.replay_paths
        #[allow(clippy::never_loop)]
        'outer: loop {
            let rp = &self.replay_paths[tag];
            let &ReplayPath {
                ref path,
                ref source,
                notify_done,
                ..
            } = rp;

            match self.mode {
                DomainMode::Forwarding if notify_done => {
                    // this is the first message we receive for this tagged replay path. only at
                    // this point should we start buffering messages for the target node. since the
                    // node is not yet marked ready, all previous messages for this node will
                    // automatically be discarded by dispatch(). the reason we should ignore all
                    // messages preceding the first replay message is that those have already been
                    // accounted for in the state we are being replayed. if we buffered them and
                    // applied them after all the state has been replayed, we would double-apply
                    // those changes, which is bad.
                    self.mode = DomainMode::Replaying {
                        to: rp.last_segment().node,
                        buffered: VecDeque::new(),
                        passes: 0,
                    };
                }
                DomainMode::Forwarding => {
                    // we're replaying to forward to another domain
                }
                DomainMode::Replaying { .. } => {
                    // another packet the local state we are constructing
                }
            }

            if let ReplayPieceContext::Partial { ref for_keys, .. } = context {
                trace!(
                    num = data.len(),
                    %tag,
                    keys = ?for_keys,
                    "replaying batch"
                );
            } else {
                debug!(num = data.len(), "replaying batch");
            }

            // let's collect some information about the destination of this replay
            let dst = path.last().node;
            let target = path
                .iter()
                .find(|s| s.is_target)
                .map(|s| s.node)
                .or(*source);
            let dst_is_reader = self.nodes[dst]
                .borrow()
                .as_reader()
                .map(|r| r.is_materialized())
                .unwrap_or(false);
            // Is the destination of this replay path within this domain just going to
            // forward packets on to another node (is it an egress or sharder)?
            let dst_is_sender = self
                .nodes
                .get(dst)
                .ok_or_else(|| ReadySetError::NoSuchNode(dst.id()))?
                .borrow()
                .is_sender();
            // Is the target of this replay path inside this domain?
            let target_segment = path.iter().find(|n| n.is_target);

            if let Some(target_segment) = target_segment {
                // If this replay path is bound for us, prune keys and data for keys we're
                // not waiting for
                if let ReplayPieceContext::Partial {
                    ref mut for_keys, ..
                } = context
                {
                    let had = for_keys.len();
                    let partial_index = target_segment.partial_index.as_ref().unwrap();
                    if let Some(w) = self.waiting.get(dst) {
                        // discard all the keys that we aren't waiting for
                        let target_node = target.expect("already checked target_in_self");
                        let outer_key = (target_node, Arc::from(partial_index.columns.as_slice()));
                        if let Some(inner) = w.redos.get(&outer_key) {
                            // `inner` keys on `KeyComparison`, whose `Hash` collapses a
                            // degenerate `Range((Inc(k), Inc(k)))` to hash like `Equal(k)`.
                            // Looking up by `KeyComparisonRef` would require mirroring that
                            // collapse on the Ref's `Hash`/`Eq` impls; this retain runs once
                            // per replay batch (not per record), so the per-key clone here
                            // is acceptable.
                            for_keys.retain(|k| inner.contains_key(&k.to_owned()));
                        } else {
                            for_keys.clear();
                        }
                    } else if !self.reader_triggered.contains_key(dst) {
                        internal!(
                            "Received replay targeted at node {dst} that is not waiting for any \
                             replays"
                        );
                    }

                    if let Some(prev) = self.reader_triggered.get(dst) {
                        // discard all the keys or subranges of keys that we aren't waiting
                        // for
                        if !prev.is_empty() {
                            prev.filter_keys(for_keys);
                        }
                    }

                    if for_keys.is_empty() {
                        debug!(
                            src = %link.src,
                            dst = %link.dst,
                            ?tag,
                            "Received packet with no keys that we were waiting for",
                        );
                        return Ok(());
                    } else if for_keys.len() != had {
                        // discard records in data associated with the keys we weren't
                        // waiting for
                        // note that we need to use the partial_keys column IDs from the
                        // *start* of the path here, as the records haven't been processed
                        // yet
                        let partial_keys = path.first().partial_index.as_ref().unwrap();
                        data.retain(|r| {
                            for_keys.iter().any(|k| {
                                k.contains(partial_keys.columns.iter().map(|c| {
                                    // record came from processing, which means it
                                    // must have the right number of columns
                                    &r[*c]
                                }))
                            })
                        });
                    }
                }
            }

            // forward the current message through all local nodes.
            let mut m = ReplayPiece {
                link,
                tag,
                data,
                context,
                cache_name: cache_name.clone(),
            };

            // Keep a copy of the partial keys so we can detect which ones
            // n.process() prunes (e.g. due to misses) and undo mark_filled
            // for them. Cloned once here and maintained across the segment
            // loop; re-cloned only when misses or captures modify it.
            let mut backfill_keys: Option<ReplayKeys> = if let ReplayPiece {
                context: ReplayPieceContext::Partial { ref for_keys, .. },
                ..
            } = m
            {
                Some(for_keys.clone())
            } else {
                None
            };

            let mut backfill_keys_modified = false;

            for (i, segment) in path.iter().enumerate() {
                if let Some(force_tag) = segment.force_tag_to {
                    trace!(
                        %force_tag,
                        original_tag = %m.tag,
                        node = %segment.node,
                        "Forcing tag",
                    );
                    m.tag = force_tag;
                }

                // we know replay paths only contain real nodes
                let mut n = self.nodes[segment.node].borrow_mut();

                let partial_key_cols = segment.partial_index.as_ref();

                // Is this segment the target of the replay path?
                let is_target = backfill_keys.is_some() && segment.is_target;
                let cols = segment.partial_index.as_ref().map(|idx| &idx.columns);
                // If this replay path is targeting a set of generated columns, figure out
                // what the tags are for those generated columns so we can mark them as
                // filled later
                let tags_for_generated = cols.and_then(|cols| {
                    self.replay_paths
                        .tags_for_generated_columns(segment.node, cols)
                });

                // The redos whose last hole this straddled half fills
                let mut straddled_fills: Vec<Redo> = Vec::new();
                let is_join = matches!(n.as_internal(), Some(Join(_)));

                // are we about to fill a hole?
                if let Some(backfill_keys) = &backfill_keys {
                    if is_target {
                        // mark the state for the key being replayed as *not* a hole
                        // otherwise we'll just end up with
                        // the same "need replay" response that
                        // triggered this replay initially.
                        if let Some(state) = self.state.get_mut(segment.node) {
                            for key in backfill_keys.iter_owned() {
                                trace!(?key, ?tag, local = %segment.node, "Marking filled");
                                state.mark_filled(key, tag);
                            }
                        } else {
                            // we must be filling a hole in a Reader. we need to ensure
                            // that the hole for the key we're replaying ends up being
                            // filled, even if that hole is empty!
                            if let Some(wh) = self.reader_write_handles.get_mut(segment.node) {
                                for key in backfill_keys.iter_owned() {
                                    trace!(?key, local = %segment.node, "Marking filled in reader");
                                    wh.mark_filled(key)?;
                                }
                            }
                        }
                    } else if let Some(tags) = &tags_for_generated {
                        // If we're processing a replay that ends at a set of generated
                        // columns, and there's some downstream replay that's waiting on us,
                        // we need to mark that downstream replay's key as filled before
                        // processing the records, so that when we materialize the result
                        // we don't miss when processing the redo
                        //
                        // TODO(aspen): there's an opportunity for an optimization here -
                        // since we're ostensibly querying for considerably more data than
                        // we actually need (think eg paginate where we query for all the
                        // rows in a group in order to satisfy a lookup of an individual
                        // page) we could instead mark all keys taken from the column
                        // indices of the redo in *all* rows returned from the node as
                        // filled (since because of the semantics of
                        // ColumnSource::GeneratedFromColumns we know we've just loaded all
                        // the rows we'd need to mark those holes as filled!).
                        // Unfortunately, we don't actually know what those rows are going
                        // to be at this point (since we haven't processed through the node
                        // yet), not to mention that optimization doesn't make sense for
                        // range keys (since we can't just take the key out of the rows
                        // themselves). So for now we just mark the original key as filled,
                        // and any subsequent queries that remap to the same upstream key
                        // have to replay the same set of rows over again (sad!)
                        if let Some(state) = self.state.get_mut(segment.node)
                            && let Some(waiting) = self.waiting.get(segment.node)
                        {
                            let target_node = target.unwrap();
                            let cols: Arc<[usize]> = Arc::from(
                                self.replay_paths[tag]
                                    .target_index
                                    .as_ref()
                                    .unwrap()
                                    .columns
                                    .as_slice(),
                            );
                            if let Some(inner) = waiting.redos.get(&(target_node, cols)) {
                                for key in backfill_keys.iter_owned() {
                                    if let Some(redos) = inner.get(&key) {
                                        for redo in redos {
                                            // Are we about to satisfy the last hole
                                            // this redo was waiting for?
                                            if waiting.holes.get(redo) != Some(&1) {
                                                continue;
                                            }
                                            if is_join {
                                                // A join fills only keys of the index this
                                                // path replays to, and a range key filled since
                                                // this redo missed already holds its rows.
                                                let trigger = &self.replay_paths[redo.tag].trigger;
                                                if !tags.contains(&redo.tag)
                                                    || range_key_filled(
                                                        state,
                                                        trigger,
                                                        &redo.replay_key,
                                                    )
                                                {
                                                    continue;
                                                }
                                                straddled_fills.push(redo.clone());
                                            }
                                            trace!(
                                                key = ?redo.replay_key,
                                                tag = ?redo.tag,
                                                local = %segment.node,
                                                "Marking remapped hole filled"
                                            );
                                            state.mark_filled(redo.replay_key.clone(), redo.tag)
                                        }
                                    }
                                }
                            }
                        }
                    }
                }

                if let Some(Join(join)) = n.as_mut_internal() {
                    // Several redos can wait on one key; the join emits its rows once.
                    join.set_straddled_fills(
                        straddled_fills
                            .iter()
                            .map(|r| r.replay_key.clone())
                            .unique()
                            .collect(),
                    );
                }

                // process the current message in this node
                let mut pkt = Some(Packet::ReplayPiece(m));
                let process_result = n.process(
                    &mut pkt,
                    cols,
                    false,
                    ProcessEnv {
                        state: &mut self.state,
                        reader_write_handles: &mut self.reader_write_handles,
                        nodes: &self.nodes,
                        executor: ex,
                        shard: self.shard,
                        auxiliary_node_states: &mut self.auxiliary_node_states,
                    },
                )?;

                // A filled key that could not be paired holds no rows, so it becomes a hole again
                // and its redo, which this replay finishes, misses on it and replays both halves.
                if let Some(Join(join)) = n.as_mut_internal() {
                    let unpaired = join.take_straddled_unpaired();
                    if let Some(state) = self.state.get_mut(segment.node) {
                        for redo in straddled_fills
                            .iter()
                            .filter(|r| unpaired.contains(&r.replay_key))
                        {
                            state.mark_hole(&redo.replay_key, redo.tag);
                        }
                    }
                }

                let misses = &process_result.misses;

                let missed_on: HashSet<&KeyComparison> = if backfill_keys.is_some() {
                    misses
                        .iter()
                        .map(|m| m.replay_key().expect("no replay key"))
                        .collect()
                } else {
                    HashSet::new()
                };

                if is_target {
                    if !misses.is_empty() {
                        // we missed while processing
                        // it's important that we clear out any partially-filled holes.
                        if let Some(state) = self.state.get_mut(segment.node) {
                            for miss in &missed_on {
                                state.mark_hole(miss, tag);
                            }
                        } else if let Some(wh) = self.reader_write_handles.get_mut(segment.node) {
                            for miss in &missed_on {
                                wh.mark_hole(miss)?;
                            }
                        }
                    } else if n.is_reader() {
                        // we filled a hole! publish the reader.
                        if let Some(wh) = self.reader_write_handles.get_mut(segment.node) {
                            wh.publish();
                            wh.notify_readers()?;
                            // Schedule a background second publish to keep upquery path fast.
                            self.pending_publishes.insert(segment.node);
                        }

                        // and also unmark the replay request
                        if let Some(ref mut prev) = self.reader_triggered.get_mut(segment.node)
                            && let Some(backfill_keys) = &backfill_keys
                        {
                            for key in backfill_keys.iter_owned() {
                                prev.remove(&key);
                            }
                        }
                    }
                }

                if is_target && !process_result.captured.is_empty() {
                    // materialized union ate some of our keys,
                    // so we didn't *actually* fill those keys after all!
                    if let Some(state) = self.state.get_mut(segment.node) {
                        for key in process_result.captured.iter_owned() {
                            state.mark_hole(&key, tag);
                        }
                    } else if n.is_reader()
                        && let Some(wh) = self.reader_write_handles.get_mut(segment.node)
                    {
                        for key in process_result.captured.iter_owned() {
                            wh.mark_hole(&key)?;
                        }
                    }
                }

                // we're done with the node
                drop(n);

                if pkt.is_none() {
                    // eaten full replay
                    assert_eq!(misses.len(), 0);

                    // it's been captured, so we need to *not* consider the replay finished
                    // (which the logic below matching on context would do)
                    break 'outer;
                } else if let Some(Packet::ReplayPiece(left)) = pkt {
                    m = left;
                } else {
                    unreachable!("invalid packet, expecting ReplayPiece: {:?}", pkt);
                }

                // we need to track how many replays we completed, and we need to do so
                // *before* we prune keys that missed. these conditions are all important,
                // so let's walk through them
                //
                //  1. this applies only to partial backfills
                //  2. we should only set finished_partial if it hasn't already been set. this is
                //     important, as misses will cause backfill_keys to be pruned over time, which
                //     would cause finished_partial to hold the wrong value!
                if let Some(backfill_keys) = &backfill_keys
                    && finished_partial == 0
                    && (dst_is_reader || !dst_is_sender)
                {
                    finished_partial = backfill_keys.len();
                }

                // only continue with the keys that weren't captured
                // Only need to sync backfill_keys with for_keys when a materialized union
                // captured some keys (removing them from for_keys). In the common case
                // (no captures), for_keys still contains all of backfill_keys, so the
                // retain would be a no-op.
                if !process_result.captured.is_empty()
                    && let ReplayPiece {
                        context:
                            ReplayPieceContext::Partial {
                                ref mut for_keys, ..
                            },
                        ..
                    } = m
                    && let Some(backfill_keys) = &mut backfill_keys
                {
                    backfill_keys.retain(|k| for_keys.contains_ref(k));
                    backfill_keys_modified = true;
                }

                // if we missed during replay, we need to do another replay
                if let (Some(backfill_keys), false) = (&mut backfill_keys, misses.is_empty()) {
                    if !matches!(
                        m,
                        ReplayPiece {
                            context: ReplayPieceContext::Partial { .. },
                            ..
                        }
                    ) {
                        internal!("backfill_keys.is_some() implies Context::Partial");
                    }

                    partial_replay_seen = true;

                    need_replay.insert(misses);

                    // we should only finish the replays for keys that *didn't* miss.
                    // `missed_on: HashSet<&KeyComparison>` stores by `KeyComparison`, whose
                    // collapse-semantic `Hash` rules out a borrow-keyed lookup -- materialize
                    // an owned key per retain step. Cheaper than the partial-replay payload.
                    backfill_keys.retain(|k| !missed_on.contains(&k.to_owned()));
                    backfill_keys_modified = true;

                    // prune all replayed records for keys where any replayed record for
                    // that key missed.
                    let partial_index = partial_key_cols.as_ref().unwrap();
                    m.data_mut().retain(|r| {
                        // XXX: don't we technically need to translate the columns a
                        // bunch here? what if two key columns are reordered?
                        // XXX: this clone and collect here is *really* sad
                        let r = r.rec();
                        !missed_on.iter().any(|&miss| {
                            miss.contains(partial_index.columns.iter().map(|&c| {
                                // record came from processing, which means it
                                // must have the right number of columns
                                &r[c]
                            }))
                        })
                    });
                }

                // no more keys to replay, so we might as well terminate early
                if backfill_keys
                    .as_ref()
                    .map(|b| b.is_empty())
                    .unwrap_or(false)
                {
                    break 'outer;
                }

                // we successfully processed some upquery responses!
                //
                // at this point, we can discard the state that the replay used in n's
                // ancestors if they are beyond the materialization frontier (and thus
                // should not be allowed to amass significant state).
                //
                // we want to make sure we only remove state once it will no longer be
                // looked up into though. consider this dataflow graph:
                //
                //  (a)     (b)
                //   |       |
                //   |       |
                //  (q)      |
                //   |       |
                //   `--(j)--`
                //       |
                //
                // where j is a join, a and b are materialized, q is query-through. if we
                // removed state the moment a replay has passed through the next operator,
                // then the following could happen: a replay then comes from a, passes
                // through q, q then discards state from a and forwards to j. j misses in
                // b. replay happens to b, and re-triggers replay from a. however, state in
                // a is discarded, so replay to a needs to happen a second time. that's not
                // _wrong_, and we will eventually make progress, but it is pretty
                // inefficient.
                //
                // instead, we probably want the join to do the eviction. we achieve this by
                // only evicting from a after the replay has passed the join (or, more
                // generally, the operator that might perform lookups into a)
                if let Some(ref backfill_keys) = backfill_keys {
                    // first and foremost -- evict the source of the replay (if we own it).
                    // we only do this when the replay has reached its target, or if it's
                    // about to leave the domain, otherwise we might evict state that a
                    // later operator (like a join) will still do lookups into.
                    if i == path.len() - 1 {
                        // only evict if we own the state where the replay originated
                        if let Some(src) = source {
                            // src came from a replay path
                            let n = self.nodes[*src].borrow();
                            if n.beyond_mat_frontier() {
                                let state = self.state.get_mut(*src).ok_or_else(|| {
                                    internal_err!("replay sourced at non-materialized node")
                                })?;
                                trace!(
                                    node = n.global_addr().index(),
                                    keys = ?backfill_keys,
                                    "clearing keys from purgeable replay source after replay"
                                );
                                for key in backfill_keys.iter_owned() {
                                    state.mark_hole(&key, tag);
                                }
                            }
                        }
                    }

                    // next, evict any state that we had to look up to process this replay.
                    let mut evict_tags = Vec::new();
                    let mut pns_for = None;
                    let mut pns = Vec::new();
                    let mut tmp = Vec::new();
                    for lookup in process_result.lookups {
                        // don't evict from our own state
                        if lookup.on == segment.node {
                            continue;
                        }

                        // resolve any lookups through query-through nodes
                        if pns_for != Some(lookup.on) {
                            pns.clear();
                            assert!(tmp.is_empty());
                            tmp.push(lookup.on);

                            while let Some(pn) = tmp.pop() {
                                if self.state.contains_key(pn) {
                                    // we know the lookup was into a real node
                                    if self.nodes[pn].borrow().beyond_mat_frontier() {
                                        // we should evict from this!
                                        pns.push(pn);
                                    } else {
                                        // we should _not_ evict from this
                                    }
                                    continue;
                                }

                                // this parent needs to be resolved further
                                // we know the lookup was into a real node
                                let pn = self.nodes[pn].borrow();
                                if !pn.can_query_through() {
                                    internal!(
                                        "lookup into non-materialized, non-query-through node."
                                    );
                                }

                                for &ppn in pn.parents() {
                                    tmp.push(ppn);
                                }
                            }
                            pns_for = Some(lookup.on);
                        }

                        let tag_match = |rp: &ReplayPath, pn| {
                            let path_index = rp.target_index.as_ref().unwrap();
                            rp.target_node() == Some(pn)
                                && path_index.columns == lookup.cols
                                && path_index.index_type.supports_key(&lookup.key)
                        };

                        for &pn in &pns {
                            // this is a node that we were doing lookups into as part of
                            // the replay -- make sure we evict any state we may have added
                            // there.
                            evict_tags.retain(|tag| tag_match(&self.replay_paths[*tag], pn));

                            let state = self.state.get_mut(pn).unwrap();
                            assert!(state.is_partial());

                            if evict_tags.is_empty() {
                                for index_type in IndexType::all_for_key(&lookup.key) {
                                    if let Some(tags) = self.replay_paths.tags_for_index(
                                        Destination(pn),
                                        Target(pn),
                                        &Index::new(*index_type, lookup.cols.clone()),
                                    ) {
                                        // this is the tag we would have used to fill a
                                        // lookup hole in this ancestor, so this is the
                                        // tag we need to evict from.

                                        // TODO: could there have been multiple
                                        invariant_eq!(tags.len(), 1);
                                        evict_tags.push(*tags.iter().next().unwrap());
                                    }
                                }
                            }

                            if evict_tags.is_empty() {
                                internal!(
                                    "no tag found for lookup target {:?}({:?}) (really {:?})",
                                    self.nodes[lookup.on].borrow().global_addr(),
                                    lookup.cols,
                                    self.nodes[pn].borrow().global_addr()
                                );
                            }

                            for tag in &evict_tags {
                                // NOTE: this assumes that the key order is the same
                                trace!(
                                    node = self.nodes[pn].borrow().global_addr().index(),
                                    key = ?&lookup.key,
                                    "clearing keys from purgeable materialization after replay"
                                );
                                state.mark_hole(&lookup.key, *tag);
                            }
                        }
                    }
                }

                // Drop empty non-terminal `Full` pieces. `FullStart` is a distinct variant and not
                // matched here: the barrier is empty but must cross the egress to flip the target
                // (REA-6688).
                if m.is_empty()
                    && let ReplayPiece {
                        context: ReplayPieceContext::Full { last: false },
                        ..
                    } = m
                {
                    trace!("dropping empty non-terminal full replay packet");
                    // don't continue processing empty updates, *except* if this is the
                    // last replay batch. in that case we need to send it so that the
                    // next domain knows that we're done
                    // TODO: we *could* skip ahead to path.last() here
                    break;
                }

                if i + 1 < path.len() {
                    // update link for next iteration
                    m.link_mut().src = segment.node;
                    m.link_mut().dst = path[i + 1].node;
                }

                // Sync for_keys in the packet with backfill_keys only when
                // misses or captures actually changed the key set.
                if backfill_keys_modified {
                    if let ReplayPiece {
                        context:
                            ReplayPieceContext::Partial {
                                ref mut for_keys, ..
                            },
                        ..
                    } = m
                    {
                        *for_keys = if i + 1 < path.len() {
                            backfill_keys
                                .as_ref()
                                .expect("partial implies Some")
                                .clone()
                        } else {
                            backfill_keys.take().expect("partial implies Some")
                        };
                    }
                    backfill_keys_modified = false;
                }
            }

            match m.context {
                ReplayPieceContext::Full { last } if last => {
                    debug!(terminal = notify_done, "last batch processed");
                    if notify_done {
                        debug!(local = dst.id(), "last batch received");
                        finished = Some((tag, dst, target.unwrap(), None));
                    }
                }
                ReplayPieceContext::Full { .. } | ReplayPieceContext::FullStart => {
                    debug!("batch processed");
                }
                ReplayPieceContext::Partial { for_keys, .. } => {
                    if dst_is_reader {
                        if self
                            .nodes
                            .get(dst)
                            .ok_or_else(|| ReadySetError::NoSuchNode(dst.id()))?
                            .borrow()
                            .beyond_mat_frontier()
                        {
                            // make sure we eventually evict these from here
                            self.timed_purges.push_back(TimedPurge {
                                time: time::Instant::now() + time::Duration::from_millis(50),
                                keys: for_keys,
                                view: dst,
                            });
                        }
                        assert_ne!(finished_partial, 0);
                    } else if !dst_is_sender {
                        trace!(local = dst.id(), "partial replay completed");
                        if finished_partial == 0 {
                            assert!(for_keys.is_empty());
                        }
                        finished = Some((tag, dst, target.unwrap(), Some(for_keys)));
                    } else {
                        // we're just on the replay path
                    }
                }
            }

            break;
        }

        if finished_partial != 0 {
            self.finished_partial_replay(tag, finished_partial)?;
        }

        // Drain pre-grouped replay misses, dispatching each group as a batch
        if partial_replay_seen {
            for (group, misses) in need_replay.groups.drain() {
                let cols = &need_replay.columns[group.lookup_columns];
                trace!(%tag, ?misses, on = %group.idx, "missed during replay processing");

                self.on_replay_misses(ex, group.idx, cols, misses, tag, cache_name.clone())?;
            }
        } else {
            assert!(
                need_replay.is_empty(),
                "replay misses without partial replay context"
            );
        }

        if let Some((tag, dst, target, for_keys)) = finished {
            trace!(%dst, %target, keys = ?for_keys, "partial replay finished");
            if let Some(mut waiting) = self.waiting.remove(dst) {
                trace!(
                    keys = ?for_keys,
                    ?waiting,
                    "partial replay finished to node with waiting backfills"
                );

                let key_index = self.replay_paths[tag].target_index.clone().unwrap();

                // We try to batch as many redos together, so they can be later issued in a single
                // call to `RequestPartialReplay`
                let mut replay_sets: HashMap<_, Vec<KeyComparison>> = HashMap::new();

                // we got a partial replay result that we were waiting for. it's time we let any
                // downstream nodes that missed in us on that key know that they can (probably)
                // continue with their replays.
                let outer_key = (target, Arc::from(key_index.columns.as_slice()));
                let inner = match waiting.redos.get_mut(&outer_key) {
                    Some(inner) => inner,
                    None => {
                        if !waiting.holes.is_empty() {
                            self.waiting.insert(dst, waiting);
                        }
                        internal!(
                            "backfill for node with no pending redos, tag {:?} (for node {})",
                            tag,
                            dst
                        );
                    }
                };
                // Collect redo sets for all completed keys. When all pending keys
                // are being resolved (common case), drain the map sequentially
                // instead of doing per-key hash lookups.
                let for_keys = for_keys.unwrap();
                let redo_sets: Vec<HashSet<Redo>> = if for_keys.len() == inner.len() {
                    inner.drain().map(|(_, redos)| redos).collect()
                } else {
                    let mut sets = Vec::with_capacity(for_keys.len());
                    for key in for_keys {
                        match inner.remove(&key) {
                            Some(x) => sets.push(x),
                            None => {
                                if !waiting.holes.is_empty() {
                                    self.waiting.insert(dst, waiting);
                                }
                                internal!(
                                    "backfill for unnecessary hole key {:?}, tag {:?} (for node {})",
                                    Sensitive(&key),
                                    tag,
                                    dst
                                );
                            }
                        }
                    }
                    sets
                };

                // Process each redo: decrement hole counts and dispatch those
                // with all holes filled. Uses entry API to avoid double-hashing
                // each Redo (one hash for entry() vs two for get_mut + remove).
                for redos in redo_sets {
                    for redo in redos {
                        match waiting.holes.entry(redo) {
                            Entry::Occupied(mut e) => {
                                *e.get_mut() -= 1;
                                if *e.get() == 0 {
                                    // Every field of `Redo` must participate in Hash/Eq (see
                                    // `Redo`'s doc comment), so the stored key returned here is
                                    // field-equal to the `redo` that was passed to `entry()`.
                                    let (redo, _) = e.remove_entry();
                                    trace!(k = ?redo, "filled last hole, replaying");
                                    replay_sets
                                        .entry(redo.tag)
                                        .or_default()
                                        .push(redo.replay_key);
                                } else {
                                    trace!(
                                        left = *e.get(),
                                        k = ?e.key(),
                                        "filled hole for key, not triggering replay"
                                    );
                                }
                            }
                            Entry::Vacant(_) => {
                                unreachable!("redo in redos set but not in holes map")
                            }
                        }
                    }
                }
                // Clean up empty inner map to maintain redos.is_empty() invariant
                if inner.is_empty() {
                    waiting.redos.remove(&outer_key);
                }

                // After we actually finished sorting the Redos into batches, issue each batch
                for (tag, keys) in replay_sets.drain() {
                    self.delayed_for_self
                        .push_back(Packet::RequestPartialReplay(RequestPartialReplay {
                            tag,
                            keys,
                            cache_name: cache_name.clone(),
                        }));
                }

                if !waiting.holes.is_empty() {
                    // there are still holes, so there must still be pending redos
                    assert!(!waiting.redos.is_empty());

                    // restore Waiting in case seeding triggers more replays
                    self.waiting.insert(dst, waiting);
                } else {
                    // there are no more holes that are filling, so there can't be more redos
                    assert!(waiting.redos.is_empty());
                }
                return Ok(());
            } else if for_keys.is_some() {
                internal!(
                    "got unexpected replay of {:?} for {:?}",
                    Sensitive(&for_keys),
                    dst
                );
            } else {
                // must be a full replay
                // NOTE: node is now ready, in the sense that it shouldn't ignore all updates since
                // replaying_to is still set, "normal" dispatch calls will continue to be buffered,
                // but this allows finish_replay to dispatch into the node by
                // overriding replaying_to.
                self.not_ready.remove(&dst);
                self.delayed_for_self.push_back(Packet::Finish(Finish {
                    tag,
                    node: dst,
                    cache_name: cache_name.clone(),
                }));
            }
        }
        Ok(())
    }

    fn finish_replay(
        &mut self,
        tag: Tag,
        node: LocalNodeIndex,
        cache_name: &Relation,
        ex: &mut dyn Executor,
    ) -> ReadySetResult<()> {
        let mut was = mem::replace(&mut self.mode, DomainMode::Forwarding);
        let finished = if let DomainMode::Replaying {
            ref to,
            ref mut buffered,
            ref mut passes,
        } = was
        {
            if *to != node {
                // we're told to continue replay for node a, but not b is being replayed
                internal!(
                    "told to continue replay for {:?}, but {:?} is being replayed",
                    node,
                    to
                );
            }
            // log that we did another pass
            *passes += 1;

            let mut handle = buffered.len();
            if handle > 100 {
                handle /= 2;
            }

            let mut handled = 0;
            while let Some(m) = buffered.pop_front() {
                // some updates were propagated to this node during the migration. we need to
                // replay them before we take even newer updates. however, we don't want to
                // completely block the domain data channel, so we only process a few backlogged
                // updates before yielding to the main loop (which might buffer more things).

                if let Packet::Update(_) = m {
                    // NOTE: we specifically need to override the buffering behavior that our
                    // self.replaying_to = Some above would initiate.
                    self.mode = DomainMode::Forwarding;
                    self.dispatch(m, ex)?;
                } else {
                    internal!();
                }

                handled += 1;
                if handled == handle {
                    // we want to make sure we actually drain the backlog we've accumulated
                    // but at the same time we don't want to completely stall the system
                    // therefore we only handle half the backlog at a time
                    break;
                }
            }

            self.replay_buffered_writes.set(buffered.len() as f64);
            buffered.is_empty()
        } else {
            // we're told to continue replay, but nothing is being replayed
            internal!(
                "told to continue replay to {:?}, but nothing is being replayed",
                node
            );
        };
        self.mode = was;

        if finished {
            // node is now ready, and should start accepting "real" updates
            if let DomainMode::Replaying { passes, .. } =
                mem::replace(&mut self.mode, DomainMode::Forwarding)
            {
                debug!(local = node.id(), passes, "node is fully up-to-date");
            } else {
                internal!();
            }

            if self.replay_paths[tag].notify_done {
                // NOTE: this will only be Some for non-partial replays
                debug!(node = node.id(), "noting replay completed");
                self.state
                    .get_mut(node)
                    .map(|n| n.set_replay_done(true))
                    .or_else(|| {
                        self.reader_write_handles
                            .get_mut(node)
                            .map(|rwh| rwh.set_replay_done(true))
                    })
                    .ok_or_else(|| {
                        internal_err!("Replayed to non-materialized, non-reader node {node}")
                    })?;
                Ok(())
            } else {
                internal!();
            }
        } else {
            // we're not done -- inject a request to continue handling buffered things
            self.delayed_for_self.push_back(Packet::Finish(Finish {
                tag,
                node,
                cache_name: cache_name.clone(),
            }));
            Ok(())
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn trigger_downstream_evictions(
        index: &Index,
        keys: &[KeyComparison],
        node: LocalNodeIndex,
        ex: &mut dyn Executor,
        not_ready: &HashSet<LocalNodeIndex>,
        replay_paths: &ReplayPaths,
        shard: Option<usize>,
        state: &mut StateMap,
        reader_write_handles: &mut NodeMap<backlog::WriteHandle>,
        nodes: &DomainNodes,
        remapped_keys: &mut RemappedKeys,
        auxiliary_node_states: &mut AuxiliaryNodeStateMap,
    ) -> ReadySetResult<usize> {
        let mut bytes_freed = 0;

        let joined =
            Self::rows_joined_with_evicted_keys(node, index, keys, nodes, state, replay_paths)?;
        if !joined.is_empty() {
            assert_reachable!("eviction from a join input evicts the rows the join paired with it");
        }
        for (tag, keys) in joined {
            let path = &replay_paths[tag];
            let keys = keys.into_iter().collect::<Vec<_>>();
            bytes_freed += Self::walk_path(
                &path.path[..],
                &keys,
                tag,
                shard,
                nodes,
                reader_write_handles,
                ex,
                auxiliary_node_states,
            )?;
            // `walk_path` evicted the path's readers and sent the eviction on to later domains. A
            // partial state that ends the path in this domain is evicted here, then its dependents.
            let destination = path.last_segment();
            let Some(result) = state
                .get_mut(destination.node)
                .and_then(|s| s.evict_keys(tag, &keys))
            else {
                continue;
            };
            bytes_freed += result.bytes_freed;
            if result.bytes_freed > 0
                && let Some(index) = destination.partial_index.as_ref()
            {
                bytes_freed += Self::trigger_downstream_evictions(
                    index,
                    &keys,
                    destination.node,
                    ex,
                    not_ready,
                    replay_paths,
                    shard,
                    state,
                    reader_write_handles,
                    nodes,
                    remapped_keys,
                    auxiliary_node_states,
                )?;
            }
        }

        for (tag, path, keys) in
            replay_paths.downstream_dependent_paths(node, index, keys, remapped_keys)
        {
            // Call eviction hook on the source node
            bytes_freed += nodes[node].borrow_mut().process_eviction(
                node,
                &keys,
                tag,
                shard,
                reader_write_handles,
                ex,
                auxiliary_node_states,
            )?;

            bytes_freed += Self::walk_path(
                &path.path[..],
                &keys,
                tag,
                shard,
                nodes,
                reader_write_handles,
                ex,
                auxiliary_node_states,
            )?;
            match path.trigger {
                TriggerEndpoint::Local(_) => {
                    let replay_path = &replay_paths[tag];

                    let dest = replay_path.last_segment();

                    if nodes[dest.node].borrow().is_reader() {
                        // already evicted from in walk_path
                        continue;
                    }

                    if !state.contains_key(dest.node) {
                        if !not_ready.contains(&dest.node) {
                            debug!(
                                node = dest.node.id(),
                                "got eviction for ready but stateless node"
                            )
                        }
                        continue;
                    }

                    trace!(
                        local = %dest.node,
                        ?keys,
                        ?tag,
                        target = ?(replay_path.target_node(), &replay_path.target_index),
                        "Evicting keys"
                    );
                    if let Some(result) = state[dest.node].evict_keys(tag, &keys) {
                        bytes_freed += result.bytes_freed;
                        // we can only evict from partial replay paths, so we must have a
                        // partial key
                        // Only trigger downstream evictions if we actually evicted something.
                        if result.bytes_freed > 0 {
                            bytes_freed += Self::trigger_downstream_evictions(
                                dest.partial_index.as_ref().unwrap(),
                                &keys,
                                dest.node,
                                ex,
                                not_ready,
                                replay_paths,
                                shard,
                                state,
                                reader_write_handles,
                                nodes,
                                remapped_keys,
                                auxiliary_node_states,
                            )?;
                        }
                    }
                }
                TriggerEndpoint::Start(_) => {
                    if let Some(result) = state[path.source.unwrap()].evict_keys(tag, &keys) {
                        bytes_freed += result.bytes_freed;
                    }
                }
                _ => (),
            }
        }
        Ok(bytes_freed)
    }

    /// Finds the joins that look up `node` on `index`, directly or through stateless nodes they
    /// query through, and the rows of each join's other input that match `keys`. Returns those
    /// rows' keys in each replay path through the join that is keyed on the other input's columns.
    /// Those paths fill the rows' downstream entries.
    fn rows_joined_with_evicted_keys(
        node: LocalNodeIndex,
        index: &Index,
        keys: &[KeyComparison],
        nodes: &DomainNodes,
        state: &StateMap,
        replay_paths: &ReplayPaths,
    ) -> ReadySetResult<BTreeMap<Tag, HashSet<KeyComparison>>> {
        let mut reads = vec![];
        let mut inputs = vec![node];
        while let Some(input) = inputs.pop() {
            for &child in nodes[input].borrow().children() {
                if !state.contains_key(child) && nodes[child].borrow().can_query_through() {
                    inputs.push(child);
                } else {
                    reads.push((input, child));
                }
            }
        }
        let mut joined: BTreeMap<Tag, HashSet<KeyComparison>> = BTreeMap::new();
        for (input, child) in reads {
            let candidate = nodes[child].borrow();
            let Some(Join(join)) = candidate.as_internal() else {
                continue;
            };
            let (other, looked_up, columns) = if join.node_is_lhs(input) {
                (join.rhs(), join.on_left(), join.on_right())
            } else {
                (join.lhs(), join.on_right(), join.on_left())
            };
            if Self::columns_queried_through(input, &looked_up, node, nodes).as_ref()
                != Some(&index.columns)
            {
                continue;
            }
            let paths = replay_paths.paths_through(&candidate, other.as_global());
            if paths.is_empty() {
                continue;
            }
            for key in keys {
                // Skip range evictions, which a BTree reader sends upstream, because the other
                // input's weak index answers only point lookups.
                let KeyComparison::Equal(values) = key else {
                    continue;
                };
                let key = PointKey::from(values.iter().cloned());
                let rows =
                    match join.lookup(*other, &columns, &key, nodes, state, LookupMode::Weak)? {
                        IngredientLookupResult::Records(rows) => rows,
                        IngredientLookupResult::Miss => continue,
                    };
                for row in rows {
                    let row = row?;
                    for (tag, path_columns) in &paths {
                        let key = path_columns
                            .iter()
                            .map(|&c| row[c].clone())
                            .collect::<Vec<_>>();
                        let key = KeyComparison::try_from(key)
                            .map_err(|_| internal_err!("Replay path {tag:?} has an empty key"))?;
                        joined.entry(*tag).or_default().insert(key);
                    }
                }
            }
        }
        Ok(joined)
    }

    /// The columns of `ancestor` that a lookup of `columns` in `node` reads, when `node` queries
    /// through to `ancestor`.
    fn columns_queried_through(
        mut node: LocalNodeIndex,
        columns: &[usize],
        ancestor: LocalNodeIndex,
        nodes: &DomainNodes,
    ) -> Option<Vec<usize>> {
        let mut columns = columns.to_vec();
        while node != ancestor {
            let n = nodes[node].borrow();
            if !n.can_query_through() {
                return None;
            }
            let (&[parent], ColumnSource::ExactCopy(source)) =
                (n.parents(), n.column_source(&columns))
            else {
                return None;
            };
            (node, columns) = (parent, source.columns);
        }
        Some(columns)
    }

    #[allow(clippy::too_many_arguments)]
    fn walk_path(
        path: &[ReplayPathSegment],
        keys: &[KeyComparison],
        tag: Tag,
        shard: Option<usize>,
        nodes: &DomainNodes,
        reader_write_handles: &mut NodeMap<backlog::WriteHandle>,
        executor: &mut dyn Executor,
        auxiliary_node_states: &mut AuxiliaryNodeStateMap,
    ) -> ReadySetResult<usize> {
        let mut aux_bytes_freed = 0;
        let mut from = path[0].node;
        for segment in path {
            // partial_key must be Some for partial replay paths
            aux_bytes_freed += nodes[segment.node].borrow_mut().process_eviction(
                from,
                keys,
                tag,
                shard,
                reader_write_handles,
                executor,
                auxiliary_node_states,
            )?;
            from = segment.node;
        }
        Ok(aux_bytes_freed)
    }

    fn eviction_candidates(
        nodes: &DomainNodes,
        num_bytes: &mut usize,
        state: &StateMap,
        reader_write_handles: &NodeMap<backlog::WriteHandle>,
        auxiliary_node_states: &AuxiliaryNodeStateMap,
    ) -> Vec<(LocalNodeIndex, usize)> {
        let mut candidates: Vec<_> = nodes
            .values()
            .filter_map(|nd| {
                let n = &*nd.borrow();
                let local_index = n.local_addr();

                if let Some(wh) = reader_write_handles.get(local_index) {
                    if wh.is_partial() {
                        Some(wh.deep_size_of())
                    } else {
                        None
                    }
                } else {
                    // Auxiliary operator state rides along: evicting keys from the node's state
                    // releases the matching auxiliary entries, so it counts toward the node's
                    // evictable bytes.
                    state
                        .get(local_index)
                        .filter(|state| state.is_partial())
                        .map(|state| {
                            state.deep_size_of()
                                + auxiliary_node_states
                                    .get(local_index)
                                    .map_or(0, SizeOf::deep_size_of)
                        })
                }
                .map(|s| (local_index, s))
            })
            .filter(|&(_, s)| s > 0)
            .collect();

        // we want to spread the eviction across the nodes,
        // rather than emptying out one node completely.
        // -1* so we sort in descending order
        // TODO: be smarter than 3 here
        candidates.sort_unstable_by_key(|&(_, s)| -(s as i64));
        candidates.truncate(3);

        // don't evict from tiny things (< 10% of max)
        if let Some(too_small_i) = candidates
            .iter()
            .position(|&(_, s)| s < candidates[0].1 / 10)
        {
            // everything beyond this is smaller, so also too small
            candidates.truncate(too_small_i);
        }

        let mut n = candidates.len();
        // rev to start with the smallest of the n domains
        for (_, size) in candidates.iter_mut().rev() {
            // TODO: should this be evenly divided, or weighted by the size of the
            // domains?
            let share = (*num_bytes).div_ceil(n);
            // we're only willing to evict at most half the state in each node
            // unless this is the only node left to evict from
            *size = if n > 1 {
                cmp::min(*size / 2, share)
            } else {
                assert_eq!(share, *num_bytes);
                share
            };
            *num_bytes -= *size;
            trace!(bytes = *size, node = ?n, "chose to evict from node");
            n -= 1;
        }

        candidates
    }

    fn handle_eviction_bytes(
        &mut self,
        ex: &mut dyn Executor,
        node: Option<LocalNodeIndex>,
        mut num_bytes: usize,
    ) -> ReadySetResult<Option<Vec<DfValue>>> {
        let start = std::time::Instant::now();
        self.metrics.inc_eviction_requests();

        let mut total_freed = 0;
        let nodes = if let Some(node) = node {
            vec![(node, num_bytes)]
        } else {
            Self::eviction_candidates(
                &self.nodes,
                &mut num_bytes,
                &self.state,
                &self.reader_write_handles,
                &self.auxiliary_node_states,
            )
        };

        for (node, num_bytes) in nodes {
            let mut freed = 0;

            if self.nodes[node].borrow().is_dropped() {
                continue; // Node was dropped. Skip.
            } else if let Some(state) = self.reader_write_handles.get_mut(node) {
                let (bytes, mut keys) = state.evict_bytes(num_bytes);
                freed += bytes;
                state.publish();
                state.notify_readers_of_eviction()?;

                if let Some(addrs) = self.trigger_addresses.get(node)
                    && self.unquery_after_eviction
                {
                    Self::unquery(ex, addrs, node, state.index_columns(), &mut keys);
                }
            } else if let Some(EvictBytesResult {
                index,
                keys_evicted,
                bytes_freed,
                ..
            }) = self.state[node].evict_bytes(num_bytes)
            {
                let keys = keys_evicted
                    .into_iter()
                    .map(|k| {
                        KeyComparison::try_from(k).map_err(|_| internal_err!("Empty key evicted"))
                    })
                    .collect::<ReadySetResult<Vec<_>>>()?;

                freed += bytes_freed;
                if !keys.is_empty() {
                    let index = index.clone();
                    freed += Self::trigger_downstream_evictions(
                        &index,
                        &keys[..],
                        node,
                        ex,
                        &self.not_ready,
                        &self.replay_paths,
                        self.shard,
                        &mut self.state,
                        &mut self.reader_write_handles,
                        &self.nodes,
                        &mut self.remapped_keys,
                        &mut self.auxiliary_node_states,
                    )?;
                }
            } else {
                // This node was unable to evict any keys
                continue;
            }

            debug!(%freed, %node, "evicted from node");
            total_freed += freed;
        }

        self.metrics.rec_eviction_time(start.elapsed(), total_freed);
        Ok(None)
    }

    fn handle_eviction_keys(
        &mut self,
        ex: &mut dyn Executor,
        dst: LocalNodeIndex,
        tag: Tag,
        keys: Vec<KeyComparison>,
    ) -> ReadySetResult<Option<Vec<DfValue>>> {
        let (trigger, path) = if let Some(rp) = self.replay_paths.get(tag) {
            (&rp.trigger, &rp.path)
        } else {
            debug!(?tag, "got eviction for tag that has not yet been finalized");
            return Ok(None);
        };

        let i = path
            .iter()
            .position(|ps| ps.node == dst)
            .ok_or_else(|| ReadySetError::NoSuchNode(dst.id()))?;
        Self::walk_path(
            &path[i..],
            &keys,
            tag,
            self.shard,
            &self.nodes,
            &mut self.reader_write_handles,
            ex,
            &mut self.auxiliary_node_states,
        )?;

        match trigger {
            TriggerEndpoint::End { .. } | TriggerEndpoint::Local(..) => {
                // This path terminates inside the domain. Find the destination node, evict
                // from it, and then propagate the eviction further downstream.
                let destination = path.last().node;
                // We've already evicted from readers in walk_path
                if self.nodes[destination].borrow().is_reader() {
                    return Ok(None);
                }
                // No need to continue if node was dropped.
                if self.nodes[destination].borrow().is_dropped() {
                    return Ok(None);
                }

                let index = path.last().partial_index.clone().ok_or_else(|| {
                    internal_err!("Received eviction for non-partial replay path")
                })?;

                trace!(local = %destination, ?keys, ?tag, "Evicting keys");
                if self.state[destination].evict_keys(tag, &keys).is_some() {
                    Self::trigger_downstream_evictions(
                        &index,
                        &keys[..],
                        destination,
                        ex,
                        &self.not_ready,
                        &self.replay_paths,
                        self.shard,
                        &mut self.state,
                        &mut self.reader_write_handles,
                        &self.nodes,
                        &mut self.remapped_keys,
                        &mut self.auxiliary_node_states,
                    )?;
                }
            }
            TriggerEndpoint::None | TriggerEndpoint::Start(_) => {}
        }
        Ok(None)
    }

    fn handle_eviction_single_key(
        &mut self,
        ex: &mut dyn Executor,
        tag: Tag,
        key: Option<Vec<DfValue>>,
    ) -> ReadySetResult<Option<Vec<DfValue>>> {
        let (trigger, path) = if let Some(rp) = self.replay_paths.get(tag) {
            (&rp.trigger, &rp.path)
        } else {
            debug!(?tag, "got eviction for tag that has not yet been finalized");
            return Ok(None);
        };

        match trigger {
            TriggerEndpoint::End { .. } | TriggerEndpoint::Local(..) => {
                // This path terminates inside the domain. Find the destination node, evict
                // from it, and then propagate the eviction further downstream.
                let destination = path.last().node;

                // Check if node is dropped before doing any work
                let is_dropped = self.nodes[destination].borrow().is_dropped();

                let (freed, eviction) = if is_dropped {
                    // Node was dropped. Skip.
                    (0, None)
                } else if let Some(state) = self.reader_write_handles.get_mut(destination) {
                    let (bytes_freed, eviction) = match key {
                        Some(key) => {
                            let key_comparison = {
                                let key_comparison = KeyComparison::try_from(key.clone())?;
                                // We must pass a KeyComparison::Range to a BTreeMap reader
                                // or it will not update its intervals
                                match state.index_type() {
                                    IndexType::HashMap => key_comparison,
                                    IndexType::BTreeMap => key_comparison.into_range(),
                                }
                            };
                            let freed = state.mark_hole(&key_comparison)?;
                            // Don't return an evicted key if there was no eviction
                            (freed, if freed > 0 { Some(key) } else { None })
                        }
                        None => state.evict_random(),
                    };
                    state.publish();
                    state.notify_readers_of_eviction()?;
                    (bytes_freed, eviction)
                } else {
                    let eviction = match key {
                        Some(key) => {
                            // A BTree MemoryState will still update its intervals if passed
                            // a KeyComparison::Equal.
                            if let Some(EvictKeysResult { bytes_freed, index }) = self.state
                                [destination]
                                .evict_keys(tag, &[KeyComparison::try_from(key.clone())?])
                            {
                                if bytes_freed > 0 {
                                    Some((index, bytes_freed, key))
                                } else {
                                    None
                                }
                            } else {
                                None
                            }
                        }
                        None => {
                            if let Some(EvictRandomResult {
                                index,
                                key_evicted,
                                bytes_freed,
                            }) = {
                                let mut rng = rand::rng();
                                self.state[destination].evict_random(tag, &mut rng)
                            } {
                                Some((index, bytes_freed, key_evicted))
                            } else {
                                None
                            }
                        }
                    };
                    let Some((index, bytes_freed, key_evicted)) = eviction else {
                        return Ok(None);
                    };
                    let key = KeyComparison::try_from(key_evicted.clone())
                        .map_err(|_| internal_err!("Empty key evicted"))?;

                    let index = index.clone();
                    let freed = Self::trigger_downstream_evictions(
                        &index,
                        &[key],
                        destination,
                        ex,
                        &self.not_ready,
                        &self.replay_paths,
                        self.shard,
                        &mut self.state,
                        &mut self.reader_write_handles,
                        &self.nodes,
                        &mut self.remapped_keys,
                        &mut self.auxiliary_node_states,
                    )?;
                    (bytes_freed + freed, Some(key_evicted))
                };

                debug!(%freed, %destination, "evicted from node");
                Ok(eviction)
            }
            TriggerEndpoint::None | TriggerEndpoint::Start { .. } => {
                // Node not in domain.
                Ok(None)
            }
        }
    }

    /// Handles an [`Eviction`], triggering downstream evictions in this Domain or others as
    /// necessary.
    pub fn handle_eviction(
        &mut self,
        request: Eviction,
        ex: &mut dyn Executor,
        barrier: Option<BarrierCredit>,
    ) -> ReadySetResult<Option<Vec<DfValue>>> {
        let barrier = barrier.map(|c| Barrier::new(ex, c));

        let res = match request {
            Eviction::Bytes { node, num_bytes } => self.handle_eviction_bytes(ex, node, num_bytes),
            Eviction::Keys {
                link: Link { dst, .. },
                tag,
                keys,
            } => self.handle_eviction_keys(ex, dst, tag, keys),
            Eviction::SingleKey { tag, key } => self.handle_eviction_single_key(ex, tag, key),
        };

        barrier.map(|b| b.flush(ex));
        res
    }

    pub fn address(&self) -> DomainIndex {
        self.index()
    }

    /// Update this domain's [`PublishedState`] and the size metrics of its readers. This runs after
    /// each event, so it must not iterate over rows.
    pub fn publish_state(&self) {
        *self
            .published
            .replication_offsets
            .lock()
            .expect("poisoned mutex") = self.replication_offsets();

        let mut node_sizes = self.published.node_sizes.lock().expect("poisoned mutex");
        node_sizes.clear();
        let (mut partial, mut full) = (0, 0);
        for (node, wh) in self.reader_write_handles.iter() {
            let size = wh.update_size_metric();
            if wh.is_partial() {
                partial += size;
            } else {
                full += size;
            }
            let node_size = PublishedNodeSize::InMemory(NodeSize {
                key_count: KeyCount::ExactKeyCount(wh.len()),
                bytes: NodeMaterializedSize(size),
            });
            node_sizes.push((self.nodes[node].borrow().global_addr(), node_size));
        }
        for (node, state) in self.state.iter() {
            // Persistent state lives on disk, so it doesn't count toward memory.
            let memory = match state {
                MaterializedNodeState::Memory(ms) => ms.deep_size_of(),
                _ => 0,
            };
            // Auxiliary operator state is memory the materialized state does not cover, so it
            // counts with its node's state.
            let auxiliary_bytes = self
                .auxiliary_node_states
                .get(node)
                .map_or(0, SizeOf::deep_size_of);
            let size = memory + auxiliary_bytes;
            if state.is_partial() {
                partial += size;
            } else {
                full += size;
            }
            let node_size = match state {
                MaterializedNodeState::Persistent(ps) => PublishedNodeSize::Persistent {
                    reader: Arc::clone(ps.size_reader()),
                    auxiliary_bytes,
                },
                _ => PublishedNodeSize::InMemory(NodeSize {
                    key_count: state.key_count(),
                    bytes: NodeMaterializedSize(size),
                }),
            };
            node_sizes.push((self.nodes[node].borrow().global_addr(), node_size));
        }
        self.published.partial.store(partial, Ordering::Release);
        self.published.full.store(full, Ordering::Release);
    }

    pub fn estimated_base_tables_size(&self) -> usize {
        self.state
            .iter()
            .filter_map(|(ni, state)| {
                state.as_persistent().map(|s| {
                    let n = &*self.nodes.get(ni).unwrap().borrow();
                    let size = s.deep_size_of();

                    self.metrics.set_base_table_size(n.name(), size);

                    size
                })
            })
            .sum()
    }

    pub fn min_persisted_replication_offset(
        &self,
        catalog: Option<&SqlIdentifier>,
    ) -> ReadySetResult<BaseTableState<PersistencePoint>> {
        let mut cur_min = PersistencePoint::Persisted;

        for (idx, n) in self.nodes.iter() {
            let node = n.borrow();
            if node.is_base() && !node.is_dropped() && node.name().catalog.as_ref() == catalog {
                if let Some(state) = self.state.get(idx) {
                    match (&mut cur_min, state.persisted_up_to()?) {
                        (_, PersistencePoint::Persisted) => continue,
                        (PersistencePoint::Persisted, PersistencePoint::UpTo(offset)) => {
                            cur_min = PersistencePoint::UpTo(offset);
                        }
                        (PersistencePoint::UpTo(min), PersistencePoint::UpTo(offset)) => {
                            if offset.try_partial_cmp(min)?.is_lt() {
                                cur_min = PersistencePoint::UpTo(offset);
                            }
                        }
                    }
                } else {
                    return Ok(BaseTableState::Pending);
                }
            }
        }

        Ok(BaseTableState::Initialized(cur_min))
    }

    pub fn replication_offsets(&self) -> NodeMap<BaseTableState<Option<ReplicationOffset>>> {
        self.nodes
            .iter()
            .filter_map(|(idx, n)| {
                let node = n.borrow();
                if !node.is_base() || node.is_dropped() {
                    None
                } else {
                    Some((
                        idx,
                        self.state
                            .get(idx)
                            .map(|s| BaseTableState::Initialized(s.replication_offset().cloned()))
                            .unwrap_or(BaseTableState::Pending),
                    ))
                }
            })
            .collect()
    }

    /// If there is a pending timed purge, return the duration until it needs
    /// to happen
    pub fn next_poll_duration(&self) -> Option<time::Duration> {
        if !self.pending_publishes.is_empty() {
            return Some(time::Duration::ZERO);
        }
        // when do we need to be woken up again?
        let now = time::Instant::now();
        self.timed_purges.front().map(|tp| {
            if tp.time > now {
                tp.time - now
            } else {
                time::Duration::from_millis(0)
            }
        })
    }

    /// Handle a single message for this domain
    pub fn handle_packet(
        &mut self,
        packet: Packet,
        executor: &mut dyn Executor,
    ) -> ReadySetResult<()> {
        #[cfg(feature = "failure_injection")]
        if self.check_failpoint() {
            return Err(ReadySetError::Internal("failpoint".to_string()));
        }

        let span = info_span!(
            target: "readyset_dataflow::domain",
            "domain_handle_packet",
            op = ?packet,
        );
        let _time = time_scope(span, SLOW_LOOP_THRESHOLD);

        if self.wait_time.is_running() {
            self.wait_time.stop();
        }

        self.handle(packet, executor)?;
        // After we handle an external packet, the domain may have accumulated a bunch of packets to
        // itself we need to process them all next;
        while let Some(message) = self.delayed_for_self.pop_front() {
            trace!("handling local transmission");
            self.handle(message, executor)?;
        }

        if !self.wait_time.is_running() {
            self.wait_time.start();
        }

        Ok(())
    }

    /// Drain the pending-publish queue, calling publish on each reader node. This is scheduled
    /// after hole fills to drain writes that arrive between replay fills and the next upquery,
    /// keeping the `RequestReaderReplay` publish path fast.
    fn handle_pending_publishes(&mut self) -> ReadySetResult<()> {
        for node in self.pending_publishes.drain() {
            if let Some(wh) = self.reader_write_handles.get_mut(node) {
                wh.publish();
            }
        }
        Ok(())
    }

    /// Handle an expired timeout from `next_poll_duration`
    pub fn handle_timeout(&mut self) -> ReadySetResult<()> {
        if self.wait_time.is_running() {
            self.wait_time.stop();
        }

        if !self.pending_publishes.is_empty() {
            self.handle_pending_publishes()?;
        }

        if !self.timed_purges.is_empty() {
            self.handle_timed_purges()?;
        }

        if !self.wait_time.is_running() {
            self.wait_time.start();
        }

        Ok(())
    }

    /// Sets the [`MaterializedNodeState`] for the given node, and
    /// makes sure to:
    /// 1. Remove the node from the `not_ready` set.
    /// 2. Set the state for the node
    /// 3. Process any message that was meant for the node but couldn't be processed since the its
    ///    state was not ready yet.
    ///
    /// NOTE: If the node was removed while we were initializing its persistent state, then
    /// we make sure to just tear it down here.
    pub fn process_state_for_node(
        &mut self,
        local_idx: LocalNodeIndex,
        state: MaterializedNodeState,
    ) -> ReadySetResult<()> {
        if let Some(node) = self.nodes.get(local_idx) {
            if node.borrow().is_dropped() {
                warn!(
                    local = local_idx.id(),
                    "tried to set state for node, but node does not exist anymore"
                );
                state.tear_down()?;
                return Ok(());
            }
            if self.not_ready.remove(&local_idx) {
                trace!(local = local_idx.id(), "readying empty node");
            }
            assert!(self.state.insert(local_idx, state).is_none());
        } else {
            warn!(
                local = local_idx.id(),
                "tried to set state for non-existent node"
            );
        }

        Ok(())
    }

    pub fn channel() -> (DomainSender, DomainReceiver) {
        channel::domain_channel()
    }

    #[cfg(feature = "failure_injection")]
    fn check_failpoint(&self) -> bool {
        use fail::fail_point;

        fail_point!(
            failpoints::HANDLE_PACKET,
            |domain| if let Some(s) = domain {
                if let Ok(index) = s.parse() {
                    DomainIndex::new(index) == self.index
                } else {
                    false
                }
            } else {
                false
            }
        );
        false
    }
}

struct Barrier {
    credit: BarrierCredit,
}

impl Barrier {
    fn new(ex: &mut dyn Executor, credit: BarrierCredit) -> Self {
        ex.cork();
        Self { credit }
    }

    fn flush(self, ex: &mut dyn Executor) -> ReadySetResult<()> {
        let mut msgs = ex.uncork().into_iter();
        let n = msgs.len() as u128;

        let Some(each) = self.credit.credits.checked_div(n) else {
            debug!(
                "flushing barrier {:x} to worker, credits {:x}",
                self.credit.id, self.credit.credits
            );
            ex.barrier_credit(self.credit);
            return Ok(());
        };

        let extra = self.credit.credits % n;
        debug!(
            "flushing barrier {:x}, split {}, each {:x} + extra {:x}",
            self.credit.id, n, each, extra
        );
        invariant!(each > 0, "barrier split too many times");

        let (rep, msg) = msgs.next().unwrap(); // n > 0
        self.send(ex, rep, msg, each + extra);

        for (rep, msg) in msgs {
            self.send(ex, rep, msg, each)
        }

        Ok(())
    }

    fn send(&self, ex: &mut dyn Executor, rep: DomainIndex, mut msg: Packet, credits: u128) {
        let slot = match msg {
            Packet::Evict(ref mut e) => &mut e.barrier,
            Packet::RequestEvictionFromReader(ref mut e) => &mut e.barrier,
            Packet::RequestEviction(ref mut e) => &mut e.barrier,
            Packet::WriteBarrier(ref mut b) => &mut b.barrier,
            ref pkt => {
                warn!("unexpected packet type during eviction: {:?}", pkt);
                ex.barrier_credit(BarrierCredit {
                    id: self.credit.id,
                    credits,
                });
                ex.send(rep, msg);
                return;
            }
        };
        *slot = Some(BarrierCredit {
            id: self.credit.id,
            credits,
        });
        ex.send(rep, msg);
    }
}

/// Whether the range `key` is filled in the BTree index of `state` that `trigger` starts from.
fn range_key_filled(
    state: &MaterializedNodeState,
    trigger: &TriggerEndpoint,
    key: &KeyComparison,
) -> bool {
    let (
        KeyComparison::Range(range),
        TriggerEndpoint::Start(index) | TriggerEndpoint::Local(index),
    ) = (key, trigger)
    else {
        return false;
    };
    index.index_type == IndexType::BTreeMap
        && state
            .lookup_range(&index.columns, &RangeKey::from(range))
            .is_some()
}

#[cfg(test)]
mod test {
    use super::*;
    use crate::node::special::Egress;

    /// A domain that exits while its base table's state initializes, as at shutdown, leaves the
    /// state no reader. That ends the initialization without an error, which would abort the
    /// process.
    #[tokio::test]
    async fn base_table_state_outliving_its_domain_is_no_error() {
        let (sender, receiver) = tokio::sync::mpsc::channel(1);
        drop(receiver);
        let (table_status_tx, _table_status_rx) = tokio::sync::mpsc::unbounded_channel();
        initialize_state(
            LocalNodeIndex::make(0),
            HashSet::new(),
            "base_table_state_outliving_its_domain_is_no_error".to_owned(),
            None,
            Relation::from("t"),
            vec![],
            PersistenceParameters::default(),
            sender,
            table_status_tx,
        )
        .await
        .expect("a domain that has exited takes no state");
    }

    const BID: u128 = 666;
    const CREDITS: u128 = 0x40000000000000000000000000000000;

    const fn fake_addr() -> DomainIndex {
        DomainIndex::new(0)
    }

    const fn fake_packet() -> Packet {
        Packet::Evict(Evict {
            req: Eviction::Bytes {
                node: None,
                num_bytes: 0,
            },
            barrier: None,
        })
    }

    const fn fake_credit() -> BarrierCredit {
        BarrierCredit {
            id: BID,
            credits: CREDITS,
        }
    }

    #[test]
    fn barrier_credit_returned_when_no_downstream() {
        let mut out = Outboxes::new();
        let b = Barrier::new(&mut out, fake_credit());

        b.flush(&mut out).unwrap();

        let pkts = out.take_messages();
        assert_eq!(pkts.len(), 0);

        let credits = out.take_barrier_credits();
        assert_eq!(credits, vec![fake_credit()]);
    }

    fn barrier_test(send: fn(&mut dyn Executor)) {
        let mut out = Outboxes::new();
        let b = Barrier::new(&mut out, fake_credit());

        send(&mut out);
        b.flush(&mut out).unwrap();

        let mut total = 0;
        for pkt in out.take_messages().pop().unwrap().1 {
            if let Packet::Evict(e) = pkt {
                let c = e.barrier.expect("downstream packet must carry a credit");
                assert_eq!(c.id, BID);
                total += c.credits;
            }
        }

        for credit in out.take_barrier_credits() {
            assert_eq!(credit.id, BID);
            total += credit.credits;
        }

        assert_eq!(total, CREDITS);
    }

    #[test]
    fn barrier_total() {
        barrier_test(|out| {
            for _ in 0..3 {
                out.send(fake_addr(), fake_packet());
            }
        });
    }

    #[test]
    fn barrier_unexpected_packet() {
        barrier_test(|out| {
            for _ in 0..3 {
                out.send(fake_addr(), fake_packet());
            }
            out.send(fake_addr(), Packet::Spin);
        });
    }

    #[test]
    fn write_barrier_credit_is_split_among_egress_targets() {
        let targets = [(1, 3), (2, 4), (2, 5)]
            .map(|(domain, node)| (DomainIndex::new(domain), LocalNodeIndex::make(node)));
        let mut egress = Egress::default();
        for (i, (domain, node)) in targets.into_iter().enumerate() {
            egress.add_tx(EgressTx::new(NodeIndex::new(i), node, domain, 0));
        }

        let mut out = Outboxes::new();
        let b = Barrier::new(&mut out, fake_credit());
        egress.send_write_barrier(&mut out);
        b.flush(&mut out).unwrap();

        let mut reached = Vec::new();
        let mut total = 0;
        for (domain, pkts) in out.take_messages() {
            for pkt in pkts {
                let Packet::WriteBarrier(WriteBarrier { node, barrier }) = pkt else {
                    panic!("unexpected packet {pkt:?}");
                };
                let credit = barrier.expect("downstream packet must carry a credit");
                assert_eq!(credit.id, BID);
                total += credit.credits;
                reached.push((domain, node));
            }
        }
        reached.sort();

        assert_eq!(reached, targets);
        assert_eq!(total, CREDITS);
        assert_eq!(out.take_barrier_credits(), vec![]);
    }

    fn relation(schema: Option<&str>, name: &str) -> Relation {
        Relation::new(schema.map(Into::into), name.into())
    }

    fn relation_in(catalog: &str, schema: Option<&str>, name: &str) -> Relation {
        let mut table = relation(schema, name);
        table.catalog = Some(catalog.into());
        table
    }

    #[test]
    fn base_table_file_name_keeps_plain_names() {
        for table in [relation(Some("public"), "t"), relation(None, "t")] {
            assert_eq!(
                Some(base_table_file_name("my-prefix", &table, 1)),
                legacy_base_table_file_name("my-prefix", &table, 1),
            );
        }
        assert_eq!(
            base_table_file_name("my-prefix", &relation(Some("public"), "t"), 1),
            "my_prefix-public-t-1"
        );
    }

    #[test]
    fn base_table_file_name_escapes_separators() {
        assert_eq!(
            base_table_file_name("readyset", &relation(Some("a-b"), "c=d/e"), 0),
            "readyset-a=2Db-c=3Dd=2Fe-0"
        );
    }

    #[test]
    fn base_table_file_name_includes_catalog() {
        assert_eq!(
            base_table_file_name("readyset", &relation_in("db2", Some("public"), "t"), 0),
            "readyset-db2-public-t-0"
        );
        assert_eq!(
            base_table_file_name("readyset", &relation_in("my-db", Some("public"), "t"), 0),
            "readyset-my=2Ddb-public-t-0"
        );
        assert_eq!(
            legacy_base_table_file_name("readyset", &relation_in("db2", Some("public"), "t"), 0),
            None
        );
    }

    #[test]
    fn base_table_file_names_are_distinct() {
        let names = [
            relation(Some("a-b"), "c"),
            relation(Some("a"), "b-c"),
            relation(None, "a-b-c"),
            relation(Some("a"), "b=2Dc"),
            relation(Some("a-"), "b"),
            relation(Some("a"), "-b"),
            relation(Some("a"), "b"),
            relation_in("a", None, "b"),
            relation_in("a", Some(""), "b"),
            relation_in("a", Some("="), "b"),
            relation_in("a", Some("b"), "c"),
            relation_in("a-b", Some("c"), "d"),
        ]
        .map(|table| base_table_file_name("readyset", &table, 0));
        assert!(names.iter().all_unique(), "{names:?}");
    }

    /// A range key that another redo filled keeps its rows when it is filled again, so a
    /// straddled join emitting them again would double them. Such a key counts as filled; a
    /// point key, a partly filled range and a hash index do not.
    #[test]
    fn filled_range_key_is_filled() {
        let index = Index::btree_map(vec![0, 1]);
        let trigger = TriggerEndpoint::Local(index.clone());
        let mut state = MaterializedNodeState::Memory(MemoryState::default());
        state.add_index(index, Some(vec![Tag::new(1)]));
        let range = |lower: i32, upper: i32| {
            KeyComparison::from_range(
                &(vec1![1.into(), lower.into()]..=vec1![1.into(), upper.into()]),
            )
        };
        state.mark_filled(range(1, 5), Tag::new(1));
        assert!(range_key_filled(&state, &trigger, &range(1, 5)));
        assert!(range_key_filled(&state, &trigger, &range(2, 3)));
        assert!(!range_key_filled(&state, &trigger, &range(4, 9)));
        let point = KeyComparison::from(vec1![1.into(), 2.into()]);
        assert!(!range_key_filled(&state, &trigger, &point));
        let hash = TriggerEndpoint::Local(Index::hash_map(vec![0, 1]));
        assert!(!range_key_filled(&state, &hash, &range(1, 5)));
    }
}
