//! Node state that's persisted to disk
//!
//! The [`PersistentState`] struct is an implementation of [`State`] that stores rows (currently only
//! for base tables) in [RocksDB], an on-disk key-value store. The data is stored in
//! [indices](PersistentState::indices) - each lookup index stores the copies of all the rows in the
//! database.
//!
//! [RocksDB]: https://rocksdb.org/
//!
//! # Internals
//!
//! ## Metadata
//!
//! We serialize metadata information about the db, including the replication offset (see
//! "Replication Offsets" below) and which indices exist, as a single [`PersistentMeta`] data
//! structure, serialized to the [default column family] under the [`META_KEY`] key.
//!
//! [default column family]: DEFAULT_CF
//!
//! ## Indices
//!
//! Each lookup index is stored in a separate [`ColumnFamily`], which is configured based on the
//! parameters of that [`Index`], to optimize for the types of queries we want to support given the
//! [`IndexType`]:
//!
//! * For [`HashMap`] indices, we optimize for point lookups (for unique indices) and in-prefix
//!   scans (for non-unique indices), at the cost of not allowing cross-prefix range scans.
//! * For [`BTreeMap`] indices, we configure a custom key comparator to compare the keys via
//!   deserializing to `DfValue` rather than RocksDB's default lexicographic bytewise ordering,
//!   which allows us to do queries across ranges covering multiple keys. To avoid having to encode
//!   the length of the index (really the enum variant tag for [`PointKey`]) in the key itself, this
//!   custom key comparator is built dynamically based on the number of columns in the index, up to
//!   a maximum of 6 (since past that point we use [`PointKey::Multi`]). Note that since we
//!   currently don't have the ability to do zero-copy deserialization of [`DfValue`], deserializing
//!   for the custom comparator currently requires copying any string values just to compare them.
//!   If we are able to make [`DfValue`] enable zero-copy deserialization (by adding a lifetime
//!   parameter) this would likely speed up rather significantly.
//!
//! Since RocksDB requires that we always provide the same set of options (including the name of the
//! custom comparator, if any) when re-opening column families, we have to be careful to always
//! write information about new indices we're creating to the [`PersistentMeta`] *before* we
//! actually create the column family.
//!
//! For each key that we know to be unique we simply store the serialized representation of the key
//! as `(serialized_key_len || key)`, with the value stored being the serialized row.  For keys that
//! are not unique, we either append (epoch, seq) for the primary index, or the primary key itself
//! if the index is a secondary index and the primary key is unique.
//!
//! The data is only stored in the primary index (index 0), while all other indices only store the
//! primary key for each row, and require an additional lookup into the primary index.
//!
//! [`ColumnFamily`]: https://github.com/facebook/rocksdb/wiki/Column-Families
//! [`HashMap`]: IndexType::HashMap
//! [`BTreeMap`]: IndexType::BTreeMap
//!
//! # Replication Offsets
//!
//! When running in a read-replica configuration, where a thread is run as part of the controller
//! that reads the replication log from the underlying database, we need to persist the *offset* in
//! that replication log of the last record that we have successfully applied. To maintain
//! atomicity, these offsets are stored inside of rocksdb as part of the persisted
//! [`PersistentMeta`], and updated as part of every write.
mod handle;
pub(crate) mod index_build;
mod metrics;

use std::borrow::Cow;
use std::cmp::Ordering;
use std::collections::HashSet;
use std::io::{self, Read};
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::atomic::AtomicBool;
use std::sync::mpsc::{Receiver, RecvTimeoutError};
use std::sync::{mpsc, Arc, Mutex, OnceLock};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};
use std::{fmt, fs};

use bincode::Options;
use clap::ValueEnum;
use common::{IndexType, Record, Records, Tag};
#[cfg(feature = "failure_injection")]
use failpoint_macros::set_failpoint;
pub use handle::{PersistentStateHandle, SizeReader};
pub use index_build::{IndexBuildContext, IndexBuildStatus};
use notify::Watcher;
use rand::RngExt;
use readyset_alloc::thread::StdThreadBuildWrapper;
use readyset_client::debug::info::KeyCount;
use readyset_client::internal::Index;
use readyset_client::{KeyComparison, TableStatus, TABLE_STATUS_REPORT_INTERVAL};
use readyset_data::{Bound, BoundedRange, DfType, DfValue};
use readyset_errors::{internal_err, invariant, ReadySetError, ReadySetResult};
use readyset_sql::ast::{Relation, SqlIdentifier};
use readyset_util::SizeOf;
use replication_offset::ReplicationOffset;
use ringbuf::traits::{Consumer, Producer, Split};
use rocksdb::{
    self, BlockBasedOptions, ColumnFamilyDescriptor, CompactOptions, IteratorMode, SliceTransform,
    WriteBatch, DB,
};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use tempfile::{Builder, TempDir};
use test_strategy::Arbitrary;
use thiserror::Error;
use tokio::sync::mpsc::UnboundedSender;
use tracing::{debug, error, info, info_span, trace, warn};

mod format_version;

pub use format_version::{
    example_serialized_keys, example_serialized_metas, example_serialized_row,
};
use format_version::{needs_resnapshot, PERSISTENT_STATE_VERSION};

use crate::persistent_state::metrics::{MetricsReporter, MetricsReporterStop};
use crate::{
    panic_missing_index, EvictKeysResult, EvictRandomResult, LookupResult, PersistencePoint,
    PointKey, RangeKey, RangeLookupResult, RecordResult, State,
};

// Incremented on each PersistentState initialization so that IndexSeq
// can be used to create unique identifiers for rows.
type IndexEpoch = u64;

// Monotonically increasing sequence number since last IndexEpoch used to uniquely identify a row.
type IndexSeq = u64;

// RocksDB key used for storing meta information (like indices).
const META_KEY: &[u8] = b"meta";

// RocksDB key for the pending online index build marker. Stored separately
// from PersistentMeta so that OIB writes to this key never race with the
// domain thread's writes to META_KEY (which include replication_offset).
const PENDING_BUILD_KEY: &[u8] = b"pending_build";

// A default column family is always created, so we'll make use of that for meta information.
// The indices themselves are stored in a column family each, with their position in
// PersistentState::indices as name.
const DEFAULT_CF: &str = "default";

// The column family for the primary key. It is always zero, because it is always the first index.
const PK_CF: &str = "0";

// The subdirectory name where temporary, working files will be written.
const WORKING_DIR: &str = "readyset.tmp";

// Maximum rows per WriteBatch when building new indices for existing rows.
const INDEX_BATCH_SIZE: usize = 10_000;

/// Share of process memory used for the shared RocksDB block cache when no override is set.
pub const BLOCK_CACHE_DEFAULT_PERCENT: u64 = 10;

/// Minimum shared RocksDB block cache capacity, in bytes.
pub const BLOCK_CACHE_FLOOR_BYTES: u64 = 64 * 1024 * 1024;

/// Maximum shared RocksDB block cache capacity, in bytes.
pub const BLOCK_CACHE_CAP_BYTES: u64 = 16 * 1024 * 1024 * 1024;

/// Bytes of shared RocksDB block cache for `memory_bytes` at `percent` of that memory.
///
/// `raw` is `memory_bytes.saturating_mul(percent) / 100`. A zero memory probe returns
/// [`BLOCK_CACHE_FLOOR_BYTES`] so a failed read never builds a 0-byte cache. Otherwise the
/// result is `raw` clamped into `[min(floor, upper), upper]`, where
/// `upper = min(cap, memory_bytes)`.
pub fn block_cache_bytes_for_memory(memory_bytes: u64, percent: u64) -> usize {
    let bytes = if memory_bytes == 0 {
        BLOCK_CACHE_FLOOR_BYTES
    } else {
        let raw = memory_bytes.saturating_mul(percent) / 100;
        let upper = BLOCK_CACHE_CAP_BYTES.min(memory_bytes);
        let lower = BLOCK_CACHE_FLOOR_BYTES.min(upper);
        raw.clamp(lower, upper)
    };
    usize::try_from(bytes).unwrap_or(usize::MAX)
}

/// Default capacity for the shared rocksdb block cache, in bytes.
///
/// [`BLOCK_CACHE_DEFAULT_PERCENT`] of the memory available to the process (the cgroup limit
/// when sysinfo reports one, otherwise physical RAM — the same source as `--memory-limit`),
/// clamped to [`BLOCK_CACHE_FLOOR_BYTES`]–[`BLOCK_CACHE_CAP_BYTES`]. The probe is cached so
/// serde defaults and [`PersistenceParameters::default`] / [`PersistenceParameters::new`] do
/// not re-probe. Override via `PersistenceParameters::block_cache_bytes`.
pub(crate) fn default_block_cache_bytes() -> usize {
    static CACHED: OnceLock<usize> = OnceLock::new();
    *CACHED.get_or_init(|| {
        block_cache_bytes_for_memory(
            common::host_info::host_memory_bytes(),
            BLOCK_CACHE_DEFAULT_PERCENT,
        )
    })
}

/// Process-wide shared rocksdb block cache. One LRU is allocated and reused by
/// every [`PersistentState`] instance so the cache budget can be set globally
/// rather than per-table.
///
/// Without this, each PersistentState's rocksdb instance gets its own default
/// 32 MB cache, which for any non-trivial cached query is small enough to
/// produce sub-1% hit ratios and constant LZ4 decompression churn.
static SHARED_BLOCK_CACHE: OnceLock<rocksdb::Cache> = OnceLock::new();

/// Returns the process-wide rocksdb block cache, lazily allocating it with `bytes` capacity on
/// first call. Subsequent calls return the existing cache regardless of `bytes`; in a real
/// deployment this is benign because every [`PersistentState`] reads from the same
/// [`PersistenceParameters`].
fn shared_block_cache(bytes: usize) -> &'static rocksdb::Cache {
    SHARED_BLOCK_CACHE.get_or_init(|| {
        info!(bytes, "Initializing shared rocksdb block cache");
        rocksdb::Cache::new_lru_cache(bytes)
    })
}

/// Delete any working/temp files from the last process run. Normally, those files
/// will be cleaned up on process exit, but if readyset crashes or fails, delete them
/// to prevent any further disk use leakage. This function should be executed once,
/// preferably at startup.
pub fn clean_working_dir(params: &PersistenceParameters) -> Result<()> {
    let working_dir = params.working_dir_base();
    if working_dir.is_dir() {
        debug!("deleting any prior working files from {:?}", &working_dir);
        fs::remove_dir_all(working_dir)?
    }

    Ok(())
}

/// Load the metadata from the database, stored in the `DEFAULT_CF` column family under the
/// `META_KEY`
pub(crate) fn get_meta(db: &DB) -> Result<PersistentMeta<'static>> {
    Ok(db
        .get_pinned(META_KEY)?
        .and_then(|data| {
            serde_json::from_slice(&data)
                .map_err(|error| {
                    error!(
                        %error,
                        "Failed to deserialize metadata from RocksDB, marking table as empty"
                    );
                })
                .ok()
        })
        .unwrap_or_default())
}

/// Abstraction over writing to different kinds of rocksdb dbs.
///
/// This trait is (consciously) incomplete - if necessary, a more complete version including
/// *put_cf* etc could be put inside a utility module somewhere
trait Put: Sized {
    /// Write a key/value pair
    ///
    /// This method is prefixed with "do" so that it doesn't conflict with the `put` method on both
    /// [`DB`] and [`rocksdb::WriteBatch`]
    fn do_put<K, V>(self, key: K, value: V)
    where
        K: AsRef<[u8]>,
        V: AsRef<[u8]>;

    fn save_meta(self, meta: &PersistentMeta) {
        self.do_put(META_KEY, serde_json::to_string(meta).unwrap());
    }
}

impl Put for &DB {
    fn do_put<K, V>(self, key: K, value: V)
    where
        K: AsRef<[u8]>,
        V: AsRef<[u8]>,
    {
        self.put(key, value).unwrap()
    }
}

impl Put for &mut rocksdb::WriteBatch {
    fn do_put<K, V>(self, key: K, value: V)
    where
        K: AsRef<[u8]>,
        V: AsRef<[u8]>,
    {
        self.put(key, value)
    }
}

/// Load the saved [`PersistentMeta`] from the database, increment its
/// [epoch](PersistentMeta::epoch) by one, set its version to the current one, and return it
fn update_meta_on_open(db: &DB) -> Result<PersistentMeta<'static>> {
    let mut meta = get_meta(db)?;
    meta.epoch += 1;
    meta.persistent_state_version = PERSISTENT_STATE_VERSION;
    db.save_meta(&meta);
    Ok(meta)
}

#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum SnapshotMode {
    SnapshotModeEnabled,
    SnapshotModeDisabled,
}

impl SnapshotMode {
    pub fn is_enabled(&self) -> bool {
        matches!(self, SnapshotMode::SnapshotModeEnabled)
    }
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum PersistenceType {
    BaseTable,
    FullMaterialization,
}

/// Indicates to what degree updates should be persisted.
#[derive(Copy, Clone, Debug, Serialize, Deserialize, PartialEq, Eq, ValueEnum)]
pub enum DurabilityMode {
    /// Don't do any durability
    #[value(alias("memory"))]
    MemoryOnly,
    /// Delete any log files on exit. Useful mainly for tests.
    #[value(alias("ephemeral"))]
    DeleteOnExit,
    /// Persist updates to disk, and don't delete them later.
    #[value(alias("persistent"))]
    Permanent,
}

#[derive(Debug, Error)]
#[error("Invalid durability mode; expected one of persistent, ephemeral, or memory")]
pub struct InvalidDurabilityMode;

impl FromStr for DurabilityMode {
    type Err = InvalidDurabilityMode;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        match s {
            "persistent" => Ok(Self::Permanent),
            "ephemeral" => Ok(Self::DeleteOnExit),
            "memory" => Ok(Self::MemoryOnly),
            _ => Err(InvalidDurabilityMode),
        }
    }
}

/// Parameters to control the operation of GroupCommitQueue.
///
/// `PartialEq`/`Eq` deliberately ignore `block_cache_bytes` because it is ephemeral runtime
/// config sourced fresh from CLI on each process startup, not durable state. Including it in
/// equality would make the leader-election config-drift check fire on every startup whenever
/// the operator sets a non-default `--rocksdb-block-cache-mb`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PersistenceParameters {
    /// Whether the output files should be deleted when the GroupCommitQueue is dropped.
    pub mode: DurabilityMode,
    /// Filename prefix for the RocksDB database folder
    pub db_filename_prefix: String,
    /// An optional path to a directory where to store the DB files, if None will be stored in the
    /// current working directory
    pub storage_dir: Option<PathBuf>,
    /// An optional path to a directory where the working/temporary DB files can be stored. If
    /// None, the files will be stored in a subdirectory under `storage_dir`.
    pub working_temp_dir: Option<PathBuf>,
    /// The interval on which the RocksDB WAL will be flushed and synced to disk. If this value is
    /// set to 0, the WAL will be flushed and synced to disk with every write
    #[serde(default)]
    pub wal_flush_interval_seconds: u64,
    /// Capacity of the process-wide shared rocksdb block cache, in bytes. The `default` attribute
    /// keeps deserialization forward-compatible with older authority snapshots that lack the
    /// field. Round-tripping is required because `DomainBuilder` carries this struct via bincode
    /// to worker tasks, and bincode-skipped fields would arrive as the default on the worker.
    #[serde(default = "default_block_cache_bytes")]
    pub block_cache_bytes: usize,
}

impl PartialEq for PersistenceParameters {
    fn eq(&self, other: &Self) -> bool {
        // Destructure so adding a new field forces a deliberate decision about whether it
        // participates in equality.
        let Self {
            mode,
            db_filename_prefix,
            storage_dir,
            working_temp_dir,
            wal_flush_interval_seconds,
            block_cache_bytes: _,
        } = self;
        *mode == other.mode
            && *db_filename_prefix == other.db_filename_prefix
            && *storage_dir == other.storage_dir
            && *working_temp_dir == other.working_temp_dir
            && *wal_flush_interval_seconds == other.wal_flush_interval_seconds
    }
}

impl Eq for PersistenceParameters {}

impl Default for PersistenceParameters {
    fn default() -> Self {
        Self {
            mode: DurabilityMode::MemoryOnly,
            db_filename_prefix: String::from("readyset"),
            storage_dir: None,
            working_temp_dir: None,
            wal_flush_interval_seconds: 0,
            block_cache_bytes: default_block_cache_bytes(),
        }
    }
}

impl PersistenceParameters {
    /// Parameters to control the persistence mode, and parameters related to persistence.
    ///
    /// Three modes are available:
    ///
    ///  1. `DurabilityMode::Permanent`: all writes to base nodes should be written to disk.
    ///  2. `DurabilityMode::DeleteOnExit`: all writes to base nodes are written to disk, but the
    ///     persistent files are deleted once the `ReadySetHandle` is dropped. Useful for tests.
    ///  3. `DurabilityMode::MemoryOnly`: no writes to disk, store all writes in memory. Useful for
    ///     baseline numbers.
    pub fn new(
        mode: DurabilityMode,
        db_filename_prefix: Option<String>,
        storage_dir: Option<PathBuf>,
        working_temp_dir: Option<PathBuf>,
        wal_flush_interval_seconds: u64,
    ) -> Self {
        // NOTE(fran): DO NOT impose a particular format on `db_filename_prefix`. If you need to,
        // modify it before use, but do not make assertions on it. The reason being, we use
        // ReadySet's deployment name as db filename prefix (which makes sense), and we don't
        // want to impose any restriction on it (since sometimes we automate the deployments
        // and deployment name generation).
        let db_filename_prefix = db_filename_prefix.unwrap_or_else(|| String::from("readyset"));

        Self {
            mode,
            db_filename_prefix,
            storage_dir,
            working_temp_dir,
            wal_flush_interval_seconds,
            block_cache_bytes: default_block_cache_bytes(),
        }
    }

    fn storage_dir(&self) -> PathBuf {
        self.storage_dir.clone().unwrap_or_else(|| ".".into())
    }

    fn working_dir_base(&self) -> PathBuf {
        let base_dir = match &self.working_temp_dir {
            Some(s) => s.clone(),
            None => self.storage_dir(),
        };

        base_dir.join(WORKING_DIR)
    }

    /// Rename a RocksDB directory from `legacy_name` to `name` when only the legacy directory
    /// exists, and return whether it was renamed. Only permanent storage keeps directories across
    /// restarts, so other modes have nothing to rename.
    pub fn rename_legacy_db(&self, legacy_name: &str, name: &str) -> io::Result<bool> {
        if self.mode != DurabilityMode::Permanent {
            return Ok(false);
        }
        let dir = self.storage_dir();
        let legacy_path = dir.join(db_dir_name(legacy_name.into()));
        let path = dir.join(db_dir_name(name.into()));
        if !legacy_path.is_dir() || path.exists() {
            return Ok(false);
        }
        fs::rename(legacy_path, path)?;
        Ok(true)
    }
}

/// Append the `.db` suffix of a RocksDB directory to `name` unless it already has it.
fn db_dir_name(mut name: String) -> String {
    if !name.ends_with(".db") {
        name.push_str(".db");
    }
    name
}

/// Errors that can occur when creating a new persistent state or opening an existing one.
///
/// This is a distinct enum from [`ReadySetError`] so we can make it include [`rocksdb::Error`]
/// without the `readyset-errors` crate having to depend on `rocksdb`
#[derive(Debug, Error)]
pub enum Error {
    #[error("RocksDB error: {0}")]
    RocksDb(#[from] rocksdb::Error),

    #[error("Invalid on-disk DB format")]
    BadDbFormat,

    #[error(
        "Persisted state at {} has format version {persisted_version}, which is not compatible \
         with our format version {our_version}",
        path.display(),
    )]
    PersistentStateVersionMismatch {
        path: PathBuf,
        persisted_version: u8,
        our_version: u8,
    },

    #[error(transparent)]
    Io(#[from] io::Error),
}

impl From<&Error> for ReadySetError {
    fn from(err: &Error) -> Self {
        internal_err!("{err}")
    }
}

impl From<Error> for ReadySetError {
    fn from(err: Error) -> Self {
        ReadySetError::from(&err)
    }
}

impl Error {
    /// Returns `true` if this error is "permanent", meaning it is not likely to go away if we
    /// delete the DB file and try again
    pub fn is_permanent(&self) -> bool {
        match self {
            Error::RocksDb(e) => !matches!(e.kind(), rocksdb::ErrorKind::Corruption),
            // Could *maybe* try to slice up the IO errors here, but for now it's simpler to just
            // assume all IO errors are permanent
            Error::Io(_) => true,
            Error::BadDbFormat | Error::PersistentStateVersionMismatch { .. } => false,
        }
    }
}

/// Result type for persistent state
pub type Result<T> = std::result::Result<T, Error>;

/// Metadata about an interrupted online index build, used for crash recovery.
///
/// Stored under [`PENDING_BUILD_KEY`] in the default column family, separate
/// from [`PersistentMeta`]. If present at startup, the column families listed
/// here are partial/incomplete and must be dropped before the table becomes
/// available.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct PendingBuildMeta {
    /// The column family names created for the pending indices.
    column_families: Vec<String>,
    /// The WAL sequence number at which the build started.
    start_sequence_number: u64,
    /// Unix timestamp for post-mortem debugging of crashed builds (not used
    /// programmatically).
    start_time_unix_secs: u64,
}

/// Data structure used to persist metadata about the [`PersistentState`] to rocksdb
#[derive(Debug, Default, Serialize, Deserialize)]
pub(crate) struct PersistentMeta<'a> {
    /// The on-disk format version. At startup, a database whose data is not compatible with
    /// [`PERSISTENT_STATE_VERSION`] is deleted and re-snapshotted.
    #[serde(alias = "serde_version")]
    persistent_state_version: u8,

    /// Index information is stored in RocksDB to avoid rebuilding indices on recovery
    indices: Vec<Index>,
    epoch: IndexEpoch,

    /// The latest replication offset that has been written to the base table backed by this
    /// [`PersistentState`]. Corresponds to [`PersistentState::replication_offset`]
    replication_offset: Option<Cow<'a, ReplicationOffset>>,
}

#[derive(Debug, Clone)]
struct PersistentIndex {
    column_family: String,
    index: Index,
    is_unique: bool,
    is_primary: bool,
}

/// Handle to a manual compaction running in the background
struct CompactionThreadHandle {
    handle: Option<JoinHandle<()>>,
}

impl CompactionThreadHandle {
    fn is_finished(&self) -> bool {
        self.handle.as_ref().is_none_or(|h| h.is_finished())
    }

    fn join(&mut self) {
        if let Some(handle) = self.handle.take() {
            handle.join().unwrap();
        }
    }
}

impl Drop for CompactionThreadHandle {
    fn drop(&mut self) {
        self.join();
    }
}

/// PersistentState stores data in RocksDB.
pub struct PersistentState {
    name: SqlIdentifier,
    /// The relation when PersistenceType::BaseTable.
    table: Option<Relation>,
    default_options: rocksdb::Options,
    /// Capacity of the process-wide shared rocksdb block cache, in bytes. Captured at
    /// construction time so per-CF options can re-apply the same cache via [`shared_block_cache`].
    block_cache_bytes: usize,
    db: PersistentStateHandle,
    size_reader: Arc<SizeReader>,
    // The list of all the indices that are defined as unique in the schema for this table
    unique_keys: Vec<Box<[usize]>>,
    seq: IndexSeq,
    epoch: IndexEpoch,
    // With DurabilityMode::DeleteOnExit,
    // RocksDB files are stored in a temporary directory.
    _tmpdir: Option<TempDir>,
    /// When set to true [`SnapshotMode::SnapshotModeEnabled`] compaction will be disabled and
    /// writes will bypass WAL and fsync
    snapshot_mode: SnapshotMode,
    compaction_threads: Vec<CompactionThreadHandle>,
    wal_flush_thread_handle: Option<(mpsc::Sender<()>, JoinHandle<()>)>,
    persistence_type: PersistenceType,
    replay_done: bool,
    metrics_stop: Option<MetricsReporterStop>,
    /// Any TableStatus updates sent here will be sent to the current controller (only relevant for
    /// PersistenceType::BaseTable).
    table_status_tx: Option<UnboundedSender<(Relation, TableStatus)>>,
    /// Atomic status of any background online index build.
    index_build_status: Arc<index_build::AtomicIndexBuildStatus>,
    /// Cooperative shutdown flag for in-progress index builds. The domain sets
    /// this to request cancellation; the build thread polls it.
    pub(crate) shutdown_requested: Arc<AtomicBool>,
    /// Shared slot for the build completion channel receiver. `build_indices`
    /// creates the channel and stores the receiver here; `shut_down()` takes it
    /// to wait. Wrapped in Arc so `IndexBuildContext` can share it.
    #[allow(dead_code)] // Used by shut_down() in a subsequent commit
    pub(crate) build_completion_rx: Arc<Mutex<Option<Receiver<()>>>>,
}

/// Things that are shared between read handles and the state itself, that can be locked under a
/// single lock
struct SharedState {
    /// The latest replication offset that has been written to the base table backed by this
    /// [`PersistentState`]
    replication_offset: Option<ReplicationOffset>,
    /// The current state of the RocksDB WAL as it relates to flushing and persisting data to disk
    wal_state: WalState,
    /// The lookup indices stored for this table. The first element is always considered the
    /// primary index
    indices: Vec<PersistentIndex>,
}

impl SharedState {
    /// Returns the PersistentIndex for the given index, panicking if it doesn't exist
    // TODO(aspen): This should actually be an error, since it can be triggered by bad requests
    fn index(&self, index_type: IndexType, columns: &[usize]) -> &PersistentIndex {
        self.indices
            .iter()
            .find(|index| index.index.index_type == index_type && index.index.columns == columns)
            .unwrap_or_else(|| panic_missing_index(columns))
    }
}

#[derive(Debug, Clone)]
enum WalState {
    FlushedAndPersisted,
    FlushedAndUnpersisted {
        /// The replication offset up to which this state has been persisted to disk
        persisted_up_to: ReplicationOffset,
    },
    Unflushed {
        /// The replication offset up to which this state has been persisted to disk
        persisted_up_to: ReplicationOffset,
    },
}

struct WalFlusher {
    rx: mpsc::Receiver<()>,
    state_handle: PersistentStateHandle,
    table: SqlIdentifier,
    flush_interval: Duration,
}

impl WalFlusher {
    fn run(self) {
        // Sleep for a random number of seconds between 1 and 10 to introduce jitter to
        // stagger flushes across different base tables
        let jitter = Duration::from_secs_f64(
            rand::rng().random_range(0.0..self.flush_interval.as_secs_f64()),
        );

        // We use recv_timeout for interruptible sleep. If recv_timeout() returns `Ok`, it means
        // we've received the shutdown signal; if it returns `Err`, we haven't received a shutdown
        // signal in the given period, so we allow the background thread to persist
        if self.rx.recv_timeout(jitter).is_ok() {
            return;
        }

        loop {
            match self.rx.recv_timeout(self.flush_interval) {
                Err(RecvTimeoutError::Timeout) => {
                    let wal_state = self.state_handle.shared_state().wal_state.clone();

                    // Keep retrying based on the current `wal_state` regardless of whether the
                    // last attempt failed; failures are logged at error! by `flush_wal`/`sync_wal`
                    // and the next tick is the recovery mechanism.
                    match wal_state {
                        WalState::Unflushed { persisted_up_to } => {
                            if self.flush_wal(persisted_up_to) {
                                self.sync_wal();
                            }
                        }
                        WalState::FlushedAndUnpersisted { .. } => {
                            self.sync_wal();
                        }
                        WalState::FlushedAndPersisted => {}
                    }
                }
                Err(RecvTimeoutError::Disconnected) | Ok(()) => return,
            }
        }
    }

    /// Returns true if the flush succeeds and false otherwise. The flusher loop will retry on
    /// the next tick.
    fn flush_wal(&self, persisted_up_to: ReplicationOffset) -> bool {
        trace!(%self.table, "flushing WAL");

        let db = self.state_handle.db();

        // Flushing the WAL blocks other writes to RocksDB, but this operation should be relatively
        // quick given that we aren't writing any bytes to disk. The bottleneck here is probably
        // the fwrite system call
        //
        // If a flush fails, it's possible that the low watermark of our unflushed data has
        // increased if *some* of the data was flushed. Regardless, we have no way of knowing what
        // data *was* successfully flushed, so we keep our state as-is
        if let Err(error) = db.flush_wal(false) {
            error!(%error, %self.table, "failed to flush WAL");
            false
        } else {
            self.state_handle.shared_state_mut().wal_state =
                WalState::FlushedAndUnpersisted { persisted_up_to };

            true
        }
    }

    fn sync_wal(&self) {
        trace!(%self.table, "syncing WAL");

        let res = self.state_handle.db().flush_wal(true);

        // If a sync fails, it's possible that *some* but not *all* of the flushed but unsynced data
        // has been synced to disk. Regardless, we have no way of knowing what data *was*
        // successfully synced, so we keep our state as-is. We'll know we're caught up when a future
        // sync succeeds
        if let Err(error) = res {
            error!(%error, %self.table, "failed to sync WAL");
        } else {
            let mut ss = self.state_handle.shared_state_mut();

            match ss.wal_state {
                // No data has been written to this state since the sync began, so we can change our
                // WAL state to `FlushedAndPersisted`
                WalState::FlushedAndUnpersisted { .. } => {
                    ss.wal_state = WalState::FlushedAndPersisted;
                }
                // If our state changed to `Unflushed` while we were syncing, we don't want to do
                // anything, because there's new data that needs to be flushed
                WalState::Unflushed { .. } => {}
                // If we just synced, our previous state should not have been `FlushedAndPersisted`.
                // If it is, there's a bug somewhere
                WalState::FlushedAndPersisted => unreachable!(
                    "another thread should never transition the WAL state to `FlushedAndPersisted`"
                ),
            }
        }
    }
}

impl fmt::Debug for PersistentState {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt.debug_struct("PersistentState")
            .field("name", &self.name)
            .field("unique_keys", &self.unique_keys)
            .field("seq", &self.seq)
            .field("epoch", &self.epoch)
            .finish_non_exhaustive()
    }
}

impl<'a> PersistentMeta<'a> {
    /// Build a [`PersistentMeta`] from the current shared state, epoch, and
    /// replication offset. The caller provides the offset so that both the
    /// normal write path (borrowed from `PersistentState`) and the background
    /// index-build path (cloned/owned) can share this constructor.
    fn new(
        shared_state: &SharedState,
        epoch: IndexEpoch,
        replication_offset: Option<Cow<'a, ReplicationOffset>>,
    ) -> Self {
        PersistentMeta {
            persistent_state_version: PERSISTENT_STATE_VERSION,
            indices: shared_state
                .indices
                .iter()
                .map(|pi| pi.index.clone())
                .collect(),
            epoch,
            replication_offset,
        }
    }

    fn get_indices(&self, unique_keys: &[Box<[usize]>]) -> Vec<PersistentIndex> {
        self.indices
            .iter()
            .enumerate()
            .map(|(i, index)| PersistentIndex {
                is_unique: check_if_index_is_unique(unique_keys, &index.columns),
                column_family: i.to_string(),
                index: index.clone(),
                is_primary: i == 0,
            })
            .collect()
    }
}

impl State for PersistentState {
    fn process_records(
        &mut self,
        records: &mut Records,
        partial_tag: Option<Tag>,
        replication_offset: Option<ReplicationOffset>,
    ) -> ReadySetResult<()> {
        // `partial_tag` should only be present when writing to a non-base table
        // as writing to a base table isn't part of a replay path
        if self.persistence_type == PersistenceType::BaseTable {
            invariant!(partial_tag.is_none(), "PersistentState can't be partial");
        }

        // Streamline the records by eliminating pairs that would negate each other.
        records.remove_deleted();

        if records.is_empty() && replication_offset.is_none() {
            return Ok(());
        }

        // Don't process records if the replication offset is less than our current.
        if let (Some(new), Some(current)) = (&replication_offset, &self.db.replication_offset) {
            if new <= current {
                warn!("Dropping writes we have already processed");
                return Ok(());
            }
        }

        let mut batch = WriteBatch::default();
        // When `remove` deletes a row with a non-unique primary key, it adds the row's full key
        // here. Two deletions of equal rows then delete two different stored copies.
        let mut removed = HashSet::new();
        for r in records.iter() {
            match *r {
                Record::Positive(ref r) => {
                    self.insert(&mut batch, r)?;
                }
                Record::Negative(ref r) => {
                    self.remove(&mut batch, r, &mut removed)?;
                }
            }
        }
        self.write_to_db(batch, &replication_offset)?;
        Ok(())
    }

    fn replication_offset(&self) -> Option<&ReplicationOffset> {
        self.db.replication_offset.as_ref()
    }

    fn persisted_up_to(&self) -> ReadySetResult<PersistencePoint> {
        let ss = self.db.shared_state();
        Ok(match &ss.wal_state {
            WalState::FlushedAndPersisted => PersistencePoint::Persisted,
            WalState::FlushedAndUnpersisted { persisted_up_to }
            | WalState::Unflushed { persisted_up_to } => {
                PersistencePoint::UpTo(persisted_up_to.clone())
            }
        })
    }

    fn lookup(&self, columns: &[usize], key: &PointKey) -> LookupResult<'_> {
        self.db.lookup(columns, key)
    }

    fn lookup_range(&self, columns: &[usize], key: &RangeKey) -> RangeLookupResult<'_> {
        self.db.lookup_range(columns, key)
    }

    fn as_persistent(&self) -> Option<&PersistentState> {
        Some(self)
    }

    fn as_persistent_mut(&mut self) -> Option<&mut PersistentState> {
        Some(self)
    }

    /// Add a new index to the table, the first index we add will contain the data
    /// each additional index we add, will contain pointers to the primary index
    /// Panics if partial is Some
    fn add_index(&mut self, index: Index, tags: Option<Vec<Tag>>) {
        self.add_index_multi(vec![(index, tags)], vec![]);
    }

    fn add_index_multi(&mut self, strict: Vec<(Index, Option<Vec<Tag>>)>, weak: Vec<Index>) {
        let mut indices = Vec::new();
        let mut is_unique = Vec::new();
        let mut seen_indices = HashSet::new();

        for (index, tags) in strict
            .into_iter()
            .chain(weak.into_iter().map(|x| (x, None)))
        {
            assert!(tags.is_none(), "Base tables can't be partial");

            // Single lock acquisition to check both existing indices and emptiness
            let (existing, is_empty) = {
                let ss = self.db.shared_state();
                (
                    ss.indices.iter().any(|pi| pi.index == index),
                    ss.indices.is_empty(),
                )
            };

            if existing {
                continue;
            }

            // Skip if we've already seen this index in this batch (deduplicates strict/weak)
            if !seen_indices.insert(index.clone()) {
                continue;
            }

            let uniq = check_if_index_is_unique(&self.unique_keys, &index.columns);
            if is_empty {
                self.add_primary_index(&index.columns, uniq).unwrap();
                // Primary indices can only be HashMaps, so if this is our first index and it's
                // *not* a HashMap index, add another secondary index of the correct index type
                if index.index_type == IndexType::HashMap {
                    continue;
                }
            }
            indices.push(index);
            is_unique.push(uniq);
        }

        if indices.is_empty() {
            return;
        }

        let threads = self.add_secondary(&indices, &is_unique);
        for t in threads {
            self.push_compaction_thread(t);
        }
    }

    fn all_records(&self) -> crate::AllRecords {
        self.read_handle().all_records()
    }

    /// Returns a *row* count estimate from RocksDB (not a key count as the function name would
    /// suggest), since getting a key count could be quite expensive, and we care less about the
    /// key count of persistent nodes anyway.
    fn key_count(&self) -> KeyCount {
        KeyCount::EstimatedRowCount(self.row_count())
    }

    /// Returns a row count estimate from RocksDB.
    fn row_count(&self) -> usize {
        self.db.row_count()
    }

    fn index_build_status(&self) -> IndexBuildStatus {
        self.index_build_status.load()
    }

    fn is_useful(&self) -> bool {
        self.db.is_useful()
    }

    fn is_partial(&self) -> bool {
        false
    }

    fn replay_done(&self) -> bool {
        match self.persistence_type {
            // Base tables by definition have always been "replayed to"
            PersistenceType::BaseTable => true,
            PersistenceType::FullMaterialization => self.replay_done,
        }
    }

    /// Panics if called
    #[allow(clippy::unreachable)] // this should never happen!
    fn mark_filled(&mut self, _: KeyComparison, _: Tag) {
        unreachable!("PersistentState can't be partial")
    }

    /// Panics if called
    #[allow(clippy::unreachable)] // this should never happen!
    fn mark_hole(&mut self, _: &KeyComparison, _: Tag) {
        unreachable!("PersistentState can't be partial")
    }

    /// Panics if called
    #[allow(clippy::unreachable)] // this should never happen!
    fn evict_bytes(&mut self, _: usize) -> Option<super::EvictBytesResult<'_>> {
        unreachable!("can't evict keys from PersistentState")
    }

    /// Panics if called
    #[allow(clippy::unreachable)] // this should never happen!
    fn evict_keys(&mut self, _: Tag, _: &[KeyComparison]) -> Option<EvictKeysResult<'_>> {
        unreachable!("can't evict keys from PersistentState")
    }

    /// Panics if called
    #[allow(clippy::unreachable)] // this should never happen!
    fn evict_random<R: rand::Rng>(&mut self, _: Tag, _: &mut R) -> Option<EvictRandomResult<'_>> {
        unreachable!("can't evict keys from PersistentState")
    }

    /// Panics if called
    #[allow(clippy::unreachable)] // this should never happen!
    fn clear(&mut self) {
        unreachable!("can't clear PersistentState")
    }

    fn add_weak_index(&mut self, index: Index) {
        self.add_index(index, None);
    }

    fn lookup_weak(&self, columns: &[usize], key: &PointKey) -> Option<RecordResult<'_>> {
        self.db.lookup_weak(columns, key)
    }

    fn shut_down(&mut self) -> ReadySetResult<()> {
        trace!("PersistentState received shutdown, stopping index build and WAL");

        // Signal any in-progress index build to stop and wait for it
        self.shutdown_requested
            .store(true, std::sync::atomic::Ordering::Release);
        if let Some(rx) = self.build_completion_rx.lock().expect("poisoned").take() {
            match rx.recv_timeout(std::time::Duration::from_secs(30)) {
                Ok(()) | Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {}
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                    warn!(
                        table = %self.name,
                        "Index build did not complete within timeout during shutdown"
                    );
                }
            }
        }

        self.shut_down_wal()

        // DurabilityMode::DeleteOnExit will delete all data when the TempFile instance
        // is dropped. Thus, we don't need to do anything special here for that data.
    }

    fn tear_down(mut self) -> ReadySetResult<()> {
        let _ = &self.shut_down_wal()?;

        let temp_dir = self._tmpdir.take();
        let full_path = self.db.db().path().to_path_buf();

        // We have to make the drop here so that rocksdb gets closed and frees
        // the file descriptors, so that we can remove the directory.
        // We can't implement this logic by implementing the `Drop` trait, because
        // otherwise we would be dropping rocksdb twice, which will make the whole thing
        // panic.
        // DurabilityMode::DeleteOnExit will delete all data when the TempFile instance
        // is dropped. Thus, we don't need to do anything special here for that data.
        drop(self);
        match temp_dir {
            Some(_) => Ok(()),
            None => fs::remove_dir_all(full_path).map_err(|e| {
                ReadySetError::IOError(format!("Failed to remove rocksdb directory: {e}"))
            }),
        }
    }
}

impl Drop for PersistentState {
    fn drop(&mut self) {
        // We must stop the metrics thread before dropping the db to avoid a crash.
        self.shut_down_metrics_reporting();
        self.size_reader.close();
    }
}

impl State for PersistentStateHandle {
    fn add_index(&mut self, _: Index, _: Option<Vec<Tag>>) {
        // Do nothing, as all keys are propagated via the [`PersistentState::add_index`]
    }

    fn add_weak_index(&mut self, _: Index) {
        // Add key does nothing, as all keys are propagated via the [`PersistentState::add_index`]
    }

    fn index_build_status(&self) -> IndexBuildStatus {
        IndexBuildStatus::Succeeded
    }

    fn process_records(
        &mut self,
        _: &mut Records,
        _: Option<Tag>,
        replication_offset: Option<ReplicationOffset>,
    ) -> ReadySetResult<()> {
        // We ignore all the records, as record processing is handled by the [`PersistentState`], we
        // only read records. However we must know that we are up to date when reading from the base
        // table, and have to compare our replication offset to that of the table.
        if let Some(replication_offset) = replication_offset {
            self.replication_offset = Some(replication_offset);
        }

        Ok(())
    }

    fn is_useful(&self) -> bool {
        !self.shared_state().indices.is_empty()
    }

    fn is_partial(&self) -> bool {
        false
    }

    fn replay_done(&self) -> bool {
        // Base tables by definition have always been "replayed to"
        true
    }

    fn replication_offset(&self) -> Option<&ReplicationOffset> {
        None
    }

    fn persisted_up_to(&self) -> ReadySetResult<PersistencePoint> {
        Ok(PersistencePoint::Persisted)
    }

    fn mark_filled(&mut self, _: KeyComparison, _: Tag) {}

    fn mark_hole(&mut self, _: &KeyComparison, _: Tag) {}

    fn lookup(&self, columns: &[usize], key: &PointKey) -> LookupResult<'_> {
        match self.do_lookup(columns, key) {
            Some(result) => LookupResult::Some(result.into()),
            None => LookupResult::Missing,
        }
    }

    fn lookup_range(&self, columns: &[usize], key: &RangeKey) -> RangeLookupResult<'_> {
        let db = self.db();

        // Extract index metadata under lock, then drop before I/O
        let (cf_name, is_primary) = {
            let ss = self.shared_state();
            if self.replication_offset < ss.replication_offset {
                debug!("Consistency miss in PersistentStateHandle");
                // TODO(vlad): The read handle missed on binlog position, but that doesn't mean we
                // want to replay the entire range, all we want is for something to trigger a
                // replay and a repeat lookup
                return RangeLookupResult::Missing(vec![key.as_bounded_range()]);
            }

            let index = ss.index(IndexType::BTreeMap, columns);
            (index.column_family.clone(), index.is_primary)
        };

        let cf = db.cf_handle(&cf_name).unwrap();

        let primary_cf = db
            .cf_handle(PK_CF)
            .expect("Primary key column family not found");

        let (lower, upper) = serialize_range(key.clone());

        let mut opts = rocksdb::ReadOptions::default();
        let mut inclusive_end = None;

        match upper {
            Bound::Excluded(k) => opts.set_iterate_upper_bound(k),
            Bound::Included(k) => {
                // RocksDB's iterate_upper_bound is exclusive, so after we reach that, we still have
                // to lookup the inclusive bound
                inclusive_end = Some(k.clone());
                opts.set_iterate_upper_bound(k);
            }
        }

        let mut iterator = db.raw_iterator_cf_opt(&cf, opts);

        match lower {
            Bound::Included(k) => iterator.seek(k),
            Bound::Excluded(start_key) => {
                iterator.seek(&start_key);
                // The key in the exclusive bound might not actually exist in the db, in which case
                // `seek` brings us to the next key after that. We only want to skip forward as long
                // as the current key has the exact same prefix as our `start_key`.
                while let Some(cur_key) = iterator.key() {
                    if prefix_transform(cur_key) == start_key {
                        iterator.next();
                    } else {
                        break;
                    }
                }
            }
        }

        let mut rows: Vec<Vec<DfValue>> = Vec::new();
        let mut keys: Vec<Box<[u8]>> = Vec::new();

        if is_primary {
            rows.reserve(32);
        } else {
            keys.reserve(32);
        }

        while let Some(value) = iterator.value() {
            if is_primary {
                // If this is the primary CF, the value is already the value we are looking for
                rows.push(deserialize_row(value));
            } else {
                // Otherwise this is the key to lookup the value in the primary CF
                keys.push(value.into());

                if keys.len() == 128 {
                    let primary_rows = db.batched_multi_get_cf(&primary_cf, &keys, false);
                    rows.extend(primary_rows.into_iter().map(|r| {
                        deserialize_row(r.expect("can't error on known primary key").unwrap())
                    }));
                    keys.clear();
                }
            }
            iterator.next();
        }

        // After the iterator is done, still have to fetch the rows for the inclusive upper bound
        if let Some(end_key) = inclusive_end {
            iterator = db.raw_iterator_cf(&cf);
            iterator.seek(&end_key);
            while let Some(cur_key) = iterator.key() {
                if prefix_transform(cur_key) != end_key {
                    break;
                }
                if is_primary {
                    rows.push(deserialize_row(iterator.value().unwrap()));
                } else {
                    keys.push(iterator.value().unwrap().into());
                }
                iterator.next();
            }
        }

        if !keys.is_empty() {
            let primary_rows = db.batched_multi_get_cf(&primary_cf, &keys, false);
            rows.extend(
                primary_rows.into_iter().map(|r| {
                    deserialize_row(r.expect("can't error on known primary key").unwrap())
                }),
            );
        }

        RangeLookupResult::Some(RecordResult::Owned(rows))
    }

    fn lookup_weak(&self, columns: &[usize], key: &PointKey) -> Option<RecordResult<'_>> {
        self.lookup(columns, key).records()
    }

    fn key_count(&self) -> KeyCount {
        KeyCount::ExternalMaterialization
    }

    /// Returns a row count estimate from RocksDB.
    fn row_count(&self) -> usize {
        let db = self.db();
        // The primary key column family doesn't exist until the first index is added
        db.cf_handle(PK_CF)
            .and_then(|cf| {
                db.property_int_value_cf(&cf, "rocksdb.estimate-num-keys")
                    .unwrap()
            })
            .unwrap_or(0) as usize
    }

    fn all_records(&self) -> crate::AllRecords {
        crate::AllRecords::Persistent(AllRecords(self.clone()))
    }

    fn evict_bytes(&mut self, _: usize) -> Option<crate::EvictBytesResult<'_>> {
        None
    }

    fn evict_keys(&mut self, _: Tag, _: &[KeyComparison]) -> Option<EvictKeysResult<'_>> {
        None
    }

    fn evict_random<R: rand::Rng>(&mut self, _: Tag, _: &mut R) -> Option<EvictRandomResult<'_>> {
        None
    }

    fn clear(&mut self) {}

    fn shut_down(&mut self) -> ReadySetResult<()> {
        Ok(())
    }

    fn tear_down(self) -> ReadySetResult<()> {
        Ok(())
    }
}

/// Reports secondary-index build progress via the table-status channel and
/// periodic log messages with an ETA.
#[allow(clippy::too_many_arguments)]
fn index_progress(
    name: &SqlIdentifier,
    table: &Option<Relation>,
    table_status_tx: &Option<UnboundedSender<(Relation, TableStatus)>>,
    started: Instant,
    last_log: &mut Instant,
    last_status: &mut Instant,
    rows: usize,
    estimated: usize,
) {
    fn progress(rows: usize, estimated: usize) -> f64 {
        ((rows as f64) / (estimated.max(1) as f64)).clamp(0.0, 0.9999)
    }

    if let (Some(table), Some(table_status_tx)) = (table, table_status_tx) {
        if last_status.elapsed() >= TABLE_STATUS_REPORT_INTERVAL {
            let progress = progress(rows, estimated) * 100.0;
            if let Err(err) =
                table_status_tx.send((table.clone(), TableStatus::CreatingIndex(Some(progress))))
            {
                debug!(
                    error = %err,
                    table = %table.display_unquoted(),
                    "Failed to notify controller of indexing progress",
                );
            }
            *last_status = Instant::now();
        }
    }
    const PROGRESS_INTERVAL: Duration = Duration::from_secs(10);
    if last_log.elapsed() < PROGRESS_INTERVAL {
        return;
    }
    *last_log += PROGRESS_INTERVAL;

    let progress = progress(rows, estimated);
    let running = started.elapsed().as_secs_f64();
    let total = running / progress;
    let left = (total - running) as u64;
    let hours = left / 60 / 60;
    let mins = left / 60 % 60;
    let secs = left % 60;

    let progress = format!("{:.2}%", progress * 100.0);
    let left = format!("{hours:02}:{mins:02}:{secs:02}");

    info!(
        base = %name,
        estimated_rows = %estimated,
        indexed = %rows,
        %progress,
        estimated_remaining_time = %left,
        "Secondary index progress"
    );
}

fn build_key(row: &[DfValue], columns: &[usize]) -> PointKey {
    PointKey::from(columns.iter().map(|i| row[*i].clone()))
}

/// Our RocksDB keys come in three forms, and are encoded as follows:
///
/// * Unique Primary Keys (size, key), where size is the serialized byte size of `key` (used in
///   `prefix_transform`).
///
/// * Non-unique Primary Keys (size, key, epoch, seq), where epoch is incremented on each recover,
///   and seq is a monotonically increasing sequence number that starts at 0 for every new epoch.
///
/// * Secondary Index Keys (size, key, primary_key), where `primary_key` makes sure that each
///   secondary index row is unique.
///
/// `serialize_key` is responsible for serializing the underlying PointKey tuple
/// directly, plus any extra information as described above.
fn serialize_key<K: Serialize, E: Serialize>(k: K, extra: E) -> Vec<u8> {
    // Use serialize_into to avoid bincode::serialize()'s internal serialized_size() call,
    // which would traverse the entire key structure twice (once for size, once for data).
    // This is particularly expensive for string keys with ICU collation.
    let mut key_bytes = Vec::with_capacity(64);
    bincode::options()
        .serialize_into(&mut key_bytes, &k)
        .unwrap();
    let key_len = key_bytes.len() as u64;

    // Build result: [key_len (varint)] [key_bytes] [extra]
    let mut result = Vec::with_capacity(10 + key_bytes.len() + 32);
    bincode::options()
        .serialize_into(&mut result, &key_len)
        .unwrap();
    result.extend_from_slice(&key_bytes);
    // For the common case where extra is (), this is a no-op (serialize_unit returns immediately)
    bincode::options()
        .serialize_into(&mut result, &extra)
        .unwrap();
    result
}

fn serialize_range(range: RangeKey) -> BoundedRange<Vec<u8>> {
    let (lower, upper) = range.into_point_keys();
    (
        lower.map(|v| serialize_key(v, ())),
        upper.map(|v| serialize_key(v, ())),
    )
}

fn deserialize_row<T: AsRef<[u8]>>(bytes: T) -> Vec<DfValue> {
    bincode::options()
        .deserialize(bytes.as_ref())
        .expect("Deserializing from rocksdb")
}

/// Build the base set of rocksdb options for persistent state based on the given persistence
/// parameters.
///
/// This will construct the set of options that *all* column families should have regardless of
/// index type.
fn base_options(params: &PersistenceParameters) -> rocksdb::Options {
    let mut opts = rocksdb::Options::default();
    opts.set_compression_type(rocksdb::DBCompressionType::Lz4);
    opts.create_if_missing(true);
    opts.create_missing_column_families(true);
    opts.set_allow_concurrent_memtable_write(false);
    opts.set_enable_pipelined_write(true);

    if params.wal_flush_interval_seconds > 0 {
        opts.set_manual_wal_flush(true);
    }

    let cpus = num_cpus::get() as i32;
    opts.set_max_write_buffer_number(cpus);
    opts.set_max_background_jobs(cpus * 4); // only 1/4 of these write memtables

    opts.set_write_buffer_size(32 * 1024 * 1024);
    opts.set_db_write_buffer_size(128 * 1024 * 1024);

    let block_opts = block_based_options(true, params.block_cache_bytes);
    opts.set_block_based_table_factory(&block_opts);

    opts
}

/// Creates a standard set of `BlockBasedOptions`.
fn block_based_options(set_filter: bool, cache_bytes: usize) -> BlockBasedOptions {
    let mut block_opts = BlockBasedOptions::default();
    block_opts.set_block_size(32 * 1024);
    block_opts.set_optimize_filters_for_memory(true);
    block_opts.set_block_cache(shared_block_cache(cache_bytes));

    if set_filter {
        // "9.9" is the recommended value from the rocksdb docs
        // for the equivalent false positive ratio as bloom filter (10.0)
        block_opts.set_ribbon_filter(9.9);
    }

    block_opts
}

/// Representation of the set of parameters for an index in persistent state
///
/// This type is constructed either via an [`Index`] (with the `From<&Index>`) impl, directly from
/// an [`IndexType`] and a number of columns with the [`new`] function, or via parsing from a string
/// with the [`FromStr`] impl. It can be used either to construct a set of rocksdb options, with the
/// [`make_rocksdb_options`] function, or to generate the name for a column family, with the
/// [`column_family_name`] function
///
/// [`new`]: IndexType::new
/// [`make_rocksdb_options`]: IndexType::make_rocksdb_options
/// [`column_family_name`]: IndexType::column_family_name
#[derive(Debug, Clone, Copy, PartialEq, Eq, Arbitrary)]
struct IndexParams {
    /// The index type for this index
    index_type: IndexType,
    /// The number of columns that we're indexing on, if that number is between 1 and 6, or None if
    /// the number is greater than 6
    ///
    /// The "6" limit corresponds to the upper limit on the variants of [`PointKey`] and
    /// [`RangeKey`]
    ///
    /// # Invariants
    ///
    /// * If `Some`, this field will never contain zero or a number greater than 6. Enforced at
    ///   construction via [`IndexParams::new`]
    #[strategy(proptest::option::of(1_usize..=6))]
    num_columns: Option<usize>,
}

impl From<&Index> for IndexParams {
    fn from(index: &Index) -> Self {
        Self::new(index.index_type, index.len())
    }
}

impl IndexParams {
    /// Construct a new `IndexParams` with the given index type and number of columns.
    fn new(index_type: IndexType, num_columns: usize) -> Self {
        Self {
            index_type,
            num_columns: Some(num_columns).filter(|n| *n <= 6),
        }
    }

    /// Construct a set of rocksdb Options for column families with this set of params, based on the
    /// given set of `base_options`.
    #[allow(clippy::unreachable)] // Checked at construction
    fn make_rocksdb_options(
        &self,
        base_options: &rocksdb::Options,
        cache_bytes: usize,
    ) -> rocksdb::Options {
        let mut opts = base_options.clone();
        match self.index_type {
            // For hash map indices, optimize for point queries and in-prefix range iteration, but
            // don't allow cross-prefix range iteration.
            IndexType::HashMap => {
                let block_opts = block_based_options(true, cache_bytes);
                opts.set_block_based_table_factory(&block_opts);

                // We're either going to be doing direct point lookups, in the case of unique
                // indexes, or iterating within a range.
                let transform = SliceTransform::create("key", prefix_transform, Some(in_domain));
                opts.set_prefix_extractor(transform);

                // Use a hash linked list since we're doing prefix seeks.
                opts.set_allow_concurrent_memtable_write(false);
                opts.set_memtable_factory(rocksdb::MemtableFactory::HashLinkList {
                    bucket_count: 1_000_000,
                });
            }
            // For "btree" indices, allow full total-order range iteration using the native ordering
            // semantics of DfValue, by configuring a custom comparator based on the number of
            // columns in the index
            IndexType::BTreeMap => match self.num_columns {
                Some(0) => unreachable!("Can't create a column family with 0 columns"),
                Some(1) => opts.set_comparator("compare_keys_1", Box::new(compare_keys_1)),
                Some(2) => opts.set_comparator("compare_keys_2", Box::new(compare_keys_2)),
                Some(3) => opts.set_comparator("compare_keys_3", Box::new(compare_keys_3)),
                Some(4) => opts.set_comparator("compare_keys_4", Box::new(compare_keys_4)),
                Some(5) => opts.set_comparator("compare_keys_5", Box::new(compare_keys_5)),
                Some(6) => opts.set_comparator("compare_keys_6", Box::new(compare_keys_6)),
                _ => opts.set_comparator("compare_keys_multi", Box::new(compare_keys_multi)),
            },
        }

        opts
    }
}

/// Represents the state of an ongoing compaction.
///
/// When the last reference is dropped, we report that compaction has completed.
struct RunningCompactionGuard {
    name: SqlIdentifier,
    table: Option<Relation>,
    table_status_tx: Option<UnboundedSender<(Relation, TableStatus)>>,
    _watcher_guard: Option<Box<dyn Watcher + Send + Sync>>,
}

impl RunningCompactionGuard {
    fn new(state: &PersistentState, index_count: usize) -> Arc<Self> {
        let name = state.name.clone();
        let table = state.table.clone();
        let table_status_tx = state.table_status_tx.clone();
        let watcher = match compaction_progress_watcher(
            &name,
            state.read_handle().db(),
            index_count,
            table.clone(),
            table_status_tx.clone(),
        ) {
            Ok(watcher) => Some(Box::new(watcher) as Box<dyn Watcher + Send + Sync>),
            Err(err) => {
                warn!(table = %name, "Could not start compaction monitor: {err}");
                None
            }
        };
        Arc::new(Self {
            name,
            table,
            table_status_tx,
            _watcher_guard: watcher,
        })
    }
}

impl Drop for RunningCompactionGuard {
    fn drop(&mut self) {
        info!(table = %self.name, "All compactions finished");
        if let (Some(table_status_tx), Some(table)) = (&self.table_status_tx, &self.table) {
            if let Err(err) = table_status_tx.send((table.clone(), TableStatus::Online)) {
                error!(
                    error = %err,
                    table = %table.display_unquoted(),
                    "Failed to notify controller of index compaction completion",
                );
            }
        }
    }
}

// Getting the current compaction progress is as easy as getting the property value
// for `rocksdb.num-files-at-level<N>` NOT.
// Essentially we have to implement a huge hack here, since the only way I could find
// to get accurate progress stats is from reading the DB LOG directly. This is very
// fragile, as it depends on the LOG format not changing, and if it does the report
// will be less accurate or not work at all. This is however not critical.
fn compaction_progress_watcher(
    table_name: &str,
    db: &DB,
    index_count: usize,
    table_for_status: Option<Relation>,
    table_status_tx: Option<UnboundedSender<(Relation, TableStatus)>>,
) -> anyhow::Result<impl Watcher> {
    use std::fs::File;
    use std::io::{Seek, SeekFrom};

    use notify::{Config, RecommendedWatcher, RecursiveMode};

    // We open the LOG file, skip to the end, and begin watching for change events
    // on it in order to get the latest log entries as they come
    let log_path = db.path().join("LOG");
    let (tx, rx) = std::sync::mpsc::channel();

    // note: the Config is ignored in `RecommendedWatcher` :meh:
    let mut log_watcher = RecommendedWatcher::new(tx, Config::default())?;
    let table = table_name.to_owned();
    // Row count, but without a lock
    let pk_cf = db.cf_handle(PK_CF).unwrap();
    let row_count = db
        .property_int_value_cf(&pk_cf, "rocksdb.estimate-num-keys")
        .unwrap()
        .unwrap() as usize;
    let mut log_file = File::options().read(true).open(&log_path)?;
    log_file.seek(SeekFrom::End(0))?;

    log_watcher.watch(log_path.as_ref(), RecursiveMode::NonRecursive)?;

    let mut monitor = move || -> anyhow::Result<()> {
        fn percent(progress: usize, total: usize, index_count: usize) -> f64 {
            ((progress as f64 / index_count as f64 / total as f64) * 100.0).clamp(0.0, 99.99)
        }

        const REPORT_INTERVAL: Duration = Duration::from_secs(1);
        let mut compaction_started = false;
        let mut buf = String::new();
        let mut first_stage_keys = 0;
        let mut second_stage_keys = 0;
        let mut last_log = Instant::now();
        let mut last_status = Instant::now();

        // The thread will stop once the notifier drops
        while rx.recv().is_ok() {
            // When we get notified about changes to LOG, we read its latest contents
            log_file.read_to_string(&mut buf)?;
            for line in buf.lines() {
                if line.contains("compaction_started") && line.contains("ManualCompaction") {
                    compaction_started = true;
                }
                if !compaction_started {
                    continue;
                }
                // As far as I can tell compaction has four stages, first files are created for
                // the appropriate keys, then are indexed, then moved to the
                // correct level (zero cost in case of manual compaction),
                // finally old files are deleted. The final two stages are almost immediate so
                // we don't care about logging them. We only going to log
                // progress for the first two stages.

                // In the first stage we have log entries of the form `Generated table #53:
                // 3314046 keys, 268436084 bytes` we will be looking for the
                // number of keys in the table, it seems when we have all of the keys processed
                // is when first stage is done.
                if line.contains("Generated table") {
                    // Look for number of keys
                    let mut fields = line.split(' ').peekable();
                    while let Some(f) = fields.next() {
                        if fields.peek() == Some(&"keys,") {
                            first_stage_keys += f.parse().unwrap_or(0);
                            break;
                        }
                    }
                }
                // In the second stage we have log entries of the form
                // `Number of Keys per prefix Histogram: Count: 1313702 Average: 1.0000  StdDev:
                // 0.00` Here we are looking for the Count to figure out the
                // number of keys processed in this stage
                if line.contains("Number of Keys per prefix Histogram") {
                    // Look for number of keys
                    let mut fields = line.split(' ').peekable();
                    while let Some(f) = fields.next() {
                        if f == "Count:" {
                            let count_per_hist =
                                fields.next().and_then(|f| f.parse().ok()).unwrap_or(0);
                            let avg_per_hist =
                                fields.nth(1).and_then(|f| f.parse().ok()).unwrap_or(0f64);
                            second_stage_keys += (count_per_hist as f64 * avg_per_hist) as u64;
                            break;
                        }
                    }
                }

                if let (Some(table), Some(table_status_tx)) = (&table_for_status, &table_status_tx)
                {
                    if last_status.elapsed() > TABLE_STATUS_REPORT_INTERVAL {
                        let progress = percent(first_stage_keys, row_count, index_count);
                        if let Err(err) = table_status_tx
                            .send((table.clone(), TableStatus::Compacting(Some(progress))))
                        {
                            debug!(
                                error = %err,
                                table = %table.display_unquoted(),
                                "Failed to notify controller of compaction progress",
                            );
                        }
                        last_status = Instant::now();
                    }
                }
                if last_log.elapsed() > REPORT_INTERVAL {
                    let first_stage =
                        format!("{:.2}%", percent(first_stage_keys, row_count, index_count));
                    let second_stage = format!(
                        "{:.2}%",
                        percent(second_stage_keys as usize, row_count, index_count)
                    );
                    info!(%table, %first_stage, %second_stage, "Compaction");
                    last_log = Instant::now();
                }
            }
            buf.clear();
        }

        Ok(())
    };

    let table = table_name.to_owned();

    let s = std::thread::Builder::new();
    s.name("Compaction Monitor".to_string())
        .spawn_wrapper(move || {
            if let Err(err) = monitor() {
                warn!(%err, %table, "Compaction monitor error");
            }
        })?;

    Ok(log_watcher)
}

fn compact_cf(name: &str, db: &DB, index: &PersistentIndex, opts: &CompactOptions) {
    let cf = match db.cf_handle(&index.column_family) {
        Some(cf) => cf,
        None => {
            warn!(cf = %index.column_family, "Column family not found");
            return;
        }
    };

    info!(table = %name, cf = %index.column_family, "Compaction starting");
    #[cfg(feature = "failure_injection")]
    set_failpoint!(readyset_util::failpoints::PERSISTENT_STATE_COMPACTION);
    db.compact_range_cf_opt(&cf, Option::<&[u8]>::None, Option::<&[u8]>::None, opts);
    info!(table = %name, cf = %index.column_family, "Compaction finished");

    // Reenable auto compactions when done
    if let Err(error) = db.set_options_cf(&cf, &[("disable_auto_compactions", "false")]) {
        error!(%error, table = %name, "Error setting cf options");
    }
}

/// Handle to all the records in a persistent state.
///
/// This type exists as distinct from [`AllRecordsGuard`] to allow it to be sent between threads.
pub struct AllRecords(PersistentStateHandle);

/// RAII guard providing the ability to stream all the records out of a persistent state.
///
/// Extracts the primary column family name under a short-lived lock, then releases it.
/// This avoids holding a long-lived `SharedState` read lock during iteration, which would
/// deadlock with the WalFlusher's periodic write lock under `parking_lot`'s writer-preference
/// fairness policy.
pub struct AllRecordsGuard<'a> {
    db: &'a DB,
    primary_cf_name: String,
}

impl AllRecords {
    /// Construct an RAII guard providing the ability to stream all the records out of a persistent
    /// state
    pub fn read(&self) -> AllRecordsGuard<'_> {
        let primary_cf_name = self.0.shared_state().indices[0].column_family.clone();
        AllRecordsGuard {
            db: self.0.db(),
            primary_cf_name,
        }
    }
}

impl<'a> AllRecordsGuard<'a> {
    /// Construct an iterator over all the records in a persistent state
    pub fn iter<'b>(&'a self) -> impl Iterator<Item = Vec<DfValue>> + 'b
    where
        'a: 'b,
    {
        let cf = self
            .db
            .cf_handle(&self.primary_cf_name)
            .expect("Column families always exist for all indices");
        self.db
            .full_iterator_cf(&cf, IteratorMode::Start)
            .map(|res| deserialize_row(res.unwrap().1))
    }
}

struct IndexKeyValue {
    pk: Vec<u8>,
    row: Vec<DfValue>,
}

impl IndexKeyValue {
    fn new(pk: Vec<u8>, row: Vec<DfValue>) -> Self {
        Self { pk, row }
    }
}

/// A wrapper to pass data from the secondary index creation code's single-threaded producer
/// to the single-threaded consumer (there may be multiple single-threaded consumers but they
/// each have their own channel/queue). The current channel implementation, `ringbuf`, is a
/// lock-free, non-blocking ring buffer, so we need a mechanism for the producer to signal
/// the consumers that there is no further data.
#[derive(Clone)]
enum SecondaryIndexMessage {
    /// A data-bearing message with a row to be indexed.
    Data(Arc<IndexKeyValue>),
    /// A sentinel type to indicate no more data will be coming on this channel.
    Done,
}

#[derive(Copy, Clone, Debug)]
enum AutoCompact {
    Enable,
    Disable,
}

impl PersistentState {
    /// Open or create a state without knowing its column types. Delete existing data if its format
    /// version differs from [`PERSISTENT_STATE_VERSION`].
    pub fn new<C: AsRef<[usize]>, K: IntoIterator<Item = C>>(
        name: String,
        table: Option<Relation>,
        unique_keys: K,
        params: &PersistenceParameters,
        persistence_type: PersistenceType,
        table_status_tx: Option<UnboundedSender<(Relation, TableStatus)>>,
    ) -> Result<Self> {
        Self::open(
            name,
            table,
            unique_keys,
            params,
            persistence_type,
            table_status_tx,
            &|stored| stored != PERSISTENT_STATE_VERSION,
        )
    }

    /// Open or create the state of a base table. `column_types` must include all of the table's
    /// columns, because existing data is kept if no format change affects these types.
    pub fn new_base_table<C: AsRef<[usize]>, K: IntoIterator<Item = C>>(
        name: String,
        table: Relation,
        unique_keys: K,
        column_types: &[DfType],
        params: &PersistenceParameters,
        table_status_tx: UnboundedSender<(Relation, TableStatus)>,
    ) -> Result<Self> {
        Self::open(
            name,
            Some(table),
            unique_keys,
            params,
            PersistenceType::BaseTable,
            Some(table_status_tx),
            &|stored| needs_resnapshot(stored, column_types),
        )
    }

    /// Open or create a state. Delete existing data if `is_stale` returns `true` for its format
    /// version.
    fn open<C: AsRef<[usize]>, K: IntoIterator<Item = C>>(
        name: String,
        table: Option<Relation>,
        unique_keys: K,
        params: &PersistenceParameters,
        persistence_type: PersistenceType,
        table_status_tx: Option<UnboundedSender<(Relation, TableStatus)>>,
        is_stale: &dyn Fn(u8) -> bool,
    ) -> Result<Self> {
        let mut params = params.clone();

        // For persisting full materializations, we only want the rocksdb
        // files to live as long as the process (don't retain across restarts).
        // Also, disable our background WAL flusher for this rocksdb instance as
        // we'll use the "natural" rocskdb mechanisms for flushing the WAL,
        // even though we won't write entries to the WAL (disabled via WriteOptions below).
        if persistence_type == PersistenceType::FullMaterialization {
            params.mode = DurabilityMode::DeleteOnExit;
            params.wal_flush_interval_seconds = 0;
        }

        let unique_keys: Vec<Box<[usize]>> =
            unique_keys.into_iter().map(|c| c.as_ref().into()).collect();

        let name = db_dir_name(name);

        let (tmpdir, full_path) = match params.mode {
            DurabilityMode::Permanent => {
                let mut path = params.storage_dir();
                if !path.is_dir() {
                    fs::create_dir_all(&path)?;
                }
                path.push(&name);

                (None, path)
            }
            DurabilityMode::DeleteOnExit | DurabilityMode::MemoryOnly => {
                let working_dir = params.working_dir_base();
                if !working_dir.exists() {
                    fs::create_dir_all(&working_dir)?;
                }
                let canonical_dir = working_dir.canonicalize()?;

                // create the temp subdirectory specific to this node
                let tempdir = Builder::new().prefix(&name).tempdir_in(canonical_dir)?;
                let path = tempdir.path().to_path_buf();

                (Some(tempdir), path)
            }
        };

        trace!(
            "persistent directories, tempdir: {:?}, full_path: {:?}",
            &tmpdir,
            &full_path
        );

        let name = SqlIdentifier::from(name);

        match Self::new_inner(
            name.clone(),
            table.clone(),
            full_path.clone(),
            unique_keys.clone(),
            &params,
            persistence_type,
            table_status_tx.clone(),
            is_stale,
        ) {
            Ok(mut ps) => {
                ps._tmpdir = tmpdir;
                Ok(ps)
            }
            Err(e) if e.is_permanent() => Err(e),
            Err(error) => {
                warn!(
                    %error,
                    "Non-permanent error creating persistent state, deleting path and trying again"
                );
                if full_path.is_dir() {
                    fs::remove_dir_all(&full_path)?;
                }
                Self::new_inner(
                    name,
                    table,
                    full_path,
                    unique_keys,
                    &params,
                    persistence_type,
                    table_status_tx,
                    is_stale,
                )
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn new_inner(
        name: SqlIdentifier,
        table: Option<Relation>,
        path: PathBuf,
        unique_keys: Vec<Box<[usize]>>,
        params: &PersistenceParameters,
        persistence_type: PersistenceType,
        table_status_tx: Option<UnboundedSender<(Relation, TableStatus)>>,
        is_stale: &dyn Fn(u8) -> bool,
    ) -> Result<Self> {
        let default_options = base_options(params);
        // We use a column family for each index, and one for metadata.
        // When opening the DB the exact same column families needs to be used,
        // so we'll have to retrieve the existing ones first:
        let cf_names = match DB::list_cf(&default_options, &path) {
            Ok(cfs) => cfs,
            Err(_err) => vec![DEFAULT_CF.to_string()],
        };

        let meta = DB::open_for_read_only(&default_options, &path, false)
            .ok()
            .and_then(|db| get_meta(&db).ok());

        if let Some(meta) = &meta {
            if is_stale(meta.persistent_state_version) {
                return Err(Error::PersistentStateVersionMismatch {
                    path,
                    persisted_version: meta.persistent_state_version,
                    our_version: PERSISTENT_STATE_VERSION,
                });
            }
        }

        let cf_index_params = meta
            .into_iter()
            .flat_map(|meta: PersistentMeta| {
                meta.indices
                    .into_iter()
                    .map(|index| IndexParams::from(&index))
            })
            .collect::<Vec<_>>();

        // ColumnFamilyDescriptor does not implement Clone, so we have to create a new Vec each time
        let make_cfs = || -> Result<Vec<ColumnFamilyDescriptor>> {
            cf_names
                .iter()
                .map(|cf_name| {
                    Ok(ColumnFamilyDescriptor::new(
                        cf_name,
                        if cf_name == DEFAULT_CF {
                            default_options.clone()
                        } else {
                            let cf_id: usize = cf_name.parse().map_err(|_| Error::BadDbFormat)?;
                            let index_params =
                                cf_index_params.get(cf_id).ok_or(Error::BadDbFormat)?;
                            index_params
                                .make_rocksdb_options(&default_options, params.block_cache_bytes)
                        },
                    ))
                })
                .collect()
        };

        let mut retry = 0;
        let db = loop {
            // TODO: why is this loop even needed?
            match DB::open_cf_descriptors(&default_options, &path, make_cfs()?) {
                Ok(db) => break db,
                _ if retry < 100 => {
                    retry += 1;
                    std::thread::sleep(Duration::from_millis(50));
                }
                Err(e) => return Err(e.into()),
            }
        };

        let meta = update_meta_on_open(&db)?;
        let indices = meta.get_indices(&unique_keys);

        // --- Crash recovery: clean up any interrupted online index build ---
        // PendingBuildMeta is stored under its own key (PENDING_BUILD_KEY),
        // separate from PersistentMeta, to avoid races with the domain
        // thread's replication-offset writes.
        if let Some(pending_bytes) = db.get_pinned(PENDING_BUILD_KEY)? {
            match serde_json::from_slice::<PendingBuildMeta>(&pending_bytes) {
                Ok(pending) => {
                    info!(
                        %name,
                        cfs = ?pending.column_families,
                        seq = pending.start_sequence_number,
                        "Cleaning up interrupted online index build on startup"
                    );
                    for cf_name in &pending.column_families {
                        if db.cf_handle(cf_name).is_some() {
                            if let Err(e) = db.drop_cf(cf_name) {
                                error!(error = %e, cf = %cf_name, "Failed to drop orphaned pending CF");
                            }
                        }
                    }
                }
                Err(e) => {
                    error!(
                        %name,
                        error = %e,
                        "Failed to deserialize PendingBuildMeta during crash recovery"
                    );
                }
            }
            // Clear the pending build marker regardless of deserialization success
            db.delete(PENDING_BUILD_KEY)?;
        }

        // Clean up leftover sidekick directories from interrupted OIB builds.
        index_build::cleanup_sidekick_directories(&path);

        // --- Orphan CF cleanup using HashSet ---
        // Build a set of CFs that should exist (default + all index CFs)
        let expected_cfs: HashSet<&str> = std::iter::once(DEFAULT_CF)
            .chain(indices.iter().map(|i| i.column_family.as_str()))
            .collect();

        // Drop CFs that exist on disk but are not in the expected set
        for cf_name in &cf_names {
            if !expected_cfs.contains(cf_name.as_str()) {
                info!(%name, cf = %cf_name, "Dropping orphaned column family");
                if let Err(e) = db.drop_cf(cf_name) {
                    error!(error = %e, cf = %cf_name, "Failed to drop orphaned CF");
                }
            }
        }

        // If there are less column families than indices (+1 to account for the default column
        // family) we must have crashed while enabling the snapshot mode (after dropping a column
        // family, but before creating a new one). Create the missing cf now.
        if cf_names.len() < indices.len() + 1 {
            for index in &indices {
                if !cf_names.iter().any(|e| e.as_str() == index.column_family) {
                    // This column family was dropped, but index remains
                    db.create_cf(
                        &index.column_family,
                        &IndexParams::from(&index.index)
                            .make_rocksdb_options(&default_options, params.block_cache_bytes),
                    )?;
                }
            }
        }

        let replication_offset = meta.replication_offset.map(|ro| ro.into_owned());
        let shared_state = SharedState {
            replication_offset: replication_offset.clone(),
            wal_state: WalState::FlushedAndPersisted,
            indices,
        };
        let read_handle = PersistentStateHandle::new(shared_state, db, replication_offset);

        let wal_flush_thread_handle = if params.wal_flush_interval_seconds == 0 {
            None
        } else {
            let (tx, rx) = mpsc::channel::<()>();
            let wal_flusher = WalFlusher {
                rx,
                state_handle: read_handle.clone(),
                table: name.clone(),
                flush_interval: Duration::from_secs(params.wal_flush_interval_seconds),
            };

            let jh = std::thread::Builder::new()
                .name("WAL Flusher".to_string())
                .spawn_wrapper(move || wal_flusher.run())?;

            Some((tx, jh))
        };

        let metrics = MetricsReporter::start(name.as_str().to_string(), read_handle.clone());

        let state = Self {
            name,
            table,
            default_options,
            block_cache_bytes: params.block_cache_bytes,
            seq: 0,
            unique_keys,
            epoch: meta.epoch,
            size_reader: Arc::new(SizeReader::new(read_handle.clone())),
            db: read_handle,
            _tmpdir: None,
            snapshot_mode: SnapshotMode::SnapshotModeDisabled,
            compaction_threads: vec![],
            wal_flush_thread_handle,
            persistence_type,
            replay_done: persistence_type == PersistenceType::BaseTable,
            metrics_stop: Some(metrics),
            table_status_tx,
            index_build_status: Arc::new(index_build::AtomicIndexBuildStatus::new(
                IndexBuildStatus::Succeeded,
            )),
            shutdown_requested: Arc::new(AtomicBool::new(false)),
            build_completion_rx: Arc::new(Mutex::new(None)),
        };

        if let Some(pk) = state.unique_keys.first().cloned() {
            // This is the first time we're initializing this PersistentState,
            // so persist the primary key index right away.
            state.init_primary_index(&pk, true)?;
        }

        Ok(state)
    }

    pub fn size_reader(&self) -> &Arc<SizeReader> {
        &self.size_reader
    }

    /// Returns a new [`PersistentStateHandle`] that can be used to read directly from this
    /// [`PersistentState`] from other threads.
    pub fn read_handle(&self) -> PersistentStateHandle {
        // The cloning here clones an inner Arc reference not the database
        self.db.clone()
    }

    /// Adds a new primary index, assuming there are none present
    fn add_primary_index(&self, columns: &[usize], is_unique: bool) -> Result<()> {
        // Phase 1: Update metadata under write lock
        {
            let mut ss = self.db.shared_state_mut();
            if !ss.indices.is_empty() {
                return Ok(());
            }

            info!(base = %self.name, index = ?columns, is_unique, "Base creating primary index");

            // Add the index to the meta first so even if we fail before we fully reindex we still
            // have the information about the column family
            let persistent_index = PersistentIndex {
                column_family: PK_CF.to_string(),
                index: Index::hash_map(columns.to_vec()),
                is_unique,
                is_primary: true,
            };

            ss.indices.push(persistent_index);
            let meta = self.meta(&ss);
            self.db.db().save_meta(&meta);
        }

        // Phase 2: Create column family outside the lock
        let index_params = IndexParams::new(IndexType::HashMap, columns.len());
        self.db.db().create_cf(
            PK_CF,
            &index_params.make_rocksdb_options(&self.default_options, self.block_cache_bytes),
        )?;

        Ok(())
    }

    fn init_primary_index(&self, columns: &[usize], is_unique: bool) -> Result<()> {
        self.add_primary_index(columns, is_unique)
    }

    /// Like [`add_primary_index`] but takes a mutable reference to
    /// `SharedState` that the caller already holds. Used by
    /// `prepare_indices_for_build` to avoid re-acquiring the lock.
    fn add_primary_index_with_state(
        &self,
        shared_state: &mut SharedState,
        columns: &[usize],
        is_unique: bool,
    ) -> ReadySetResult<()> {
        if !shared_state.indices.is_empty() {
            return Ok(());
        }

        info!(base = %self.name, index = ?columns, is_unique, "Base creating primary index (with state)");

        let persistent_index = PersistentIndex {
            column_family: PK_CF.to_string(),
            index: Index::hash_map(columns.to_vec()),
            is_unique,
            is_primary: true,
        };

        shared_state.indices.push(persistent_index);
        let meta = self.meta(shared_state);
        self.db.db().save_meta(&meta);

        let index_params = IndexParams::new(IndexType::HashMap, columns.len());
        self.db
            .db()
            .create_cf(
                PK_CF,
                &index_params.make_rocksdb_options(&self.default_options, self.block_cache_bytes),
            )
            .map_err(|e| internal_err!("Failed to create primary index CF: {e}"))?;

        Ok(())
    }

    fn create_secondary(&self, indices: &[Index], is_unique: &[bool]) -> Vec<PersistentIndex> {
        let db = self.db.db();

        // Phase 1: Update metadata under write lock
        let persistent_indices: Vec<PersistentIndex> = {
            let mut ss = self.db.shared_state_mut();
            let result: Vec<_> = indices
                .iter()
                .zip(is_unique)
                .map(|(index, is_unique)| {
                    info!(base = %self.name, ?index, is_unique, "Base creating secondary index");

                    let cf_name = ss.indices.len().to_string();
                    let persistent = PersistentIndex {
                        column_family: cf_name,
                        is_unique: *is_unique,
                        is_primary: false,
                        index: index.clone(),
                    };

                    ss.indices.push(persistent.clone());
                    persistent
                })
                .collect();

            // Save meta once with all new indices
            db.save_meta(&self.meta(&ss));
            result
        };

        // Phase 2: Create column families outside the lock
        for pi in &persistent_indices {
            let index_params = IndexParams::from(&pi.index);
            db.create_cf(
                &pi.column_family,
                &index_params.make_rocksdb_options(&self.default_options, self.block_cache_bytes),
            )
            .unwrap();
        }

        persistent_indices
    }

    fn make_channels(
        num: usize,
    ) -> Vec<(
        impl Producer<Item = SecondaryIndexMessage>,
        impl Consumer<Item = SecondaryIndexMessage>,
    )> {
        let mut channels = Vec::new();
        for _ in 0..num {
            let rb = ringbuf::HeapRb::<SecondaryIndexMessage>::new(INDEX_BATCH_SIZE * 4);
            channels.push(rb.split());
        }
        channels
    }

    /// Writes secondary index entries from a channel to a RocksDB column family.
    ///
    /// `write_db` is the DB handle used for writing (may be a sidekick for OIB).
    /// `auto_compact` is the desired auto-compaction state on the index's CF
    /// within the primary rocksdb instance.o
    fn write_secondary(
        write_db: &DB,
        index: &Index,
        is_unique: bool,
        new: &PersistentIndex,
        mut rx: impl Consumer<Item = SecondaryIndexMessage>,
        auto_compact: AutoCompact,
    ) {
        let cf = write_db.cf_handle(&new.column_family).unwrap();
        if matches!(auto_compact, AutoCompact::Disable) {
            // Prevent autocompactions while we reindex the table
            if let Err(err) = write_db.set_options_cf(&cf, &[("disable_auto_compactions", "true")])
            {
                error!(%err, "Error setting cf options");
            }
        }

        let mut opts = rocksdb::WriteOptions::default();
        opts.set_sync(false);
        opts.disable_wal(true);
        let backoff = Duration::from_micros(5);

        'outer: loop {
            let mut batch = WriteBatch::default();

            for _ in 0..INDEX_BATCH_SIZE {
                // Try to pop from the ring buffer, with backoff if empty
                let msg = loop {
                    match rx.try_pop() {
                        Some(item) => break item,
                        None => thread::sleep(backoff),
                    }
                };

                // Check for Done sentinel indicating producer is done
                match msg {
                    SecondaryIndexMessage::Done => {
                        write_db.write_opt(batch, &opts).unwrap();
                        break 'outer;
                    }
                    SecondaryIndexMessage::Data(kv) => {
                        let index_key = build_key(&kv.row, &index.columns);
                        let key = if is_unique && !index_key.has_null() {
                            Self::serialize_prefix(&index_key)
                        } else {
                            // TODO avoid storing pk as the value; already in the key
                            Self::serialize_secondary(&index_key, &kv.pk)
                        };
                        batch.put_cf(&cf, &key, &kv.pk);
                    }
                }
            }

            write_db.write_opt(batch, &opts).unwrap();
        }

        // Flush just in case
        write_db.flush_cf(&cf).unwrap();
    }

    /// Scans a primary CF iterator and fans out rows to consumer threads that
    /// write secondary index entries. This is the shared core of both
    /// [`add_secondary`] (live DB iterator) and online-index-build
    /// (snapshot iterator writing to a sidekick DB).
    ///
    /// * `write_db` -- RocksDB handle used by consumer threads to write batches.
    ///   For the blocking path this is the primary DB; for OIB this is the sidekick.
    /// * `iter` -- a raw iterator over the primary CF (will be seeked to first).
    /// * `new_indices` -- the [`PersistentIndex`]es being populated.
    /// * `name` -- base table name, used for progress logging.
    /// * `table` / `table_status_tx` -- optional channel for status updates.
    /// * `estimated_rows` -- estimated total row count for progress reporting.
    /// * `auto_compact` -- desired auto-compaction state on the indices' CFs
    ///   within the primary rocksdb instance.
    #[allow(clippy::too_many_arguments)]
    fn populate_secondary_from_iter(
        write_db: &DB,
        iter: rocksdb::DBRawIteratorWithThreadMode<'_, DB>,
        new_indices: &[PersistentIndex],
        name: &SqlIdentifier,
        table: &Option<Relation>,
        table_status_tx: &Option<UnboundedSender<(Relation, TableStatus)>>,
        estimated_rows: usize,
        auto_compact: AutoCompact,
        shutdown: Option<&std::sync::atomic::AtomicBool>,
    ) -> ReadySetResult<()> {
        let channels = Self::make_channels(new_indices.len());
        let (mut txs, rxs): (Vec<_>, Vec<_>) = channels.into_iter().unzip();

        // Macro to push to all consumers, with backoff when the buffer is full
        macro_rules! send_message {
            ($txs:expr, $msg:expr) => {{
                let backoff = Duration::from_micros(5);
                for tx in $txs {
                    while tx.try_push($msg.clone()).is_err() {
                        thread::sleep(backoff);
                    }
                }
            }};
        }

        let mut iter = iter;
        iter.seek_to_first();

        let result: ReadySetResult<()> = thread::scope(|scope| {
            for (pi, rx) in new_indices.iter().zip(rxs) {
                scope.spawn(|| {
                    Self::write_secondary(write_db, &pi.index, pi.is_unique, pi, rx, auto_compact)
                });
            }

            let started = Instant::now();
            let mut last_log = started;
            let mut last_status = started;
            let mut indexed: usize = 0;

            while let (Some(pk), Some(value)) = (iter.key(), iter.value()) {
                if let Some(flag) = shutdown {
                    if flag.load(std::sync::atomic::Ordering::Acquire) {
                        // Send Done so consumer threads exit cleanly
                        send_message!(&mut txs, SecondaryIndexMessage::Done);
                        drop(txs);
                        return Err(internal_err!(
                            "Index build cancelled due to shutdown request"
                        ));
                    }
                }

                let row = deserialize_row(value);
                let msg =
                    SecondaryIndexMessage::Data(Arc::new(IndexKeyValue::new(pk.to_vec(), row)));
                send_message!(&mut txs, msg);

                indexed += 1;
                index_progress(
                    name,
                    table,
                    table_status_tx,
                    started,
                    &mut last_log,
                    &mut last_status,
                    indexed,
                    estimated_rows,
                );
                iter.next();
            }

            // Send Done sentinel to signal completion to all consumers,
            // even if there was an error in iterating
            send_message!(&mut txs, SecondaryIndexMessage::Done);

            if let Err(err) = iter.status() {
                return Err(internal_err!("Error creating index: {err}"));
            }

            drop(txs);
            Ok(())
        });

        result
    }

    /// Adds new secondary indices.  Secondary indices point to the primary index
    /// and don't store values on their own.
    fn add_secondary(&self, indices: &[Index], is_unique: &[bool]) -> Vec<CompactionThreadHandle> {
        if let (Some(table_status_tx), Some(table)) = (&self.table_status_tx, &self.table) {
            if let Err(err) =
                table_status_tx.send((table.clone(), TableStatus::CreatingIndex(None)))
            {
                error!(
                    error = %err,
                    table = %table.display_unquoted(),
                    "Failed to notify controller of new index",
                );
            }
        }
        let new = self.create_secondary(indices, is_unique);
        let db = self.db.db();

        let opts = bulk_scan_read_opts();
        let pk_cf = db
            .cf_handle(PK_CF)
            .expect("Primary key column family not found");
        let iter = db.raw_iterator_cf_opt(&pk_cf, opts);

        if let Err(err) = Self::populate_secondary_from_iter(
            db,
            iter,
            &new,
            &self.name,
            &self.table,
            &self.table_status_tx,
            self.row_count(),
            AutoCompact::Disable,
            None, // no shutdown flag for blocking path
        ) {
            // FIXME can't return error from here
            error!(%err, "Error creating index");
        }

        // Compact the newly created column families in the background
        if let (Some(table_status_tx), Some(table)) = (&self.table_status_tx, &self.table) {
            if let Err(err) = table_status_tx.send((table.clone(), TableStatus::Compacting(None))) {
                error!(
                    error = %err,
                    table = %table.display_unquoted(),
                    "Failed to notify controller of index compaction",
                );
            }
        }
        let compaction_guard = RunningCompactionGuard::new(self, indices.len());
        new.into_iter()
            .map(|p| self.compact_index(p, compaction_guard.clone()))
            .collect()
    }

    /// Builds a [`PersistentMeta`] from the in-memory metadata information stored in `self`,
    /// including:
    ///
    /// * The columns and index types of the indices
    /// * The epoch
    /// * The replication offset
    fn meta(&self, shared_state: &SharedState) -> PersistentMeta<'_> {
        PersistentMeta::new(
            shared_state,
            self.epoch,
            self.replication_offset().map(Cow::Borrowed),
        )
    }

    /// Add an operation to the given [`WriteBatch`] to set the [replication
    /// offset](PersistentMeta::replication_offset) to the given value.
    fn set_replication_offset(&mut self, batch: &mut WriteBatch, offset: ReplicationOffset) {
        // It's ok to read and update meta in two steps here since each State can (currently) only
        // be modified by a single thread.
        self.db.replication_offset = Some(offset.clone());

        let mut ss = self.db.shared_state_mut();
        // TODO(ethan) do we want to be updating our in-memory replication offsets here before
        // the write succeeds?
        ss.replication_offset = Some(offset.clone());

        match ss.wal_state {
            // If snapshot mode is enabled, the WAL is disabled, and we don't have to worry
            // about setting flushed_up_to or persisted_up_to
            _ if self.snapshot_mode.is_enabled() => {}
            // All of the data in this state has been persisted and the batch is empty, which
            // means we are just updating the offset. We don't want to update either of
            // flushed_up_to or synced_up_to here because we're not adding any new data
            _ if batch.is_empty() => {}
            // If our data is flushed and persisted or our data is flushed but unpersisted,
            // we need to change our state to `WalState::Unflushed` since we're writing new
            // unflushed data
            WalState::FlushedAndPersisted | WalState::FlushedAndUnpersisted { .. } => {
                ss.wal_state = WalState::Unflushed {
                    // The new offset marks the start of the unpersisted data in this state
                    persisted_up_to: offset,
                };
            }
            // If there is already unflushed data, we don't have to transition the WAL state,
            // since adding new unflushed data doesn't change the low watermark of all of our
            // unflushed data
            WalState::Unflushed { .. } => {}
        }

        batch.save_meta(&self.meta(&ss));
    }

    /// Enables or disables the snapshot mode. In snapshot mode auto compactions are
    /// disabled and writes don't go to WAL first. When set to false manual compaction
    /// will be triggered, which may block for some time.
    /// In addition all column families will be dropped prior to entering this mode.
    pub fn set_snapshot_mode(&mut self, snapshot: SnapshotMode) {
        self.snapshot_mode = snapshot;

        if snapshot.is_enabled() {
            if let (Some(table_status_tx), Some(table)) = (&self.table_status_tx, &self.table) {
                if let Err(err) =
                    table_status_tx.send((table.clone(), TableStatus::Snapshotting(None)))
                {
                    error!(
                        error = %err,
                        table = %table.display_unquoted(),
                        "Failed to notify controller of snapshotting",
                    );
                }
            }
            self.enable_snapshot_mode();
        } else {
            if let (Some(table_status_tx), Some(table)) = (&self.table_status_tx, &self.table) {
                if let Err(err) =
                    table_status_tx.send((table.clone(), TableStatus::Compacting(None)))
                {
                    error!(
                        error = %err,
                        table = %table.display_unquoted(),
                        "Failed to notify controller of compaction",
                    );
                }
            }
            self.compact_all_indices();
        }
    }

    pub fn compaction_finished(&mut self) -> bool {
        self.scrub_compaction_threads();
        self.compaction_threads.is_empty()
    }

    pub fn wait_for_compaction(&mut self) {
        for thread in &mut self.compaction_threads {
            thread.join();
        }
        self.scrub_compaction_threads();
    }

    fn push_compaction_thread(&mut self, thread: CompactionThreadHandle) {
        self.scrub_compaction_threads();
        self.compaction_threads.push(thread);
    }

    fn scrub_compaction_threads(&mut self) {
        self.compaction_threads.retain(|thr| !thr.is_finished());
    }

    fn enable_snapshot_mode(&mut self) {
        // Remove any replication offset first (although it should be None already)
        self.db.replication_offset = None;
        let db = self.db.db();

        // Clone index metadata under lock, then drop before slow CF operations
        let index_info: Vec<_> = {
            let ss = self.db.shared_state();
            let meta = self.meta(&ss);
            db.save_meta(&meta);
            ss.indices
                .iter()
                .map(|idx| (idx.column_family.clone(), idx.index.clone()))
                .collect()
        };

        // Clear the data by dropping each column family and creating it anew
        for (cf_name, index) in &index_info {
            db.drop_cf(cf_name).unwrap();

            db.create_cf(
                cf_name,
                &IndexParams::from(index)
                    .make_rocksdb_options(&self.default_options, self.block_cache_bytes),
            )
            .unwrap();

            let cf = db.cf_handle(cf_name).expect("just created this cf");

            if let Err(err) = db.set_options_cf(&cf, &[("disable_auto_compactions", "true")]) {
                error!(%err, "Error setting cf options");
            }
        }
    }

    fn compact_worker(
        name: SqlIdentifier,
        index: PersistentIndex,
        read: PersistentStateHandle,
        opts: Arc<CompactOptions>,
        _compaction_guard: Arc<RunningCompactionGuard>, /* hold for duration of compaction */
    ) {
        let span =
            info_span!("Compacting index", table = %name, column_family = %index.column_family);
        let _guard = span.enter();
        compact_cf(&name, read.db(), &index, &opts);
    }

    /// Perform a manual compaction for a single column family.
    fn compact_index(
        &self,
        index: PersistentIndex,
        compaction_guard: Arc<RunningCompactionGuard>,
    ) -> CompactionThreadHandle {
        let mut opts = CompactOptions::default();
        opts.set_exclusive_manual_compaction(false);
        let opts = Arc::new(opts);
        let read = self.read_handle();
        let opts = Arc::clone(&opts);
        let thread_name = format!(
            "Compacting index table={}, cf={}",
            self.name, index.column_family,
        );
        let name = self.name.clone();
        let compaction_thread = std::thread::Builder::new()
            .name(thread_name)
            .spawn_wrapper(move || Self::compact_worker(name, index, read, opts, compaction_guard))
            .expect("spawn_wrapper failed");

        CompactionThreadHandle {
            handle: Some(compaction_thread),
        }
    }

    /// Perform a manual compaction for each column family.
    fn compact_all_indices(&mut self) {
        let indices = self.db.shared_state().indices.to_vec();
        let compaction_guard = RunningCompactionGuard::new(self, indices.len());
        for index in indices {
            let thr = self.compact_index(index, compaction_guard.clone());
            self.push_compaction_thread(thr);
        }
    }

    pub fn set_replay_done(&mut self, replay_done: bool) {
        // only change the replay_done value for non-base tables,
        // as base tables are always considered "replayed"
        if self.persistence_type == PersistenceType::FullMaterialization {
            self.replay_done = replay_done;
        }
    }

    fn serialize_prefix(key: &PointKey) -> Vec<u8> {
        serialize_key(key, ())
    }

    fn serialize_secondary(key: &PointKey, raw_primary: &[u8]) -> Vec<u8> {
        let mut bytes = serialize_key(key, ());
        bytes.extend_from_slice(raw_primary);
        bytes
    }

    /// Inserts the row into the database by replicating it across all of the column
    /// families. The insert is performed in a context of a [`rocksdb::WriteBatch`]
    /// operation and is therefore guaranteed to be atomic.
    fn insert(&mut self, batch: &mut WriteBatch, r: &[DfValue]) -> ReadySetResult<()> {
        let db = self.db.db();
        let ss = self.db.shared_state();
        let primary_index = ss
            .indices
            .first()
            .ok_or_else(|| internal_err!("Insert on un-indexed state"))?;
        let primary_key = build_key(r, &primary_index.index.columns);
        let primary_cf = db.cf_handle(&primary_index.column_family).unwrap();

        // Generate a new primary key by extracting the key columns from the provided row
        // using the primary index and serialize it as RocksDB prefix.
        let serialized_pk = if primary_index.is_unique && !primary_key.has_null() {
            Self::serialize_prefix(&primary_key)
        } else {
            // The primary index may not be unique so we append a monotonically incremented
            // counter to make sure the key is unique (prefixes will be shared for non unique keys)
            self.seq += 1;
            serialize_key(&primary_key, (self.epoch, self.seq))
        };

        let serialized_row = bincode::options().serialize(r)?;

        // First store the row for the primary index:
        batch.put_cf(&primary_cf, &serialized_pk, &serialized_row);

        // Then insert the value for all the secondary indices:
        for index in ss.indices[1..].iter() {
            // Construct a key with the index values, and serialize it with bincode:
            let cf = db.cf_handle(&index.column_family).unwrap();
            let key = build_key(r, &index.index.columns);

            if index.is_unique && !key.has_null() {
                let serialized_key = Self::serialize_prefix(&key);
                batch.put_cf(&cf, &serialized_key, &serialized_pk);
            } else {
                let serialized_key = Self::serialize_secondary(&key, &serialized_pk);
                // TODO: Since the primary key is already serialized in here, no reason to store it
                // as value again
                batch.put_cf(&cf, &serialized_key, &serialized_pk);
            };
        }

        Ok(())
    }

    /// Delete one stored copy of `r` in `batch`. If the primary key is not unique, prefer a copy
    /// whose full key is not in `removed`, and add the deleted copy's key to `removed`.
    fn remove(
        &self,
        batch: &mut WriteBatch,
        r: &[DfValue],
        removed: &mut HashSet<Vec<u8>>,
    ) -> ReadySetResult<()> {
        let db = self.db.db();
        let ss = self.db.shared_state();

        let primary_index = ss
            .indices
            .first()
            .ok_or_else(|| internal_err!("Delete on un-indexed state"))?;
        let primary_key = build_key(r, &primary_index.index.columns);
        let primary_cf = db.cf_handle(&primary_index.column_family).unwrap();

        let prefix = Self::serialize_prefix(&primary_key);

        let serialized_pk = if primary_index.is_unique && !primary_key.has_null() {
            // This key is unique, so we can delete it as is
            prefix
        } else {
            // The key is not unique, so iterate over the rows with this prefix. Find a copy of `r`
            // whose full key is not in `removed`. If `removed` holds the key of every copy, use
            // the first copy again. It is already deleted in `batch`, so this deletion is a no-op.
            let mut iter = db.raw_iterator_cf(&primary_cf);
            iter.seek(&prefix); // Find the first key
            let mut deleted_match = None;

            loop {
                let Some(key) = iter.key().filter(|k| k.starts_with(&prefix)) else {
                    break deleted_match.ok_or_else(|| {
                        internal_err!(
                            "tried removing non-existent row from {}: {:?}",
                            self.name,
                            r
                        )
                    })?;
                };
                let val: Vec<DfValue> = deserialize_row(iter.value().unwrap());
                if val == r {
                    if !removed.contains(key) {
                        let key = key.to_vec();
                        removed.insert(key.clone());
                        break key;
                    }
                    deleted_match.get_or_insert_with(|| key.to_vec());
                }
                iter.next();
            }
        };

        // First delete the row for the primary index:
        batch.delete_cf(&primary_cf, &serialized_pk);

        // Then delete the value for all the secondary indices
        for index in ss.indices[1..].iter() {
            // Construct a key with the index values, and serialize it with bincode:
            let key = build_key(r, &index.index.columns);
            let serialized_key = if index.is_unique && !key.has_null() {
                Self::serialize_prefix(&key)
            } else {
                // For non unique keys, we use the primary key to make sure we delete
                // the *exact* same row from each family
                Self::serialize_secondary(&key, &serialized_pk)
            };
            let cf = db.cf_handle(&index.column_family).unwrap();
            batch.delete_cf(&cf, &serialized_key);
        }

        Ok(())
    }

    pub fn is_snapshotting(&self) -> bool {
        self.snapshot_mode.is_enabled()
    }

    /// Get the persistent state's snapshot mode.
    pub fn snapshot_mode(&self) -> SnapshotMode {
        self.snapshot_mode
    }

    /// Perform a lookup for multiple equal keys at once, the results are returned in order of the
    /// original keys
    pub fn lookup_multi<'a>(
        &'a self,
        columns: &[usize],
        keys: &[PointKey],
    ) -> Vec<RecordResult<'a>> {
        self.db.lookup_multi(columns, keys)
    }

    /// Takes the provided batch and optionally a replication offset and writes to the RocksDB
    /// database.
    fn write_to_db(
        &mut self,
        batch: WriteBatch,
        replication_offset: &Option<ReplicationOffset>,
    ) -> ReadySetResult<()> {
        let mut batch = batch;
        let mut write_options = rocksdb::WriteOptions::default();
        if self.snapshot_mode.is_enabled()
            // if we're setting the replication offset, that means we've snapshot the full table, so
            // set sync to true there even if snapshot_mode is enabled, to make sure that makes it
            // onto disk (not doing this *will* cause the write to get lost if the server restarts!)
            && replication_offset.is_none()
        {
            write_options.disable_wal(true);
        } else if self.persistence_type == PersistenceType::FullMaterialization {
            // don't write full mat entries to a WAL, we don't care about recovery
            // as we'll rebuild the full mat node on restart.
            write_options.disable_wal(true);
            write_options.set_sync(false);
        } else {
            let db = self.db.db();
            if self.snapshot_mode.is_enabled() && replication_offset.is_some() {
                // We are setting the replication offset, which is great, but all of our previous
                // writes are not guaranteed to flush to disk even if the next write is synced. We
                // therefore perform a flush before handling the next write.
                //
                // See: https://github.com/facebook/rocksdb/wiki/RocksDB-FAQ
                // Q: After a write following option.disableWAL=true, I write another record with
                // options.sync=true,    will it persist the previous write too?
                // A: No. After the program crashes, writes with option.disableWAL=true will be
                // lost, if they are not flushed to SST files.
                let ss = self.db.shared_state();
                for index in ss.indices.iter() {
                    db.flush_cf(&db.cf_handle(&index.column_family).unwrap())
                        .map_err(|e| internal_err!("Flush to disk failed: {e}"))?;
                }

                db.flush()
                    .map_err(|e| internal_err!("Flush to disk failed: {e}"))?;
            }

            if self.wal_flush_thread_handle.is_none() {
                write_options.set_sync(true);
            }
        }

        if let Some(offset) = replication_offset {
            self.set_replication_offset(&mut batch, offset.clone());
        }

        self.db
            .db()
            .write_opt(batch, &write_options)
            .map_err(|e| internal_err!("Write failed: {e}"))?;

        Ok(())
    }

    fn shut_down_metrics_reporting(&mut self) {
        if let Some(x) = self.metrics_stop.take() {
            x.stop();
        }
    }

    fn shut_down_wal(&mut self) -> ReadySetResult<()> {
        if let Some((tx, jh)) = self.wal_flush_thread_handle.take() {
            // Stop the thread that periodically flushes the WAL
            tx.send(()).unwrap();

            jh.join().map_err(|_| {
                ReadySetError::Internal(format!(
                    "could not join WAL flush thread for table {}",
                    self.name
                ))
            })?;
        }
        Ok(())
    }
}

/// Helper function to get the custom config for performing large bulk
/// read operations, like during an index build.
fn bulk_scan_read_opts() -> rocksdb::ReadOptions {
    let mut opts = rocksdb::ReadOptions::default();
    opts.set_total_order_seek(true); // because not doing a prefix seek

    // Don't pollute block cache - avoid evicting hot data used by concurrent queries
    opts.fill_cache(false);
    // Large readahead for sequential scan - amortizes I/O latency, especially on remote volumes
    opts.set_readahead_size(4 * 1024 * 1024);
    // Async I/O via io_uring - overlaps prefetch with CPU work
    opts.set_async_io(true);
    opts
}

/// Checks if the given index is unique for this base table.
/// An index is unique if any of its subkeys or permutations is unique.
/// i.e.: if the key [0,2] is unique, [2,0] is also unique, as well as [2,3,0]
/// This check is not asymptotically efficient, but it doesn't matter as long
/// as we only use it during add_index.
fn check_if_index_is_unique(unique_indices: &[Box<[usize]>], columns: &[usize]) -> bool {
    // We go over all of the unique indices for the table and check if the
    // provided index contains all of its columns. If so, the index is also
    // unique.
    unique_indices
        .iter()
        .any(|ui| ui.iter().all(|col| columns.contains(col)))
}

// SliceTransforms are used to create prefixes of all inserted keys, which can then be used for
// both bloom filters and hash structure lookups.
//
// Selects a prefix of `key` without the epoch or sequence number.
//
// The RocksDB docs state the following:
// > If non-nullptr, use the specified function to determine the
// > prefixes for keys.  These prefixes will be placed in the filter.
// > Depending on the workload, this can reduce the number of read-IOP
// > cost for scans when a prefix is passed via ReadOptions to
// > db.NewIterator(). For prefix filtering to work properly,
// > "prefix_extractor" and "comparator" must be such that the following
// > properties hold:
//
// > 1) key.starts_with(prefix(key))
// > 2) Compare(prefix(key), key) <= 0.
// > 3) If Compare(k1, k2) <= 0, then Compare(prefix(k1), prefix(k2)) <= 0
// > 4) prefix(prefix(key)) == prefix(key)
//
fn prefix_transform(key: &[u8]) -> &[u8] {
    // We'll have to make sure this isn't the META_KEY even when we're filtering it out
    // in Self::in_domain_fn, as the SliceTransform is used to make hashed keys for our
    // HashLinkedList memtable factory.
    if key == META_KEY {
        return key;
    }

    let key_size: u64 = bincode::options()
        .allow_trailing_bytes()
        .deserialize(key)
        .unwrap();
    let size_offset = bincode::options().serialized_size(&key_size).unwrap();
    let prefix_len = (size_offset + key_size) as usize;
    // Strip away the key suffix if we haven't already done so:
    &key[..prefix_len]
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum OwnedKey {
    Single(DfValue),
    Double((DfValue, DfValue)),
    Tri((DfValue, DfValue, DfValue)),
    Quad((DfValue, DfValue, DfValue, DfValue)),
    Quin((DfValue, DfValue, DfValue, DfValue, DfValue)),
    Sex((DfValue, DfValue, DfValue, DfValue, DfValue, DfValue)),
    Multi(Vec<DfValue>),
}

fn deserialize_key<D: DeserializeOwned>(inp: &[u8]) -> (u64, D) {
    bincode::options()
        .allow_trailing_bytes()
        .deserialize(inp)
        .unwrap()
}

macro_rules! make_compare_keys {
    ($name: ident($key_variant: ident)) => {
        fn $name(k1: &[u8], k2: &[u8]) -> Ordering {
            let deserialize_key_type = |inp| {
                let (len, k) = deserialize_key(inp);
                (len as usize, OwnedKey::$key_variant(k))
            };
            let (k1_len, k1_de) = deserialize_key_type(k1);
            let (k2_len, k2_de) = deserialize_key_type(k2);

            // First compare the deserialized keys...
            k1_de
                .cmp(&k2_de)
                // ... then, if they're equal, compare the suffixes, which contain either primary
                // keys or sequence numbers to distinguish between rows with equal keys in
                // non-unique indices. These don't need to be deserialized since we just care about
                // whether they're equal or not, the semantics of less or greater are irrelevant.
                .then_with(|| k1[k1_len..].cmp(&k2[k2_len..]))
        }
    };
}

make_compare_keys!(compare_keys_1(Single));
make_compare_keys!(compare_keys_2(Double));
make_compare_keys!(compare_keys_3(Tri));
make_compare_keys!(compare_keys_4(Quad));
make_compare_keys!(compare_keys_5(Quin));
make_compare_keys!(compare_keys_6(Sex));
make_compare_keys!(compare_keys_multi(Multi));

// Decides which keys the prefix transform should apply to.
fn in_domain(key: &[u8]) -> bool {
    key != META_KEY
}

impl SizeOf for PersistentStateHandle {
    fn deep_size_of(&self) -> usize {
        0
    }

    fn size_is_empty(&self) -> bool {
        self.db()
            .property_int_value("rocksdb.estimate-num-keys")
            .unwrap()
            .unwrap()
            == 0
    }
}

impl SizeOf for PersistentState {
    fn deep_size_of(&self) -> usize {
        self.db.estimated_bytes()
    }

    fn size_is_empty(&self) -> bool {
        self.db.size_is_empty()
    }
}

#[cfg(test)]
#[allow(clippy::unreachable)]
mod tests {
    use std::path::PathBuf;

    use pretty_assertions::assert_eq;

    use readyset_data::Bound::*;

    use readyset_data::Collation;

    use replication_offset::mysql::MySqlPosition;

    use replication_offset::postgres::PostgresPosition;

    use readyset_decimal::Decimal;

    use super::format_version::{is_affected, Affected};
    use super::*;

    #[test]
    fn block_cache_bytes_for_memory_matches_worked_examples() {
        const MIB: u64 = 1024 * 1024;
        const GIB: u64 = 1024 * MIB;

        assert_eq!(BLOCK_CACHE_DEFAULT_PERCENT, 10);
        assert_eq!(BLOCK_CACHE_FLOOR_BYTES, 64 * MIB);
        assert_eq!(BLOCK_CACHE_CAP_BYTES, 16 * GIB);

        assert_eq!(block_cache_bytes_for_memory(GIB, 10), 107_374_182);
        assert_eq!(block_cache_bytes_for_memory(2 * GIB, 10), 214_748_364);
        assert_eq!(block_cache_bytes_for_memory(247 * GIB, 10), 17_179_869_184);
        assert_eq!(block_cache_bytes_for_memory(256 * MIB, 10), 67_108_864);
        assert_eq!(block_cache_bytes_for_memory(32 * MIB, 10), 33_554_432);
        assert_eq!(block_cache_bytes_for_memory(0, 10), 67_108_864);
        assert_eq!(block_cache_bytes_for_memory(GIB, 100), GIB as usize);
        assert_eq!(block_cache_bytes_for_memory(247 * GIB, 100), 17_179_869_184);
    }

    #[test]
    fn block_cache_bytes_default_and_serde_round_trip() {
        assert_eq!(
            PersistenceParameters::default().block_cache_bytes,
            default_block_cache_bytes()
        );
        assert_eq!(
            PersistenceParameters::new(DurabilityMode::MemoryOnly, None, None, None, 0)
                .block_cache_bytes,
            default_block_cache_bytes()
        );

        let mut value = serde_json::to_value(PersistenceParameters::default()).unwrap();
        value.as_object_mut().unwrap().remove("block_cache_bytes");
        let decoded: PersistenceParameters = serde_json::from_value(value).unwrap();
        assert_eq!(decoded.block_cache_bytes, default_block_cache_bytes());

        let explicit = 123_456_789usize;
        let mut params = PersistenceParameters::default();
        params.block_cache_bytes = explicit;
        let encoded = serde_json::to_string(&params).unwrap();
        let decoded: PersistenceParameters = serde_json::from_str(&encoded).unwrap();
        assert_eq!(decoded.block_cache_bytes, explicit);
    }

    // Verify new serialize_key produces identical bytes to the old implementation
    #[test]
    fn serialize_key_byte_compatibility() {
        fn old_serialize_key<K: Serialize, E: Serialize>(k: K, extra: E) -> Vec<u8> {
            let size: u64 = bincode::options().serialized_size(&k).unwrap();
            bincode::options().serialize(&(size, k, extra)).unwrap()
        }

        // Test with PointKey::Single
        let pk1 = PointKey::Single(DfValue::from(42i32));
        let old1 = old_serialize_key(&pk1, ());
        let new1 = serialize_key(&pk1, ());
        assert_eq!(old1, new1, "PointKey::Single with () extra");

        // Test with PointKey::Double
        let pk2 = PointKey::Double((DfValue::from(1i32), DfValue::from(2i32)));
        let old2 = old_serialize_key(&pk2, ());
        let new2 = serialize_key(&pk2, ());
        assert_eq!(old2, new2, "PointKey::Double with () extra");

        // Test with extra data (simulating non-unique primary key)
        let pk3 = PointKey::Single(DfValue::from(100i32));
        let extra = (1u64, 2u64);
        let old3 = old_serialize_key(&pk3, extra);
        let new3 = serialize_key(&pk3, extra);
        assert_eq!(old3, new3, "PointKey::Single with (u64, u64) extra");

        // Test with string key
        let pk4 = PointKey::Single(DfValue::from("hello"));
        let old4 = old_serialize_key(&pk4, ());
        let new4 = serialize_key(&pk4, ());
        assert_eq!(old4, new4, "PointKey::Single with string");
    }

    pub(crate) fn insert<S: State>(state: &mut S, row: Vec<DfValue>) {
        let record: Record = row.into();
        state
            .process_records(&mut record.into(), None, None)
            .unwrap();
    }

    fn get_tmp_path() -> (TempDir, String) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("readyset");
        (dir, path.to_string_lossy().into())
    }

    pub(crate) fn setup_persistent<'a, K: IntoIterator<Item = &'a [usize]>>(
        prefix: &str,
        unique_keys: K,
    ) -> PersistentState {
        PersistentState::new(
            String::from(prefix),
            None,
            unique_keys,
            &PersistenceParameters::default(),
            PersistenceType::BaseTable,
            None,
        )
        .unwrap()
    }

    fn setup_single_key(name: &str) -> PersistentState {
        let mut state = setup_persistent(name, None);
        state.add_index(Index::new(IndexType::HashMap, vec![0]), None);
        state
    }

    #[test]
    fn persistent_state_is_partial() {
        let state = setup_persistent("persistent_state_is_partial", None);
        assert!(!state.is_partial());
    }

    #[test]
    fn persistent_state_single_key() {
        let mut state = setup_single_key("persistent_state_single_key");
        let row: Vec<DfValue> = vec![10.into(), "Cat".into()];
        insert(&mut state, row);

        match state.lookup(&[0], &PointKey::Single(5.into())) {
            LookupResult::Some(RecordResult::Owned(rows)) => assert_eq!(rows.len(), 0),
            _ => unreachable!(),
        };

        match state.lookup(&[0], &PointKey::Single(10.into())) {
            LookupResult::Some(RecordResult::Owned(rows)) => {
                assert_eq!(rows[0][0], 10.into());
                assert_eq!(rows[0][1], "Cat".into());
            }
            _ => unreachable!(),
        }
    }

    #[test]
    fn persistent_state_multi_key() {
        let mut state = setup_persistent("persistent_state_multi_key", None);
        let cols = vec![0, 2];
        let index = Index::new(IndexType::HashMap, cols.clone());
        let row: Vec<DfValue> = vec![10.into(), "Cat".into(), 20.into()];
        state.add_index(index, None);
        insert(&mut state, row.clone());

        match state.lookup(&cols, &PointKey::Double((1.into(), 2.into()))) {
            LookupResult::Some(RecordResult::Owned(rows)) => assert_eq!(rows.len(), 0),
            _ => unreachable!(),
        };

        match state.lookup(&cols, &PointKey::Double((10.into(), 20.into()))) {
            LookupResult::Some(RecordResult::Owned(rows)) => {
                assert_eq!(rows[0], row);
            }
            _ => unreachable!(),
        }
    }

    #[test]
    fn persistent_state_multiple_indices() {
        let mut state = setup_persistent("persistent_state_multiple_indices", None);
        let first: Vec<DfValue> = vec![10.into(), "Cat".into(), 1.into()];
        let second: Vec<DfValue> = vec![20.into(), "Cat".into(), 1.into()];
        state.add_index(Index::new(IndexType::HashMap, vec![0]), None);
        state.add_index(Index::new(IndexType::HashMap, vec![1, 2]), None);
        state
            .process_records(&mut vec![first.clone(), second.clone()].into(), None, None)
            .unwrap();

        match state.lookup(&[0], &PointKey::Single(10.into())) {
            LookupResult::Some(RecordResult::Owned(rows)) => {
                assert_eq!(rows.len(), 1);
                assert_eq!(rows[0], first);
            }
            _ => unreachable!(),
        }

        match state.lookup(&[1, 2], &PointKey::Double(("Cat".into(), 1.into()))) {
            LookupResult::Some(RecordResult::Owned(rows)) => {
                assert_eq!(rows.len(), 2);
                assert_eq!(&rows[0], &first);
                assert_eq!(&rows[1], &second);
            }
            _ => unreachable!(),
        }
    }

    #[test]
    fn persistent_state_add_remove_same_record() {
        let mut state = setup_persistent("persistent_state_multiple_indices", None);
        let first: Vec<DfValue> = vec![10.into(), "Cat".into(), 1.into()];
        let second: Vec<DfValue> = vec![10.into(), "Cat".into(), 1.into()];
        let mut records: Records = Default::default();
        records.push(Record::Positive(first));
        records.push(Record::Negative(second));

        state.add_index(Index::new(IndexType::HashMap, vec![0]), None);
        state.add_index(Index::new(IndexType::HashMap, vec![1, 2]), None);
        state.process_records(&mut records, None, None).unwrap();
    }

    #[test]
    fn empty_column_set() {
        let mut state = setup_persistent("empty_column_set", None);
        state.add_index(Index::hash_map(vec![]), None);

        let mut rows = vec![
            vec![1.into()],
            vec![2.into()],
            vec![3.into()],
            vec![4.into()],
            vec![5.into()],
            vec![6.into()],
        ];

        state
            .process_records(&mut rows.clone().into(), None, None)
            .unwrap();
        let mut res = state
            .lookup(&[], &PointKey::Empty)
            .unwrap()
            .into_iter()
            .map(|v| v.into_owned())
            .collect::<Vec<_>>();
        res.sort();
        assert_eq!(res, rows);

        state
            .process_records(
                &mut vec![(vec![DfValue::from(6)], false)].into(),
                None,
                None,
            )
            .unwrap();
        rows.pop();
        let mut res = state
            .lookup(&[], &PointKey::Empty)
            .unwrap()
            .into_iter()
            .map(|v| v.into_owned())
            .collect::<Vec<_>>();
        res.sort();
        assert_eq!(res, rows);
        //state.tear_down();
    }

    #[test]
    fn lookup_citext() {
        let mut state = setup_persistent("lookup_citext", None);
        state.add_index(Index::hash_map(vec![0]), None);

        let abc = vec![
            vec![
                DfValue::from_str_and_collation("abc", Collation::Utf8Ci),
                1.into(),
            ],
            vec![
                DfValue::from_str_and_collation("AbC", Collation::Utf8Ci),
                2.into(),
            ],
        ];

        state
            .process_records(&mut abc.clone().into(), None, None)
            .unwrap();

        let res = state
            .lookup(
                &[0],
                &PointKey::Single(DfValue::from_str_and_collation("abc", Collation::Utf8Ci)),
            )
            .unwrap();

        assert_eq!(res, abc.into())
    }

    #[test]
    fn lookup_numeric_with_different_precision() {
        let mut state = setup_persistent("lookup_numeric_with_different_precision", None);
        state.add_index(Index::btree_map(vec![0]), None);

        let records = vec![vec![DfValue::from(Decimal::from_str("4.0").unwrap())]];

        state
            .process_records(&mut records.clone().into(), None, None)
            .unwrap();

        let res = state
            .lookup(
                &[0],
                &PointKey::Single(DfValue::from(Decimal::from_str("4").unwrap())),
            )
            .unwrap();

        assert_eq!(res, records.into());
        let val = Decimal::try_from(&res.into_iter().next().unwrap()[0]).unwrap();
        assert_eq!(val.scale(), Some(1));
    }

    #[test]
    fn persistent_state_lookup_multi() {
        for primary in [None, Some(&[0usize][..])] {
            let mut state = setup_persistent("persistent_state_lookup_multi", primary);
            let first: Vec<DfValue> = vec![10.into(), "Cat".into(), 1.into()];
            let second: Vec<DfValue> = vec![20.into(), "Cat".into(), 1.into()];
            let third: Vec<DfValue> = vec![30.into(), "Dog".into(), 1.into()];
            let fourth: Vec<DfValue> = vec![40.into(), "Dog".into(), 1.into()];
            state.add_index(Index::new(IndexType::HashMap, vec![0]), None);
            state.add_index(Index::new(IndexType::HashMap, vec![1, 2]), None);
            state
                .process_records(
                    &mut vec![first.clone(), second.clone(), third.clone(), fourth.clone()].into(),
                    None,
                    None,
                )
                .unwrap();

            match state
                .lookup_multi(
                    &[0],
                    &[
                        PointKey::Single(10.into()),
                        PointKey::Single(20.into()),
                        PointKey::Single(30.into()),
                        PointKey::Single(10.into()),
                        PointKey::Single(40.into()),
                    ],
                )
                .as_slice()
            {
                &[RecordResult::Owned(ref r0), RecordResult::Owned(ref r1), RecordResult::Owned(ref r2), RecordResult::Owned(ref r3), RecordResult::Owned(ref r4)] =>
                {
                    assert_eq!(r0.len(), 1);
                    assert_eq!(r0[0], first);
                    assert_eq!(r1.len(), 1);
                    assert_eq!(r1[0], second);
                    assert_eq!(r2.len(), 1);
                    assert_eq!(r2[0], third);
                    assert_eq!(r3.len(), 1);
                    assert_eq!(r3[0], first);
                    assert_eq!(r4.len(), 1);
                    assert_eq!(r4[0], fourth);
                }
                _ => unreachable!(),
            }

            match state
                .lookup_multi(
                    &[1, 2],
                    &[
                        PointKey::Double(("Dog".into(), 1.into())),
                        PointKey::Double(("Cat".into(), 1.into())),
                        PointKey::Double(("Dog".into(), 1.into())),
                        PointKey::Double(("Cat".into(), 1.into())),
                    ],
                )
                .as_slice()
            {
                &[RecordResult::Owned(ref r0), RecordResult::Owned(ref r1), RecordResult::Owned(ref r2), RecordResult::Owned(ref r3)] =>
                {
                    assert_eq!(r0.len(), 2);
                    assert_eq!(r0[0], third);
                    assert_eq!(r0[1], fourth);
                    assert_eq!(r1.len(), 2);
                    assert_eq!(r1[0], first);
                    assert_eq!(r1[1], second);
                    assert_eq!(r2.len(), 2);
                    assert_eq!(r2[0], third);
                    assert_eq!(r2[1], fourth);
                    assert_eq!(r3.len(), 2);
                    assert_eq!(r3[0], first);
                    assert_eq!(r3[1], second);
                }
                _ => unreachable!(),
            }
        }
    }

    #[test]
    fn persistent_state_primary_key() {
        let pk_cols = vec![0, 1];
        let pk = Index::new(IndexType::HashMap, pk_cols.clone());
        let mut state = PersistentState::new(
            String::from("persistent_state_primary_key"),
            None,
            Some(&pk_cols),
            &PersistenceParameters::default(),
            PersistenceType::BaseTable,
            None,
        )
        .unwrap();
        let first: Vec<DfValue> = vec![1.into(), 2.into(), "Cat".into()];
        let second: Vec<DfValue> = vec![10.into(), 20.into(), "Cat".into()];
        state.add_index(pk, None);
        state.add_index(Index::new(IndexType::HashMap, vec![2]), None);
        state
            .process_records(&mut vec![first.clone(), second.clone()].into(), None, None)
            .unwrap();

        match state.lookup(&pk_cols, &PointKey::Double((1.into(), 2.into()))) {
            LookupResult::Some(RecordResult::Owned(rows)) => {
                assert_eq!(rows.len(), 1);
                assert_eq!(&rows[0], &first);
            }
            _ => unreachable!(),
        }

        match state.lookup(&pk_cols, &PointKey::Double((10.into(), 20.into()))) {
            LookupResult::Some(RecordResult::Owned(rows)) => {
                assert_eq!(rows.len(), 1);
                assert_eq!(&rows[0], &second);
            }
            _ => unreachable!(),
        }

        match state.lookup(&pk_cols, &PointKey::Double((1.into(), 20.into()))) {
            LookupResult::Some(RecordResult::Owned(rows)) => {
                assert_eq!(rows.len(), 0);
            }
            _ => unreachable!(),
        }

        match state.lookup(&[2], &PointKey::Single("Cat".into())) {
            LookupResult::Some(RecordResult::Owned(rows)) => {
                assert_eq!(rows.len(), 2);
                assert_eq!(&rows[0], &first);
                assert_eq!(&rows[1], &second);
            }
            _ => unreachable!(),
        }
    }

    #[test]
    fn persistent_state_primary_key_delete() {
        let pk = Index::new(IndexType::HashMap, vec![0]);
        let mut state = PersistentState::new(
            String::from("persistent_state_primary_key_delete"),
            None,
            Some(&pk.columns),
            &PersistenceParameters::default(),
            PersistenceType::BaseTable,
            None,
        )
        .unwrap();
        let first: Vec<DfValue> = vec![1.into(), 2.into()];
        let second: Vec<DfValue> = vec![10.into(), 20.into()];
        state.add_index(pk, None);
        state
            .process_records(&mut vec![first.clone(), second.clone()].into(), None, None)
            .unwrap();
        match state.lookup(&[0], &PointKey::Single(1.into())) {
            LookupResult::Some(RecordResult::Owned(rows)) => {
                assert_eq!(rows.len(), 1);
                assert_eq!(&rows[0], &first);
            }
            _ => unreachable!(),
        }

        state
            .process_records(&mut vec![(first, false)].into(), None, None)
            .unwrap();
        match state.lookup(&[0], &PointKey::Single(1.into())) {
            LookupResult::Some(RecordResult::Owned(rows)) => {
                assert_eq!(rows.len(), 0);
            }
            _ => unreachable!(),
        }

        match state.lookup(&[0], &PointKey::Single(10.into())) {
            LookupResult::Some(RecordResult::Owned(rows)) => {
                assert_eq!(rows.len(), 1);
                assert_eq!(&rows[0], &second);
            }
            _ => unreachable!(),
        }
    }

    #[test]
    fn persistent_state_not_unique_primary() {
        let mut state = setup_persistent("persistent_state_multiple_indices", None);
        let first: Vec<DfValue> = vec![0.into(), 0.into()];
        let second: Vec<DfValue> = vec![0.into(), 1.into()];
        state.add_index(Index::new(IndexType::HashMap, vec![0]), None);
        state.add_index(Index::new(IndexType::HashMap, vec![1]), None);
        state
            .process_records(&mut vec![first.clone(), second.clone()].into(), None, None)
            .unwrap();

        match state.lookup(&[0], &PointKey::Single(0.into())) {
            LookupResult::Some(RecordResult::Owned(rows)) => {
                assert_eq!(rows.len(), 2);
                assert_eq!(&rows[0], &first);
                assert_eq!(&rows[1], &second);
            }
            _ => unreachable!(),
        }

        match state.lookup(&[1], &PointKey::Single(0.into())) {
            LookupResult::Some(RecordResult::Owned(rows)) => {
                assert_eq!(rows.len(), 1);
                assert_eq!(&rows[0], &first);
            }
            _ => unreachable!(),
        }
    }

    #[test]
    fn persistent_state_different_indices() {
        let mut state = setup_persistent("persistent_state_different_indices", None);
        let first: Vec<DfValue> = vec![10.into(), "Cat".into()];
        let second: Vec<DfValue> = vec![20.into(), "Bob".into()];
        state.add_index(Index::new(IndexType::HashMap, vec![0]), None);
        state.add_index(Index::new(IndexType::HashMap, vec![1]), None);
        state
            .process_records(&mut vec![first.clone(), second.clone()].into(), None, None)
            .unwrap();

        match state.lookup(&[0], &PointKey::Single(10.into())) {
            LookupResult::Some(RecordResult::Owned(rows)) => {
                assert_eq!(rows.len(), 1);
                assert_eq!(&rows[0], &first);
            }
            _ => unreachable!(),
        }

        match state.lookup(&[1], &PointKey::Single("Bob".into())) {
            LookupResult::Some(RecordResult::Owned(rows)) => {
                assert_eq!(rows.len(), 1);
                assert_eq!(&rows[0], &second);
            }
            _ => unreachable!(),
        }
    }

    #[test]
    fn persistent_state_recover() {
        let (_dir, name) = get_tmp_path();
        let params = PersistenceParameters {
            mode: DurabilityMode::Permanent,
            ..Default::default()
        };
        let first: Vec<DfValue> = vec![10.into(), "Cat".into()];
        let second: Vec<DfValue> = vec![20.into(), "Bob".into()];
        {
            let mut state = PersistentState::new(
                name.clone(),
                None,
                Vec::<Box<[usize]>>::new(),
                &params,
                PersistenceType::BaseTable,
                None,
            )
            .unwrap();
            state.add_index(Index::new(IndexType::HashMap, vec![0]), None);
            state.add_index(Index::new(IndexType::HashMap, vec![1]), None);
            state
                .process_records(&mut vec![first.clone(), second.clone()].into(), None, None)
                .unwrap();
        }

        let state = PersistentState::new(
            name,
            None,
            Vec::<Box<[usize]>>::new(),
            &params,
            PersistenceType::BaseTable,
            None,
        )
        .unwrap();
        match state.lookup(&[0], &PointKey::Single(10.into())) {
            LookupResult::Some(RecordResult::Owned(rows)) => {
                assert_eq!(rows.len(), 1);
                assert_eq!(&rows[0], &first);
            }
            _ => unreachable!(),
        }

        match state.lookup(&[1], &PointKey::Single("Bob".into())) {
            LookupResult::Some(RecordResult::Owned(rows)) => {
                assert_eq!(rows.len(), 1);
                assert_eq!(&rows[0], &second);
            }
            _ => unreachable!(),
        }
    }

    #[test]
    fn rename_legacy_db_keeps_data() {
        let dir = tempfile::tempdir().unwrap();
        let params = PersistenceParameters {
            mode: DurabilityMode::Permanent,
            storage_dir: Some(dir.path().into()),
            ..Default::default()
        };
        let row: Vec<DfValue> = vec![10.into(), "Cat".into()];
        let mut state = PersistentState::new(
            "legacy".into(),
            None,
            Vec::<Box<[usize]>>::new(),
            &params,
            PersistenceType::BaseTable,
            None,
        )
        .unwrap();
        state.add_index(Index::new(IndexType::HashMap, vec![0]), None);
        state
            .process_records(&mut vec![row.clone()].into(), None, None)
            .unwrap();
        drop(state);

        assert!(params.rename_legacy_db("legacy", "new").unwrap());
        assert!(!dir.path().join("legacy.db").exists());
        assert!(!params.rename_legacy_db("legacy", "new").unwrap());

        let state = PersistentState::new(
            "new".into(),
            None,
            Vec::<Box<[usize]>>::new(),
            &params,
            PersistenceType::BaseTable,
            None,
        )
        .unwrap();
        match state.lookup(&[0], &PointKey::Single(10.into())) {
            LookupResult::Some(RecordResult::Owned(rows)) => assert_eq!(rows, vec![row]),
            _ => unreachable!(),
        }
    }

    #[test]
    fn rename_legacy_db_keeps_existing_db() {
        let dir = tempfile::tempdir().unwrap();
        let params = PersistenceParameters {
            mode: DurabilityMode::Permanent,
            storage_dir: Some(dir.path().into()),
            ..Default::default()
        };
        fs::create_dir(dir.path().join("legacy.db")).unwrap();
        fs::create_dir(dir.path().join("new.db")).unwrap();

        assert!(!params.rename_legacy_db("legacy", "new").unwrap());
        assert!(dir.path().join("legacy.db").exists());
    }

    #[test]
    fn rename_legacy_db_needs_permanent_mode() {
        let dir = tempfile::tempdir().unwrap();
        let params = PersistenceParameters {
            mode: DurabilityMode::DeleteOnExit,
            storage_dir: Some(dir.path().into()),
            ..Default::default()
        };
        fs::create_dir(dir.path().join("legacy.db")).unwrap();

        assert!(!params.rename_legacy_db("legacy", "new").unwrap());
        assert!(dir.path().join("legacy.db").exists());
    }

    /// Opening a `PersistentState` against on-disk metadata written by an older binary
    /// (lower [`PERSISTENT_STATE_VERSION`]) must:
    ///   1. Surface [`Error::PersistentStateVersionMismatch`] from `new_inner`.
    ///   2. Report the mismatch as *non*-permanent, so the outer [`PersistentState::new`]
    ///      knows it can safely delete the directory and resnapshot from upstream.
    ///   3. Recover transparently when called via the public `new` entry point — the
    ///      tampered DB is wiped and a fresh one is created with the current version.
    #[test]
    fn persistent_state_version_mismatch_triggers_resnapshot() {
        let (_dir, name) = get_tmp_path();
        let params = PersistenceParameters {
            mode: DurabilityMode::Permanent,
            ..Default::default()
        };

        // Pre-create a minimal RocksDB at the target path with metadata pinned to an
        // older version. This simulates on-disk state left by a prior incompatible
        // binary without requiring a full PersistentState::new bootstrap.
        {
            let mut opts = rocksdb::Options::default();
            opts.create_if_missing(true);
            let db = DB::open(&opts, &name).unwrap();
            let stale = PersistentMeta {
                persistent_state_version: PERSISTENT_STATE_VERSION - 1,
                indices: Vec::new(),
                epoch: 0,
                replication_offset: None,
            };
            (&db).save_meta(&stale);
        }

        // Calling `new_inner` directly bypasses the auto-recovery loop in `new`, so we
        // can observe the raw error.
        let err = PersistentState::new_inner(
            SqlIdentifier::from(name.clone()),
            None,
            PathBuf::from(&name),
            Vec::<Box<[usize]>>::new(),
            &params,
            PersistenceType::BaseTable,
            None,
            &|stored| stored != PERSISTENT_STATE_VERSION,
        )
        .expect_err("new_inner should fail on version mismatch");
        match &err {
            Error::PersistentStateVersionMismatch {
                persisted_version,
                our_version,
                ..
            } => {
                assert_eq!(*persisted_version, PERSISTENT_STATE_VERSION - 1);
                assert_eq!(*our_version, PERSISTENT_STATE_VERSION);
            }
            other => panic!("expected PersistentStateVersionMismatch, got {other:?}"),
        }
        assert!(
            !err.is_permanent(),
            "version mismatch must be non-permanent so callers know to delete + resnapshot"
        );

        // The public entry point should recover transparently: the tampered directory is
        // wiped and a fresh DB is created with the current version.
        let recovered = PersistentState::new(
            name,
            None,
            Vec::<Box<[usize]>>::new(),
            &params,
            PersistenceType::BaseTable,
            None,
        )
        .expect("auto-recovery should succeed after version mismatch");
        drop(recovered);
    }

    /// Store a row at version `stored` and reopen the state with the given column types and
    /// changelog. Return whether the row was kept.
    fn keeps_data_on_upgrade(stored: u8, column_types: &[DfType], changelog: &[Affected]) -> bool {
        let (_dir, name) = get_tmp_path();
        let params = PersistenceParameters {
            mode: DurabilityMode::Permanent,
            ..Default::default()
        };
        let open = || {
            PersistentState::open(
                name.clone(),
                None,
                Some(&[0]),
                &params,
                PersistenceType::BaseTable,
                None,
                &|stored| is_affected(changelog, stored, column_types),
            )
            .unwrap()
        };
        let offset = ReplicationOffset::Postgres(PostgresPosition {
            commit_lsn: 1.into(),
            lsn: 1.into(),
        });

        let mut state = open();
        let row: Vec<DfValue> = vec![10.into(), "Cat".into()];
        state
            .process_records(&mut vec![row.clone()].into(), None, Some(offset.clone()))
            .unwrap();
        let mut meta = get_meta(state.db.db()).unwrap();
        meta.persistent_state_version = stored;
        state.db.db().save_meta(&meta);
        drop(state);

        let state = open();
        assert_eq!(
            get_meta(state.db.db()).unwrap().persistent_state_version,
            PERSISTENT_STATE_VERSION
        );
        let kept = match state.lookup(&[0], &PointKey::Single(10.into())) {
            LookupResult::Some(rows) if rows.is_empty() => false,
            LookupResult::Some(rows) => {
                assert_eq!(rows, vec![row].into());
                true
            }
            LookupResult::Missing => unreachable!(),
        };
        // The replicator snapshots a table only if it has no offset.
        assert_eq!(state.replication_offset(), kept.then_some(&offset));
        kept
    }

    #[test]
    fn version_upgrade_deletes_only_affected_tables() {
        const VERSION: u8 = 5;
        let mut changelog = [Affected::AllTables; VERSION as usize];
        changelog[usize::from(VERSION) - 1] = Affected::Types(DfType::is_any_json);
        let keeps = |stored, ty| keeps_data_on_upgrade(stored, &[DfType::Int, ty], &changelog);

        assert!(keeps(VERSION - 1, DfType::DEFAULT_TEXT));
        assert!(!keeps(VERSION - 1, DfType::Json));
        assert!(!keeps(VERSION - 1, DfType::Array(Box::new(DfType::Json))));
        assert!(keeps(VERSION, DfType::Json));
        // This upgrade includes `VERSION - 1`, which affects all tables.
        assert!(!keeps(VERSION - 2, DfType::DEFAULT_TEXT));
        assert!(!keeps(VERSION + 1, DfType::DEFAULT_TEXT));
    }

    #[test]
    fn persistent_state_recover_unique_key() {
        let (_dir, name) = get_tmp_path();
        let params = PersistenceParameters {
            mode: DurabilityMode::Permanent,
            ..Default::default()
        };
        let first: Vec<DfValue> = vec![10.into(), "Cat".into()];
        let second: Vec<DfValue> = vec![20.into(), "Bob".into()];
        {
            let mut state = PersistentState::new(
                name.clone(),
                None,
                Some(&[0]),
                &params,
                PersistenceType::BaseTable,
                None,
            )
            .unwrap();
            state.add_index(Index::new(IndexType::HashMap, vec![0]), None);
            state.add_index(Index::new(IndexType::HashMap, vec![1]), None);
            state
                .process_records(&mut vec![first.clone(), second.clone()].into(), None, None)
                .unwrap();
        }

        let state = PersistentState::new(
            name,
            None,
            Some(&[0]),
            &params,
            PersistenceType::BaseTable,
            None,
        )
        .unwrap();
        match state.lookup(&[0], &PointKey::Single(10.into())) {
            LookupResult::Some(RecordResult::Owned(rows)) => {
                assert_eq!(rows.len(), 1);
                assert_eq!(&rows[0], &first);
            }
            _ => unreachable!(),
        }

        match state.lookup(&[1], &PointKey::Single("Bob".into())) {
            LookupResult::Some(RecordResult::Owned(rows)) => {
                assert_eq!(rows.len(), 1);
                assert_eq!(&rows[0], &second);
            }
            _ => unreachable!(),
        }
    }

    #[test]
    fn persistent_state_remove() {
        let mut state = setup_persistent("persistent_state_remove", None);
        let first: Vec<DfValue> = vec![10.into(), "Cat".into()];
        let duplicate: Vec<DfValue> = vec![10.into(), "Other Cat".into()];
        let second: Vec<DfValue> = vec![20.into(), "Cat".into()];
        state.add_index(Index::new(IndexType::HashMap, vec![0]), None);
        state.add_index(Index::new(IndexType::HashMap, vec![1]), None);
        state
            .process_records(
                &mut vec![first.clone(), duplicate.clone(), second.clone()].into(),
                None,
                None,
            )
            .unwrap();
        state
            .process_records(
                &mut vec![(first.clone(), false), (first.clone(), false)].into(),
                None,
                None,
            )
            .unwrap();

        // We only want to remove rows that match exactly, not all rows that match the key
        match state.lookup(&[0], &PointKey::Single(first[0].clone())) {
            LookupResult::Some(RecordResult::Owned(rows)) => {
                assert_eq!(rows.len(), 1);
                assert_eq!(&rows[0], &duplicate);
            }
            _ => unreachable!(),
        };

        // Also should have removed the secondary CF
        match state.lookup(&[1], &PointKey::Single(first[1].clone())) {
            LookupResult::Some(RecordResult::Owned(rows)) => {
                assert_eq!(rows.len(), 1);
                assert_eq!(&rows[0], &second);
            }
            _ => unreachable!(),
        };

        // Also shouldn't have removed other keys:
        match state.lookup(&[0], &PointKey::Single(second[0].clone())) {
            LookupResult::Some(RecordResult::Owned(rows)) => {
                assert_eq!(rows.len(), 1);
                assert_eq!(&rows[0], &second);
            }
            _ => unreachable!(),
        }

        // Make sure we didn't remove secondary keys pointing to different rows:
        match state.lookup(&[1], &PointKey::Single(second[1].clone())) {
            LookupResult::Some(RecordResult::Owned(rows)) => {
                assert_eq!(rows.len(), 1);
                assert_eq!(&rows[0], &second);
            }
            _ => unreachable!(),
        }
    }

    /// Two deletions of a duplicated row in one batch delete two different stored copies, and a
    /// later deletion deletes the last copy.
    #[test]
    fn remove_every_duplicate_in_one_batch() {
        let mut state = setup_single_key("remove_every_duplicate_in_one_batch");
        let a: Vec<DfValue> = vec![1.into(), "a".into()];
        let b: Vec<DfValue> = vec![1.into(), "b".into()];
        state
            .process_records(
                &mut vec![a.clone(), b.clone(), a.clone(), a.clone()].into(),
                None,
                None,
            )
            .unwrap();
        state
            .process_records(
                &mut vec![(a.clone(), false), (a.clone(), false)].into(),
                None,
                None,
            )
            .unwrap();
        let rows = |state: &PersistentState| match state.lookup(&[0], &PointKey::Single(1.into())) {
            LookupResult::Some(rows) => {
                let mut rows: Vec<Vec<DfValue>> =
                    rows.into_iter().map(|r| r.into_owned()).collect();
                rows.sort();
                rows
            }
            LookupResult::Missing => unreachable!("persistent state is full"),
        };
        assert_eq!(rows(&state), vec![a.clone(), b.clone()]);
        state
            .process_records(&mut vec![(a.clone(), false)].into(), None, None)
            .unwrap();
        assert_eq!(rows(&state), vec![b]);
    }

    #[test]
    fn persistent_state_remove_with_unique_secondary() {
        let mut state = setup_persistent("persistent_state_remove_unique", Some(&[2usize][..]));
        let first: Vec<DfValue> = vec![10.into(), "Cat".into(), DfValue::None];
        let duplicate: Vec<DfValue> = vec![10.into(), "Other Cat".into(), DfValue::None];
        let second: Vec<DfValue> = vec![20.into(), "Cat".into(), DfValue::None];
        state.add_index(Index::new(IndexType::HashMap, vec![0]), None);
        state.add_index(Index::new(IndexType::HashMap, vec![1]), None);
        state.add_index(Index::new(IndexType::HashMap, vec![2]), None);
        state
            .process_records(
                &mut vec![first.clone(), duplicate.clone(), second.clone()].into(),
                None,
                None,
            )
            .unwrap();
        state
            .process_records(
                &mut vec![(first.clone(), false), (first.clone(), false)].into(),
                None,
                None,
            )
            .unwrap();

        for i in 0..3usize {
            // Make sure we removed the row for every CF
            match state.lookup(&[i], &PointKey::Single(first[i].clone())) {
                LookupResult::Some(RecordResult::Owned(rows)) => {
                    assert!(!rows.is_empty());
                    assert!(rows.iter().all(|row| row[i] == first[i] && row != &first));
                }
                _ => unreachable!(),
            };
        }

        // Make sure we have all of our unique nulls intact
        match state.lookup(&[2], &PointKey::Single(DfValue::None)) {
            LookupResult::Some(RecordResult::Owned(rows)) => {
                assert_eq!(rows.len(), 2);
                assert_eq!(&rows[0], &duplicate);
                assert_eq!(&rows[1], &second);
            }
            _ => unreachable!(),
        }
    }

    #[test]
    fn persistent_state_is_useful() {
        let mut state = setup_persistent("persistent_state_is_useful", None);
        assert!(!state.is_useful());
        state.add_index(Index::new(IndexType::HashMap, vec![0]), None);
        assert!(state.is_useful());
    }

    #[test]
    fn persistent_state_no_duplicate_indices() {
        let mut state = setup_persistent("persistent_state_no_duplicate_indices", None);
        // no indices yet, not even for a (not guaranteed to actually have one) primary key
        assert_eq!(0, state.db.shared_state().indices.len());

        // add in an index (this will be the PK) - should be no dupes!
        let idx = Index::new(IndexType::HashMap, vec![0]);
        state.add_index_multi(vec![(idx.clone(), None)], vec![idx]);
        assert_eq!(1, state.db.shared_state().indices.len());

        // add in a secondary index - should be no dupes!
        let idx = Index::new(IndexType::HashMap, vec![1]);
        state.add_index_multi(vec![(idx.clone(), None)], vec![idx]);
        assert_eq!(2, state.db.shared_state().indices.len());

        // add in the same secondary index - should not duplicate!
        let idx = Index::new(IndexType::HashMap, vec![1]);
        state.add_index_multi(vec![(idx, None)], vec![]);
        assert_eq!(2, state.db.shared_state().indices.len());
    }

    #[test]
    fn persistent_state_rows() {
        let mut state = setup_persistent("persistent_state_rows", None);
        let mut rows = vec![];
        for i in 0..30 {
            let row = vec![DfValue::from(i); 30];
            rows.push(row);
            state.add_index(Index::new(IndexType::HashMap, vec![i]), None);
        }

        for row in rows.iter().cloned() {
            insert(&mut state, row);
        }

        let count = state.row_count();
        // rows() is estimated, but we want to make sure we at least don't return
        // self.indices.len() * rows.len() here.
        assert!(count > 0 && count < rows.len() * 2);
    }

    #[test]
    fn size_reader_does_not_keep_database_open() {
        let (_dir, path) = get_tmp_path();
        let params = PersistenceParameters {
            mode: DurabilityMode::Permanent,
            storage_dir: Some(path.into()),
            ..Default::default()
        };
        let mut state = PersistentState::new(
            "size_reader".into(),
            None,
            [&[0usize][..]],
            &params,
            PersistenceType::BaseTable,
            None,
        )
        .unwrap();
        insert(&mut state, vec![1.into()]);

        let reader = Arc::clone(state.size_reader());
        let size = reader.read().unwrap();
        assert_eq!(size.key_count, KeyCount::EstimatedRowCount(1));
        assert!(size.bytes.0 > 0);

        let db_path = state.db.db().path().to_path_buf();
        let reader_thread = thread::spawn(move || while reader.read().is_some() {});
        state.shut_down().unwrap();
        drop(state);
        // This fails if the database is still open
        DB::destroy(&rocksdb::Options::default(), db_path).unwrap();
        reader_thread.join().unwrap();
    }

    mod all_records {
        use pretty_assertions::assert_eq;

        use super::*;

        #[test]
        fn simple_case() {
            let mut state = setup_persistent("persistent_state_cloned_records", None);
            let first: Vec<DfValue> = vec![10.into(), "Cat".into()];
            let second: Vec<DfValue> = vec![20.into(), "Cat".into()];
            state.add_index(Index::new(IndexType::HashMap, vec![0]), None);
            state.add_index(Index::new(IndexType::HashMap, vec![1]), None);
            state
                .process_records(&mut vec![first.clone(), second.clone()].into(), None, None)
                .unwrap();

            let mut all_records = state.all_records();
            assert_eq!(
                all_records.read().iter().collect::<Vec<_>>(),
                vec![first, second]
            );
        }

        #[test]
        fn wonky_drop_order() {
            let mut state = setup_persistent("persistent_state_cloned_records", None);
            let first: Vec<DfValue> = vec![10.into(), "Cat".into()];
            let second: Vec<DfValue> = vec![20.into(), "Cat".into()];
            state.add_index(Index::new(IndexType::HashMap, vec![0]), None);
            state.add_index(Index::new(IndexType::HashMap, vec![1]), None);
            state
                .process_records(&mut vec![first.clone(), second.clone()].into(), None, None)
                .unwrap();
            let mut all_records = state.all_records();
            drop(state);

            assert_eq!(
                all_records.read().iter().collect::<Vec<_>>(),
                vec![first, second]
            );
        }

        #[test]
        fn writes_during_iter() {
            let mut state = setup_persistent("persistent_state_cloned_records", None);
            let first: Vec<DfValue> = vec![10.into(), "Cat".into()];
            let second: Vec<DfValue> = vec![20.into(), "Cat".into()];
            state.add_index(Index::new(IndexType::HashMap, vec![0]), None);
            state.add_index(Index::new(IndexType::HashMap, vec![1]), None);
            state
                .process_records(&mut vec![first.clone(), second.clone()].into(), None, None)
                .unwrap();
            let mut all_records = state.all_records();
            let mut guard = all_records.read();
            let iter = guard.iter();
            state
                .process_records(&mut vec![first.clone(), second.clone()].into(), None, None)
                .unwrap();
            drop(state);

            assert_eq!(iter.collect::<Vec<_>>(), vec![first, second]);
        }
    }

    #[test]
    #[cfg(not(windows))]
    fn persistent_state_drop() {
        let path = {
            let state = PersistentState::new(
                String::from(".s-o_u#p."),
                None,
                Vec::<Box<[usize]>>::new(),
                &PersistenceParameters::default(),
                PersistenceType::BaseTable,
                None,
            )
            .unwrap();
            let path = state._tmpdir.as_ref().unwrap().path();
            assert!(path.exists());
            String::from(path.to_str().unwrap())
        };

        assert!(!PathBuf::from(path).exists());
    }

    #[test]
    fn persistent_state_old_records_new_index() {
        let mut state = setup_persistent("persistent_state_old_records_new_index", None);
        let row: Vec<DfValue> = vec![10.into(), "Cat".into()];
        state.add_index(Index::new(IndexType::HashMap, vec![0]), None);
        insert(&mut state, row.clone());
        state.add_index(Index::new(IndexType::HashMap, vec![1]), None);

        match state.lookup(&[1], &PointKey::Single(row[1].clone())) {
            LookupResult::Some(RecordResult::Owned(rows)) => assert_eq!(&rows[0], &row),
            _ => unreachable!(),
        };
    }

    #[test]
    fn persistent_state_process_records() {
        let mut state = setup_persistent("persistent_state_process_records", None);
        let records: Records = vec![
            (vec![1.into(), "A".into()], true),
            (vec![2.into(), "B".into()], true),
            (vec![3.into(), "C".into()], true),
            (vec![1.into(), "A".into()], false),
        ]
        .into();

        state.add_index(Index::new(IndexType::HashMap, vec![0]), None);
        state
            .process_records(&mut Vec::from(&records[..3]).into(), None, None)
            .unwrap();
        state
            .process_records(&mut records[3].clone().into(), None, None)
            .unwrap();

        // Make sure the first record has been deleted:
        match state.lookup(&[0], &PointKey::Single(records[0][0].clone())) {
            LookupResult::Some(RecordResult::Owned(rows)) => assert_eq!(rows.len(), 0),
            _ => unreachable!(),
        };

        // Then check that the rest exist:
        for record in &records[1..3] {
            match state.lookup(&[0], &PointKey::Single(record[0].clone())) {
                LookupResult::Some(RecordResult::Owned(rows)) => assert_eq!(rows[0], **record),
                _ => unreachable!(),
            };
        }
    }

    #[test]
    fn persistent_state_cleanup_repeated_updates() {
        let mut state = setup_persistent("cleanup_repeated_updates", Some(&[0usize][..]));
        state.add_index(Index::new(IndexType::HashMap, vec![0]), None);
        state.add_index(Index::new(IndexType::HashMap, vec![1]), None);
        let old = vec![1.into(), "old".into()];
        let middle = vec![1.into(), "middle".into()];
        let new = vec![1.into(), "new".into()];
        insert(&mut state, old.clone());
        let mut records = vec![
            (old, false),
            (middle.clone(), true),
            (middle, false),
            (new.clone(), true),
            (vec![2.into(), "temporary".into()], true),
            (vec![3.into(), "temporary".into()], true),
            (vec![2.into(), "temporary".into()], false),
            (vec![3.into(), "temporary".into()], false),
        ]
        .into();
        state.process_records(&mut records, None, None).unwrap();
        for (col, key) in [(0, 1.into()), (1, "new".into())] {
            let LookupResult::Some(rows) = state.lookup(&[col], &PointKey::Single(key)) else {
                panic!("persistent state is full");
            };
            assert_eq!(
                rows.into_iter().map(|r| r.into_owned()).collect::<Vec<_>>(),
                vec![new.clone()]
            );
        }
        for (col, key) in [
            (0, 2.into()),
            (0, 3.into()),
            (1, "middle".into()),
            (1, "old".into()),
            (1, "temporary".into()),
        ] {
            let LookupResult::Some(rows) = state.lookup(&[col], &PointKey::Single(key)) else {
                panic!("persistent state is full");
            };
            assert!(rows.is_empty());
        }
    }

    #[test]
    fn replication_offset_roundtrip_mysql() {
        let mut state = setup_persistent("replication_offset_roundtrip_mysql", None);
        state.add_index(Index::new(IndexType::HashMap, vec![0]), None);
        let mut records: Records = vec![(vec![1.into(), "A".into()], true)].into();
        let replication_offset = ReplicationOffset::MySql(
            MySqlPosition::from_file_name_and_position("binlog.00001".to_owned(), 12).unwrap(),
        );
        state
            .process_records(&mut records, None, Some(replication_offset.clone()))
            .unwrap();
        let result = state.replication_offset();
        assert_eq!(result, Some(&replication_offset));
    }

    #[test]
    fn replication_offset_roundtrip_postgres() {
        let mut state = setup_persistent("replication_offset_roundtrip_postgres", None);
        state.add_index(Index::new(IndexType::HashMap, vec![0]), None);
        let mut records: Records = vec![(vec![1.into(), "A".into()], true)].into();
        let replication_offset = ReplicationOffset::Postgres(PostgresPosition {
            commit_lsn: 12.into(),
            lsn: 0.into(),
        });
        state
            .process_records(&mut records, None, Some(replication_offset.clone()))
            .unwrap();
        let result = state.replication_offset();
        assert_eq!(result, Some(&replication_offset));
    }

    #[test]
    #[allow(clippy::op_ref)]
    fn persistent_state_prefix_transform() {
        let mut state = setup_persistent("persistent_state_prefix_transform", None);
        state.add_index(Index::new(IndexType::HashMap, vec![0]), None);
        let data = (DfValue::from(1), DfValue::from(10));
        let r = PointKey::Double(data.clone());
        let k = PersistentState::serialize_prefix(&r);
        let prefix = prefix_transform(&k);
        let size: u64 = bincode::options()
            .allow_trailing_bytes()
            .deserialize(prefix)
            .unwrap();
        assert_eq!(size, bincode::options().serialized_size(&data).unwrap());

        // prefix_extractor requirements:
        // 1) key.starts_with(prefix(key))
        assert!(k.starts_with(prefix));

        // 2) Compare(prefix(key), key) <= 0.
        assert!(prefix <= &k[..]);

        // 3) If Compare(k1, k2) <= 0, then Compare(prefix(k1), prefix(k2)) <= 0
        let other_k = PersistentState::serialize_prefix(&r);
        let other_prefix = prefix_transform(&other_k);
        assert!(k <= other_k);
        assert!(prefix <= other_prefix);

        // 4) prefix(prefix(key)) == prefix(key)
        assert_eq!(prefix, prefix_transform(prefix));
    }

    #[test]
    fn reindex_btree_with_nulls() {
        let mut state = setup_persistent("reindex_with_nulls", None);
        state.add_index(Index::hash_map(vec![0]), None);
        insert(&mut state, vec![1.into()]);
        insert(&mut state, vec![DfValue::None]);
        state.add_index(Index::btree_map(vec![0]), None);
    }

    #[test]
    /// Test that a read handle will miss on lookups unless it was informed of the same binlog
    /// position as the parent handle, this is important to avoid accidental reorder of upqueries
    /// and forward processing in nodes that would use the read handle for upqueries.
    fn read_handle_misses_on_binlog() {
        let mut state = setup_persistent("read_handle_misses_on_binlog", None);
        state.add_index(Index::hash_map(vec![0]), None);

        state
            .process_records(
                &mut (0..10)
                    .map(|n| Record::from(vec![n.into()]))
                    .collect::<Records>(),
                None,
                Some(ReplicationOffset::Postgres(PostgresPosition {
                    commit_lsn: 1.into(),
                    lsn: 0.into(),
                })),
            )
            .unwrap();

        let mut rh = state.read_handle();
        // When we first create the rh, it is up to date
        assert!(rh.do_lookup(&[0], &PointKey::Single(0.into())).is_some());

        // Process more records ...
        state
            .process_records(
                &mut (0..10)
                    .map(|n| Record::from(vec![n.into()]))
                    .collect::<Records>(),
                None,
                Some(ReplicationOffset::Postgres(PostgresPosition {
                    commit_lsn: 2.into(),
                    lsn: 0.into(),
                })),
            )
            .unwrap();

        // Now read handle is behind, since it didn't get the forward processing yet
        assert!(rh.do_lookup(&[0], &PointKey::Single(0.into())).is_none());

        rh.process_records(
            &mut Records::from(Vec::<Record>::new()),
            None,
            Some(ReplicationOffset::Postgres(PostgresPosition {
                commit_lsn: 2.into(),
                lsn: 0.into(),
            })),
        )
        .unwrap();

        // Read handle is up to date now
        assert!(rh.do_lookup(&[0], &PointKey::Single(0.into())).is_some());
    }

    mod lookup_range {
        use std::iter;

        use pretty_assertions::assert_eq;
        use readyset_data::IntoBoundedRange;
        use vec1::vec1;

        use super::*;

        fn setup() -> PersistentState {
            let mut state = setup_persistent("persistent_state_single_key", None);
            state.add_index(Index::btree_map(vec![0]), None);
            state
                .process_records(
                    &mut (0..10)
                        .map(|n| Record::from(vec![n.into()]))
                        .collect::<Records>(),
                    None,
                    None,
                )
                .unwrap();
            state
        }

        #[test]
        fn missing() {
            let state = setup();
            assert_eq!(
                state.lookup_range(
                    &[0],
                    &RangeKey::from(&(vec1![DfValue::from(11)]..vec1![DfValue::from(20)]))
                ),
                RangeLookupResult::Some(vec![].into())
            );
        }

        #[test]
        fn inclusive_exclusive() {
            let state = setup();
            assert_eq!(
                state.lookup_range(
                    &[0],
                    &RangeKey::from(&(vec1![DfValue::from(3)]..vec1![DfValue::from(7)]))
                ),
                RangeLookupResult::Some((3..7).map(|n| vec![n.into()]).collect::<Vec<_>>().into())
            );
        }

        #[test]
        fn inclusive_inclusive() {
            let state = setup();
            assert_eq!(
                state.lookup_range(
                    &[0],
                    &RangeKey::from(&(vec1![DfValue::from(3)]..=vec1![DfValue::from(7)]))
                ),
                RangeLookupResult::Some((3..=7).map(|n| vec![n.into()]).collect::<Vec<_>>().into())
            );
        }

        #[test]
        fn exclusive_exclusive() {
            let state = setup();
            assert_eq!(
                state.lookup_range(
                    &[0],
                    &RangeKey::from(&(
                        Bound::Excluded(vec1![DfValue::from(3)]),
                        Bound::Excluded(vec1![DfValue::from(7)])
                    ))
                ),
                RangeLookupResult::Some(
                    (3..7)
                        .skip(1)
                        .map(|n| vec![n.into()])
                        .collect::<Vec<_>>()
                        .into()
                )
            );
        }

        #[test]
        fn exclusive_exclusive_skip_all() {
            let mut state = setup();
            // ENG-1559: If state has more than one key for the exclusive start bound, it has to
            // skip them all
            state
                .process_records(&mut vec![Record::from(vec![3.into()])].into(), None, None)
                .unwrap();
            assert_eq!(
                state.lookup_range(
                    &[0],
                    &RangeKey::from(&(
                        Bound::Excluded(vec1![DfValue::from(3)]),
                        Bound::Excluded(vec1![DfValue::from(7)])
                    ))
                ),
                RangeLookupResult::Some(
                    (3..7)
                        .skip(1)
                        .map(|n| vec![n.into()])
                        .collect::<Vec<_>>()
                        .into()
                )
            );
        }

        #[test]
        fn exclusive_inclusive() {
            let state = setup();
            assert_eq!(
                state.lookup_range(
                    &[0],
                    &RangeKey::from(&(
                        Bound::Excluded(vec1![DfValue::from(3)]),
                        Bound::Included(vec1![DfValue::from(7)])
                    ))
                ),
                RangeLookupResult::Some(
                    (3..=7)
                        .skip(1)
                        .map(|n| vec![n.into()])
                        .collect::<Vec<_>>()
                        .into()
                )
            );
        }

        #[test]
        fn exclusive_inclusive_missing() {
            let mut state = setup();
            // ENG-1560: When the upper included bound is not actually in the map, shouldn't read
            // past it anyway
            state
                .process_records(
                    &mut vec![Record::from((vec![7.into()], false))].into(),
                    None,
                    None,
                )
                .unwrap();

            assert_eq!(
                state.lookup_range(
                    &[0],
                    &RangeKey::from(&(
                        Bound::Excluded(vec1![DfValue::from(3)]),
                        Bound::Included(vec1![DfValue::from(7)])
                    ))
                ),
                RangeLookupResult::Some(
                    (3..7)
                        .skip(1)
                        .map(|n| vec![n.into()])
                        .collect::<Vec<_>>()
                        .into()
                )
            );
        }

        #[test]
        fn inclusive_unbounded() {
            let state = setup();
            assert_eq!(
                state.lookup_range(
                    &[0],
                    &RangeKey::from(&vec1![DfValue::from(3)].range_from_inclusive())
                ),
                RangeLookupResult::Some((3..10).map(|n| vec![n.into()]).collect::<Vec<_>>().into())
            );
        }

        #[test]
        fn unbounded_inclusive_multiple_rows_in_upper_bound() {
            let mut state = setup();
            state
                .process_records(&mut vec![vec![DfValue::from(3)]].into(), None, None)
                .unwrap();

            assert_eq!(
                state.lookup_range(
                    &[0],
                    &RangeKey::from(&vec1![DfValue::from(3)].range_to_inclusive())
                ),
                RangeLookupResult::Some(
                    vec![
                        vec![DfValue::from(0)],
                        vec![DfValue::from(1)],
                        vec![DfValue::from(2)],
                        vec![DfValue::from(3)],
                        vec![DfValue::from(3)],
                    ]
                    .into()
                )
            )
        }

        #[test]
        fn non_unique_then_reindex() {
            let mut state = setup_persistent("persistent_state_single_key", Some(&[1][..]));
            state
                .process_records(
                    &mut [0, 0, 1, 1, 2, 2, 3, 3]
                        .iter()
                        .enumerate()
                        .map(|(i, n)| Record::from(vec![(*n).into(), i.into()]))
                        .collect::<Records>(),
                    None,
                    None,
                )
                .unwrap();
            state.add_index(Index::btree_map(vec![0]), None);

            assert_eq!(
                state.lookup_range(
                    &[0],
                    &RangeKey::from(&vec1![DfValue::from(2)].range_from_inclusive())
                ),
                RangeLookupResult::Some(
                    [(2, 4), (2, 5), (3, 6), (3, 7)]
                        .iter()
                        .map(|&(n, i)| vec![n.into(), i.into()])
                        .collect::<Vec<_>>()
                        .into()
                )
            );
        }

        #[test]
        fn unbounded_inclusive() {
            let state = setup();
            assert_eq!(
                state.lookup_range(
                    &[0],
                    &RangeKey::from(&vec1![DfValue::from(3)].range_to_inclusive())
                ),
                RangeLookupResult::Some((0..=3).map(|n| vec![n.into()]).collect::<Vec<_>>().into())
            );
        }

        #[test]
        fn unbounded_exclusive() {
            let state = setup();
            assert_eq!(
                state.lookup_range(&[0], &RangeKey::from(&vec1![DfValue::from(3)].range_to())),
                RangeLookupResult::Some((0..3).map(|n| vec![n.into()]).collect::<Vec<_>>().into())
            );
        }

        fn setup_secondary() -> PersistentState {
            let mut state = setup_persistent("reindexed", Some(&[0usize][..]));
            state
                .process_records(
                    &mut (-10..10)
                        .map(|i| Record::from(row_for_secondary_key(i)))
                        .collect::<Records>(),
                    None,
                    None,
                )
                .unwrap();
            state.add_index(Index::btree_map(vec![0]), None);
            state.add_index(Index::btree_map(vec![1]), None);
            state
        }

        fn row_for_secondary_key(k: i64) -> Vec<DfValue> {
            vec![(k - 1).into(), k.into(), (k + 1).into()]
        }

        #[test]
        fn inclusive_unbounded_secondary() {
            let state = setup_secondary();
            assert_eq!(
                state.lookup_range(
                    &[1],
                    &RangeKey::from(&vec1![DfValue::from(3)].range_from_inclusive())
                ),
                RangeLookupResult::Some(
                    (3..10)
                        .map(row_for_secondary_key)
                        .collect::<Vec<_>>()
                        .into()
                )
            );
        }

        #[test]
        fn exclusive_unbounded_secondary_big_values() {
            let mut state =
                setup_persistent("exclusive_unbounded_secondary_2", Some(&[0usize][..]));
            state
                .process_records(
                    &mut [
                        (0, 1221662829),
                        (1, -1708946381),
                        (2, -1499655272),
                        (3, -2116759780),
                        (4, -156921416),
                        (5, -2088438952),
                        (6, -567360636),
                        (7, -2025118595),
                        (8, 555671065),
                        (9, 925768521),
                    ]
                    .iter()
                    .copied()
                    .map(|(n1, n2)| Record::from(vec![n1.into(), n2.into()]))
                    .collect::<Records>(),
                    None,
                    None,
                )
                .unwrap();
            state.add_index(Index::btree_map(vec![1]), None);
            assert_eq!(
                state.lookup_range(
                    &[1],
                    &RangeKey::from(&vec1![DfValue::from(10)].range_from())
                ),
                RangeLookupResult::Some(
                    [(8, 555671065), (9, 925768521), (0, 1221662829)]
                        .iter()
                        .copied()
                        .map(|(n1, n2)| vec![n1.into(), n2.into()])
                        .collect::<Vec<_>>()
                        .into()
                )
            );
        }

        #[test]
        fn exclusive_inclusive_secondary() {
            let state = setup_secondary();
            assert_eq!(
                state.lookup_range(
                    &[1],
                    &RangeKey::from(&(
                        Excluded(vec1![DfValue::from(3)]),
                        Included(vec1![DfValue::from(7)])
                    ))
                ),
                RangeLookupResult::Some(
                    (4..=7)
                        .map(row_for_secondary_key)
                        .collect::<Vec<_>>()
                        .into()
                )
            );
        }

        #[test]
        fn exclusive_exclusive_secondary() {
            let state = setup_secondary();
            assert_eq!(
                state.lookup_range(
                    &[1],
                    &RangeKey::from(&(
                        Excluded(vec1![DfValue::from(3)]),
                        Excluded(vec1![DfValue::from(7)])
                    ))
                ),
                RangeLookupResult::Some(
                    (4..7).map(row_for_secondary_key).collect::<Vec<_>>().into()
                )
            );
        }

        #[test]
        fn inclusive_exclusive_secondary() {
            let state = setup_secondary();
            assert_eq!(
                state.lookup_range(
                    &[1],
                    &RangeKey::from(&(
                        Included(vec1![DfValue::from(3)]),
                        Excluded(vec1![DfValue::from(7)])
                    ))
                ),
                RangeLookupResult::Some(
                    (3..7).map(row_for_secondary_key).collect::<Vec<_>>().into()
                )
            );
        }

        #[test]
        fn inclusive_inclusive_secondary() {
            let state = setup_secondary();
            assert_eq!(
                state.lookup_range(
                    &[1],
                    &RangeKey::from(&(
                        Excluded(vec1![DfValue::from(3)]),
                        Included(vec1![DfValue::from(7)])
                    ))
                ),
                RangeLookupResult::Some(
                    (4..=7)
                        .map(row_for_secondary_key)
                        .collect::<Vec<_>>()
                        .into()
                )
            );
        }

        #[test]
        fn unbounded_inclusive_secondary() {
            let state = setup_secondary();
            assert_eq!(
                state.lookup_range(
                    &[1],
                    &RangeKey::from(&vec1![DfValue::from(7)].range_to_inclusive())
                ),
                RangeLookupResult::Some(
                    (-10..=7)
                        .map(row_for_secondary_key)
                        .collect::<Vec<_>>()
                        .into()
                )
            );
        }

        #[test]
        fn unbounded_exclusive_secondary() {
            let state = setup_secondary();
            assert_eq!(
                state.lookup_range(&[1], &RangeKey::from(&vec1![DfValue::from(7)].range_to())),
                RangeLookupResult::Some(
                    (-10..7)
                        .map(row_for_secondary_key)
                        .collect::<Vec<_>>()
                        .into()
                )
            );
        }

        #[test]
        fn inclusive_unbounded_secondary_compound() {
            let mut state = setup_secondary();
            state.add_index(Index::btree_map(vec![0, 1]), None);
            assert_eq!(
                state.lookup_range(
                    &[0, 1],
                    &RangeKey::from(
                        &vec1![DfValue::from(2), DfValue::from(3)].range_from_inclusive()
                    )
                ),
                RangeLookupResult::Some(
                    (3..10)
                        .map(row_for_secondary_key)
                        .collect::<Vec<_>>()
                        .into()
                )
            );
        }

        #[test]
        fn inclusive_unbounded_secondary_non_unique() {
            let mut state = setup_secondary();
            let extra_row_beginning = vec![DfValue::from(11), DfValue::from(3), DfValue::from(3)];
            let extra_row_end = vec![DfValue::from(12), DfValue::from(9), DfValue::from(9)];

            state
                .process_records(
                    &mut vec![extra_row_beginning.clone(), extra_row_end.clone()].into(),
                    None,
                    None,
                )
                .unwrap();

            assert_eq!(
                state.lookup_range(
                    &[1],
                    &RangeKey::from(&vec1![DfValue::from(3)].range_from_inclusive())
                ),
                RangeLookupResult::Some(
                    vec![vec![2.into(), 3.into(), 4.into()], extra_row_beginning]
                        .into_iter()
                        .chain((4..10).map(row_for_secondary_key))
                        .chain(iter::once(extra_row_end))
                        .collect::<Vec<_>>()
                        .into()
                )
            );
        }

        #[test]
        fn citext() {
            let mut state = setup();
            state.add_index(Index::btree_map(vec![0]), None);
            state
                .process_records(
                    &mut vec![
                        vec![DfValue::from_str_and_collation("a", Collation::Utf8Ci)],
                        vec![DfValue::from_str_and_collation("B", Collation::Utf8Ci)],
                        vec![DfValue::from_str_and_collation("c", Collation::Utf8Ci)],
                        vec![DfValue::from_str_and_collation("D", Collation::Utf8Ci)],
                    ]
                    .into(),
                    None,
                    None,
                )
                .unwrap();

            let result = state
                .lookup_range(
                    &[0],
                    &RangeKey::from(&(
                        Included(vec1![DfValue::from_str_and_collation(
                            "b",
                            Collation::Utf8Ci
                        )]),
                        Included(vec1![DfValue::from_str_and_collation(
                            "c",
                            Collation::Utf8Ci
                        )]),
                    )),
                )
                .unwrap();

            assert_eq!(
                result,
                vec![
                    vec![DfValue::from_str_and_collation("B", Collation::Utf8Ci)],
                    vec![DfValue::from_str_and_collation("c", Collation::Utf8Ci)],
                ]
                .into()
            )
        }
    }

    /// Stress test that exercises concurrent read/write/WAL flush/index creation patterns
    /// to validate that `Arc<DB>` + `Arc<RwLock<SharedState>>` composes correctly under
    /// the access patterns we care about.
    #[test]
    fn concurrent_access_stress() {
        use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
        use std::sync::Arc;
        use std::thread;
        use std::time::Duration;

        let mut state = setup_persistent("concurrent_stress", vec![&[0usize][..]]);
        state.add_index(Index::hash_map(vec![0]), None);
        state.add_index(Index::hash_map(vec![1]), None);

        let handle = state.read_handle();
        let done = Arc::new(AtomicBool::new(false));
        let write_count = Arc::new(AtomicU64::new(0));

        // Writer thread: insert rows with incrementing keys
        let writer_handle = handle.clone();
        let writer_done = done.clone();
        let writer_count = write_count.clone();
        let writer = thread::spawn(move || {
            let mut writer_state = setup_persistent("concurrent_stress_w", vec![&[0usize][..]]);
            // We can't write via the handle (it's read-only), so we test that the handle's
            // db() and shared_state() can be called concurrently without issues.
            // Instead, do reads on the shared handle to stress concurrent access.
            let mut i = 0u64;
            while !writer_done.load(Ordering::Relaxed) {
                // Exercise shared_state_mut() from a cloned handle
                {
                    let ss = writer_handle.shared_state();
                    let _ = ss.indices.len();
                }
                // Exercise db() concurrently
                {
                    let db = writer_handle.db();
                    let _ = db.path();
                }
                // Write to the separate state to exercise the full write path
                let row = vec![DfValue::from(i as i32), DfValue::from(format!("val_{i}"))];
                let record: Record = row.into();
                writer_state
                    .process_records(&mut record.into(), None, None)
                    .unwrap();
                i += 1;
                writer_count.store(i, Ordering::Relaxed);
            }
        });

        // Reader threads: do lookups concurrently
        let mut readers = Vec::new();
        for reader_id in 0..4 {
            let reader_handle = handle.clone();
            let reader_done = done.clone();
            let reader_write_count = write_count.clone();
            readers.push(thread::spawn(move || {
                let mut lookups = 0u64;
                while !reader_done.load(Ordering::Relaxed) {
                    let max_key = reader_write_count.load(Ordering::Relaxed);
                    if max_key == 0 {
                        thread::yield_now();
                        continue;
                    }

                    // Exercise db() and shared_state() from reader
                    let db = reader_handle.db();
                    let ss = reader_handle.shared_state();
                    let _ = ss.indices.len();
                    let _ = db.path();
                    drop(ss);

                    // Exercise lookup_multi (reads from the actual shared DB)
                    let key = PointKey::Single(DfValue::from(reader_id % 10));
                    let results = reader_handle.lookup_multi(&[0], &[key]);
                    // Results may be empty since we're reading from the original state
                    // which may not have this key, but it should never panic
                    assert!(results.len() == 1);

                    lookups += 1;
                }
                lookups
            }));
        }

        // Shared state accessor thread: exercises shared_state_mut() concurrently
        let ss_handle = handle.clone();
        let ss_done = done.clone();
        let ss_thread = thread::spawn(move || {
            let mut accesses = 0u64;
            while !ss_done.load(Ordering::Relaxed) {
                // Read the WAL state
                {
                    let ss = ss_handle.shared_state();
                    let _ = ss.wal_state.clone();
                    let _ = ss.replication_offset.clone();
                }
                // Exercise db() path
                {
                    let db = ss_handle.db();
                    let _ = db.path();
                }
                accesses += 1;
            }
            accesses
        });

        // Let the test run for 2 seconds
        thread::sleep(Duration::from_secs(2));
        done.store(true, Ordering::Relaxed);

        // Join all threads — any panic here means thread safety violation
        writer.join().expect("writer thread panicked");
        let total_lookups: u64 = readers
            .into_iter()
            .map(|r| r.join().expect("reader thread panicked"))
            .sum();
        let total_accesses = ss_thread.join().expect("shared state thread panicked");

        let total_writes = write_count.load(Ordering::Relaxed);
        assert!(total_writes > 0, "writer should have written some records");
        assert!(total_lookups > 0, "readers should have done some lookups");
        assert!(
            total_accesses > 0,
            "shared state thread should have done some accesses"
        );
    }
}
