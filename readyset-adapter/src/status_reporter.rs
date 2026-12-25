use std::path::Path;
use std::sync::Arc;

use crossbeam_skiplist::SkipSet;
use database_utils::{SharedUpstreamRegistry, UpstreamConfig};
use readyset_client::ReadySetHandle;
use readyset_client::consensus::{Authority, AuthorityControl};
use readyset_client::debug::stats::PersistentStats;
use readyset_client::status::{ReadySetControllerStatus, channel_suffix};
use readyset_common::host_info::{HostInfo, collect_host_info};
use readyset_util::logging::{ADAPTER_CONTROLLER_STATUS, rate_limit};
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;
use tracing::warn;

use crate::UpstreamDatabase;
use crate::backend::ConnectionInfo;
use crate::backend::noria_connector::{MetaVariable, QueryResult};
use crate::upstream_servers::{self, PickedServer};
use crate::utils::time_or_null;

#[derive(Debug, Serialize, Deserialize)]
pub struct ReadySetStatus {
    pub controller_status: Option<ReadySetControllerStatus>,
    pub upstream_reachable: Option<bool>,
    pub connection_count: usize,
    pub persistent_stats: Option<PersistentStats>,
    pub enabled_features: Vec<String>,
    pub host: HostInfo,
}

impl ReadySetStatus {
    pub(crate) fn into_json(self) -> String {
        serde_json::to_string(&self).unwrap_or_else(|_| "{}".to_string())
    }
}

impl ReadySetStatus {
    pub(crate) fn into_query_result(self) -> QueryResult<'static> {
        let mut status = Vec::new();
        status.push((
            "Database Connection".to_string(),
            match self.upstream_reachable {
                Some(true) => "Connected".to_string(),
                None | Some(false) => "Unreachable".to_string(),
            },
        ));

        status.push((
            "Connection Count".to_string(),
            self.connection_count.to_string(),
        ));

        let multiple_channels = self
            .controller_status
            .as_ref()
            .is_some_and(|status| status.channels.len() > 1);
        if let Some(controller_status) = self.controller_status {
            status.append(&mut Vec::<(String, String)>::from(controller_status));
        } else {
            status.push((
                "Readyset Controller Status".to_string(),
                "Unavailable".to_string(),
            ));
        }

        if let Some(stats) = self.persistent_stats {
            status.push((
                "Last started Controller".to_string(),
                time_or_null(stats.last_controller_startup),
            ));
            status.push((
                "Last completed snapshot".to_string(),
                time_or_null(stats.last_completed_snapshot),
            ));
            status.push((
                "Last started replication".to_string(),
                time_or_null(stats.last_started_replication),
            ));
            if let Some(err) = stats.last_replicator_error {
                let suffix = if multiple_channels {
                    channel_suffix(None)
                } else {
                    String::new()
                };
                status.push((format!("Last replicator error{suffix}"), err))
            }
            let mut catalog_errors: Vec<_> = stats.catalog_replicator_errors.into_iter().collect();
            catalog_errors.sort();
            for (catalog, err) in catalog_errors {
                status.push((
                    format!("Last replicator error{}", channel_suffix(Some(&catalog))),
                    err,
                ));
            }
        }

        if self.enabled_features.is_empty() {
            status.push(("Enabled Features".to_string(), "None".to_string()));
        } else {
            status.push((
                "Enabled Features".to_string(),
                self.enabled_features.join(", "),
            ));
        }

        let HostInfo {
            cpus,
            memory_bytes,
            disk_bytes,
            arch,
            os,
            kernel,
            container,
            numa_nodes,
        } = self.host;
        let gb = |bytes: u64| format!("{:.1} GB", bytes as f64 / 1_000_000_000.0);
        status.push(("Host CPUs".to_string(), cpus.to_string()));
        status.push(("Host Total Memory".to_string(), gb(memory_bytes)));
        status.push(("Host Total Disk".to_string(), gb(disk_bytes)));
        status.push(("Host Arch".to_string(), arch));
        status.push(("Host OS".to_string(), os));
        status.push(("Host Kernel".to_string(), kernel));
        status.push(("Host Container".to_string(), container.to_string()));
        status.push(("Host NUMA Nodes".to_string(), numa_nodes.to_string()));

        QueryResult::MetaVariables(status.into_iter().map(MetaVariable::from).collect())
    }
}

pub struct ReadySetStatusReporter<U>
where
    U: UpstreamDatabase,
{
    // We use an Arc-Mutex here because UpstreamDatabase::is_connected() needs mutable state and
    // the outer Backend/http server structs need this to be Clone. There is no chance for
    // deadlocks because a call to the sql extension ShowReadySetStatus does not call the http
    // version, the http one does not call the SQL one, and neither call themselves
    // recursively.
    inner: Arc<Mutex<ReadySetStatusReporterInner<U>>>,
}

// Auto impl isn't doing the right thing here for some reason with the Arc Clone
impl<U> Clone for ReadySetStatusReporter<U>
where
    U: UpstreamDatabase,
{
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<U> ReadySetStatusReporter<U>
where
    U: UpstreamDatabase,
{
    pub fn new(
        upstream_config: UpstreamConfig,
        upstream_registry: Option<Arc<SharedUpstreamRegistry>>,
        rs_handle: Option<ReadySetHandle>,
        connections: Arc<SkipSet<ConnectionInfo>>,
        authority: Arc<Authority>,
        enabled_features: Vec<String>,
        disk_path: &Path,
    ) -> Self {
        let upstream_config =
            (!upstream_config.upstream_db_url.is_empty()).then_some(upstream_config);
        let inner = Arc::new(Mutex::new(ReadySetStatusReporterInner {
            upstream: None,
            upstream_config,
            upstream_registry,
            rs_handle,
            connections,
            authority,
            enabled_features,
            host: collect_host_info(disk_path),
        }));
        Self { inner }
    }

    /// Takes a write lock of [`ReadySetStatusReporterInner`] and generates a [`ReadySetStatus`]
    pub async fn report_status(&self) -> ReadySetStatus {
        let mut inner = self.inner.lock().await;
        inner.report_status().await
    }
}

/// [`ReadySetStatusReporterInner`] is responsible for aggregating status-related information from
/// various sources and generating a [`ReadySetStatus`].
struct ReadySetStatusReporterInner<U> {
    /// The reporter's own upstream connection, paired with the server it was picked from.
    pub(crate) upstream: Option<(U, PickedServer)>,
    pub(crate) upstream_config: Option<UpstreamConfig>,
    /// Shared health and connection counts for the upstream server list.
    pub(crate) upstream_registry: Option<Arc<SharedUpstreamRegistry>>,
    /// A handle to the ReadySet controller, for making controller rpc calls to obtain
    /// a [`ReadySetControllerStatus`]
    pub(crate) rs_handle: Option<ReadySetHandle>,
    /// A set of current connections, shared with backends--used to report connection count
    pub(crate) connections: Arc<SkipSet<ConnectionInfo>>,
    /// A shared handle to the Authority, used for reading persistent_stats for /readyset_status
    pub(crate) authority: Arc<Authority>,
    /// Enabled features to display in status
    pub(crate) enabled_features: Vec<String>,
    /// Static host facts (CPU, memory, disk, NUMA, OS), collected once at startup
    pub(crate) host: HostInfo,
}

impl<U> ReadySetStatusReporterInner<U>
where
    U: UpstreamDatabase,
{
    async fn report_status(&mut self) -> ReadySetStatus {
        let controller_status = match self.rs_handle {
            None => None,
            Some(ref mut handle) => match handle.status().await {
                Ok(status) => Some(status),
                Err(error) => {
                    rate_limit(
                        true,
                        ADAPTER_CONTROLLER_STATUS,
                        || warn!(%error, "Could not fetch the controller status"),
                    );
                    None
                }
            },
        };
        let persistent_stats = self.authority.persistent_stats().await.unwrap_or_default();

        ReadySetStatus {
            controller_status,
            upstream_reachable: self.upstream_reachable().await,
            connection_count: self.connections.len(),
            persistent_stats,
            enabled_features: self.enabled_features.clone(),
            host: self.host.clone(),
        }
    }

    async fn upstream_reachable(&mut self) -> Option<bool> {
        let config = self.upstream_config.clone()?;

        if let Some((upstream, _)) = self.upstream.as_mut()
            && upstream.is_connected().await.unwrap_or(false)
        {
            return Some(true);
        }

        // Pick again, so one dead server does not mark the whole upstream unreachable.
        let registry = upstream_servers::registry_for(self.upstream_registry.as_deref(), &config)?;
        match upstream_servers::connect_picked::<U>(&registry, &config, None, None, None, false)
            .await
        {
            Ok((mut upstream, picked)) => {
                let reachable = upstream.is_connected().await.unwrap_or(false);
                self.upstream = Some((upstream, picked));
                Some(reachable)
            }
            Err(e) => {
                warn!("Unable to re-establish connection to Upstream: {}", e);
                None
            }
        }
    }
}
