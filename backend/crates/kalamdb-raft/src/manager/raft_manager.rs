//! Raft Manager - Central orchestration for all Raft groups
//!
//! Manages N Raft groups (configurable shards):
//! - Meta: Unified metadata (namespaces, tables, storages, users, jobs)
//! - DataUserShard(0..N): User table data shards (default 32)
//! - DataSharedShard(0..M): Shared table data shards (default 1)

use std::{
    collections::{BTreeSet, HashMap},
    net::{IpAddr, SocketAddr, ToSocketAddrs},
    sync::Arc,
    time::Duration,
};

use kalamdb_commons::{
    models::{NodeId, TableId, TransactionId},
    TableType,
};
use kalamdb_server_auth::RpcCaller;
use kalamdb_sharding::ShardRouter;
use kalamdb_store::{raft_storage::RAFT_PARTITION_NAME, Partition, StorageBackend};
use kalamdb_transactions::StagedMutation;
use openraft::{Instant as _, RaftMetrics};
use parking_lot::RwLock;
use tonic::transport::{Certificate, ClientTlsConfig, Identity};

use crate::{
    manager::{config::RaftManagerConfig, raft_group::GroupServer, RaftGroup},
    network::{
        cluster_service::{cluster_client::ClusterServiceClient, PingRequest},
        RaftNetworkFactory,
    },
    state_machine::{
        KalamStateMachine, MetaStateMachine, SharedDataStateMachine, UserDataStateMachine,
    },
    storage::{KalamNode, KalamTypeConfig},
    GroupId, RaftError,
};

const RPC_CLUSTER_ID_HEADER: &str = "x-kalamdb-cluster-id";
const RPC_NODE_ID_HEADER: &str = "x-kalamdb-node-id";

type MetaGroup = Arc<RaftGroup<MetaStateMachine>>;
type UserDataGroup = Arc<RaftGroup<UserDataStateMachine>>;
type SharedDataGroup = Arc<RaftGroup<SharedDataStateMachine>>;
type PersistentGroupSet = (MetaGroup, Vec<UserDataGroup>, Vec<SharedDataGroup>);

/// Information about a snapshot operation result
#[derive(Debug, Clone)]
pub struct SnapshotInfo {
    /// The Raft group ID
    pub group_id: GroupId,
    /// The snapshot index (if available)
    pub snapshot_index: Option<u64>,
    /// Whether the snapshot was triggered successfully
    pub success: bool,
    /// Error message if the snapshot failed
    pub error: Option<String>,
}

/// Information about a cluster action result
#[derive(Debug, Clone)]
pub struct ClusterActionResult {
    /// The Raft group ID
    pub group_id: GroupId,
    /// Whether the action was successful
    pub success: bool,
    /// Error message if the action failed
    pub error: Option<String>,
}

/// Summary of all snapshots in the cluster
#[derive(Debug, Clone)]
pub struct SnapshotsSummary {
    /// Total number of Raft groups
    pub total_groups: usize,
    /// Number of groups with snapshots
    pub groups_with_snapshots: usize,
    /// Directory where snapshots are stored
    pub snapshots_dir: String,
    /// Details for each group
    pub group_details: Vec<(GroupId, Option<u64>)>,
}

#[derive(Debug, Clone, Copy)]
enum ClusterAction {
    TriggerElection,
    PurgeLogs { upto: u64 },
    TransferLeadership { target_node_id: NodeId },
    StepDown,
}

/// Central manager for all Raft groups
///
/// Orchestrates:
/// - Group lifecycle (creation, startup, shutdown)
/// - Command routing to correct group
/// - Leader tracking and forwarding
pub struct RaftManager {
    /// This node's ID
    node_id: NodeId,

    /// Unified metadata group (namespaces, tables, storages, users, jobs)
    meta: Arc<RaftGroup<MetaStateMachine>>,

    /// User data shards (configurable, default 32)
    user_data_shards: Vec<Arc<RaftGroup<UserDataStateMachine>>>,

    /// Shared data shards (configurable, default 1)
    shared_data_shards: Vec<Arc<RaftGroup<SharedDataStateMachine>>>,

    /// Dedicated transport for non-Raft cluster RPCs such as SQL forwarding
    /// and diagnostics. Raft groups keep their own shared consensus pool.
    cluster_network_factory: RaftNetworkFactory,

    /// Whether the manager has been started
    started: RwLock<bool>,

    /// Cluster configuration
    config: RaftManagerConfig,

    /// Nodes known at runtime, including dynamically joined nodes.
    runtime_peers: RwLock<HashMap<NodeId, KalamNode>>,

    /// Number of user shards (cached from config)
    user_shards_count: u32,

    /// Number of shared shards (cached from config)
    shared_shards_count: u32,

    /// Handle to the background cluster initialization task
    cluster_init_handle: RwLock<Option<tokio::task::JoinHandle<()>>>,

    /// One progress watch set per group, created when the group starts.
    /// A SQL query reads the cached snapshot and does not call `watch_*`.
    progress: RwLock<HashMap<GroupId, GroupProgressSource>>,
}

/// Commit, flush, and apply indexes for one Raft group.
///
/// Every index in a snapshot comes from that group. Lag is the cluster commit
/// index minus the applied index of the same group.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupProgressSnapshot {
    /// Quorum commit index (`watch_commit_progress`, else metrics cluster commit).
    pub committed: Option<u64>,
    /// This node's local commit index.
    pub local_committed: Option<u64>,
    /// Last log index flushed by `watch_log_progress`.
    pub flushed: Option<u64>,
    /// Last applied index from `watch_apply_progress`.
    pub applied: Option<u64>,
    /// Last persisted snapshot index from `watch_snapshot_progress`.
    pub snapshot: Option<u64>,
    /// `committed - applied` for this group. Unknown when commit is unknown.
    pub lag: Option<u64>,
}

struct WatchedIndexes {
    committed: Option<u64>,
    flushed: Option<u64>,
    applied: Option<u64>,
    snapshot: Option<u64>,
}

/// The five OpenRaft progress watches for one group.
struct GroupProgressSource {
    read: Box<dyn Fn() -> WatchedIndexes + Send + Sync>,
}

impl GroupProgressSource {
    fn from_raft<SM>(raft: &crate::manager::raft_group::RaftInstance<SM>) -> Self
    where
        SM: KalamStateMachine + Send + Sync + 'static,
    {
        let log = parking_lot::Mutex::new(raft.watch_log_progress());
        let vote = parking_lot::Mutex::new(raft.watch_vote_progress());
        let commit = parking_lot::Mutex::new(raft.watch_commit_progress());
        let apply = parking_lot::Mutex::new(raft.watch_apply_progress());
        let snapshot = parking_lot::Mutex::new(raft.watch_snapshot_progress());
        Self {
            read: Box::new(move || {
                let _vote = vote.lock().get();
                WatchedIndexes {
                    committed: commit.lock().get().as_ref().map(|id| id.index),
                    flushed: log
                        .lock()
                        .get()
                        .and_then(|point| point.last_log_id.as_ref().map(|id| id.index)),
                    applied: apply.lock().get().as_ref().map(|id| id.index),
                    snapshot: snapshot.lock().get().as_ref().map(|id| id.index),
                }
            }),
        }
    }
}

impl GroupProgressSnapshot {
    fn from_metrics_and_watch(
        metrics: &RaftMetrics<KalamTypeConfig>,
        watched: Option<&WatchedIndexes>,
    ) -> Self {
        let committed = watched
            .and_then(|watched| watched.committed)
            .or_else(|| metrics.cluster_committed.as_ref().map(|id| id.index));
        let local_committed = metrics.local_committed.as_ref().map(|id| id.index);
        let flushed = watched.and_then(|watched| watched.flushed);
        let applied = watched
            .and_then(|watched| watched.applied)
            .or_else(|| metrics.last_applied.as_ref().map(|id| id.index));
        let snapshot = watched.and_then(|watched| watched.snapshot);
        let lag = committed.map(|commit| commit.saturating_sub(applied.unwrap_or(0)));
        Self {
            committed,
            local_committed,
            flushed,
            applied,
            snapshot,
            lag,
        }
    }
}

impl std::fmt::Debug for RaftManager {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RaftManager")
            .field("node_id", &self.node_id)
            .field("started", &*self.started.read())
            .field("user_data_shards", &self.user_data_shards.len())
            .field("shared_data_shards", &self.shared_data_shards.len())
            .finish_non_exhaustive()
    }
}

// Module-level helper functions for adding nodes to Raft groups
// These are shared by both add_node() and add_node_with_groups()

/// Add a node as a learner to a Raft group and wait for it to catch up
async fn add_learner_and_wait<SM: KalamStateMachine + Send + Sync + 'static>(
    group: &Arc<RaftGroup<SM>>,
    node_id: NodeId,
    node: &KalamNode,
    timeout: Duration,
) -> Result<(), RaftError> {
    if !group.is_leader() {
        return Err(RaftError::not_leader(
            group.group_id().to_string(),
            group.current_leader().map(|id| id.as_u64()),
        ));
    }
    group.add_learner(node_id, node.clone()).await?;
    group.wait_for_learner_catchup(node_id, timeout).await?;
    Ok(())
}

/// Promote a learner node to a voting member of the Raft group
async fn promote_learner<SM: KalamStateMachine + Send + Sync + 'static>(
    group: &Arc<RaftGroup<SM>>,
    node_id: NodeId,
) -> Result<(), RaftError> {
    group.promote_learner(node_id).await
}

impl RaftManager {
    fn configured_peers_summary(&self) -> String {
        self.config
            .peers
            .iter()
            .map(|peer| {
                format!("node {} (rpc={}, api={})", peer.node_id, peer.rpc_addr, peer.api_addr)
            })
            .collect::<Vec<_>>()
            .join(", ")
    }

    /// Create a new Raft manager with in-memory storage (for testing or standalone mode)
    pub fn new(config: RaftManagerConfig) -> Self {
        let user_shards_count = config.user_shards;
        let shared_shards_count = config.shared_shards;
        let channel_pool = RaftNetworkFactory::new_channel_pool();
        let cluster_network_factory = RaftNetworkFactory::new(GroupId::Meta);

        // Create unified meta group
        let meta = Arc::new(RaftGroup::new_with_channel_pool(
            GroupId::Meta,
            MetaStateMachine::new(),
            Arc::clone(&channel_pool),
        ));

        // Create user data shards (configurable)
        let user_data_shards: Vec<_> = (0..user_shards_count)
            .map(|shard_id| {
                Arc::new(RaftGroup::new_with_channel_pool(
                    GroupId::DataUserShard(shard_id),
                    UserDataStateMachine::new(shard_id),
                    Arc::clone(&channel_pool),
                ))
            })
            .collect();

        // Create shared data shards (configurable)
        let shared_data_shards: Vec<_> = (0..shared_shards_count)
            .map(|shard_id| {
                Arc::new(RaftGroup::new_with_channel_pool(
                    GroupId::DataSharedShard(shard_id),
                    SharedDataStateMachine::new(shard_id),
                    Arc::clone(&channel_pool),
                ))
            })
            .collect();

        Self {
            node_id: config.node_id,
            meta,
            user_data_shards,
            shared_data_shards,
            cluster_network_factory,
            started: RwLock::new(false),
            config,
            runtime_peers: RwLock::new(HashMap::new()),
            user_shards_count,
            shared_shards_count,
            cluster_init_handle: RwLock::new(None),
            progress: RwLock::new(HashMap::new()),
        }
    }

    /// Create a new Raft manager with persistent storage
    ///
    /// This mode persists Raft log entries, votes, and metadata to durable storage.
    /// On restart, state is recovered from the persistent store.
    ///
    /// The `raft_data` partition will be created if it doesn't exist.
    pub fn new_persistent(
        config: RaftManagerConfig,
        backend: Arc<dyn StorageBackend>,
        snapshots_dir: std::path::PathBuf,
    ) -> Result<Self, RaftError> {
        let user_shards_count = config.user_shards;
        let shared_shards_count = config.shared_shards;
        let channel_pool = RaftNetworkFactory::new_channel_pool();
        let cluster_network_factory = RaftNetworkFactory::new(GroupId::Meta);

        // Ensure the raft_data partition exists
        let partition = Partition::new(RAFT_PARTITION_NAME);
        if !backend.partition_exists(&partition) {
            backend.create_partition(&partition).map_err(|e| {
                RaftError::Storage(format!("Failed to create raft partition: {}", e))
            })?;
        }

        std::fs::create_dir_all(&snapshots_dir).map_err(|e| {
            RaftError::Storage(format!(
                "Failed to create snapshots directory {}: {}",
                snapshots_dir.display(),
                e
            ))
        })?;

        // Recover persisted Raft state for every group in parallel. Each group reads its
        // own partition keys independently, so startup scales with shard count on restart.
        let recovery_start = std::time::Instant::now();
        fn join_recovery<T>(
            join_result: std::thread::Result<Result<T, RaftError>>,
            label: &str,
        ) -> Result<T, RaftError> {
            join_result.map_err(|e| {
                RaftError::Internal(format!("{label} recovery thread panicked: {e:?}"))
            })?
        }

        const MAX_RECOVERY_THREADS: usize = 4;

        let (meta, user_data_shards, shared_data_shards) =
            std::thread::scope(|scope| -> Result<PersistentGroupSet, RaftError> {
                let meta_handle = scope.spawn({
                    let backend = backend.clone();
                    let snapshots_dir = snapshots_dir.clone();
                    let channel_pool = Arc::clone(&channel_pool);
                    move || {
                        RaftGroup::new_persistent_with_channel_pool(
                            GroupId::Meta,
                            MetaStateMachine::new(),
                            backend,
                            snapshots_dir,
                            channel_pool,
                        )
                    }
                });

                let shard_workers = (user_shards_count as usize + shared_shards_count as usize)
                    .clamp(1, MAX_RECOVERY_THREADS.saturating_sub(1).max(1));
                let user_ids: Vec<u32> = (0..user_shards_count).collect();
                let user_chunk_size = user_ids.len().div_ceil(shard_workers).max(1);
                let user_handles: Vec<_> = user_ids
                    .chunks(user_chunk_size)
                    .map(|chunk| {
                        let chunk = chunk.to_vec();
                        let backend = backend.clone();
                        let snapshots_dir = snapshots_dir.clone();
                        let channel_pool = Arc::clone(&channel_pool);
                        scope.spawn(move || -> Result<Vec<UserDataGroup>, RaftError> {
                            chunk
                                .into_iter()
                                .map(|shard_id| {
                                    RaftGroup::new_persistent_with_channel_pool(
                                        GroupId::DataUserShard(shard_id),
                                        UserDataStateMachine::new(shard_id),
                                        backend.clone(),
                                        snapshots_dir.clone(),
                                        Arc::clone(&channel_pool),
                                    )
                                    .map(Arc::new)
                                })
                                .collect()
                        })
                    })
                    .collect();

                let shared_ids: Vec<u32> = (0..shared_shards_count).collect();
                let shared_chunk_size = shared_ids.len().div_ceil(shard_workers).max(1);
                let shared_handles: Vec<_> = shared_ids
                    .chunks(shared_chunk_size)
                    .map(|chunk| {
                        let chunk = chunk.to_vec();
                        let backend = backend.clone();
                        let snapshots_dir = snapshots_dir.clone();
                        let channel_pool = Arc::clone(&channel_pool);
                        scope.spawn(move || -> Result<Vec<SharedDataGroup>, RaftError> {
                            chunk
                                .into_iter()
                                .map(|shard_id| {
                                    RaftGroup::new_persistent_with_channel_pool(
                                        GroupId::DataSharedShard(shard_id),
                                        SharedDataStateMachine::new(shard_id),
                                        backend.clone(),
                                        snapshots_dir.clone(),
                                        Arc::clone(&channel_pool),
                                    )
                                    .map(Arc::new)
                                })
                                .collect()
                        })
                    })
                    .collect();

                let meta = Arc::new(join_recovery(meta_handle.join(), "meta")?);
                let mut user_data_shards = Vec::with_capacity(user_shards_count as usize);
                for (batch_idx, handle) in user_handles.into_iter().enumerate() {
                    let batch =
                        join_recovery(handle.join(), &format!("user shard batch {batch_idx}"))?;
                    user_data_shards.extend(batch);
                }
                let mut shared_data_shards = Vec::with_capacity(shared_shards_count as usize);
                for (batch_idx, handle) in shared_handles.into_iter().enumerate() {
                    let batch =
                        join_recovery(handle.join(), &format!("shared shard batch {batch_idx}"))?;
                    shared_data_shards.extend(batch);
                }

                Ok((meta, user_data_shards, shared_data_shards))
            })?;

        log::debug!(
            "Created RaftManager with persistent storage: {} user shards, {} shared shards \
             (recovery {:.2}ms)",
            user_shards_count,
            shared_shards_count,
            recovery_start.elapsed().as_secs_f64() * 1000.0
        );

        Ok(Self {
            meta,
            node_id: config.node_id,
            user_data_shards,
            shared_data_shards,
            cluster_network_factory,
            started: RwLock::new(false),
            config,
            runtime_peers: RwLock::new(HashMap::new()),
            user_shards_count,
            shared_shards_count,
            cluster_init_handle: RwLock::new(None),
            progress: RwLock::new(HashMap::new()),
        })
    }

    /// Get this node's ID
    pub fn node_id(&self) -> NodeId {
        self.node_id
    }

    /// Get OpenRaft metrics for the Meta group
    pub fn meta_metrics(&self) -> Option<RaftMetrics<KalamTypeConfig>> {
        self.meta.metrics()
    }

    /// Milliseconds since this group's last quorum ack.
    ///
    /// Absent when the group has no metrics or the leader has not recorded an ack.
    pub fn quorum_ack_age_ms(&self, group_id: crate::GroupId) -> Option<u64> {
        self.group_metrics(group_id).and_then(|metrics| {
            metrics
                .last_quorum_acked
                .as_ref()
                .map(|acked| acked.elapsed().as_millis() as u64)
        })
    }

    /// Get OpenRaft metrics for a specific Raft group (if started)
    pub fn group_metrics(&self, group_id: crate::GroupId) -> Option<RaftMetrics<KalamTypeConfig>> {
        match group_id {
            crate::GroupId::Meta => self.meta.metrics(),
            crate::GroupId::DataUserShard(shard) if shard < self.user_shards_count => {
                self.user_data_shards[shard as usize].metrics()
            },
            crate::GroupId::DataSharedShard(shard) if shard < self.shared_shards_count => {
                self.shared_data_shards[shard as usize].metrics()
            },
            _ => None,
        }
    }

    fn cache_group_progress<SM>(&self, group_id: GroupId, group: &RaftGroup<SM>)
    where
        SM: KalamStateMachine + Send + Sync + 'static,
    {
        let Some(raft) = group.raft() else {
            return;
        };
        self.progress.write().insert(group_id, GroupProgressSource::from_raft(&raft));
    }

    /// Cached commit, flush, and apply indexes for one group.
    ///
    /// The OpenRaft progress watches are created once in [`Self::start`]. This
    /// read does not call `watch_*`.
    pub fn group_progress(&self, group_id: GroupId) -> Option<GroupProgressSnapshot> {
        let metrics = self.group_metrics(group_id)?;
        let progress = self.progress.read();
        let watched = progress.get(&group_id).map(|source| (source.read)());
        Some(GroupProgressSnapshot::from_metrics_and_watch(&metrics, watched.as_ref()))
    }

    /// Wait until the local replica has applied every log entry already known
    /// for a Raft group.
    pub async fn wait_for_local_apply_barrier(
        &self,
        group_id: GroupId,
        timeout: std::time::Duration,
    ) -> Result<u64, RaftError> {
        match group_id {
            GroupId::Meta => self.meta.wait_for_local_apply_barrier(timeout).await,
            GroupId::DataUserShard(shard) if shard < self.user_shards_count => {
                self.user_data_shards[shard as usize]
                    .wait_for_local_apply_barrier(timeout)
                    .await
            },
            GroupId::DataSharedShard(shard) if shard < self.shared_shards_count => {
                self.shared_data_shards[shard as usize]
                    .wait_for_local_apply_barrier(timeout)
                    .await
            },
            _ => Err(RaftError::GroupNotFound(group_id.to_string())),
        }
    }

    /// Check if the manager has been started
    pub fn is_started(&self) -> bool {
        *self.started.read()
    }

    /// Start all Raft groups
    ///
    /// This initializes all Raft groups and begins participating in consensus.
    pub async fn start(&self) -> Result<(), RaftError> {
        if self.is_started() {
            log::warn!("RaftManager already started, skipping");
            return Ok(());
        }

        log::debug!(
            "[CLUSTER] Node {} starting Raft services (rpc={}, api={})",
            self.node_id,
            self.config.rpc_addr,
            self.config.api_addr
        );
        if self.config.peers.is_empty() {
            log::debug!("[CLUSTER] No other configured cluster nodes");
        } else {
            log::info!(
                "[CLUSTER] Other configured cluster nodes ({}): {}",
                self.config.peers.len(),
                self.configured_peers_summary()
            );
        }

        // Register this node for leader forwarding (covers self-forward when leader detection
        // lags).
        self.cluster_network_factory
            .configure_rpc_tls(&self.config.rpc_tls, &self.config.peers)?;
        self.register_peer(
            self.node_id,
            self.config.rpc_addr.clone(),
            self.config.api_addr.clone(),
        );

        // Register peers from config
        log::debug!("Registering {} peers...", self.config.peers.len());
        for peer in &self.config.peers {
            self.register_peer(peer.node_id, peer.rpc_addr.clone(), peer.api_addr.clone());
        }

        // Start Meta, User, and Shared Raft groups concurrently to avoid linear
        // O(num_shards) startup/recovery latency.
        log::debug!(
            "Starting {} Raft group(s) concurrently (1 meta, {} user, {} shared)...",
            self.group_count(),
            self.user_data_shards.len(),
            self.shared_data_shards.len()
        );
        let mut start_tasks = tokio::task::JoinSet::new();
        {
            let meta = Arc::clone(&self.meta);
            let node_id = self.node_id;
            let config = self.config.clone();
            start_tasks.spawn(async move { meta.start(node_id, &config).await });
        }
        for shard in &self.user_data_shards {
            let shard = Arc::clone(shard);
            let node_id = self.node_id;
            let config = self.config.clone();
            start_tasks.spawn(async move { shard.start(node_id, &config).await });
        }
        for shard in &self.shared_data_shards {
            let shard = Arc::clone(shard);
            let node_id = self.node_id;
            let config = self.config.clone();
            start_tasks.spawn(async move { shard.start(node_id, &config).await });
        }
        while let Some(joined) = start_tasks.join_next().await {
            joined
                .map_err(|e| RaftError::Internal(format!("Raft group start task failed: {e}")))??;
        }

        self.cache_group_progress(GroupId::Meta, &self.meta);
        for (i, shard) in self.user_data_shards.iter().enumerate() {
            self.cache_group_progress(GroupId::DataUserShard(i as u32), shard);
        }
        for (i, shard) in self.shared_data_shards.iter().enumerate() {
            self.cache_group_progress(GroupId::DataSharedShard(i as u32), shard);
        }

        // Mark as started
        {
            let mut started = self.started.write();
            *started = true;
        }

        log::debug!(
            "✓ Raft cluster started: {} groups on node {}",
            self.group_count(),
            self.node_id
        );
        Ok(())
    }

    /// Initialize the cluster (call on first node only)
    ///
    /// This bootstraps all Raft groups with initial membership containing this node.
    pub async fn initialize_cluster(&self) -> Result<(), RaftError> {
        if !self.is_started() {
            return Err(RaftError::NotStarted("RaftManager not started".to_string()));
        }

        // IMPORTANT:
        // - OpenRaft cluster initialization is a one-time operation.
        // - On restart, a node should NOT re-run initialize() or membership changes.
        //
        // We detect if this is a restart by checking if we have persisted Raft state
        // in the storage layer. This is more reliable than checking OpenRaft metrics
        // because metrics may not be immediately available after Raft::new().
        //
        // The storage-level check looks for: vote, last_applied, committed, or log entries.
        // If any of these exist, the cluster was previously initialized.
        let already_initialized = self.meta.has_persisted_state();

        // Get membership info from metrics (for peer join logic)
        let meta_metrics = self.meta.metrics();
        let meta_voters: BTreeSet<u64> = meta_metrics
            .as_ref()
            .map(|m| m.membership_config.voter_ids().collect())
            .unwrap_or_default();

        if already_initialized {
            let meta_last_applied = self.meta.get_last_applied().map(|id| id.index).unwrap_or(0);
            log::debug!(
                "[CLUSTER] Membership already initialized on node {} (meta last_applied={}); \
                 skipping bootstrap",
                self.node_id,
                meta_last_applied,
            );
        } else {
            // Create self node with auto-detected system metadata (hostname, version, memory, os,
            // arch)
            let self_node = KalamNode::with_auto_metadata(
                self.config.rpc_addr.clone(),
                self.config.api_addr.clone(),
            );

            // Initialize all Raft groups concurrently on fresh boot.
            let mut init_tasks = tokio::task::JoinSet::new();
            {
                let meta = Arc::clone(&self.meta);
                let node_id = self.node_id;
                let self_node = self_node.clone();
                init_tasks.spawn(async move { meta.initialize(node_id, self_node).await });
            }
            for shard in &self.user_data_shards {
                let shard = Arc::clone(shard);
                let node_id = self.node_id;
                let self_node = self_node.clone();
                init_tasks.spawn(async move { shard.initialize(node_id, self_node).await });
            }
            for shard in &self.shared_data_shards {
                let shard = Arc::clone(shard);
                let node_id = self.node_id;
                let self_node = self_node.clone();
                init_tasks.spawn(async move { shard.initialize(node_id, self_node).await });
            }
            while let Some(joined) = init_tasks.join_next().await {
                joined.map_err(|e| {
                    RaftError::Internal(format!("Raft group init task failed: {e}"))
                })??;
            }

            log::info!(
                "✓ Cluster initialized: node {} is LEADER for all {} groups",
                self.node_id,
                self.group_count()
            );
        }

        // After initialization, wait for peer nodes to come online before adding them to the
        // cluster. This prevents OpenRaft from generating thousands of connection errors
        // when trying to replicate to offline nodes. We wait for each peer's RPC endpoint
        // to respond before calling add_node(), which ensures a clean cluster formation
        // with minimal error logs.
        let should_attempt_peer_join = if !already_initialized {
            // First boot: always attempt to add configured peers.
            true
        } else {
            // Restart: only attempt to continue initial formation if the cluster is still
            // single-node (only this node is a voter in the meta group).
            meta_voters.len() == 1 && meta_voters.contains(&self.node_id.as_u64())
        };

        if should_attempt_peer_join && !self.config.peers.is_empty() {
            let peers = self.config.peers.clone();
            let meta = self.meta.clone();
            let user_data_shards = self.user_data_shards.clone();
            let shared_data_shards = self.shared_data_shards.clone();
            let replication_timeout = self.config.replication_timeout;
            let node_id = self.node_id;
            let peer_wait_max_retries = self.config.peer_wait_max_retries;
            let peer_wait_initial_delay_ms = self.config.peer_wait_initial_delay_ms;
            let peer_wait_max_delay_ms = self.config.peer_wait_max_delay_ms;
            let cluster_id = self.config.cluster_id.clone();
            let rpc_tls = self.config.rpc_tls.clone();

            let join_handle = tokio::spawn(async move {
                // Wait for this node to win elections on all groups before adding peers.
                // After initialize(), OpenRaft still needs to complete an election cycle
                // (up to election_timeout_max, typically 500-1000ms). Without this wait,
                // the leadership check races against Raft election and almost always fails.
                let max_leadership_wait = 30; // 30 × 200ms = 6s max
                let mut leader_for_all_groups = false;
                for attempt in 1..=max_leadership_wait {
                    let is_meta_leader = meta.is_leader();
                    let all_user_leaders = user_data_shards.iter().all(|g| g.is_leader());
                    let all_shared_leaders = shared_data_shards.iter().all(|g| g.is_leader());
                    leader_for_all_groups =
                        is_meta_leader && all_user_leaders && all_shared_leaders;
                    if leader_for_all_groups {
                        log::info!(
                            "Node {} confirmed leader for all groups (after {} attempts)",
                            node_id,
                            attempt
                        );
                        break;
                    }
                    if attempt == 1 || attempt % 5 == 0 {
                        log::debug!(
                            "Waiting for node {} to become leader for all groups (attempt {}/{}, \
                             meta={}, user={}, shared={})...",
                            node_id,
                            attempt,
                            max_leadership_wait,
                            is_meta_leader,
                            all_user_leaders,
                            all_shared_leaders
                        );
                    }
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }

                if !leader_for_all_groups {
                    log::warn!(
                        "Skipping peer join: node {} is not leader for all groups after {}s",
                        node_id,
                        max_leadership_wait * 200 / 1000
                    );
                    return;
                }

                log::info!(
                    "[CLUSTER] Bootstrap node {} is connecting {} configured peer(s) to the \
                     cluster",
                    node_id,
                    peers.len()
                );

                // Peer wait configuration from RaftManagerConfig

                for peer in &peers {
                    log::info!(
                        "[CLUSTER] Waiting for configured peer {} to come online (rpc={}, api={})",
                        peer.node_id,
                        peer.rpc_addr,
                        peer.api_addr,
                    );

                    // Wait for the peer's RPC endpoint to respond
                    match RaftManager::wait_for_peer_online(
                        peer,
                        &cluster_id,
                        node_id,
                        &rpc_tls,
                        peer_wait_max_retries,
                        peer_wait_initial_delay_ms,
                        peer_wait_max_delay_ms,
                    )
                    .await
                    {
                        Ok(_) => {
                            log::info!(
                                "[CLUSTER] Configured peer {} is online; starting join sequence",
                                peer.node_id
                            );

                            // Now add the node - should succeed immediately since it's online
                            match RaftManager::add_node_with_groups(
                                peer.node_id,
                                peer.rpc_addr.clone(),
                                peer.api_addr.clone(),
                                meta.clone(),
                                user_data_shards.clone(),
                                shared_data_shards.clone(),
                                replication_timeout,
                            )
                            .await
                            {
                                Ok(_) => {},
                                Err(e) => {
                                    log::error!(
                                        "[CLUSTER] Failed to add configured peer {} to the \
                                         cluster: {}",
                                        peer.node_id,
                                        e
                                    );
                                },
                            }
                        },
                        Err(e) => {
                            log::error!(
                                "[CLUSTER] Configured peer {} did not come online: {}",
                                peer.node_id,
                                e
                            );
                        },
                    }
                }
                log::info!("[CLUSTER] Cluster formation complete");
            });

            let mut guard = self.cluster_init_handle.write();
            *guard = Some(join_handle);
        }

        Ok(())
    }

    /// Wait for a peer node to be online and ready to join the cluster
    ///
    /// This checks if authenticated cluster `Ping` succeeds before attempting to add the peer.
    async fn wait_for_peer_online(
        peer: &crate::manager::PeerNode,
        cluster_id: &str,
        source_node_id: NodeId,
        rpc_tls: &crate::manager::RpcTlsConfig,
        max_retries: u32,
        initial_delay_ms: u64,
        max_delay_ms: u64,
    ) -> Result<(), RaftError> {
        let mut attempt = 0;
        let mut delay_ms = initial_delay_ms;

        loop {
            attempt += 1;

            let scheme = if rpc_tls.enabled { "https" } else { "http" };
            let uri = format!("{}://{}", scheme, peer.rpc_addr);
            let mut endpoint = tonic::transport::Endpoint::from_shared(uri.clone())
                .map_err(|e| {
                    RaftError::Internal(format!("Invalid RPC address {}: {}", peer.rpc_addr, e))
                })?
                .connect_timeout(Duration::from_secs(5))
                .timeout(Duration::from_secs(10));

            if rpc_tls.enabled {
                let ca_pem = rpc_tls.load_ca_cert().map_err(|e| {
                    RaftError::Config(format!("Failed loading cluster CA cert: {}", e))
                })?;
                let cert_pem = rpc_tls
                    .load_server_cert()
                    .map_err(|e| RaftError::Config(format!("Failed loading node cert: {}", e)))?;
                let key_pem = rpc_tls
                    .load_server_key()
                    .map_err(|e| RaftError::Config(format!("Failed loading node key: {}", e)))?;

                let server_name = if let Some(name) = peer.rpc_server_name.as_ref() {
                    name.clone()
                } else {
                    peer.rpc_addr.rsplit_once(':').map(|(host, _)| host.to_string()).ok_or_else(
                        || {
                            RaftError::Config(format!(
                                "Invalid peer rpc_addr '{}': expected host:port",
                                peer.rpc_addr
                            ))
                        },
                    )?
                };
                let tls_config = ClientTlsConfig::new()
                    .ca_certificate(Certificate::from_pem(ca_pem))
                    .identity(Identity::from_pem(cert_pem, key_pem))
                    .domain_name(server_name);
                endpoint = endpoint.tls_config(tls_config).map_err(|e| {
                    RaftError::Network(format!("Failed to configure RPC TLS: {}", e))
                })?;
            }

            let channel = endpoint.connect().await.map_err(|e| {
                RaftError::Network(format!("Failed to connect to peer {}: {}", peer.node_id, e))
            });

            match channel {
                Ok(channel) => {
                    let mut client = ClusterServiceClient::new(channel);
                    let mut request = tonic::Request::new(PingRequest {
                        from_node_id: source_node_id.as_u64(),
                    });
                    let cluster_id_header = tonic::metadata::MetadataValue::try_from(cluster_id)
                        .map_err(|e| {
                            RaftError::Internal(format!("Invalid cluster_id metadata: {}", e))
                        })?;
                    let node_id_header = tonic::metadata::MetadataValue::try_from(
                        source_node_id.as_u64().to_string(),
                    )
                    .map_err(|e| RaftError::Internal(format!("Invalid node_id metadata: {}", e)))?;
                    request.metadata_mut().insert(RPC_CLUSTER_ID_HEADER, cluster_id_header);
                    request.metadata_mut().insert(RPC_NODE_ID_HEADER, node_id_header);

                    match client.ping(request).await {
                        Ok(resp) if resp.get_ref().success => {
                            log::debug!("[CLUSTER] Peer {} is online (ping ok)", peer.rpc_addr);
                            return Ok(());
                        },
                        Ok(resp) => {
                            if attempt >= max_retries {
                                return Err(RaftError::Internal(format!(
                                    "Peer {} ping returned error after {} attempts: {}",
                                    peer.rpc_addr,
                                    max_retries,
                                    resp.get_ref().error
                                )));
                            }
                        },
                        Err(_) => {
                            if attempt >= max_retries {
                                return Err(RaftError::Internal(format!(
                                    "Peer {} not reachable after {} attempts",
                                    peer.rpc_addr, max_retries
                                )));
                            }
                        },
                    }
                },
                Err(_) => {
                    if attempt >= max_retries {
                        return Err(RaftError::Internal(format!(
                            "Peer {} not reachable after {} attempts",
                            peer.rpc_addr, max_retries
                        )));
                    }
                },
            }

            if attempt == 1 || attempt % 10 == 0 {
                log::debug!(
                    "[CLUSTER] Waiting for peer {} to be online (attempt {}/{})...",
                    peer.rpc_addr,
                    attempt,
                    max_retries
                );
            }
            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
            delay_ms = (delay_ms * 2).min(max_delay_ms);
        }
    }

    async fn add_node_with_groups(
        node_id: NodeId,
        rpc_addr: String,
        api_addr: String,
        meta: Arc<RaftGroup<MetaStateMachine>>,
        user_data_shards: Vec<Arc<RaftGroup<UserDataStateMachine>>>,
        shared_data_shards: Vec<Arc<RaftGroup<SharedDataStateMachine>>>,
        replication_timeout: Duration,
    ) -> Result<(), RaftError> {
        log::info!(
            "[CLUSTER] Starting join sequence for node {} (rpc={}, api={})",
            node_id,
            rpc_addr,
            api_addr
        );
        // Note: Node metadata is not available during add_learner (only rpc/api addrs)
        // The node's own metadata is populated when it initializes via with_auto_metadata
        let node = KalamNode::new(rpc_addr.clone(), api_addr.clone());

        // Add to all groups as learner first
        log::info!(
            "[CLUSTER] Adding node {} as learner to all {} Raft groups...",
            node_id,
            1 + user_data_shards.len() + shared_data_shards.len()
        );

        // Add to unified meta group
        add_learner_and_wait(&meta, node_id, &node, replication_timeout).await?;

        for shard in &user_data_shards {
            add_learner_and_wait(shard, node_id, &node, replication_timeout).await?;
        }

        for shard in &shared_data_shards {
            add_learner_and_wait(shard, node_id, &node, replication_timeout).await?;
        }

        log::info!("[CLUSTER] Promoting node {} to voter on all groups...", node_id);

        promote_learner(&meta, node_id).await?;

        for shard in &user_data_shards {
            promote_learner(shard, node_id).await?;
        }

        for shard in &shared_data_shards {
            promote_learner(shard, node_id).await?;
        }

        Ok(())
    }

    /// Add a new node to the cluster
    pub async fn add_node(
        &self,
        node_id: NodeId,
        rpc_addr: String,
        api_addr: String,
    ) -> Result<(), RaftError> {
        // Validate inputs
        if node_id.as_u64() == 0 {
            return Err(RaftError::InvalidState("node_id must be > 0".to_string()));
        }
        if rpc_addr.trim().is_empty() {
            return Err(RaftError::InvalidState("rpc_addr cannot be empty".to_string()));
        }
        if api_addr.trim().is_empty() {
            return Err(RaftError::InvalidState("api_addr cannot be empty".to_string()));
        }

        // Check if node already exists in the cluster by checking meta group voters
        if let Some(metrics) = self.meta.metrics() {
            let voters: Vec<u64> = metrics.membership_config.voter_ids().collect();
            if voters.contains(&node_id.as_u64()) {
                return Err(RaftError::InvalidState(format!(
                    "Node {} already exists in cluster",
                    node_id
                )));
            }
        }

        log::info!(
            "[CLUSTER] Node {} joining cluster (rpc={}, api={})",
            node_id,
            rpc_addr,
            api_addr
        );
        // Note: Node metadata is not available during add_learner (only rpc/api addrs)
        // The node's own metadata is populated when it initializes via with_auto_metadata
        let node = KalamNode::new(rpc_addr.clone(), api_addr.clone());

        // Add to all groups as learner first
        log::info!(
            "[CLUSTER] Adding node {} as learner to all {} Raft groups...",
            node_id,
            self.group_count()
        );

        // Add to unified meta group
        add_learner_and_wait(&self.meta, node_id, &node, self.config.replication_timeout).await?;

        for shard in &self.user_data_shards {
            add_learner_and_wait(shard, node_id, &node, self.config.replication_timeout).await?;
        }

        for shard in &self.shared_data_shards {
            add_learner_and_wait(shard, node_id, &node, self.config.replication_timeout).await?;
        }

        log::info!("[CLUSTER] Promoting node {} to voter on all groups...", node_id);

        // Promote on unified meta group
        promote_learner(&self.meta, node_id).await?;

        for shard in &self.user_data_shards {
            promote_learner(shard, node_id).await?;
        }
        for shard in &self.shared_data_shards {
            promote_learner(shard, node_id).await?;
        }

        self.register_peer(node_id, rpc_addr.clone(), api_addr.clone());

        log::info!(
            "[CLUSTER] Node {} joined cluster successfully and now participates in {} Raft groups",
            node_id,
            self.group_count()
        );

        let rebalance_results = self.rebalance_data_leaders().await?;
        let rebalance_success = rebalance_results.iter().filter(|result| result.success).count();
        log::info!(
            "[CLUSTER] Best-effort data leader rebalance requested for {}/{} groups after node {} \
             join",
            rebalance_success,
            rebalance_results.len(),
            node_id
        );
        Ok(())
    }

    /// Get the cluster configuration
    pub fn config(&self) -> &RaftManagerConfig {
        &self.config
    }

    fn is_known_cluster_node(&self, node_id: NodeId) -> bool {
        self.rpc_addr_for_node(node_id).is_some()
    }

    fn node_for_node(&self, node_id: NodeId) -> Option<KalamNode> {
        if let Some(node) = self.runtime_peers.read().get(&node_id) {
            return Some(node.clone());
        }

        if node_id == self.config.node_id {
            return Some(KalamNode::new(
                self.config.rpc_addr.clone(),
                self.config.api_addr.clone(),
            ));
        }

        if let Some(peer) = self.config.peers.iter().find(|peer| peer.node_id == node_id) {
            return Some(KalamNode::new(peer.rpc_addr.clone(), peer.api_addr.clone()));
        }

        self.meta.metrics().and_then(|metrics| {
            metrics
                .membership_config
                .nodes()
                .find(|(candidate_id, _)| **candidate_id == node_id.as_u64())
                .map(|(_, node)| node.clone())
        })
    }

    fn rpc_addr_for_node(&self, node_id: NodeId) -> Option<String> {
        self.node_for_node(node_id).map(|node| node.rpc_addr)
    }

    fn extract_host_from_rpc_addr(rpc_addr: &str) -> Option<&str> {
        if rpc_addr.starts_with('[') {
            let end_bracket = rpc_addr.find(']')?;
            let host = &rpc_addr[1..end_bracket];
            let remainder = rpc_addr.get(end_bracket + 1..)?;
            if remainder.starts_with(':') {
                return Some(host);
            }
            return None;
        }

        rpc_addr.rsplit_once(':').map(|(host, _)| host)
    }

    fn parse_ip_or_resolve(host: &str) -> Vec<IpAddr> {
        if let Ok(ip) = host.parse::<IpAddr>() {
            return vec![ip];
        }

        let host_for_dns = host.trim_matches('[').trim_matches(']');
        match (host_for_dns, 0).to_socket_addrs() {
            Ok(addrs) => addrs.map(|addr| addr.ip()).collect(),
            Err(_) => Vec::new(),
        }
    }

    fn is_allowed_peer_remote_addr(&self, node_id: NodeId, remote_addr: SocketAddr) -> bool {
        if node_id == self.config.node_id {
            return remote_addr.ip().is_loopback();
        }

        let Some(rpc_addr) = self.rpc_addr_for_node(node_id) else {
            return false;
        };

        let Some(host) = Self::extract_host_from_rpc_addr(&rpc_addr) else {
            return false;
        };

        let allowed_ips = Self::parse_ip_or_resolve(host);
        if allowed_ips.is_empty() {
            return false;
        }

        allowed_ips.into_iter().any(|ip| ip == remote_addr.ip())
    }

    /// Add node identity metadata to outgoing gRPC requests.
    pub fn add_outgoing_rpc_metadata<T>(
        &self,
        request: &mut tonic::Request<T>,
    ) -> Result<(), RaftError> {
        let cluster_id = tonic::metadata::MetadataValue::try_from(self.config.cluster_id.as_str())
            .map_err(|e| RaftError::Internal(format!("Invalid cluster_id metadata: {}", e)))?;
        let node_id =
            tonic::metadata::MetadataValue::try_from(self.node_id.as_u64().to_string())
                .map_err(|e| RaftError::Internal(format!("Invalid node_id metadata: {}", e)))?;

        request.metadata_mut().insert(RPC_CLUSTER_ID_HEADER, cluster_id);
        request.metadata_mut().insert(RPC_NODE_ID_HEADER, node_id);
        Ok(())
    }

    /// Authorize incoming inter-node RPCs.
    ///
    /// Rejects unknown cluster IDs and node IDs. Under TLS, the claimed node ID
    /// must match the mutually authenticated certificate CN.
    pub fn authorize_incoming_rpc<T>(
        &self,
        request: &tonic::Request<T>,
    ) -> Result<(), tonic::Status> {
        let authenticated_node_id = self
            .config
            .rpc_tls
            .enabled
            .then(|| RpcCaller::require_cluster_node(request))
            .transpose()?;

        let cluster_id = request
            .metadata()
            .get(RPC_CLUSTER_ID_HEADER)
            .ok_or_else(|| tonic::Status::unauthenticated("Missing cluster identity header"))?
            .to_str()
            .map_err(|_| tonic::Status::unauthenticated("Invalid cluster identity header"))?;
        if cluster_id != self.config.cluster_id {
            return Err(tonic::Status::permission_denied(format!(
                "Cluster mismatch: got '{}'",
                cluster_id
            )));
        }

        let node_id_raw = request
            .metadata()
            .get(RPC_NODE_ID_HEADER)
            .ok_or_else(|| tonic::Status::unauthenticated("Missing node identity header"))?
            .to_str()
            .map_err(|_| tonic::Status::unauthenticated("Invalid node identity header"))?;
        let node_id = node_id_raw
            .parse::<u64>()
            .map(NodeId::from)
            .map_err(|_| tonic::Status::unauthenticated("Invalid node identity value"))?;

        if !self.is_known_cluster_node(node_id) {
            return Err(tonic::Status::permission_denied(format!(
                "Unknown cluster node_id '{}'",
                node_id
            )));
        }

        if let Some(authenticated_node_id) = authenticated_node_id {
            Self::validate_authenticated_node_identity(node_id, &authenticated_node_id)?;
        } else {
            let remote_addr = request
                .remote_addr()
                .ok_or_else(|| tonic::Status::unauthenticated("Missing peer remote address"))?;
            if !self.is_allowed_peer_remote_addr(node_id, remote_addr) {
                return Err(tonic::Status::permission_denied(format!(
                    "Peer source address '{}' is not allowed for node_id '{}'",
                    remote_addr, node_id
                )));
            }
        }

        Ok(())
    }

    fn validate_authenticated_node_identity(
        claimed_node_id: NodeId,
        authenticated_node_id: &str,
    ) -> Result<(), tonic::Status> {
        let expected_node_id = claimed_node_id.as_u64().to_string();
        if authenticated_node_id != expected_node_id {
            return Err(tonic::Status::permission_denied(format!(
                "Peer certificate identity '{}' does not match claimed node_id '{}'",
                authenticated_node_id, claimed_node_id
            )));
        }

        Ok(())
    }

    /// Check if this node is leader for a given group
    pub fn is_leader(&self, group_id: GroupId) -> bool {
        match group_id {
            GroupId::Meta => self.meta.is_leader(),
            GroupId::DataUserShard(shard) if shard < self.user_shards_count => {
                self.user_data_shards[shard as usize].is_leader()
            },
            GroupId::DataSharedShard(shard) if shard < self.shared_shards_count => {
                self.shared_data_shards[shard as usize].is_leader()
            },
            _ => false,
        }
    }

    /// Get the current leader for a group
    pub fn current_leader(&self, group_id: GroupId) -> Option<NodeId> {
        match group_id {
            GroupId::Meta => self.meta.current_leader(),
            GroupId::DataUserShard(shard) if shard < self.user_shards_count => {
                self.user_data_shards[shard as usize].current_leader()
            },
            GroupId::DataSharedShard(shard) if shard < self.shared_shards_count => {
                self.shared_data_shards[shard as usize].current_leader()
            },
            _ => None,
        }
    }

    /// Meta→Data materialization watermark.
    ///
    /// This is the meta coordinator cursor, not a data group's Raft applied id.
    /// - Leaders stamp data commands with this index at proposal time
    /// - Followers buffer data commands until their local meta catches up
    pub fn current_meta_index(&self) -> u64 {
        self.meta.storage().state_machine().last_applied_index()
    }

    /// Internal helper to propose to a group with leader forwarding
    async fn propose_to_group<
        SM: crate::state_machine::KalamStateMachine + Send + Sync + 'static,
    >(
        &self,
        group: &Arc<RaftGroup<SM>>,
        command: crate::RaftCommand,
    ) -> Result<crate::RaftResponse, RaftError> {
        // Use standard quorum-based replication (OpenRaft default)
        group.propose_with_forward(command).await
    }

    /// Propose a command to the unified Meta group (with leader forwarding)
    ///
    /// If this node is a follower, the request is automatically forwarded to the leader.
    /// Uses standard quorum-based replication.
    pub async fn propose_meta(
        &self,
        command: crate::MetaCommand,
    ) -> Result<crate::MetaResponse, RaftError> {
        let cmd = crate::RaftCommand::Meta(Box::new(command));
        let response = self.propose_to_group(&self.meta, cmd).await?;
        match response {
            crate::RaftResponse::Meta(r) => Ok(r),
            _ => Err(RaftError::Internal("Unexpected response type for Meta command".to_string())),
        }
    }

    /// Propose a command to a user data shard (with leader forwarding)
    ///
    /// If this node is a follower, the request is automatically forwarded to the leader.
    /// Uses standard quorum-based replication.
    pub async fn propose_user_data(
        &self,
        shard: u32,
        command: crate::UserDataCommand,
    ) -> Result<crate::DataResponse, RaftError> {
        if shard >= self.user_shards_count {
            return Err(RaftError::InvalidGroup(format!("DataUserShard({})", shard)));
        }
        let cmd = crate::RaftCommand::UserData(command);
        let response = self.propose_to_group(&self.user_data_shards[shard as usize], cmd).await?;
        match response {
            crate::RaftResponse::Data(r) => Ok(r),
            _ => Err(RaftError::Internal(
                "Unexpected response type for UserData command".to_string(),
            )),
        }
    }

    /// All routing delegates to the catalog-backed applier shared by the state machines.
    pub fn shared_shard_id(&self, table_id: &TableId) -> Result<u32, RaftError> {
        let shard = self
            .shared_data_shards
            .first()
            .ok_or_else(|| RaftError::InvalidState("No shared shards configured".into()))?
            .storage()
            .state_machine()
            .resolve_shared_shard(table_id)?;
        if shard >= self.shared_shards_count {
            return Err(RaftError::InvalidGroup(format!("DataSharedShard({})", shard)));
        }
        Ok(shard)
    }

    /// Propose a command to a shared data shard (with leader forwarding)
    ///
    /// If this node is a follower, the request is automatically forwarded to the leader.
    /// Uses standard quorum-based replication.
    pub async fn propose_shared_data(
        &self,
        shard: u32,
        command: crate::SharedDataCommand,
    ) -> Result<crate::DataResponse, RaftError> {
        if shard >= self.shared_shards_count {
            return Err(RaftError::InvalidGroup(format!("DataSharedShard({})", shard)));
        }
        if self.shared_shard_id(command.table_id())? != shard {
            return Err(RaftError::InvalidGroup(
                "Shared command proposed to a non-owning shard".into(),
            ));
        }
        let cmd = crate::RaftCommand::SharedData(command);
        let response: crate::RaftResponse =
            self.propose_to_group(&self.shared_data_shards[shard as usize], cmd).await?;
        match response {
            crate::RaftResponse::Data(r) => Ok(r),
            _ => Err(RaftError::Internal(
                "Unexpected response type for SharedData command".to_string(),
            )),
        }
    }

    /// Propose a transaction commit command to a specific data group.
    pub async fn propose_transaction_commit(
        &self,
        group_id: GroupId,
        transaction_id: TransactionId,
        mutations: Vec<StagedMutation>,
    ) -> Result<crate::DataResponse, RaftError> {
        let resolved_group_id = self.resolve_transaction_group_id(&mutations)?;
        if resolved_group_id != group_id {
            return Err(RaftError::InvalidGroup(format!(
                "TransactionCommit target group mismatch: requested {}, resolved {}",
                group_id, resolved_group_id
            )));
        }

        let cmd = crate::RaftCommand::TransactionCommit {
            required_meta_index: self.current_meta_index(),
            transaction_id,
            mutations,
        };

        let response = match group_id {
            GroupId::DataUserShard(shard) => {
                if shard >= self.user_shards_count {
                    return Err(RaftError::InvalidGroup(format!("DataUserShard({})", shard)));
                }
                self.propose_to_group(&self.user_data_shards[shard as usize], cmd).await?
            },
            GroupId::DataSharedShard(shard) => {
                if shard >= self.shared_shards_count {
                    return Err(RaftError::InvalidGroup(format!("DataSharedShard({})", shard)));
                }
                self.propose_to_group(&self.shared_data_shards[shard as usize], cmd).await?
            },
            GroupId::Meta => {
                return Err(RaftError::InvalidGroup(
                    "TransactionCommit cannot target Meta group".to_string(),
                ));
            },
        };

        match response {
            crate::RaftResponse::Data(r) => Ok(r),
            _ => Err(RaftError::Internal(
                "Unexpected response type for TransactionCommit command".to_string(),
            )),
        }
    }

    /// Propose a command to any group and return both response data and log index
    ///
    /// Used by the RaftService when receiving a forwarded proposal.
    /// Does NOT forward - should only be called when we are the leader.
    /// Returns (response_data, log_index) for read-your-writes consistency.
    pub async fn propose_for_group_with_index(
        &self,
        group_id: GroupId,
        command: Vec<u8>,
    ) -> Result<(Vec<u8>, u64), RaftError> {
        // Deserialize the command
        let raft_cmd = crate::codec::command_codec::decode_raft_command(&command)
            .map_err(|e| RaftError::Internal(format!("Failed to deserialize command: {}", e)))?;

        // Route to appropriate group
        let (response, log_index) = match group_id {
            GroupId::Meta => self.meta.propose_with_index(raft_cmd).await?,
            GroupId::DataUserShard(shard) => {
                if shard >= self.user_shards_count {
                    return Err(RaftError::InvalidGroup(format!("DataUserShard({})", shard)));
                }
                self.user_data_shards[shard as usize].propose_with_index(raft_cmd).await?
            },
            GroupId::DataSharedShard(shard) => {
                if shard >= self.shared_shards_count {
                    return Err(RaftError::InvalidGroup(format!("DataSharedShard({})", shard)));
                }
                self.shared_data_shards[shard as usize].propose_with_index(raft_cmd).await?
            },
        };

        // Serialize the response
        let response_bytes = crate::codec::command_codec::encode_raft_response(&response)
            .map_err(|e| RaftError::Internal(format!("Failed to serialize response: {}", e)))?;

        Ok((response_bytes, log_index))
    }

    /// Compute the shard ID for a table
    ///
    /// Uses consistent hashing on the table ID to determine shard placement.
    pub fn compute_shard(&self, table_id: &TableId) -> u32 {
        let router = ShardRouter::new(self.user_shards_count, self.shared_shards_count);
        router.table_shard_id(table_id)
    }

    /// Resolve the only data Raft group that can atomically commit a transaction.
    ///
    /// Explicit transactions currently commit inside exactly one data group. Keeping this
    /// rule in the Raft layer prevents callers from accidentally proposing a write set to a
    /// shard that cannot own all of its mutations.
    pub fn resolve_transaction_group_id(
        &self,
        mutations: &[StagedMutation],
    ) -> Result<GroupId, RaftError> {
        if mutations.is_empty() {
            return Err(RaftError::InvalidState(
                "transaction commit requires at least one staged mutation".to_string(),
            ));
        }

        let router = ShardRouter::new(self.user_shards_count, self.shared_shards_count);
        let mut expected_group = None;

        for mutation in mutations {
            let group_id = match mutation.table_type {
                TableType::User => {
                    let user_id = mutation.user_id.as_ref().ok_or_else(|| {
                        RaftError::InvalidState(
                            "user transaction mutation missing user_id".to_string(),
                        )
                    })?;
                    GroupId::DataUserShard(router.user_shard_id(user_id))
                },
                TableType::Shared => {
                    GroupId::DataSharedShard(self.shared_shard_id(&mutation.table_id)?)
                },
                TableType::Stream => {
                    return Err(RaftError::InvalidState(
                        "stream tables are not supported in explicit transactions".to_string(),
                    ));
                },
                TableType::System => {
                    return Err(RaftError::InvalidState(
                        "system tables are not supported in explicit transactions".to_string(),
                    ));
                },
            };

            if let Some(existing_group) = expected_group {
                if existing_group != group_id {
                    return Err(RaftError::InvalidState(format!(
                        "explicit transactions must remain within one data raft group; '{}' \
                         mapped to {:?} while prior mutations mapped to {:?}",
                        mutation.table_id, group_id, existing_group
                    )));
                }
            } else {
                expected_group = Some(group_id);
            }
        }

        expected_group.ok_or_else(|| {
            RaftError::InvalidState(
                "failed to resolve a target raft group for transaction commit".to_string(),
            )
        })
    }

    /// Register a peer node with all groups
    pub fn register_peer(&self, node_id: NodeId, rpc_addr: String, api_addr: String) {
        let node = KalamNode::new(rpc_addr, api_addr);

        self.runtime_peers.write().insert(node_id, node.clone());

        // Register with non-Raft cluster RPC transport (SQL forwarding, ping, diagnostics).
        self.cluster_network_factory.register_node(node_id, node.clone());

        // Register with unified meta group
        self.meta.register_peer(node_id, node.clone());

        // Register with all data shards
        for shard in &self.user_data_shards {
            shard.register_peer(node_id, node.clone());
        }
        for shard in &self.shared_data_shards {
            shard.register_peer(node_id, node.clone());
        }
    }

    /// Get a gRPC channel to a specific peer node.
    ///
    /// Uses a dedicated non-Raft cluster RPC channel pool so SQL forwarding and
    /// diagnostics cannot block Raft consensus traffic on the shared consensus
    /// HTTP/2 transport.
    ///
    /// Returns `None` if the node is not registered.
    pub fn get_peer_channel(&self, node_id: NodeId) -> Option<tonic::transport::Channel> {
        if let Some(channel) = self.cluster_network_factory.get_or_create_channel(node_id) {
            return Some(channel);
        }

        let node = self.node_for_node(node_id)?;
        self.cluster_network_factory.register_node(node_id, node);
        self.cluster_network_factory.get_or_create_channel(node_id)
    }

    /// Get all registered peer nodes (id + node info) from the Meta group.
    ///
    /// Used by [`crate::network::cluster_client::ClusterClient`] for broadcasting.
    pub fn get_all_peers(&self) -> Vec<(NodeId, KalamNode)> {
        self.cluster_network_factory.get_all_peers()
    }

    /// Get all group IDs
    pub fn all_group_ids(&self) -> Vec<GroupId> {
        let mut groups = vec![GroupId::Meta];

        for shard in 0..self.user_shards_count {
            groups.push(GroupId::DataUserShard(shard));
        }

        for shard in 0..self.shared_shards_count {
            groups.push(GroupId::DataSharedShard(shard));
        }

        groups
    }

    /// Get the total number of groups (1 meta + user shards + shared shards)
    pub fn group_count(&self) -> usize {
        1 + self.user_shards_count as usize + self.shared_shards_count as usize
    }

    /// Outgoing Raft channels on this node. Groups share one pool.
    pub fn outgoing_connection_count(&self) -> usize {
        self.meta.outgoing_connection_count()
    }

    /// Get the number of user data shards
    pub fn user_shards(&self) -> u32 {
        self.user_shards_count
    }

    /// User-data state machine for one shard, used to replay an applied index.
    pub fn user_data_state_machine(&self, shard: u32) -> Option<Arc<UserDataStateMachine>> {
        self.user_data_shards
            .get(shard as usize)
            .map(|group| Arc::clone(group.storage().state_machine()))
    }

    /// Get the number of shared data shards
    pub fn shared_shards(&self) -> u32 {
        self.shared_shards_count
    }

    /// Get the unified Meta group
    pub fn meta(&self) -> &Arc<RaftGroup<MetaStateMachine>> {
        &self.meta
    }

    /// Set the meta applier for persisting unified metadata to providers
    ///
    /// This should be called after RaftManager creation once providers are available.
    /// The applier will be called on all nodes (leader and followers) when commands
    /// are applied, ensuring consistent state across the cluster.
    pub fn set_meta_applier(&self, applier: std::sync::Arc<dyn crate::applier::MetaApplier>) {
        let sm = self.meta.storage().state_machine();
        sm.set_applier(applier);
        log::debug!("RaftManager: Meta applier registered for metadata replication");
    }

    /// Set the user data applier for persisting per-user data to providers
    ///
    /// This should be called after RaftManager creation once providers are available.
    /// The same applier is used for all user data shards.
    pub fn set_user_data_applier(
        &self,
        applier: std::sync::Arc<dyn crate::applier::UserDataApplier>,
    ) {
        for shard in self.user_data_shards.iter() {
            let sm = shard.storage().state_machine();
            sm.set_applier(applier.clone());
            // log::trace!("RaftManager: User data applier set for shard {}", shard_id);
        }
        log::debug!(
            "RaftManager: User data applier registered for {} shards",
            self.user_data_shards.len()
        );
    }

    /// Set the shared data applier for persisting shared data to providers
    ///
    /// This should be called after RaftManager creation once providers are available.
    /// The same applier is used for all shared data shards.
    pub fn set_shared_data_applier(
        &self,
        applier: std::sync::Arc<dyn crate::applier::SharedDataApplier>,
    ) {
        for shard in self.shared_data_shards.iter() {
            let sm = shard.storage().state_machine();
            sm.set_applier(applier.clone());
            // log::trace!("RaftManager: Shared data applier set for shard {}", shard_id);
        }
        log::debug!(
            "RaftManager: Shared data applier registered for {} shards",
            self.shared_data_shards.len()
        );
    }

    /// Applied log index for each group that has persisted Raft progress.
    ///
    /// Transaction snapshots pin to the commit-sequence frontier. That frontier
    /// starts at zero, which hides every committed row. Seeding it from these
    /// indexes lets a restarted node read data that was committed before the
    /// restart.
    pub fn applied_log_frontiers(&self) -> Vec<(GroupId, u64)> {
        let mut frontiers = Vec::new();
        Self::push_applied_frontier(&mut frontiers, &self.meta);
        for shard in &self.user_data_shards {
            Self::push_applied_frontier(&mut frontiers, shard);
        }
        for shard in &self.shared_data_shards {
            Self::push_applied_frontier(&mut frontiers, shard);
        }
        frontiers
    }

    fn push_applied_frontier<SM>(frontiers: &mut Vec<(GroupId, u64)>, group: &RaftGroup<SM>)
    where
        SM: KalamStateMachine + Send + Sync + 'static,
    {
        let Some(log_id) = group.get_last_applied() else {
            return;
        };
        if log_id.index > 0 {
            frontiers.push((group.group_id(), log_id.index));
        }
    }

    /// Restore all state machines from their persisted snapshots and progress metadata.
    ///
    /// This should be called AFTER all appliers are set. It restores the state machines'
    /// internal state from persisted snapshots to ensure idempotency checks work correctly
    /// on restart, preventing duplicate application of log entries.
    ///
    /// Without this, state machines would start with `last_applied_index = 0`, and log
    /// entries would be re-applied even if they were already applied before the restart.
    pub async fn restore_state_machines_from_snapshots(&self) -> Result<(), RaftError> {
        let start = std::time::Instant::now();
        let mut restored_count = 0usize;
        let mut reconciled_count = 0usize;
        let mut restore_tasks = tokio::task::JoinSet::new();

        {
            let meta = Arc::clone(&self.meta);
            restore_tasks.spawn(async move {
                let mut restored = 0usize;
                if meta.has_snapshot() {
                    meta.restore_state_machine_from_snapshot().await?;
                    restored = 1;
                }
                let reconciled = usize::from(meta.reconcile_state_machine_progress().is_some());
                Ok::<(usize, usize), RaftError>((restored, reconciled))
            });
        }
        for shard in &self.user_data_shards {
            let shard = Arc::clone(shard);
            restore_tasks.spawn(async move {
                let mut restored = 0usize;
                if shard.has_snapshot() {
                    shard.restore_state_machine_from_snapshot().await?;
                    restored = 1;
                }
                let reconciled = usize::from(shard.reconcile_state_machine_progress().is_some());
                Ok::<(usize, usize), RaftError>((restored, reconciled))
            });
        }
        for shard in &self.shared_data_shards {
            let shard = Arc::clone(shard);
            restore_tasks.spawn(async move {
                let mut restored = 0usize;
                if shard.has_snapshot() {
                    shard.restore_state_machine_from_snapshot().await?;
                    restored = 1;
                }
                let reconciled = usize::from(shard.reconcile_state_machine_progress().is_some());
                Ok::<(usize, usize), RaftError>((restored, reconciled))
            });
        }
        while let Some(joined) = restore_tasks.join_next().await {
            let (restored, reconciled) = joined.map_err(|e| {
                RaftError::Internal(format!("Raft snapshot restore task failed: {e}"))
            })??;
            restored_count += restored;
            reconciled_count += reconciled;
        }

        if restored_count > 0 || reconciled_count > 0 {
            log::info!(
                "RaftManager: Restart recovery loaded {} in-memory state-machine snapshot(s) and \
                 advanced {} apply watermark(s) from persisted last_applied in {:.2}ms",
                restored_count,
                reconciled_count,
                start.elapsed().as_secs_f64() * 1000.0
            );
        }

        Ok(())
    }

    // === Raft RPC Handlers (for receiving RPCs from other nodes) ===

    fn group_server(&self, group_id: GroupId) -> Result<&dyn GroupServer, RaftError> {
        match group_id {
            GroupId::Meta => Ok(self.meta.as_ref()),
            GroupId::DataUserShard(shard) => self
                .user_data_shards
                .get(shard as usize)
                .map(|group| group.as_ref() as &dyn GroupServer)
                .ok_or_else(|| RaftError::Internal(format!("Invalid user shard: {}", shard))),
            GroupId::DataSharedShard(shard) => self
                .shared_data_shards
                .get(shard as usize)
                .map(|group| group.as_ref() as &dyn GroupServer)
                .ok_or_else(|| RaftError::Internal(format!("Invalid shared shard: {}", shard))),
        }
    }

    /// Handle incoming vote request
    pub async fn handle_vote(
        &self,
        group_id: GroupId,
        payload: &[u8],
    ) -> Result<Vec<u8>, RaftError> {
        self.group_server(group_id)?.vote_rpc(payload).await
    }

    /// Handle an incoming pre-vote. It does not persist a vote.
    pub async fn handle_pre_vote(
        &self,
        group_id: GroupId,
        payload: &[u8],
    ) -> Result<Vec<u8>, RaftError> {
        self.group_server(group_id)?.pre_vote_rpc(payload).await
    }

    /// Handle a leadership-transfer request for one group.
    pub async fn handle_transfer_leader(
        &self,
        group_id: GroupId,
        payload: &[u8],
    ) -> Result<Vec<u8>, RaftError> {
        self.group_server(group_id)?.transfer_leader_rpc(payload).await
    }

    /// Handle incoming append entries request
    pub async fn handle_append_entries(
        &self,
        group_id: GroupId,
        payload: &[u8],
    ) -> Result<Vec<u8>, RaftError> {
        self.group_server(group_id)?.append_entries_rpc(payload).await
    }

    /// Handle a full snapshot sent as one RPC.
    pub async fn handle_install_snapshot(
        &self,
        group_id: GroupId,
        payload: &[u8],
    ) -> Result<Vec<u8>, RaftError> {
        use std::io::Cursor;

        use crate::{
            network::{assemble_snapshot_chunk, SnapshotChunk},
            state_machine::{decode, encode},
            storage::{KalamSnapshot, KalamSnapshotMeta},
        };

        let chunk: SnapshotChunk = decode(payload)?;
        let ack_vote = chunk.vote;
        let Some(message) = assemble_snapshot_chunk(&group_id.to_string(), chunk)
            .map_err(RaftError::Serialization)?
        else {
            use openraft::raft::SnapshotResponse;
            return encode(&SnapshotResponse::<crate::storage::KalamTypeConfig>::new(ack_vote));
        };
        let vote = message.vote;
        let snapshot = KalamSnapshot {
            meta: KalamSnapshotMeta {
                last_log_id: message.last_log_id,
                last_membership: message.last_membership,
            },
            snapshot: Cursor::new(std::sync::Arc::<[u8]>::from(message.data)),
        };
        self.group_server(group_id)?.install_snapshot_rpc(vote, snapshot).await
    }

    /// Trigger snapshots for all Raft groups
    ///
    /// Forces OpenRaft to create snapshots for Meta, all User shards, and all Shared shards.
    /// Returns information about the snapshots created.
    pub async fn trigger_all_snapshots(&self) -> Result<Vec<SnapshotInfo>, RaftError> {
        if !self.is_started() {
            return Err(RaftError::NotStarted("RaftManager not started".to_string()));
        }

        let mut results = Vec::new();
        let mut errors = Vec::new();

        // Trigger Meta group snapshot
        log::info!("[SNAPSHOT] Triggering snapshot for Meta group...");
        match self.meta.trigger_snapshot().await {
            Ok(()) => {
                let snapshot_idx = self.meta.snapshot_index();
                results.push(SnapshotInfo {
                    group_id: GroupId::Meta,
                    snapshot_index: snapshot_idx,
                    success: true,
                    error: None,
                });
                log::info!("[SNAPSHOT] ✓ Meta snapshot triggered (index: {:?})", snapshot_idx);
            },
            Err(e) => {
                errors.push(format!("Meta: {}", e));
                results.push(SnapshotInfo {
                    group_id: GroupId::Meta,
                    snapshot_index: None,
                    success: false,
                    error: Some(e.to_string()),
                });
            },
        }

        // Trigger User data shard snapshots
        for (i, shard) in self.user_data_shards.iter().enumerate() {
            let group_id = GroupId::DataUserShard(i as u32);
            match shard.trigger_snapshot().await {
                Ok(()) => {
                    let snapshot_idx = shard.snapshot_index();
                    results.push(SnapshotInfo {
                        group_id,
                        snapshot_index: snapshot_idx,
                        success: true,
                        error: None,
                    });
                    log::debug!(
                        "[SNAPSHOT] ✓ UserShard[{}] snapshot triggered (index: {:?})",
                        i,
                        snapshot_idx
                    );
                },
                Err(e) => {
                    errors.push(format!("UserShard[{}]: {}", i, e));
                    results.push(SnapshotInfo {
                        group_id,
                        snapshot_index: None,
                        success: false,
                        error: Some(e.to_string()),
                    });
                },
            }
        }

        // Trigger Shared data shard snapshots
        for (i, shard) in self.shared_data_shards.iter().enumerate() {
            let group_id = GroupId::DataSharedShard(i as u32);
            match shard.trigger_snapshot().await {
                Ok(()) => {
                    let snapshot_idx = shard.snapshot_index();
                    results.push(SnapshotInfo {
                        group_id,
                        snapshot_index: snapshot_idx,
                        success: true,
                        error: None,
                    });
                    log::debug!(
                        "[SNAPSHOT] ✓ SharedShard[{}] snapshot triggered (index: {:?})",
                        i,
                        snapshot_idx
                    );
                },
                Err(e) => {
                    errors.push(format!("SharedShard[{}]: {}", i, e));
                    results.push(SnapshotInfo {
                        group_id,
                        snapshot_index: None,
                        success: false,
                        error: Some(e.to_string()),
                    });
                },
            }
        }

        let success_count = results.iter().filter(|r| r.success).count();
        let total = results.len();

        if errors.is_empty() {
            log::info!("[SNAPSHOT] All {} snapshots triggered successfully", total);
        } else {
            log::warn!(
                "[SNAPSHOT] Triggered {}/{} snapshots, {} errors: {:?}",
                success_count,
                total,
                errors.len(),
                errors
            );
        }

        Ok(results)
    }

    async fn run_action_for_group<SM: KalamStateMachine + Send + Sync + 'static>(
        group_id: GroupId,
        group: &Arc<RaftGroup<SM>>,
        action: ClusterAction,
    ) -> ClusterActionResult {
        let result = match action {
            ClusterAction::TriggerElection => group.trigger_election().await,
            ClusterAction::PurgeLogs { upto } => group.purge_log(upto).await,
            ClusterAction::TransferLeadership { target_node_id } => {
                group.transfer_leadership(target_node_id).await
            },
            ClusterAction::StepDown => group.step_down().await,
        };

        match result {
            Ok(()) => ClusterActionResult {
                group_id,
                success: true,
                error: None,
            },
            Err(err) => ClusterActionResult {
                group_id,
                success: false,
                error: Some(err.to_string()),
            },
        }
    }

    async fn run_action_for_all_groups(&self, action: ClusterAction) -> Vec<ClusterActionResult> {
        let mut results = Vec::with_capacity(self.group_count());

        results.push(Self::run_action_for_group(GroupId::Meta, &self.meta, action).await);

        for (i, shard) in self.user_data_shards.iter().enumerate() {
            results.push(
                Self::run_action_for_group(GroupId::DataUserShard(i as u32), shard, action).await,
            );
        }

        for (i, shard) in self.shared_data_shards.iter().enumerate() {
            results.push(
                Self::run_action_for_group(GroupId::DataSharedShard(i as u32), shard, action).await,
            );
        }

        results
    }

    async fn run_action_for_data_groups(&self, action: ClusterAction) -> Vec<ClusterActionResult> {
        let mut results =
            Vec::with_capacity(self.user_data_shards.len() + self.shared_data_shards.len());

        for (i, shard) in self.user_data_shards.iter().enumerate() {
            results.push(
                Self::run_action_for_group(GroupId::DataUserShard(i as u32), shard, action).await,
            );
        }

        for (i, shard) in self.shared_data_shards.iter().enumerate() {
            results.push(
                Self::run_action_for_group(GroupId::DataSharedShard(i as u32), shard, action).await,
            );
        }

        results
    }

    /// Trigger elections for all Raft groups
    pub async fn trigger_all_elections(&self) -> Result<Vec<ClusterActionResult>, RaftError> {
        Ok(self.run_action_for_all_groups(ClusterAction::TriggerElection).await)
    }

    /// Purge logs up to the given index for all Raft groups
    pub async fn purge_all_logs(&self, upto: u64) -> Result<Vec<ClusterActionResult>, RaftError> {
        Ok(self.run_action_for_all_groups(ClusterAction::PurgeLogs { upto }).await)
    }

    /// Attempt to transfer leadership for all Raft groups
    pub async fn transfer_leadership_all(
        &self,
        target_node_id: NodeId,
    ) -> Result<Vec<ClusterActionResult>, RaftError> {
        Ok(self
            .run_action_for_all_groups(ClusterAction::TransferLeadership { target_node_id })
            .await)
    }

    /// Best-effort data leader rebalance.
    ///
    /// Each local data-group leader transfers to the voter with the greatest matching log.
    pub async fn rebalance_data_leaders(&self) -> Result<Vec<ClusterActionResult>, RaftError> {
        Ok(self.run_action_for_data_groups(ClusterAction::StepDown).await)
    }

    /// Attempt to step down leaders for all Raft groups
    pub async fn step_down_all(&self) -> Result<Vec<ClusterActionResult>, RaftError> {
        Ok(self.run_action_for_all_groups(ClusterAction::StepDown).await)
    }

    /// Gracefully shutdown the Raft manager
    ///
    /// This performs:
    /// 1. Leadership transfer if this node is leader (to minimize downtime)
    /// 2. Shuts down all Raft groups (calls OpenRaft's Raft::shutdown())
    /// 3. Marks the manager as stopped
    pub async fn shutdown(&self) -> Result<(), RaftError> {
        if !self.is_started() {
            log::warn!("RaftManager not started, nothing to shutdown");
            return Ok(());
        }

        log::debug!("[CLUSTER] Node {} leaving cluster...", self.node_id);

        // Count how many groups we're leading
        let mut groups_leading = 0;
        for group_id in self.all_group_ids() {
            if self.is_leader(group_id) {
                groups_leading += 1;
            }
        }

        if groups_leading > 0 {
            log::debug!(
                "[CLUSTER] This node is LEADER of {} groups, transferring each to its most caught-up voter...",
                groups_leading
            );
            for result in self.step_down_all().await? {
                if result.success {
                    log::info!("[CLUSTER] leadership transfer finished for {}", result.group_id);
                } else {
                    log::warn!(
                        "[CLUSTER] leadership transfer failed for {}: {}",
                        result.group_id,
                        result.error.unwrap_or_default()
                    );
                }
            }
        }

        // Abort bootstrap peer-join work so it cannot keep Arc refs to groups/storage
        // alive after this node is leaving.
        if let Some(handle) = self.cluster_init_handle.write().take() {
            handle.abort();
        }

        // Shutdown all Raft groups (calls OpenRaft's Raft::shutdown())
        log::debug!("[CLUSTER] Shutting down all Raft groups...");

        // Shutdown Meta group
        if let Err(e) = self.meta.shutdown().await {
            log::warn!("[CLUSTER] ⚠ Failed to shutdown Meta group: {}", e);
        }

        // Shutdown user data shards
        for (i, shard) in self.user_data_shards.iter().enumerate() {
            if let Err(e) = shard.shutdown().await {
                log::warn!("[CLUSTER] ⚠ Failed to shutdown UserDataShard[{}]: {}", i, e);
            }
        }

        // Shutdown shared data shards
        for (i, shard) in self.shared_data_shards.iter().enumerate() {
            if let Err(e) = shard.shutdown().await {
                log::warn!("[CLUSTER] ⚠ Failed to shutdown SharedDataShard[{}]: {}", i, e);
            }
        }

        self.progress.write().clear();
        log::info!("[CLUSTER] All Raft groups shutdown complete");

        // Mark as stopped
        {
            let mut started = self.started.write();
            *started = false;
        }

        Ok(())
    }

    /// Get the replication timeout (used for learner catchup)
    pub fn replication_timeout(&self) -> Duration {
        self.config.replication_timeout
    }

    /// Get the total number of cluster nodes (self + peers)
    pub fn total_nodes(&self) -> usize {
        let mut nodes = BTreeSet::new();
        nodes.insert(self.config.node_id.as_u64());
        nodes.extend(self.config.peers.iter().map(|peer| peer.node_id.as_u64()));
        nodes.extend(self.runtime_peers.read().keys().map(|node_id| node_id.as_u64()));
        if let Some(metrics) = self.meta.metrics() {
            nodes.extend(metrics.membership_config.nodes().map(|(node_id, _)| *node_id));
        }
        nodes.len()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use kalamdb_commons::models::{rows::Row, OperationKind, SchemaId, TableName, UserId};

    use super::*;

    fn test_config() -> RaftManagerConfig {
        RaftManagerConfig {
            node_id: NodeId::new(1),
            rpc_addr: "127.0.0.1:5001".to_string(),
            api_addr: "127.0.0.1:3001".to_string(),
            peers: vec![],
            ..Default::default()
        }
    }

    #[test]
    fn test_raft_manager_creation() {
        let manager = RaftManager::new(test_config());

        assert_eq!(manager.node_id(), NodeId::new(1));
        assert!(!manager.is_started());

        // Should have 37 groups total by default: 1 meta + 32 user data + 4 shared
        assert_eq!(manager.group_count(), 37);
    }

    #[test]
    fn test_all_group_ids() {
        let manager = RaftManager::new(test_config());
        let groups = manager.all_group_ids();

        assert_eq!(groups.len(), 37);
        assert!(groups.contains(&GroupId::Meta));
        assert!(groups.contains(&GroupId::DataUserShard(0)));
        assert!(groups.contains(&GroupId::DataUserShard(31)));
        assert!(groups.contains(&GroupId::DataSharedShard(0)));
        assert!(groups.contains(&GroupId::DataSharedShard(3)));
        assert!(!groups.contains(&GroupId::DataSharedShard(4)));
    }

    #[test]
    fn test_shard_computation() {
        let manager = RaftManager::new(test_config());

        let table1 = TableId::new(SchemaId::from("ns1"), TableName::from("table1"));
        let table2 = TableId::new(SchemaId::from("ns1"), TableName::from("table2"));
        let table3 = TableId::new(SchemaId::from("ns2"), TableName::from("table1"));

        let shard1 = manager.compute_shard(&table1);
        let shard2 = manager.compute_shard(&table2);
        let shard3 = manager.compute_shard(&table3);

        // Shards should be in valid range
        assert!(shard1 < manager.user_shards());
        assert!(shard2 < manager.user_shards());
        assert!(shard3 < manager.user_shards());

        // Same table should always get same shard
        assert_eq!(manager.compute_shard(&table1), shard1);

        // Different tables may get different shards (likely but not guaranteed)
        // Just verify they're computed consistently
    }

    fn staged_user_mutation(
        transaction_id: TransactionId,
        table_name: &str,
        user_id: UserId,
    ) -> StagedMutation {
        StagedMutation::new(
            transaction_id,
            TableId::new(SchemaId::default(), TableName::from(table_name)),
            TableType::User,
            Some(user_id),
            OperationKind::Insert,
            "1",
            Row::new(BTreeMap::new()),
            false,
        )
    }

    #[test]
    fn test_resolve_transaction_group_id_user_shard() {
        let manager = RaftManager::new(test_config());
        let transaction_id = TransactionId::new("01960f7b-3d15-7d6d-b26c-7e4db6f25f8d");
        let user_id = UserId::new("user123");
        let mutation = staged_user_mutation(transaction_id, "users", user_id.clone());
        let router = ShardRouter::new(manager.user_shards(), manager.shared_shards());

        let group = manager.resolve_transaction_group_id(&[mutation]).unwrap();

        assert_eq!(group, GroupId::DataUserShard(router.user_shard_id(&user_id)));
    }

    #[test]
    fn test_resolve_transaction_group_id_rejects_cross_shard_user_batch() {
        let manager = RaftManager::new(test_config());
        let router = ShardRouter::new(manager.user_shards(), manager.shared_shards());
        let first_user = UserId::new("user-0");
        let first_shard = router.user_shard_id(&first_user);
        let second_user = (1..10_000)
            .map(|i| UserId::new(format!("user-{}", i)))
            .find(|candidate| router.user_shard_id(candidate) != first_shard)
            .expect("expected to find a user mapped to a different shard");

        let tx1 = TransactionId::new("01960f7b-3d15-7d6d-b26c-7e4db6f25f8d");
        let tx2 = TransactionId::new("01960f7b-3d15-7d6d-b26c-7e4db6f25f8d");
        let mutations = vec![
            staged_user_mutation(tx1, "users", first_user),
            staged_user_mutation(tx2, "users", second_user),
        ];

        let error = manager.resolve_transaction_group_id(&mutations).unwrap_err();

        assert!(error.to_string().contains("one data raft group"));
    }

    #[tokio::test]
    async fn test_transaction_commit_rejects_mismatched_target_group_before_proposal() {
        let manager = RaftManager::new(test_config());
        let transaction_id = TransactionId::new("01960f7b-3d15-7d6d-b26c-7e4db6f25f8d");
        let user_id = UserId::new("user123");
        let mutation = staged_user_mutation(transaction_id.clone(), "users", user_id);
        let resolved_group =
            manager.resolve_transaction_group_id(std::slice::from_ref(&mutation)).unwrap();
        let wrong_group = match resolved_group {
            GroupId::DataUserShard(0) => GroupId::DataUserShard(1),
            GroupId::DataUserShard(_) => GroupId::DataUserShard(0),
            other => panic!("unexpected group: {:?}", other),
        };

        let error = manager
            .propose_transaction_commit(wrong_group, transaction_id, vec![mutation])
            .await
            .unwrap_err();

        assert!(error.to_string().contains("target group mismatch"));
    }

    #[test]
    fn test_register_peer() {
        let manager = RaftManager::new(test_config());

        // Should not panic
        manager.register_peer(
            NodeId::new(2),
            "127.0.0.1:5002".to_string(),
            "127.0.0.1:3002".to_string(),
        );
    }

    #[test]
    fn test_runtime_registered_peer_is_authorized() {
        let manager = RaftManager::new(test_config());
        let node_id = NodeId::new(2);

        assert!(!manager.is_known_cluster_node(node_id));

        manager.register_peer(node_id, "127.0.0.1:5002".to_string(), "127.0.0.1:3002".to_string());

        assert!(manager.is_known_cluster_node(node_id));
        assert_eq!(manager.total_nodes(), 2);
        assert!(manager.is_allowed_peer_remote_addr(
            node_id,
            "127.0.0.1:61000".parse::<SocketAddr>().unwrap(),
        ));
        assert!(!manager.is_allowed_peer_remote_addr(
            node_id,
            "127.0.0.2:61000".parse::<SocketAddr>().unwrap(),
        ));
    }

    #[test]
    fn test_self_node_remote_address_is_not_trusted() {
        let manager = RaftManager::new(test_config());
        let node_id = manager.node_id();

        assert!(manager.is_allowed_peer_remote_addr(
            node_id,
            "127.0.0.1:61000".parse::<SocketAddr>().unwrap(),
        ));
        assert!(
            !manager.is_allowed_peer_remote_addr(
                node_id,
                "10.0.0.2:61000".parse::<SocketAddr>().unwrap(),
            )
        );
    }

    #[test]
    fn test_authenticated_node_identity_must_match_claimed_node() {
        let node_id = NodeId::new(2);

        assert!(RaftManager::validate_authenticated_node_identity(node_id, "2").is_ok());
        for invalid_identity in ["1", "02"] {
            assert!(RaftManager::validate_authenticated_node_identity(node_id, invalid_identity)
                .is_err());
        }
    }

    #[test]
    fn test_is_leader_before_start() {
        let manager = RaftManager::new(test_config());

        // Before start, no group should have a leader
        assert!(!manager.is_leader(GroupId::Meta));
        assert!(!manager.is_leader(GroupId::DataUserShard(0)));
        assert!(!manager.is_leader(GroupId::DataSharedShard(0)));
    }

    #[test]
    fn test_current_leader_before_start() {
        let manager = RaftManager::new(test_config());

        // Before start, no leader should be known
        assert!(manager.current_leader(GroupId::Meta).is_none());
        assert!(manager.current_leader(GroupId::DataUserShard(0)).is_none());
    }
}
