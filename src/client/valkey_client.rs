//! Valkey client wrapper using the fred crate.
//!
//! Provides a type-safe client for connecting to Valkey clusters with
//! TLS support, connection pooling, and proper error handling.

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use fred::prelude::*;
use fred::types::CustomCommand;
use fred::types::InfoKind;
use fred::types::cluster::{ClusterFailoverFlag, ClusterResetFlag};
use fred::types::config::ClusterDiscoveryPolicy;
use rustls::pki_types::CertificateDer;
use thiserror::Error;
use tracing::{debug, info, instrument};

/// Errors that can occur during Valkey operations.
#[derive(Error, Debug)]
pub enum ValkeyError {
    #[error("Connection error: {0}")]
    Connection(String),

    #[error("Redis error: {0}")]
    Redis(#[from] fred::error::Error),

    #[error("Parse error: {0}")]
    Parse(#[from] crate::client::types::ParseError),

    #[error("Timeout after {duration:?}: {operation}")]
    Timeout {
        operation: String,
        duration: Duration,
    },

    #[error("Cluster not ready: {0}")]
    ClusterNotReady(String),

    #[error("Invalid configuration: {0}")]
    InvalidConfig(String),

    #[error("Slot migration failed: {0}")]
    SlotMigrationFailed(String),
}

impl ValkeyError {
    /// Whether this error is transient and worth retrying.
    pub fn is_retryable(&self) -> bool {
        match self {
            // Network and connectivity issues resolve without intervention
            Self::Connection(_) => true,
            // Timeout operations can succeed on a subsequent attempt
            Self::Timeout { .. } => true,
            // Cluster resharding or failover in progress - cluster will stabilize
            Self::ClusterNotReady(_) => true,
            // fred IO/Timeout/Cluster errors are transient; parse/protocol/config are not
            Self::Redis(e) => {
                use fred::error::ErrorKind;
                matches!(
                    e.kind(),
                    ErrorKind::IO
                        | ErrorKind::Timeout
                        | ErrorKind::Cluster
                        | ErrorKind::Canceled
                        | ErrorKind::Backpressure
                )
            }
            // Parse failures are deterministic - retrying the same data won't help
            Self::Parse(_) => false,
            // Misconfigured client - fix the config, not a transient issue
            Self::InvalidConfig(_) => false,
            // Slot migration errors require operator investigation
            Self::SlotMigrationFailed(_) => false,
        }
    }
}

/// Information about a slot migration returned by CLUSTER GETSLOTMIGRATIONS.
#[derive(Debug, Clone, Default)]
pub struct SlotMigrationInfo {
    /// Slot range being migrated (start, end)
    pub slot_range: Option<(u16, u16)>,
    /// Current state of the migration (e.g., "migrating", "success", "failed", "cancelled")
    pub state: Option<String>,
    /// Operation type (e.g., "EXPORT", "IMPORT")
    pub operation: Option<String>,
}

impl SlotMigrationInfo {
    /// Check if this migration is still in progress (not in a terminal state).
    pub fn is_in_progress(&self) -> bool {
        match self.state.as_deref() {
            Some("success") | Some("failed") | Some("cancelled") => false,
            Some(_) => true,
            None => false,
        }
    }

    /// Check if this migration's slot range overlaps with the given range.
    pub fn overlaps_range(&self, start: u16, end: u16) -> bool {
        if let Some((s, e)) = self.slot_range {
            s <= end && e >= start
        } else {
            false
        }
    }
}

/// Parse the CLUSTER GETSLOTMIGRATIONS response into structured data.
///
/// The response is a RESP array where each element is an array of key-value pairs:
/// ```text
/// 1) 1) "slot_ranges"
///    2) "0-2730"
///    3) "state"
///    4) "migrating"
///    5) "operation"
///    6) "EXPORT"
///    ...
/// ```
fn parse_slot_migrations(response: Value) -> Result<Vec<SlotMigrationInfo>, ValkeyError> {
    // If the response is empty or null, return empty list
    if response.is_null() {
        return Ok(Vec::new());
    }

    // Try to convert to an array of migrations
    let migrations_array: Vec<Value> = match response.convert() {
        Ok(arr) => arr,
        Err(_) => {
            // Single value or unexpected format - return empty
            debug!("GETSLOTMIGRATIONS returned non-array response");
            return Ok(Vec::new());
        }
    };

    let mut result = Vec::new();

    for migration_value in migrations_array {
        // Each migration is an array of key-value pairs (flattened map)
        let pairs: Vec<Value> = match migration_value.convert() {
            Ok(p) => p,
            Err(_) => continue,
        };

        let mut info = SlotMigrationInfo::default();

        // Parse key-value pairs (alternating key, value) using safe indexing
        for chunk in pairs.chunks(2) {
            let (Some(key_val), Some(val_val)) = (chunk.first(), chunk.get(1)) else {
                continue;
            };

            let key: String = match key_val.clone().convert() {
                Ok(k) => k,
                Err(_) => continue,
            };

            match key.as_str() {
                "slot_ranges" => {
                    // Value is a string like "0-2730"
                    if let Ok(range_str) = val_val.clone().convert::<String>()
                        && let Some((start, end)) = range_str.split_once('-')
                        && let (Ok(s), Ok(e)) = (start.parse::<u16>(), end.parse::<u16>())
                    {
                        info.slot_range = Some((s, e));
                    }
                }
                "state" => {
                    if let Ok(state) = val_val.clone().convert::<String>() {
                        info.state = Some(state);
                    }
                }
                "operation" => {
                    if let Ok(op) = val_val.clone().convert::<String>() {
                        info.operation = Some(op);
                    }
                }
                _ => {
                    // Ignore other fields
                }
            }
        }

        result.push(info);
    }

    Ok(result)
}

/// Configuration for connecting to a Valkey cluster.
#[derive(Clone, Debug)]
pub struct ValkeyClientConfig {
    /// List of host:port pairs for initial connection.
    pub hosts: Vec<(String, u16)>,
    /// TLS configuration.
    pub tls: Option<TlsClientConfig>,
    /// Connection timeout.
    pub connection_timeout: Duration,
    /// Command timeout.
    pub command_timeout: Duration,
    /// Password for authentication.
    pub password: Option<String>,
}

impl Default for ValkeyClientConfig {
    fn default() -> Self {
        Self {
            hosts: Vec::new(),
            tls: None,
            connection_timeout: Duration::from_secs(10),
            command_timeout: Duration::from_secs(30),
            password: None,
        }
    }
}

/// State for CLUSTER SETSLOT command.
///
/// Note: The fred crate's implementation of IMPORTING and MIGRATING
/// does not support the node-id parameter. For full slot migration,
/// use the CLUSTER SETSLOT NODE command to finalize slot ownership.
#[derive(Clone, Debug)]
pub enum ClusterSetSlotState {
    /// The slot is being imported (does not support node-id in fred).
    Importing,
    /// The slot is being migrated (does not support node-id in fred).
    Migrating,
    /// The slot is owned by the specified node.
    Node(crate::crd::NodeId),
    /// The slot state is cleared (not importing/migrating).
    Stable,
}

/// TLS configuration for Valkey connections (file paths).
#[derive(Clone, Debug)]
pub struct TlsClientConfig {
    /// Path to CA certificate file.
    pub ca_cert_path: Option<String>,
    /// Path to client certificate file.
    pub cert_path: Option<String>,
    /// Path to client key file.
    pub key_path: Option<String>,
}

/// TLS configuration with certificate data (not file paths).
/// Used when certificates are loaded from Kubernetes secrets.
#[derive(Clone)]
pub struct TlsCertData {
    /// CA certificate in PEM format.
    pub ca_cert_pem: Vec<u8>,
    /// Client certificate in PEM format (optional, for mTLS).
    pub client_cert_pem: Option<Vec<u8>>,
    /// Client key in PEM format (optional, for mTLS).
    pub client_key_pem: Option<Vec<u8>>,
}

impl ValkeyClientConfig {
    /// Create a new configuration with hosts.
    pub fn new(hosts: Vec<(String, u16)>) -> Self {
        Self {
            hosts,
            ..Default::default()
        }
    }

    /// Set TLS configuration.
    pub fn with_tls(mut self, tls: TlsClientConfig) -> Self {
        self.tls = Some(tls);
        self
    }

    /// Set password.
    pub fn with_password(mut self, password: String) -> Self {
        self.password = Some(password);
        self
    }

    /// Set connection timeout.
    pub fn with_connection_timeout(mut self, timeout: Duration) -> Self {
        self.connection_timeout = timeout;
        self
    }

    /// Set command timeout.
    pub fn with_command_timeout(mut self, timeout: Duration) -> Self {
        self.command_timeout = timeout;
        self
    }
}

/// Valkey client for cluster operations.
///
/// Connections are torn down either by an explicit [`ValkeyClient::close`] or, if the
/// value is dropped before that (an early `?`, an error return, a panic unwind), by the
/// [`Drop`] impl. Prefer the explicit `close()` so teardown is awaited deterministically.
pub struct ValkeyClient {
    client: Client,
    config: ValkeyClientConfig,
    /// TLS certificate data used to establish this connection (if any).
    ///
    /// Stored so that follow-up connections derived from this client (e.g., direct
    /// connections to a source node during slot migration) can reuse the same
    /// TLS material instead of falling back to plain TCP.
    tls_certs: Option<TlsCertData>,
    /// TLS server name (SNI) used for certificate verification.
    ///
    /// Stored so that derived connections can verify against the same
    /// DNS name rather than the raw dial target (which may be an IP or
    /// 127.0.0.1 via port-forward).
    tls_server_name: Option<String>,
    /// Set once teardown has been initiated, by explicit `close()` or by `Drop`.
    /// Mirrors `PortForward::cleanup_initiated`.
    closed: AtomicBool,
}

impl ValkeyClient {
    /// Create and connect a new Valkey client.
    #[instrument(skip(config), fields(hosts = ?config.hosts))]
    pub async fn connect(config: ValkeyClientConfig) -> Result<Self, ValkeyError> {
        if config.hosts.is_empty() {
            return Err(ValkeyError::InvalidConfig("No hosts provided".to_string()));
        }

        // Build server configuration
        let servers: Vec<Server> = config
            .hosts
            .iter()
            .map(|(host, port)| Server::new(host.clone(), *port))
            .collect();

        let server_config = ServerConfig::Clustered {
            hosts: servers,
            policy: ClusterDiscoveryPolicy::ConfigEndpoint,
        };

        // Build Redis configuration
        let mut redis_config = Config {
            server: server_config,
            ..Default::default()
        };

        // Set password if provided
        if let Some(ref password) = config.password {
            redis_config.password = Some(password.clone());
        }

        // Configure TLS if enabled
        if config.tls.is_some() {
            let tls_connector = TlsConnector::default_rustls()
                .map_err(|e| ValkeyError::Connection(format!("TLS error: {}", e)))?;
            redis_config.tls = Some(tls_connector.into());
        }

        // Create client with performance and connection configuration
        let command_timeout = config.command_timeout;
        let connection_timeout = config.connection_timeout;

        let client = Builder::from_config(redis_config)
            .with_performance_config(|perf| {
                perf.default_command_timeout = command_timeout;
            })
            .with_connection_config(|conn| {
                conn.connection_timeout = connection_timeout;
            })
            .build()?;

        // Connect
        debug!("Connecting to Valkey cluster");
        client.init().await?;
        debug!("Connected to Valkey cluster");

        Ok(Self {
            client,
            config,
            tls_certs: None,
            tls_server_name: None,
            closed: AtomicBool::new(false),
        })
    }

    /// Create a client for connecting to a single node (not clustered).
    /// Useful for initial cluster setup before CLUSTER MEET.
    ///
    /// # Arguments
    /// * `host` - Hostname or IP to connect to
    /// * `port` - Port number
    /// * `password` - Optional password for AUTH
    /// * `tls_certs` - Optional TLS certificate data for secure connections
    /// * `tls_server_name` - Optional TLS server name for SNI/SAN verification
    #[instrument(skip_all, fields(host = %host, port = %port, tls = tls_certs.is_some()))]
    pub async fn connect_single(
        host: &str,
        port: u16,
        password: Option<&str>,
        tls_certs: Option<&TlsCertData>,
        tls_server_name: Option<&str>,
    ) -> Result<Self, ValkeyError> {
        let mut server = Server::new(host, port);
        if let Some(name) = tls_server_name {
            server.tls_server_name = Some(name.into());
        }
        let server_config = ServerConfig::Centralized { server };

        let mut redis_config = Config {
            server: server_config,
            ..Default::default()
        };

        if let Some(pass) = password {
            redis_config.password = Some(pass.to_string());
        }

        if let Some(certs) = tls_certs {
            let tls_connector = build_tls_connector(certs)?;
            redis_config.tls = Some(tls_connector.into());
        }

        let client = Builder::from_config(redis_config)
            .with_performance_config(|perf| {
                perf.default_command_timeout = Duration::from_secs(30);
            })
            .with_connection_config(|conn| {
                conn.connection_timeout = Duration::from_secs(10);
            })
            .build()?;

        client.init().await?;

        let config = ValkeyClientConfig {
            hosts: vec![(host.to_string(), port)],
            password: password.map(|s| s.to_string()),
            ..Default::default()
        };

        Ok(Self {
            client,
            config,
            tls_certs: tls_certs.cloned(),
            tls_server_name: tls_server_name.map(String::from),
            closed: AtomicBool::new(false),
        })
    }

    /// Get the underlying fred client.
    pub fn inner(&self) -> &Client {
        &self.client
    }

    /// Get the client configuration.
    pub fn config(&self) -> &ValkeyClientConfig {
        &self.config
    }

    /// Get the TLS certificate data this client was constructed with, if any.
    ///
    /// Returns the certificates passed to [`Self::connect_single`] so that derived
    /// connections (e.g., to a source node during slot migration) can reuse them.
    /// Returns `None` for clients built via [`Self::connect`], which uses
    /// path-based TLS configuration instead of in-memory certificate data.
    pub fn tls_certs(&self) -> Option<&TlsCertData> {
        self.tls_certs.as_ref()
    }

    /// Get the TLS server name (SNI) this client was constructed with, if any.
    pub fn tls_server_name(&self) -> Option<&str> {
        self.tls_server_name.as_deref()
    }

    /// Check if the client is connected.
    pub fn is_connected(&self) -> bool {
        self.client.is_connected()
    }

    /// Close the connection.
    ///
    /// Idempotent: subsequent calls (and the [`Drop`] impl) are no-ops once teardown
    /// has been initiated.
    pub async fn close(&self) -> Result<(), ValkeyError> {
        if self.closed.swap(true, Ordering::SeqCst) {
            return Ok(());
        }
        self.client.quit().await?;
        Ok(())
    }

    /// Ping the server.
    #[instrument(skip(self))]
    pub async fn ping(&self) -> Result<String, ValkeyError> {
        let response: String = self.client.ping(None).await?;
        Ok(response)
    }

    /// Get server info.
    #[instrument(skip(self))]
    pub async fn info(&self, section: Option<InfoKind>) -> Result<String, ValkeyError> {
        let response: String = self.client.info(section).await?;
        Ok(response)
    }

    /// Get cluster info.
    #[instrument(skip(self))]
    pub async fn cluster_info_raw(&self) -> Result<String, ValkeyError> {
        let response: String = self.client.cluster_info().await?;
        Ok(response)
    }

    /// Get cluster nodes.
    #[instrument(skip(self))]
    pub async fn cluster_nodes_raw(&self) -> Result<String, ValkeyError> {
        let response: String = self.client.cluster_nodes().await?;
        Ok(response)
    }

    /// Execute CLUSTER MEET to introduce a new node.
    #[instrument(skip(self))]
    pub async fn cluster_meet(&self, ip: &str, port: u16) -> Result<(), ValkeyError> {
        self.client.cluster_meet(ip, port).await?;
        Ok(())
    }

    /// Execute CLUSTER REPLICATE to make this node a replica of the specified master.
    #[instrument(skip(self))]
    pub async fn cluster_replicate(
        &self,
        master_node_id: &crate::crd::NodeId,
    ) -> Result<(), ValkeyError> {
        self.client
            .cluster_replicate(master_node_id.as_str())
            .await?;
        Ok(())
    }

    /// Execute CLUSTER ADDSLOTS to assign slots to this node.
    #[instrument(skip(self), fields(slot_count = slots.len()))]
    pub async fn cluster_add_slots(&self, slots: Vec<u16>) -> Result<(), ValkeyError> {
        self.client.cluster_add_slots(slots).await?;
        Ok(())
    }

    /// Execute CLUSTER ADDSLOTSRANGE to assign slot ranges to this node.
    #[instrument(skip(self))]
    pub async fn cluster_add_slots_range(
        &self,
        ranges: Vec<(u16, u16)>,
    ) -> Result<(), ValkeyError> {
        for (start, end) in ranges {
            let slots: Vec<u16> = (start..=end).collect();
            self.client.cluster_add_slots(slots).await?;
        }
        Ok(())
    }

    /// Execute CLUSTER FAILOVER for a replica to take over from its master.
    #[instrument(skip(self))]
    pub async fn cluster_failover(&self) -> Result<(), ValkeyError> {
        self.client.cluster_failover(None).await?;
        Ok(())
    }

    /// Execute CLUSTER FAILOVER FORCE.
    #[instrument(skip(self))]
    pub async fn cluster_failover_force(&self) -> Result<(), ValkeyError> {
        self.client
            .cluster_failover(Some(ClusterFailoverFlag::Force))
            .await?;
        Ok(())
    }

    /// Execute CLUSTER FAILOVER TAKEOVER.
    #[instrument(skip(self))]
    pub async fn cluster_failover_takeover(&self) -> Result<(), ValkeyError> {
        self.client
            .cluster_failover(Some(ClusterFailoverFlag::Takeover))
            .await?;
        Ok(())
    }

    /// Execute CLUSTER FORGET to remove a node from the cluster.
    #[instrument(skip(self))]
    pub async fn cluster_forget(&self, node_id: &crate::crd::NodeId) -> Result<(), ValkeyError> {
        self.client.cluster_forget(node_id.as_str()).await?;
        Ok(())
    }

    /// Execute CLUSTER RESET to reset the node.
    #[instrument(skip(self))]
    pub async fn cluster_reset(&self, hard: bool) -> Result<(), ValkeyError> {
        let mode = if hard {
            Some(ClusterResetFlag::Hard)
        } else {
            Some(ClusterResetFlag::Soft)
        };
        self.client.cluster_reset(mode).await?;
        Ok(())
    }

    /// Execute CLUSTER SAVECONFIG to save cluster config to disk.
    #[instrument(skip(self))]
    pub async fn cluster_saveconfig(&self) -> Result<(), ValkeyError> {
        self.client.cluster_saveconfig().await?;
        Ok(())
    }

    /// Execute CLUSTER DELSLOTS to remove slots from this node.
    #[instrument(skip(self), fields(slot_count = slots.len()))]
    pub async fn cluster_del_slots(&self, slots: Vec<u16>) -> Result<(), ValkeyError> {
        self.client.cluster_del_slots(slots).await?;
        Ok(())
    }

    /// Execute CLUSTER SETSLOT to set slot state.
    /// Used for slot migration: IMPORTING, MIGRATING, NODE, STABLE
    #[instrument(skip(self))]
    pub async fn cluster_setslot(
        &self,
        slot: u16,
        state: ClusterSetSlotState,
    ) -> Result<(), ValkeyError> {
        use fred::types::cluster::ClusterSetSlotState as FredState;

        let fred_state = match state {
            ClusterSetSlotState::Importing => FredState::Importing,
            ClusterSetSlotState::Migrating => FredState::Migrating,
            ClusterSetSlotState::Node(node_id) => FredState::Node(node_id.into_inner()),
            ClusterSetSlotState::Stable => FredState::Stable,
        };

        self.client.cluster_setslot(slot, fred_state).await?;
        Ok(())
    }

    /// Execute CLUSTER GETKEYSINSLOT to get keys in a slot.
    #[instrument(skip(self))]
    pub async fn cluster_get_keys_in_slot(
        &self,
        slot: u16,
        count: u64,
    ) -> Result<Vec<String>, ValkeyError> {
        let keys: Vec<String> = self.client.cluster_get_keys_in_slot(slot, count).await?;
        Ok(keys)
    }

    /// Execute CLUSTER COUNTKEYSINSLOT to count keys in a slot.
    #[instrument(skip(self))]
    pub async fn cluster_count_keys_in_slot(&self, slot: u16) -> Result<u64, ValkeyError> {
        let count: u64 = self.client.cluster_count_keys_in_slot(slot).await?;
        Ok(count)
    }

    /// Execute CLUSTER KEYSLOT to determine which slot a key maps to.
    #[instrument(skip(self))]
    pub async fn cluster_keyslot(&self, key: &str) -> Result<u16, ValkeyError> {
        let slot: u16 = self.client.cluster_keyslot(key).await?;
        Ok(slot)
    }

    /// Execute CLUSTER MYID to get this node's ID.
    #[instrument(skip(self))]
    pub async fn cluster_myid(&self) -> Result<String, ValkeyError> {
        let id: String = self.client.cluster_myid().await?;
        Ok(id)
    }

    /// Execute ROLE command to get the role of this node.
    ///
    /// Returns the role as a string: "master" or "slave" (replica).
    /// Used to verify failover completion.
    #[instrument(skip(self))]
    pub async fn role(&self) -> Result<String, ValkeyError> {
        // ROLE command returns an array: [role, ...]
        // For master: ["master", offset, [replicas...]]
        // For replica: ["slave", master_ip, master_port, state, offset]
        let cmd = CustomCommand::new("ROLE", None, false);
        let response: Value = self.client.custom(cmd, Vec::<&str>::new()).await?;

        // Parse the response - ROLE returns an array with role as first element
        // ROLE returns: ["master", offset, [replicas...]] or ["slave", master_ip, master_port, state, offset]
        let role_vec: Vec<Value> = response.convert()?;
        if let Some(first) = role_vec.first() {
            // Try to convert first element to string (clone since we can't move from reference)
            let first_clone = first.clone();
            let role: String = first_clone.convert()?;
            Ok(role)
        } else {
            Err(ValkeyError::InvalidConfig(
                "ROLE command returned empty array".to_string(),
            ))
        }
    }

    /// Execute WAIT command for synchronous replication.
    ///
    /// WAIT blocks until the specified number of replicas have acknowledged
    /// all previous write commands, or until the timeout is reached.
    ///
    /// This improves consistency guarantees by ensuring writes are replicated
    /// before proceeding with critical operations like failover.
    ///
    /// # Arguments
    /// * `numreplicas` - Number of replicas to wait for
    /// * `timeout_ms` - Timeout in milliseconds (0 = wait forever)
    ///
    /// # Returns
    /// Number of replicas that acknowledged the writes (may be less than numreplicas if timeout)
    #[instrument(skip(self), fields(numreplicas, timeout_ms))]
    pub async fn wait(&self, numreplicas: u64, timeout_ms: u64) -> Result<u64, ValkeyError> {
        // WAIT numreplicas timeout
        let numreplicas_str = numreplicas.to_string();
        let timeout_ms_str = timeout_ms.to_string();
        let args: Vec<String> = vec![numreplicas_str, timeout_ms_str];
        let cmd = CustomCommand::new("WAIT", None, false);
        let response: i64 = self.client.custom(cmd, args).await?;
        Ok(response as u64)
    }

    /// Verify that a failover has completed by checking the node's role.
    ///
    /// Polls the node until it shows as "master" or timeout is reached.
    /// Used after CLUSTER FAILOVER to ensure the replica was promoted.
    #[instrument(skip(self), fields(node = %node_id))]
    pub async fn verify_failover_completed(
        &self,
        node_id: &crate::crd::NodeId,
        timeout: Duration,
    ) -> Result<bool, ValkeyError> {
        let start = std::time::Instant::now();
        let poll_interval = Duration::from_millis(500);

        loop {
            if start.elapsed() > timeout {
                return Ok(false);
            }

            // Check role using ROLE command
            match self.role().await {
                Ok(role) => {
                    if role.to_lowercase() == "master" {
                        info!(node = %node_id, "Failover verified: node is now master");
                        return Ok(true);
                    }
                    debug!(
                        node = %node_id,
                        role = %role,
                        "Waiting for failover to complete, current role: {}",
                        role
                    );
                }
                Err(e) => {
                    debug!(
                        node = %node_id,
                        error = %e,
                        "Failed to get role, will retry"
                    );
                }
            }

            // Also check INFO REPLICATION as a secondary verification
            match self.info(Some(InfoKind::Replication)).await {
                Ok(info) => {
                    if info.contains("role:master") {
                        info!(node = %node_id, "Failover verified via INFO REPLICATION: role is master");
                        return Ok(true);
                    }
                }
                Err(e) => {
                    debug!(
                        node = %node_id,
                        error = %e,
                        "Failed to get replication info, will retry"
                    );
                }
            }

            tokio::time::sleep(poll_interval).await;
        }
    }

    /// Execute CLUSTER MIGRATESLOTS (Valkey 9.0+ atomic slot migration).
    ///
    /// Atomically migrates a range of slots from this node to the target node.
    /// This is the recommended method for slot migration as it's faster, more reliable,
    /// and prevents data loss compared to CLUSTER SETSLOT method.
    ///
    /// # Arguments
    /// * `start_slot` - First slot in the range to migrate
    /// * `end_slot` - Last slot in the range to migrate (inclusive)
    /// * `target_node_id` - Node ID of the target node receiving the slots
    #[instrument(skip(self), fields(start_slot, end_slot, target_node = %target_node_id))]
    pub async fn cluster_migrateslots(
        &self,
        start_slot: u16,
        end_slot: u16,
        target_node_id: &crate::crd::NodeId,
    ) -> Result<(), ValkeyError> {
        // CLUSTER MIGRATESLOTS SLOTSRANGE <start> <end> NODE <target-node-id>
        let start_slot_str = start_slot.to_string();
        let end_slot_str = end_slot.to_string();
        let target_node_id_str = target_node_id.to_string();
        let cmd_args: Vec<String> = vec![
            "MIGRATESLOTS".to_string(),
            "SLOTSRANGE".to_string(),
            start_slot_str,
            end_slot_str,
            "NODE".to_string(),
            target_node_id_str,
        ];
        let cmd = CustomCommand::new("CLUSTER", None, false);
        let _: String = self.client.custom(cmd, cmd_args).await?;
        Ok(())
    }

    /// Get status of slot migrations using CLUSTER GETSLOTMIGRATIONS.
    ///
    /// Returns information about in-progress and recently completed slot migrations.
    /// Can be called on either source or target node.
    ///
    /// The response is a complex RESP array structure. This function returns a
    /// structured representation that can be parsed for migration status.
    #[instrument(skip(self))]
    pub async fn cluster_getslotmigrations(&self) -> Result<Vec<SlotMigrationInfo>, ValkeyError> {
        // CLUSTER GETSLOTMIGRATIONS returns an array of migration info
        let cmd = CustomCommand::new("CLUSTER", None, false);
        let response: Value = self.client.custom(cmd, vec!["GETSLOTMIGRATIONS"]).await?;

        // Parse the response - it's an array of migration entries
        // Each entry is a map-like structure with fields like:
        // slot_ranges, state, operation, etc.
        let migrations = parse_slot_migrations(response)?;
        Ok(migrations)
    }

    /// Cancel all active slot migrations using CLUSTER CANCELSLOTMIGRATIONS.
    ///
    /// Cancels all active atomic slot migrations for which this node is the source.
    /// Can be sent to the whole cluster to cancel all migrations.
    #[instrument(skip(self))]
    pub async fn cluster_cancelslotmigrations(&self) -> Result<(), ValkeyError> {
        // CLUSTER CANCELSLOTMIGRATIONS
        let cmd = CustomCommand::new("CLUSTER", None, false);
        let _: String = self
            .client
            .custom(cmd, vec!["CANCELSLOTMIGRATIONS"])
            .await?;
        Ok(())
    }

    // TODO: Add bgsave when i-server feature is enabled
    // /// Execute BGSAVE to trigger a background RDB save.
    // #[instrument(skip(self))]
    // pub async fn bgsave(&self) -> Result<(), ValkeyError> {
    //     self.client.bgsave(false).await?;
    //     Ok(())
    // }
}

impl Drop for ValkeyClient {
    fn drop(&mut self) {
        if self.closed.swap(true, Ordering::SeqCst) {
            return;
        }

        // fred's router task holds its own Arc<ClientInner>; dropping this handle
        // does not close the socket. quit() is the only teardown.
        let client = self.client.clone();

        // Handle::try_current() rather than tokio::spawn: Drop can run outside a
        // runtime (unit tests, runtime shutdown) where spawn would panic.
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                if let Err(e) = client.quit().await {
                    debug!(error = %e, "Background client quit failed");
                }
            });
        }
    }
}

/// Build a TLS connector from certificate data.
///
/// Creates a rustls ClientConfig with the provided CA certificate and optional
/// client certificate for mTLS, then wraps it in a fred TlsConnector.
///
/// The server's certificate is verified against the CA using strict rustls
/// validation. The SNI name sent during the handshake comes from
/// `Server.tls_server_name` (set by the caller of `connect_single`), which
/// decouples the TCP dial target (e.g. 127.0.0.1 via port-forward) from the
/// name the server proves ownership of.
fn build_tls_connector(certs: &TlsCertData) -> Result<TlsConnector, ValkeyError> {
    use rustls::pki_types::PrivateKeyDer;
    use rustls::pki_types::pem::PemObject;
    use rustls::{ClientConfig, RootCertStore};

    let mut root_store = RootCertStore::empty();
    let ca_certs = CertificateDer::pem_slice_iter(certs.ca_cert_pem.as_slice())
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| ValkeyError::Connection(format!("Failed to parse CA certificate: {}", e)))?;

    for cert in ca_certs {
        root_store
            .add(cert)
            .map_err(|e| ValkeyError::Connection(format!("Failed to add CA certificate: {}", e)))?;
    }

    let config = if let (Some(cert_pem), Some(key_pem)) =
        (&certs.client_cert_pem, &certs.client_key_pem)
    {
        let client_certs = CertificateDer::pem_slice_iter(cert_pem.as_slice())
            .collect::<Result<Vec<CertificateDer<'static>>, _>>()
            .map_err(|e| {
                ValkeyError::Connection(format!("Failed to parse client certificate: {}", e))
            })?;

        let client_key = PrivateKeyDer::from_pem_slice(key_pem.as_slice())
            .map_err(|e| ValkeyError::Connection(format!("Failed to parse client key: {}", e)))?;

        ClientConfig::builder()
            .with_root_certificates(root_store)
            .with_client_auth_cert(client_certs, client_key)
            .map_err(|e| ValkeyError::Connection(format!("Failed to build TLS config: {}", e)))?
    } else {
        ClientConfig::builder()
            .with_root_certificates(root_store)
            .with_no_client_auth()
    };

    Ok(TlsConnector::from(config))
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::get_unwrap
)]
mod tests {
    use super::*;

    #[test]
    fn test_config_default() {
        let config = ValkeyClientConfig::default();
        assert!(config.hosts.is_empty());
        assert!(config.tls.is_none());
        assert!(config.password.is_none());
        assert_eq!(config.connection_timeout, Duration::from_secs(10));
        assert_eq!(config.command_timeout, Duration::from_secs(30));
    }

    #[test]
    fn test_config_builder() {
        let config = ValkeyClientConfig::new(vec![("localhost".to_string(), 6379)])
            .with_password("secret".to_string())
            .with_connection_timeout(Duration::from_secs(5))
            .with_command_timeout(Duration::from_secs(15));

        assert_eq!(config.hosts.len(), 1);
        assert_eq!(config.hosts[0], ("localhost".to_string(), 6379));
        assert_eq!(config.password, Some("secret".to_string()));
        assert_eq!(config.connection_timeout, Duration::from_secs(5));
        assert_eq!(config.command_timeout, Duration::from_secs(15));
    }

    #[test]
    fn test_slot_migration_info_is_in_progress() {
        // Terminal states should return false
        let success = SlotMigrationInfo {
            state: Some("success".to_string()),
            ..Default::default()
        };
        assert!(!success.is_in_progress());

        let failed = SlotMigrationInfo {
            state: Some("failed".to_string()),
            ..Default::default()
        };
        assert!(!failed.is_in_progress());

        let cancelled = SlotMigrationInfo {
            state: Some("cancelled".to_string()),
            ..Default::default()
        };
        assert!(!cancelled.is_in_progress());

        // Active states should return true
        let migrating = SlotMigrationInfo {
            state: Some("migrating".to_string()),
            ..Default::default()
        };
        assert!(migrating.is_in_progress());

        let syncing = SlotMigrationInfo {
            state: Some("syncing".to_string()),
            ..Default::default()
        };
        assert!(syncing.is_in_progress());

        // None state should return false
        let no_state = SlotMigrationInfo::default();
        assert!(!no_state.is_in_progress());
    }

    #[test]
    fn test_slot_migration_info_overlaps_range() {
        let info = SlotMigrationInfo {
            slot_range: Some((100, 200)),
            ..Default::default()
        };

        // Exact match
        assert!(info.overlaps_range(100, 200));

        // Partial overlap at start
        assert!(info.overlaps_range(50, 150));

        // Partial overlap at end
        assert!(info.overlaps_range(150, 250));

        // Query range contains migration range
        assert!(info.overlaps_range(50, 250));

        // Migration range contains query range
        assert!(info.overlaps_range(120, 180));

        // No overlap - before
        assert!(!info.overlaps_range(0, 99));

        // No overlap - after
        assert!(!info.overlaps_range(201, 300));

        // Edge case - adjacent ranges don't overlap
        assert!(!info.overlaps_range(201, 250));
        assert!(!info.overlaps_range(50, 99));

        // Edge case - touching at boundary should overlap
        assert!(info.overlaps_range(50, 100));
        assert!(info.overlaps_range(200, 250));

        // No slot range set
        let no_range = SlotMigrationInfo::default();
        assert!(!no_range.overlaps_range(100, 200));
    }

    #[test]
    fn test_parse_slot_migrations_empty() {
        // Null value should return empty vec
        let result = parse_slot_migrations(Value::Null).unwrap();
        assert!(result.is_empty());
    }

    #[test]
    fn test_parse_slot_migrations_single_migration() {
        // Simulate a RESP array response for a single migration
        // Structure: [[key1, val1, key2, val2, ...]]
        let migration_entry = Value::Array(vec![
            Value::String("slot_ranges".into()),
            Value::String("0-2730".into()),
            Value::String("state".into()),
            Value::String("migrating".into()),
            Value::String("operation".into()),
            Value::String("EXPORT".into()),
        ]);
        let response = Value::Array(vec![migration_entry]);

        let result = parse_slot_migrations(response).unwrap();
        assert_eq!(result.len(), 1);

        let info = &result[0];
        assert_eq!(info.slot_range, Some((0, 2730)));
        assert_eq!(info.state, Some("migrating".to_string()));
        assert_eq!(info.operation, Some("EXPORT".to_string()));
        assert!(info.is_in_progress());
    }

    #[test]
    fn test_parse_slot_migrations_multiple_migrations() {
        let migration1 = Value::Array(vec![
            Value::String("slot_ranges".into()),
            Value::String("0-5000".into()),
            Value::String("state".into()),
            Value::String("success".into()),
        ]);
        let migration2 = Value::Array(vec![
            Value::String("slot_ranges".into()),
            Value::String("5001-10000".into()),
            Value::String("state".into()),
            Value::String("migrating".into()),
        ]);
        let response = Value::Array(vec![migration1, migration2]);

        let result = parse_slot_migrations(response).unwrap();
        assert_eq!(result.len(), 2);

        // First migration - completed
        assert_eq!(result[0].slot_range, Some((0, 5000)));
        assert_eq!(result[0].state, Some("success".to_string()));
        assert!(!result[0].is_in_progress());

        // Second migration - in progress
        assert_eq!(result[1].slot_range, Some((5001, 10000)));
        assert_eq!(result[1].state, Some("migrating".to_string()));
        assert!(result[1].is_in_progress());
    }

    #[test]
    fn test_parse_slot_migrations_invalid_range_format() {
        // Invalid slot range format should be handled gracefully
        let migration = Value::Array(vec![
            Value::String("slot_ranges".into()),
            Value::String("invalid".into()),
            Value::String("state".into()),
            Value::String("migrating".into()),
        ]);
        let response = Value::Array(vec![migration]);

        let result = parse_slot_migrations(response).unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].slot_range, None);
        assert_eq!(result[0].state, Some("migrating".to_string()));
    }

    #[test]
    fn test_parse_slot_migrations_empty_array() {
        let response = Value::Array(vec![]);
        let result = parse_slot_migrations(response).unwrap();
        assert!(result.is_empty());
    }

    #[test]
    fn test_tls_certs_accessor_default_for_connect_config() {
        // Clients built without TLS data must report no certificates.
        let client = ValkeyClient {
            client: Builder::default_centralized().build().unwrap(),
            config: ValkeyClientConfig::default(),
            tls_certs: None,
            tls_server_name: None,
            closed: AtomicBool::new(false),
        };
        assert!(client.tls_certs().is_none());
    }

    #[test]
    fn test_tls_certs_accessor_roundtrips_value() {
        // Mirrors what connect_single does: the value passed in must be
        // accessible via the public accessor so derived connections (e.g.,
        // migrate_slots_atomic's source-node client) can reuse it.
        let certs = TlsCertData {
            ca_cert_pem: b"-----BEGIN CERTIFICATE-----\nfake-ca\n-----END CERTIFICATE-----\n"
                .to_vec(),
            client_cert_pem: Some(b"client-cert".to_vec()),
            client_key_pem: Some(b"client-key".to_vec()),
        };
        let client = ValkeyClient {
            client: Builder::default_centralized().build().unwrap(),
            config: ValkeyClientConfig::default(),
            tls_certs: Some(certs.clone()),
            tls_server_name: None,
            closed: AtomicBool::new(false),
        };

        let stored = client.tls_certs().expect("certs should be present");
        assert_eq!(stored.ca_cert_pem, certs.ca_cert_pem);
        assert_eq!(stored.client_cert_pem, certs.client_cert_pem);
        assert_eq!(stored.client_key_pem, certs.client_key_pem);
    }

    /// Build an unconnected client for exercising teardown paths.
    fn test_client() -> ValkeyClient {
        ValkeyClient {
            client: Builder::default_centralized().build().unwrap(),
            config: ValkeyClientConfig::default(),
            tls_certs: None,
            tls_server_name: None,
            closed: AtomicBool::new(false),
        }
    }

    #[test]
    fn test_drop_outside_runtime_does_not_panic() {
        // Drop must tolerate running with no tokio runtime in scope, which is why
        // it uses Handle::try_current() instead of tokio::spawn.
        let client = test_client();
        drop(client);
    }

    #[tokio::test]
    async fn test_close_is_idempotent() {
        let client = test_client();
        assert!(!client.closed.load(Ordering::SeqCst));

        // The client was never connected, so quit() resolves without a socket to
        // tear down. The first close initiates teardown and flips the flag.
        assert!(client.close().await.is_ok());
        assert!(client.closed.load(Ordering::SeqCst));

        // The second close short-circuits on the flag instead of sending QUIT again.
        assert!(client.close().await.is_ok());
        assert!(client.closed.load(Ordering::SeqCst));
    }

    // The two tests below run on a current-thread runtime and read task counts with
    // no intervening await point, so the runtime cannot have polled (and retired)
    // a task spawned by Drop before the count is observed.

    #[tokio::test]
    async fn test_drop_without_close_spawns_quit_task() {
        let client = test_client();
        let before = tokio::runtime::Handle::current()
            .metrics()
            .num_alive_tasks();

        drop(client);

        let after = tokio::runtime::Handle::current()
            .metrics()
            .num_alive_tasks();
        assert_eq!(
            after,
            before + 1,
            "Drop must spawn a background quit task for an unclosed client"
        );
    }

    #[tokio::test]
    async fn test_drop_after_close_does_not_quit_again() {
        let client = test_client();
        assert!(client.close().await.is_ok());
        let before = tokio::runtime::Handle::current()
            .metrics()
            .num_alive_tasks();

        drop(client);

        let after = tokio::runtime::Handle::current()
            .metrics()
            .num_alive_tasks();
        assert_eq!(
            after, before,
            "Drop after close must not spawn a second quit task"
        );
    }

    // Throwaway self-signed P-256 certificate and its PKCS#8 key, generated
    // only for these tests. Used as both the CA and the client identity.
    const TEST_CERT_PEM: &str = "\
-----BEGIN CERTIFICATE-----
MIIBezCCASGgAwIBAgIUdu1yMQEv/3QTF4SbWr+FQHcVgnMwCgYIKoZIzj0EAwIw
EjEQMA4GA1UEAwwHdGVzdC1jYTAgFw0yNjEyMDMxOTQwNDJaGA8yMTI2MTEwOTE5
NDA0MlowEjEQMA4GA1UEAwwHdGVzdC1jYTBZMBMGByqGSM49AgEGCCqGSM49AwEH
A0IABP98rZ3RQ7lqL7YdfGNTWrBelAKAs8Azal3a/SrXdhQijdpy2s/ZoTtMl2fE
q5TIE2sAqugZWVXoXwY9angZNmujUzBRMB0GA1UdDgQWBBQoVEhIiyuQa0/sDgqu
Cp4FY0fBCjAfBgNVHSMEGDAWgBQoVEhIiyuQa0/sDgquCp4FY0fBCjAPBgNVHRMB
Af8EBTADAQH/MAoGCCqGSM49BAMCA0gAMEUCIQC0P0bOWrCcIMma5FzMolp477gW
Gxl3nA4U2gB1Ec2GtAIgAuF7UmoJQYTFTL8c9oHtyMMW/y7zsyBW1C6jr4zRfkw=
-----END CERTIFICATE-----
";
    const TEST_KEY_PEM: &str = "\
-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgWqVPb0Xqcak9pYNB
etM3VbRo1d+M6rI4KUuDsUf1z/KhRANCAAT/fK2d0UO5ai+2HXxjU1qwXpQCgLPA
M2pd2v0q13YUIo3actrP2aE7TJdnxKuUyBNrAKroGVlV6F8GPWp4GTZr
-----END PRIVATE KEY-----
";

    fn tls_data(client: bool) -> TlsCertData {
        TlsCertData {
            ca_cert_pem: TEST_CERT_PEM.as_bytes().to_vec(),
            client_cert_pem: client.then(|| TEST_CERT_PEM.as_bytes().to_vec()),
            client_key_pem: client.then(|| TEST_KEY_PEM.as_bytes().to_vec()),
        }
    }

    fn connector_err(certs: &TlsCertData) -> String {
        build_tls_connector(certs)
            .expect_err("expected build_tls_connector to fail")
            .to_string()
    }

    #[test]
    fn test_build_tls_connector_ca_only() {
        assert!(build_tls_connector(&tls_data(false)).is_ok());
    }

    #[test]
    fn test_build_tls_connector_with_client_cert() {
        assert!(build_tls_connector(&tls_data(true)).is_ok());
    }

    #[test]
    fn test_build_tls_connector_rejects_truncated_ca() {
        let truncated = TEST_CERT_PEM.lines().take(3).collect::<Vec<_>>().join("\n");
        let certs = TlsCertData {
            ca_cert_pem: truncated.into_bytes(),
            ..tls_data(false)
        };
        assert!(connector_err(&certs).contains("Failed to parse CA certificate"));
    }

    #[test]
    fn test_build_tls_connector_rejects_missing_client_key() {
        let certs = TlsCertData {
            client_key_pem: Some(TEST_CERT_PEM.as_bytes().to_vec()),
            ..tls_data(true)
        };
        assert!(connector_err(&certs).contains("Failed to parse client key"));
    }
}
