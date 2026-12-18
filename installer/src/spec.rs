use std::collections::{BTreeMap, BTreeSet};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::num::{NonZeroU16, NonZeroU64, NonZeroUsize};
use std::path::Path;

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use virtax_cluster::Overcommit;
use virtax_cluster::configuration::{MoveConnections, MoveReader, MoveWay, PutAway, Size};
use virtax_fabric_endpoint::{Block, Endpoint, Judged, Number, Said};

pub const DEFAULT_RELEASE_URL: &str = "https://storage.googleapis.com/virtax-releases";

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClusterSpec {
    #[serde(default)]
    pub release: ReleaseSpec,
    #[serde(default)]
    pub cluster: ClusterConfig,
    #[serde(default)]
    pub control: Vec<ControlNode>,
    #[serde(default)]
    pub worker: Vec<WorkerNode>,
    #[serde(default)]
    pub ingress: Vec<IngressNode>,
    /// A single node's network, set by the installer when every node is on one host: never in the file.
    #[serde(skip)]
    pub single_node: Option<crate::one_host::SingleNode>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReleaseSpec {
    /// Base HTTPS URL of the GCS bucket/prefix hosting `releases/<version>/...`
    #[serde(default = "default_release_url")]
    pub url: String,
    /// Release version to install, or `"latest"` to follow `releases/latest`
    #[serde(default = "latest")]
    pub version: String,
}

impl Default for ReleaseSpec {
    fn default() -> Self {
        Self {
            url: default_release_url(),
            version: latest(),
        }
    }
}

fn default_release_url() -> String {
    DEFAULT_RELEASE_URL.to_owned()
}

fn latest() -> String {
    "latest".to_owned()
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClusterConfig {
    /// Overlay CIDR for machines (defaults to Virtax's 10.64.0.0/10)
    pub addresses: Option<String>,
    /// Upstream DNS servers for machines (e.g. ["1.1.1.1", "8.8.8.8"])
    #[serde(default = "default_name_servers")]
    pub name_servers: Vec<String>,
    /// Public address ranges for ports and hosts
    #[serde(default)]
    pub ranges: Vec<toml::Value>,
    /// Optional public API hostname config (`[cluster.api]`)
    pub api: Option<toml::Value>,
    /// Optional public console hostname config (`[cluster.console]`)
    pub console: Option<toml::Value>,
    /// Optional OIDC sign-in provider (`[cluster.sign_in]`)
    pub sign_in: Option<toml::Value>,
    /// How long browser/OIDC sessions remain valid in seconds (defaults to 30 days)
    pub sessions_last: Option<u64>,
    /// Optional certificate issuers (`[[cluster.issuers]]`); if omitted, a self-signed CA issuer `"default"` is generated
    #[serde(default)]
    pub issuers: Vec<toml::Value>,
    /// Name of the default certificate issuer (defaults to `"default"` when no custom issuers are supplied)
    pub default_issuer: Option<String>,
    /// Seconds without a heartbeat before a node is considered dead (defaults to 30)
    pub dead_after: Option<u64>,
    /// Seconds a moved machine's existing outbound connections keep forwarding via its old worker (defaults to 3600)
    pub left_behind: Option<u64>,
    /// Seconds a moving machine is held still for the switch, what a move aims at; a fraction such as 0.05 (defaults to 0.05)
    pub move_still: Option<f64>,
    /// The longest a moving machine may be held still before the switch is called off, in seconds (defaults to 1)
    pub move_still_at_most: Option<f64>,
    /// Seconds every node must have been able to apply newer rules before the leader raises the cluster's rules to
    /// them (defaults to 3600; 0 raises at once)
    pub raise_after: Option<u64>,
    /// Optional host services (`[[cluster.host_services]]`)
    #[serde(default)]
    pub host_services: Vec<toml::Value>,
    /// Optional guest services (`[[cluster.guest_services]]`)
    #[serde(default)]
    pub guest_services: Vec<toml::Value>,
    /// Optional OpenTelemetry configuration (`[cluster.telemetry]`)
    pub telemetry: Option<TelemetrySpec>,
    /// Whether the cluster sends boxd its usage reports (`usage_reports = false` turns them off
    /// while a license allows it); written into every node's configuration as given
    pub usage_reports: Option<bool>,
    /// What the endpoints of the cluster's hosts in an EVPN fabric have in common (`[cluster.evpn]`),
    /// and what of the fabric no network may name
    pub evpn: Option<ClusterEvpn>,
}

/// `[cluster.evpn]`: the AS number and the links when every host has the same, said once, and the
/// routed networks and route targets reserved from the cluster's networks. It makes no host an
/// endpoint by itself.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClusterEvpn {
    #[serde(rename = "as", default, deserialize_with = "as_number")]
    pub number: Option<Number>,
    pub links: Option<Vec<String>>,
    /// Given to every control node as it is: `{ vnis = [...], targets = [...] }`
    pub reserved: Option<toml::Value>,
}

/// A worker's own `evpn` table: its endpoint address, and its AS number and links where they are
/// not the cluster part's. What it says wins over the cluster part, whole.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkerEvpn {
    #[serde(rename = "as", default, deserialize_with = "as_number")]
    pub number: Option<Number>,
    pub endpoint: Option<String>,
    pub links: Option<Vec<String>>,
}

/// An AS number as the cluster file writes it: a whole number, or a number that is not whole,
/// which the endpoint's one rule refuses as no AS number; anything else leaves the file unreadable.
fn as_number<'de, D: serde::Deserializer<'de>>(into: D) -> Result<Option<Number>, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Written {
        Whole(i64),
        NotWhole(
            #[expect(
                dead_code,
                reason = "read only to tell a number that is not whole from no number"
            )]
            f64,
        ),
    }
    Ok(Some(match Written::deserialize(into)? {
        Written::Whole(number) => Number::Whole(number),
        Written::NotWhole(_) => Number::NotWhole,
    }))
}

/// The addresses the cluster gives machines when the cluster file names none.
pub const MACHINE_ADDRESSES: &str = "10.64.0.0/10";

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TelemetrySpec {
    pub endpoint: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub protocol: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub headers: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub traces: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metrics: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub logs: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sample: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metrics_every: Option<u64>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub resource: BTreeMap<String, String>,
}

impl std::fmt::Debug for TelemetrySpec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let headers: BTreeMap<&str, &str> = self
            .headers
            .keys()
            .map(|k| (k.as_str(), "<redacted>"))
            .collect();
        f.debug_struct("TelemetrySpec")
            .field("endpoint", &self.endpoint)
            .field("protocol", &self.protocol)
            .field("headers", &headers)
            .field("traces", &self.traces)
            .field("metrics", &self.metrics)
            .field("logs", &self.logs)
            .field("sample", &self.sample)
            .field("metrics_every", &self.metrics_every)
            .field("resource", &self.resource)
            .finish()
    }
}

impl TelemetrySpec {
    pub fn validate(&self) -> Result<()> {
        let parsed = reqwest::Url::parse(&self.endpoint).with_context(|| {
            format!(
                "cluster.telemetry.endpoint {:?} is not a valid URL",
                self.endpoint
            )
        })?;
        match parsed.scheme() {
            "http" | "https" => {}
            scheme => bail!(
                "cluster.telemetry.endpoint must use http or https, got {:?}",
                scheme
            ),
        }
        if parsed.host_str().is_none() {
            bail!(
                "cluster.telemetry.endpoint {:?} must include a host",
                self.endpoint
            );
        }
        if let Some(protocol) = &self.protocol
            && !matches!(protocol.as_str(), "grpc" | "http")
        {
            bail!(
                "cluster.telemetry.protocol must be 'grpc' or 'http', got {:?}",
                protocol
            );
        }
        if let Some(sample) = self.sample
            && (!sample.is_finite() || !(0.0..=1.0).contains(&sample))
        {
            bail!(
                "cluster.telemetry.sample must be between 0 and 1, got {}",
                sample
            );
        }
        if let Some(0) = self.metrics_every {
            bail!("cluster.telemetry.metrics_every must be positive");
        }
        for key in self.headers.keys() {
            if key.trim().is_empty() {
                bail!("cluster.telemetry.headers cannot have an empty header name");
            }
        }
        Ok(())
    }
}

fn default_name_servers() -> Vec<String> {
    vec!["1.1.1.1".to_owned(), "8.8.8.8".to_owned()]
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ControlNode {
    pub name: String,
    /// SSH target (e.g. "ubuntu@192.0.2.10" or an ~/.ssh/config alias)
    pub ssh: String,
    /// Cluster-reachable IP/address for this control node
    pub at: String,
    /// Listen IP for control plane ports (defaults to `at`)
    pub listen: Option<IpAddr>,
    /// Console HTTP listen socket (defaults to `<listen>:7480`)
    pub console_listen: Option<SocketAddr>,
    /// The address and port the API also listens at for callers (vx, the SDKs), beside port 7400 of `listen`
    pub api_listen: Option<SocketAddr>,
}

impl ControlNode {
    pub fn listen_ip(&self) -> Result<IpAddr> {
        match self.listen {
            Some(ip) => Ok(ip),
            None => self.at.parse::<IpAddr>().with_context(|| {
                format!(
                    "control node '{}' must set `listen` when `at` ({:?}) is not an IP address",
                    self.name, self.at
                )
            }),
        }
    }

    /// Where callers reach this control node's API: `api_listen`, else port 7400 of `listen`.
    pub fn api_listen_addr(&self) -> Result<SocketAddr> {
        match self.api_listen {
            Some(addr) => Ok(addr),
            None => Ok(SocketAddr::new(self.listen_ip()?, virtax_control_api::PORT)),
        }
    }

    pub fn console_listen_addr(&self) -> Result<SocketAddr> {
        match self.console_listen {
            Some(addr) => Ok(addr),
            None => Ok(SocketAddr::new(self.listen_ip()?, 7480)),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkerNode {
    pub name: String,
    pub ssh: String,
    /// Underlay IPv4 address for this worker
    pub at: Ipv4Addr,
    /// Listen IP (defaults to `at`)
    pub listen: Option<IpAddr>,
    /// Outbound network interface for VM egress NAT (e.g. "eth0", "ens3")
    pub outside: Option<String>,
    /// Number of VMM processes started in advance on this worker (defaults to 2)
    pub spare: Option<u32>,
    /// Memory overcommit ratio (`>= 1.0`, or `"disabled"`; defaults to `2.0`)
    pub overcommit: Option<Overcommit>,
    /// Optional host-module swap file for cold guest memory pages (`{ file, size, keep? }`)
    pub put_away: Option<PutAway>,
    /// Maximum memory layer chain length per region before background merge (defaults to 8)
    pub longest: Option<u32>,
    /// How machines move away from this worker: `"straight"` (live rounds, default) or `"pool"`
    pub move_way: Option<MoveWay>,
    /// How a moving machine's memory is read: `"mapping"` or `"module"`; `"mapping"` unless
    /// given, and `"module"` unless given when `put_away` is set (which refuses `"mapping"`)
    pub move_reader: Option<MoveReader>,
    /// Whether host-module move reads are cross-checked against a mapping (default false;
    /// refused with `put_away`)
    pub move_self_check: Option<bool>,
    /// How a move's calls reach the worker the machine moves to: `"each"` (a connection of
    /// its own for each call, default) or `"shared"` (all of them on one connection)
    pub move_connections: Option<MoveConnections>,
    /// Optional directory for OCI image conversion scratch files (`--scratch`)
    pub scratch: Option<String>,
    /// Optional directory for VMM assets cache (`--vmm-assets`)
    pub vmm_assets: Option<String>,
    /// Optional initial byte slices of shared NVMe pools owned by this worker
    /// (e.g. ["storage-1:0..512GiB"] or ["storage-1:0:549755813888"]).
    /// Omit to let the cluster dynamically assign and reclaim 64 GiB pool pieces.
    #[serde(default)]
    pub stretches: Vec<String>,
    /// This host's endpoint in an EVPN fabric (`evpn = { as = ..., endpoint = "..." }`)
    pub evpn: Option<WorkerEvpn>,
    /// On a single node, the spans of ports the host's address gives out (`--public-ports LO-HI`): never in the file
    #[serde(skip)]
    pub public_ports: Vec<String>,
    /// On a single node, reading the single node's pinned maps (`--single-node-pins`): never in the file
    #[serde(skip)]
    pub single_node: bool,
    /// Storage configuration (NVMe-oF namespaces or file-backed pools)
    pub storage: WorkerStorageSpec,
}

impl WorkerNode {
    pub fn listen_ip(&self) -> IpAddr {
        self.listen.unwrap_or(IpAddr::V4(self.at))
    }

    /// This host's endpoint in a fabric, its own table with the cluster part, judged by everything
    /// the cluster file alone tells; none for a worker without an `evpn` table.
    pub fn endpoint(&self, cluster: &ClusterConfig) -> Result<Option<Endpoint>> {
        let Some(own) = &self.evpn else {
            return Ok(None);
        };
        let common = cluster.evpn.as_ref();
        let links = own
            .links
            .as_ref()
            .or_else(|| common.and_then(|common| common.links.as_ref()))
            .map_or(&[][..], Vec::as_slice);
        let said = Said {
            number: own
                .number
                .or_else(|| common.and_then(|common| common.number)),
            endpoint: own.endpoint.as_deref(),
            links,
        };
        let addresses = cluster.addresses.as_deref().unwrap_or(MACHINE_ADDRESSES);
        let machines = Block::parse(addresses).with_context(|| {
            format!("cluster.addresses ({addresses:?}) is not a block of IPv4 addresses")
        })?;
        let judged = Judged {
            node: IpAddr::V4(self.at),
            machines,
        };
        virtax_fabric_endpoint::endpoint(said, judged)
            .map(Some)
            .map_err(|wrong| {
                anyhow::anyhow!(
                    "worker '{}' evpn does not describe an endpoint in a fabric: {wrong} ({})",
                    self.name,
                    wrong.why()
                )
            })
    }

    pub fn resolved_stretches(&self) -> Result<Vec<ResolvedStretch>> {
        self.stretches
            .iter()
            .map(|stretch| parse_stretch(&self.name, stretch, &self.storage.pools))
            .collect()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedStretch {
    pub pool: String,
    pub from: u64,
    pub to: u64,
}

impl ResolvedStretch {
    pub fn to_flag_value(&self) -> String {
        format!("{}:{}:{}", self.pool, self.from, self.to)
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkerStorageSpec {
    /// Local write cache directory on the worker (defaults to `/var/lib/virtax/storage`)
    #[serde(default = "default_storage_local")]
    pub local: String,
    pub chunk: Option<u64>,
    pub queues: Option<NonZeroU16>,
    /// Seconds the storage server keeps pushing unpushed writes to the pool on shutdown (defaults to 100)
    #[serde(alias = "push_before_stop")]
    pub push_before_stop_seconds: Option<u64>,
    /// Shared NVMe-oF TCP target (required when any pool uses `nguid`)
    pub target: Option<NvmeTargetSpec>,
    pub pools: BTreeMap<String, StoragePoolSpec>,
}

fn default_storage_local() -> String {
    "/var/lib/virtax/storage".to_owned()
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct NvmeTargetSpec {
    pub paths: Vec<SocketAddr>,
    pub subsystem: String,
    pub host_nqn: String,
    pub host_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub connections: Option<NonZeroUsize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timeout_seconds: Option<NonZeroU64>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(untagged, deny_unknown_fields)]
pub enum StoragePoolSpec {
    Namespace { nguid: String },
    File { file: String, size: Size },
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IngressNode {
    pub name: String,
    pub ssh: String,
    pub at: String,
    pub listen: Option<IpAddr>,
    /// Outside addresses/CIDRs served by this ingress node
    pub addresses: Vec<String>,
    /// Optional authoritative DNS listener on this ingress node
    pub dns: Option<IngressDnsSpec>,
    /// Optional network interfaces to attach edge eBPF programs to (`--edge`)
    #[serde(default)]
    pub edge: Vec<String>,
    /// On a single node, set apart in its namespace with pins of its own: never in the file
    #[serde(skip)]
    pub set_apart: bool,
}

impl IngressNode {
    pub fn listen_ip(&self) -> Result<IpAddr> {
        match self.listen {
            Some(ip) => Ok(ip),
            None => self.at.parse::<IpAddr>().with_context(|| {
                format!(
                    "ingress node '{}' must set `listen` when `at` ({:?}) is not an IP address",
                    self.name, self.at
                )
            }),
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct IngressDnsSpec {
    pub address: String,
    pub name: String,
}

impl ClusterSpec {
    pub fn load(path: &Path) -> Result<Self> {
        let text = std::fs::read_to_string(path)
            .with_context(|| format!("failed to read {}", path.display()))?;
        Self::parse(&text).with_context(|| format!("invalid cluster spec in {}", path.display()))
    }

    pub fn parse(text: &str) -> Result<Self> {
        let mut file: toml::Table = toml::from_str(text).context("failed to parse TOML")?;
        let spec: Self = match crate::cluster_part::says_any(&file) {
            false => toml::from_str(text).context("failed to parse TOML")?,
            true => {
                crate::cluster_part::fill(&mut file)?;
                toml::Value::Table(file)
                    .try_into()
                    .context("failed to parse TOML")?
            }
        };
        spec.validate()?;
        Ok(spec)
    }

    pub fn validate(&self) -> Result<()> {
        let url = self.release.url.trim();
        if !(url.starts_with("https://") || url.starts_with("http://")) {
            bail!(
                "release.url must be an http:// or https:// URL (got {:?})",
                self.release.url
            );
        }
        if self.release.version.trim().is_empty() {
            bail!("release.version cannot be empty");
        }

        if let Some(telemetry) = &self.cluster.telemetry {
            telemetry.validate()?;
        }

        check_control_count(self.control.len())?;
        check_move_still(self.cluster.move_still, self.cluster.move_still_at_most)?;

        let mut names = BTreeSet::new();
        for node in &self.control {
            check_unique_name(&mut names, &node.name, "control")?;
            check_non_empty(&node.ssh, "control.ssh", &node.name)?;
            check_non_empty(&node.at, "control.at", &node.name)?;
            let console = node.console_listen_addr()?;
            if let Some(api) = node.api_listen
                && virtax_cluster::configuration::clash(api, console)
            {
                bail!(
                    "control '{}' api_listen {api} cannot be bound beside the console beside it at {console}: both take port {}; give api_listen another address or port, or leave it out",
                    node.name,
                    api.port()
                );
            }
        }

        // Track (from, to, worker_name, pool_name) per normalized NVMe namespace NGUID so no two
        // workers accidentally allocate from overlapping ranges of the same shared namespace.
        let mut by_nguid: BTreeMap<String, Vec<(u64, u64, String, String)>> = BTreeMap::new();

        for node in &self.worker {
            check_unique_name(&mut names, &node.name, "worker")?;
            check_non_empty(&node.ssh, "worker.ssh", &node.name)?;
            check_push_before_stop(&node.name, node.storage.push_before_stop_seconds)?;
            if let Some(outside) = &node.outside {
                check_non_empty(outside, "worker.outside", &node.name)?;
                if outside.chars().any(char::is_whitespace) {
                    bail!(
                        "worker '{}' outside interface {:?} cannot contain whitespace",
                        node.name,
                        outside
                    );
                }
            }
            if let Some(scratch) = &node.scratch {
                check_non_empty(scratch, "worker.scratch", &node.name)?;
                if scratch.chars().any(char::is_whitespace) {
                    bail!(
                        "worker '{}' scratch path {:?} cannot contain whitespace",
                        node.name,
                        scratch
                    );
                }
            }
            if let Some(vmm_assets) = &node.vmm_assets {
                check_non_empty(vmm_assets, "worker.vmm_assets", &node.name)?;
                if vmm_assets.chars().any(char::is_whitespace) {
                    bail!(
                        "worker '{}' vmm_assets path {:?} cannot contain whitespace",
                        node.name,
                        vmm_assets
                    );
                }
            }
            if let Some(put_away) = &node.put_away {
                let file = put_away.file.to_str().ok_or_else(|| {
                    anyhow::anyhow!("worker '{}' put_away.file must be valid UTF-8", node.name)
                })?;
                check_non_empty(file, "worker.put_away.file", &node.name)?;
                if put_away.size.0 == 0 {
                    bail!(
                        "worker '{}' put_away.size must be greater than zero",
                        node.name
                    );
                }
                if node.move_reader == Some(MoveReader::Mapping) {
                    bail!(
                        "worker '{}' sets put_away and move_reader = \"mapping\": a worker that puts memory away reads it for a move through the host module; leave move_reader out or set it to \"module\"",
                        node.name
                    );
                }
                if node.move_self_check == Some(true) {
                    bail!(
                        "worker '{}' sets put_away and move_self_check = true: the check reads its samples through a mapping, which would bring pages put away back into memory; leave move_self_check out or set it to false",
                        node.name
                    );
                }
            }
            if let Some(target) = &node.storage.target {
                if target.paths.is_empty() {
                    bail!(
                        "worker '{}' storage.target.paths must contain at least one NVMe-oF endpoint",
                        node.name
                    );
                }
                check_non_empty(&target.subsystem, "storage.target.subsystem", &node.name)?;
                check_non_empty(&target.host_nqn, "storage.target.host_nqn", &node.name)?;
                normalize_uuid_hex(&target.host_id, "storage.target.host_id", &node.name)?;
            }
            if let Some(chunk) = node.storage.chunk
                && (chunk == 0 || !chunk.is_multiple_of(4096))
            {
                bail!(
                    "worker '{}' storage.chunk ({chunk}) must be a non-zero multiple of 4096",
                    node.name
                );
            }
            if node.storage.pools.is_empty() {
                bail!(
                    "worker '{}' must configure at least one pool under storage.pools",
                    node.name
                );
            }

            let mut pool_nguids = BTreeMap::new();
            for (pool_name, pool) in &node.storage.pools {
                match pool {
                    StoragePoolSpec::Namespace { nguid } => {
                        if node.storage.target.is_none() {
                            bail!(
                                "worker '{}' storage pool '{pool_name}' uses an NVMe namespace, so [worker.storage.target] is required",
                                node.name
                            );
                        }
                        let normalized = normalize_uuid_hex(
                            nguid,
                            &format!("storage.pools.{pool_name}.nguid"),
                            &node.name,
                        )?;
                        pool_nguids.insert(pool_name.as_str(), normalized);
                    }
                    StoragePoolSpec::File { file, size } => {
                        check_non_empty(
                            file,
                            &format!("storage.pools.{pool_name}.file"),
                            &node.name,
                        )?;
                        if size.0 == 0 {
                            bail!(
                                "worker '{}' storage.pools.{pool_name}.size must be greater than zero",
                                node.name
                            );
                        }
                    }
                }
            }

            for stretch in node.resolved_stretches()? {
                if let Some(nguid) = pool_nguids.get(stretch.pool.as_str()) {
                    by_nguid.entry(nguid.clone()).or_default().push((
                        stretch.from,
                        stretch.to,
                        node.name.clone(),
                        stretch.pool,
                    ));
                }
            }
        }

        check_file_pools(&self.worker)?;
        check_evpn(self)?;

        for (nguid, mut spans) in by_nguid {
            spans.sort_by_key(|(from, to, _, _)| (*from, *to));
            for pair in spans.windows(2) {
                let (a_from, a_to, a_worker, a_pool) = &pair[0];
                let (b_from, b_to, b_worker, b_pool) = &pair[1];
                if b_from < a_to {
                    bail!(
                        "overlapping worker stretches on NVMe namespace {nguid}: worker '{a_worker}' ({a_pool}:{a_from}..{a_to}) overlaps worker '{b_worker}' ({b_pool}:{b_from}..{b_to}); each worker must own a disjoint byte range of a shared namespace"
                    );
                }
            }
        }

        for node in &self.ingress {
            check_unique_name(&mut names, &node.name, "ingress")?;
            check_non_empty(&node.ssh, "ingress.ssh", &node.name)?;
            check_non_empty(&node.at, "ingress.at", &node.name)?;
            node.listen_ip()?;
            if node.addresses.is_empty() {
                bail!(
                    "ingress '{}' must list at least one outside address in `addresses`",
                    node.name
                );
            }
            for card in &node.edge {
                if card.is_empty() || card.chars().any(char::is_whitespace) {
                    bail!(
                        "ingress '{}' edge interface {:?} must be non-empty without whitespace",
                        node.name,
                        card
                    );
                }
            }
        }

        self.check_example_names()
    }

    /// Refuses a name the file gives for the API, the console or the sign-in's console that is one kept for examples:
    /// such a name is the starter's, left as it was, and never reaches the cluster.
    fn check_example_names(&self) -> Result<()> {
        let hostname = |table: &Option<toml::Value>| {
            table
                .as_ref()
                .and_then(|table| table.get("hostname"))
                .and_then(toml::Value::as_str)
                .map(str::to_owned)
        };
        let sign_in = self
            .cluster
            .sign_in
            .as_ref()
            .and_then(|table| table.get("console"))
            .and_then(toml::Value::as_str)
            .and_then(|console| reqwest::Url::parse(console).ok())
            .and_then(|url| url.host_str().map(str::to_owned));
        let named = [
            ("[cluster.api] hostname", hostname(&self.cluster.api)),
            (
                "[cluster.console] hostname",
                hostname(&self.cluster.console),
            ),
            ("[cluster.sign_in] console", sign_in),
        ];
        for (place, name) in named {
            let Some(name) = name else {
                continue;
            };
            if let Some(kept) = kept_for_examples(&name) {
                bail!(
                    "{place} is {name:?}, a name kept for examples ({kept}) that no cluster is reached at: give the cluster's own name in DNS, or leave the line out"
                );
            }
        }
        Ok(())
    }

    /// What is said, and not refused, of an ingress node that answers DNS under a name kept for examples: nothing
    /// depends on the name until a zone is delegated to it, and leaving the line out would end the DNS it answers.
    pub fn example_name_warnings(&self) -> Vec<String> {
        self.ingress
            .iter()
            .filter_map(|node| Some((&node.name, &node.dns.as_ref()?.name)))
            .filter(|(_, name)| kept_for_examples(name).is_some())
            .map(|(node, name)| {
                format!(
                    "ingress '{node}' answers DNS as {name:?}, a name kept for examples: the zones the cluster answers name a server nobody reaches; give the name that is delegated to this address"
                )
            })
            .collect()
    }
}

/// The names kept for examples that `name` is or lies under: example.com, example.org, example.net, and every name
/// under .example, .test or .invalid.
pub(crate) fn kept_for_examples(name: &str) -> Option<&'static str> {
    let name = name.trim_end_matches('.').to_ascii_lowercase();
    for kept in ["example.com", "example.org", "example.net"] {
        if name == kept || name.ends_with(&format!(".{kept}")) {
            return Some(kept);
        }
    }
    let last = name.rsplit('.').next().unwrap_or("");
    [".example", ".test", ".invalid"]
        .into_iter()
        .find(|kept| kept[1..] == *last)
}

/// Every worker's endpoint in a fabric, its own table with the cluster part, judged as its own
/// program judges it, and what the cluster part reserves read as a control node reads it.
fn check_evpn(spec: &ClusterSpec) -> Result<()> {
    let mut given: BTreeMap<Ipv4Addr, &str> = BTreeMap::new();
    for node in &spec.worker {
        if let Some(endpoint) = node.endpoint(&spec.cluster)?
            && let Some(first) = given.insert(endpoint.address, &node.name)
        {
            bail!(
                "workers '{first}' and '{}' give one endpoint address, {}: no two hosts of a fabric have the same one",
                node.name,
                endpoint.address
            );
        }
    }
    if let Some(reserved) = spec
        .cluster
        .evpn
        .as_ref()
        .and_then(|evpn| evpn.reserved.clone())
    {
        reserved
            .try_into::<virtax_cluster::configuration::Reserved>()
            .context("cluster.evpn.reserved is not a list of routed networks and route targets")?;
    }
    Ok(())
}

/// The cluster takes one control node, or three, or five: an odd number, so
/// that more than half of them can always agree, and no more than five.
pub const MOST_CONTROL_NODES: usize = 5;

fn check_control_count(count: usize) -> Result<()> {
    if count == 0 {
        bail!("[[control]] is one control node, or three, or five: cluster.toml has none");
    }
    if count.is_multiple_of(2) {
        bail!(
            "[[control]] is one control node, or three, or five: cluster.toml has {count}, an even number"
        );
    }
    if count > MOST_CONTROL_NODES {
        bail!(
            "[[control]] is one control node, or three, or five: cluster.toml has {count}, more than five"
        );
    }
    Ok(())
}

/// A file pool is a file on its own worker's disk, which no other worker
/// reaches, while the cluster hands any worker room in any pool volume by the
/// volume's name and reads a machine's disk on whichever worker the machine
/// runs on: a file pool is for a cluster of one worker.
fn check_file_pools(workers: &[WorkerNode]) -> Result<()> {
    if workers.len() < 2 {
        return Ok(());
    }
    let files: Vec<String> = workers
        .iter()
        .flat_map(|node| {
            node.storage
                .pools
                .iter()
                .filter(|(_, pool)| matches!(pool, StoragePoolSpec::File { .. }))
                .map(|(pool, _)| format!("worker '{}' storage.pools.{pool}.file", node.name))
        })
        .collect();
    if files.is_empty() {
        return Ok(());
    }
    bail!(
        "a file pool is for a cluster of one worker, and cluster.toml has {} workers with {}: the cluster hands every worker room in every pool by the pool's name, and moves machines between workers, but a file is reached only from its own worker; give every worker the shared pool on an NVMe over TCP target (storage.pools.<name>.nguid with [worker.storage.target]) in its place",
        workers.len(),
        files.join(", ")
    )
}

fn check_move_still(still: Option<f64>, at_most: Option<f64>) -> Result<()> {
    for (name, given) in [
        ("cluster.move_still", still),
        ("cluster.move_still_at_most", at_most),
    ] {
        if let Some(seconds) = given
            && std::time::Duration::try_from_secs_f64(seconds).map_or(true, |span| span.is_zero())
        {
            bail!("{name} = {seconds} is not a positive number of seconds");
        }
    }
    if let (Some(still), Some(at_most)) = (still, at_most)
        && still > at_most
    {
        bail!(
            "cluster.move_still ({still} s) is longer than cluster.move_still_at_most ({at_most} s)"
        );
    }
    Ok(())
}

/// The most `push_before_stop` a worker's storage server takes: the 120
/// seconds virtax-storage.service gives it to stop, less its engine's own
/// stop and its ending. The server itself refuses more when it reads its
/// configuration, so a file that says more is refused here, before any
/// change, and not by a worker that does not start again.
const PUSH_BEFORE_STOP_MOST_SECONDS: u64 = 100;

fn check_push_before_stop(worker: &str, seconds: Option<u64>) -> Result<()> {
    match seconds {
        Some(seconds) if seconds > PUSH_BEFORE_STOP_MOST_SECONDS => bail!(
            "worker '{worker}' says push_before_stop = {seconds}: it is at most {PUSH_BEFORE_STOP_MOST_SECONDS} seconds, since virtax-storage.service gives the storage server 120 seconds to stop and its engine's own stop takes up to 10 more. A release before 0.1.15 took it and cut it short; from 0.1.15 the storage server refuses it and does not start. Set it to {PUSH_BEFORE_STOP_MOST_SECONDS} or less"
        ),
        _ => Ok(()),
    }
}

fn check_unique_name(names: &mut BTreeSet<String>, name: &str, role: &str) -> Result<()> {
    if name.trim().is_empty() {
        bail!("{role} node name cannot be empty");
    }
    if name.chars().any(char::is_whitespace) {
        bail!("{role} node name {name:?} cannot contain whitespace");
    }
    if !names.insert(name.to_owned()) {
        bail!("duplicate node name {name:?}");
    }
    Ok(())
}

fn check_non_empty(value: &str, field: &str, node: &str) -> Result<()> {
    if value.trim().is_empty() {
        bail!("{field} for node '{node}' cannot be empty");
    }
    Ok(())
}

fn normalize_uuid_hex(value: &str, field: &str, node: &str) -> Result<String> {
    let hex: String = value
        .chars()
        .filter(|c| *c != '-')
        .map(|c| c.to_ascii_lowercase())
        .collect();
    if hex.len() != 32 || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        bail!(
            "{field} for worker '{node}' must be 32 hex digits (with or without dashes), got {value:?}"
        );
    }
    Ok(hex)
}

pub fn parse_stretch(
    node: &str,
    stretch: &str,
    pools: &BTreeMap<String, StoragePoolSpec>,
) -> Result<ResolvedStretch> {
    if stretch.chars().any(char::is_whitespace) {
        bail!("worker '{node}' stretch {stretch:?} cannot contain whitespace");
    }
    let Some((pool, rest)) = stretch.split_once(':') else {
        bail!(
            "worker '{node}' stretch {stretch:?} must have format POOL:FROM..TO (e.g. storage-1:0..512GiB) or POOL:FROM:TO"
        );
    };
    let (from_raw, to_raw) = if let Some((from, to)) = rest.split_once("..") {
        if to.contains("..") || to.contains(':') {
            bail!(
                "worker '{node}' stretch {stretch:?} must have format POOL:FROM..TO or POOL:FROM:TO"
            );
        }
        (from, to)
    } else if let Some((from, to)) = rest.split_once(':') {
        if to.contains(':') {
            bail!(
                "worker '{node}' stretch {stretch:?} must have format POOL:FROM..TO or POOL:FROM:TO"
            );
        }
        (from, to)
    } else {
        bail!(
            "worker '{node}' stretch {stretch:?} must have format POOL:FROM..TO (e.g. storage-1:0..512GiB) or POOL:FROM:TO"
        );
    };

    if !pools.contains_key(pool) {
        bail!("worker '{node}' stretch {stretch:?} references unknown pool {pool:?}");
    }
    let from = parse_bytes(from_raw)
        .with_context(|| format!("worker '{node}' stretch {stretch:?} has invalid start offset"))?;
    let to = parse_bytes(to_raw)
        .with_context(|| format!("worker '{node}' stretch {stretch:?} has invalid end offset"))?;
    if to <= from {
        bail!("worker '{node}' stretch {stretch:?} must have end > start");
    }
    Ok(ResolvedStretch {
        pool: pool.to_owned(),
        from,
        to,
    })
}

fn parse_bytes(text: &str) -> Result<u64> {
    if text.is_empty() {
        bail!("byte size cannot be empty");
    }
    let split = text
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(text.len());
    let (digits, unit) = text.split_at(split);
    if digits.is_empty() {
        bail!("invalid byte size {text:?}");
    }
    let value: u64 = digits
        .parse()
        .with_context(|| format!("invalid byte size {text:?}"))?;
    let multiplier: u64 = match unit.to_ascii_lowercase().as_str() {
        "" | "b" => 1,
        "kib" | "k" => 1 << 10,
        "mib" | "m" => 1 << 20,
        "gib" | "g" => 1 << 30,
        "tib" | "t" => 1 << 40,
        "kb" => 1_000,
        "mb" => 1_000_000,
        "gb" => 1_000_000_000,
        "tb" => 1_000_000_000_000,
        _ => bail!(
            "unknown size unit {unit:?} in {text:?} (use B, KiB, MiB, GiB, TiB, KB, MB, GB, TB)"
        ),
    };
    value
        .checked_mul(multiplier)
        .ok_or_else(|| anyhow::anyhow!("byte size {text:?} overflows u64"))
}
