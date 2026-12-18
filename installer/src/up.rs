use std::collections::{BTreeMap, BTreeSet};
use std::net::Ipv4Addr;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use virtax_cluster::proto::{Member, Membership};
use virtax_fabric_endpoint::Endpoint;

use crate::control_api::{ControlSession, DrainFor, MemberKind, member_name_and_kind};
use crate::render::{
    RenderedCluster, RenderedControl, RenderedIngress, RenderedWorker, render_all,
};
use crate::spec::ClusterSpec;
use crate::ssh::{self, shell_quote};
use crate::state::ClusterState;

const INSTALL_NODE_SCRIPT: &str = include_str!("../node/install-node.sh");
const WORKER_READY_TIMEOUT: Duration = Duration::from_secs(120);
/// How far apart two looks at a drained worker must both find it holding
/// nothing of any machine before it is changed.
const HOLDS_APART: Duration = Duration::from_secs(5);
const HOLDS_POLL: Duration = Duration::from_secs(2);

#[derive(Debug, Deserialize, Default)]
enum LinuxArch {
    #[default]
    #[serde(rename = "x86_64")]
    X86,
    #[serde(rename = "arm64")]
    Arm64,
}

#[derive(Debug, Deserialize)]
pub(crate) struct ReleaseManifest {
    #[serde(default)]
    linux_arch: LinuxArch,
    pub(crate) version: String,
    #[allow(dead_code)]
    guest_library: String,
    /// The keys of the cluster's configuration the release's nodes know that
    /// a node of an older release refuses.
    #[serde(default)]
    knows: Vec<String>,
    /// The release's package of the host module's source, which every
    /// worker gets its module from; none before releases carried one.
    #[serde(default)]
    host_module_deb: Option<String>,
    /// The rules the release's build applies, as its built program says
    /// them; none before releases said it, taken as from the first rules to
    /// rules not known.
    #[serde(default)]
    pub(crate) applies: Option<crate::failure::Applies>,
}

/// The key of a range that says how the answers to its public ports leave.
pub(crate) const ANSWERS: &str = "ranges.answers";

/// The key of a range that caps the largest TCP segment callers offer.
pub(crate) const LARGEST_SEGMENT: &str = "ranges.largest_segment";

/// The key that says how long the leader waits before it raises the rules.
pub(crate) const RAISE_AFTER: &str = "common.raise_after";

/// The key that says whether the cluster sends its usage reports.
pub(crate) const USAGE_REPORTS: &str = "common.usage_reports";

/// The key of a worker's configuration that gives its host's endpoint in a fabric.
pub(crate) const OWN_EVPN: &str = "own.evpn";

/// The key of a control node's configuration that names what of a fabric no network may name.
pub(crate) const RESERVED: &str = "common.reserved";

/// A key of the cluster file that a node of an older release refuses: how the
/// manifest's `knows` names it, what the cluster file sets, and the key as a
/// person leaves it out.
pub(crate) struct Strict {
    pub(crate) knows: &'static str,
    pub(crate) sets: &'static str,
    pub(crate) key: &'static str,
}

/// The keys of the cluster file that a node of an older release refuses, of
/// those this cluster file sets.
pub(crate) fn strict_keys(spec: &ClusterSpec) -> Vec<Strict> {
    let mut keys = Vec::new();
    if sets_answers(spec) {
        keys.push(Strict {
            knows: ANSWERS,
            sets: "cluster.ranges sets answers",
            key: "answers",
        });
    }
    if spec
        .cluster
        .ranges
        .iter()
        .any(|range| range.get("largest_segment").is_some())
    {
        keys.push(Strict {
            knows: LARGEST_SEGMENT,
            sets: "cluster.ranges sets largest_segment",
            key: "largest_segment",
        });
    }
    if spec.cluster.raise_after.is_some() {
        keys.push(Strict {
            knows: RAISE_AFTER,
            sets: "cluster sets raise_after",
            key: "raise_after",
        });
    }
    if spec.cluster.usage_reports.is_some() {
        keys.push(Strict {
            knows: USAGE_REPORTS,
            sets: "cluster sets usage_reports",
            key: "usage_reports",
        });
    }
    if spec.worker.iter().any(|node| node.evpn.is_some()) {
        keys.push(Strict {
            knows: OWN_EVPN,
            sets: "a worker sets evpn",
            key: "evpn",
        });
    }
    if spec
        .cluster
        .evpn
        .as_ref()
        .is_some_and(|evpn| evpn.reserved.is_some())
    {
        keys.push(Strict {
            knows: RESERVED,
            sets: "cluster.evpn sets reserved",
            key: "reserved",
        });
    }
    keys
}

impl ReleaseManifest {
    pub(crate) fn architecture_check(&self, role: &str) -> String {
        let function = install_node_function("check_architecture")
            .expect("install-node.sh defines check_architecture");
        let arch = match self.linux_arch {
            LinuxArch::X86 => "x86_64",
            LinuxArch::Arm64 => "arm64",
        };
        format!(
            "{function}check_architecture {arch} {} || exit 1\n",
            shell_quote(role)
        )
    }

    pub(crate) fn knows(&self, key: &str) -> bool {
        self.knows.iter().any(|known| known == key)
    }
}

/// The worker's check that the host module can be built on it from the
/// release's package, the one way a worker gets its module (install-node.sh's
/// own `module_buildable`), or, for a release that carries no package, its
/// refusal: this installer installs no module built ahead of time.
pub(crate) fn kernel_check(version: &str, package: bool) -> String {
    let version = shell_quote(version);
    if !package {
        return format!(
            r#"version={version}
echo "release $version carries no package of the host module's source, and this installer installs the module only from that package: install release $version with its own virtax-install" >&2
exit 1
"#
        );
    }
    let functions = ["apt_has", "archive_unanswered", "module_buildable"]
        .iter()
        .map(|name| install_node_function(name).unwrap_or_default())
        .collect::<String>();
    format!(
        r#"running=$(uname -r)
version={version}
{functions}module_buildable "$running" || exit 1
"#
    )
}

/// install-node.sh's own function `name`, as it stands in the script.
pub(crate) fn install_node_function(name: &str) -> Option<&'static str> {
    let start = INSTALL_NODE_SCRIPT.find(&format!("\n{name}() {{"))? + 1;
    let end = start + INSTALL_NODE_SCRIPT[start..].find("\n}\n")? + 3;
    Some(&INSTALL_NODE_SCRIPT[start..end])
}

#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct ProbeResult {
    /// Reasons requiring a restart/reload (and therefore a worker drain first).
    pub(crate) drain_reasons: Vec<String>,
    /// Reasons requiring only starting inactive services or mounting prerequisites.
    pub(crate) start_reasons: Vec<String>,
}

impl ProbeResult {
    pub(crate) fn is_up_to_date(&self) -> bool {
        self.drain_reasons.is_empty() && self.start_reasons.is_empty()
    }

    pub(crate) fn needs_drain(&self) -> bool {
        !self.drain_reasons.is_empty()
    }

    pub(crate) fn summary(&self) -> String {
        self.drain_reasons
            .iter()
            .chain(&self.start_reasons)
            .cloned()
            .collect::<Vec<_>>()
            .join(", ")
    }
}

#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct ReconcilePlan {
    pub(crate) workers_to_add: Vec<String>,
    pub(crate) workers_existing: Vec<String>,
    pub(crate) workers_to_remove: Vec<String>,
    pub(crate) ingress_to_add: Vec<String>,
    pub(crate) ingress_existing: Vec<String>,
    pub(crate) ingress_to_remove: Vec<String>,
}

pub(crate) fn plan_reconcile(spec: &ClusterSpec, members: &[Member]) -> ReconcilePlan {
    let mut member_workers = BTreeSet::new();
    let mut member_ingress = BTreeSet::new();
    for member in members {
        match member_name_and_kind(member) {
            Some((name, MemberKind::Worker)) => {
                member_workers.insert(name);
            }
            Some((name, MemberKind::Ingress)) => {
                member_ingress.insert(name);
            }
            None => {}
        }
    }

    let mut plan = ReconcilePlan::default();

    let mut spec_workers = BTreeSet::new();
    for node in &spec.worker {
        spec_workers.insert(node.name.as_str());
        if member_workers.contains(node.name.as_str()) {
            plan.workers_existing.push(node.name.clone());
        } else {
            plan.workers_to_add.push(node.name.clone());
        }
    }
    for existing in &member_workers {
        if !spec_workers.contains(existing) {
            plan.workers_to_remove.push((*existing).to_owned());
        }
    }

    let mut spec_ingress = BTreeSet::new();
    for node in &spec.ingress {
        spec_ingress.insert(node.name.as_str());
        if member_ingress.contains(node.name.as_str()) {
            plan.ingress_existing.push(node.name.clone());
        } else {
            plan.ingress_to_add.push(node.name.clone());
        }
    }
    for existing in &member_ingress {
        if !spec_ingress.contains(existing) {
            plan.ingress_to_remove.push((*existing).to_owned());
        }
    }

    plan
}

pub async fn run(
    cluster_path: &Path,
    state_dir: Option<&Path>,
    dry_run: bool,
    drain_timeout: Duration,
    license: Option<&str>,
) -> Result<()> {
    let spec = ClusterSpec::load(cluster_path)?;
    let state_path = match state_dir {
        Some(path) => path.to_path_buf(),
        None => default_state_dir(cluster_path),
    };

    let need_default_ca = spec.cluster.issuers.is_empty();
    let mut state = ClusterState::load_or_init(&state_path, need_default_ca)?;
    let rendered = render_all(&spec, &state)?;
    if let Some(text) = license {
        virtax_license::read_for_any_cluster(text)
            .map_err(|why| crate::failure::Failure::NotTaken { why })?;
    }

    if dry_run {
        print_dry_run(&spec, &state, &rendered);
        println!(
            "virtax-install: a dry run reaches no host: the hosts were not looked at, and the cluster's rules were not asked, so whether the release can follow them is not known"
        );
        return Ok(());
    }

    let base_url = spec.release.url.trim_end_matches('/');
    let manifest = fetch_manifest(base_url, &spec.release.version).await?;
    println!(
        "virtax-install: target release {} (the host module built on each worker from {})",
        manifest.version,
        manifest
            .host_module_deb
            .as_deref()
            .unwrap_or("no package: this installer refuses its workers")
    );

    let changes_a_running_cluster = preflight(&spec, &manifest, &state).await?;
    rules_followed(&spec, &manifest, &state, changes_a_running_cluster).await?;
    somewhere_to_move(&spec, &rendered, &manifest.version, &state).await?;

    install_controls(&spec, &rendered, base_url, &manifest.version).await?;
    ensure_operator_key(&spec, &mut state).await?;

    let api_key = state
        .api_key
        .as_deref()
        .context("operator API key was not initialized")?;

    let session = ControlSession::connect_leader(&spec.control, api_key)
        .await?
        .applying(manifest.applies);
    println!(
        "virtax-install: connected to control plane leader {}",
        session.leader_name()
    );

    let mut ended = None;
    if let Some(text) = license {
        match session.install_license(text).await? {
            Ok(installed) => println!(
                "virtax-install: installed the license of {} ({})",
                installed.licensee, installed.state
            ),
            Err(failure) => ended = Some(failure),
        }
    }

    let initial_nodes = session.nodes().await?;
    let plan = plan_reconcile(&spec, &initial_nodes.members);

    reconcile_workers(
        &spec,
        &rendered,
        &plan,
        base_url,
        &manifest.version,
        &session,
        drain_timeout,
    )
    .await?;
    reconcile_ingress(
        &spec,
        &rendered,
        &plan,
        base_url,
        &manifest.version,
        &session,
    )
    .await?;

    let nodes = session.nodes().await?;
    session.close().await;

    print_summary(&spec, &state, &manifest, nodes.members.len());
    match ended {
        Some(failure) => Err(failure.into()),
        None => Ok(()),
    }
}

fn default_state_dir(cluster_path: &Path) -> PathBuf {
    cluster_path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
        .join(".virtax-state")
}

async fn fetch_manifest(base_url: &str, requested_version: &str) -> Result<ReleaseManifest> {
    let client = reqwest::Client::new();
    let version = if requested_version == "latest" {
        let url = format!("{base_url}/releases/latest");
        let text = client
            .get(&url)
            .send()
            .await
            .with_context(|| format!("failed to fetch {url}"))?
            .error_for_status()
            .with_context(|| format!("unexpected HTTP status fetching {url}"))?
            .text()
            .await
            .with_context(|| format!("failed to read {url}"))?;
        let trimmed = text.trim();
        if trimmed.is_empty() {
            bail!("{url} returned an empty version");
        }
        trimmed.to_owned()
    } else {
        requested_version.to_owned()
    };

    let manifest_url = format!("{base_url}/releases/{version}/manifest.json");
    let manifest: ReleaseManifest = client
        .get(&manifest_url)
        .send()
        .await
        .with_context(|| format!("failed to fetch {manifest_url}"))?
        .error_for_status()
        .with_context(|| format!("unexpected HTTP status fetching {manifest_url}"))?
        .json()
        .await
        .with_context(|| format!("failed to parse {manifest_url}"))?;

    if manifest.version != version {
        bail!(
            "manifest version mismatch at {manifest_url}: expected {version:?}, got {:?}",
            manifest.version
        );
    }
    Ok(manifest)
}

/// Whether the cluster file has a range say how the answers to its public
/// ports leave.
pub(crate) fn sets_answers(spec: &ClusterSpec) -> bool {
    spec.cluster
        .ranges
        .iter()
        .any(|range| range.get("answers").is_some())
}

/// Why a release that does not say it knows a key the cluster file sets is
/// refused.
pub(crate) fn unknown_to(strict: &Strict, version: &str) -> String {
    format!(
        "{sets}, and release {version} does not say it knows the key: a node reads its \
         configuration strictly and does not start with a key it does not know; install a release \
         that knows it, or leave {key} out",
        sets = strict.sets,
        key = strict.key,
    )
}

/// The node's check that the release it runs, if it can tell, is `version`
/// itself, while the cluster file sets a key a node of an older release
/// refuses.
pub(crate) fn strict_check(strict: &Strict, role: &str, version: &str) -> String {
    let refusal = shell_quote(&format!(
        "and {sets}, which a node of an older release refuses: it reads its configuration \
         strictly and does not start with a key it does not know. Install release {version} on \
         every node without {key} first, then set {key}",
        sets = strict.sets,
        key = strict.key,
    ));
    format!(
        r#"installed=$(head -n 1 /var/lib/virtax/installed-server-version-{role} 2>/dev/null || true)
case "$installed" in ''|none|{wanted}) ;; *) echo "this node runs release $installed, "{refusal} >&2; exit 1 ;; esac
"#,
        wanted = shell_quote(version),
    )
}

/// Looks at every host before any is changed; whether a host already runs
/// the cluster with the keys of `state` and the run changes the release of
/// a host: then the cluster's rules are asked before anything is installed.
async fn preflight(
    spec: &ClusterSpec,
    manifest: &ReleaseManifest,
    state: &ClusterState,
) -> Result<bool> {
    println!("virtax-install: running preflight checks over SSH...");
    let mut checks = tokio::task::JoinSet::new();
    let mut asked = asking(spec)?;
    let strict = strict_keys(spec);
    let mut failed = Vec::new();
    for key in &strict {
        if !manifest.knows(key.knows) {
            failed.push(unknown_to(key, &manifest.version));
        }
    }
    let strict_checks = |role: &str| {
        let mut script = manifest.architecture_check(role);
        for key in &strict {
            script.push_str(&strict_check(key, role, &manifest.version));
        }
        script
    };
    let mut ask = |name: &str| {
        asked
            .remove(name)
            .with_context(|| format!("node '{name}' is named twice in the cluster file"))
    };

    for node in &spec.control {
        let name = node.name.clone();
        let target = node.ssh.clone();
        let check = strict_checks("control");
        let asked = ask(&name)?;
        checks.spawn(async move {
            let host = preflight_host(&name, &target, None, &check).await?;
            looked_at(name, &target, asked.telling_release("control"))
                .await
                .map(|looked| (looked, host))
        });
    }
    let mut endpoints = BTreeMap::new();
    for node in &spec.worker {
        let name = node.name.clone();
        let target = node.ssh.clone();
        let mut check = kernel_check(&manifest.version, manifest.host_module_deb.is_some());
        if let Some(endpoint) = node.endpoint(&spec.cluster)? {
            check.push_str(&links_check(node.at, &endpoint));
            endpoints.insert(name.clone(), endpoint);
        }
        let strict = strict_checks("worker");
        let asked = ask(&name)?;
        checks.spawn(async move {
            let host = preflight_host(&name, &target, Some(&check), &strict).await?;
            looked_at(name, &target, asked.telling_release("worker"))
                .await
                .map(|looked| (looked, host))
        });
    }
    for node in &spec.ingress {
        let name = node.name.clone();
        let target = node.ssh.clone();
        let check = strict_checks("ingress");
        let asked = ask(&name)?;
        checks.spawn(async move {
            let host = preflight_host(&name, &target, None, &check).await?;
            looked_at(name, &target, asked.telling_release("ingress"))
                .await
                .map(|looked| (looked, host))
        });
    }

    let mut others = Vec::new();
    let mut running = Vec::new();
    let mut hosts = BTreeMap::new();
    while let Some(joined) = checks.join_next().await {
        match joined.context("preflight task panicked")? {
            Ok(((name, said, asked), host)) => {
                match judge(&said, &asked.salt, state, asked.authority) {
                    Identity::Other => others.push(name.clone()),
                    Identity::Same => running.push(installed_release(&said)),
                    Identity::Fresh => {}
                }
                hosts.insert(name, host);
            }
            Err(error) => failed.push(format!("{error:#}")),
        }
    }
    failed.extend(endpoints_by_host(&hosts, &endpoints));
    preflight_refusal(failed)?;
    not_this_cluster(others)?;
    Ok(changes_release(&running, &manifest.version))
}

/// Whether a run that installs `version` changes the release of a host
/// that already runs the cluster, given the release each such host runs
/// (none when it records none). A fresh host is given `version`, the
/// release every running host runs when none changes, so it follows as
/// they do. A run that changes no running host's release cannot make a
/// node unable to follow the cluster's rules: it asks nothing and refuses
/// nothing, so a cluster whose control is down is brought back on its own
/// release.
pub(crate) fn changes_release(installed: &[Option<String>], version: &str) -> bool {
    installed
        .iter()
        .any(|release| release.as_deref() != Some(version))
}

/// Whether the host at `target` runs `version` as `role`, as its install
/// recorded it: read after the install, so that a join claims the
/// release's rules for a node only when its host runs that release. A host
/// that cannot be read is taken not to.
async fn runs_release(target: &str, role: &str, version: &str) -> bool {
    ssh::run(
        target,
        &format!("head -n 1 /var/lib/virtax/installed-server-version-{role} 2>/dev/null || true"),
    )
    .await
    .is_ok_and(|output| output.stdout.trim() == version)
}

/// What a look that told the release said of it: the server release the
/// host runs, as its install recorded it; none when it records none.
pub(crate) fn installed_release(said: &str) -> Option<String> {
    said.lines()
        .find_map(|line| line.strip_prefix("installed-release "))
        .map(str::trim)
        .filter(|release| !release.is_empty() && *release != "none")
        .map(str::to_owned)
}

/// Refuses, before any host is changed, a release whose build cannot apply
/// the rules a cluster the hosts already run has agreed to, when the run
/// changes a host's release (see [`changes_release`]). The rules are
/// asked of every control node, and the highest answer is taken; when none
/// can be asked (control down, or no API key in the state), a release that
/// still applies the first rules goes on, and any other is refused: the
/// installer never takes a cluster's rules for granted.
async fn rules_followed(
    spec: &ClusterSpec,
    manifest: &ReleaseManifest,
    state: &ClusterState,
    changes_a_running_cluster: bool,
) -> Result<()> {
    if !changes_a_running_cluster {
        return Ok(());
    }
    let mut unasked = Vec::new();
    let mut agreed = None;
    match state.api_key.as_deref() {
        None => {
            for node in &spec.control {
                unasked.push((
                    node.name.clone(),
                    String::from("the installer's state holds no API key"),
                ));
            }
        }
        Some(key) => {
            for node in &spec.control {
                match crate::control_api::agreed_rules(node, key).await {
                    Ok(rules) => agreed = highest(agreed, rules),
                    Err(error) => unasked.push((node.name.clone(), format!("{error:#}"))),
                }
            }
        }
    }
    follows(manifest.applies, agreed, unasked)
}

/// Refuses, before any host is changed, a run that would drain the cluster's only worker while it runs
/// machines: they would have nowhere to move, and today's drain would fail only after control was changed. Asked
/// only of a cluster that runs (the state holds its API key) with one worker in the file, which is a member of it;
/// a control plane that cannot be reached leaves the question to the drain, as before.
async fn somewhere_to_move(
    spec: &ClusterSpec,
    rendered: &RenderedCluster,
    version: &str,
    state: &ClusterState,
) -> Result<()> {
    let ([node], [files], Some(key)) = (
        spec.worker.as_slice(),
        rendered.workers.as_slice(),
        state.api_key.as_deref(),
    ) else {
        return Ok(());
    };
    let Ok(session) = ControlSession::connect_leader(&spec.control, key).await else {
        return Ok(());
    };
    let refused = async {
        let members = session.nodes().await?.members;
        if !members.iter().any(|member| {
            member_name_and_kind(member) == Some((node.name.as_str(), MemberKind::Worker))
        }) {
            return Ok(None);
        }
        let changes = probe_worker(&node.ssh, version, files)
            .await
            .with_context(|| format!("failed to probe worker node '{}'", node.name))?
            .needs_drain();
        if !changes {
            return Ok(None);
        }
        let machines = session.machines_on(&node.name).await?;
        Ok::<_, anyhow::Error>(crate::control_api::nowhere_to_move(
            &node.name, changes, &members, &machines,
        ))
    }
    .await;
    session.close().await;
    match refused? {
        Some(failure) => Err(failure.into()),
        None => Ok(()),
    }
}

/// The higher of the rules answered so far and `rules`: every control node
/// is asked, and a node that lags (held on an old build) answers lower
/// rules than the cluster agreed, which are never lowered.
pub(crate) fn highest(agreed: Option<u32>, rules: u32) -> Option<u32> {
    Some(agreed.map_or(rules, |agreed| agreed.max(rules)))
}

/// What [`rules_followed`] comes to, given what the release applies, the
/// rules the cluster answered and why each control node could not be asked.
pub(crate) fn follows(
    applies: Option<crate::failure::Applies>,
    agreed: Option<u32>,
    unasked: Vec<(String, String)>,
) -> Result<()> {
    match (agreed, applies) {
        (Some(agreed), Some(applies)) if agreed < applies.from || agreed > applies.to => {
            Err(crate::failure::Failure::CannotFollow { applies, agreed }.into())
        }
        (Some(_), _) => Ok(()),
        (None, None) => Ok(()),
        (None, Some(applies)) if applies.from <= 1 => Ok(()),
        (None, Some(_)) => preflight_refusal(
            unasked
                .into_iter()
                .map(|(node, why)| {
                    format!(
                        "{node}: the cluster's rules cannot be asked of it ({why}); bring control up on its current release first"
                    )
                })
                .collect(),
        ),
    }
}

/// What each host of the cluster file is asked of the keys it runs with: a
/// salt of its own, fresh for this run, and the look at every node
/// configuration it may hold.
pub(crate) struct Asked {
    pub(crate) salt: String,
    pub(crate) authority: bool,
    pub(crate) script: String,
}

impl Asked {
    /// The same look, which also says the server release the host runs as
    /// `role`, in one line `installed-release VERSION` (empty when none).
    fn telling_release(mut self, role: &str) -> Self {
        self.script.push_str(&format!(
            "echo \"installed-release $(head -n 1 /var/lib/virtax/installed-server-version-{role} 2>/dev/null || true)\"\n"
        ));
        self
    }
}

pub(crate) fn asking(spec: &ClusterSpec) -> Result<BTreeMap<String, Asked>> {
    let authority = spec.cluster.issuers.is_empty();
    let names = spec
        .control
        .iter()
        .map(|node| &node.name)
        .chain(spec.worker.iter().map(|node| &node.name))
        .chain(spec.ingress.iter().map(|node| &node.name));
    let mut asked = BTreeMap::new();
    for name in names {
        let salt = fresh_salt()?;
        let script = identity_script(CONFIGURATIONS, &salt, authority);
        asked.insert(
            name.clone(),
            Asked {
                salt,
                authority,
                script,
            },
        );
    }
    Ok(asked)
}

/// What a host says of the keys it runs with, through `asked`.
async fn looked_at(name: String, target: &str, asked: Asked) -> Result<(String, String, Asked)> {
    let output = ssh::run_stdin(target, "sudo -n sh -s", asked.script.as_bytes())
        .await
        .with_context(|| {
            format!("failed to look at the keys node '{name}' ({target}) runs with")
        })?;
    Ok((name, output.stdout, asked))
}

/// The refusal that names every host running with other keys than the
/// state's, or none.
pub(crate) fn not_this_cluster(mut nodes: Vec<String>) -> Result<()> {
    if nodes.is_empty() {
        return Ok(());
    }
    nodes.sort();
    Err(crate::failure::Failure::NotThisCluster { nodes }.into())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Identity {
    Fresh,
    Same,
    Other,
}

fn fresh_salt() -> Result<String> {
    let mut random = [0u8; 32];
    getrandom::fill(&mut random).map_err(|error| anyhow::anyhow!("randomness failed: {error}"))?;
    Ok(random.iter().map(|byte| format!("{byte:02x}")).collect())
}

fn salted(salt: &str, value: &str) -> String {
    sha256_hex(&format!("{salt}:{value}"))
}

/// The base64 body of a PEM certificate, without its lines' ends: what a
/// host's configuration holds of it whatever lines it is written on.
pub(crate) fn certificate_body(pem: &str) -> String {
    pem.lines()
        .skip_while(|line| !line.contains("-----BEGIN CERTIFICATE-----"))
        .skip(1)
        .take_while(|line| !line.contains("-----END CERTIFICATE-----"))
        .flat_map(|line| line.chars().filter(|c| !c.is_whitespace()))
        .collect()
}

/// Where a host keeps the configuration of each node it may run.
pub(crate) const CONFIGURATIONS: &str = "/etc/virtax/";
const NODE_CONFIGURATIONS: [&str; 3] = ["control", "worker", "ingress"];

/// The host's look at the keys in every node configuration under `directory`,
/// whatever node this run makes of it: each digested on the host with `salt`,
/// so that no key, nor a bare digest of one, leaves it. A host with none runs
/// nothing of a cluster yet. A configuration with no certificate tells no
/// authority.
pub(crate) fn identity_script(directory: &str, salt: &str, authority: bool) -> String {
    let mut script = format!(
        r#"set -eu
salt={salt}
said() {{ printf '%s:%s' "$salt" "$3" | sha256sum | cut -d' ' -f1 | sed "s/^/$1 $2 /"; }}
value() {{ sed -n '/^\[common\]$/,/^\[/s/^'"$2"'[[:space:]]*=[[:space:]]*"\([^"]*\)"[[:space:]]*$/\1/p' "$1" | head -n 1; }}
looked=0
for name in {names}; do
f={directory}$name.toml
[ -e "$f" ] || continue
looked=1
said "$name" sealing-key "$(value "$f" kek)"
said "$name" node-key "$(value "$f" node_key)"
"#,
        salt = shell_quote(salt),
        names = NODE_CONFIGURATIONS.join(" "),
        directory = shell_quote(directory),
    );
    if authority {
        script.push_str(
            r#"body=$(awk '/-----BEGIN CERTIFICATE-----/{on=1;next} /-----END CERTIFICATE-----/{if(on)exit} on' "$f" | tr -d ' 
')
[ -z "$body" ] || said "$name" authority "$body"
"#,
        );
    }
    script.push_str("done\n[ \"$looked\" = 1 ] || echo fresh\n");
    script
}

/// Whether what a host said is this state's keys: every node configuration
/// it holds has the state's sealing key and node key, and, where the cluster
/// has an authority of its own and the configuration names one, the state's.
pub(crate) fn judge(said: &str, salt: &str, state: &ClusterState, authority: bool) -> Identity {
    if said.lines().any(|line| line.trim() == "fresh") {
        return Identity::Fresh;
    }
    let mut told: BTreeMap<&str, BTreeMap<&str, &str>> = BTreeMap::new();
    for line in said.lines() {
        let mut words = line.split_whitespace();
        if let (Some(file), Some(what), Some(digest), None) =
            (words.next(), words.next(), words.next(), words.next())
        {
            told.entry(file).or_default().insert(what, digest);
        }
    }
    let kek = salted(salt, &state.kek);
    let node_key = salted(salt, &state.node_key);
    let body = state
        .ca_cert_pem
        .as_deref()
        .map(|pem| salted(salt, &certificate_body(pem)));
    let same = |of: &BTreeMap<&str, &str>| {
        of.get("sealing-key") == Some(&kek.as_str())
            && of.get("node-key") == Some(&node_key.as_str())
            && match (authority, of.get("authority")) {
                (true, Some(digest)) => body.as_deref() == Some(*digest),
                (true, None) | (false, _) => true,
            }
    };
    match !told.is_empty() && told.values().all(same) {
        true => Identity::Same,
        false => Identity::Other,
    }
}

/// One refusal naming every node the preflight found wrong, or none.
pub(crate) fn preflight_refusal(mut failed: Vec<String>) -> Result<()> {
    if failed.is_empty() {
        return Ok(());
    }
    failed.sort();
    bail!(
        "preflight refused the rollout before any node was changed:\n  {}",
        failed.join("\n  ")
    )
}

/// The preflight's look at a worker's links to a fabric, for a node reached at `at`: each is a card
/// the host has, and none is in use. A name no card can have is no card of the host's, said
/// without asking the host.
pub(crate) fn links_check(at: Ipv4Addr, endpoint: &Endpoint) -> String {
    if let Some(link) = endpoint
        .links
        .iter()
        .find(|link| !a_card_s_name(link.as_str()))
    {
        let words = shell_quote(&format!(
            "the host has no card named {link} (link-not-there)"
        ));
        return format!("echo {words} >&2\nexit 1\n");
    }
    let functions = [
        "endpoint_reached",
        "endpoint_routes",
        "endpoint_carried",
        "endpoint_networkd",
        "endpoint_refused",
    ]
    .iter()
    .map(|name| install_node_function(name).unwrap_or_default())
    .collect::<String>();
    let links = endpoint
        .links
        .iter()
        .map(|link| shell_quote(link.as_str()))
        .collect::<Vec<_>>()
        .join(" ");
    format!(
        "{functions}refused=$(endpoint_refused {} {} {links})\n[ -z \"$refused\" ] || {{ echo \"$refused\" >&2; exit 1; }}\n",
        shell_quote(&at.to_string()),
        shell_quote(&endpoint.address.to_string()),
    )
}

/// Whether Linux could name a card `name`: 1 to 15 bytes, not `.` or `..`, and no slash, colon
/// or white space.
pub(crate) fn a_card_s_name(name: &str) -> bool {
    (1..=15).contains(&name.len())
        && name != "."
        && name != ".."
        && !name
            .chars()
            .any(|ch| ch == '/' || ch == ':' || ch.is_whitespace())
}

/// What the hosts the preflight found say against the workers' endpoints, given each node's host
/// as the host itself tells it: two nodes on one host share its one endpoint, so they may not say
/// two.
pub(crate) fn endpoints_by_host(
    hosts: &BTreeMap<String, String>,
    endpoints: &BTreeMap<String, Endpoint>,
) -> Vec<String> {
    let mut refusals = Vec::new();
    let mut by_host: BTreeMap<&str, Vec<(&str, &Endpoint)>> = BTreeMap::new();
    for (name, endpoint) in endpoints {
        if let Some(host) = hosts.get(name) {
            by_host
                .entry(host.as_str())
                .or_default()
                .push((name.as_str(), endpoint));
        }
    }
    for said in by_host.values() {
        for pair in said.windows(2) {
            let ((first, one), (second, other)) = (pair[0], pair[1]);
            if one != other {
                refusals.push(format!(
                    "nodes '{first}' and '{second}' are on one host and say two endpoints in a fabric: a host has one endpoint, so they say the same, or one of them says it"
                ));
            }
        }
    }
    refusals
}

/// Looks at one host before any is changed; what the host says it is, its machine id and the id
/// of the boot it runs, so that two nodes on one host are told from the host itself: hosts cloned
/// with one machine id still run boots of their own. A host that says neither is taken as a host
/// of its own.
async fn preflight_host(
    name: &str,
    target: &str,
    worker_kernel: Option<&str>,
    strict_checks: &str,
) -> Result<String> {
    let mut script = String::from(
        r#"set -eu
sudo -n true >/dev/null 2>&1 || { echo "passwordless sudo is required" >&2; exit 1; }
os_id=$(. /etc/os-release && echo "${ID:-}")
case "$os_id" in ubuntu|debian) ;; *) echo "unsupported OS: $os_id (need ubuntu or debian)" >&2; exit 1 ;; esac
command -v systemctl >/dev/null 2>&1 || { echo "systemd (systemctl) is required" >&2; exit 1; }
"#,
    );

    script.push_str(strict_checks);
    if let Some(kernel_check) = worker_kernel {
        script.push_str(
            r#"[ -e /dev/kvm ] || { echo "/dev/kvm is missing on worker host" >&2; exit 1; }
"#,
        );
        script.push_str(WAY_BACK_CHECK);
        script.push_str(kernel_check);
    }
    script.push_str(
        "echo \"host $(cat /etc/machine-id 2>/dev/null) $(cat /proc/sys/kernel/random/boot_id 2>/dev/null)\"\n",
    );

    let output = ssh::run_stdin(target, "sh -s", script.as_bytes())
        .await
        .with_context(|| format!("preflight failed on node '{name}' ({target})"))?;
    let host = output
        .stdout
        .lines()
        .rev()
        .find_map(|line| line.strip_prefix("host "))
        .map(str::trim)
        .filter(|host| !host.is_empty())
        .map_or_else(|| format!("node {name}"), |host| format!("machine {host}"));
    println!("  ok: {name} ({target})");
    for warning in warnings(&output.stdout) {
        println!("  warning: {name} ({target}): {warning}");
    }
    Ok(host)
}

/// What a worker host's preflight says of the host's check of a packet's
/// way back: the worker turns it off for its own taps and tunnel, which
/// does nothing while the check for every device is strict.
const WAY_BACK_CHECK: &str = r#"[ "$(cat /proc/sys/net/ipv4/conf/all/rp_filter 2>/dev/null)" != 1 ] || echo "warning: net.ipv4.conf.all.rp_filter is 1, so the kernel checks each packet's way back strictly on every device and machines on this worker will reach no host service, nothing of the host and nothing outside; set it to 0 or 2 (sysctl -w net.ipv4.conf.all.rp_filter=2, and the same in a file of /etc/sysctl.d to keep it after a reboot)"
"#;

/// The lines a host's preflight printed as warnings, without their mark.
fn warnings(stdout: &str) -> impl Iterator<Item = &str> {
    stdout
        .lines()
        .filter_map(|line| line.strip_prefix("warning: "))
}

async fn install_controls(
    spec: &ClusterSpec,
    rendered: &RenderedCluster,
    base_url: &str,
    version: &str,
) -> Result<()> {
    for (node, files) in spec.control.iter().zip(&rendered.controls) {
        let probe = probe_control(&node.ssh, version, files)
            .await
            .with_context(|| format!("failed to probe control node '{}'", node.name))?;
        if probe.is_up_to_date() {
            println!(
                "virtax-install: control node '{}' is already up to date (release {version})",
                node.name
            );
            continue;
        }
        println!(
            "virtax-install: converging control node '{}' on {} ({})...",
            node.name,
            node.ssh,
            probe.summary()
        );
        let control_changed = ssh::write_root_file(
            &node.ssh,
            "/etc/virtax/control.toml",
            &files.control_toml,
            "0600",
        )
        .await?;
        let console_changed = ssh::write_root_file(
            &node.ssh,
            "/etc/virtax/console.env",
            &files.console_env,
            "0644",
        )
        .await?;
        let mut restarts = Vec::new();
        if control_changed {
            restarts.push("virtax-control.service");
        }
        if console_changed {
            restarts.push("virtax-console.service");
        }
        run_node_installer(&node.ssh, "control", base_url, version, &restarts, None).await?;
        wait_for_tcp(&node.ssh, &node.at, virtax_control_api::PORT, &node.name).await?;
    }
    Ok(())
}

async fn ensure_operator_key(spec: &ClusterSpec, state: &mut ClusterState) -> Result<()> {
    if state.api_key.is_some() {
        return Ok(());
    }
    let first = spec
        .control
        .first()
        .context("cluster has no control nodes")?;
    println!(
        "virtax-install: minting operator API key on '{}'...",
        first.name
    );

    let cmd = r#"sudo bash -euo pipefail -c '
for _ in $(seq 1 60); do
    if key=$(/usr/local/bin/virtax-control --config /etc/virtax/control.toml key --name virtax-install 2>/dev/null) && [ -n "$key" ]; then
        printf "%s\n" "$key"
        exit 0
    fi
    sleep 1
done
echo "failed to mint operator API key via virtax-control" >&2
exit 1
'"#;
    let output = ssh::run(&first.ssh, cmd)
        .await
        .with_context(|| format!("failed to mint operator API key on '{}'", first.name))?;
    let key = output.stdout.trim();
    if key.is_empty() {
        bail!("virtax-control returned an empty operator API key");
    }
    state.save_api_key(key)?;
    println!(
        "  saved operator API key to {}",
        state.api_key_path().display()
    );
    Ok(())
}

async fn reconcile_workers(
    spec: &ClusterSpec,
    rendered: &RenderedCluster,
    plan: &ReconcilePlan,
    base_url: &str,
    version: &str,
    session: &ControlSession,
    drain_timeout: Duration,
) -> Result<()> {
    let by_name: BTreeMap<&str, (&crate::spec::WorkerNode, &RenderedWorker)> = spec
        .worker
        .iter()
        .zip(&rendered.workers)
        .map(|(node, files)| (node.name.as_str(), (node, files)))
        .collect();

    // 1. Add and join new workers first so capacity is online before draining any existing or removed worker.
    for name in &plan.workers_to_add {
        let &(node, files) = by_name
            .get(name.as_str())
            .with_context(|| format!("worker '{name}' missing from cluster spec"))?;
        println!(
            "virtax-install: adding worker node '{}' on {}...",
            node.name, node.ssh
        );
        let restarts = write_worker_configs(&node.ssh, files).await?;
        run_node_installer(&node.ssh, "worker", base_url, version, &restarts, None).await?;
        wait_for_tcp(
            &node.ssh,
            &node.at.to_string(),
            virtax_cluster::ports::WORKERS,
            &node.name,
        )
        .await?;

        let joined = session
            .join_worker(
                &node.name,
                &node.at.to_string(),
                runs_release(&node.ssh, "worker", version).await,
            )
            .await?;
        if joined {
            println!("  joined worker '{}' to cluster", node.name);
        } else {
            println!("  worker '{}' is already a cluster member", node.name);
        }
        session
            .wait_for_worker_ready(&node.name, WORKER_READY_TIMEOUT)
            .await?;
        println!("  worker '{}' is healthy and ready", node.name);
    }

    // 2. Converge existing workers one by one, skipping unchanged ones and draining before any upgrade/restart.
    for name in &plan.workers_existing {
        let &(node, files) = by_name
            .get(name.as_str())
            .with_context(|| format!("worker '{name}' missing from cluster spec"))?;
        let probe = probe_worker(&node.ssh, version, files)
            .await
            .with_context(|| format!("failed to probe worker node '{}'", node.name))?;
        if probe.is_up_to_date() {
            println!(
                "virtax-install: worker '{}' is already up to date (release {version})",
                node.name
            );
            continue;
        }

        if probe.needs_drain() {
            println!(
                "virtax-install: upgrading worker '{}' on {} ({})...",
                node.name,
                node.ssh,
                probe.summary()
            );

            let current_nodes = session.nodes().await?;
            let was_serving = current_nodes
                .members
                .iter()
                .find(|member| {
                    member_name_and_kind(member) == Some((node.name.as_str(), MemberKind::Worker))
                })
                .is_some_and(|member| member.membership() == Membership::Serving);

            let drain_began = Instant::now();
            session
                .drain_and_wait(&node.name, DrainFor::Update, drain_timeout)
                .await?;
            wait_until_worker_holds_nothing(
                &node.ssh,
                &node.name,
                drain_began + drain_timeout,
                drain_timeout,
            )
            .await?;

            let restarts = write_worker_configs(&node.ssh, files).await?;
            let left = (drain_began + drain_timeout).saturating_duration_since(Instant::now());
            run_node_installer(
                &node.ssh,
                "worker",
                base_url,
                version,
                &restarts,
                Some(left),
            )
            .await?;
            wait_for_tcp(
                &node.ssh,
                &node.at.to_string(),
                virtax_cluster::ports::WORKERS,
                &node.name,
            )
            .await?;
            session
                .wait_for_worker_ready(&node.name, WORKER_READY_TIMEOUT)
                .await?;

            if was_serving {
                session.undrain_worker(&node.name).await?;
                println!("  undrained worker '{}'", node.name);
            } else {
                println!(
                    "  worker '{}' was already drained before rollout; leaving it drained (run 'vx node undrain {}' to return it to service)",
                    node.name, node.name
                );
            }
        } else {
            println!(
                "virtax-install: converging worker '{}' on {} ({})...",
                node.name,
                node.ssh,
                probe.summary()
            );
            run_node_installer(&node.ssh, "worker", base_url, version, &[], None).await?;
            wait_for_tcp(
                &node.ssh,
                &node.at.to_string(),
                virtax_cluster::ports::WORKERS,
                &node.name,
            )
            .await?;
            session
                .wait_for_worker_ready(&node.name, WORKER_READY_TIMEOUT)
                .await?;
        }
    }

    // 3. Drain and leave workers removed from cluster.toml.
    for name in &plan.workers_to_remove {
        println!("virtax-install: removing worker '{name}' (no longer in cluster.toml)...");
        session
            .drain_and_wait(name, DrainFor::Removal, drain_timeout)
            .await?;
        if session.leave(name).await? {
            println!("  worker '{name}' left cluster");
        } else {
            println!("  worker '{name}' was already removed from cluster");
        }
    }

    Ok(())
}

/// What a worker itself still holds of any machine, as install-node.sh's
/// `worker_holds` reads it on the host.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct WorkerHolds {
    pub machines: String,
    pub regions: String,
    pub taps: String,
}

impl WorkerHolds {
    pub(crate) fn parse(said: &str) -> Result<Self> {
        let mut holds = WorkerHolds::default();
        let mut seen = BTreeSet::new();
        for line in said.lines() {
            let Some((what, value)) = line.split_once('\t') else {
                continue;
            };
            let value = value.trim().to_owned();
            match what {
                "held" => holds.machines = value,
                "regions" => holds.regions = value,
                "taps" => holds.taps = value,
                _ => continue,
            }
            seen.insert(what.to_owned());
        }
        if seen.len() != 3 {
            bail!("the worker did not say what it holds: {}", said.trim());
        }
        Ok(holds)
    }

    /// Nothing of any machine: no machine in held.json, no region in the
    /// host module, no tap of a machine. A holding that could not be read
    /// ("?") is never nothing; regions "-" is a host module too old to say,
    /// where held.json and the taps decide alone.
    pub(crate) fn is_nothing(&self) -> bool {
        self.machines.is_empty()
            && matches!(self.regions.as_str(), "0" | "-")
            && self.taps.is_empty()
    }

    pub(crate) fn summary(&self) -> String {
        let mut parts = Vec::new();
        if !self.machines.is_empty() {
            parts.push(format!("machines in held.json: {}", self.machines));
        }
        if !matches!(self.regions.as_str(), "0" | "-") {
            parts.push(format!("regions in the host module: {}", self.regions));
        }
        if !self.taps.is_empty() {
            parts.push(format!("taps of machines: {}", self.taps));
        }
        parts.join("; ")
    }
}

/// The script that reads what a worker holds: install-node.sh's own
/// `worker_holds`, so that the installer and the node look at the same things.
pub(crate) fn worker_holds_script() -> Result<String> {
    let start = INSTALL_NODE_SCRIPT
        .find("worker_holds() {")
        .context("install-node.sh has no worker_holds")?;
    let end = start
        + INSTALL_NODE_SCRIPT[start..]
            .find("\n}\n")
            .context("install-node.sh's worker_holds has no end")?
        + 3;
    Ok(format!(
        "set -uo pipefail\n{}worker_holds\n",
        &INSTALL_NODE_SCRIPT[start..end]
    ))
}

/// Waits until worker `name` itself holds nothing of any machine, seen twice
/// [`HOLDS_APART`] apart, before anything of it is stopped or changed: the
/// cluster calls a worker drained from the moment its last machine's move is
/// agreed, while the worker may still hold that machine still and whole until
/// the worker it moved to runs it. Not reached by `deadline`, the run stops
/// and the worker stays draining and unchanged.
async fn wait_until_worker_holds_nothing(
    target: &str,
    name: &str,
    deadline: Instant,
    timeout: Duration,
) -> Result<()> {
    let script = worker_holds_script()?;
    let mut nothing_since: Option<Instant> = None;
    let mut said: Option<String> = None;
    loop {
        let output = ssh::run_stdin(target, "sudo bash -s", script.as_bytes())
            .await
            .with_context(|| format!("reading what worker '{name}' holds"))?;
        let holds = WorkerHolds::parse(&output.stdout)
            .with_context(|| format!("reading what worker '{name}' holds"))?;
        if holds.is_nothing() {
            match nothing_since {
                Some(since) if since.elapsed() >= HOLDS_APART => {
                    println!("  worker '{name}' holds nothing of any machine");
                    return Ok(());
                }
                Some(_) => {}
                None => nothing_since = Some(Instant::now()),
            }
        } else {
            nothing_since = None;
            let summary = holds.summary();
            if said.as_deref() != Some(summary.as_str()) {
                println!(
                    "  worker '{name}' is drained and still holds {summary}; waiting for it to give that up"
                );
                said = Some(summary);
            }
        }
        if Instant::now() >= deadline {
            bail!(
                "timed out after {}s waiting for worker '{name}' to drain: the cluster calls it drained, and it still holds {}; worker remains in draining state and unchanged (run 'vx node undrain {name}' to restore placement)",
                timeout.as_secs(),
                match holds.is_nothing() {
                    true => String::from("nothing only since a moment ago, not yet seen twice"),
                    false => holds.summary(),
                }
            );
        }
        tokio::time::sleep(HOLDS_POLL).await;
    }
}

/// Where a worker's host keeps what its endpoint in a fabric is; there only on a host that has one.
pub(crate) const ENDPOINT_ENV: &str = "/etc/virtax/endpoint.env";

async fn write_worker_configs(target: &str, files: &RenderedWorker) -> Result<Vec<&'static str>> {
    let worker_toml_changed = ssh::write_root_file(
        target,
        "/etc/virtax/worker.toml",
        &files.worker_toml,
        "0600",
    )
    .await?;
    let storage_toml_changed = ssh::write_root_file(
        target,
        "/etc/virtax/storage.toml",
        &files.storage_toml,
        "0600",
    )
    .await?;
    if storage_toml_changed {
        ssh::run(
            target,
            &format!(
                "sudo install -d -m 0700 -- {}",
                ssh::shell_quote(&files.storage_local)
            ),
        )
        .await?;
    }
    let worker_env_changed =
        ssh::write_root_file(target, "/etc/virtax/worker.env", &files.worker_env, "0644").await?;
    let endpoint_changed = match &files.endpoint_env {
        Some(endpoint_env) => {
            ssh::write_root_file(target, ENDPOINT_ENV, endpoint_env, "0644").await?
        }
        None => {
            let output = ssh::run(target, &format!("sudo rm -fv -- {ENDPOINT_ENV}")).await?;
            !output.stdout.trim().is_empty()
        }
    };

    let mut restarts = Vec::new();
    if endpoint_changed {
        restarts.push("virtax-speaker.service");
    }
    if storage_toml_changed {
        restarts.push("virtax-storage.service");
    }
    if worker_toml_changed || worker_env_changed {
        restarts.push("virtax-worker.service");
    }
    Ok(restarts)
}

async fn reconcile_ingress(
    spec: &ClusterSpec,
    rendered: &RenderedCluster,
    plan: &ReconcilePlan,
    base_url: &str,
    version: &str,
    session: &ControlSession,
) -> Result<()> {
    let by_name: BTreeMap<&str, (&crate::spec::IngressNode, &RenderedIngress)> = spec
        .ingress
        .iter()
        .zip(&rendered.ingress)
        .map(|(node, files)| (node.name.as_str(), (node, files)))
        .collect();

    for name in &plan.ingress_to_add {
        let &(node, files) = by_name
            .get(name.as_str())
            .with_context(|| format!("ingress '{name}' missing from cluster spec"))?;
        println!(
            "virtax-install: adding ingress node '{}' on {}...",
            node.name, node.ssh
        );
        let restarts = write_ingress_configs(&node.ssh, files).await?;
        run_node_installer(&node.ssh, "ingress", base_url, version, &restarts, None).await?;

        let claims = runs_release(&node.ssh, "ingress", version).await;
        let joined = session.join_ingress(&node.name, &node.at, claims).await?;
        if joined {
            println!("  joined ingress '{}' to cluster", node.name);
        } else {
            println!("  ingress '{}' is already a cluster member", node.name);
        }
    }

    for name in &plan.ingress_existing {
        let &(node, files) = by_name
            .get(name.as_str())
            .with_context(|| format!("ingress '{name}' missing from cluster spec"))?;
        let probe = probe_ingress(&node.ssh, version, files)
            .await
            .with_context(|| format!("failed to probe ingress node '{}'", node.name))?;
        if probe.is_up_to_date() {
            println!(
                "virtax-install: ingress '{}' is already up to date (release {version})",
                node.name
            );
            continue;
        }
        println!(
            "virtax-install: converging ingress node '{}' on {} ({})...",
            node.name,
            node.ssh,
            probe.summary()
        );
        let restarts = write_ingress_configs(&node.ssh, files).await?;
        run_node_installer(&node.ssh, "ingress", base_url, version, &restarts, None).await?;
    }

    for name in &plan.ingress_to_remove {
        println!("virtax-install: removing ingress '{name}' (no longer in cluster.toml)...");
        if session.leave(name).await? {
            println!("  ingress '{name}' left cluster");
        } else {
            println!("  ingress '{name}' was already removed from cluster");
        }
    }

    Ok(())
}

async fn write_ingress_configs(target: &str, files: &RenderedIngress) -> Result<Vec<&'static str>> {
    let ingress_toml_changed = ssh::write_root_file(
        target,
        "/etc/virtax/ingress.toml",
        &files.ingress_toml,
        "0600",
    )
    .await?;
    let ingress_env_changed = ssh::write_root_file(
        target,
        "/etc/virtax/ingress.env",
        &files.ingress_env,
        "0644",
    )
    .await?;
    let mut restarts = Vec::new();
    if ingress_toml_changed || ingress_env_changed {
        restarts.push("virtax-ingress.service");
    }
    Ok(restarts)
}

async fn run_node_installer(
    target: &str,
    role: &str,
    base_url: &str,
    version: &str,
    restarts: &[&str],
    drained: Option<Duration>,
) -> Result<()> {
    let mut cmd = format!(
        "sudo bash -s -- --role {} --base-url {} --version {}",
        shell_quote(role),
        shell_quote(base_url),
        shell_quote(version)
    );
    for service in restarts {
        cmd.push_str(" --restart ");
        cmd.push_str(&shell_quote(service));
    }
    if let Some(left) = drained {
        // Drained: what is left of the drain timeout is how long the node may
        // wait for its host module to hold nothing, when the module changes.
        cmd.push_str(&format!(" --drained --holds-wait {}", left.as_secs()));
    }
    let output = ssh::run_stdin(target, &cmd, INSTALL_NODE_SCRIPT.as_bytes())
        .await
        .with_context(|| format!("install-node.sh ({role}) failed on {target}"))?;
    for line in output.stdout.lines() {
        if !line.trim().is_empty() {
            println!("  {line}");
        }
    }
    Ok(())
}

pub(crate) fn sha256_hex(contents: &str) -> String {
    let digest = Sha256::digest(contents.as_bytes());
    let mut hex = String::with_capacity(digest.len() * 2);
    for byte in digest {
        use std::fmt::Write as _;
        let _ = write!(&mut hex, "{byte:02x}");
    }
    hex
}

fn file_check_snippet(path: &str, contents: &str, mode: &str, label: &str) -> String {
    let expected_sum = sha256_hex(contents);
    let expected_mode = mode.trim_start_matches('0');
    format!(
        "check_file {} {} {} {}\n",
        shell_quote(path),
        shell_quote(&expected_sum),
        shell_quote(expected_mode),
        shell_quote(label),
    )
}

const PROBE_HELPERS: &str = r#"set -eu
check_file() {
    path=$1
    want_sum=$2
    want_mode=$3
    label=$4
    if [ ! -f "$path" ]; then
        echo "drain:$label missing"
        return
    fi
    cur_sum=$(sha256sum "$path" | awk '{print $1}')
    cur_mode=$(stat -c '%a' "$path" 2>/dev/null || echo "")
    if [ "$cur_sum" != "$want_sum" ] || [ "$cur_mode" != "$want_mode" ]; then
        echo "drain:$label changed"
    fi
}
check_record() {
    record=$1
    want=$2
    label=$3
    if [ ! -s "$record" ]; then
        echo "drain:$label not installed"
        return
    fi
    cur=$(head -n 1 "$record" 2>/dev/null || echo "")
    if [ "$cur" != "$want" ]; then
        echo "drain:$label $cur -> $want"
        return
    fi
    if [ "$(sed -n '2,$p' "$record" | grep -c .)" = 0 ]; then
        echo "drain:an installed file that is not the release's own: none is recorded"
        return
    fi
    sed -n '2,$p' "$record" | while read -r sum file; do
        [ -z "$file" ] || [ "$(sha256sum 2>/dev/null <"$file" | cut -d' ' -f1)" = "$sum" ] ||
            echo "drain:an installed file that is not the release's own: $file"
    done
}
check_service() {
    unit=$1
    if ! systemctl is-active --quiet "$unit" 2>/dev/null; then
        echo "start:$unit inactive"
    fi
}
"#;

#[cfg(test)]
pub(crate) fn probe_helpers() -> &'static str {
    PROBE_HELPERS
}

pub(crate) fn control_probe_script(version: &str, files: &RenderedControl) -> String {
    let mut script = String::from(PROBE_HELPERS);
    script.push_str(&file_check_snippet(
        "/etc/virtax/control.toml",
        &files.control_toml,
        "0600",
        "control.toml",
    ));
    script.push_str(&file_check_snippet(
        "/etc/virtax/console.env",
        &files.console_env,
        "0644",
        "console.env",
    ));
    script.push_str(&format!(
        "check_record /var/lib/virtax/installed-server-version-control {} 'server release'\n",
        shell_quote(version)
    ));
    script.push_str(
        "[ -x /usr/local/bin/virtax-control ] && [ -x /usr/local/bin/virtax-console ] || echo 'drain:control binaries missing'\n",
    );
    script.push_str("check_service virtax-control.service\n");
    script.push_str("check_service virtax-console.service\n");
    script
}

pub(crate) fn worker_probe_script(version: &str, files: &RenderedWorker) -> String {
    let mut script = String::from(PROBE_HELPERS);
    script.push_str(&file_check_snippet(
        "/etc/virtax/worker.toml",
        &files.worker_toml,
        "0600",
        "worker.toml",
    ));
    script.push_str(&file_check_snippet(
        "/etc/virtax/storage.toml",
        &files.storage_toml,
        "0600",
        "storage.toml",
    ));
    script.push_str(&file_check_snippet(
        "/etc/virtax/worker.env",
        &files.worker_env,
        "0644",
        "worker.env",
    ));
    script.push_str(&format!(
        "check_record /var/lib/virtax/installed-server-version-worker {} 'server release'\n",
        shell_quote(version)
    ));
    script.push_str(
        "[ -x /usr/local/bin/virtax-worker ] && [ -x /usr/local/bin/virtax-vmm ] && /sbin/modinfo -n virtax_host >/dev/null 2>&1 || echo 'drain:worker binaries or kmod missing'\n",
    );
    script.push_str(&format!(
        "check_record /var/lib/virtax/installed-guest-version {} 'guest bundle'\n",
        shell_quote(version)
    ));
    script.push_str(
        "[ -f /usr/share/virtax/guest/manifest ] || echo 'drain:guest manifest missing'\n",
    );
    script.push_str(
        "grep -q '^virtax_host ' /proc/modules || echo 'drain:virtax_host module not loaded'\n",
    );
    script.push_str("mountpoint -q /sys/fs/bpf || echo 'start:/sys/fs/bpf not mounted'\n");
    script.push_str("check_service virtax-storage.service\n");
    script.push_str("check_service virtax-worker.service\n");
    script.push_str(&endpoint_probe(files));
    script
}

/// What a worker's probe asks of its host's endpoint in a fabric: that the host is as the endpoint
/// needs, each thing it is not a reason to change the worker under a drain, and that the speaker
/// runs; for a worker without one, that its host keeps no endpoint file.
pub(crate) fn endpoint_probe(files: &RenderedWorker) -> String {
    let (Some(endpoint_env), Some((at, endpoint))) = (&files.endpoint_env, &files.endpoint) else {
        let functions = ["endpoint_links_marked", "endpoint_left"]
            .iter()
            .map(|name| install_node_function(name).unwrap_or_default())
            .collect::<String>();
        return format!(
            "[ ! -e {ENDPOINT_ENV} ] || echo 'drain:endpoint.env changed'\n{functions}endpoint_left '' | while read -r what; do echo \"drain:the host is not taken back from its endpoint: $what\"; done\n"
        );
    };
    let functions = [
        "endpoint_carried",
        "endpoint_routes",
        "endpoint_settings",
        "endpoint_links_marked",
        "endpoint_differs",
    ]
    .iter()
    .map(|name| install_node_function(name).unwrap_or_default())
    .collect::<String>();
    let links = endpoint
        .links
        .iter()
        .map(|link| shell_quote(link.as_str()))
        .collect::<Vec<_>>()
        .join(" ");
    let mut script = file_check_snippet(ENDPOINT_ENV, endpoint_env, "0644", "endpoint.env");
    script.push_str(&functions);
    script.push_str(&format!(
        "endpoint_differs '' {} {} {links} | while read -r what; do echo \"drain:the host is not as its endpoint needs: $what\"; done\n",
        shell_quote(&at.to_string()),
        shell_quote(&endpoint.address.to_string()),
    ));
    script.push_str("check_service virtax-speaker.service\n");
    script
}

pub(crate) fn ingress_probe_script(version: &str, files: &RenderedIngress) -> String {
    let mut script = String::from(PROBE_HELPERS);
    script.push_str(&file_check_snippet(
        "/etc/virtax/ingress.toml",
        &files.ingress_toml,
        "0600",
        "ingress.toml",
    ));
    script.push_str(&file_check_snippet(
        "/etc/virtax/ingress.env",
        &files.ingress_env,
        "0644",
        "ingress.env",
    ));
    script.push_str(&format!(
        "check_record /var/lib/virtax/installed-server-version-ingress {} 'server release'\n",
        shell_quote(version)
    ));
    script
        .push_str("[ -x /usr/local/bin/virtax-ingress ] || echo 'drain:ingress binary missing'\n");
    script.push_str("mountpoint -q /sys/fs/bpf || echo 'start:/sys/fs/bpf not mounted'\n");
    script.push_str("check_service virtax-ingress.service\n");
    script
}

pub(crate) fn parse_probe_output(stdout: &str) -> ProbeResult {
    let mut result = ProbeResult::default();
    for line in stdout.lines() {
        let trimmed = line.trim();
        let (reasons, reason) = match (
            trimmed.strip_prefix("drain:"),
            trimmed.strip_prefix("start:"),
        ) {
            (Some(reason), _) => (&mut result.drain_reasons, reason),
            (None, Some(reason)) => (&mut result.start_reasons, reason),
            (None, None) => continue,
        };
        if !reasons.iter().any(|known| known == reason) {
            reasons.push(reason.to_owned());
        }
    }
    result
}

async fn probe_control(
    target: &str,
    version: &str,
    files: &RenderedControl,
) -> Result<ProbeResult> {
    let script = control_probe_script(version, files);
    let output = ssh::run_stdin(target, "sudo sh -s", script.as_bytes()).await?;
    Ok(parse_probe_output(&output.stdout))
}

async fn probe_worker(target: &str, version: &str, files: &RenderedWorker) -> Result<ProbeResult> {
    let script = worker_probe_script(version, files);
    let output = ssh::run_stdin(target, "sudo sh -s", script.as_bytes()).await?;
    Ok(parse_probe_output(&output.stdout))
}

async fn probe_ingress(
    target: &str,
    version: &str,
    files: &RenderedIngress,
) -> Result<ProbeResult> {
    let script = ingress_probe_script(version, files);
    let output = ssh::run_stdin(target, "sudo sh -s", script.as_bytes()).await?;
    Ok(parse_probe_output(&output.stdout))
}

async fn wait_for_tcp(target: &str, host: &str, port: u16, node_name: &str) -> Result<()> {
    let cmd = format!(
        "sh -eu -c 'host=$1; port=$2; for _ in $(seq 1 120); do out=$(ss -ltn); if printf \"%s\\n\" \"$out\" | grep -qE \"(^|[[:space:]])(\\[?$host\\]?|\\*|0\\.0\\.0\\.0|\\[::\\]):$port([[:space:]]|$)\"; then exit 0; fi; sleep 0.5; done; echo \"timed out waiting for $host:$port\" >&2; exit 1' _ {} {port}",
        shell_quote(host),
    );
    ssh::run(target, &cmd)
        .await
        .with_context(|| format!("node '{node_name}' did not listen on {host}:{port}"))?;
    Ok(())
}

fn print_dry_run(spec: &ClusterSpec, state: &ClusterState, rendered: &RenderedCluster) {
    println!("virtax-install dry run succeeded!");
    println!("  release: {} ({})", spec.release.url, spec.release.version);
    println!("  state:   {}", state.dir().display());
    println!("  control: {} node(s)", rendered.controls.len());
    println!("  worker:  {} node(s)", rendered.workers.len());
    println!("  ingress: {} node(s)", rendered.ingress.len());
}

fn print_summary(
    spec: &ClusterSpec,
    state: &ClusterState,
    manifest: &ReleaseManifest,
    member_count: usize,
) {
    println!();
    println!("Virtax {} is up!", manifest.version);
    println!("  control nodes: {}", spec.control.len());
    println!("  joined learners: {member_count}");
    println!("  state directory: {}", state.dir().display());
    println!("  operator API key: {}", state.api_key_path().display());
    if let Some(first) = spec.control.first() {
        println!("  control API: {}:{}", first.at, virtax_control_api::PORT);
        if let Ok(console_addr) = first.console_listen_addr() {
            println!("  web console: http://{console_addr}");
        }
    }
}

#[cfg(test)]
mod way_back_tests {
    use super::{WAY_BACK_CHECK, warnings};

    fn said_for(all: &str) -> Vec<String> {
        let directory = tempfile::tempdir().unwrap();
        let file = directory.path().join("rp_filter");
        std::fs::write(&file, format!("{all}\n")).unwrap();
        let script = WAY_BACK_CHECK.replace(
            "/proc/sys/net/ipv4/conf/all/rp_filter",
            file.to_str().unwrap(),
        );
        let output = std::process::Command::new("sh")
            .args(["-c", &script])
            .output()
            .unwrap();
        assert!(output.status.success(), "a warning refuses nothing");
        warnings(&String::from_utf8(output.stdout).unwrap())
            .map(str::to_owned)
            .collect()
    }

    #[test]
    fn a_worker_host_whose_check_for_every_device_is_strict_is_warned_of_by_name() {
        let said = said_for("1");
        assert_eq!(said.len(), 1);
        assert!(said[0].starts_with("net.ipv4.conf.all.rp_filter is 1"));
        assert!(said_for("0").is_empty());
        assert!(said_for("2").is_empty());
    }
}
