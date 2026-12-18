use std::collections::{BTreeMap, HashMap};
use std::io::Read;

use clap::{Args, Subcommand};
use serde_json::json;
use virtax::{DiskState as Readiness, PointState};
use virtax_machine::proto::{Described, Labels, Matching, Tags};

use crate::Ran;
use crate::again::asked_again_sdk;
use crate::cluster::{INTERRUPTED, interruptible};
use crate::completion::{self, Thing};
use crate::cx::Cx;
use crate::failure::{Class, Failure};
use crate::json::Json;
use crate::machine::answer;
use crate::making::{described as describe, filtered, redescribed as redescribe};
use crate::out::{Item, Shown, Status, Table, View};
use crate::shown;
use crate::words::{self, Connect, Describe, Filter, Reconnect, Redescribe, SecretRef};

pub fn described(flags: Describe) -> Described {
    Described {
        name: flags.name,
        labels: (!flags.label.is_empty()).then(|| Labels {
            labels: flags.label.into_iter().collect(),
        }),
        tags: (!flags.tag.is_empty()).then_some(Tags { tags: flags.tag }),
    }
}

pub fn redescribed(flags: Redescribe) -> Described {
    let mut described = described(flags.describe);
    if flags.no_labels {
        described.labels = Some(Labels::default());
    }
    if flags.no_tags {
        described.tags = Some(Tags::default());
    }
    described
}

pub fn matching(flags: Filter) -> Matching {
    Matching {
        name: flags.name,
        labels: flags.label.into_iter().collect(),
        tags: flags.tag,
    }
}

pub fn about(labels: &HashMap<String, String>, tags: &[String]) -> [(&'static str, Shown); 2] {
    let labels: BTreeMap<String, String> = labels
        .iter()
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect();
    [
        ("Labels", shown::labelled(&labels).into()),
        ("Tags", tags.to_vec().into()),
    ]
}

pub fn named(name: &str) -> Shown {
    match name {
        "" => Shown::None,
        name => name.into(),
    }
}

fn about_of(labels: &BTreeMap<String, String>, tags: &[String]) -> [(&'static str, Shown); 2] {
    [
        ("Labels", shown::labelled(labels).into()),
        ("Tags", tags.to_vec().into()),
    ]
}

/// What a network is connected to, as its kind and its number there, such as
/// evpn 10042; unknown for a kind this build does not know; nothing for a
/// network of the cluster's own.
fn connected_to(network: &virtax::Network) -> Shown {
    match &network.r#extern {
        Some(virtax::ExternSeen::Evpn(evpn)) => format!("evpn {}", evpn.vni).into(),
        Some(_) => "unknown".into(),
        None => Shown::None,
    }
}

fn evpn(network: &virtax::Network) -> Option<&virtax::EvpnSeen> {
    match &network.r#extern {
        Some(virtax::ExternSeen::Evpn(evpn)) => Some(evpn),
        _ => None,
    }
}

fn network_item(network: &virtax::Network) -> View {
    let evpn = evpn(network);
    let mut fields = vec![
        ("ID", network.id.as_str().into()),
        ("Name", named(&network.name)),
        ("Range", network.range.clone().into()),
        ("Connected to", connected_to(network)),
        ("Imports", evpn.map(|evpn| evpn.import.join(", ")).into()),
        ("Exports", evpn.map(|evpn| evpn.export.join(", ")).into()),
        (
            "Routes learned",
            evpn.map(|evpn| evpn.routes.learned.to_string()).into(),
        ),
        (
            "Routes announced",
            evpn.map(|evpn| evpn.routes.announced.to_string()).into(),
        ),
        (
            "Fabric sessions",
            evpn.map(|evpn| format!("{} of {} up", evpn.sessions.up, evpn.sessions.of))
                .into(),
        ),
        (
            "Last said",
            evpn.and_then(|evpn| evpn.said)
                .and_then(|said| jiff::Timestamp::try_from(said).ok())
                .map(shown::when)
                .into(),
        ),
    ];
    fields.extend(about_of(&network.labels, &network.tags));
    View::Item(Item { fields })
}

fn network_table(networks: &[virtax::Network]) -> View {
    View::Table(Table {
        headings: vec!["ID", "NAME", "CONNECTED", "LEARNED"],
        rows: networks
            .iter()
            .map(|network| {
                vec![
                    network.id.as_str().into(),
                    named(&network.name),
                    connected_to(network),
                    evpn(network)
                        .map(|evpn| evpn.routes.learned.to_string())
                        .into(),
                ]
            })
            .collect(),
        empty: "No networks.",
    })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DiskState {
    Failed,
    Making,
    Frozen,
    Ready,
}

impl DiskState {
    fn of(disk: &virtax::Disk) -> Self {
        match (&disk.state, disk.frozen) {
            (Readiness::Failed { .. }, _) => Self::Failed,
            (Readiness::Making { .. }, _) => Self::Making,
            (Readiness::Ready, true) => Self::Frozen,
            (Readiness::Ready, false) => Self::Ready,
        }
    }

    fn word(self) -> &'static str {
        match self {
            Self::Failed => "failed",
            Self::Making => "making",
            Self::Frozen => "frozen",
            Self::Ready => "ready",
        }
    }
}

fn disk_item(disk: &virtax::Disk) -> View {
    let says = disk.says.as_ref();
    let command = says
        .map(|says| {
            says.command
                .iter()
                .chain(&says.args)
                .map(String::as_str)
                .collect::<Vec<_>>()
                .join(" ")
        })
        .filter(|command| !command.is_empty());
    let variables: Vec<String> = says
        .map(|says| says.env.keys().cloned().collect())
        .unwrap_or_default();
    let (failed, waiting) = match &disk.state {
        Readiness::Failed { why } => (Some(why.clone()), None),
        Readiness::Making { waiting } => (None, waiting.clone()),
        _ => (None, None),
    };
    let mut fields = vec![
        ("ID", disk.id.as_str().into()),
        ("Name", named(&disk.name)),
        ("Size", shown::bytes(disk.size.get()).into()),
        ("State", DiskState::of(disk).word().into()),
        ("Failed", failed.into()),
        ("Doubtful", disk.doubtful.clone().into()),
        ("Waiting for", waiting.into()),
        ("Image", says.map(|says| says.image.clone()).into()),
        ("Command", command.into()),
        ("Workdir", says.and_then(|says| says.workdir.clone()).into()),
        ("User", says.and_then(|says| says.user.clone()).into()),
        ("Variables", variables.into()),
    ];
    fields.extend(about_of(&disk.labels, &disk.tags));
    View::Item(Item { fields })
}

fn disk_table(disks: &[virtax::Disk]) -> View {
    View::Table(Table {
        headings: vec!["ID", "NAME", "SIZE", "STATE", "IMAGE"],
        rows: disks
            .iter()
            .map(|disk| {
                vec![
                    disk.id.as_str().into(),
                    named(&disk.name),
                    shown::bytes(disk.size.get()).into(),
                    DiskState::of(disk).word().into(),
                    disk.says.as_ref().map(|says| says.image.clone()).into(),
                ]
            })
            .collect(),
        empty: "No disks.",
    })
}

fn ready(point: &virtax::Point) -> bool {
    matches!(point.state, PointState::Ready)
}

pub fn point_item(point: &virtax::Point) -> View {
    let failed = match &point.state {
        PointState::Failed { why } => Some(why.clone()),
        _ => None,
    };
    let mut fields = vec![
        ("ID", point.id.as_str().into()),
        ("Name", named(&point.name)),
        ("Machine", point.of.as_str().into()),
        ("Ready", shown::yes(ready(point)).into()),
        ("Failed", failed.into()),
        ("Doubtful", point.doubtful.clone().into()),
        ("Kind", point.shape.kind.as_str().into()),
        ("Processors", point.shape.cpus.to_string().into()),
        ("Memory", shown::bytes(point.shape.memory.get()).into()),
        (
            "Disks",
            point
                .disks
                .iter()
                .map(|one| format!("{}  {}", one.name, one.disk))
                .collect::<Vec<_>>()
                .into(),
        ),
    ];
    fields.extend(about_of(&point.labels, &point.tags));
    View::Item(Item { fields })
}

fn point_table(points: &[virtax::Point]) -> View {
    View::Table(Table {
        headings: vec!["ID", "NAME", "MACHINE", "KIND", "READY"],
        rows: points
            .iter()
            .map(|point| {
                vec![
                    point.id.as_str().into(),
                    named(&point.name),
                    point.of.as_str().into(),
                    point.shape.kind.as_str().into(),
                    shown::yes(ready(point)).into(),
                ]
            })
            .collect(),
        empty: "No points.",
    })
}

fn removed(id: &str) -> Json {
    Json::from(json!({ "removed": id }))
}

#[derive(Args)]
pub struct NetworkId {
    #[arg(help = "the network", add = completion::thing(Thing::Network))]
    id: String,
}

#[derive(Args)]
pub struct NetworkCreate {
    #[command(flatten)]
    describe: Describe,
    #[command(flatten)]
    connect: Connect,
    #[arg(
        long,
        value_parser = words::block,
        help = "the addresses its nets are given, such as 10.70.4.0/24; picked net by net from the cluster's addresses, unless given. A connected network needs one, from the routed network's own addresses"
    )]
    range: Option<String>,
}

#[derive(Args)]
pub struct NetworkList {
    #[command(flatten)]
    filter: Filter,
}

#[derive(Args)]
pub struct NetworkUpdate {
    #[arg(help = "the network", add = completion::thing(Thing::Network))]
    id: String,
    #[command(flatten)]
    redescribe: Redescribe,
    #[command(flatten)]
    reconnect: Reconnect,
}

#[derive(Subcommand)]
pub enum Network {
    #[command(about = "Create a network")]
    Create(NetworkCreate),
    #[command(about = "Show a network")]
    Get(NetworkId),
    #[command(about = "List networks")]
    List(NetworkList),
    #[command(
        about = "Change a network's name, labels or tags, or a connected network's route targets"
    )]
    Update(NetworkUpdate),
    #[command(about = "Remove a network that no machine has a net on")]
    Remove(NetworkId),
}

impl Network {
    pub async fn run(self, cx: &mut Cx) -> Ran {
        let out = cx.out;
        let client = cx.client().await?;
        match self {
            Self::Create(command) => {
                let connected = words::connecting(command.connect)?;
                let mut create = client.networks().create();
                if let Some(range) = command.range {
                    create = create.range(range);
                }
                if let Some(to) = connected {
                    create = create.r#extern(to);
                }
                let made = describe!(create, &command.describe).await?;
                out.answer(answer(&made), network_item(&made));
            }
            Self::Get(command) => {
                let network = client.networks().get(command.id).await?;
                out.answer(answer(&network), network_item(&network));
            }
            Self::List(command) => {
                let networks = filtered!(client.networks().list(), &command.filter).await?;
                out.answer(
                    Json::from(json!({ "networks": answer(&networks).value() })),
                    network_table(&networks),
                );
            }
            Self::Update(command) => {
                let mut update = client.network(command.id).update();
                if let Some(change) = words::reconnecting(command.reconnect) {
                    update = update.r#extern(change);
                }
                let network = redescribe!(update, &command.redescribe).await?;
                out.answer(answer(&network), network_item(&network));
            }
            Self::Remove(command) => {
                let gone = client.network(command.id).remove().await?;
                out.answer(
                    removed(gone.as_str()),
                    View::Text(format!("Removed the network {gone}.")),
                );
            }
        }
        Ok(0)
    }
}

#[derive(Args)]
pub struct DiskId {
    #[arg(help = "the disk", add = completion::thing(Thing::Disk))]
    id: String,
}

#[derive(Args)]
pub struct DiskCreate {
    #[arg(value_parser = words::size, help = "how large, such as 20G")]
    amount: u64,
    #[command(flatten)]
    describe: Describe,
}

#[derive(Args)]
pub struct DiskFromImage {
    #[arg(help = "the image, as registries name it, such as docker.io/library/nginx:1.29")]
    image: String,
    #[command(flatten)]
    describe: Describe,
    #[arg(
        long,
        help = "registry credentials saved earlier, to fetch the image signed in with",
        add = completion::thing(Thing::RegistryCredential)
    )]
    credentials: Option<String>,
    #[arg(
        long,
        help = "the user to fetch the image as, for a registry that wants one and with no saved credentials"
    )]
    username: Option<String>,
    #[arg(
        long,
        value_parser = words::secret,
        add = completion::secret_word(),
        help = "the secret that holds that user's password, STORE/SECRET"
    )]
    password: Option<SecretRef>,
    #[arg(long, help = "read that user's password from standard input")]
    password_stdin: bool,
}

/// How a disk from an image signs in to its registry.
enum SignIn {
    Credential(String),
    As {
        username: String,
        password: virtax::Password,
    },
}

impl DiskFromImage {
    fn signed_in(&self) -> Result<Option<SignIn>, Failure> {
        let password_given = self.password.is_some() || self.password_stdin;
        if self.username.is_none() && password_given {
            return Err(Failure::invalid("a password needs --username"));
        }
        if self.password.is_some() && self.password_stdin {
            return Err(Failure::invalid(
                "give --password or --password-stdin, not both",
            ));
        }
        if self.credentials.is_some() && (self.username.is_some() || password_given) {
            return Err(Failure::invalid(
                "give --credentials, or --username with a password, not both",
            ));
        }
        if let Some(credential) = &self.credentials {
            return Ok(Some(SignIn::Credential(credential.clone())));
        }
        let Some(username) = self.username.clone() else {
            return Ok(None);
        };
        let password = match (&self.password, self.password_stdin) {
            (Some(secret), _) => virtax::Password::Secret(virtax::SecretRef::new(
                secret.store.clone(),
                secret.name.clone(),
            )),
            (None, true) => virtax::Password::Text(standard_input()?),
            (None, false) => virtax::Password::Text(String::new()),
        };
        Ok(Some(SignIn::As { username, password }))
    }
}

pub fn standard_input() -> Result<String, Failure> {
    let mut text = String::new();
    std::io::stdin()
        .read_to_string(&mut text)
        .map_err(|_| Failure::invalid("standard input cannot be read as text"))?;
    if let Some(kept) = text.strip_suffix('\n') {
        text.truncate(kept.len());
    }
    Ok(text)
}

#[derive(Args)]
pub struct DiskFromUrl {
    #[arg(help = "the address of the raw disk image, such as https://example.com/debian.raw")]
    url: String,
    #[command(flatten)]
    describe: Describe,
}

#[derive(Args)]
pub struct DiskCopy {
    #[arg(help = "the disk to copy", add = completion::thing(Thing::Disk))]
    id: String,
    #[command(flatten)]
    describe: Describe,
}

#[derive(Args)]
pub struct DiskGrow {
    #[arg(help = "the disk", add = completion::thing(Thing::Disk))]
    id: String,
    #[arg(value_parser = words::size, help = "its new size, such as 40G")]
    to: u64,
}

#[derive(Args)]
pub struct DiskList {
    #[command(flatten)]
    filter: Filter,
    #[arg(long, help = "only frozen disks, the disks of points")]
    frozen: bool,
    #[arg(long, help = "only disks that no machine has as a block")]
    unused: bool,
}

#[derive(Args)]
pub struct DiskUpdate {
    #[arg(help = "the disk", add = completion::thing(Thing::Disk))]
    id: String,
    #[command(flatten)]
    redescribe: Redescribe,
}

#[derive(Subcommand)]
pub enum Disk {
    #[command(about = "Create a disk that holds an empty file system")]
    Create(DiskCreate),
    #[command(about = "Create a disk from an OCI image, for an oci machine to start from")]
    FromImage(DiskFromImage),
    #[command(about = "Create a disk that holds a raw disk image downloaded from an address")]
    FromUrl(DiskFromUrl),
    #[command(about = "Create a disk that holds what another one holds now")]
    Copy(DiskCopy),
    #[command(about = "Make a disk larger")]
    Grow(DiskGrow),
    #[command(about = "Show a disk")]
    Get(DiskId),
    #[command(about = "List disks")]
    List(DiskList),
    #[command(about = "Change a disk's name, labels or tags")]
    Update(DiskUpdate),
    #[command(about = "Wait until a disk is ready")]
    Wait(DiskId),
    #[command(about = "Remove a disk that no machine and no point has")]
    Remove(DiskId),
}

fn never_ready(disk: &str, why: &str) -> Failure {
    Failure::new(Class::Conflict, "the disk could not be made")
        .detail("disk", disk)
        .detail("why", why)
}

impl Disk {
    pub async fn run(self, cx: &mut Cx) -> Ran {
        let signed_in = match &self {
            Self::FromImage(command) => command.signed_in()?,
            _ => None,
        };
        let out = cx.out;
        let client = cx.client().await?.clone();
        let disks = client.disks();
        let (disk, view): (virtax::Disk, fn(&virtax::Disk) -> View) = match self {
            Self::Create(command) => {
                let create = disks.create(virtax::Bytes::new(command.amount));
                (describe!(create, &command.describe).await?, disk_item)
            }
            Self::FromImage(command) => {
                let mut from = disks.from_image(command.image);
                from = match signed_in {
                    Some(SignIn::Credential(credential)) => from.credential(credential),
                    Some(SignIn::As { username, password }) => from.sign_in(username, password),
                    None => from,
                };
                (describe!(from, &command.describe).await?, disk_item)
            }
            Self::FromUrl(command) => {
                let from = disks.from_url(command.url);
                (describe!(from, &command.describe).await?, disk_item)
            }
            Self::Copy(command) => {
                let copy = client.disk(command.id).copy();
                (describe!(copy, &command.describe).await?, disk_item)
            }
            Self::Grow(command) => {
                let grown = |disk: &virtax::Disk| {
                    View::Text(format!(
                        "The disk {} is {}.",
                        disk.id,
                        shown::bytes(disk.size.get())
                    ))
                };
                let disk = client
                    .disk(command.id)
                    .grow(virtax::Bytes::new(command.to))
                    .await?;
                (disk, grown)
            }
            Self::Get(command) => (disks.get(command.id).await?, disk_item),
            Self::Update(command) => {
                let update = client.disk(command.id).update();
                (redescribe!(update, &command.redescribe).await?, disk_item)
            }
            Self::Wait(command) => {
                out.status(
                    Status::Doing,
                    &format!("Waiting for the disk {}…", command.id),
                );
                let waited = client.disk(command.id);
                let Some(waited) = interruptible(asked_again_sdk(|| {
                    let waited = waited.clone();
                    async move { waited.ready().await }
                }))
                .await
                else {
                    return Ok(INTERRUPTED);
                };
                let disk = waited?;
                if let Readiness::Failed { why } = &disk.state {
                    return Err(never_ready(disk.id.as_str(), why));
                }
                let ready =
                    |disk: &virtax::Disk| View::Text(format!("The disk {} is ready.", disk.id));
                (disk, ready)
            }
            Self::List(command) => {
                let mut list = filtered!(disks.list(), &command.filter);
                if command.frozen {
                    list = list.frozen(true);
                }
                if command.unused {
                    list = list.unused();
                }
                let disks = list.await?;
                out.answer(
                    Json::from(json!({ "disks": answer(&disks).value() })),
                    disk_table(&disks),
                );
                return Ok(0);
            }
            Self::Remove(command) => {
                let gone = client.disk(command.id).remove().await?;
                out.answer(
                    removed(gone.as_str()),
                    View::Text(format!("Removed the disk {gone}.")),
                );
                return Ok(0);
            }
        };
        out.answer(answer(&disk), view(&disk));
        Ok(0)
    }
}

#[derive(Args)]
pub struct PointId {
    #[arg(help = "the point", add = completion::thing(Thing::Point))]
    id: String,
}

#[derive(Args)]
pub struct PointList {
    #[command(flatten)]
    filter: Filter,
    #[arg(
        long,
        help = "only the points of this machine",
        add = completion::thing(Thing::Machine)
    )]
    machine: Option<String>,
}

#[derive(Args)]
pub struct PointUpdate {
    #[arg(help = "the point", add = completion::thing(Thing::Point))]
    id: String,
    #[command(flatten)]
    redescribe: Redescribe,
}

#[derive(Subcommand)]
pub enum Point {
    #[command(about = "Show a point")]
    Get(PointId),
    #[command(about = "List points")]
    List(PointList),
    #[command(about = "Change a point's name, labels or tags")]
    Update(PointUpdate),
    #[command(
        about = "Wait until a point is ready, so that any worker can start a machine from it"
    )]
    Wait(PointId),
    #[command(about = "Remove a point and its frozen disks")]
    Remove(PointId),
}

impl Point {
    pub async fn run(self, cx: &mut Cx) -> Ran {
        let out = cx.out;
        let client = cx.client().await?.clone();
        match self {
            Self::Get(command) => {
                let point = client.points().get(command.id).await?;
                out.answer(answer(&point), point_item(&point));
            }
            Self::List(command) => {
                let mut list = filtered!(client.points().list(), &command.filter);
                if let Some(machine) = command.machine {
                    list = list.of(machine);
                }
                let points = list.await?;
                out.answer(
                    Json::from(json!({ "points": answer(&points).value() })),
                    point_table(&points),
                );
            }
            Self::Update(command) => {
                let update = client.point(command.id).update();
                let point = redescribe!(update, &command.redescribe).await?;
                out.answer(answer(&point), point_item(&point));
            }
            Self::Wait(command) => {
                out.status(
                    Status::Doing,
                    &format!("Waiting for the point {}…", command.id),
                );
                let waited = client.point(command.id);
                let Some(waited) = interruptible(asked_again_sdk(|| {
                    let waited = waited.clone();
                    async move { waited.ready().await }
                }))
                .await
                else {
                    return Ok(INTERRUPTED);
                };
                let point = waited?;
                if let PointState::Failed { why } = &point.state {
                    return Err(Failure::new(
                        Class::Conflict,
                        "the point could not be kept, and never becomes ready",
                    )
                    .detail("point", point.id.as_str())
                    .detail("why", why.as_str()));
                }
                out.answer(
                    answer(&point),
                    View::Text(format!("The point {} is ready.", point.id)),
                );
            }
            Self::Remove(command) => {
                let gone = client.point(command.id).remove().await?;
                out.answer(
                    removed(gone.as_str()),
                    View::Text(format!("Removed the point {gone}.")),
                );
            }
        }
        Ok(0)
    }
}
