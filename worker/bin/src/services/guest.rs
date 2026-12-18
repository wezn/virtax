use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use anyhow::Context;
use prost::Message;
use serde::Serialize;
use tokio_util::sync::CancellationToken;
use virtax_cluster::configuration::{GuestService, Hook};
use virtax_init_proto::init;

use crate::names::MachineId;
use crate::vmm::Orders;

pub const SERVICES: &str = "services";

const FIRST_PAUSE: Duration = Duration::from_secs(5);
const LONGEST_PAUSE: Duration = Duration::from_secs(300);

/// Gets an image's files: the digest a name stands for now, and the files of
/// one digest put into a directory.
pub trait Fetch: Send + Sync + 'static {
    fn resolve(&self, image: &str) -> anyhow::Result<String>;

    fn unpack(&self, image: &str, digest: &str, into: &Path) -> anyhow::Result<Says>;
}

/// What an image says to run.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, serde::Deserialize)]
pub struct Says {
    pub command: Vec<String>,
    pub args: Vec<String>,
}

pub struct Registry;

impl Fetch for Registry {
    fn resolve(&self, image: &str) -> anyhow::Result<String> {
        let digest = virtax_images::resolve(
            &virtax_images::ImageName::new(image),
            None,
            &virtax_images::Reach::Operator,
        )?;
        Ok(digest.as_str().to_owned())
    }

    fn unpack(&self, image: &str, digest: &str, into: &Path) -> anyhow::Result<Says> {
        let unpacked = virtax_images::unpack(
            &virtax_images::ImageName::new(image),
            &virtax_images::ImageDigest::new(digest),
            None,
            &virtax_images::Reach::Operator,
            into,
        )?;
        Ok(Says {
            command: unpacked.says.command,
            args: unpacked.says.args,
        })
    }
}

/// The guest services whose files this worker keeps, each in a directory laid
/// out as a part of a machine's assets: `services/<name>.json`, what init runs
/// and the moments it tells of, and the image's files in `services/<name>/`.
#[derive(Clone, Default)]
pub struct Guests {
    kept: Arc<RwLock<BTreeMap<String, PathBuf>>>,
    hooks: Arc<RwLock<BTreeMap<String, Vec<Hook>>>>,
}

#[derive(Serialize)]
struct Manifest {
    command: Vec<String>,
    hooks: Vec<&'static str>,
}

fn moment(hook: Hook) -> &'static str {
    match hook {
        Hook::BeforeCapture => "before-capture",
        Hook::AfterStartFromPoint => "after-start-from-point",
        Hook::AfterWake => "after-wake",
    }
}

impl Guests {
    pub fn kept(&self, service: &str) -> Option<PathBuf> {
        self.kept.read().ok()?.get(service).cloned()
    }

    /// The services that `begin` gives a machine and whose files are kept here,
    /// each with the directory to add to the machine's assets.
    pub fn of(&self, begin: Option<&[u8]>) -> Vec<(String, PathBuf)> {
        services_of(begin)
            .into_iter()
            .filter_map(|service| {
                let kept = self.kept(&service)?;
                Some((service, kept))
            })
            .collect()
    }

    /// Whether a service that `begin` gives a machine asked to be told of
    /// `moment`.
    pub fn hear(&self, begin: Option<&[u8]>, moment: init::Hook) -> bool {
        let asked = match moment {
            init::Hook::BeforeCapture => Hook::BeforeCapture,
            init::Hook::AfterStartFromPoint => Hook::AfterStartFromPoint,
            init::Hook::AfterWake => Hook::AfterWake,
        };
        let Ok(hooks) = self.hooks.read() else {
            return false;
        };
        services_of(begin).iter().any(|service| {
            hooks
                .get(service)
                .is_some_and(|hooks| hooks.contains(&asked))
        })
    }

    pub(crate) fn hears_of(&self, service: &str, hooks: &[Hook]) {
        if let Ok(mut kept) = self.hooks.write() {
            kept.insert(service.to_owned(), hooks.to_vec());
        }
    }

    pub(crate) fn put(&self, service: &str, directory: PathBuf) {
        if let Ok(mut kept) = self.kept.write() {
            kept.insert(service.to_owned(), directory);
        }
    }

    /// Keeps the files of every configured guest service under `root`, fetching
    /// each one again after a failure, until `stop`.
    pub fn keep(
        &self,
        root: &Path,
        configured: &[GuestService],
        fetch: Arc<dyn Fetch>,
        stop: &CancellationToken,
    ) {
        for service in configured {
            self.hears_of(service.name.as_str(), &service.hooks);
        }
        for service in configured {
            let (guests, place, service, fetch, stop) = (
                self.clone(),
                root.join(service.name.as_str()),
                service.clone(),
                Arc::clone(&fetch),
                stop.clone(),
            );
            tokio::spawn(async move {
                let mut pause = FIRST_PAUSE;
                let name = service.name.to_string();
                if let Some(before) = kept_before(&place) {
                    tracing::info!(service = name, directory = %before.display(), "a guest service's files are kept from before");
                    guests.put(&name, before);
                }
                loop {
                    let (place, service, fetch) =
                        (place.clone(), service.clone(), Arc::clone(&fetch));
                    let kept =
                        tokio::task::spawn_blocking(move || keep_once(&place, &service, &*fetch))
                            .await;
                    match kept {
                        Ok(Ok(directory)) => {
                            tracing::info!(service = name, directory = %directory.display(), "a guest service's files are kept");
                            guests.put(&name, directory);
                            return;
                        }
                        Ok(Err(error)) => {
                            tracing::warn!(
                                service = name,
                                "a guest service's files cannot be kept yet: {error:#}"
                            );
                        }
                        Err(error) => tracing::error!(service = name, "{error}"),
                    }
                    tokio::select! {
                        () = stop.cancelled() => return,
                        () = tokio::time::sleep(pause) => {}
                    }
                    pause = (pause * 2).min(LONGEST_PAUSE);
                }
            });
        }
    }
}

/// The services `begin` gives a machine whose files are kept here and are not
/// yet among the ones `given` says its assets have.
pub fn missing(
    machine: &MachineId,
    guests: &Guests,
    begin: &[u8],
    given: &Mutex<BTreeSet<String>>,
) -> Vec<(String, PathBuf)> {
    let unkept: Vec<String> = services_of(Some(begin))
        .into_iter()
        .filter(|service| guests.kept(service).is_none())
        .collect();
    if unkept.is_empty() {
        super::said::machine_goes_on(machine);
    } else {
        super::said::machine_waits(
            machine,
            &format!(
                "the files of {} are not on this worker yet",
                unkept.join(", ")
            ),
        );
    }
    let Ok(given) = given.lock() else {
        return Vec::new();
    };
    guests
        .of(Some(begin))
        .into_iter()
        .filter(|(service, _)| !given.contains(service))
        .collect()
}

/// Adds the files of the `missing` services to the assets of the running
/// machine of `orders`, and counts each one among `given` once it is there; a
/// service that cannot be added is tried again the next time.
pub fn gaining(
    machine: &MachineId,
    mut orders: Orders,
    missing: Vec<(String, PathBuf)>,
    given: Arc<Mutex<BTreeSet<String>>>,
) -> impl Future<Output = ()> + Send + 'static {
    if let Ok(mut given) = given.lock() {
        given.extend(missing.iter().map(|(service, _)| service.clone()));
    }
    let machine = machine.clone();
    async move {
        for (service, part) in missing {
            match super::gain(&mut orders, &part).await {
                Ok(now) => {
                    tracing::info!(%machine, service, now, "the machine's assets have a guest service's files");
                }
                Err(error) => {
                    super::said::machine_waits(
                        &machine,
                        &format!(
                            "the files of {service} could not be added to its assets: {error:#}"
                        ),
                    );
                    if let Ok(mut given) = given.lock() {
                        given.remove(&service);
                    }
                }
            }
        }
    }
}

/// The machine's assets with the parts of its guest services after init's.
pub fn with_parts(
    assets: Option<virtax_vmm::Assets>,
    parts: &[(String, PathBuf)],
) -> Option<virtax_vmm::Assets> {
    assets.map(|mut assets| {
        assets
            .from
            .extend(parts.iter().map(|(_, part)| part.display().to_string()));
        assets
    })
}

pub fn services_of(begin: Option<&[u8]>) -> Vec<String> {
    begin
        .and_then(|bytes| init::BeginRequest::decode(bytes).ok())
        .map(|begun| {
            begun
                .services
                .into_iter()
                .map(|uses| uses.service)
                .collect()
        })
        .unwrap_or_default()
}

const LATEST: &str = "latest";

fn kept_before(place: &Path) -> Option<PathBuf> {
    let latest = fs::read_to_string(place.join(LATEST)).ok()?;
    let directory = place.join(latest.trim());
    directory.is_dir().then_some(directory)
}

fn keep_once(place: &Path, service: &GuestService, fetch: &dyn Fetch) -> anyhow::Result<PathBuf> {
    let name = service.name.as_str();
    let digest = fetch.resolve(service.image.as_str())?;
    let hex = digest.strip_prefix("sha256:").unwrap_or(&digest).to_owned();
    anyhow::ensure!(
        !hex.is_empty() && hex.bytes().all(|byte| byte.is_ascii_alphanumeric()),
        "{digest:?} is not a digest"
    );
    let directory = place.join(&hex);
    if !directory.is_dir() {
        let making = place.join(format!(".{hex}.making"));
        if making.exists() {
            fs::remove_dir_all(&making).context("an unfinished copy is removed")?;
        }
        let files = making.join(SERVICES).join(name);
        fetch.unpack(service.image.as_str(), &digest, &files)?;
        let manifest = Manifest {
            command: command(&service.command),
            hooks: service.hooks.iter().copied().map(moment).collect(),
        };
        fs::write(
            making.join(SERVICES).join(format!("{name}.json")),
            serde_json::to_vec(&manifest)?,
        )?;
        fs::rename(&making, &directory)?;
    }
    let latest = place.join(format!(".{LATEST}"));
    fs::write(&latest, &hex)?;
    fs::rename(&latest, place.join(LATEST))?;
    Ok(directory)
}

fn command(configured: &[String]) -> Vec<String> {
    let mut command = configured.to_vec();
    if let Some(first) = command.first_mut() {
        *first = first.trim_start_matches('/').to_owned();
    }
    command
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use super::*;

    #[derive(Default)]
    struct Fake {
        digest: Mutex<String>,
        unpacked: Mutex<Vec<String>>,
        failing: Mutex<bool>,
    }

    impl Fetch for Fake {
        fn resolve(&self, _: &str) -> anyhow::Result<String> {
            anyhow::ensure!(
                !*self.failing.lock().unwrap(),
                "the registry does not answer"
            );
            Ok(self.digest.lock().unwrap().clone())
        }

        fn unpack(&self, image: &str, digest: &str, into: &Path) -> anyhow::Result<Says> {
            fs::create_dir_all(into.join("bin"))?;
            fs::write(into.join("bin/service"), format!("{image}@{digest}"))?;
            self.unpacked.lock().unwrap().push(digest.to_owned());
            Ok(Says::default())
        }
    }

    fn configured(name: &str) -> GuestService {
        toml::from_str(&format!(
            r#"
            name = "{name}"
            image = "registry.test/{name}:1"
            command = ["/bin/service", "--quiet"]
            hooks = ["before-capture", "after-wake"]
            "#
        ))
        .unwrap()
    }

    async fn until_kept(guests: &Guests, service: &str) -> PathBuf {
        for _ in 0..200 {
            if let Some(kept) = guests.kept(service) {
                return kept;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("{service} was never kept");
    }

    #[tokio::test]
    async fn a_guest_service_is_kept_as_a_part_of_the_assets_with_what_init_runs() {
        let root = tempfile::tempdir().unwrap();
        let fake = Arc::new(Fake::default());
        *fake.digest.lock().unwrap() = "sha256:abc1".to_owned();
        let guests = Guests::default();
        let stop = CancellationToken::new();
        guests.keep(root.path(), &[configured("echo")], fake.clone(), &stop);
        let kept = until_kept(&guests, "echo").await;
        assert_eq!(kept, root.path().join("echo/abc1"));
        assert_eq!(
            fs::read_to_string(kept.join("services/echo/bin/service")).unwrap(),
            "registry.test/echo:1@sha256:abc1"
        );
        let manifest: serde_json::Value =
            serde_json::from_slice(&fs::read(kept.join("services/echo.json")).unwrap()).unwrap();
        assert_eq!(
            manifest,
            serde_json::json!({
                "command": ["bin/service", "--quiet"],
                "hooks": ["before-capture", "after-wake"],
            })
        );
        let begin = init::BeginRequest {
            services: vec![
                init::UsesService {
                    service: "echo".to_owned(),
                    config: None,
                },
                init::UsesService {
                    service: "unknown".to_owned(),
                    config: None,
                },
            ],
            ..Default::default()
        }
        .encode_to_vec();
        assert_eq!(guests.of(Some(&begin)), [("echo".to_owned(), kept)]);
        assert!(guests.of(None).is_empty());
        stop.cancel();
    }

    #[tokio::test]
    async fn files_kept_before_are_used_at_once_and_not_fetched_again() {
        let root = tempfile::tempdir().unwrap();
        let fake = Arc::new(Fake::default());
        *fake.digest.lock().unwrap() = "sha256:abc1".to_owned();
        let stop = CancellationToken::new();
        let first = Guests::default();
        first.keep(root.path(), &[configured("echo")], fake.clone(), &stop);
        until_kept(&first, "echo").await;

        *fake.failing.lock().unwrap() = true;
        let again = Guests::default();
        again.keep(root.path(), &[configured("echo")], fake.clone(), &stop);
        assert_eq!(
            until_kept(&again, "echo").await,
            root.path().join("echo/abc1")
        );
        assert_eq!(fake.unpacked.lock().unwrap().len(), 1);
        stop.cancel();
    }

    #[tokio::test]
    async fn a_service_whose_image_cannot_be_had_is_not_kept() {
        let root = tempfile::tempdir().unwrap();
        let fake = Arc::new(Fake::default());
        *fake.failing.lock().unwrap() = true;
        let guests = Guests::default();
        let stop = CancellationToken::new();
        guests.keep(root.path(), &[configured("echo")], fake.clone(), &stop);
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(guests.kept("echo"), None);
        stop.cancel();
    }
}
