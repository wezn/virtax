//! Only committed directories are visible in the catalog. Large file copies
//! and OCI conversion happen in a sibling temporary directory, never in a
//! guest's mounted filesystem or in the live copy of a point.
use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{
    collections::BTreeMap,
    fs::{self, File},
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};
use virtax_images::{ImageName, Public, Reach};

pub const MIB: u64 = 1024 * 1024;
pub const SLOTS: std::ops::RangeInclusive<u8> = 2..=17;

pub fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}
pub fn name(s: &str) -> Result<()> {
    ensure!(
        (1..=32).contains(&s.len())
            && s.as_bytes()[0].is_ascii_lowercase()
            && s.bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
            && !s.ends_with('-'),
        "use a name of 1–32 lowercase letters, digits or hyphens, starting with a letter and ending with a letter or digit"
    );
    Ok(())
}
pub fn read<T: DeserializeOwned>(path: &Path) -> Result<T> {
    let file = path.join("config.json");
    Ok(serde_json::from_reader(File::open(&file).with_context(
        || format!("no such resource {}", path.display()),
    )?)?)
}
pub fn write<T: Serialize>(path: &Path, value: &T) -> Result<()> {
    let mut tmp = tempfile::NamedTempFile::new_in(path)?;
    serde_json::to_writer_pretty(&mut tmp, value)?;
    tmp.as_file().sync_all()?;
    tmp.persist(path.join("config.json"))?;
    File::open(path)?.sync_all()?;
    Ok(())
}
pub fn list<T: DeserializeOwned>(parent: &Path) -> Result<Vec<T>> {
    let mut dirs = Vec::new();
    for entry in fs::read_dir(parent)? {
        let entry = entry?;
        if entry.file_type()?.is_dir() && !entry.file_name().as_encoded_bytes().starts_with(b".") {
            dirs.push(entry.path());
        }
    }
    dirs.sort();
    dirs.iter().map(|p| read(p)).collect()
}
pub fn stage(parent: &Path) -> Result<tempfile::TempDir> {
    Ok(tempfile::Builder::new()
        .prefix(".building-")
        .tempdir_in(parent)?)
}
pub fn publish(temp: tempfile::TempDir, path: &Path) -> Result<()> {
    ensure!(!path.exists(), "{} already exists", path.display());
    fs::rename(temp.path(), path)?;
    File::open(path.parent().context("missing parent")?)?.sync_all()?;
    Ok(())
}
pub fn copy(from: &Path, to: &Path) -> Result<()> {
    ensure!(
        from.is_file() && !to.exists(),
        "copy requires a source and a new destination"
    );
    let status = std::process::Command::new("/usr/bin/cp")
        .args(["--reflink=auto", "--sparse=always", "--"])
        .arg(from)
        .arg(to)
        .status()?;
    ensure!(status.success(), "could not copy {}", from.display());
    let dest = File::open(to)?;
    ensure!(
        dest.metadata()?.len() == from.metadata()?.len(),
        "short copy of {}",
        from.display()
    );
    dest.sync_all()?;
    Ok(())
}
pub fn allocated(path: &Path) -> u64 {
    path.metadata().map(|m| m.blocks() * 512).unwrap_or(0)
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct Network {
    pub name: String,
    /// Persist an identity across restarts. Names and subnets can be reused.
    /// The empty identity belongs to networks from before this field existed.
    #[serde(default)]
    pub serial: String,
    pub index: u8,
    pub gpu: bool,
    #[serde(default)]
    pub internet: bool,
    pub created: u64,
}
impl Network {
    pub fn ip(&self, host: u8) -> String {
        format!("10.77.{}.{host}", self.index)
    }
}
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct Machine {
    pub name: String,
    pub disk: String,
    pub data: Option<String>,
    pub network: String,
    pub host: u8,
    pub cpus: u32,
    pub memory_mib: u64,
    pub command: Vec<String>,
    pub created: u64,
    pub origin: Option<String>,
    #[serde(default)]
    pub process: Process,
}
#[derive(Default, Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields, default)]
pub struct Process {
    pub env: BTreeMap<String, String>,
    pub user: Option<String>,
    pub workdir: Option<String>,
    pub stop_signal: Option<String>,
    pub restart: i32,
}
#[derive(Clone, Deserialize, Serialize)]
pub struct Image {
    pub reference: String,
    pub digest: String,
    #[serde(default)]
    pub entrypoint: usize,
    pub command: Vec<String>,
    pub env: BTreeMap<String, String>,
    pub workdir: Option<String>,
    pub user: Option<String>,
    pub stop_signal: Option<String>,
}
#[derive(Clone, Deserialize, Serialize)]
pub struct Disk {
    pub name: String,
    pub size_mib: u64,
    pub image: Option<Image>,
    /// A never-booted disk copied from a specific point's boot volume.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restore: Option<(String, u64)>,
    pub created: u64,
}
#[derive(Clone, Deserialize, Serialize)]
pub struct Point {
    pub name: String,
    pub machine: Machine,
    #[serde(default)]
    pub network_serial: String,
    pub disk: Disk,
    pub data: Option<Disk>,
    pub created: u64,
    pub kernel: String,
    pub format: u32,
    #[serde(default)]
    pub serial: u64,
}

#[derive(Clone)]
pub struct Catalog {
    pub home: PathBuf,
}
impl Catalog {
    pub fn dir(&self, kind: &str, id: &str) -> Result<PathBuf> {
        name(id)?;
        Ok(self.home.join(kind).join(id))
    }
    pub fn machines(&self) -> Result<Vec<Machine>> {
        list(&self.home.join("machines"))
    }
    pub fn machine(&self, id: &str) -> Result<Machine> {
        read(&self.dir("machines", id)?)
    }
    pub fn disk(&self, id: &str) -> Result<Disk> {
        read(&self.dir("disks", id)?)
    }
    pub fn network(&self, id: &str) -> Result<Network> {
        read(&self.dir("networks", id)?)
    }
    pub fn point(&self, id: &str) -> Result<Point> {
        read(&self.dir("points", id)?)
    }
    pub fn volume(&self, id: &str) -> Result<PathBuf> {
        Ok(self.dir("disks", id)?.join("volume.ext4"))
    }
    pub fn socket(&self, id: &str) -> Result<PathBuf> {
        Ok(self.dir("machines", id)?.join("vmm.sock"))
    }
    pub fn unused(&self, id: &str) -> Result<()> {
        name(id)?;
        if let Some(m) = self
            .machines()?
            .into_iter()
            .find(|m| m.disk == id || m.data.as_deref() == Some(id))
        {
            bail!("disk {id} belongs to {}", m.name)
        }
        Ok(())
    }
    /// Only an isolated lab may be selected implicitly for new machines.
    /// A saved point or an open console form may still refer to a network
    /// which has been removed and replaced under the same name.
    pub fn attachment(&self, selected: Option<&str>, serial: Option<&str>) -> Result<(String, u8)> {
        let network = self.network(selected.unwrap_or("lab"))?;
        ensure!(
            selected.is_some() || !(network.gpu || network.internet),
            "lab has internet or CUDA access, choose a network explicitly"
        );
        ensure!(
            serial.is_none_or(|id| id == network.serial),
            "network {} has been replaced, choose a network explicitly",
            network.name
        );
        let machines = self.machines()?;
        let host = SLOTS
            .into_iter()
            .find(|i| {
                !machines
                    .iter()
                    .any(|m| m.network == network.name && m.host == *i)
            })
            .context("this private network is full")?;
        Ok((network.name, host))
    }
    pub fn add_network(&self, id: &str, gpu: bool, internet: bool) -> Result<Network> {
        let path = self.dir("networks", id)?;
        ensure!(!path.exists(), "network {id} already exists");
        let networks = list::<Network>(&self.home.join("networks"))?;
        let index = (0..=254)
            .find(|i| !networks.iter().any(|n| n.index == *i))
            .context("network address space is full")?;
        let network = Network {
            name: id.to_owned(),
            serial: format!(
                "{:016x}",
                getrandom::u64().map_err(|e| anyhow::anyhow!("{e}"))?
            ),
            index,
            gpu,
            internet,
            created: now(),
        };
        let t = stage(&self.home.join("networks"))?;
        write(t.path(), &network)?;
        publish(t, &path)?;
        Ok(network)
    }
    pub fn add_disk(&self, id: &str, size_mib: u64, image: Option<&str>) -> Result<Disk> {
        let (disk, temp) = self.stage_disk(id, size_mib, image)?;
        publish(temp, &self.dir("disks", id)?)?;
        Ok(disk)
    }
    pub(super) fn stage_disk(
        &self,
        id: &str,
        size_mib: u64,
        image: Option<&str>,
    ) -> Result<(Disk, tempfile::TempDir)> {
        ensure!(
            (64..=65536).contains(&size_mib),
            "disk size must be 64–65536 MiB"
        );
        let path = self.dir("disks", id)?;
        ensure!(!path.exists(), "disk {id} already exists");
        let t = stage(&self.home.join("disks"))?;
        let volume = t.path().join("volume.ext4");
        let image = match image {
            Some(reference) => {
                let (spec, cached) = self.fetch(reference)?;
                copy(&cached, &volume)?;
                ensure!(
                    volume.metadata()?.len() <= size_mib * MIB,
                    "image does not fit in {size_mib} MiB"
                );
                virtax_images::finish(&volume, size_mib * MIB)?;
                Some(spec)
            }
            None => {
                File::create_new(&volume)?.set_len(size_mib * MIB)?;
                let status = std::process::Command::new("/usr/sbin/mkfs.ext4")
                    .args(["-q", "-F"])
                    .arg(&volume)
                    .status()?;
                ensure!(status.success(), "cannot format data disk");
                None
            }
        };
        let disk = Disk {
            name: id.to_owned(),
            size_mib,
            image,
            restore: None,
            created: now(),
        };
        File::open(&volume)?.sync_all()?;
        write(t.path(), &disk)?;
        Ok((disk, t))
    }
    fn fetch(&self, reference: &str) -> Result<(Image, PathBuf)> {
        ensure!(
            !reference.is_empty()
                && reference.len() <= 512
                && !reference.contains(char::is_whitespace),
            "invalid OCI reference"
        );
        let image = ImageName::new(reference);
        let reach = Reach::Public(Public::default());
        let digest = virtax_images::resolve(&image, None, &reach)?;
        let hash = digest
            .as_str()
            .strip_prefix("sha256:")
            .context("expected a sha256 image digest")?;
        ensure!(
            hash.len() == 64 && hash.bytes().all(|b| b.is_ascii_hexdigit()),
            "invalid image digest"
        );
        let parent = self.home.join("images");
        let path = parent.join(hash);
        if !path.exists() {
            let t = stage(&parent)?;
            let mut raw = File::create_new(t.path().join("base.ext4"))?;
            let converted = virtax_images::convert(&image, &digest, None, &reach, &mut raw)?;
            raw.sync_all()?;
            let says = converted.says;
            let meta = Image {
                reference: reference.to_owned(),
                digest: digest.to_string(),
                entrypoint: says.command.len(),
                command: says.command.into_iter().chain(says.args).collect(),
                env: says.env,
                workdir: says.workdir,
                user: says.user,
                stop_signal: says.stop_signal,
            };
            write(t.path(), &meta)?;
            publish(t, &path)?;
        }
        let mut meta: Image = read(&path)?;
        meta.reference = reference.to_owned();
        Ok((meta, path.join("base.ext4")))
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    fn catalog() -> (tempfile::TempDir, Catalog) {
        let temp = tempfile::tempdir().unwrap();
        let store = Catalog {
            home: temp.path().into(),
        };
        for kind in ["networks", "machines", "disks"] {
            fs::create_dir(store.home.join(kind)).unwrap();
        }
        (temp, store)
    }

    fn machine(store: &Catalog, host: u8) -> PathBuf {
        let m = Machine {
            name: format!("vm-{host}"),
            network: "lab".to_owned(),
            host,
            cpus: 1,
            memory_mib: 256,
            disk: format!("root-{host}"),
            data: Some(format!("data-{host}")),
            command: vec![],
            created: now(),
            process: Process::default(),
            origin: None,
        };
        let dir = store.dir("machines", &m.name).unwrap();
        fs::create_dir(&dir).unwrap();
        write(&dir, &m).unwrap();
        dir
    }

    #[test]
    fn networks_are_private_by_default_and_do_not_reuse_slots_in_use() {
        let (_temp, store) = catalog();
        let a = store.add_network("lab", false, false).unwrap();
        assert_eq!(a.ip(2), "10.77.0.2");
        assert!(store.add_network("lab", true, true).is_err());
        assert!(!store.network("lab").unwrap().internet);
        let b = store.add_network("downloads", false, true).unwrap();
        assert_eq!(b.ip(2), "10.77.1.2");
        assert!(store.network("downloads").unwrap().internet);
        for host in SLOTS {
            assert_eq!(store.attachment(None, None).unwrap(), ("lab".into(), host));
            machine(&store, host);
        }
        assert!(store.attachment(None, None).is_err());
        assert_eq!(store.attachment(Some("downloads"), None).unwrap().1, 2);
        assert!(store.unused("root-7").is_err() && store.unused("data-7").is_err());
        fs::remove_dir_all(store.dir("machines", "vm-7").unwrap()).unwrap();
        assert_eq!(store.attachment(None, None).unwrap().1, 7);
        assert!(store.unused("root-7").is_ok() && store.unused("data-7").is_ok());
    }

    #[tokio::test]
    async fn replacing_a_network_requires_a_fresh_choice() {
        let (_temp, store) = catalog();
        let mut net = store.add_network("lab", false, false).unwrap();
        assert!(!net.serial.is_empty());
        for (gpu, internet) in [(true, false), (false, true), (true, true), (false, false)] {
            let old = net.serial;
            store.remove("networks", "lab").await.unwrap();
            net = store.add_network("lab", gpu, internet).unwrap();
            assert_eq!(store.attachment(None, None).is_err(), gpu || internet);
            assert!(store.attachment(Some("lab"), Some(&old)).is_err());
            assert!(store.attachment(Some("lab"), Some("")).is_err());
            assert!(store.attachment(Some("lab"), Some(&net.serial)).is_ok());
            assert!(store.attachment(Some("lab"), None).is_ok());
        }
    }

    #[test]
    fn old_networks_without_an_internet_setting_remain_private() {
        let net: Network =
            serde_json::from_str(r#"{"name":"lab","index":0,"gpu":true,"created":123}"#).unwrap();
        assert!(net.gpu && !net.internet);
        assert!(net.serial.is_empty());
    }

    #[tokio::test]
    async fn removing_a_machine_requires_its_vmm_to_have_released_ram() {
        let (_temp, store) = catalog();
        let path = machine(&store, 2);
        let ram = File::create_new(path.join("ram.raw")).unwrap();
        ram.try_lock().unwrap();
        assert!(store.remove("machines", "vm-2").await.is_err());
        assert!(path.exists());
        drop(ram);
        store.remove("machines", "vm-2").await.unwrap();
        assert!(!path.exists());
    }

    #[test]
    fn a_staged_disk_is_invisible_and_cannot_replace_an_existing_disk() {
        let (_temp, store) = catalog();
        let disks = store.home.join("disks");
        let disk = Disk {
            name: "boot".into(),
            size_mib: 128,
            image: None,
            restore: None,
            created: now(),
        };
        let building = stage(&disks).unwrap();
        write(building.path(), &disk).unwrap();
        assert!(list::<Disk>(&disks).unwrap().is_empty());
        let path = store.dir("disks", "boot").unwrap();
        publish(building, &path).unwrap();
        let duplicate = stage(&disks).unwrap();
        assert!(publish(duplicate, &path).is_err());
        assert_eq!(list::<Disk>(&disks).unwrap().len(), 1);
        assert_eq!(store.disk("boot").unwrap().size_mib, 128);
    }

    #[test]
    fn names_stay_inside_the_catalog() {
        for bad in [
            "",
            "..",
            "a/../b",
            "/tmp/path",
            "A",
            "1name",
            "a-",
            "a\0",
            "a b",
            "a%2f",
            "á",
        ] {
            assert!(name(bad).is_err(), "{bad}");
        }
        for good in ["a", "fast-1", "gpu-lab"] {
            name(good).expect("valid name");
        }
    }
}
