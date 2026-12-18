use std::collections::BTreeMap;
use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::time::Duration;

const PROCESSORS: &str = "/sys/devices/system/cpu";
const EVERY: Duration = Duration::from_secs(2);

pub async fn online() {
    let mut seen = None;
    loop {
        seen = Some(scan(Path::new(PROCESSORS), seen.as_ref()));
        tokio::time::sleep(EVERY).await;
    }
}

/// What a scan knows of each processor: the inode of its directory, by which
/// a processor that came is told from one that stayed (sysfs makes the
/// directory anew for a processor that came, and gives it an inode never
/// given before, even when the same processor was taken away moments
/// before), and whether it came and is still to be brought online.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Seen {
    inode: u64,
    owed: bool,
}

/// Each processor present, by its number, with its directory's inode.
fn present(root: &Path) -> BTreeMap<u32, u64> {
    let Ok(entries) = std::fs::read_dir(root) else {
        return BTreeMap::new();
    };
    entries
        .filter_map(Result::ok)
        .filter_map(|entry| {
            let id = entry
                .file_name()
                .to_str()?
                .strip_prefix("cpu")?
                .parse()
                .ok()?;
            Some((id, entry.metadata().ok()?.ino()))
        })
        .collect()
}

/// Brings online each processor that came since the scan before and is
/// offline, and tries again each that came and could not be. A processor
/// that stayed and is offline (its machine took it offline) is left so.
fn scan(root: &Path, seen: Option<&BTreeMap<u32, Seen>>) -> BTreeMap<u32, Seen> {
    scan_by(root, seen, &|online| std::fs::write(online, "1"))
}

/// Scans as `scan` does, bringing a processor online by writing to its
/// `online` file with `bring`.
fn scan_by(
    root: &Path,
    seen: Option<&BTreeMap<u32, Seen>>,
    bring: &dyn Fn(&Path) -> std::io::Result<()>,
) -> BTreeMap<u32, Seen> {
    present(root)
        .into_iter()
        .map(|(id, inode)| {
            let before = seen
                .and_then(|seen| seen.get(&id))
                .filter(|was| was.inode == inode);
            let came = before.is_none();
            let owed = came || before.is_some_and(|was| was.owed);
            let owed = owed && !brought(root, id, came, bring);
            (id, Seen { inode, owed })
        })
        .collect()
}

/// Whether processor `id` is online now, after it was brought online if it
/// was not; says so the first time (`first`) for one that came, and warns
/// that time alone for one that cannot be.
fn brought(
    root: &Path,
    id: u32,
    first: bool,
    bring: &dyn Fn(&Path) -> std::io::Result<()>,
) -> bool {
    let online = root.join(format!("cpu{id}/online"));
    match std::fs::read_to_string(&online) {
        Ok(state) if state.trim() == "0" => {}
        _ => return true,
    }
    match bring(&online) {
        Ok(()) => {
            tracing::info!(processor = id, "a processor came, and is online");
            true
        }
        Err(error) => {
            if first {
                tracing::warn!(processor = id, %error, "cannot bring a processor online, and tries again");
            }
            false
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn processor(root: &Path, id: u32, online: Option<&str>) {
        let directory = root.join(format!("cpu{id}"));
        std::fs::create_dir_all(&directory).unwrap();
        if let Some(online) = online {
            std::fs::write(directory.join("online"), online).unwrap();
        }
    }

    fn online(root: &Path, id: u32) -> String {
        std::fs::read_to_string(root.join(format!("cpu{id}/online"))).unwrap()
    }

    fn ids(seen: &BTreeMap<u32, Seen>) -> Vec<u32> {
        seen.keys().copied().collect()
    }

    /// Makes processor `id` anew, as sysfs does for a processor that came: a
    /// new directory, made before the old one goes so that it has another
    /// inode.
    fn anew(root: &Path, id: u32, online: &str) {
        let made = root.join(format!("cpu{id}.new"));
        std::fs::create_dir(&made).unwrap();
        std::fs::write(made.join("online"), online).unwrap();
        std::fs::remove_dir_all(root.join(format!("cpu{id}"))).unwrap();
        std::fs::rename(&made, root.join(format!("cpu{id}"))).unwrap();
    }

    #[test]
    fn a_processor_that_comes_is_brought_online_once() {
        let root = tempfile::tempdir().unwrap();
        let root = root.path();
        processor(root, 0, None);
        processor(root, 1, Some("0\n"));
        std::fs::create_dir_all(root.join("cpufreq")).unwrap();
        let seen = scan(root, None);
        assert_eq!(ids(&seen), [0, 1]);
        assert_eq!(online(root, 1), "1");

        processor(root, 2, Some("0\n"));
        let seen = scan(root, Some(&seen));
        assert_eq!(online(root, 2), "1");

        std::fs::remove_dir_all(root.join("cpu2")).unwrap();
        let seen = scan(root, Some(&seen));
        assert_eq!(ids(&seen), [0, 1]);
        processor(root, 2, Some("0\n"));
        scan(root, Some(&seen));
        assert_eq!(online(root, 2), "1");
    }

    #[test]
    fn a_processor_given_back_between_two_scans_is_brought_online() {
        let root = tempfile::tempdir().unwrap();
        let root = root.path();
        processor(root, 0, None);
        processor(root, 1, Some("1\n"));
        let seen = scan(root, None);

        anew(root, 1, "0\n");
        let seen = scan(root, Some(&seen));
        assert_eq!(online(root, 1), "1");
        anew(root, 1, "0\n");
        scan(root, Some(&seen));
        assert_eq!(online(root, 1), "1");
    }

    #[test]
    fn a_processor_that_could_not_be_brought_online_is_tried_again() {
        let root = tempfile::tempdir().unwrap();
        let root = root.path();
        processor(root, 0, None);
        processor(root, 1, Some("0\n"));
        let tries = std::cell::Cell::new(0);
        let failing_once = |online: &Path| {
            tries.set(tries.get() + 1);
            match tries.get() {
                1 => Err(std::io::Error::from(std::io::ErrorKind::ResourceBusy)),
                _ => std::fs::write(online, "1"),
            }
        };
        let seen = scan_by(root, None, &failing_once);
        assert_eq!(online(root, 1), "0\n");
        assert!(seen[&1].owed);
        let seen = scan_by(root, Some(&seen), &failing_once);
        assert_eq!(online(root, 1), "1");
        assert!(!seen[&1].owed);
        scan_by(root, Some(&seen), &failing_once);
        assert_eq!(tries.get(), 2);
    }

    #[test]
    fn a_processor_taken_offline_by_its_machine_stays_offline() {
        let root = tempfile::tempdir().unwrap();
        let root = root.path();
        processor(root, 0, None);
        processor(root, 1, Some("0\n"));
        let seen = scan(root, None);
        assert_eq!(online(root, 1), "1");

        std::fs::write(root.join("cpu1/online"), "0\n").unwrap();
        let seen = scan(root, Some(&seen));
        let seen = scan(root, Some(&seen));
        assert_eq!(online(root, 1), "0\n");
        assert!(!seen[&1].owed);
    }
}
