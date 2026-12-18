//! What the nodes of a cluster file say alike, said once in its cluster part: `ssh`, `at` and `listen` for every
//! node, and under `[cluster.worker]` what every worker shares. Each is filled into every node that does not say
//! its own, setting by setting, before the file is read into its types, so that every node is judged exactly as if
//! it had said them itself.

use anyhow::{Result, bail};
use toml::{Table, Value};

/// The settings every node takes from the cluster part when it does not say its own.
const EVERY_NODE: [&str; 3] = ["ssh", "at", "listen"];

/// The settings every worker takes from `[cluster.worker]`.
const EVERY_WORKER: [&str; 4] = ["outside", "overcommit", "put_away", "storage"];

/// Of a worker's storage, what `[cluster.worker.storage]` may say.
const EVERY_STORAGE: [&str; 5] = [
    "local",
    "push_before_stop",
    "push_before_stop_seconds",
    "target",
    "pools",
];

/// Of the storage target, what every worker shares: never a host id, which is each worker's own.
const EVERY_TARGET: [&str; 3] = ["paths", "subsystem", "host_nqn"];

/// The kinds of node of a cluster file, as its tables are named.
const KINDS: [&str; 3] = ["control", "worker", "ingress"];

/// Whether the file's cluster part says anything for every node; a file that does not is read as it always was.
pub(crate) fn says_any(file: &Table) -> bool {
    file.get("cluster")
        .and_then(Value::as_table)
        .is_some_and(|cluster| {
            EVERY_NODE
                .iter()
                .chain(&["worker"])
                .any(|key| cluster.contains_key(*key))
        })
}

/// Fills what the cluster part says into every node that does not say its own, and takes it out of the cluster
/// part; then names every node left without what it needs.
pub(crate) fn fill(file: &mut Table) -> Result<()> {
    let (every_node, every_worker) = match file.get_mut("cluster") {
        Some(Value::Table(cluster)) => {
            let mut every_node = Table::new();
            for key in EVERY_NODE {
                if let Some(value) = cluster.remove(key) {
                    if !value.is_str() {
                        bail!("cluster.{key} must be a string, as a node's own {key} is");
                    }
                    every_node.insert(key.to_owned(), value);
                }
            }
            let every_worker = match cluster.remove("worker") {
                None => Table::new(),
                Some(Value::Table(worker)) => worker,
                Some(_) => bail!("cluster.worker must be a table: [cluster.worker]"),
            };
            (every_node, every_worker)
        }
        _ => (Table::new(), Table::new()),
    };
    said_for_every_worker(&every_worker)?;

    for kind in KINDS {
        let Some(nodes) = file.get_mut(kind) else {
            continue;
        };
        let Value::Array(nodes) = nodes else {
            continue;
        };
        for node in nodes.iter_mut() {
            let Value::Table(node) = node else {
                continue;
            };
            fill_in(node, &every_node);
            if kind == "worker" {
                fill_worker(node, &every_worker);
            }
            lacks(kind, node)?;
        }
    }
    Ok(())
}

/// Refuses what `[cluster.worker]` may not say: anything but what every worker shares, a name, a host id.
fn said_for_every_worker(worker: &Table) -> Result<()> {
    for key in worker.keys() {
        if !EVERY_WORKER.contains(&key.as_str()) {
            bail!(
                "cluster.worker cannot say {key}: what [cluster.worker] says for every worker is {}; a worker's name and its other settings are its own",
                EVERY_WORKER.join(", ")
            );
        }
    }
    let Some(storage) = worker.get("storage") else {
        return Ok(());
    };
    let Value::Table(storage) = storage else {
        bail!("cluster.worker.storage must be a table: [cluster.worker.storage]");
    };
    for key in storage.keys() {
        if !EVERY_STORAGE.contains(&key.as_str()) {
            bail!(
                "cluster.worker.storage cannot say {key}: what it says for every worker is local, push_before_stop, target and pools"
            );
        }
    }
    if storage.contains_key("push_before_stop") && storage.contains_key("push_before_stop_seconds")
    {
        bail!(
            "cluster.worker.storage says both push_before_stop and push_before_stop_seconds, which are one setting"
        );
    }
    if let Some(target) = storage.get("target") {
        let Value::Table(target) = target else {
            bail!("cluster.worker.storage.target must be a table: [cluster.worker.storage.target]");
        };
        for key in target.keys() {
            if key == "host_id" {
                bail!(
                    "cluster.worker.storage.target cannot say host_id: a worker's host id is its own, said under [worker.storage.target] of each worker"
                );
            }
            if !EVERY_TARGET.contains(&key.as_str()) {
                bail!(
                    "cluster.worker.storage.target cannot say {key}: what it says for every worker is {}",
                    EVERY_TARGET.join(", ")
                );
            }
        }
    }
    if let Some(pools) = storage.get("pools")
        && !pools.is_table()
    {
        bail!("cluster.worker.storage.pools must be a table of the pool's volumes by name");
    }
    Ok(())
}

/// Puts into `node` each of `every` it does not say itself.
fn fill_in(node: &mut Table, every: &Table) {
    for (key, value) in every {
        node.entry(key.clone()).or_insert_with(|| value.clone());
    }
}

/// Fills a worker from `[cluster.worker]`, setting by setting: its storage key by key, the storage target key by
/// key, and the pool's volumes by name.
fn fill_worker(node: &mut Table, every: &Table) {
    for (key, value) in every {
        if key == "storage" {
            continue;
        }
        node.entry(key.clone()).or_insert_with(|| value.clone());
    }
    let Some(Value::Table(every_storage)) = every.get("storage") else {
        return;
    };
    let Value::Table(storage) = node
        .entry("storage")
        .or_insert_with(|| Value::Table(Table::new()))
    else {
        return;
    };
    for (key, value) in every_storage {
        match key.as_str() {
            "pools" => {
                storage.entry(key.clone()).or_insert_with(|| value.clone());
            }
            "target" => {
                let (Value::Table(every_inner), Value::Table(inner)) = (
                    value,
                    storage
                        .entry(key.clone())
                        .or_insert_with(|| Value::Table(Table::new())),
                ) else {
                    continue;
                };
                fill_in(inner, every_inner);
            }
            "push_before_stop" | "push_before_stop_seconds" => {
                if !storage.contains_key("push_before_stop")
                    && !storage.contains_key("push_before_stop_seconds")
                {
                    storage.insert(key.clone(), value.clone());
                }
            }
            _ => {
                storage.entry(key.clone()).or_insert_with(|| value.clone());
            }
        }
    }
}

/// Names a node that, with the cluster part filled in, still lacks what it needs.
fn lacks(kind: &str, node: &Table) -> Result<()> {
    let Some(name) = node.get("name").and_then(Value::as_str) else {
        bail!("a [[{kind}]] has no name: every node has a name of its own");
    };
    for key in ["ssh", "at"] {
        if !node.contains_key(key) {
            bail!(
                "{kind} '{name}' has no {key}: give it its own {key}, or say it once for every node as cluster.{key}"
            );
        }
    }
    if kind != "worker" {
        return Ok(());
    }
    let storage = node.get("storage").and_then(Value::as_table);
    if storage.is_none_or(|storage| !storage.contains_key("pools")) {
        bail!(
            "worker '{name}' has no storage pools: give them under [worker.storage.pools], or once for every worker under [cluster.worker.storage.pools]"
        );
    }
    if let Some(Value::Table(target)) = storage.and_then(|storage| storage.get("target")) {
        for key in ["paths", "subsystem", "host_nqn", "host_id"] {
            if !target.contains_key(key) {
                bail!(
                    "worker '{name}' storage.target has no {key}: {}",
                    match key {
                        "host_id" =>
                            "a worker's host id is its own, said under its [worker.storage.target]",
                        _ =>
                            "give it the worker's own, or say it once under [cluster.worker.storage.target]",
                    }
                );
            }
        }
    }
    Ok(())
}
