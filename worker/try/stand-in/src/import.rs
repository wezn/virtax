use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::Context;
use serde::Deserialize;
use virtax_storage::engine;

use crate::cluster::Cluster;
use crate::names::*;
use crate::record::{AnyLayer, Change, LayerIs, Placed, Record};

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Target {
    pub paths: Vec<std::net::SocketAddr>,
    pub subsystem: String,
    pub host_nqn: String,
    pub host_id: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(untagged, deny_unknown_fields)]
pub enum Reach {
    Namespace { nguid: String },
    File { file: PathBuf, size: u64 },
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Pools {
    pub target: Option<Target>,
    #[serde(default)]
    pub volumes: std::collections::BTreeMap<PoolVolumeName, Reach>,
}

pub struct RecordCluster(pub Arc<Cluster>);

const CONNECTIONS: usize = 4;
const TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

fn identifier(text: &str) -> anyhow::Result<[u8; 16]> {
    let digits: Vec<u8> = text.bytes().filter(|byte| *byte != b'-').collect();
    let pairs = digits.as_chunks::<2>();
    let mut parsed = [0; 16];
    match (pairs.0.len(), pairs.1.is_empty()) {
        (16, true) => {
            for (byte, pair) in parsed.iter_mut().zip(pairs.0) {
                *byte = u8::from_str_radix(std::str::from_utf8(pair)?, 16)?;
            }
            Ok(parsed)
        }
        _ => anyhow::bail!("an NGUID or host id is 32 hexadecimal digits: {text:?}"),
    }
}

fn disk_layer(layer: &engine::AnyLayer) -> AnyLayer {
    match layer {
        engine::AnyLayer::Disk(name) => AnyLayer::Disk(name.as_str().into()),
        engine::AnyLayer::Memory(name) => AnyLayer::Memory(name.as_str().into()),
        engine::AnyLayer::State(point) => AnyLayer::State(point.as_str().into()),
    }
}

fn engine_layer(layer: &AnyLayer) -> anyhow::Result<engine::AnyLayer> {
    Ok(match layer {
        AnyLayer::Disk(name) => engine::AnyLayer::Disk(name.0.as_str().into()),
        AnyLayer::Memory(name) => engine::AnyLayer::Memory(name.0.as_str().try_into()?),
        AnyLayer::State(point) => engine::AnyLayer::State(point.0.as_str().into()),
    })
}

fn engine_segment(
    placed: &Placed,
    layer: &AnyLayer,
    sealed: bool,
) -> anyhow::Result<engine::Segment> {
    let layer = engine_layer(layer)?;
    Ok(engine::Segment {
        on: placed.on.0.as_str().into(),
        at: placed.at,
        usage: match sealed {
            true => engine::Use::Sealed { layer },
            false => engine::Use::Held {
                by: placed.by.0.as_str().into(),
                layer,
            },
        },
    })
}

fn engine_volume(
    record: &Record,
    name: &engine::VolumeName,
) -> anyhow::Result<Option<(engine::Volume, Vec<engine::Segment>)>> {
    let Some(volume) = record.volumes.get(&VolumeName::from(name.as_str())) else {
        return Ok(None);
    };
    let mut segments = Vec::new();
    for layer in volume.chain() {
        if let Some(found) = record.layers.get(layer) {
            for placed in &found.segments {
                segments.push(engine_segment(
                    placed,
                    &AnyLayer::Disk(layer.clone()),
                    found.is_whole(),
                )?);
            }
        }
    }
    Ok(Some((
        engine::Volume {
            name: name.clone(),
            size: volume.size,
            chain: engine::Chain {
                frozen: volume
                    .frozen
                    .iter()
                    .map(|layer| layer.0.as_str().into())
                    .collect(),
                live: volume.live.as_ref().map(|layer| layer.0.as_str().into()),
            },
            open: volume.open.as_ref().map(|node| node.0.as_str().into()),
            left: None,
        },
        segments,
    )))
}

impl engine::Cluster for RecordCluster {
    fn volume(
        &self,
        volume: &engine::VolumeName,
    ) -> Result<(engine::Volume, Vec<engine::Segment>), engine::Asking<engine::NoSuchVolume>> {
        match self.0.read(|record| engine_volume(record, volume)) {
            Ok(Some(found)) => Ok(found),
            Ok(None) => Err(engine::Asking::No(engine::NoSuchVolume {
                volume: volume.clone(),
            })),
            Err(error) => Err(engine::Asking::Unanswered(format!("{error:#}"))),
        }
    }

    fn segment(
        &self,
        layer: engine::AnyLayer,
    ) -> Result<engine::Segment, engine::Asking<engine::PoolFull>> {
        let wanted = disk_layer(&layer);
        let node = self.0.node.clone();
        match self.0.change(|record| record.grant(&wanted, &node)) {
            Ok(Ok(placed)) => engine_segment(&placed, &wanted, false)
                .map_err(|error| engine::Asking::Unanswered(format!("{error:#}"))),
            Ok(Err(refused)) => {
                tracing::warn!(layer = %wanted, %refused, "no segment granted");
                Err(engine::Asking::No(engine::PoolFull))
            }
            Err(error) => Err(engine::Asking::Unanswered(format!("{error:#}"))),
        }
    }

    fn layer(
        &self,
        layer: &engine::MemoryLayerName,
    ) -> Result<Vec<engine::Segment>, engine::Asking<engine::NoSuchLayer>> {
        let name = MemoryLayerName::from(layer.as_str());
        let found = self.0.read(|record| {
            record.memory.get(&name).map(|held| {
                held.segments
                    .iter()
                    .map(|placed| {
                        engine_segment(placed, &AnyLayer::Memory(name.clone()), held.whole)
                    })
                    .collect::<anyhow::Result<Vec<_>>>()
            })
        });
        match found {
            Some(Ok(segments)) => Ok(segments),
            Some(Err(error)) => Err(engine::Asking::Unanswered(format!("{error:#}"))),
            None => Err(engine::Asking::No(engine::NoSuchLayer {
                layer: layer.clone(),
            })),
        }
    }

    fn state(
        &self,
        point: &engine::PointId,
    ) -> Result<Vec<engine::Segment>, engine::Asking<engine::NoSuchPoint>> {
        let id = PointId::from(point.as_str());
        let found = self.0.read(|record| {
            record.points.get(&id).map(|held| {
                held.segments
                    .iter()
                    .map(|placed| engine_segment(placed, &AnyLayer::State(id.clone()), held.kept))
                    .collect::<anyhow::Result<Vec<_>>>()
            })
        });
        match found {
            Some(Ok(segments)) => Ok(segments),
            Some(Err(error)) => Err(engine::Asking::Unanswered(format!("{error:#}"))),
            None => Err(engine::Asking::No(engine::NoSuchPoint {
                point: point.clone(),
            })),
        }
    }

    fn tell(&self, told: engine::Told) {
        let change = match told {
            engine::Told::Frozen { volume, live } => Change::Frozen {
                volume: volume.as_str().into(),
                live: live.as_str().into(),
            },
            engine::Told::Pushed { layer, through, .. } => Change::Pushed {
                layer: layer.as_str().into(),
                through,
            },
            engine::Told::Whole { layer, .. } => Change::Whole(disk_layer(&layer)),
            engine::Told::Here(layer) => Change::Here(layer.as_str().into()),
            engine::Told::Kept { point, .. } => Change::Kept(point.as_str().into()),
            engine::Told::Warm { .. }
            | engine::Told::Fetched { .. }
            | engine::Told::Dropped(_)
            | engine::Told::Local(_)
            | engine::Told::Disk(_)
            | engine::Told::Waiting(_)
            | engine::Told::Saving { .. }
            | engine::Told::GivenBack { .. }
            | engine::Told::Released(_)
            | engine::Told::Resumed(_)
            | engine::Told::Followed { .. }
            | engine::Told::Behind { .. } => {
                return;
            }
        };
        self.0.told(&change);
    }
}

pub fn pools(pools: &Pools) -> anyhow::Result<HashMap<engine::PoolName, Arc<dyn engine::PoolIo>>> {
    pools
        .volumes
        .iter()
        .map(|(name, reach)| {
            let reached: Arc<dyn engine::PoolIo> = match reach {
                Reach::File { file, size } => Arc::new(
                    engine::FilePool::create(file, *size, 512)
                        .with_context(|| format!("pool volume {name} at {}", file.display()))?,
                ),
                Reach::Namespace { nguid } => {
                    let target = pools
                        .target
                        .as_ref()
                        .with_context(|| format!("pool volume {name} needs a [pools.target]"))?;
                    Arc::new(
                        virtax_pool::PoolVolume::connect(&virtax_pool::Config {
                            target: virtax_pool::Target {
                                paths: target.paths.clone(),
                                subsystem: target.subsystem.clone(),
                                host_nqn: target.host_nqn.clone(),
                                host_id: identifier(&target.host_id)?,
                            },
                            nguid: identifier(nguid)?,
                            connections: CONNECTIONS,
                            timeout: TIMEOUT,
                        })
                        .with_context(|| format!("pool volume {name} does not connect"))?,
                    )
                }
            };
            Ok((name.0.as_str().into(), reached))
        })
        .collect()
}

pub fn import(
    cluster: &Arc<Cluster>,
    pools: &Pools,
    local: &Path,
    layer: &LayerName,
    file: &Path,
) -> anyhow::Result<(u64, u64)> {
    cluster.change(|record| record.add_frozen(layer.clone()))??;
    std::fs::create_dir_all(local)?;
    let engine = engine::Engine::new(engine::EngineConfig {
        node: cluster.node.0.as_str().into(),
        local: local.to_owned(),
        pools: self::pools(pools)?,
        chunk: engine::CHUNK,
        segment: engine::SEGMENT,
        cluster: Arc::new(RecordCluster(cluster.clone())),
        pieces: engine::PIECES,
    })?;
    let imported = engine.import(&layer.0.as_str().into(), file);
    engine.stop();
    let imported = imported?;
    cluster.change(|record| {
        if let Some(found) = record.layers.get_mut(layer) {
            found.is = LayerIs::Frozen { whole: true };
        }
    })?;
    Ok((imported.size, imported.data))
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::record::{Record, Stretch};

    const MIB: u64 = 1 << 20;

    #[test]
    fn an_imported_layer_is_whole_in_the_pool_and_a_volume_over_it_reads_it_back() {
        let directory = tempfile::tempdir().unwrap();
        let pool = directory.path().join("storage-1");
        let pools = Pools {
            target: None,
            volumes: [(
                PoolVolumeName::from("storage-1"),
                Reach::File {
                    file: pool.clone(),
                    size: 1 << 30,
                },
            )]
            .into(),
        };
        let record = Record::new(
            engine::SEGMENT,
            vec![Stretch {
                on: "storage-1".into(),
                from: 0,
                to: 1 << 30,
            }],
        );
        let cluster = Arc::new(
            Cluster::new(
                "worker-1".into(),
                directory.path().join("record.json"),
                record,
            )
            .unwrap(),
        );
        let image: Vec<u8> = (0..8 * MIB).map(|at| (at / 4096 % 251) as u8).collect();
        let file = directory.path().join("root.ext4");
        std::fs::write(&file, &image).unwrap();

        let (size, data) = import(
            &cluster,
            &pools,
            &directory.path().join("import"),
            &"base".into(),
            &file,
        )
        .unwrap();
        assert_eq!(size, 8 * MIB);
        assert!(data > 0);
        let live = cluster
            .change(|record| {
                assert!(record.layers[&LayerName::from("base")].is_whole());
                assert!(!record.layers[&LayerName::from("base")].segments.is_empty());
                let live = record
                    .add_volume("root".into(), 8 * MIB, &["base".into()])
                    .unwrap();
                record
                    .volumes
                    .get_mut(&VolumeName::from("root"))
                    .unwrap()
                    .open = Some("worker-1".into());
                live
            })
            .unwrap();

        let engine = engine::Engine::new(engine::EngineConfig {
            node: "worker-1".into(),
            local: directory.path().join("local"),
            pools: self::pools(&pools).unwrap(),
            chunk: engine::CHUNK,
            segment: engine::SEGMENT,
            cluster: Arc::new(RecordCluster(cluster.clone())),
            pieces: engine::PIECES,
        })
        .unwrap();
        let disk = engine.warm(&"root".into()).unwrap();
        let mut read = vec![0; MIB as usize];
        disk.read(3 * MIB, &mut read).unwrap();
        assert_eq!(read, image[3 * MIB as usize..4 * MIB as usize]);
        disk.write(0, &[7; 4096]).unwrap();
        disk.flush().unwrap();
        engine.freeze(&"root".into(), "root.next".into()).unwrap();
        assert!(engine.settle(Duration::from_secs(10)));
        cluster.read(|record| {
            let root = &record.volumes[&VolumeName::from("root")];
            assert_eq!(root.live, Some("root.next".into()));
            assert_eq!(root.frozen, vec!["base".into(), live.clone()]);
        });
        engine.stop();
    }
}
