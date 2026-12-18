use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use virtax_storage as wire;
use virtax_storage::storage_link_client::StorageLinkClient;

use crate::cluster::{Cluster, Served};
use crate::names::*;
use crate::record::{AnyLayer, Change, Record, Saved, segment};

const AGAIN: Duration = Duration::from_millis(500);

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Order {
    Warm(VolumeName),
    Freeze { volume: VolumeName, live: LayerName },
    Save(MemoryLayerName),
    Bring(Vec<MemoryLayerName>),
    Keep { point: PointId, state: Saved },
    Fetch(PointId),
    Drop(VolumeName),
}

impl From<Order> for wire::Ordered {
    fn from(order: Order) -> Self {
        use wire::ordered::Order as O;
        Self {
            order: Some(match order {
                Order::Warm(volume) => O::Warm(wire::OrderWarm {
                    volume: volume.0,
                    until_resumed: false,
                }),
                Order::Freeze { volume, live } => O::Freeze(wire::OrderFreeze {
                    volume: volume.0,
                    live: live.0,
                }),
                Order::Save(layer) => O::Save(wire::OrderSave { layer: layer.0 }),
                Order::Bring(layers) => O::Bring(wire::OrderBring {
                    layers: layers.into_iter().map(|layer| layer.0).collect(),
                }),
                Order::Keep { point, state } => O::Keep(wire::OrderKeep {
                    point: point.0,
                    state: state.0,
                    seen: None,
                }),
                Order::Fetch(point) => O::Fetch(wire::OrderFetch {
                    point: point.0,
                    seen: false,
                }),
                Order::Drop(volume) => O::Drop(wire::OrderDrop {
                    volume: volume.0,
                    removed: false,
                }),
            }),
            trace: None,
        }
    }
}

#[derive(Clone)]
pub struct Link {
    orders: mpsc::UnboundedSender<Order>,
}

impl Link {
    pub fn open(at: PathBuf, cluster: Arc<Cluster>) -> Self {
        let (orders, waiting) = mpsc::unbounded_channel();
        tokio::spawn(talk(at, cluster, waiting));
        Self { orders }
    }

    pub fn order(&self, order: Order) {
        match &order {
            Order::Keep { point, state } => {
                tracing::info!(%point, bytes = state.0.len(), "ordering a point's state kept");
            }
            order => tracing::info!(?order, "ordering"),
        }
        if self.orders.send(order).is_err() {
            tracing::error!("the link to the storage server is gone");
        }
    }
}

async fn talk(at: PathBuf, cluster: Arc<Cluster>, mut orders: mpsc::UnboundedReceiver<Order>) {
    let mut connected_before = false;
    loop {
        let mut client = StorageLinkClient::new(virtax_program::unix_channel(&at));
        let (sending, sent) = mpsc::channel(256);
        let mut said = match client.talk(ReceiverStream::new(sent)).await {
            Ok(said) => said.into_inner(),
            Err(status) => {
                tracing::debug!(%status, "the storage server does not talk yet");
                tokio::time::sleep(AGAIN).await;
                continue;
            }
        };
        tracing::info!(again = connected_before, at = %at.display(), "talking with the storage server");
        connected_before = true;
        loop {
            tokio::select! {
                order = orders.recv() => {
                    let Some(order) = order else { return };
                    let request = wire::TalkRequest {
                        from_worker: Some(wire::talk_request::FromWorker::Ordered(order.into())),
                    };
                    if sending.send(request).await.is_err() {
                        break;
                    }
                }
                message = said.message() => match message {
                    Ok(Some(wire::TalkAnswer { said: Some(said) })) => {
                        if let Some(answered) = hear(&cluster, said) {
                            let request = wire::TalkRequest {
                                from_worker: Some(wire::talk_request::FromWorker::Answered(answered)),
                            };
                            if sending.send(request).await.is_err() {
                                break;
                            }
                        }
                    }
                    Ok(Some(wire::TalkAnswer { said: None })) => {
                        tracing::warn!("the storage server said nothing in a message");
                    }
                    Ok(None) => {
                        tracing::warn!("the storage server ended the conversation");
                        break;
                    }
                    Err(status) => {
                        tracing::warn!(%status, "the conversation with the storage server broke");
                        break;
                    }
                },
            }
        }
        tokio::time::sleep(AGAIN).await;
    }
}

impl TryFrom<wire::Ordered> for Order {
    type Error = ();

    fn try_from(ordered: wire::Ordered) -> Result<Self, ()> {
        use wire::ordered::Order as O;
        Ok(match ordered.order.ok_or(())? {
            O::Warm(warm) => Order::Warm(warm.volume.into()),
            O::Freeze(freeze) => Order::Freeze {
                volume: freeze.volume.into(),
                live: freeze.live.into(),
            },
            O::Save(save) => Order::Save(save.layer.into()),
            O::Bring(bring) => Order::Bring(bring.layers.into_iter().map(Into::into).collect()),
            O::Keep(keep) => Order::Keep {
                point: keep.point.into(),
                state: Saved(keep.state),
            },
            O::Fetch(fetch) => Order::Fetch(fetch.point.into()),
            O::Drop(drop) => Order::Drop(drop.volume.into()),
            O::Forget(_)
            | O::Local(_)
            | O::Grow(_)
            | O::Release(_)
            | O::Resume(_)
            | O::GiveUp(_)
            | O::Follow(_)
            | O::FollowTo(_)
            | O::TakeOver(_)
            | O::Unfollow(_)
            | O::KeepLog(_)
            | O::KnownStore(_) => return Err(()),
        })
    }
}

fn hear(cluster: &Cluster, said: wire::talk_answer::Said) -> Option<wire::Answered> {
    match said {
        wire::talk_answer::Said::Asked(asked) => Some(answer(cluster, asked)),
        wire::talk_answer::Said::Told(wire::Told {
            told: Some(wire::told::Told::Failed(failed)),
        }) => {
            match failed.order.map(Order::try_from) {
                Some(Ok(order)) => cluster.failed(order, failed.why),
                _ => tracing::error!(
                    why = failed.why,
                    "the storage server says an unreadable order failed"
                ),
            }
            None
        }
        wire::talk_answer::Said::Told(told) => {
            match told.told {
                Some(wire::told::Told::Warm(warm)) => {
                    tracing::info!(volume = warm.volume, "told warm");
                    cluster.here(|here| here.served.insert(warm.volume.into(), Served::Warm));
                }
                Some(wire::told::Told::Dropped(dropped)) => {
                    tracing::info!(volume = dropped.volume, "told dropped");
                    cluster.here(|here| here.served.insert(dropped.volume.into(), Served::Dropped));
                }
                Some(wire::told::Told::Local(local)) => {
                    tracing::debug!(layers = local.layers.len(), "told the layers kept locally");
                }
                Some(wire::told::Told::Fetched(fetched)) => {
                    tracing::info!(
                        point = fetched.point,
                        bytes = fetched.state.len(),
                        "told fetched"
                    );
                    cluster.here(|here| {
                        here.states
                            .insert(fetched.point.into(), Saved(fetched.state))
                    });
                }
                told => match told.and_then(change) {
                    Some(change) => cluster.told(&change),
                    None => tracing::warn!("the storage server told something unreadable"),
                },
            }
            None
        }
    }
}

fn layer(layer: Option<wire::AnyLayer>) -> Option<AnyLayer> {
    match layer?.kind? {
        wire::any_layer::Kind::Disk(name) => Some(AnyLayer::Disk(name.into())),
        wire::any_layer::Kind::Memory(name) => Some(AnyLayer::Memory(name.into())),
        wire::any_layer::Kind::State(point) => Some(AnyLayer::State(point.into())),
    }
}

fn change(told: wire::told::Told) -> Option<Change> {
    use wire::told::Told as T;
    Some(match told {
        T::Frozen(frozen) => Change::Frozen {
            volume: frozen.volume.into(),
            live: frozen.live.into(),
        },
        T::Pushed(pushed) => Change::Pushed {
            layer: pushed.layer.into(),
            through: pushed.through,
        },
        T::Whole(whole) => Change::Whole(layer(whole.layer)?),
        T::Here(here) => Change::Here(here.layer.into()),
        T::Kept(kept) => Change::Kept(kept.point.into()),
        T::Failed(_)
        | T::Warm(_)
        | T::Dropped(_)
        | T::Fetched(_)
        | T::Local(_)
        | T::GivenBack(_)
        | T::Sizes(_)
        | T::Disk(_)
        | T::Released(_)
        | T::Waiting(_)
        | T::Saving(_)
        | T::Resumed(_)
        | T::Followed(_)
        | T::Behind(_) => return None,
    })
}

pub fn answer(cluster: &Cluster, asked: wire::Asked) -> wire::Answered {
    use wire::answered::To;
    let question = asked.question;
    let to = match asked.ask {
        Some(wire::asked::Ask::Volume(ask)) => {
            let name = VolumeName::from(ask.volume);
            match cluster.read(|record| record.volume(&name)) {
                Ok((volume, segments)) => {
                    tracing::info!(question, volume = %name, layers = volume.chain.len(), segments = segments.len(), "answered a volume");
                    To::Volume(wire::VolumeAnswer {
                        volume: Some(volume),
                        segments,
                    })
                }
                Err(refused) => {
                    tracing::warn!(question, %refused, "asked for a volume");
                    To::Missing(wire::NoSuchVolume { volume: name.0 })
                }
            }
        }
        Some(wire::asked::Ask::Layer(ask)) => {
            let name = MemoryLayerName::from(ask.layer);
            match cluster.read(|record| record.memory_layer(&name)) {
                Ok(segments) => {
                    tracing::info!(question, layer = %name, segments = segments.len(), "answered a layer of memory");
                    To::Layer(wire::LayerAnswer {
                        layer: name.0,
                        segments,
                    })
                }
                Err(refused) => {
                    tracing::warn!(question, %refused, "asked for a layer of memory");
                    To::MissingLayer(wire::NoSuchLayer { layer: name.0 })
                }
            }
        }
        Some(wire::asked::Ask::State(ask)) => {
            let point = PointId::from(ask.point);
            match cluster.read(|record| record.state_segments(&point)) {
                Ok(segments) => {
                    tracing::info!(question, %point, segments = segments.len(), "answered a point's state");
                    To::State(wire::StateAnswer {
                        point: point.0,
                        segments,
                    })
                }
                Err(refused) => {
                    tracing::warn!(question, %refused, "asked for a point's state");
                    To::MissingPoint(wire::NoSuchPoint { point: point.0 })
                }
            }
        }
        Some(wire::asked::Ask::Room(_)) => To::Room(wire::RoomAnswer {
            free: cluster.read(Record::free_segments),
            kept: 0,
        }),
        Some(wire::asked::Ask::Segment(ask)) => match layer(ask.layer) {
            Some(wanted) => {
                let node = cluster.node.clone();
                match cluster.change(|record| record.grant(&wanted, &node)) {
                    Ok(Ok(placed)) => {
                        tracing::info!(question, layer = %wanted, on = %placed.on, at = placed.at, "granted a segment");
                        To::Segment(wire::SegmentAnswer {
                            segment: Some(segment(
                                &placed,
                                crate::record::wire_layer(&wanted),
                                false,
                            )),
                        })
                    }
                    Ok(Err(refused)) => {
                        tracing::warn!(question, layer = %wanted, %refused, "no segment granted");
                        To::None(wire::PoolFull {})
                    }
                    Err(error) => {
                        tracing::error!(question, "cannot store the record: {error:#}");
                        To::None(wire::PoolFull {})
                    }
                }
            }
            None => {
                tracing::warn!(question, "asked for a segment of no layer");
                To::None(wire::PoolFull {})
            }
        },
        None => {
            tracing::warn!(question, "asked nothing");
            To::None(wire::PoolFull {})
        }
    };
    wire::Answered {
        question,
        to: Some(to),
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::sync::{Mutex, mpsc};
    use tokio_stream::wrappers::ReceiverStream;
    use tonic::{Request, Response, Status, Streaming};
    use virtax_storage::storage_link_server::{StorageLink, StorageLinkServer};

    use super::*;
    use crate::record::{Record, Stretch};

    type Said = mpsc::Sender<Result<wire::TalkAnswer, Status>>;

    struct Fake {
        talks: mpsc::Sender<(Streaming<wire::TalkRequest>, Said)>,
    }

    #[tonic::async_trait]
    impl StorageLink for Fake {
        async fn talk(
            &self,
            request: Request<Streaming<wire::TalkRequest>>,
        ) -> Result<Response<tonic::codegen::BoxStream<wire::TalkAnswer>>, Status> {
            let (saying, said) = mpsc::channel(16);
            self.talks
                .send((request.into_inner(), saying))
                .await
                .map_err(|_| Status::internal("the test is gone"))?;
            Ok(Response::new(Box::pin(ReceiverStream::new(said))))
        }
    }

    fn asked(question: u64, ask: wire::asked::Ask) -> wire::TalkAnswer {
        wire::TalkAnswer {
            said: Some(wire::talk_answer::Said::Asked(wire::Asked {
                question,
                ask: Some(ask),
            })),
        }
    }

    fn told(told: wire::told::Told) -> wire::TalkAnswer {
        wire::TalkAnswer {
            said: Some(wire::talk_answer::Said::Told(wire::Told {
                told: Some(told),
            })),
        }
    }

    async fn heard(from: &Mutex<Streaming<wire::TalkRequest>>) -> wire::talk_request::FromWorker {
        tokio::time::timeout(Duration::from_secs(5), from.lock().await.message())
            .await
            .expect("the worker speaks")
            .expect("the conversation holds")
            .expect("the conversation goes on")
            .from_worker
            .expect("the worker says something")
    }

    #[tokio::test]
    async fn the_worker_answers_from_the_record_and_hears_what_it_is_told() {
        let directory = tempfile::tempdir().unwrap();
        let at = directory.path().join("link.sock");
        let (talks, mut talking) = mpsc::channel(1);
        let stop = tokio_util::sync::CancellationToken::new();
        let stop_serving = stop.clone();
        let serving_at = at.clone();
        let serving = tokio::spawn(async move {
            virtax_program::serve_unix(
                tonic::transport::Server::builder()
                    .add_service(StorageLinkServer::new(Fake { talks })),
                &serving_at,
                stop_serving,
            )
            .await
        });
        let mut record = Record::new(
            64 << 20,
            vec![Stretch {
                on: "storage-1".into(),
                from: 0,
                to: 1 << 30,
            }],
        );
        record.add_frozen("base".into()).unwrap();
        let live = record
            .add_volume("root".into(), 256 << 20, &["base".into()])
            .unwrap();
        let cluster = Arc::new(
            Cluster::new(
                "worker-1".into(),
                directory.path().join("record.json"),
                record,
            )
            .unwrap(),
        );
        let link = Link::open(at.clone(), cluster.clone());
        let (from_worker, saying) = talking.recv().await.unwrap();
        let from_worker = Mutex::new(from_worker);

        saying
            .send(Ok(asked(
                7,
                wire::asked::Ask::Volume(wire::AskVolume {
                    volume: "root".into(),
                }),
            )))
            .await
            .unwrap();
        let wire::talk_request::FromWorker::Answered(answered) = heard(&from_worker).await else {
            panic!("expected an answer");
        };
        assert_eq!(answered.question, 7);
        let Some(wire::answered::To::Volume(volume)) = answered.to else {
            panic!("expected the volume, got {answered:?}");
        };
        let volume = volume.volume.unwrap();
        assert_eq!(volume.size, 256 << 20);
        assert_eq!(volume.chain.len(), 2);

        saying
            .send(Ok(asked(
                8,
                wire::asked::Ask::Segment(wire::AskSegment {
                    layer: Some(crate::record::wire_layer(&AnyLayer::Disk(live.clone()))),
                    lend: 0,
                    returns: 0,
                }),
            )))
            .await
            .unwrap();
        let wire::talk_request::FromWorker::Answered(answered) = heard(&from_worker).await else {
            panic!("expected an answer");
        };
        assert_eq!(answered.question, 8);
        assert!(matches!(
            answered.to,
            Some(wire::answered::To::Segment(wire::SegmentAnswer { segment: Some(ref segment) })) if segment.on == "storage-1" && segment.at == 0
        ));

        saying
            .send(Ok(asked(
                9,
                wire::asked::Ask::Layer(wire::AskLayer {
                    layer: "own-1".into(),
                    ..Default::default()
                }),
            )))
            .await
            .unwrap();
        let wire::talk_request::FromWorker::Answered(answered) = heard(&from_worker).await else {
            panic!("expected an answer");
        };
        assert!(matches!(
            answered.to,
            Some(wire::answered::To::MissingLayer(wire::NoSuchLayer { ref layer })) if layer == "own-1"
        ));

        let next = LayerName::from("root.next");
        link.order(Order::Freeze {
            volume: "root".into(),
            live: next.clone(),
        });
        let wire::talk_request::FromWorker::Ordered(ordered) = heard(&from_worker).await else {
            panic!("expected an order");
        };
        assert!(matches!(
            ordered.order,
            Some(wire::ordered::Order::Freeze(wire::OrderFreeze { ref volume, ref live })) if volume == "root" && *live == next.0
        ));
        saying
            .send(Ok(told(wire::told::Told::Pushed(wire::TellPushed {
                layer: live.0.clone(),
                through: 4096,
                end: 4096,
            }))))
            .await
            .unwrap();
        saying
            .send(Ok(told(wire::told::Told::Frozen(wire::TellFrozen {
                volume: "root".into(),
                live: next.0.clone(),
            }))))
            .await
            .unwrap();
        cluster
            .until(
                Duration::from_secs(5),
                "frozen",
                |_| false,
                |record| {
                    (record.volumes[&VolumeName::from("root")].live.as_ref() == Some(&next))
                        .then_some(())
                },
            )
            .await
            .unwrap();
        cluster.read(|record| {
            assert_eq!(
                record.layers[&live].is,
                crate::record::LayerIs::Frozen { whole: false }
            );
            assert_eq!(
                record.volumes[&VolumeName::from("root")].frozen,
                vec![LayerName::from("base"), live.clone()]
            );
        });
        saying
            .send(Ok(asked(
                10,
                wire::asked::Ask::State(wire::AskState {
                    point: "p1".into(),
                    ..Default::default()
                }),
            )))
            .await
            .unwrap();
        let wire::talk_request::FromWorker::Answered(answered) = heard(&from_worker).await else {
            panic!("expected an answer");
        };
        assert!(matches!(
            answered.to,
            Some(wire::answered::To::MissingPoint(wire::NoSuchPoint { ref point })) if point == "p1"
        ));
        for said in [
            wire::told::Told::Warm(wire::TellWarm {
                volume: "root".into(),
                ..Default::default()
            }),
            wire::told::Told::Fetched(wire::TellFetched {
                point: "p1".into(),
                state: vec![1, 2, 3],
                seen: None,
            }),
            wire::told::Told::Dropped(wire::TellDropped {
                volume: "other".into(),
            }),
        ] {
            saying.send(Ok(told(said))).await.unwrap();
        }
        cluster
            .until_here(
                Duration::from_secs(5),
                "warm, fetched and dropped",
                |_| false,
                |here| {
                    (here.served.get(&VolumeName::from("root")) == Some(&Served::Warm)
                        && here.served.get(&VolumeName::from("other")) == Some(&Served::Dropped)
                        && here.states.get(&PointId::from("p1")) == Some(&Saved(vec![1, 2, 3])))
                    .then_some(())
                },
            )
            .await
            .unwrap();
        link.order(Order::Drop("root".into()));
        let wire::talk_request::FromWorker::Ordered(ordered) = heard(&from_worker).await else {
            panic!("expected an order");
        };
        assert!(matches!(
            ordered.order,
            Some(wire::ordered::Order::Drop(wire::OrderDrop { ref volume, .. })) if volume == "root"
        ));
        let stored = Record::load(&directory.path().join("record.json")).unwrap();
        assert_eq!(stored.layers[&live].segments.len(), 1);

        stop.cancel();
        drop(saying);
        let _ = serving.await;
    }
}
