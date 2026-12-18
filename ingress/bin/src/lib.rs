pub mod addresses;
pub mod cluster;
pub mod configuration;
pub mod dns;
pub mod gateway;
mod metered;
pub mod proxy;
pub mod public;
pub mod report;
pub mod single_node;
pub mod state;

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use tonic::transport::Server;
use tower::Layer;
use virtax_cluster::proof::NodeProof;
use virtax_cluster::{Cluster, Ingress, Learner, Node, ports};
use virtax_program::telemetry::grpc::{GrpcServerLayer, GrpcTrust, metrics_only};

use crate::configuration::Configuration;
use crate::state::Source;

pub struct Flags {
    pub config: PathBuf,
    pub state: Option<PathBuf>,
    pub fake_init: Option<PathBuf>,
    pub edge: Vec<String>,
    /// Where the packet programs pin their maps and links.
    pub pins: PathBuf,
    /// A single node's pins, whose set of ports this node keeps.
    pub single_node_pins: Option<PathBuf>,
}

pub async fn run(flags: Flags) -> anyhow::Result<()> {
    let Configuration {
        cluster: virtax_cluster::Configuration { common, own },
        ingress,
        ranges,
    } = Configuration::load(&flags.config)?;
    let this = own.at.to_string();
    let node = Node::Learner(Learner::Ingress(Ingress {
        name: own.name.clone(),
        at: own.at,
    }));
    let controls = common.controls.clone();
    let proof = NodeProof::new(common.node_key.as_ref());
    let kek = common.kek.clone();
    let addresses = common.addresses.clone();
    let answered_from: Vec<String> = common
        .answered_from_worker()
        .map(|block| block.as_str().to_owned())
        .collect();
    let largest_segments: Vec<(String, u16)> = common
        .largest_segments()
        .map(|(block, bytes)| (block.as_str().to_owned(), bytes))
        .collect();

    let stop = virtax_program::stop_on_signals()?;
    let (cluster, learned) = match flags.state {
        Some(path) => (
            Cluster::new(node, common)?,
            state::learn(Source::File(path), stop.clone())?,
        ),
        None => {
            let cluster = Cluster::start(node, common, &own.keep.join("ingress")).await?;
            let learned =
                cluster::learn(Arc::clone(cluster.repository()), kek, ranges, stop.clone());
            (cluster, learned)
        }
    };
    let cards = flags
        .edge
        .iter()
        .map(|card| card.parse())
        .collect::<Result<Vec<_>, _>>()?;
    let _carried = match cards.is_empty() {
        false => Some(public::serve(
            public::settings(
                &this,
                addresses.as_str(),
                cards,
                flags.pins.clone(),
                &answered_from,
                &largest_segments,
            )?,
            own.name.clone(),
            ingress.dns.as_ref().map(|dns| dns.address),
            flags.single_node_pins.clone(),
            learned.clone(),
            stop.clone(),
        )?),
        true => None,
    };
    let inside = match flags.fake_init {
        Some(root) => {
            let fake = gateway::Backend::fake(root);
            if let gateway::Backend::Fake(fake) = &fake {
                fake.following(learned.clone());
            }
            fake
        }
        None => gateway::Backend::Reach(learned.clone(), proof.clone()),
    };
    tokio::spawn(gateway::serve(
        own.name.clone(),
        learned.clone(),
        inside,
        stop.clone(),
    ));
    if let Some(listener) = ingress.dns.clone() {
        tokio::spawn(dns::serve(listener, learned.clone(), stop.clone()));
    }
    tokio::spawn(proxy::serve(
        own.name.clone(),
        learned,
        proxy::Controls::new(cluster.controls().to_vec(), cluster.leading()),
        proxy::Wakes::new(Arc::new(proxy::Asking::new(
            own.name.clone(),
            &controls,
            proof.clone(),
            cluster.leading(),
        ))),
        stop.clone(),
    ));
    let repository = Arc::clone(cluster.repository());
    tokio::spawn(report::report(
        own.name.clone(),
        ingress,
        controls,
        proof,
        move || repository.said_held(),
        report::EVERY,
        stop.clone(),
    ));

    let replica_layer = GrpcServerLayer::new(
        GrpcTrust::Excluded,
        virtax_cluster::proto::METHODS,
        metrics_only,
    );
    let served = virtax_program::serve_tcp(
        Server::builder().add_service(replica_layer.layer(cluster.replica())),
        SocketAddr::new(own.listen, ports::REPLICA),
        stop,
    )
    .await;
    cluster.stop().await;
    served?;
    Ok(())
}
