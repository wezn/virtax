use std::path::PathBuf;

use clap::{Parser, Subcommand};
use virtax_fabric::service::proto::{
    self, ConnectRequest, DisconnectRequest, HoldRequest, KnowRequest, ReleaseRequest, SeenRequest,
    speaker_client::SpeakerClient,
};

#[derive(Parser)]
struct Flags {
    #[arg(long, default_value = virtax_fabric::run::SOCKET)]
    at: PathBuf,
    #[command(subcommand)]
    ask: Ask,
}

#[derive(clap::Args)]
struct Network {
    network: String,
    #[arg(long)]
    vni: u32,
    #[arg(long)]
    import: Vec<String>,
    #[arg(long)]
    export: Vec<String>,
    #[arg(long)]
    range: String,
    #[arg(long)]
    net: Vec<String>,
}

#[derive(Subcommand)]
enum Ask {
    Know { networks: Vec<String> },
    Connect(Network),
    Disconnect { network: String },
    Hold { network: String, address: String },
    Release { network: String, address: String },
    Seen,
}

fn connected(network: Network) -> proto::Connected {
    proto::Connected {
        network: network.network,
        evpn: Some(proto::Evpn {
            vni: network.vni,
            import: network.import,
            export: network.export,
        }),
        range: network.range,
        nets: network.net,
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let flags = Flags::parse();
    let mut speaker = SpeakerClient::new(virtax_program::unix_channel(flags.at));
    match flags.ask {
        Ask::Know { networks } => {
            let connected = networks
                .iter()
                .map(|text| {
                    let words: Vec<&str> = text.split(',').collect();
                    let [network, vni, target, range, nets @ ..] = words.as_slice() else {
                        anyhow::bail!("a network is NETWORK,VNI,TARGET,RANGE[,NET...]: {text}");
                    };
                    Ok(proto::Connected {
                        network: (*network).to_owned(),
                        evpn: Some(proto::Evpn {
                            vni: vni.parse()?,
                            import: vec![(*target).to_owned()],
                            export: vec![(*target).to_owned()],
                        }),
                        range: (*range).to_owned(),
                        nets: nets.iter().map(|net| (*net).to_owned()).collect(),
                    })
                })
                .collect::<anyhow::Result<_>>()?;
            println!(
                "{:?}",
                speaker.know(KnowRequest { connected }).await?.into_inner()
            );
        }
        Ask::Connect(network) => {
            let one = connected(network);
            let request = ConnectRequest {
                network: one.network,
                evpn: one.evpn,
                range: one.range,
                nets: one.nets,
            };
            println!("{:?}", speaker.connect(request).await?.into_inner());
        }
        Ask::Disconnect { network } => {
            println!(
                "{:?}",
                speaker
                    .disconnect(DisconnectRequest { network })
                    .await?
                    .into_inner()
            );
        }
        Ask::Hold { network, address } => {
            println!(
                "{:?}",
                speaker
                    .hold(HoldRequest { network, address })
                    .await?
                    .into_inner()
            );
        }
        Ask::Release { network, address } => {
            println!(
                "{:?}",
                speaker
                    .release(ReleaseRequest { network, address })
                    .await?
                    .into_inner()
            );
        }
        Ask::Seen => println!("{:?}", speaker.seen(SeenRequest {}).await?.into_inner()),
    }
    Ok(())
}
