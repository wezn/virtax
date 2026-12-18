use std::net::IpAddr;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::addresses::{AddressBlock, NotABlock};
use crate::state::{DnsName, NotAName, RangeConfig, RangeName, RangeUse, Span};

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct IngressConfig {
    pub addresses: Vec<AddressBlock>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dns: Option<DnsListener>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct DnsListener {
    pub address: IpAddr,
    pub name: DnsName,
}

#[derive(Debug, Clone)]
pub struct Configuration {
    pub cluster: virtax_cluster::Configuration,
    pub ranges: Vec<RangeConfig>,
    pub ingress: IngressConfig,
}

#[derive(Debug, thiserror::Error)]
pub enum Unusable {
    #[error("cannot read {}", path.display())]
    Read {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("cannot parse {}", path.display())]
    Parse {
        path: PathBuf,
        #[source]
        source: toml::de::Error,
    },
    #[error("{address} is in none of the ranges of the common configuration")]
    InNoRange { address: AddressBlock },
    #[error(transparent)]
    NotABlock(#[from] NotABlock),
    #[error("not an address: {0}")]
    NotAnAddress(String),
    #[error(transparent)]
    NotAName(#[from] NotAName),
    #[error(transparent)]
    OnlyMissing(#[from] virtax_cluster::configuration::OnlyMissing),
    #[error(
        "the configuration gives an endpoint in a fabric under [own.evpn], which only a worker's configuration has"
    )]
    OnlyAWorker,
}

impl Configuration {
    pub fn load(path: &Path) -> Result<Self, Unusable> {
        let text = std::fs::read_to_string(path).map_err(|source| Unusable::Read {
            path: path.to_owned(),
            source,
        })?;
        Self::parse(&text).map_err(|source| Unusable::Parse {
            path: path.to_owned(),
            source,
        })?
    }

    fn parse(text: &str) -> Result<Result<Self, Unusable>, toml::de::Error> {
        let cluster: virtax_cluster::Configuration = toml::from_str(text)?;
        Ok(Self::read(cluster).and_then(Self::checked))
    }

    fn read(cluster: virtax_cluster::Configuration) -> Result<Self, Unusable> {
        if cluster.gives_an_endpoint() {
            return Err(Unusable::OnlyAWorker);
        }
        let ranges = cluster
            .common
            .ranges
            .iter()
            .map(|range| {
                Ok(RangeConfig {
                    name: RangeName::from(range.name.as_str()),
                    range_use: match range.r#use {
                        virtax_cluster::configuration::RangeUse::Ports => RangeUse::Ports,
                        virtax_cluster::configuration::RangeUse::Hosts => RangeUse::Hosts,
                    },
                    blocks: blocks(range.blocks.iter().map(|block| block.as_str()))?,
                    only: range
                        .only
                        .iter()
                        .flatten()
                        .map(|ports| Span {
                            from: ports.first(),
                            to: ports.last(),
                        })
                        .collect(),
                })
            })
            .collect::<Result<_, Unusable>>()?;
        let own = cluster.own.ingress();
        let ingress = IngressConfig {
            addresses: blocks(own.addresses.iter().map(|block| block.as_str()))?,
            dns: own
                .dns
                .map(|dns| {
                    Ok::<_, Unusable>(DnsListener {
                        address: dns
                            .address
                            .as_str()
                            .parse()
                            .map_err(|_| Unusable::NotAnAddress(dns.address.to_string()))?,
                        name: dns.name.as_str().parse()?,
                    })
                })
                .transpose()?,
        };
        Ok(Self {
            cluster,
            ranges,
            ingress,
        })
    }

    fn checked(self) -> Result<Self, Unusable> {
        self.cluster.check()?;
        if let Some(address) = self.ingress.addresses.iter().find(|address| {
            !self
                .ranges
                .iter()
                .flat_map(|range| &range.blocks)
                .any(|block| address.within(block))
        }) {
            return Err(Unusable::InNoRange { address: *address });
        }
        Ok(self)
    }

    pub fn holds(&self, address: IpAddr) -> bool {
        self.ingress
            .addresses
            .iter()
            .any(|block| block.contains(address))
    }
}

fn blocks<'a>(written: impl Iterator<Item = &'a str>) -> Result<Vec<AddressBlock>, NotABlock> {
    written.map(str::parse).collect()
}

#[cfg(test)]
mod only_tests;

#[cfg(test)]
mod tests {
    use super::*;

    const RANGES: &str = r#"
        [common]
        controls = [{ name = "ctl-0", at = "10.0.0.1" }]
        kek = "kek"
        node_key = "node key"
        ranges = [
            { name = "web", use = "hosts", blocks = ["198.51.100.0/30"] },
            { name = "ports", use = "ports", blocks = ["198.51.100.4/30"] },
        ]
    "#;

    fn parse(own: &str) -> Result<Configuration, Unusable> {
        Configuration::parse(&format!("{RANGES}\n[own]\n{own}")).unwrap()
    }

    #[test]
    fn reads_what_an_ingress_node_adds_beside_what_every_node_has() {
        let configuration = parse(
            r#"
            name = "ingress-0"
            at = "10.0.0.5"
            addresses = ["198.51.100.0/30", "198.51.100.4"]
            dns = { address = "198.51.100.1", name = "ns1.example.com" }
            "#,
        )
        .unwrap();
        assert_eq!(configuration.cluster.own.name.as_str(), "ingress-0");
        assert_eq!(configuration.ranges.len(), 2);
        assert_eq!(configuration.ingress.addresses.len(), 2);
        assert!(configuration.holds("198.51.100.4".parse().unwrap()));
        assert!(!configuration.holds("198.51.100.5".parse().unwrap()));
    }

    #[test]
    fn does_not_start_with_an_address_in_no_range() {
        let refused = parse(
            r#"
            name = "ingress-0"
            at = "10.0.0.5"
            addresses = ["198.51.100.0/29"]
            "#,
        );
        assert!(matches!(refused, Err(Unusable::InNoRange { .. })));
    }

    #[test]
    fn refuses_an_endpoint_in_a_fabric_which_only_a_worker_has() {
        let refused = parse(
            r#"
            name = "ingress-0"
            at = "10.0.0.5"
            addresses = ["198.51.100.0/30"]
            [own.evpn]
            as = 65000
            endpoint = "192.0.2.21"
            links = ["ens6f0np0"]
            "#,
        );
        assert!(matches!(refused, Err(Unusable::OnlyAWorker)));
    }

    #[test]
    fn refuses_fields_it_does_not_know() {
        let refused = Configuration::parse(&format!(
            "{RANGES}\n[own]\nname = \"i\"\nat = \"10.0.0.5\"\naddresses = []\nlistens = 1"
        ));
        assert!(refused.is_err());
    }

    #[test]
    fn a_ports_range_brings_the_spans_it_gives_out() {
        let configuration = Configuration::parse(
            r#"
            [common]
            controls = [{ name = "ctl-0", at = "10.0.0.1" }]
            kek = "kek"
            node_key = "node key"
            ranges = [
                { name = "web", use = "hosts", blocks = ["203.0.113.7/32"] },
                { name = "public", use = "ports", blocks = ["203.0.113.7/32"], only = [{ from = 20000, to = 29999 }, { from = 61000, to = 65535 }] },
            ]

            [own]
            name = "ingress-0"
            at = "10.0.0.5"
            addresses = ["203.0.113.7"]
            dns = { address = "203.0.113.7", name = "ns1.example.com" }
            "#,
        )
        .unwrap()
        .unwrap();
        let public = configuration
            .ranges
            .iter()
            .find(|range| range.name.as_str() == "public")
            .unwrap();
        assert_eq!(
            public.only,
            [
                Span {
                    from: 20000,
                    to: 29999
                },
                Span {
                    from: 61000,
                    to: 65535
                }
            ]
        );
    }
}
