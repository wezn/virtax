mod name;
mod proof;
mod route;
pub mod shape;
mod wait;

use std::io;
use std::net::SocketAddr;

use tonic::service::interceptor::InterceptedService;
use tonic::transport::{Certificate, ClientTlsConfig, Endpoint};

pub use name::{Api, ApiName, InvalidApi, InvalidApiName, InvalidOutsideApi, OutsideApi};
pub use proof::{Carry, InvalidProof, Proof};
pub use route::Route;
pub use virtax_cluster_proto::Control;
pub use virtax_control_api as api;
pub use wait::{LEADER_WAIT, Waiting};

pub type Link = InterceptedService<Route, Carry>;

pub const OUTSIDE_PORT: u16 = 443;

#[derive(Debug, thiserror::Error)]
pub enum Unreachable {
    #[error("{api} cannot be looked up in DNS")]
    Lookup {
        api: Api,
        #[source]
        source: io::Error,
    },
    #[error("{api} has no addresses in DNS")]
    NoAddresses { api: Api },
    #[error("TLS to {api} cannot be set up")]
    Tls {
        api: Api,
        #[source]
        source: tonic::transport::Error,
    },
}

macro_rules! services {
    ($($service:ident: $module:ident::$client_module:ident::$client:ident),+ $(,)?) => {
        #[derive(Clone, Debug)]
        pub struct Services {
            $(pub $service: api::$module::$client_module::$client<Link>,)+
            route: Route,
        }

        impl Services {
            fn over(route: Route, carry: Carry) -> Self {
                let link = InterceptedService::new(route.clone(), carry);
                Self {
                    $($service: api::$module::$client_module::$client::new(link.clone()),)+
                    route,
                }
            }
        }
    };
}

services! {
    cluster: cluster::cluster_client::ClusterClient,
    network: network::network_client::NetworkClient,
    disk: disk::disk_client::DiskClient,
    machine: machine::machine_client::MachineClient,
    point: point::point_client::PointClient,
    range: range::range_client::RangeClient,
    port: port::port_client::PortClient,
    host: host::host_client::HostClient,
    zone: zone::zone_client::ZoneClient,
    issuer: issuer::issuer_client::IssuerClient,
    certificate: certificate::certificate_client::CertificateClient,
    secret: secret::secret_client::SecretClient,
    access: access::access_client::AccessClient,
    registry: registry::registry_credential_client::RegistryCredentialClient,
    inside: inside::inside_client::InsideClient,
    fs: fs::fs_client::FsClient,
    gateway: gateway::gateway_client::GatewayClient,
    host_service: host_service::host_service_client::HostServiceClient,
    guest_service: guest_service::guest_service_client::GuestServiceClient,
    license: license::license_client::LicenseClient,
    usage_reports: usage_reports::usage_reports_client::UsageReportsClient,
}

impl Services {
    pub fn known(&self) -> &[SocketAddr] {
        self.route.known()
    }

    pub fn leading(&self) -> Option<Control> {
        self.route.leading()
    }

    pub fn route(&self) -> Route {
        self.route.clone()
    }

    pub fn waiting(&self) -> tokio::sync::watch::Receiver<Waiting> {
        self.route.waiting()
    }
}

impl Api {
    pub async fn reach(&self, proof: Option<Proof>) -> Result<Services, Unreachable> {
        match self {
            Self::Own(api) => reach(api, proof).await,
            Self::Outside(api) => reach_outside(api, proof).await,
        }
    }
}

pub async fn reach(api: &ApiName, proof: Option<Proof>) -> Result<Services, Unreachable> {
    let found = tokio::net::lookup_host((api.as_str(), api::PORT))
        .await
        .map_err(|source| Unreachable::Lookup {
            api: Api::Own(api.clone()),
            source,
        })?;
    let mut known = Vec::new();
    for at in found {
        if !known.contains(&at) {
            known.push(at);
        }
    }
    if known.is_empty() {
        return Err(Unreachable::NoAddresses {
            api: Api::Own(api.clone()),
        });
    }
    let silent = match api.as_str().parse::<std::net::IpAddr>() {
        Ok(address) => format!(
            "no control node of the API answers: {address} is the address of one control node, through which no other can be reached; the API's name in DNS answers with every control node"
        ),
        Err(_) => NO_NODE.to_owned(),
    };
    Ok(follow(known, silent, proof))
}

const NO_NODE: &str = "no control node of the API answers";

fn follow(known: Vec<SocketAddr>, silent: String, proof: Option<Proof>) -> Services {
    let carry = Carry::new(proof);
    Services::over(Route::follow(known, silent, &carry), carry)
}

pub async fn reach_outside(
    api: &OutsideApi,
    proof: Option<Proof>,
) -> Result<Services, Unreachable> {
    let tls = ClientTlsConfig::new().with_native_roots();
    reach_outside_on(api, OUTSIDE_PORT, tls, proof).await
}

#[doc(hidden)]
pub async fn reach_outside_trusting(
    api: &OutsideApi,
    port: u16,
    authority: &[u8],
    proof: Option<Proof>,
) -> Result<Services, Unreachable> {
    let tls = ClientTlsConfig::new().ca_certificate(Certificate::from_pem(authority));
    reach_outside_on(api, port, tls, proof).await
}

async fn reach_outside_on(
    api: &OutsideApi,
    port: u16,
    tls: ClientTlsConfig,
    proof: Option<Proof>,
) -> Result<Services, Unreachable> {
    let named = || Api::Outside(api.clone());
    let found = tokio::net::lookup_host((api.host(), port))
        .await
        .map_err(|source| Unreachable::Lookup {
            api: named(),
            source,
        })?
        .next();
    if found.is_none() {
        return Err(Unreachable::NoAddresses { api: named() });
    }
    let uri = if port == OUTSIDE_PORT {
        format!("https://{}", api.host())
    } else {
        format!("https://{}:{port}", api.host())
    };
    let channel = Endpoint::from_shared(uri)
        .and_then(|endpoint| endpoint.tls_config(tls.domain_name(api.host())))
        .map_err(|source| Unreachable::Tls {
            api: named(),
            source,
        })?
        .connect_timeout(route::CONNECT_WITHIN);
    let channel = route::wide(channel).connect_lazy();
    let carry = Carry::new(proof);
    Ok(Services::over(Route::outside(api.clone(), channel), carry))
}

#[doc(hidden)]
pub fn reach_addresses(known: Vec<SocketAddr>, proof: Option<Proof>) -> Services {
    follow(known, NO_NODE.to_owned(), proof)
}

/// Connect to a single-host worker's private Unix socket. Authentication is
/// provided by the operator-only directory, with no cluster credentials.
#[cfg(unix)]
pub async fn reach_local(socket: &std::path::Path) -> io::Result<Services> {
    let path = socket
        .to_str()
        .filter(|_| socket.is_absolute())
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "expected an absolute local socket path",
            )
        })?;
    let endpoint = Endpoint::from_shared(format!("unix://{path}")).map_err(io::Error::other)?;
    let channel = route::wide(endpoint.connect_timeout(route::CONNECT_WITHIN))
        .connect()
        .await
        .map_err(io::Error::other)?;
    Ok(Services::over(Route::local(channel), Carry::new(None)))
}
