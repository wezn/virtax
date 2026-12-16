use std::fmt;
use std::str::FromStr;

use virtax_client::Services;

use crate::Error;

pub use virtax_client::{Api, InvalidApi};

/// An API key's secret, which proves a program to the control API. Its [`Debug`] never shows it.
#[derive(Clone)]
pub struct ApiKey(virtax_client::Proof);

/// A signed-in person's session token, which proves them to the control API. Its [`Debug`] never shows it.
#[derive(Clone)]
pub struct SessionToken(virtax_client::Proof);

/// A secret that is not one or more visible ASCII characters, so it cannot be an API key's secret or a session
/// token.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NotASecret;

impl fmt::Display for NotASecret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(
            "an API key's secret or a session token is one or more visible ASCII characters",
        )
    }
}

impl std::error::Error for NotASecret {}

impl FromStr for ApiKey {
    type Err = NotASecret;

    fn from_str(secret: &str) -> Result<Self, Self::Err> {
        secret.parse().map(Self).map_err(|_| NotASecret)
    }
}

impl FromStr for SessionToken {
    type Err = NotASecret;

    fn from_str(token: &str) -> Result<Self, Self::Err> {
        token.parse().map(Self).map_err(|_| NotASecret)
    }
}

impl fmt::Debug for ApiKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ApiKey(…)")
    }
}

impl fmt::Debug for SessionToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SessionToken(…)")
    }
}

/// What proves the caller to the control API: an API key's secret, or a signed-in person's session token. Every
/// call a [`Client`] makes carries it.
#[derive(Clone, Debug)]
pub enum Proof {
    /// An API key's secret, as a program is given.
    ApiKey(ApiKey),
    /// A signed-in person's session token.
    Session(SessionToken),
}

impl From<ApiKey> for Proof {
    fn from(key: ApiKey) -> Self {
        Self::ApiKey(key)
    }
}

impl From<SessionToken> for Proof {
    fn from(token: SessionToken) -> Self {
        Self::Session(token)
    }
}

impl Proof {
    fn carried(self) -> virtax_client::Proof {
        match self {
            Self::ApiKey(ApiKey(proof)) | Self::Session(SessionToken(proof)) => proof,
        }
    }
}

const API_VARIABLE: &str = "VIRTAX_API";
const KEY_VARIABLE: &str = "VIRTAX_API_KEY";

/// A connection to a cluster's control API. Cloning it is cheap, and every clone shares the one connection.
///
/// ```no_run
/// # async fn example() -> Result<(), Box<dyn std::error::Error>> {
/// use virtax::{Api, ApiKey, Client};
///
/// let api: Api = "https://api.virtax.example".parse()?;
/// let key: ApiKey = std::env::var("VIRTAX_API_KEY")?.parse()?;
/// let client = Client::connect(&api, key).await?;
/// for machine in client.machines().list().await? {
///     println!("{} {} {}", machine.id, machine.name, machine.phase);
/// }
/// # Ok(())
/// # }
/// ```
#[derive(Clone, Debug)]
pub struct Client {
    pub(crate) services: Services,
}

impl Client {
    /// Connects directly to a local worker without consulting cluster credentials.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if the absolute Unix socket path cannot be reached.
    #[cfg(unix)]
    pub async fn local(socket: impl AsRef<std::path::Path>) -> std::io::Result<Self> {
        let services = virtax_client::reach_local(socket.as_ref()).await?;
        Ok(Self { services })
    }

    /// Connects to the control API.
    ///
    /// `api` is the cluster's own API name or one of its control nodes' addresses, such as `api.virtax.example`
    /// or `192.0.2.10`, whose control nodes are followed to the leader; or `https://` and the name the outside
    /// reaches it by, used as one endpoint over TLS.
    ///
    /// # Errors
    ///
    /// [`Error::Transport`] when the API's name is not in DNS or TLS to it cannot be set up. Nothing is sent yet:
    /// a wrong key shows on the first call, as [`Forbidden`](crate::Forbidden).
    pub async fn connect(api: &Api, proof: impl Into<Proof>) -> Result<Self, Error> {
        let services = api.reach(Some(proof.into().carried())).await?;
        Ok(Self { services })
    }

    /// Connects as vx would: to the API `VIRTAX_API` names, proving the caller with the key in `VIRTAX_API_KEY`, each
    /// read only when it is set and not empty. Without a key it connects as [`Client::signing_in`] does. It is
    /// [`Client::builder`] given nothing.
    ///
    /// # Errors
    ///
    /// As [`Connecting`].
    pub async fn from_env() -> Result<Self, Error> {
        Self::builder().await
    }

    /// Connects to the API and with the proof it is given, and reads what it is not given where vx does: the API
    /// from `VIRTAX_API` and the key from `VIRTAX_API_KEY`, each only when it is set and not empty. What is given
    /// wins over the environment. Give either with its method, then `.await` it.
    ///
    /// ```no_run
    /// # async fn example() -> Result<(), Box<dyn std::error::Error>> {
    /// use virtax::{Api, Client};
    ///
    /// let api: Api = "https://api.virtax.example".parse()?;
    /// let client = Client::builder().api(api).await?; // the key from VIRTAX_API_KEY
    /// # Ok(())
    /// # }
    /// ```
    pub fn builder() -> Connecting {
        Connecting::default()
    }

    /// Connects without proving anyone, for signing a person in: the control API answers nothing else from it.
    ///
    /// # Errors
    ///
    /// [`Error::Transport`] when the API's name is not in DNS or TLS to it cannot be set up.
    pub async fn signing_in(api: &Api) -> Result<Self, Error> {
        let services = api.reach(None).await?;
        Ok(Self { services })
    }

    /// Connects to an API reached over TLS whose certificate is signed by this authority, given in PEM, rather
    /// than by one any program trusts.
    ///
    /// # Errors
    ///
    /// [`Error::Transport`] when the API's name is not in DNS or TLS to it cannot be set up.
    #[cfg(feature = "tool")]
    pub async fn trusting(
        api: &virtax_client::OutsideApi,
        port: u16,
        authority: &[u8],
        proof: Option<Proof>,
    ) -> Result<Self, Error> {
        let services =
            virtax_client::reach_outside_trusting(api, port, authority, proof.map(Proof::carried))
                .await?;
        Ok(Self { services })
    }

    /// The connection's raw services, for vx's commands that do not stand on the SDK yet; it goes when they all do.
    #[cfg(feature = "tool")]
    #[doc(hidden)]
    #[must_use]
    pub fn services(&self) -> &Services {
        &self.services
    }

    /// Whether calls are waiting just now, for a new leader or for the API to answer at all: for a tool that tells
    /// a person why it is slow.
    #[cfg(feature = "tool")]
    #[must_use]
    pub fn waiting(&self) -> tokio::sync::watch::Receiver<virtax_client::Waiting> {
        self.services.waiting()
    }
}

/// A connection being asked for: [`Client::builder`]. What it is not given it reads from the environment, as vx
/// does; `.await` it to connect.
///
/// # Errors
///
/// When awaited: [`Invalid::NoApi`](crate::Invalid::NoApi) at once, calling nothing, when it is given no API and
/// `VIRTAX_API` is not set or empty; [`Invalid::NotReadable`](crate::Invalid::NotReadable) when a variable it reads
/// holds what it cannot stand for; and what [`Client::connect`] gives.
#[derive(Clone, Debug, Default)]
#[must_use]
pub struct Connecting {
    api: Option<Api>,
    proof: Option<Proof>,
}

impl Connecting {
    /// This API, in place of `VIRTAX_API`.
    pub fn api(mut self, api: Api) -> Self {
        self.api = Some(api);
        self
    }

    /// This proof, in place of the key in `VIRTAX_API_KEY`.
    pub fn proof(mut self, proof: impl Into<Proof>) -> Self {
        self.proof = Some(proof.into());
        self
    }

    async fn connect(self) -> Result<Client, Error> {
        let read = |variable: &str| {
            std::env::var(variable)
                .ok()
                .filter(|value| !value.is_empty())
        };
        let unreadable = |variable: &str| {
            Error::Invalid(crate::Invalid::NotReadable {
                variable: variable.to_owned(),
            })
        };
        let api = match self.api {
            Some(api) => api,
            None => {
                let Some(api) = read(API_VARIABLE) else {
                    return Err(Error::Invalid(crate::Invalid::NoApi {
                        variable: API_VARIABLE.to_owned(),
                    }));
                };
                api.parse().map_err(|_| unreadable(API_VARIABLE))?
            }
        };
        let proof = match self.proof {
            Some(proof) => Some(proof),
            None => read(KEY_VARIABLE)
                .map(|key| key.parse::<ApiKey>().map(Proof::ApiKey))
                .transpose()
                .map_err(|_| unreadable(KEY_VARIABLE))?,
        };
        match proof {
            Some(proof) => Client::connect(&api, proof).await,
            None => Client::signing_in(&api).await,
        }
    }
}

impl std::future::IntoFuture for Connecting {
    type Output = Result<Client, Error>;
    type IntoFuture = std::pin::Pin<Box<dyn std::future::Future<Output = Self::Output> + Send>>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(self.connect())
    }
}
