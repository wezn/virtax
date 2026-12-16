use std::fmt;
use std::future::poll_fn;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll};
use std::time::Duration;

use tokio::sync::watch;
use tokio::task::AbortHandle;
use tonic::Status;
use tonic::body::Body;
use tonic::codegen::http::{Request, Response, Uri};
use tonic::codegen::{BoxFuture, Service, StdError};
use tonic::transport::{Channel, Endpoint};

use crate::Control;
use crate::OutsideApi;
use crate::api;
use crate::api::cluster::cluster_client::ClusterClient;
use crate::api::cluster::{LeadershipAnswer, LeadershipRequest};
use crate::proof::Carry;
use crate::wait::{self, Waiting, Waits, Words};

pub(crate) const CONNECT_WITHIN: Duration = Duration::from_secs(5);
const FIRST_PAUSE: Duration = Duration::from_millis(250);
/// How long a connection to a leader at an address of its own may take before it is not followed.
const LEADER_WITHIN: Duration = Duration::from_secs(1);
const LONGEST_PAUSE: Duration = Duration::from_secs(30);

#[derive(Clone)]
pub struct Route {
    reaching: Reaching,
    waits: Arc<Waits>,
    words: Arc<Words>,
}

#[derive(Clone)]
enum Reaching {
    Following(Following),
    Outside(OutsideApi, Channel),
    #[cfg(unix)]
    Local(Channel),
}

#[derive(Clone)]
struct Following {
    shared: Arc<Shared>,
    _followers: Arc<Followers>,
}

struct Shared {
    known: Vec<SocketAddr>,
    silent: String,
    state: Mutex<State>,
    way: watch::Sender<Way>,
}

struct State {
    nodes: Vec<(SocketAddr, Node)>,
    leading: Option<Leading>,
}

enum Node {
    Trying,
    Silent,
    Answering(Channel),
}

struct Leading {
    leader: Control,
    at: SocketAddr,
    channel: Channel,
}

#[derive(Clone)]
enum Way {
    Searching,
    Silent,
    Node(Channel),
    Leader(Channel),
}

struct Followers(Vec<AbortHandle>);

impl Route {
    pub(crate) fn follow(known: Vec<SocketAddr>, silent: String, carry: &Carry) -> Self {
        let words = Words {
            unanswered: silent.clone(),
            broken: "the connection to a control node broke before it answered".to_owned(),
            untrusted: silent.clone(),
            misnamed: silent.clone(),
        };
        Self::over(
            Reaching::Following(Following::new(known, silent, carry)),
            words,
        )
    }

    pub(crate) fn outside(api: OutsideApi, channel: Channel) -> Self {
        let host = api.host().to_owned();
        let words = Words {
            unanswered: format!("the API at {host} does not answer"),
            broken: format!("the connection to the API at {host} broke before it answered"),
            untrusted: format!("the API at {host} shows a certificate that is not trusted here"),
            misnamed: format!("the API at {host} shows a certificate for another name"),
        };
        Self::over(Reaching::Outside(api, channel), words)
    }

    #[cfg(unix)]
    pub(crate) fn local(channel: Channel) -> Self {
        let message = String::from("the local worker did not answer");
        Self::over(
            Reaching::Local(channel),
            Words {
                unanswered: message.clone(),
                broken: message.clone(),
                untrusted: message.clone(),
                misnamed: message,
            },
        )
    }

    fn over(reaching: Reaching, words: Words) -> Self {
        Self {
            reaching,
            waits: Arc::default(),
            words: Arc::new(words),
        }
    }

    pub(crate) fn waiting(&self) -> watch::Receiver<Waiting> {
        self.waits.watch()
    }

    pub(crate) fn known(&self) -> &[SocketAddr] {
        match &self.reaching {
            Reaching::Following(following) => &following.shared.known,
            Reaching::Outside(..) => &[],
            #[cfg(unix)]
            Reaching::Local(_) => &[],
        }
    }

    pub(crate) fn leading(&self) -> Option<Control> {
        match &self.reaching {
            Reaching::Following(following) => following.leading(),
            Reaching::Outside(..) => None,
            #[cfg(unix)]
            Reaching::Local(_) => None,
        }
    }
}

impl Following {
    fn new(known: Vec<SocketAddr>, silent: String, carry: &Carry) -> Self {
        let state = State {
            nodes: known.iter().map(|&at| (at, Node::Trying)).collect(),
            leading: None,
        };
        let (way, _) = watch::channel(state.way());
        let shared = Arc::new(Shared {
            known,
            silent,
            state: Mutex::new(state),
            way,
        });
        let followers = shared
            .known
            .iter()
            .map(|&at| tokio::spawn(follow(Arc::clone(&shared), at, carry.clone())).abort_handle())
            .collect();
        Self {
            shared,
            _followers: Arc::new(Followers(followers)),
        }
    }

    fn leading(&self) -> Option<Control> {
        self.shared
            .lock()
            .leading
            .as_ref()
            .map(|leading| leading.leader.clone())
    }
}

impl Service<Request<Body>> for Route {
    type Response = Response<Body>;
    type Error = StdError;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: Request<Body>) -> Self::Future {
        let reaching = self.reaching.clone();
        let waits = Arc::clone(&self.waits);
        let words = Arc::clone(&self.words);
        Box::pin(async move {
            wait::through(&waits, &words, request, |request| reaching.once(request)).await
        })
    }
}

impl Reaching {
    async fn once(&self, request: Request<Body>) -> Result<Response<Body>, StdError> {
        let mut channel = match self {
            Self::Outside(_, channel) => channel.clone(),
            #[cfg(unix)]
            Self::Local(channel) => channel.clone(),
            Self::Following(following) => following
                .shared
                .way
                .subscribe()
                .wait_for(|way| !matches!(way, Way::Searching))
                .await?
                .channel()
                .ok_or_else(|| Status::unavailable(following.shared.silent.clone()))?,
        };
        poll_fn(|cx| channel.poll_ready(cx)).await?;
        Ok(channel.call(request).await?)
    }
}

impl fmt::Debug for Route {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.reaching {
            Reaching::Following(following) => f
                .debug_struct("Route")
                .field("known", &following.shared.known)
                .field("leading", &following.leading())
                .finish(),
            #[cfg(unix)]
            Reaching::Local(_) => f.debug_struct("Route").field("local", &true).finish(),
            Reaching::Outside(api, _) => f.debug_struct("Route").field("outside", api).finish(),
        }
    }
}

impl Shared {
    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn change(&self, change: impl FnOnce(&mut State)) {
        let mut state = self.lock();
        change(&mut state);
        self.way.send_replace(state.way());
    }
}

impl State {
    fn way(&self) -> Way {
        if let Some(leading) = &self.leading {
            return Way::Leader(leading.channel.clone());
        }
        if let Some(channel) = self.nodes.iter().find_map(|(_, node)| node.answering()) {
            return Way::Node(channel);
        }
        if self
            .nodes
            .iter()
            .all(|(_, node)| matches!(node, Node::Silent))
        {
            Way::Silent
        } else {
            Way::Searching
        }
    }

    fn node(&mut self, at: SocketAddr, now: Node) {
        if !matches!(now, Node::Answering(_))
            && self
                .leading
                .as_ref()
                .is_some_and(|leading| leading.at == at)
        {
            self.leading = None;
        }
        if let Some((_, node)) = self.nodes.iter_mut().find(|(known, _)| *known == at) {
            *node = now;
        }
    }

    fn unlead(&mut self, at: SocketAddr) {
        if self
            .leading
            .as_ref()
            .is_some_and(|leading| leading.at == at)
        {
            self.leading = None;
        }
    }

    fn answering(&self, at: SocketAddr) -> Option<Channel> {
        self.nodes
            .iter()
            .find(|(known, _)| *known == at)
            .and_then(|(_, node)| node.answering())
    }

    fn lead(&mut self, leader: Control, at: SocketAddr, channel: Channel) {
        if self
            .leading
            .as_ref()
            .is_some_and(|leading| leading.leader == leader)
        {
            return;
        }
        self.leading = Some(Leading {
            leader,
            at,
            channel,
        });
    }
}

impl Node {
    fn answering(&self) -> Option<Channel> {
        match self {
            Self::Answering(channel) => Some(channel.clone()),
            Self::Trying | Self::Silent => None,
        }
    }
}

impl Way {
    fn channel(&self) -> Option<Channel> {
        match self {
            Self::Node(channel) | Self::Leader(channel) => Some(channel.clone()),
            Self::Searching | Self::Silent => None,
        }
    }
}

impl Drop for Followers {
    fn drop(&mut self) {
        self.0.iter().for_each(AbortHandle::abort);
    }
}

fn endpoint(at: SocketAddr) -> Endpoint {
    let uri = Uri::builder()
        .scheme("http")
        .authority(at.to_string())
        .path_and_query("/")
        .build()
        .expect("a socket address is an authority");
    wide(Endpoint::from(uri))
}

pub(crate) fn wide(endpoint: Endpoint) -> Endpoint {
    endpoint
        .initial_stream_window_size(Some(8 << 20))
        .initial_connection_window_size(Some(16 << 20))
}

async fn follow(shared: Arc<Shared>, at: SocketAddr, carry: Carry) {
    let endpoint = endpoint(at).connect_timeout(CONNECT_WITHIN);
    let mut pause = FIRST_PAUSE;
    loop {
        match endpoint.connect().await {
            Ok(channel) => {
                shared.change(|state| state.node(at, Node::Answering(channel.clone())));
                listen(&shared, channel, carry.clone(), &mut pause).await;
                shared.change(|state| state.unlead(at));
            }
            Err(error) => {
                tracing::debug!(%at, %error, "control node does not answer");
                shared.change(|state| state.node(at, Node::Silent));
            }
        }
        tokio::time::sleep(pause).await;
        pause = (pause * 2).min(LONGEST_PAUSE);
    }
}

async fn listen(shared: &Shared, channel: Channel, carry: Carry, pause: &mut Duration) {
    let mut cluster = ClusterClient::with_interceptor(channel, carry);
    let mut leaders = match cluster.leadership(LeadershipRequest {}).await {
        Ok(leaders) => leaders.into_inner(),
        Err(status) => {
            tracing::debug!(%status, "control node does not tell its leader");
            return;
        }
    };
    loop {
        match leaders.message().await {
            Ok(Some(LeadershipAnswer {
                leader: Some(leader),
            })) => {
                *pause = FIRST_PAUSE;
                lead(shared, leader).await;
            }
            Ok(Some(LeadershipAnswer { leader: None })) => {
                tracing::debug!("control node told of a leader without naming it");
            }
            Ok(None) => return,
            Err(status) => {
                tracing::debug!(%status, "control node stopped telling its leader");
                return;
            }
        }
    }
}

// A port forward might announce a private address that belongs to an
// unrelated machine outside the tunnel. Keep loopback-only clients local.
fn can_follow(known: &[SocketAddr], leader: SocketAddr) -> bool {
    leader.ip().is_loopback() || known.iter().any(|node| !node.ip().is_loopback())
}

/// Follows the leader a control node told of. A leader that is one of the nodes already reached is followed over
/// that connection; one at another address only once a connection to it has been made: from behind a tunnel or a
/// proxy the leader's own address may not be reachable, and calls then keep going through the node that answered.
async fn lead(shared: &Shared, leader: Control) {
    let at = match tokio::net::lookup_host((leader.at.as_str(), api::PORT))
        .await
        .map(|mut found| found.next())
    {
        Ok(Some(at)) => at,
        Ok(None) => return tracing::debug!(at = %leader.at, "the leader has no address"),
        Err(error) => {
            return tracing::debug!(at = %leader.at, %error, "the leader cannot be looked up");
        }
    };
    if !can_follow(&shared.known, at) {
        return tracing::debug!(%at, "keeping the loopback connection to the API");
    }
    let reached = shared.lock().answering(at);
    let channel = match reached {
        Some(channel) => channel,
        None => match endpoint(at).connect_timeout(LEADER_WITHIN).connect().await {
            Ok(channel) => channel,
            Err(error) => {
                return tracing::debug!(%at, %error, "the leader cannot be reached; calls go through the node that told of it");
            }
        },
    };
    shared.change(|state| state.lead(leader, at, channel));
}

#[cfg(test)]
mod tests {
    use super::can_follow;

    #[test]
    fn a_loopback_only_connection_stays_on_loopback() {
        let local = "127.0.0.1:7400".parse().expect("IPv4");
        let other = "127.0.0.2:7400".parse().expect("IPv4");
        let local6 = "[::1]:7400".parse().expect("IPv6");
        let private = "10.79.0.10:7400".parse().expect("IPv4");
        assert!(!can_follow(&[local, local6], private));
        assert!(can_follow(&[local], other));
        assert!(can_follow(&[other], local6));
        assert!(can_follow(&[local, private], private));
    }
}
