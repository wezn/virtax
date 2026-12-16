use std::io;
use std::net::SocketAddr;
use std::path::Path;
use std::time::Duration;

use hyper_util::rt::TokioIo;
use tokio::net::TcpListener;
use tokio_stream::StreamExt as _;
use tokio_stream::wrappers::TcpListenerStream;
use tokio_util::sync::CancellationToken;
use tonic::transport::server::Router;
use tonic::transport::{Channel, Endpoint, Server, Uri};
use virtax_guest_program::{GRACE, within_grace};

pub use virtax_guest_program::{failure, failure_detail, logs, unix_channel};

pub const BUILD: &str = env!("VIRTAX_PROGRAM_BUILD");

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TraceContext {
    pub traceparent: String,
    pub tracestate: Option<String>,
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("cannot listen on {at}")]
    Listen {
        at: String,
        #[source]
        source: io::Error,
    },
    #[error("cannot serve on {at}")]
    Serve {
        at: String,
        #[source]
        source: tonic::transport::Error,
    },
    #[error("cannot wait for signals")]
    Signals(#[source] io::Error),
    #[error("not a valid address: {0}")]
    Address(String),
}

impl From<virtax_guest_program::Error> for Error {
    fn from(error: virtax_guest_program::Error) -> Self {
        match error {
            virtax_guest_program::Error::Listen { at, source } => Self::Listen { at, source },
            virtax_guest_program::Error::Serve { at, source } => Self::Serve { at, source },
            virtax_guest_program::Error::Signals(source) => Self::Signals(source),
        }
    }
}

pub fn stop_on_signals() -> Result<CancellationToken, Error> {
    Ok(virtax_guest_program::stop_on_signals()?)
}

pub async fn serve_tcp(
    router: Router,
    at: SocketAddr,
    stop: CancellationToken,
) -> Result<(), Error> {
    serve_tcp_within(router, at, stop, GRACE).await
}

/// Serves until `stop`, then gives the calls still open `grace` to end
/// before it closes them.
pub async fn serve_tcp_within(
    router: Router,
    at: SocketAddr,
    stop: CancellationToken,
    grace: Duration,
) -> Result<(), Error> {
    let listener = TcpListener::bind(at)
        .await
        .map_err(|source| Error::Listen {
            at: at.to_string(),
            source,
        })?;
    tracing::info!(%at, "listening");
    // Every answer's trailers go out at once: with Nagle's algorithm on, a unary answer's trailers wait for the
    // caller's delayed acknowledgement of its data, some 40 ms on every call.
    let accepted = TcpListenerStream::new(listener).map(|stream| {
        stream.and_then(|stream| {
            stream.set_nodelay(true)?;
            Ok(stream)
        })
    });
    let served = router.serve_with_incoming_shutdown(accepted, stop.clone().cancelled_owned());
    within_grace(served, &stop, grace)
        .await
        .map_err(|source| Error::Serve {
            at: at.to_string(),
            source,
        })
}

/// As [`serve_tcp`], each connection taken given a watched server's socket
/// options: a large receive buffer, prompt acknowledgements and the kernel's
/// keepalive for a caller whose host is gone, nothing that could end or
/// disturb a live connection.
pub async fn serve_tcp_watched(
    router: Router,
    at: SocketAddr,
    stop: CancellationToken,
) -> Result<(), Error> {
    let listener = watched_listener(at).map_err(|source| Error::Listen {
        at: at.to_string(),
        source,
    })?;
    tracing::info!(%at, "listening");
    let accepted = TcpListenerStream::new(listener)
        .map(|stream| stream.inspect(|stream| watch_socket(stream, End::Taken)));
    let served = router.serve_with_incoming_shutdown(accepted, stop.clone().cancelled_owned());
    within_grace(served, &stop, GRACE)
        .await
        .map_err(|source| Error::Serve {
            at: at.to_string(),
            source,
        })
}

pub async fn serve_unix(router: Router, at: &Path, stop: CancellationToken) -> Result<(), Error> {
    Ok(virtax_guest_program::serve_unix(router, at, stop).await?)
}

pub const STREAM_WINDOW: u32 = 8 << 20;
pub const CONNECTION_WINDOW: u32 = 16 << 20;

pub fn server() -> Server {
    Server::builder()
        .initial_stream_window_size(Some(STREAM_WINDOW))
        .initial_connection_window_size(Some(CONNECTION_WINDOW))
}

pub fn wide(endpoint: Endpoint) -> Endpoint {
    endpoint
        .initial_stream_window_size(Some(STREAM_WINDOW))
        .initial_connection_window_size(Some(CONNECTION_WINDOW))
}

pub fn tcp_channel(host: &str, port: u16) -> Result<Channel, Error> {
    let uri = format!("http://{}:{port}", bracketed(host));
    Endpoint::from_shared(uri.clone())
        .map(|endpoint| wide(endpoint).connect_lazy())
        .map_err(|_| Error::Address(uri))
}

/// How often a watched channel pings its connection while calls are open,
/// how long a ping may go unanswered, and how long the connection may leave
/// bytes unacknowledged, before it is closed and its calls fail.
pub const WATCH_PING: Duration = Duration::from_secs(2);
pub const WATCH_PING_ANSWER: Duration = Duration::from_secs(5);
pub const WATCH_UNACKNOWLEDGED: Duration = Duration::from_secs(10);
/// The least retransmission timeout of a watched connection's socket, where
/// the kernel takes one per socket: a segment lost between two hosts a tenth
/// of a millisecond apart is sent again after about this long, not after the
/// kernel's 200 ms floor, which a moving machine held still would wait out.
pub const WATCH_RTO_MIN: Duration = Duration::from_millis(5);

/// How long a watched connection's peer may hold back an acknowledgement,
/// where the kernel takes it per socket: under [`WATCH_RTO_MIN`], so that a
/// lone request is acknowledged before its sender would send it again.
pub const WATCH_DELACK_MAX: Duration = Duration::from_millis(2);
/// The receive buffer of a socket a watched server takes: room for a whole
/// HTTP/2 connection window several times over at the kernel's accounting of
/// 1500-byte segments, so that a burst while the reader is late is queued,
/// not pruned or held back by a window of a few kilobytes. Memory is charged
/// only for what waits in it.
pub const WATCH_RECEIVE_BUFFER: usize = 64 << 20;

/// `TCP_RTO_MIN_US` (Linux 6.15 on): the least retransmission timeout of
/// one socket, in microseconds. The options below are Linux's: on another
/// system (vx and the installer link this crate on macOS) each is `None` and
/// left out, since its number there means something else or nothing.
#[cfg(target_os = "linux")]
const TCP_RTO_MIN_US: Option<libc::c_int> = Some(45);
#[cfg(not(target_os = "linux"))]
const TCP_RTO_MIN_US: Option<libc::c_int> = None;
/// `TCP_DELACK_MAX_US` (Linux 6.15 on): the longest one socket holds back an
/// acknowledgement, in microseconds.
#[cfg(target_os = "linux")]
const TCP_DELACK_MAX_US: Option<libc::c_int> = Some(46);
#[cfg(not(target_os = "linux"))]
const TCP_DELACK_MAX_US: Option<libc::c_int> = None;
/// `TCP_USER_TIMEOUT` (Linux).
#[cfg(target_os = "linux")]
const TCP_USER_TIMEOUT: Option<libc::c_int> = Some(libc::TCP_USER_TIMEOUT);
#[cfg(not(target_os = "linux"))]
const TCP_USER_TIMEOUT: Option<libc::c_int> = None;
/// `TCP_KEEPIDLE` (Linux).
#[cfg(target_os = "linux")]
const TCP_KEEPIDLE: Option<libc::c_int> = Some(libc::TCP_KEEPIDLE);
#[cfg(not(target_os = "linux"))]
const TCP_KEEPIDLE: Option<libc::c_int> = None;
/// `SO_RCVBUFFORCE` (Linux).
#[cfg(target_os = "linux")]
const SO_RCVBUFFORCE: Option<libc::c_int> = Some(libc::SO_RCVBUFFORCE);
#[cfg(not(target_os = "linux"))]
const SO_RCVBUFFORCE: Option<libc::c_int> = None;

/// Sets an integer socket option, answering the kernel's refusal.
fn set_int(
    stream: &impl std::os::fd::AsRawFd,
    level: libc::c_int,
    option: libc::c_int,
    value: libc::c_int,
) -> io::Result<()> {
    // SAFETY: the descriptor is the stream's own open socket, and the value is a c_int that lives through the call.
    let set = unsafe {
        libc::setsockopt(
            stream.as_raw_fd(),
            level,
            option,
            std::ptr::from_ref(&value).cast(),
            libc::socklen_t::try_from(std::mem::size_of::<libc::c_int>()).unwrap_or(4),
        )
    };
    match set {
        0 => Ok(()),
        _ => Err(io::Error::last_os_error()),
    }
}

/// Reads an integer socket option back; none when the kernel refuses.
fn get_int(
    stream: &impl std::os::fd::AsRawFd,
    level: libc::c_int,
    option: libc::c_int,
) -> Option<libc::c_int> {
    let mut value: libc::c_int = 0;
    let mut len = libc::socklen_t::try_from(std::mem::size_of::<libc::c_int>()).unwrap_or(4);
    // SAFETY: the descriptor is the stream's own open socket, and the value and its length live through the call.
    let got = unsafe {
        libc::getsockopt(
            stream.as_raw_fd(),
            level,
            option,
            std::ptr::from_mut(&mut value).cast(),
            &raw mut len,
        )
    };
    (got == 0).then_some(value)
}

/// Which end of a watched connection a socket is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum End {
    /// The caller, which sends a move's bytes: options that may end a
    /// connection that stops are set here only.
    Calling,
    /// A socket the server took: nothing that could end or disturb a
    /// connection, as callers of every kind share the listener.
    Taken,
}

/// Each option a watched socket is given is said once in the log: what the
/// kernel took, or that it refused it.
static SAID: std::sync::Mutex<std::collections::BTreeSet<(&'static str, bool, bool)>> =
    std::sync::Mutex::new(std::collections::BTreeSet::new());

/// Says something of `option` at `end` once per outcome: its first success
/// and its first refusal are each said, whichever comes when.
fn say_once(option: &'static str, end: End, took: bool, said: impl FnOnce()) {
    let first = SAID
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert((option, end == End::Calling, took));
    if first {
        said();
    }
}

/// Sets one option best-effort: a refusal is said once, at WARN, and the
/// socket kept; what the kernel took is read back and said once, at INFO.
fn try_option(
    stream: &impl std::os::fd::AsRawFd,
    end: End,
    option: &'static str,
    (level, name, value): (libc::c_int, Option<libc::c_int>, libc::c_int),
) {
    let Some(name) = name else {
        return;
    };
    match set_int(stream, level, name, value) {
        Ok(()) => {
            let took = get_int(stream, level, name);
            say_once(option, end, true, || {
                tracing::info!(option, ?end, asked = value, took = ?took, "a watched socket's option is set");
            });
        }
        Err(error) => say_once(option, end, false, || {
            tracing::warn!(option, ?end, asked = value, %error, "the kernel refuses a watched socket's option; its sockets go on without it");
        }),
    }
}

/// Makes `stream` a watched connection's socket, best-effort: no Nagle and
/// acknowledgements held back at most [`WATCH_DELACK_MAX`] at both ends; at
/// the calling end a TCP user timeout of [`WATCH_UNACKNOWLEDGED`] and a least
/// retransmission timeout of [`WATCH_RTO_MIN`]; at the taken end a receive
/// buffer of [`WATCH_RECEIVE_BUFFER`]. An option the kernel refuses is left
/// out; the socket is kept.
fn watch_socket(stream: &tokio::net::TcpStream, end: End) {
    if let Err(error) = stream.set_nodelay(true) {
        say_once("TCP_NODELAY", end, false, || {
            tracing::warn!(?end, %error, "a watched socket keeps Nagle's algorithm");
        });
    }
    let micros = |duration: Duration| {
        libc::c_int::try_from(duration.as_micros()).unwrap_or(libc::c_int::MAX)
    };
    try_option(
        stream,
        end,
        "TCP_DELACK_MAX_US",
        (
            libc::IPPROTO_TCP,
            TCP_DELACK_MAX_US,
            micros(WATCH_DELACK_MAX),
        ),
    );
    match end {
        End::Calling => {
            try_option(
                stream,
                end,
                "TCP_USER_TIMEOUT",
                (
                    libc::IPPROTO_TCP,
                    TCP_USER_TIMEOUT,
                    libc::c_int::try_from(WATCH_UNACKNOWLEDGED.as_millis())
                        .unwrap_or(libc::c_int::MAX),
                ),
            );
            try_option(
                stream,
                end,
                "TCP_RTO_MIN_US",
                (libc::IPPROTO_TCP, TCP_RTO_MIN_US, micros(WATCH_RTO_MIN)),
            );
        }
        End::Taken => {
            keep_alive(stream, end);
            let took = get_int(stream, libc::SOL_SOCKET, libc::SO_RCVBUF);
            say_once("SO_RCVBUF", end, true, || {
                tracing::info!(option = "SO_RCVBUF", ?end, wanted = WATCH_RECEIVE_BUFFER, took = ?took, "a watched socket's receive buffer, as its listener gave it");
            });
        }
    }
}

/// How long a taken connection may be idle before the kernel asks whether
/// its caller's host is still there, how often it asks then, and how many
/// unanswered asks end it: a host gone without a word is let go in about two
/// minutes; a caller whose process is only paused answers from its kernel and
/// is never cut.
const KEEPALIVE_IDLE: libc::c_int = 60;
const KEEPALIVE_INTERVAL: libc::c_int = 10;
const KEEPALIVE_COUNT: libc::c_int = 6;

/// Has the kernel ask after an idle connection's other host, best-effort.
fn keep_alive(socket: &impl std::os::fd::AsRawFd, end: End) {
    try_option(
        socket,
        end,
        "SO_KEEPALIVE",
        (libc::SOL_SOCKET, Some(libc::SO_KEEPALIVE), 1),
    );
    try_option(
        socket,
        end,
        "TCP_KEEPIDLE",
        (libc::IPPROTO_TCP, TCP_KEEPIDLE, KEEPALIVE_IDLE),
    );
    try_option(
        socket,
        end,
        "TCP_KEEPINTVL",
        (
            libc::IPPROTO_TCP,
            Some(libc::TCP_KEEPINTVL),
            KEEPALIVE_INTERVAL,
        ),
    );
    try_option(
        socket,
        end,
        "TCP_KEEPCNT",
        (libc::IPPROTO_TCP, Some(libc::TCP_KEEPCNT), KEEPALIVE_COUNT),
    );
}

/// A listener whose connections are taken with a receive buffer of
/// [`WATCH_RECEIVE_BUFFER`], set before it listens so that the window scale
/// each connection agrees at its start covers the whole buffer. When the
/// kernel refuses the forced size nothing is set, so that the connections
/// keep the kernel's own autotuning, and that is said.
fn watched_listener(at: SocketAddr) -> io::Result<TcpListener> {
    let socket = match at {
        SocketAddr::V4(_) => tokio::net::TcpSocket::new_v4()?,
        SocketAddr::V6(_) => tokio::net::TcpSocket::new_v6()?,
    };
    socket.set_reuseaddr(true)?;
    let half = libc::c_int::try_from(WATCH_RECEIVE_BUFFER / 2).unwrap_or(libc::c_int::MAX);
    if let Some(forced) = SO_RCVBUFFORCE
        && let Err(error) = set_int(&socket, libc::SOL_SOCKET, forced, half)
    {
        say_once("SO_RCVBUFFORCE", End::Taken, false, || {
            tracing::warn!(%error, wanted = WATCH_RECEIVE_BUFFER, "the kernel refuses a watched listener's receive buffer; its connections keep the kernel's own");
        });
    }
    socket.bind(at)?;
    socket.listen(1024)
}

/// A channel like [`tcp_channel`] that gives up connecting after `connect`,
/// failing its call with [`Unconnected`], and whose connection is seen to
/// stop within seconds while calls are open: HTTP/2 pings, each to be
/// answered within [`WATCH_PING_ANSWER`].
pub fn pinged_tcp_channel(host: &str, port: u16, connect: Duration) -> Result<Channel, Error> {
    let uri = format!("http://{}:{port}", bracketed(host));
    let endpoint = Endpoint::from_shared(uri.clone()).map_err(|_| Error::Address(uri))?;
    let host = host.to_owned();
    Ok(wide(endpoint)
        .http2_keep_alive_interval(WATCH_PING)
        .keep_alive_timeout(WATCH_PING_ANSWER)
        .keep_alive_while_idle(false)
        .connect_with_connector_lazy(tower::service_fn(move |_: Uri| {
            let host = host.clone();
            async move {
                let connecting = tokio::net::TcpStream::connect((host.as_str(), port));
                let stream = match tokio::time::timeout(connect, connecting).await {
                    Ok(stream) => stream?,
                    Err(_) => return Err(Unconnected(connect).into()),
                };
                stream.set_nodelay(true)?;
                Ok::<_, Box<dyn std::error::Error + Send + Sync>>(TokioIo::new(stream))
            }
        })))
}

/// Why a call of a [`pinged_tcp_channel`] failed when its connection was not
/// made in time: the call never reached the other end.
#[derive(Debug, thiserror::Error)]
#[error("no connection was made within {0:?}")]
pub struct Unconnected(pub Duration);

/// A channel like [`tcp_channel`] whose connection is seen to stop within
/// seconds: HTTP/2 pings while calls are open, and a TCP user timeout.
pub fn watched_tcp_channel(host: &str, port: u16) -> Result<Channel, Error> {
    let uri = format!("http://{}:{port}", bracketed(host));
    let endpoint = Endpoint::from_shared(uri.clone()).map_err(|_| Error::Address(uri))?;
    let host = host.to_owned();
    Ok(wide(endpoint)
        .http2_keep_alive_interval(WATCH_PING)
        .keep_alive_timeout(WATCH_PING_ANSWER)
        .keep_alive_while_idle(false)
        .connect_with_connector_lazy(tower::service_fn(move |_: Uri| {
            let host = host.clone();
            async move {
                let stream = tokio::net::TcpStream::connect((host.as_str(), port)).await?;
                watch_socket(&stream, End::Calling);
                Ok::<_, io::Error>(TokioIo::new(stream))
            }
        })))
}

fn bracketed(host: &str) -> String {
    match host.parse::<std::net::Ipv6Addr>() {
        Ok(_) => format!("[{host}]"),
        Err(_) => host.to_owned(),
    }
}

pub mod allocated;
pub mod checked;
#[cfg(any(feature = "config", feature = "otel-vmm"))]
pub mod telemetry;

#[cfg(feature = "testing")]
pub mod testing;

#[cfg(all(test, target_os = "linux"))]
mod watched {

    /// A calling socket has the least retransmission timeout, a user timeout
    /// and the delayed-acknowledgement cap; a taken one has no user timeout,
    /// the kernel's keepalive, the cap, and, where the worker may force it,
    /// the large receive buffer its listener was given.
    #[tokio::test]
    async fn a_calling_socket_is_watched_and_a_taken_one_is_never_cut() {
        let (rto_min, delack_max) = (
            super::TCP_RTO_MIN_US.unwrap(),
            super::TCP_DELACK_MAX_US.unwrap(),
        );
        let listener = super::watched_listener("127.0.0.1:0".parse().unwrap()).unwrap();
        let stream = tokio::net::TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (taken, _) = listener.accept().await.unwrap();
        super::watch_socket(&stream, super::End::Calling);
        super::watch_socket(&taken, super::End::Taken);
        if let Some(least) = super::get_int(&stream, libc::IPPROTO_TCP, rto_min) {
            let least = u128::try_from(least).unwrap();
            assert!(
                least >= super::WATCH_RTO_MIN.as_micros() && least < 200_000,
                "the kernel keeps it to its clock's tick, far under its 200 ms floor: {least} µs"
            );
        }
        let wanted = libc::c_int::try_from(super::WATCH_DELACK_MAX.as_micros()).unwrap();
        let taken_here = super::set_int(&stream, libc::IPPROTO_TCP, delack_max, wanted).is_ok();
        for socket in [&stream, &taken] {
            if taken_here && let Some(cap) = super::get_int(socket, libc::IPPROTO_TCP, delack_max) {
                let cap = u128::try_from(cap).unwrap();
                assert!(
                    cap >= super::WATCH_DELACK_MAX.as_micros()
                        && cap < super::WATCH_RTO_MIN.as_micros(),
                    "acknowledgements are held back less than the least retransmission timeout: {cap} µs"
                );
            }
        }
        assert_eq!(
            super::get_int(&taken, libc::IPPROTO_TCP, libc::TCP_USER_TIMEOUT),
            Some(0),
            "a taken socket has no user timeout"
        );
        assert!(
            matches!(
                super::get_int(&stream, libc::IPPROTO_TCP, libc::TCP_USER_TIMEOUT),
                Some(timeout) if timeout > 0
            ),
            "a calling socket has one"
        );
        assert_eq!(
            super::get_int(&taken, libc::SOL_SOCKET, libc::SO_KEEPALIVE),
            Some(1),
            "the kernel asks after a taken connection's caller"
        );
        let buffer = super::get_int(&taken, libc::SOL_SOCKET, libc::SO_RCVBUF)
            .and_then(|buffer| usize::try_from(buffer).ok())
            .unwrap();
        // SAFETY: geteuid has no preconditions.
        let root = unsafe { libc::geteuid() } == 0;
        if root {
            assert!(
                buffer >= super::WATCH_RECEIVE_BUFFER,
                "the taken socket has its listener's forced buffer: {buffer}"
            );
        } else {
            assert!(
                buffer < super::WATCH_RECEIVE_BUFFER,
                "without the capability nothing is forced: {buffer}"
            );
        }
    }
}
