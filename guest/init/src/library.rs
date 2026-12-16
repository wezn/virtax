use std::ffi::c_void;
use std::os::fd::RawFd;
use std::sync::Arc;
use std::time::Duration;

use prost::Message;
use tokio::sync::{Notify, watch};
use tonic::{Code, Request, Response, Status};
use tracing_subscriber::EnvFilter;
use virtax_init_proto::init::root_server::{self, RootServer};
use virtax_init_proto::init::{
    NoSuchLibrary, NotALibrary, ReplaceAnswer, ReplaceRequest, WhichAnswer, WhichRequest,
};

use crate::abi::{self, Bytes, Ended, Loading};
use crate::channel;
use crate::handoff::Handoff;
use crate::machine::Machine;

const GRACE: Duration = Duration::from_secs(2);
const FRAME: u32 = 256 * 1024;

pub struct Root {
    listener: RawFd,
    stop: RawFd,
    library: String,
    handoff: Vec<u8>,
    hooks: Hooks,
}

#[derive(Clone, Copy)]
struct Hooks {
    context: *mut c_void,
    replace: unsafe extern "C" fn(*mut c_void, Bytes) -> std::ffi::c_uint,
    hand_off: unsafe extern "C" fn(*mut c_void, Bytes),
}

// SAFETY: the root's context guards what it holds with locks, so its callbacks may be called from any thread.
unsafe impl Send for Hooks {}
// SAFETY: as above.
unsafe impl Sync for Hooks {}

impl Hooks {
    fn replace(&self, library: &str) -> Loading {
        // SAFETY: the context is the root's, valid while the library runs; the name lives across the call.
        Loading::from_code(unsafe { (self.replace)(self.context, Bytes::of(library.as_bytes())) })
    }

    fn hand_off(&self, handoff: &[u8]) {
        // SAFETY: the context is the root's, valid while the library runs; the bytes live across the call.
        unsafe { (self.hand_off)(self.context, Bytes::of(handoff)) }
    }
}

impl Root {
    /// # Safety
    ///
    /// The bytes `root` points to are readable for the length of this call.
    pub unsafe fn from_abi(root: &abi::Root) -> Self {
        // SAFETY: the caller promises both byte ranges are readable.
        let (library, handoff) = unsafe { (root.library.read(), root.handoff.read()) };
        Self {
            listener: root.listener,
            stop: root.stop,
            library: String::from_utf8_lossy(library).into_owned(),
            handoff: handoff.to_vec(),
            hooks: Hooks {
                context: root.context,
                replace: root.replace,
                hand_off: root.hand_off,
            },
        }
    }
}

pub fn run(root: Root) -> Ended {
    logs();
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            tracing::error!(%error, "cannot start the library's runtime");
            return Ended::Ended;
        }
    };
    let (ended, handoff) = runtime.block_on(serve(&root));
    root.hooks.hand_off(&handoff.encode_to_vec());
    runtime.shutdown_timeout(GRACE);
    ended
}

fn logs() {
    use tracing_subscriber::layer::SubscriberExt;
    use tracing_subscriber::util::SubscriberInitExt;
    let _ = tracing_subscriber::registry()
        .with(EnvFilter::try_from_env("VIRTAX_LOG").unwrap_or_else(|_| EnvFilter::new("info")))
        .with(tracing_subscriber::fmt::layer().with_writer(std::io::stderr))
        .with(
            tracing_subscriber::fmt::layer()
                .with_writer(crate::kmsg::Kmsg)
                .with_ansi(false)
                .without_time()
                .with_target(false),
        )
        .try_init();
}

async fn serve(root: &Root) -> (Ended, Handoff) {
    let handoff = Handoff::decode(root.handoff.as_slice()).unwrap_or_else(|error| {
        tracing::warn!(%error, "the previous library's handoff is unreadable; starting afresh");
        Handoff::default()
    });
    let machine = Machine::resume(handoff);
    match crate::nets::loopback() {
        Ok(()) => tracing::info!("the loopback is up"),
        Err(error) => tracing::warn!(%error, "cannot bring the loopback up"),
    }
    crate::comeback::start();
    let listening = tokio::spawn(crate::comeback::listen());
    #[cfg(target_arch = "x86_64")]
    let onlining = tokio::spawn(crate::processors::online());
    let fitting = tokio::spawn(Arc::clone(&machine).fit());
    let replacing = Arc::new(Notify::new());
    let swap = Swap {
        library: root.library.clone(),
        hooks: root.hooks,
        replacing: Arc::clone(&replacing),
    };
    let (ending, ended) = watch::channel(None::<Ended>);
    let incoming = match channel::incoming(root.listener) {
        Ok(incoming) => incoming,
        Err(error) => {
            tracing::error!(%error, "cannot take connections");
            return (Ended::Ended, machine.hand_off().await);
        }
    };
    let shutdown = {
        let mut ended = ended.clone();
        async move {
            let _ = ended.wait_for(Option::is_some).await;
        }
    };
    let server = tonic::transport::Server::builder()
        .max_frame_size(FRAME)
        .add_service(RootServer::new(swap))
        .add_service(machine.service())
        .add_service({
            let machine = Arc::clone(&machine);
            crate::files::Files::new(move || machine.place()).server()
        })
        .serve_with_incoming_shutdown(incoming, shutdown);
    let told = async {
        let reason = tokio::select! {
            () = stopped(root.stop) => Ended::Ended,
            () = replacing.notified() => Ended::Replace,
        };
        let _ = ending.send(Some(reason));
        tokio::time::sleep(GRACE).await;
    };
    tokio::select! {
        served = server => if let Err(error) = served {
            tracing::error!(%error, "cannot serve");
        },
        () = told => tracing::warn!("calls still open after the grace period; dropping them"),
    }
    listening.abort();
    #[cfg(target_arch = "x86_64")]
    onlining.abort();
    fitting.abort();
    let reason = ended.borrow().unwrap_or(Ended::Ended);
    (reason, machine.hand_off().await)
}

async fn stopped(stop: RawFd) {
    match channel::watch(stop) {
        Ok(stop) => match stop.readable().await {
            Ok(_) => {}
            Err(error) => {
                tracing::error!(%error, "cannot wait to be stopped");
                std::future::pending::<()>().await;
            }
        },
        Err(error) => {
            tracing::error!(%error, "cannot wait to be stopped");
            std::future::pending::<()>().await;
        }
    }
}

struct Swap {
    library: String,
    hooks: Hooks,
    replacing: Arc<Notify>,
}

#[tonic::async_trait]
impl root_server::Root for Swap {
    async fn which(&self, _: Request<WhichRequest>) -> Result<Response<WhichAnswer>, Status> {
        Ok(Response::new(WhichAnswer {
            library: self.library.clone(),
        }))
    }

    async fn replace(
        &self,
        request: Request<ReplaceRequest>,
    ) -> Result<Response<ReplaceAnswer>, Status> {
        let library = request.into_inner().library;
        match tokio::task::block_in_place(|| self.hooks.replace(&library)) {
            Loading::Loaded => {
                self.replacing.notify_one();
                Ok(Response::new(ReplaceAnswer { library }))
            }
            Loading::NoSuchLibrary => Err(virtax_guest_program::failure(
                Code::NotFound,
                "the machine's assets have no library of this name",
                "virtax.init.NoSuchLibrary",
                &NoSuchLibrary { library },
            )),
            Loading::NotALibrary => Err(virtax_guest_program::failure(
                Code::InvalidArgument,
                "the file of this name is not a library this root can load",
                "virtax.init.NotALibrary",
                &NotALibrary { library },
            )),
        }
    }
}
