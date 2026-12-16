use super::{
    Create, Service,
    catalog::{Catalog, Disk, Network, Point, allocated, list, name},
    run,
};
use anyhow::{Result, bail, ensure};
use axum::{
    Json, Router,
    body::Body,
    extract::{DefaultBodyLimit, Path, Request, State},
    http::{StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{delete, get, post},
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
use tokio::time::timeout;

type Shared = Arc<Service>;
type Reply = Result<Json<Value>, Error>;
struct Error(anyhow::Error);
impl From<anyhow::Error> for Error {
    fn from(e: anyhow::Error) -> Self {
        Self(e)
    }
}
impl IntoResponse for Error {
    fn into_response(self) -> Response {
        let message = format!("{:#}", self.0);
        (StatusCode::BAD_REQUEST, Json(json!({"error":message}))).into_response()
    }
}

async fn auth(State(service): State<Shared>, req: Request, next: Next) -> Response {
    let valid = req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .is_some_and(|v| v == service.token);
    if !valid {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error":"open the console using the local access link"})),
        )
            .into_response();
    }
    let mut response = next.run(req).await;
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        "no-store".parse().expect("valid header"),
    );
    response
}

pub fn router(service: Shared) -> Router {
    let api = Router::new()
        .route("/inventory", get(inventory))
        .route("/machines", post(create))
        .route("/disks", post(disk))
        .route("/networks", post(network))
        .route("/machines/{id}/logs", get(logs))
        .route("/machines/{id}/exec", post(exec))
        .route("/machines/{id}/capture", post(capture))
        .route("/machines/{id}/{action}", post(action))
        .route("/points/{id}/clone", post(clone))
        .route("/{kind}/{id}", delete(remove))
        .layer(DefaultBodyLimit::max(128 * 1024))
        .layer(middleware::from_fn_with_state(service.clone(), auth));
    Router::new()
        .nest("/api/v1", api)
        .route("/", get(index))
        .route("/shell/{id}", get(super::terminal::upgrade))
        .route("/assets/{file}", get(asset))
        .with_state(service)
}

async fn index(State(service): State<Shared>) -> Response {
    static_file(&service.store, "index.html", "text/html; charset=utf-8").await
}
async fn asset(State(service): State<Shared>, Path(file): Path<String>) -> Response {
    if !file
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
    {
        return StatusCode::NOT_FOUND.into_response();
    }
    let content = match file.rsplit('.').next() {
        Some("css") => "text/css",
        Some("js") => "application/javascript",
        Some("woff2") => "font/woff2",
        Some("svg") => "image/svg+xml",
        _ => return StatusCode::NOT_FOUND.into_response(),
    };
    static_file(&service.store, &format!("assets/{file}"), content).await
}
async fn static_file(store: &Catalog, path: &str, kind: &str) -> Response {
    let policy = concat!(
        "default-src 'self'; style-src 'self' 'unsafe-inline'; ",
        "img-src 'self' data:; frame-ancestors 'none'; base-uri 'none'; object-src 'none'"
    );
    match tokio::fs::read(store.home.join("console").join(path)).await {
        Ok(data) => Response::builder()
            .header(header::CONTENT_TYPE, kind)
            .header(header::X_CONTENT_TYPE_OPTIONS, "nosniff")
            .header(header::REFERRER_POLICY, "no-referrer")
            .header(header::CONTENT_SECURITY_POLICY, policy)
            .body(Body::from(data))
            .expect("static response"),
        Err(_) => StatusCode::NOT_FOUND.into_response(),
    }
}

// A disconnected client must not cancel a pause/copy/resume half way through.
async fn mutate<F, Fut>(state: Shared, op: F) -> Reply
where
    F: FnOnce(Catalog) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = Result<Value>> + Send + 'static,
{
    Ok(Json(state.mutate(op).await?))
}

fn image(d: &Disk) -> Value {
    d.image
        .as_ref()
        .map(|i| json!({"reference":i.reference,"digest":i.digest,"command":i.command}))
        .unwrap_or(Value::Null)
}

pub(super) async fn summary(store: &Catalog) -> Result<Value> {
    let machines = store.machines()?;
    let mut instances = Vec::new();
    for m in &machines {
        let net = store.network(&m.network)?;
        let socket = store.socket(&m.name)?;
        let phase = run::phase(&socket).await.unwrap_or("unavailable");
        let mut value = serde_json::to_value(m)?;
        value
            .as_object_mut()
            .expect("a machine is an object")
            .remove("process");
        value["phase"] = phase.into();
        value["address"] = net.ip(m.host).into();
        value["gateway"] = net.ip(1).into();
        value["image"] = image(&store.disk(&m.disk)?);
        if let Ok(stream) = std::os::unix::net::UnixStream::connect(&socket)
            && let Ok(peer) =
                nix::sys::socket::getsockopt(&stream, nix::sys::socket::sockopt::PeerCredentials)
        {
            value["pid"] = peer.pid().into();
            if let Ok(status) = std::fs::read_to_string(format!("/proc/{}/status", peer.pid())) {
                value["rss_kib"] = status
                    .lines()
                    .find_map(|s| {
                        s.strip_prefix("VmRSS:")?
                            .split_whitespace()
                            .next()?
                            .parse::<u64>()
                            .ok()
                    })
                    .into();
            }
        }
        instances.push(value);
    }
    let mut disks = Vec::new();
    for d in list::<Disk>(&store.home.join("disks"))? {
        let owner = machines
            .iter()
            .find(|m| m.disk == d.name || m.data.as_ref() == Some(&d.name))
            .map(|m| &m.name);
        disks.push(json!({
            "name": d.name,
            "size_mib": d.size_mib,
            "created": d.created,
            "image": image(&d),
            "machine": owner,
            "allocated": allocated(&store.volume(&d.name)?),
        }));
    }
    let mut networks = Vec::new();
    for net in list::<Network>(&store.home.join("networks"))? {
        let info = store.gateway(&net, json!({})).await.ok();
        networks.push(json!({
            "name": net.name,
            "serial": net.serial,
            "cidr": format!("{}/24", net.ip(0)),
            "gateway": net.ip(1),
            "gpu": net.gpu,
            "internet": net.internet,
            "created": net.created,
            "info": info,
        }));
    }
    let mut points = Vec::new();
    for p in list::<Point>(&store.home.join("points"))? {
        let dir = store.dir("points", &p.name)?;
        let bytes: u64 = ["boot.ext4", "data.ext4", "ram.raw", "state.bin"]
            .iter()
            .map(|f| allocated(&dir.join(f)))
            .sum();
        points.push(json!({
            "name": p.name,
            "source": p.machine.name,
            "created": p.created,
            "memory_mib": p.machine.memory_mib,
            "cpus": p.machine.cpus,
            "image": image(&p.disk),
            "network": p.machine.network,
            "network_serial": p.network_serial,
            "disk_mib": p.disk.size_mib,
            "data_mib": p.data.as_ref().map(|d| d.size_mib),
            "allocated": bytes,
        }));
    }
    let hostname = std::fs::read_to_string("/proc/sys/kernel/hostname")?;
    let kernel = std::fs::read_to_string("/proc/sys/kernel/osrelease")?;
    let memory = std::fs::read_to_string("/proc/meminfo")?;
    let kib = |key: &str| {
        memory.lines().find_map(|s| {
            s.strip_prefix(key)?
                .split_whitespace()
                .next()?
                .parse::<u64>()
                .ok()
        })
    };
    Ok(json!({
        "machines": instances,
        "networks": networks,
        "disks": disks,
        "points": points,
        "node": {
            "name": hostname.trim(),
            "arch": std::env::consts::ARCH,
            "kernel": kernel.trim(),
            "cpus": std::thread::available_parallelism()?.get(),
            "total_kib": kib("MemTotal:"),
            "available_kib": kib("MemAvailable:"),
            "gpu_bridge": store.home.join("bin/libvirtax-gpu.so").is_file(),
            "egress": store.has_egress(),
        }
    }))
}
async fn inventory(State(state): State<Shared>) -> Reply {
    Ok(Json(summary(&state.store).await?))
}

async fn create(State(state): State<Shared>, Json(spec): Json<Create>) -> Reply {
    mutate(state, move |store| async move {
        let start = spec.start.unwrap_or(true);
        let cloned = store.clone();
        let m = tokio::task::spawn_blocking(move || cloned.create(spec)).await??;
        if start {
            store.start(&m.name).await?;
        }
        Ok(json!({"name":m.name}))
    })
    .await
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NewDisk {
    name: String,
    size_mib: u64,
    image: Option<String>,
}
async fn disk(State(state): State<Shared>, Json(req): Json<NewDisk>) -> Reply {
    mutate(state, move |store| async move {
        let d = tokio::task::spawn_blocking(move || {
            store.add_disk(&req.name, req.size_mib, req.image.as_deref())
        })
        .await??;
        Ok(json!({"name":d.name}))
    })
    .await
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NewNetwork {
    name: String,
    #[serde(default)]
    gpu: bool,
    #[serde(default)]
    internet: bool,
}
async fn network(State(state): State<Shared>, Json(req): Json<NewNetwork>) -> Reply {
    mutate(state, move |store| async move {
        ensure!(
            !req.gpu || store.home.join("bin/libvirtax-gpu.so").is_file(),
            "CUDA support is not installed"
        );
        ensure!(
            !req.internet || store.has_egress(),
            "outbound networking is not installed"
        );
        let network = store.add_network(&req.name, req.gpu, req.internet)?;
        Ok(json!(network))
    })
    .await
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Run {
    command: Vec<String>,
    timeout: Option<u64>,
}
async fn exec(State(state): State<Shared>, Path(id): Path<String>, Json(req): Json<Run>) -> Reply {
    name(&id)?;
    Ok(Json(
        state
            .store
            .exec(&id, req.command, req.timeout.unwrap_or(20))
            .await?,
    ))
}
async fn logs(State(state): State<Shared>, Path(id): Path<String>) -> Reply {
    name(&id)?;
    Ok(Json(
        timeout(Duration::from_secs(5), state.store.logs(&id))
            .await
            .map_err(anyhow::Error::from)??,
    ))
}
async fn action(State(state): State<Shared>, Path((id, action)): Path<(String, String)>) -> Reply {
    mutate(state, move |store| async move {
        store.machine(&id)?;
        match action.as_str() {
            "start" => store.start(&id).await?,
            "pause" => store.pause(&id).await?,
            "resume" => store.resume(&id).await?,
            "stop" => store.stop(&id, false).await?,
            "force-stop" => store.stop(&id, true).await?,
            _ => bail!("unknown machine action"),
        }
        Ok(json!({"name":id,"phase":run::phase(&store.socket(&id)?).await?}))
    })
    .await
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Capture {
    name: String,
}
async fn capture(
    State(state): State<Shared>,
    Path(id): Path<String>,
    Json(req): Json<Capture>,
) -> Reply {
    mutate(state, move |store| async move {
        store.capture(&id, &req.name).await?;
        Ok(json!({"name":req.name}))
    })
    .await
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ClonePoint {
    name: String,
    network: Option<String>,
    network_serial: Option<String>,
}
async fn clone(
    State(state): State<Shared>,
    Path(point): Path<String>,
    Json(req): Json<ClonePoint>,
) -> Reply {
    mutate(state, move |store| async move {
        let other = store.clone();
        let id = req.name.clone();
        tokio::task::spawn_blocking(move || {
            other.clone_point(&point, &req.name, req.network, req.network_serial, None)
        })
        .await??;
        store.start(&id).await?;
        Ok(json!({"name":id}))
    })
    .await
}
async fn remove(State(state): State<Shared>, Path((kind, id)): Path<(String, String)>) -> Reply {
    mutate(state, move |store| async move {
        store.remove(&kind, &id).await?;
        Ok(json!({"removed":id}))
    })
    .await
}
