use std::net::Ipv4Addr;
use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Context, anyhow};
use prost::Message;
use tokio_stream::StreamExt;
use virtax_init_proto::init;
use virtax_machine::proto as model;
use virtax_vmm as vmm;

use crate::names::MachineId;
use crate::state::Net;
use crate::waiting;

const BEGIN: &str = "/virtax.init.Init/Begin";
const STOP: &str = "/virtax.init.Init/Stop";
const PATIENCE: Duration = Duration::from_secs(120);
const STOPPING: Duration = Duration::from_secs(15);
const FIRST_PAUSE: Duration = Duration::from_millis(50);
/// How long one try of begin may take before it is taken as failed and tried
/// again: a connection to init that went dead without a word never answers.
const TRY: Duration = Duration::from_secs(20);
const LONGEST: Duration = Duration::from_secs(60);

fn run(run: &model::Run) -> init::Run {
    init::Run {
        command: run.command.clone(),
        args: run.args.clone(),
        workdir: run.workdir.clone(),
        user: run.user.clone(),
        when_it_ends: match run.when_it_ends() {
            model::WhenItEnds::Stop => init::WhenItEnds::Stop,
            model::WhenItEnds::Restart => init::WhenItEnds::Restart,
            model::WhenItEnds::RestartOnFailure => init::WhenItEnds::RestartOnFailure,
        }
        .into(),
        stop_signal: run.stop_signal.clone(),
    }
}

pub trait Secrets {
    fn secret(&self, secret: &model::SecretRef) -> Option<Vec<u8>>;

    fn store(&self, store: &str) -> Vec<(String, Vec<u8>)>;
}

pub fn begin(
    machine: &str,
    name: &str,
    inside: &model::Inside,
    mounts: Vec<init::Mount>,
    secrets: &dyn Secrets,
) -> Vec<u8> {
    let environment = inside.environment.as_ref();
    let from_stores = environment
        .into_iter()
        .flat_map(|environment| &environment.env_from)
        .flat_map(|store| secrets.store(store));
    let given = environment
        .into_iter()
        .flat_map(|environment| &environment.env)
        .filter_map(|(key, value)| match value.env_value.as_ref()? {
            model::env_value::EnvValue::Value(value) => {
                Some((key.clone(), value.clone().into_bytes()))
            }
            model::env_value::EnvValue::Secret(secret) => {
                Some((key.clone(), secrets.secret(secret)?))
            }
        });
    let env = from_stores.chain(given).collect();
    let files = environment
        .into_iter()
        .flat_map(|environment| &environment.files)
        .filter_map(|file| {
            Some(init::File {
                path: file.path.clone(),
                bytes: secrets.secret(file.secret.as_ref()?)?,
                mode: file.mode,
                user: file.user.clone(),
            })
        })
        .collect();
    init::BeginRequest {
        run: inside.run.as_ref().map(run),
        env,
        files,
        mounts,
        services: inside
            .services
            .iter()
            .map(|service| init::UsesService {
                service: service.service.clone(),
                config: service.config.clone(),
            })
            .collect(),
        machine: machine.to_owned(),
        nets: Vec::new(),
        name: (!name.is_empty()).then(|| name.to_owned()),
        wake: None,
    }
    .encode_to_vec()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Nets {
    pub gateway: Ipv4Addr,
    pub largest: u16,
}

impl Nets {
    pub fn settings(&self, nets: &[Net]) -> Vec<init::NetSettings> {
        nets.iter()
            .filter_map(|net| {
                let address: Ipv4Addr = net.address.parse().ok()?;
                Some(init::NetSettings {
                    net: net.name.0.clone(),
                    address: address.to_string(),
                    gateway: self.gateway.to_string(),
                    largest: u32::from(self.largest),
                    name_servers: vec![self.gateway.to_string()],
                })
            })
            .collect()
    }
}

pub fn told(begin: &[u8], nets: Vec<init::NetSettings>) -> anyhow::Result<init::BeginRequest> {
    let mut told =
        init::BeginRequest::decode(begin).context("what init is told is no BeginRequest")?;
    told.nets = nets;
    Ok(told)
}

async fn called(
    socket: &std::path::Path,
    method: &str,
    request: Vec<u8>,
) -> anyhow::Result<Vec<u8>> {
    let mut orders = crate::vmm::orders(socket);
    let said = tokio_stream::iter([vmm::CallRequest {
        method: method.to_owned(),
        said: Some(vmm::Characters { bytes: request }),
    }]);
    let mut req = tonic::Request::new(said);
    if virtax_program::telemetry::grpc::classify_guest_method(method)
        == virtax_program::telemetry::grpc::GuestCallKind::Traced
    {
        use tracing_opentelemetry::OpenTelemetrySpanExt;
        let cx = tracing::Span::current().context();
        virtax_program::telemetry::propagate::inject_grpc(&cx, req.metadata_mut());
    }
    let mut answer = orders.call(req).await?.into_inner();
    let mut bytes = Vec::new();
    while let Some(chunk) = answer.next().await {
        bytes.extend(chunk?.bytes);
    }
    Ok(bytes)
}

pub(crate) async fn once(
    socket: &std::path::Path,
    begin: &[u8],
) -> anyhow::Result<init::BeginAnswer> {
    let bytes = called(socket, BEGIN, begin.to_vec()).await?;
    init::BeginAnswer::decode(bytes.as_slice())
        .context("init answered something that is no BeginAnswer")
}

pub async fn stop(socket: &std::path::Path, grace: Duration) -> anyhow::Result<()> {
    let request = init::StopRequest {
        grace: grace.as_secs_f64(),
    }
    .encode_to_vec();
    let answered = tokio::time::timeout(grace + STOPPING, called(socket, STOP, request))
        .await
        .context("init did not say it stopped in time")??;
    let answer = init::StopAnswer::decode(answered.as_slice())
        .context("init answered something that is no StopAnswer")?;
    match answer.stopped {
        true => Ok(()),
        false => Err(anyhow!("init says the machine did not stop")),
    }
}

pub async fn tell(machine: String, socket: PathBuf, told: init::BeginRequest) {
    let begin = told.encode_to_vec();
    keep_asking(machine, || once(&socket, &begin)).await;
}

/// Asks init to begin until it has, each try bounded by [`TRY`], whether the
/// machine has just booted or was carried on from a point.
async fn keep_asking<F, Asked>(machine: String, ask: F)
where
    F: Fn() -> Asked,
    Asked: std::future::Future<Output = anyhow::Result<init::BeginAnswer>>,
{
    let started = tokio::time::Instant::now();
    let mut pause = FIRST_PAUSE;
    let mut warned = false;
    let mut tries: u32 = 0;
    loop {
        tries += 1;
        let tried = match tokio::time::timeout(TRY, ask()).await {
            Ok(tried) => tried,
            Err(_) => Err(anyhow!("init did not answer within {TRY:?}")),
        };
        match tried {
            Ok(answer) => {
                tracing::info!(%machine, began = answer.began, tries, took_ms = started.elapsed().as_millis(), "init began what the machine runs");
                let id = MachineId::from(machine.as_str());
                waiting::over(&id, waiting::Source::Begin);
                match unset(&answer.unset) {
                    Some(why) => waiting::says(&id, waiting::Source::Variables, why),
                    None => waiting::over(&id, waiting::Source::Variables),
                }
                return;
            }
            Err(error) if tries == 1 => {
                tracing::info!(%machine, "init did not answer the first begin; trying again: {error:#}");
            }
            Err(error) if !warned && started.elapsed() < PATIENCE => {
                tracing::info!(%machine, tries, "init does not answer yet: {error:#}");
            }
            Err(error) => {
                if warned {
                    tracing::info!(%machine, tries, "init does not answer yet: {error:#}");
                } else {
                    warned = true;
                    tracing::warn!(%machine, tries, "init has not begun what the machine runs; trying again for as long as it runs: {error:#}");
                }
                waiting::says(
                    &MachineId::from(machine.as_str()),
                    waiting::Source::Begin,
                    format!(
                        "init in the machine has not begun its command after {tries} tries in {} s; the worker keeps asking: {error:#}",
                        started.elapsed().as_secs()
                    ),
                );
            }
        }
        tokio::time::sleep(pause).await;
        pause = longer(pause);
    }
}

/// Why the machine waits for the variables init could not set, each of
/// which it names as `NAME: why`; none when it set them all.
fn unset(unset: &[String]) -> Option<String> {
    let said: Vec<String> = unset
        .iter()
        .map(|variable| match variable.split_once(": ") {
            Some((name, why)) => format!("variable {name} is not set: {why}"),
            None => format!("variable {variable} is not set"),
        })
        .collect();
    (!said.is_empty()).then(|| said.join("; "))
}

fn longer(pause: Duration) -> Duration {
    (pause * 2).min(LONGEST)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;

    struct OneSecret;

    impl Secrets for OneSecret {
        fn secret(&self, secret: &model::SecretRef) -> Option<Vec<u8>> {
            (secret.name == "token").then(|| b"hidden".to_vec())
        }

        fn store(&self, _: &str) -> Vec<(String, Vec<u8>)> {
            Vec::new()
        }
    }

    #[test]
    fn each_variable_init_could_not_set_is_a_reason_the_machine_waits() {
        assert_eq!(unset(&[]), None);
        assert_eq!(
            unset(&[
                "PATH=: the name holds =".to_owned(),
                "EMPTY: the name is empty".to_owned(),
            ]),
            Some(
                "variable PATH= is not set: the name holds =; variable EMPTY is not set: the name is empty"
                    .to_owned()
            )
        );
        assert_eq!(
            unset(&["ODD".to_owned()]),
            Some("variable ODD is not set".to_owned())
        );
    }

    #[test]
    fn init_is_told_what_the_machine_runs_with_each_secret_s_value() {
        let inside = model::Inside {
            run: Some(model::Run {
                command: vec!["/bin/sh".into()],
                args: vec!["-c".into(), "sleep 1".into()],
                ..Default::default()
            }),
            environment: Some(model::Environment {
                env: [
                    (
                        "PLAIN".to_owned(),
                        model::EnvValue {
                            env_value: Some(model::env_value::EnvValue::Value("yes".into())),
                        },
                    ),
                    (
                        "HIDDEN".to_owned(),
                        model::EnvValue {
                            env_value: Some(model::env_value::EnvValue::Secret(model::SecretRef {
                                store: "sto_a".into(),
                                name: "token".into(),
                            })),
                        },
                    ),
                ]
                .into(),
                ..Default::default()
            }),
            services: Vec::new(),
        };
        let mounts = vec![init::Mount {
            block: "data".into(),
            at: "/data".into(),
        }];
        let told = init::BeginRequest::decode(
            begin("mch_a", "web-1", &inside, mounts.clone(), &OneSecret).as_slice(),
        )
        .expect("a begin request");
        assert_eq!(told.machine, "mch_a");
        assert_eq!(told.name.as_deref(), Some("web-1"));
        let unnamed = init::BeginRequest::decode(
            begin("mch_b", "", &inside, Vec::new(), &OneSecret).as_slice(),
        )
        .expect("a begin request");
        assert_eq!(unnamed.name, None);
        assert_eq!(told.run.expect("a run").command, vec!["/bin/sh".to_owned()]);
        assert_eq!(told.env.len(), 2);
        assert_eq!(told.env.get("PLAIN").map(Vec::as_slice), Some(&b"yes"[..]));
        assert_eq!(
            told.env.get("HIDDEN").map(Vec::as_slice),
            Some(&b"hidden"[..])
        );
        assert_eq!(told.mounts, mounts);
    }

    #[test]
    fn init_is_told_the_stop_signal_the_machine_s_run_has() {
        let named = model::Run {
            args: vec!["/sbin/init".into()],
            stop_signal: Some("RTMIN+3".into()),
            ..Default::default()
        };
        assert_eq!(run(&named).stop_signal.as_deref(), Some("RTMIN+3"));
        assert_eq!(run(&model::Run::default()).stop_signal, None);
    }

    #[tokio::test(start_paused = true)]
    async fn a_begin_that_fails_and_then_hangs_is_tried_again_until_init_answers() {
        let asked = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counting = Arc::clone(&asked);
        let ask = move || {
            let tries = counting.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            async move {
                match tries {
                    0 => Err(anyhow!("h2 protocol error: http2 error")),
                    1 => std::future::pending().await,
                    _ => Ok(init::BeginAnswer {
                        began: "mch_carried".into(),
                        unset: Vec::new(),
                    }),
                }
            }
        };
        let started = tokio::time::Instant::now();
        tokio::time::timeout(
            Duration::from_secs(3600),
            keep_asking("mch_carried".into(), ask),
        )
        .await
        .expect("init is asked again after a try that hangs, and begins");
        assert_eq!(asked.load(std::sync::atomic::Ordering::SeqCst), 3);
        assert!(
            started.elapsed() >= TRY,
            "the hanging try was given up after its bound"
        );
        assert!(started.elapsed() < TRY + Duration::from_secs(1));
    }

    #[tokio::test(start_paused = true)]
    async fn a_machine_whose_init_never_begins_says_why_it_waits_and_stops_saying_once_it_has() {
        let id = MachineId::from("mch_silent");
        let answering = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let answers = Arc::clone(&answering);
        let ask = move || {
            let answers = answers.load(std::sync::atomic::Ordering::SeqCst);
            async move {
                match answers {
                    true => Ok(init::BeginAnswer {
                        began: "mch_silent".into(),
                        unset: Vec::new(),
                    }),
                    false => std::future::pending().await,
                }
            }
        };
        let asking = tokio::spawn(keep_asking("mch_silent".into(), ask));
        tokio::time::sleep(PATIENCE + TRY * 2).await;
        let said =
            waiting::reason(&id, waiting::Source::Begin).expect("the machine says why it waits");
        assert!(said.contains("has not begun"), "{said}");
        tokio::time::sleep((LONGEST + TRY) * 2).await;
        let later =
            waiting::reason(&id, waiting::Source::Begin).expect("the machine still says why");
        assert_ne!(later, said, "what it says keeps its tries and time current");
        answering.store(true, std::sync::atomic::Ordering::SeqCst);
        tokio::time::timeout(LONGEST + TRY, asking)
            .await
            .expect("it begins once init answers")
            .unwrap();
        assert_eq!(waiting::reason(&id, waiting::Source::Begin), None);
    }

    #[test]
    fn begin_is_tried_again_soon_and_then_with_a_pause_that_grows_to_a_minute() {
        let pauses: Vec<u128> =
            std::iter::successors(Some(FIRST_PAUSE), |pause| Some(longer(*pause)))
                .take(13)
                .map(|pause| pause.as_millis())
                .collect();
        assert_eq!(
            pauses,
            [
                50, 100, 200, 400, 800, 1_600, 3_200, 6_400, 12_800, 25_600, 51_200, 60_000, 60_000
            ]
        );
    }

    #[test]
    fn each_net_is_told_with_its_address_the_gateway_the_largest_packet_and_the_gateway_as_its_name_server()
     {
        let nets = Nets {
            gateway: Ipv4Addr::new(10, 64, 0, 1),
            largest: 1450,
        };
        let shape = [
            Net {
                name: "eth0".into(),
                address: "10.64.0.3".into(),
                scope: None,
            },
            Net {
                name: "eth1".into(),
                address: "10.64.0.9".into(),
                scope: None,
            },
            Net {
                name: "eth2".into(),
                address: String::new(),
                scope: None,
            },
        ];
        let begin = init::BeginRequest {
            machine: "mch_a".into(),
            ..Default::default()
        }
        .encode_to_vec();
        let told = told(&begin, nets.settings(&shape)).expect("a begin request");
        assert_eq!(told.machine, "mch_a");
        assert_eq!(
            told.nets,
            vec![
                init::NetSettings {
                    net: "eth0".into(),
                    address: "10.64.0.3".into(),
                    gateway: "10.64.0.1".into(),
                    largest: 1450,
                    name_servers: vec!["10.64.0.1".into()],
                },
                init::NetSettings {
                    net: "eth1".into(),
                    address: "10.64.0.9".into(),
                    gateway: "10.64.0.1".into(),
                    largest: 1450,
                    name_servers: vec!["10.64.0.1".into()],
                },
            ]
        );
    }
}
