use std::io;
#[cfg(feature = "otel")]
use std::time::Duration;

use opentelemetry::KeyValue;
use opentelemetry_appender_tracing::layer::OpenTelemetryTracingBridge;
use opentelemetry_sdk::Resource;
use tracing_subscriber::EnvFilter;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

#[cfg(feature = "otel")]
use opentelemetry::global;
#[cfg(feature = "otel")]
use opentelemetry::trace::TracerProvider as _;
#[cfg(feature = "otel")]
use opentelemetry_sdk::logs::SdkLoggerProvider;
#[cfg(feature = "otel")]
use opentelemetry_sdk::logs::log_processor_with_async_runtime::BatchLogProcessor;
#[cfg(feature = "otel")]
use opentelemetry_sdk::metrics::SdkMeterProvider;
#[cfg(feature = "otel")]
use opentelemetry_sdk::metrics::periodic_reader_with_async_runtime::PeriodicReader;
#[cfg(feature = "otel")]
use opentelemetry_sdk::runtime::Tokio;
#[cfg(feature = "otel")]
use opentelemetry_sdk::trace::span_processor_with_async_runtime::BatchSpanProcessor;
#[cfg(feature = "otel")]
use opentelemetry_sdk::trace::{Sampler, SdkTracerProvider};

#[cfg(feature = "otel")]
use super::ConfigError;
#[cfg(feature = "otel")]
use super::config::{self, Resolved, SamplerChoice, TelemetryConfig};
#[cfg(feature = "otel")]
use super::export::{self, VmmForwarder};
#[cfg(feature = "otel")]
use super::propagate;
use super::vmm::VmmTelemetry;

#[cfg(feature = "otel")]
const SHUTDOWN_DEADLINE: Duration = Duration::from_secs(3);

const EXPORTER_SILENCE_DIRECTIVES: [&str; 8] = [
    "opentelemetry=off",
    "opentelemetry_sdk=off",
    "opentelemetry_otlp=off",
    "tonic=off",
    "h2=off",
    "hyper=off",
    "hyper_util=off",
    "reqwest=off",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Service {
    Control,
    Worker,
    Storage,
    Speaker,
    Vmm,
    Ingress,
    Console,
}

impl Service {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Control => "virtax-control",
            Self::Worker => "virtax-worker",
            Self::Storage => "virtax-storage",
            Self::Speaker => "virtax-speaker",
            Self::Vmm => "virtax-vmm",
            Self::Ingress => "virtax-ingress",
            Self::Console => "virtax-console",
        }
    }
}

/// This process's service.instance.id, a random UUID: none when the system
/// gives no random bytes, since an id made from anything else could be
/// another process's too.
pub(crate) fn generate_instance_id() -> Option<String> {
    instance_id_with(getrandom::fill)
}

const NO_INSTANCE_ID: &str = "telemetry is off: the system gives no random bytes to make this process's service.instance.id from, and an id made from anything else could be another process's";

pub(crate) fn instance_id_with(
    fill: impl FnOnce(&mut [u8]) -> Result<(), getrandom::Error>,
) -> Option<String> {
    let mut bytes = [0u8; 16];
    if let Err(error) = fill(&mut bytes) {
        eprintln!("{NO_INSTANCE_ID} ({error})");
        return None;
    }
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    Some(format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        bytes[0],
        bytes[1],
        bytes[2],
        bytes[3],
        bytes[4],
        bytes[5],
        bytes[6],
        bytes[7],
        bytes[8],
        bytes[9],
        bytes[10],
        bytes[11],
        bytes[12],
        bytes[13],
        bytes[14],
        bytes[15],
    ))
}

fn virtax_log() -> String {
    std::env::var("VIRTAX_LOG").unwrap_or_default()
}

// netlink_packet_route warns on every link dump when the kernel's IPv6 settings of
// a link are longer than it knows, which newer kernels' are: silenced here, not
// warned on every look at a link, unless the directives name it themselves. Only
// the programs that read the host's links through it, the worker and the speaker,
// are given it.
const NETLINK_QUIET: &str = "netlink_packet_route=error";

impl Service {
    const fn reads_links(self) -> bool {
        matches!(self, Self::Worker | Self::Speaker)
    }
}

fn log_filter(directives: &str, service: Service) -> EnvFilter {
    let filter = EnvFilter::try_new(directives)
        .ok()
        .filter(|_| !directives.trim().is_empty())
        .unwrap_or_else(|| EnvFilter::new("info"));
    if !service.reads_links() || directives.contains("netlink_packet_route") {
        return filter;
    }
    match NETLINK_QUIET.parse() {
        Ok(quiet) => filter.add_directive(quiet),
        Err(_) => filter,
    }
}

fn virtax_log_filter(service: Service) -> EnvFilter {
    log_filter(&virtax_log(), service)
}

fn otlp_log_filter(directives: &str, service: Service) -> EnvFilter {
    let mut filter = log_filter(directives, service);
    for directive in EXPORTER_SILENCE_DIRECTIVES {
        if let Ok(parsed) = directive.parse() {
            filter = filter.add_directive(parsed);
        }
    }
    filter
}

pub(crate) fn trace_span_filter() -> EnvFilter {
    let mut filter = EnvFilter::new("info");
    for directive in EXPORTER_SILENCE_DIRECTIVES {
        if let Ok(parsed) = directive.parse() {
            filter = filter.add_directive(parsed);
        }
    }
    filter
}

/// The vmm's telemetry for `instance`, its service.instance.id: with none,
/// nothing is built to export, so nothing leaves the vmm under an id that is
/// not its own.
pub(crate) fn vmm_telemetry(
    instance: Option<String>,
) -> (VmmTelemetry, Option<(SdkTracerProvider, SdkLoggerProvider)>) {
    let Some(instance) = instance else {
        return (VmmTelemetry::silent(), None);
    };
    let resource = Resource::builder_empty()
        .with_attributes([
            KeyValue::new("service.name", Service::Vmm.as_str()),
            KeyValue::new("service.version", crate::BUILD),
            KeyValue::new("service.instance.id", instance),
        ])
        .build();
    let (handle, tracer_provider, logger_provider) = VmmTelemetry::build(resource);
    (handle, Some((tracer_provider, logger_provider)))
}

pub fn init_vmm() -> VmmTelemetry {
    use opentelemetry::trace::TracerProvider as _;
    use tracing_subscriber::Layer;

    let fmt_layer = tracing_subscriber::fmt::layer()
        .with_writer(io::stderr)
        .with_filter(virtax_log_filter(Service::Vmm));
    let (handle, providers) = vmm_telemetry(generate_instance_id());
    let Some((tracer_provider, logger_provider)) = providers else {
        tracing_subscriber::registry().with(fmt_layer).init();
        return handle;
    };
    let tracer = tracer_provider.tracer(Service::Vmm.as_str());
    let trace_layer = tracing_opentelemetry::layer()
        .with_tracer(tracer)
        .with_filter(trace_span_filter());
    let log_layer = OpenTelemetryTracingBridge::new(&logger_provider)
        .with_filter(otlp_log_filter(&virtax_log(), Service::Vmm));

    tracing_subscriber::registry()
        .with(fmt_layer)
        .with(trace_layer)
        .with(log_layer)
        .init();

    handle
}

#[cfg(feature = "otel")]
#[derive(Debug, thiserror::Error)]
pub enum InitError {
    #[error(transparent)]
    Config(#[from] ConfigError),
    #[error("cannot build telemetry exporter: {0}")]
    Exporter(#[from] opentelemetry_otlp::ExporterBuildError),
}

#[cfg(feature = "otel")]
pub struct Telemetry {
    tracer_provider: Option<SdkTracerProvider>,
    meter_provider: Option<SdkMeterProvider>,
    logger_provider: Option<SdkLoggerProvider>,
    vmm_forwarder: Option<(VmmForwarder, export::Forwarding)>,
}

#[cfg(feature = "otel")]
impl Telemetry {
    pub fn vmm_forwarder(&self) -> Option<VmmForwarder> {
        self.vmm_forwarder
            .as_ref()
            .map(|(forwarder, _)| forwarder.clone())
    }

    pub fn ended<E: std::fmt::Display>(self, ran: Result<(), E>) -> std::process::ExitCode {
        let code = match ran {
            Ok(()) => std::process::ExitCode::SUCCESS,
            Err(error) => {
                tracing::error!("{error:#}");
                std::process::ExitCode::FAILURE
            }
        };
        self.shutdown();
        code
    }

    pub fn shutdown(self) {
        self.shutdown_within(SHUTDOWN_DEADLINE);
    }

    fn shutdown_within(self, within: Duration) {
        let deadline = std::time::Instant::now() + within;
        let (done, finished) = std::sync::mpsc::channel::<()>();
        let mut waiting = 0;
        let mut shut = |shutdown: Box<dyn FnOnce() + Send>| {
            let done = done.clone();
            waiting += 1;
            std::thread::spawn(move || {
                shutdown();
                let _ = done.send(());
            });
        };
        if let Some(provider) = self.tracer_provider {
            shut(Box::new(move || {
                let _ = provider.shutdown_with_timeout(within);
            }));
        }
        if let Some(provider) = self.meter_provider {
            shut(Box::new(move || {
                let _ = provider.shutdown_with_timeout(within);
            }));
        }
        if let Some(provider) = self.logger_provider {
            shut(Box::new(move || {
                let _ = provider.shutdown_with_timeout(within);
            }));
        }
        if let Some((_, forwarding)) = self.vmm_forwarder {
            shut(Box::new(move || forwarding.close(within)));
        }
        drop(done);
        for _ in 0..waiting {
            let left = deadline.saturating_duration_since(std::time::Instant::now());
            if finished.recv_timeout(left).is_err() {
                eprintln!("telemetry warning: not every signal was flushed before stopping");
                return;
            }
        }
    }
}

#[cfg(feature = "otel")]
fn to_sdk_sampler(choice: SamplerChoice) -> Sampler {
    match choice {
        SamplerChoice::AlwaysOn => Sampler::AlwaysOn,
        SamplerChoice::AlwaysOff => Sampler::AlwaysOff,
        SamplerChoice::TraceIdRatio(ratio) => Sampler::TraceIdRatioBased(ratio),
        SamplerChoice::ParentBasedAlwaysOn => Sampler::ParentBased(Box::new(Sampler::AlwaysOn)),
        SamplerChoice::ParentBasedAlwaysOff => Sampler::ParentBased(Box::new(Sampler::AlwaysOff)),
        SamplerChoice::ParentBasedTraceIdRatio(ratio) => {
            Sampler::ParentBased(Box::new(Sampler::TraceIdRatioBased(ratio)))
        }
    }
}

#[cfg(feature = "otel")]
pub(crate) fn layered<W>(
    writer: W,
    directives: &str,
    service: Service,
    tracer_provider: Option<&SdkTracerProvider>,
    logger_provider: Option<&SdkLoggerProvider>,
) -> impl tracing::Subscriber + Send + Sync + 'static
where
    W: for<'writer> tracing_subscriber::fmt::MakeWriter<'writer> + Send + Sync + 'static,
{
    use tracing_subscriber::Layer;

    let fmt_layer = tracing_subscriber::fmt::layer()
        .with_writer(writer)
        .with_filter(log_filter(directives, service));
    let trace_layer = tracer_provider.map(|provider| {
        tracing_opentelemetry::layer()
            .with_tracer(provider.tracer(service.as_str()))
            .with_filter(trace_span_filter())
    });
    let log_layer = logger_provider.map(|provider| {
        OpenTelemetryTracingBridge::new(provider).with_filter(otlp_log_filter(directives, service))
    });
    tracing_subscriber::registry()
        .with(fmt_layer)
        .with(trace_layer)
        .with(log_layer)
}

#[cfg(feature = "otel")]
pub fn init(
    service: Service,
    node: Option<&str>,
    config: Option<&TelemetryConfig>,
) -> Result<Telemetry, InitError> {
    let resolved = config::resolve(config)?;

    let instance = match &resolved {
        Resolved::Enabled(_) => generate_instance_id(),
        _ => None,
    };
    let (Resolved::Enabled(settings), Some(instance)) = (resolved, instance) else {
        layered(io::stderr, &virtax_log(), service, None, None).init();
        return Ok(Telemetry {
            tracer_provider: None,
            meter_provider: None,
            logger_provider: None,
            vmm_forwarder: None,
        });
    };

    let _ = rustls::crypto::ring::default_provider().install_default();

    let mut attrs = vec![
        KeyValue::new("service.name", service.as_str()),
        KeyValue::new("service.version", crate::BUILD),
        KeyValue::new("service.instance.id", instance),
    ];
    if let Some(node) = node {
        attrs.push(KeyValue::new("virtax.node.name", node.to_owned()));
    }
    for (key, value) in &settings.resource {
        attrs.push(KeyValue::new(key.clone(), value.clone()));
    }
    let resource = Resource::builder_empty().with_attributes(attrs).build();

    let gate = export::WarnGate::default();

    let tracer_provider = if settings.traces {
        let exporter = export::build_span_exporter(&settings, gate.clone())?;
        let sampler = propagate::VirtaxSampler::new(to_sdk_sampler(settings.sampler));
        let provider = SdkTracerProvider::builder()
            .with_resource(resource.clone())
            .with_sampler(sampler)
            .with_span_processor(BatchSpanProcessor::builder(exporter, Tokio).build())
            .build();
        global::set_tracer_provider(provider.clone());
        Some(provider)
    } else {
        None
    };

    let meter_provider = if settings.metrics {
        let exporter = export::build_metric_exporter(&settings, gate.clone())?;
        let reader = PeriodicReader::builder(exporter, Tokio)
            .with_interval(settings.metrics_interval)
            .build();
        let provider = SdkMeterProvider::builder()
            .with_resource(resource.clone())
            .with_reader(reader)
            .build();
        global::set_meter_provider(provider.clone());
        Some(provider)
    } else {
        None
    };

    let logger_provider = if settings.logs {
        let exporter = export::build_log_exporter(&settings, gate.clone())?;
        let provider = SdkLoggerProvider::builder()
            .with_resource(resource)
            .with_log_processor(BatchLogProcessor::builder(exporter, Tokio).build())
            .build();
        Some(provider)
    } else {
        None
    };

    let vmm_forwarder = if service == Service::Worker && (settings.traces || settings.logs) {
        Some(VmmForwarder::start(&settings, node, gate)?)
    } else {
        None
    };

    layered(
        io::stderr,
        &virtax_log(),
        service,
        tracer_provider.as_ref(),
        logger_provider.as_ref(),
    )
    .init();

    Ok(Telemetry {
        tracer_provider,
        meter_provider,
        logger_provider,
        vmm_forwarder,
    })
}

#[cfg(all(test, feature = "otel"))]
mod tests {
    use std::time::{Duration, Instant};

    use opentelemetry::trace::{Tracer as _, TracerProvider as _};
    use opentelemetry_sdk::Resource;
    use opentelemetry_sdk::trace::SdkTracerProvider;
    use opentelemetry_sdk::trace::span_processor_with_async_runtime::BatchSpanProcessor;

    use super::super::config::{ExportSettings, Protocol, SamplerChoice};
    use super::super::export::{self, VmmForwarder, WarnGate};
    use super::Telemetry;
    use crate::telemetry::{BatchKind, VmmBatch};

    #[test]
    fn only_the_programs_that_read_the_host_s_links_quiet_netlink_s_warning() {
        use super::Service;
        for service in [Service::Worker, Service::Speaker] {
            let filter = super::log_filter("info", service).to_string();
            assert!(filter.contains("netlink_packet_route=error"), "{filter}");
        }
        for service in [
            Service::Control,
            Service::Storage,
            Service::Vmm,
            Service::Ingress,
            Service::Console,
        ] {
            let filter = super::log_filter("info", service).to_string();
            assert!(!filter.contains("netlink_packet_route"), "{filter}");
        }
        let named =
            super::log_filter("info,netlink_packet_route=warn", Service::Worker).to_string();
        assert!(!named.contains("netlink_packet_route=error"), "{named}");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_vmm_with_no_instance_id_builds_nothing_to_export() {
        let (handle, providers) = super::vmm_telemetry(None);
        assert!(providers.is_none());
        assert!(!handle.exports());
        let (handle, providers) = super::vmm_telemetry(Some("an-id".to_owned()));
        assert!(providers.is_some());
        assert!(handle.exports());
        tokio::task::spawn_blocking(move || handle.shutdown())
            .await
            .expect("the vmm's telemetry shuts down");
    }

    #[test]
    fn a_process_the_system_gives_no_random_bytes_has_no_instance_id_rather_than_a_shared_one() {
        assert_eq!(
            super::instance_id_with(|_| Err(getrandom::Error::UNSUPPORTED)),
            None
        );
        let one = super::instance_id_with(getrandom::fill).expect("an id");
        let other = super::instance_id_with(getrandom::fill).expect("an id");
        assert_ne!(one, other);
        assert_eq!(one.len(), 36);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn shutdown_ends_within_its_deadline_when_the_collector_never_answers() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("listen");
        let at = listener.local_addr().expect("address");
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((stream, _)) = listener.accept().await {
                held.push(stream);
            }
        });
        let settings = ExportSettings {
            endpoint: url::Url::parse(&format!("http://{at}")).expect("url"),
            protocol: Protocol::Grpc,
            headers: Default::default(),
            traces: true,
            metrics: false,
            logs: true,
            sampler: SamplerChoice::AlwaysOn,
            metrics_interval: Duration::from_secs(60),
            resource: Default::default(),
        };
        let gate = WarnGate::default();
        let tracer_provider = SdkTracerProvider::builder()
            .with_resource(Resource::builder_empty().build())
            .with_span_processor(
                BatchSpanProcessor::builder(
                    export::build_span_exporter(&settings, gate.clone()).expect("exporter"),
                    opentelemetry_sdk::runtime::Tokio,
                )
                .build(),
            )
            .build();
        tracer_provider.tracer("test").in_span("waiting", |_| {});
        let (forwarder, forwarding) =
            VmmForwarder::start(&settings, Some("worker-1"), gate).expect("forwarder");
        for _ in 0..4 {
            forwarder.submit(VmmBatch {
                kind: BatchKind::Traces,
                bytes: Vec::new(),
            });
        }
        let telemetry = Telemetry {
            tracer_provider: Some(tracer_provider),
            meter_provider: None,
            logger_provider: None,
            vmm_forwarder: Some((forwarder, forwarding)),
        };
        let started = Instant::now();
        tokio::task::spawn_blocking(move || telemetry.shutdown_within(Duration::from_millis(500)))
            .await
            .expect("shut down");
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "took {:?}",
            started.elapsed()
        );
    }
}
