//! Export completed spans as OTLP JSON lines to the configured local file.
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::os::unix::fs::OpenOptionsExt;
use std::sync::Mutex;

use opentelemetry::trace::TracerProvider;
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::transform::common::tonic::ResourceAttributesWithSchema;
use opentelemetry_proto::transform::trace::tonic::group_spans_by_resource_and_scope;
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::error::{OTelSdkError, OTelSdkResult};
use opentelemetry_sdk::trace::{SdkTracerProvider, SpanData, SpanExporter};
use tracing::subscriber::DefaultGuard;
use tracing_subscriber::{Layer, filter::filter_fn, prelude::*};

const MAX_LINE_BYTES: usize = 64 * 1024;

pub(super) fn install() -> Option<DefaultGuard> {
    let path = std::env::var_os("NICELY_OTEL_TRACES_FILE")?;
    if path.is_empty() {
        return None;
    }
    let path = std::path::Path::new(&path);
    if let Some(parent) = path.parent().filter(|dir| !dir.as_os_str().is_empty()) {
        std::fs::create_dir_all(parent).ok()?;
    }
    let file = OpenOptions::new()
        .create(true)
        .append(true)
        .mode(0o600)
        .open(path)
        .ok()?;
    let provider = SdkTracerProvider::builder()
        .with_resource(
            Resource::builder_empty()
                .with_service_name("nicely")
                .build(),
        )
        .with_simple_exporter(TraceFile {
            file: Mutex::new(file),
            resource: ResourceAttributesWithSchema::default(),
        })
        .build();
    let layer = tracing_opentelemetry::layer()
        .with_tracer(provider.tracer("nicely.engine"))
        .with_location(false)
        .with_target(false)
        .with_threads(false)
        .with_tracked_inactivity(false)
        .with_filter(filter_fn(|meta| {
            meta.is_span() && matches!(meta.name(), "engine.step" | "runtime.effect")
        }));
    Some(tracing::subscriber::set_default(
        tracing_subscriber::registry().with(layer),
    ))
}

#[derive(Debug)]
struct TraceFile {
    file: Mutex<File>,
    resource: ResourceAttributesWithSchema,
}

impl SpanExporter for TraceFile {
    fn set_resource(&mut self, resource: &Resource) {
        self.resource = resource.into();
    }

    async fn export(&self, spans: Vec<SpanData>) -> OTelSdkResult {
        let export_error =
            |error: &dyn std::fmt::Display| OTelSdkError::InternalFailure(error.to_string());
        let mut line = serde_json::to_vec(&ExportTraceServiceRequest {
            resource_spans: group_spans_by_resource_and_scope(spans, &self.resource),
        })
        .map_err(|e| export_error(&e))?;
        if line.len() <= MAX_LINE_BYTES {
            line.push(b'\n');
            self.file
                .lock()
                .map_err(|e| export_error(&e))?
                .write_all(&line)
                .map_err(|e| export_error(&e))?;
        }
        Ok(())
    }
}
