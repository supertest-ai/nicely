//! Append OTLP-JSON step and effect spans to the configured local trace file.
use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::os::unix::fs::OpenOptionsExt;
use std::path::PathBuf;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Metadata, Subscriber};

const MAX_LINE_BYTES: usize = 64 * 1024;

struct ActiveSpan {
    name: &'static str,
    trace_id: String,
    span_id: String,
    parent_span_id: String,
    start_unix_ns: u128,
    attrs: Vec<(String, String)>,
}

struct AttrVisitor<'a>(&'a mut Vec<(String, String)>);

impl tracing::field::Visit for AttrVisitor<'_> {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        let mut s = format!("{value:?}");
        if s.len() > 256 {
            s.truncate(256);
        }
        self.0.push((field.name().to_string(), s));
    }

    fn record_u64(&mut self, field: &tracing::field::Field, value: u64) {
        self.0.push((field.name().to_string(), value.to_string()));
    }

    fn record_i64(&mut self, field: &tracing::field::Field, value: i64) {
        self.0.push((field.name().to_string(), value.to_string()));
    }

    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        let s = if value.len() > 256 {
            &value[..256]
        } else {
            value
        };
        self.0.push((field.name().to_string(), s.to_string()));
    }
}

/// Minimal OTLP-JSON file subscriber activated only when `NICELY_OTEL_TRACES_FILE` is set.
pub struct OtlpFileSubscriber {
    file: Mutex<File>,
    next_id: AtomicU64,
    trace_prefix: u64,
    spans: Mutex<HashMap<u64, ActiveSpan>>,
    current: Mutex<Vec<u64>>,
}

impl OtlpFileSubscriber {
    pub fn try_install_from_env() -> bool {
        let Some(path) = std::env::var_os("NICELY_OTEL_TRACES_FILE") else {
            return false;
        };
        let path = PathBuf::from(path);
        if path.as_os_str().is_empty() {
            return false;
        }
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            let _ = std::fs::create_dir_all(parent);
        }
        let Ok(file) = OpenOptions::new()
            .create(true)
            .append(true)
            .mode(0o600)
            .open(&path)
        else {
            return false;
        };
        let trace_prefix = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(1, |d| d.as_nanos() as u64);
        let sub = Self {
            file: Mutex::new(file),
            next_id: AtomicU64::new(1),
            trace_prefix,
            spans: Mutex::new(HashMap::new()),
            current: Mutex::new(Vec::new()),
        };
        tracing::subscriber::set_global_default(sub).is_ok()
    }
}

fn unix_ns() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos())
}

impl Subscriber for OtlpFileSubscriber {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        metadata.is_span() && matches!(metadata.name(), "engine.step" | "runtime.effect")
    }

    fn new_span(&self, attrs: &Attributes<'_>) -> Id {
        let raw_id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let mut fields = Vec::new();
        attrs.record(&mut AttrVisitor(&mut fields));

        let parent_raw = self.current.lock().ok().and_then(|st| st.last().copied());
        let (trace_id, parent_span_id) = parent_raw
            .and_then(|pid| {
                self.spans
                    .lock()
                    .ok()
                    .and_then(|m| m.get(&pid).map(|p| (p.trace_id.clone(), p.span_id.clone())))
            })
            .unwrap_or_else(|| {
                (
                    format!("{:016x}{:016x}", self.trace_prefix, raw_id),
                    String::new(),
                )
            });

        let span = ActiveSpan {
            name: attrs.metadata().name(),
            trace_id,
            span_id: format!("{raw_id:016x}"),
            parent_span_id,
            start_unix_ns: unix_ns(),
            attrs: fields,
        };
        if let Ok(mut map) = self.spans.lock() {
            map.insert(raw_id, span);
        }
        Id::from_u64(raw_id)
    }

    fn record(&self, span: &Id, values: &Record<'_>) {
        if let Ok(mut map) = self.spans.lock()
            && let Some(s) = map.get_mut(&span.into_u64())
        {
            values.record(&mut AttrVisitor(&mut s.attrs));
        }
    }

    fn record_follows_from(&self, _span: &Id, _follows: &Id) {}

    fn event(&self, _event: &Event<'_>) {}

    fn enter(&self, span: &Id) {
        if let Ok(mut st) = self.current.lock() {
            st.push(span.into_u64());
        }
    }

    fn exit(&self, span: &Id) {
        if let Ok(mut st) = self.current.lock()
            && let Some(pos) = st.iter().rposition(|&x| x == span.into_u64())
        {
            st.remove(pos);
        }
    }

    fn try_close(&self, id: Id) -> bool {
        let Some(span) = self
            .spans
            .lock()
            .ok()
            .and_then(|mut m| m.remove(&id.into_u64()))
        else {
            return true;
        };
        let end_ns = unix_ns();
        let attrs: Vec<serde_json::Value> = span
            .attrs
            .into_iter()
            .map(|(k, v)| {
                serde_json::json!({
                    "key": k,
                    "value": { "stringValue": v }
                })
            })
            .collect();
        let payload = serde_json::json!({
            "resourceSpans": [{
                "resource": {
                    "attributes": [{
                        "key": "service.name",
                        "value": { "stringValue": "nicely" }
                    }]
                },
                "scopeSpans": [{
                    "scope": { "name": "nicely.engine" },
                    "spans": [{
                        "traceId": span.trace_id,
                        "spanId": span.span_id,
                        "parentSpanId": span.parent_span_id,
                        "name": span.name,
                        "startTimeUnixNano": span.start_unix_ns.to_string(),
                        "endTimeUnixNano": end_ns.to_string(),
                        "attributes": attrs,
                    }]
                }]
            }]
        });
        if let Ok(line) = serde_json::to_string(&payload)
            && line.len() <= MAX_LINE_BYTES
            && let Ok(mut f) = self.file.lock()
        {
            let _ = writeln!(f, "{line}");
        }
        true
    }
}
