//! A build is a normal unmeasured lease. Its remote RUNs have a separate
//! history, so neither the client alone nor an old server can train the model.
mod records;

use crate::wrapper::{history, run_bounded_probe, size_mb};
use clap::Parser;
use records::{Observation, Peak};
use serde::{Deserialize, Serialize};
use std::fs;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::io;
use std::os::unix::process::{CommandExt, ExitStatusExt};

use std::process::Command;
use std::time::{Duration, Instant};

#[derive(Parser)]
#[command(no_binary_name = true)]
struct Build {
    #[arg(long)]
    builder: String,
    #[arg(long)]
    key: String,
    #[arg(long)]
    cpus: std::num::NonZeroUsize,
    #[arg(long, value_parser = |s: &str| size_mb(s).ok_or("expected a memory size"))]
    mem: usize,
    #[arg(long)]
    class: Option<String>,
    #[arg(last = true, required = true)]
    args: Vec<String>,
}

fn available(builder: &str) -> bool {
    let mut cmd = Command::new("docker");
    cmd.args(["buildx", "inspect", builder]);
    let Some(info) = run_bounded_probe(cmd, Instant::now() + Duration::from_secs(3), 65536) else {
        return false;
    };
    let has = |key, value| {
        info.lines().any(|line| {
            line.split_once(':')
                .is_some_and(|(k, v)| k.trim() == key && v.trim() == value)
        })
    };
    has("Driver", "remote")
        && has("Status", "running")
        && has("org.mobyproject.buildkit.worker.executor", "oci")
}

// One bounded file for all keys. History and execution ownership change
// together under the same lock, including for two builds finishing at once.
#[derive(Serialize, Deserialize)]
struct Entry {
    id: u64,
    observation: Option<Observation>,
}

fn load() -> io::Result<Vec<Entry>> {
    match fs::read(crate::state_dir().join("buildkit.json")) {
        Ok(bytes) => Ok(serde_json::from_slice(&bytes)?),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(Vec::new()),
        Err(e) => Err(e),
    }
}

fn record(id: u64, observation: Option<Observation>) -> io::Result<Option<Peak>> {
    let dir = crate::state_dir();
    fs::create_dir_all(&dir)?;
    let lock = fs::File::options()
        .create(true)
        .append(true)
        .open(dir.join("buildkit.lock"))?;
    let until = Instant::now() + Duration::from_millis(200);
    loop {
        match lock.try_lock() {
            Ok(()) => break,
            Err(fs::TryLockError::WouldBlock) if Instant::now() < until => {
                std::thread::sleep(Duration::from_millis(5));
            }
            Err(e) => return Err(e.into()),
        }
    }
    let mut entries = load().unwrap_or_else(|e| {
        eprintln!("nicely build: discarding unreadable history: {e}");
        Vec::new()
    });
    let observation = observation.filter(|new| {
        let stamps: std::collections::HashSet<_> = new.samples.iter().collect();
        stamps.len() == new.samples.len()
            && !entries
                .iter()
                .filter_map(|e| e.observation.as_ref())
                .flat_map(|old| &old.samples)
                .any(|sample| stamps.contains(sample))
    });
    let peak = observation.as_ref().map(|o| o.peak);
    entries.insert(0, Entry { id, observation });
    entries.truncate(512);
    let tmp = tempfile::NamedTempFile::new_in(&dir)?;
    serde_json::to_writer(&tmp, &entries)?;
    tmp.persist(dir.join("buildkit.json"))?;
    Ok(peak)
}

fn booking(id: u64, key: &str, forced: bool) -> Option<(usize, usize)> {
    let entries = load()
        .map_err(|e| eprintln!("nicely build: cannot read history: {e}"))
        .ok()?;
    let mut recent = entries.iter().filter(|e| e.id == id).peekable();
    if recent.peek()?.observation.is_none() {
        eprintln!("nicely build: incomplete last record, using fallback booking");
        return None;
    }
    let peaks = recent.filter_map(|e| e.observation.as_ref()).take(10);
    let mb = peaks.clone().map(|o| o.peak.mb).max()?;
    let mc = peaks.map(|o| o.peak.mc).max()?;
    // The client peaks on image transfer, after execution. During RUN the
    // observed client stayed below 100 MiB (see the soak report).
    let runs = history::load(key);
    let client = runs.iter().filter(|r| r.unmeasured);
    let transfer = client.clone().map(|r| r.mb).max()?;
    let client_mc = client.filter_map(|r| r.peak_mc).max().unwrap_or(0);
    let memory = mb
        .checked_add(128)?
        .max(transfer)
        .checked_mul(5)?
        .div_ceil(4);
    // Forced cold solves vary even with identical inputs and cache mounts.
    let run_mc = if forced {
        mc.checked_mul(11)?.div_ceil(10)
    } else {
        mc
    };
    Some((
        run_mc
            .max(client_mc)
            .div_ceil(1000)
            .max(1)
            .try_into()
            .ok()?,
        memory.try_into().ok()?,
    ))
}

pub(crate) fn main(args: &[String]) -> i32 {
    let Ok(build) = Build::try_parse_from(args) else {
        crate::usage()
    };
    if build.key.is_empty()
        || build.builder.is_empty()
        || build.builder.starts_with('-')
        || build
            .args
            .iter()
            .any(|a| matches!(a.split('=').next(), Some("--builder" | "--metadata-file")))
    {
        eprintln!("nicely build: specify a key and builder once. Nicely owns --metadata-file");
        return 64;
    }
    let mut hash = DefaultHasher::new();
    let forced = build.args.iter().any(|a| {
        matches!(
            a.as_str(),
            "--no-cache" | "--no-cache=true" | "--no-cache-filter"
        ) || a.starts_with("--no-cache-filter=")
    });
    (&build.builder, &build.key, forced).hash(&mut hash);
    let id = hash.finish();
    let enabled = crate::config::current().0;
    let managed = enabled && available(&build.builder);
    if enabled && !managed {
        eprintln!(
            "nicely build: managed OCI builder unavailable, using default builder and fallback booking"
        );
    }
    let (cpus, mb) = managed
        .then(|| booking(id, &build.key, forced))
        .flatten()
        .unwrap_or((build.cpus.get(), build.mem));
    let Ok(exe) = std::env::current_exe() else {
        return 127;
    };
    // Re-enter with ordinary task argv. A handoff to an older supervised
    // server can then run the original client's collector unchanged.
    let mut cmd = Command::new(&exe);
    cmd.args([
        "--unmeasured",
        "--cpus",
        &cpus.to_string(),
        "--mem",
        &mb.to_string(),
        "--key",
        &build.key,
    ]);
    if let Some(class) = build.class {
        cmd.args(["--class", &class]);
    }
    cmd.arg("--");
    if managed {
        cmd.arg(&exe)
            .args(["__buildkit", &id.to_string(), &build.builder]);
    } else {
        cmd.args(["docker", "buildx", "build", "--builder", "default"]);
    }
    let err = cmd.args(build.args).exec();
    eprintln!("nicely build: {err}");
    127
}

fn collect(builder: &str, meta: &std::path::Path) -> Option<Observation> {
    let data: serde_json::Value = serde_json::from_reader(fs::File::open(meta).ok()?).ok()?;
    let mut parts = data["buildx.build.ref"].as_str()?.split('/');
    if parts.next()? != builder || parts.next()?.is_empty() {
        return None;
    }
    let reference = parts.next()?;
    if reference.is_empty()
        || !reference.bytes().all(|b| b.is_ascii_alphanumeric())
        || parts.next().is_some()
    {
        return None;
    }
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut cmd = Command::new("docker");
    cmd.args([
        "buildx",
        "history",
        "inspect",
        "attachment",
        "--builder",
        builder,
        "--type",
        "https://slsa.dev/provenance/v1",
        reference,
    ]);
    let provenance = run_bounded_probe(cmd, deadline, 16 << 20)?;
    // Buildx writes raw progress to stderr. Keep it private and bounded.
    let mut logs = Command::new("/bin/sh");
    logs.args([
        "-c",
        "exec docker buildx history logs --progress rawjson --builder \"$1\" \"$2\" 2>&1",
        "nicely",
        builder,
        reference,
    ]);
    let progress = run_bounded_probe(logs, deadline, 16 << 20)?;
    records::measure(&provenance, &progress)
}

pub(crate) fn execute(args: &[String]) -> i32 {
    let [id, builder, rest @ ..] = args else {
        return 64;
    };
    let Ok(id) = id.parse() else { return 64 };
    let mut cmd = Command::new("docker");
    cmd.args(["buildx", "build", "--builder", builder]);
    let meta = tempfile::tempdir().ok().map(|dir| {
        let file = dir.path().join("metadata.json");
        cmd.arg("--metadata-file").arg(&file);
        (dir, file)
    });
    let status = match cmd.args(rest).status() {
        Ok(status) => status,
        Err(e) => {
            eprintln!("nicely build: {e}");
            return 127;
        }
    };
    let observation = meta
        .as_ref()
        .filter(|_| status.success())
        .and_then(|(_, file)| collect(builder, file));
    match record(id, observation) {
        Ok(Some(p)) => eprintln!("nicely build: RUN peak {} MiB, {} millicores", p.mb, p.mc),
        Ok(None) => eprintln!(
            "nicely build: missing or shared RUN records, using fallback booking next time"
        ),
        Err(e) => eprintln!("nicely build: cannot save booking: {e}"),
    }
    status
        .code()
        .unwrap_or_else(|| 128 + status.signal().unwrap_or(1))
}
