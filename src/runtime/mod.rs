//! Thin imperative shell around the pure-step engine (ADR 0001 §2, §5, §6).
//!
//! Owns OS sockets, `Door`/`Live`, serialized FIFO workers, dedicated OS sampler thread,
//! per-instance `inputs-*.jsonl` logging, opt-in OTLP-JSON trace export, monthly
//! `events-YYYY-MM.jsonl` persistence, and signal handling. Contains zero scheduling logic.
pub mod fifo;
pub mod http_status;
mod kill_handle;
pub mod replay;
pub mod sampler;
mod trace_file;

use std::collections::{HashMap, VecDeque};
use std::fs::{File, OpenOptions};
use std::io::{self, Write};
use std::net::{Shutdown, SocketAddr};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::io::{AsFd, AsRawFd};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::engine::effect::{Effect, EventRecord, build_http_status};
use crate::engine::types::{ConnId, EngineConfig, OpId, ProcKey, RunId, UserId, WatcherId};
use crate::engine::wire::{
    ClientFrame, LeaveOutcome, SampleRoot, ServerFrame, TermSignal, WireKind, WirePacket,
    parse_client_line,
};
use crate::engine::world::ServerLifecycle;
use crate::engine::{self, EngineState};
use crate::fdpass::FdLines;
use crate::{events, identity, snapshot};

use self::fifo::FifoManager;
use self::http_status::StatusHttpServer;
use self::replay::InputLogWriter;
use self::sampler::{ContainerVmProbe, MemCeiling, Sampler};

const MAX_BATCH: usize = 64;
const CLIENT_WRITE_TIMEOUT: Duration = Duration::from_millis(100);
const RECENT_EVENTS_CAP: usize = 20;

/// Error returned by `runtime::serve`.
#[derive(Debug)]
pub enum ServeError {
    /// Another server already holds `<sock>.lock` (exit 75).
    AlreadyRunning(String),
    Io(io::Error),
}

impl std::fmt::Display for ServeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::AlreadyRunning(msg) => f.write_str(msg),
            Self::Io(e) => write!(f, "{e}"),
        }
    }
}

impl From<io::Error> for ServeError {
    fn from(e: io::Error) -> Self {
        Self::Io(e)
    }
}

enum RuntimeMsg {
    Opened {
        conn: ConnId,
        peer: Option<ProcKey>,
        user: Option<UserId>,
        stream: UnixStream,
    },
    Wire(WireKind),
}

enum SamplerMsg {
    Sample(SampleJob),
    ProbeContainerVm(OpId),
    #[cfg(target_os = "linux")]
    RegisterTaskTwin(ProcKey, sampler::RootfulTwinTracker),
}

struct SampleJob {
    op: OpId,
    roots: Vec<SampleRoot>,
    run_pids: Vec<RunId>,
    sample_daemon_mem: bool,
    task_cgroups: Vec<(crate::engine::types::OwnerId, String)>,
}

/// Validated kill handles, by the task connection that passed them (ADR 0002 §4).
type KillHandles = Arc<Mutex<HashMap<ConnId, kill_handle::KillHandle>>>;

fn now_wall_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

/// Runs the nicely server event loop on `sock`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn serve(
    config: EngineConfig,
    sock: PathBuf,
    runtime_dir: PathBuf,
    system: bool,
    state_dir: PathBuf,
    log_path: Option<PathBuf>,
    status_http: Option<SocketAddr>,
    ceiling: Option<MemCeiling>,
    container_vm: ContainerVmProbe,
    daemon_cgroups: crate::config::DaemonCgroups,
) -> Result<(), ServeError> {
    let _trace_file = trace_file::install();

    if system {
        // Whatever the service's umask: the identity beside the socket and the event record are
        // group-readable and nothing the server writes is group-writable (ADR 0002 §3, §7, §12).
        unsafe { libc::umask(0o027) };
    }
    std::fs::create_dir_all(&runtime_dir)?;
    // System mode (ADR 0002 §3): the service's group is the access list.
    let dir_mode = if system { 0o750 } else { 0o700 };
    std::fs::set_permissions(&runtime_dir, PermissionsExt::from_mode(dir_mode))?;
    if let Some(parent) = sock.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)?;
        // The socket's directory is the group's too, wherever the FIFOs live.
        if system {
            std::fs::set_permissions(parent, PermissionsExt::from_mode(dir_mode))?;
        }
    }

    // One server per socket: exclusive non-blocking flock held for life.
    let mut lock = OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(sock.with_extension("lock"))?;
    if unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
        return Err(ServeError::AlreadyRunning(format!(
            "a server is already running on {}",
            sock.display()
        )));
    }
    lock.set_len(0)?;
    write!(lock, "{}", std::process::id())?;
    if system {
        crate::events::prune(
            &state_dir,
            now_wall_ms(),
            crate::events::SYSTEM_RETENTION_DAYS,
        );
    }
    if cfg!(target_os = "linux") {
        thread::spawn(crate::wrapper::sweep_stale_slices);
    }

    let _ = std::fs::remove_file(&sock);

    let mut debug_log = log_path
        .map(|p| OpenOptions::new().create(true).append(true).open(p))
        .transpose()?;

    let start_mono = Instant::now();
    let start_wall = now_wall_ms();
    let instance_id = format!("{}-{start_wall}", std::process::id());
    let mut input_log =
        InputLogWriter::new(&state_dir, if system { 0o640 } else { 0o600 }, instance_id);

    let (tx, rx) = mpsc::channel::<RuntimeMsg>();

    // Wire-only bridge for handlers (FIFO, sampler, kill) that only emit `WireKind`.
    let (wire_tx, wire_rx) = mpsc::channel::<WireKind>();
    let kill_handles: KillHandles = Arc::default();
    {
        let tx = tx.clone();
        thread::spawn(move || {
            for wk in wire_rx {
                if tx.send(RuntimeMsg::Wire(wk)).is_err() {
                    return;
                }
            }
        });
    }

    // 1 s ticker thread.
    {
        let wire_tx = wire_tx.clone();
        let sock = sock.clone();
        thread::spawn(move || {
            loop {
                thread::sleep(Duration::from_secs(1));
                let tick = if socket_missing(&sock) {
                    WireKind::TickWithoutSocket
                } else {
                    WireKind::Tick
                };
                if wire_tx.send(tick).is_err() {
                    return;
                }
            }
        });
    }

    // Dedicated sampler worker thread.
    let (sample_tx, sample_rx) = mpsc::channel::<SamplerMsg>();
    {
        let wire_tx = wire_tx.clone();
        thread::spawn(move || {
            let mut sampler = Sampler::new(ceiling, container_vm, daemon_cgroups);
            for msg in sample_rx {
                let wk = match msg {
                    SamplerMsg::Sample(SampleJob {
                        op,
                        roots,
                        run_pids,
                        sample_daemon_mem,
                        task_cgroups,
                    }) => {
                        let sample =
                            sampler.sample(&roots, &run_pids, sample_daemon_mem, &task_cgroups);
                        WireKind::Sampled { op, sample }
                    }
                    SamplerMsg::ProbeContainerVm(op) => {
                        let vm_mem_mb = sampler.probe_container_vm();
                        WireKind::ContainerVmProbed { op, vm_mem_mb }
                    }
                    #[cfg(target_os = "linux")]
                    SamplerMsg::RegisterTaskTwin(peer, tracker) => {
                        sampler.register_task_twin(peer, tracker);
                        continue;
                    }
                };
                if wire_tx.send(wk).is_err() {
                    return;
                }
            }
        });
    }

    // Signal thread for SIGTERM / SIGINT / SIGHUP.
    {
        let wire_tx = wire_tx.clone();
        let mut signals =
            signal_hook::iterator::Signals::new([libc::SIGTERM, libc::SIGINT, libc::SIGHUP])?;
        thread::spawn(move || {
            for sig in signals.forever() {
                let signal = match sig {
                    libc::SIGINT => TermSignal::SigInt,
                    _ => TermSignal::SigTerm,
                };
                if wire_tx.send(WireKind::Signal { signal }).is_err() {
                    return;
                }
            }
        });
    }

    let host = crate::short_hostname().unwrap_or_else(|| "unknown".into());
    let mut state = EngineState::new(config, start_wall);
    let mut status_http_server = match status_http.map(|addr| {
        let initial = serde_json::to_vec(&build_http_status(&state.world, &host))
            .unwrap_or_else(|_| b"{}".to_vec());
        StatusHttpServer::start(addr, initial)
    }) {
        None => None,
        Some(Ok(server)) => Some(server),
        // A supervisor asked for the endpoint, so it must notice its loss; anywhere else,
        // governing without it beats leaving every caller ungoverned.
        Some(Err(e)) if state.world.config.supervised => return Err(e.into()),
        Some(Err(e)) => {
            eprintln!("nicely: warning: {e}; serving without HTTP status");
            state.world.config.status_http_error = Some(e.to_string());
            None
        }
    };

    // A successful connect must already have an identity for cross-version handoff.
    let identity = identity::mine(&sock, state.world.config.supervised)?;
    let door = match identity::write(&identity)
        .and_then(|()| Door::bind(&sock))
        .and_then(|door| {
            if system {
                // Until this, only the server's own user can connect: others retry.
                std::fs::set_permissions(&sock, PermissionsExt::from_mode(0o660))?;
            }
            Ok(door)
        }) {
        Ok(door) => door,
        Err(error) => {
            identity::remove_if_mine(&sock);
            return Err(error.into());
        }
    };

    let governed_floor = (state.world.config.cpus_nominal / 2).max(1);
    let http_note = status_http_server
        .as_ref()
        .map(|s| format!(", status http http://{}/v1/status", s.bound_addr()))
        .unwrap_or_default();
    // The process's own `serve` argv: what the operator or autostart actually passed.
    let argv = std::env::args().skip(2).collect::<Vec<_>>().join(" ");
    let args_source = state
        .world
        .config
        .args_source
        .map_or("unknown", |s| s.as_str());
    eprintln!(
        "nicely: serving {} tokens on {} (sched {}, reserve {}, feedback {}, governed share >= {}, baseline {}{http_note}; args \"{argv}\" from {args_source})",
        state.world.config.cpus_nominal,
        sock.display(),
        state.world.config.sched.as_str(),
        state.world.config.reserve,
        state.world.config.feedback,
        governed_floor,
        state.world.config.baseline
    );

    let received_fifos = fifo::ReceivedFifos::default();
    // Acceptor thread: sends `Opened` BEFORE spawning `client_thread` so connection registration
    // strictly precedes any client frame on the same `ConnId`.
    {
        let received_fifos = received_fifos.clone();
        let tx = tx.clone();
        let door = door.clone();
        let wire_tx = wire_tx.clone();
        let kill_handles = kill_handles.clone();
        thread::spawn(move || {
            let mut next_conn = 0u64;
            loop {
                match door.accept() {
                    Ok((stream, live)) => {
                        next_conn += 1;
                        let conn = ConnId(next_conn);
                        let peer = sampler::peer_proc_key(&stream);
                        let user = sampler::peer_user(&stream);
                        let Ok(reader_stream) = stream.try_clone() else {
                            continue;
                        };
                        if tx
                            .send(RuntimeMsg::Opened {
                                conn,
                                peer,
                                user,
                                stream,
                            })
                            .is_err()
                        {
                            return;
                        }
                        let wtx = wire_tx.clone();
                        let fifos = received_fifos.clone();
                        let handles = kill_handles.clone();
                        thread::spawn(move || {
                            client_reader_thread(
                                conn,
                                reader_stream,
                                peer,
                                user,
                                wtx,
                                &fifos,
                                live,
                                handles,
                            );
                        });
                    }
                    Err(e) => {
                        eprintln!("nicely: accept: {e}");
                        thread::sleep(Duration::from_millis(100));
                    }
                }
            }
        });
    }

    let mut fifo_mgr = FifoManager::new(received_fifos, wire_tx.clone());
    let mut conns: HashMap<ConnId, UnixStream> = HashMap::new();
    let mut watchers: HashMap<WatcherId, mpsc::SyncSender<String>> = HashMap::new();
    let mut recent_events: VecDeque<String> = VecDeque::with_capacity(RECENT_EVENTS_CAP);
    let mut seq = 0u64;
    let mut batch_id = 0u64;
    // Retained open through process exit on a successful atomic `Leave`.
    let mut _held_start_lock: Option<File> = None;
    let mut left_via_effect = false;

    // Emit initial `server_start` record via an empty initial batch or on first step; emitting
    // `Tick`-less startup ensures `events-YYYY-MM.jsonl` records server_start immediately.
    loop {
        let first = match rx.recv() {
            Ok(msg) => msg,
            Err(_) => {
                leave_cleanup(&sock);
                return Ok(());
            }
        };

        batch_id += 1;
        let mono_ms = start_mono.elapsed().as_millis() as u64;
        let wall_ms = now_wall_ms();
        let mut batch: Vec<WirePacket> = Vec::with_capacity(8);
        let mut closed_conns: Vec<ConnId> = Vec::new();

        let mut push_msg = |msg: RuntimeMsg,
                            conns: &mut HashMap<ConnId, UnixStream>,
                            closed_conns: &mut Vec<ConnId>,
                            batch: &mut Vec<WirePacket>| {
            let kind = match msg {
                RuntimeMsg::Opened {
                    conn,
                    peer,
                    user,
                    stream,
                } => {
                    conns.insert(conn, stream);
                    WireKind::ConnOpened { conn, peer, user }
                }
                RuntimeMsg::Wire(wk) => {
                    fifo_mgr.on_wire_result(&wk);
                    if let WireKind::ConnClosed { conn } = &wk {
                        closed_conns.push(*conn);
                    }
                    wk
                }
            };
            seq += 1;
            batch.push(WirePacket {
                seq,
                batch_id,
                mono_ms,
                wall_ms,
                kind,
            });
        };

        push_msg(first, &mut conns, &mut closed_conns, &mut batch);
        while batch.len() < MAX_BATCH {
            match rx.try_recv() {
                Ok(msg) => push_msg(msg, &mut conns, &mut closed_conns, &mut batch),
                Err(_) => break,
            }
        }

        input_log.record_batch(&state, &batch);

        let effects = engine::step_batch(&mut state, &batch);
        if let Some(http) = status_http_server.as_ref()
            && let Ok(bytes) = serde_json::to_vec(&build_http_status(&state.world, &host))
        {
            http.update(bytes);
        }

        for eff in effects {
            let eff_span = tracing::info_span!(
                "runtime.effect",
                batch_id = %batch_id,
                kind = effect_name(&eff),
            );
            let _eff_guard = eff_span.enter();
            match eff {
                Effect::Send { conn, frame } => {
                    #[cfg(target_os = "linux")]
                    if matches!(frame, ServerFrame::GrantTask { .. })
                        && let Some(peer) = state.sessions.conns.get(&conn).and_then(|c| c.peer)
                        && peer.pid > 0
                    {
                        let tracker =
                            sampler::RootfulTwinTracker::new(Path::new("/sys/fs/cgroup"), peer.pid);
                        let _ = sample_tx.send(SamplerMsg::RegisterTaskTwin(peer, tracker));
                    }
                    send_frame(&mut conns, conn, frame);
                }
                Effect::Close { conn } => {
                    if let Some(stream) = conns.remove(&conn) {
                        let _ = stream.shutdown(Shutdown::Both);
                    }
                }
                Effect::Kill {
                    op,
                    target,
                    pgid,
                    leader,
                } => {
                    let wtx = wire_tx.clone();
                    thread::spawn(move || {
                        let killed = safe_kill_pgid(pgid, leader);
                        let _ = wtx.send(WireKind::KillDone { op, target, killed });
                    });
                }
                Effect::KillSlice { op, target, conn } => {
                    let handle = kill_handles.lock().unwrap().remove(&conn);
                    let wtx = wire_tx.clone();
                    thread::spawn(move || {
                        let killed = handle.is_some();
                        if let Some(h) = handle {
                            kill_handle::kill_and_wait(h, |e| {
                                eprintln!(
                                    "nicely: warning: cannot read a closed task's slice ({e}); \
                                     holding its charge and trying again"
                                )
                            });
                        }
                        let _ = wtx.send(WireKind::KillDone { op, target, killed });
                    });
                }
                Effect::DropKillHandle { conn } => {
                    kill_handles.lock().unwrap().remove(&conn);
                }
                Effect::StopSlice { peer } => {
                    if cfg!(target_os = "linux") && peer.pid > 0 {
                        let uid = unsafe { libc::getuid() };
                        let slice_dir =
                            sampler::task_slice_dir(Path::new("/sys/fs/cgroup"), uid, peer.pid);
                        if slice_dir.exists() {
                            thread::spawn(move || crate::wrapper::reap_task_slice(peer));
                        }
                    }
                }
                Effect::MakeFifo {
                    op, lease, conn, ..
                } => {
                    fifo_mgr.make_fifo(op, lease, conn);
                }
                Effect::PutTokens { op, lease, n } => {
                    fifo_mgr.put_tokens(op, lease, n);
                }
                Effect::TakeTokens { op, lease, max } => {
                    fifo_mgr.take_tokens(op, lease, max);
                }
                Effect::CancelTaker { lease } => {
                    fifo_mgr.cancel_taker(lease);
                }
                Effect::RemoveFifo { op, lease } => {
                    fifo_mgr.remove_fifo(op, lease);
                }
                Effect::SampleMachine {
                    op,
                    snapshot_roots,
                    run_pids,
                    sample_daemon_mem,
                    task_cgroups,
                } => {
                    let _ = sample_tx.send(SamplerMsg::Sample(SampleJob {
                        op,
                        roots: snapshot_roots,
                        run_pids,
                        sample_daemon_mem,
                        task_cgroups,
                    }));
                }
                Effect::ProbeContainerVm { op } => {
                    let _ = sample_tx.send(SamplerMsg::ProbeContainerVm(op));
                }
                Effect::Record { record } => {
                    append_event_record(&state_dir, &record);
                }
                Effect::DebugLog { line } => {
                    if let Some(f) = debug_log.as_mut() {
                        let _ = writeln!(f, "{line}");
                    }
                }
                Effect::Warn { line } => {
                    eprintln!("{line}");
                }
                Effect::Publish { line } => {
                    if line.starts_with("{\"event\":") {
                        if recent_events.len() == RECENT_EVENTS_CAP {
                            recent_events.pop_front();
                        }
                        recent_events.push_back(line.clone());
                    }
                    watchers.retain(|_, tx| match tx.try_send(line.clone()) {
                        Ok(()) | Err(mpsc::TrySendError::Full(_)) => true,
                        Err(mpsc::TrySendError::Disconnected(_)) => false,
                    });
                }
                Effect::StartWatch {
                    watcher,
                    conn,
                    initial_snapshot,
                } => {
                    if let Some(stream) = conns.get(&conn).and_then(|s| s.try_clone().ok()) {
                        let (wtx, wrx) = mpsc::sync_channel::<String>(64);
                        if let Ok(snap_line) =
                            serde_json::to_string(&snapshot::Line::Snapshot(initial_snapshot))
                        {
                            let _ = wtx.try_send(snap_line);
                        }
                        for ev in &recent_events {
                            let _ = wtx.try_send(ev.clone());
                        }
                        watchers.insert(watcher, wtx);
                        thread::spawn(move || {
                            let mut s = stream;
                            for line in wrx {
                                if writeln!(s, "{line}").is_err() {
                                    break;
                                }
                            }
                        });
                    }
                }
                Effect::Leave {
                    op,
                    requester,
                    missing_socket_only,
                } => {
                    let attempt = if missing_socket_only {
                        try_leave_after_socket_loss(&sock, &door)
                    } else {
                        try_leave_atomic(&sock, &door)
                    };
                    match attempt {
                        LeaveAttempt::Left(held) => {
                            _held_start_lock = held;
                            left_via_effect = true;
                            if let Some(mut http) = status_http_server.take() {
                                http.stop();
                            }
                            if let Some(conn) = requester {
                                send_frame(&mut conns, conn, ServerFrame::Bye);
                            }
                            let _ = wire_tx.send(WireKind::LeaveResult {
                                op,
                                outcome: LeaveOutcome::Left,
                            });
                        }
                        LeaveAttempt::Busy => {
                            if let Some(conn) = requester {
                                send_frame(&mut conns, conn, ServerFrame::Busy);
                            }
                            let _ = wire_tx.send(WireKind::LeaveResult {
                                op,
                                outcome: LeaveOutcome::Busy,
                            });
                        }
                        LeaveAttempt::RestoreFailed(error) => {
                            if let Some(conn) = requester {
                                send_frame(&mut conns, conn, ServerFrame::Busy);
                            }
                            let _ = wire_tx.send(WireKind::LeaveResult {
                                op,
                                outcome: LeaveOutcome::RestoreFailed { error },
                            });
                        }
                    }
                }
            }
        }

        for conn in closed_conns {
            conns.remove(&conn);
            fifo_mgr.forget(conn);
        }

        if state.world.lifecycle == ServerLifecycle::Exited {
            if left_via_effect {
                left_identity(&sock);
            } else {
                leave_cleanup(&sock);
            }
            // A wrapper waiting on `<sock>.start` spawns a replacement as soon as it gets it, so
            // the port and `<sock>.lock` must already be free by then (#124).
            drop(status_http_server);
            drop(lock);
            drop(_held_start_lock);
            return Ok(());
        }
    }
}

fn send_frame(conns: &mut HashMap<ConnId, UnixStream>, conn: ConnId, frame: ServerFrame) {
    let Some(stream) = conns.get_mut(&conn) else {
        return;
    };
    let deadline = Instant::now() + CLIENT_WRITE_TIMEOUT;
    let wire = frame.to_wire();
    let mut remaining = wire.as_bytes();
    while !remaining.is_empty() {
        let timeout = deadline.saturating_duration_since(Instant::now());
        if timeout.is_zero() || stream.set_write_timeout(Some(timeout)).is_err() {
            break;
        }
        match stream.write(remaining) {
            Ok(0) => break,
            Ok(n) => remaining = &remaining[n..],
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(_) => break,
        }
    }
    if !remaining.is_empty() {
        // Wakes the reader, which reports EOF through the normal connection path.
        let _ = stream.shutdown(Shutdown::Both);
        conns.remove(&conn);
    }
}

fn effect_name(eff: &Effect) -> &'static str {
    match eff {
        Effect::Send { .. } => "send",
        Effect::Close { .. } => "close",
        Effect::Kill { .. } => "kill",
        Effect::StopSlice { .. } => "stop_slice",
        Effect::KillSlice { .. } => "kill_slice",
        Effect::DropKillHandle { .. } => "drop_kill_handle",
        Effect::MakeFifo { .. } => "make_fifo",
        Effect::PutTokens { .. } => "put_tokens",
        Effect::TakeTokens { .. } => "take_tokens",
        Effect::CancelTaker { .. } => "cancel_taker",
        Effect::RemoveFifo { .. } => "remove_fifo",
        Effect::SampleMachine { .. } => "sample_machine",
        Effect::ProbeContainerVm { .. } => "probe_container_vm",
        Effect::Record { .. } => "record",
        Effect::DebugLog { .. } => "debug_log",
        Effect::Warn { .. } => "warn",
        Effect::Publish { .. } => "publish",
        Effect::StartWatch { .. } => "start_watch",
        Effect::Leave { .. } => "leave",
    }
}

#[allow(clippy::too_many_arguments)]
fn client_reader_thread(
    conn: ConnId,
    stream: UnixStream,
    peer: Option<ProcKey>,
    user: Option<UserId>,
    wire_tx: mpsc::Sender<WireKind>,
    received_fifos: &fifo::ReceivedFifos,
    live: Live,
    kill_handles: KillHandles,
) {
    let mut live = Some(live);
    // Read while the client surely lives, for its PGID report.
    let peer_depth = peer.and_then(|p| sampler::pid_ns_depth(p.pid));
    let mut reader = FdLines::new(stream);
    while let Some(line) = reader.next_line() {
        let mut frame = parse_client_line(&line, identity::PROTOCOL, |want, class| {
            let (peer_pgid, ancestors, pgrp_leader_parent) = sampler::observe_req_ancestry(peer);
            crate::engine::wire::ReqObservation {
                want,
                class,
                peer,
                peer_pgid,
                ancestors,
                pgrp_leader_parent,
            }
        });
        if let ClientFrame::Pgid {
            pgid,
            leader_start_time,
        } = frame
        {
            // The client's numbers may be another pid namespace's: only a group led by its own
            // child, found from the kernel, is kept, under its host pid and start time. Any other
            // is dropped, never signalled.
            let leader = peer.and_then(|p| {
                sampler::own_child_group_leader(p, peer_depth, pgid, leader_start_time)
            });
            frame = match leader {
                Some(leader) => ClientFrame::Pgid {
                    pgid: leader.pid,
                    leader_start_time: Some(leader.start_time),
                },
                None => ClientFrame::Unknown,
            };
        }
        // A descriptor is kept only as a REQ's jobserver FIFO or a KILL_HANDLE's slice kill
        // file; any other is closed here.
        let fds = reader.take_fds();
        if matches!(frame, ClientFrame::Req(_)) {
            let checked = match fds.as_slice() {
                [fd] => crate::fdpass::check_fifo(fd.as_fd(), user),
                _ => Err(format!("REQ came with {} descriptors, not 1", fds.len())),
            };
            match checked {
                Ok(()) => {
                    let fd = fds.into_iter().next().expect("one descriptor");
                    received_fifos.lock().unwrap().insert(conn, fd);
                }
                Err(reason) => {
                    eprintln!("nicely: refused a lease's jobserver FIFO: {reason}");
                    frame = ClientFrame::FifoRefused { reason };
                }
            }
        } else if let ClientFrame::KillHandle { slice, .. } = &frame {
            // Checked from the descriptor alone, and kept here: only the outcome is a frame.
            let checked = match <[_; 1]>::try_from(fds) {
                Ok([fd]) => kill_handle::validate(fd, user, peer.map(|p| p.pid), slice),
                Err(fds) => Err(format!(
                    "KILL_HANDLE came with {} descriptors, not 1",
                    fds.len()
                )),
            };
            let (cgroup, refused) = match checked {
                Ok(handle) => match kill_handles.lock().unwrap().entry(conn) {
                    std::collections::hash_map::Entry::Occupied(_) => {
                        (None, Some("a second kill handle".into()))
                    }
                    std::collections::hash_map::Entry::Vacant(v) => {
                        let dir = handle.dir.display().to_string();
                        v.insert(handle);
                        (Some(dir), None)
                    }
                },
                Err(why) => (None, Some(why)),
            };
            frame = ClientFrame::KillHandle {
                slice: slice.clone(),
                cgroup,
                refused,
            };
        }
        if matches!(frame, ClientFrame::Watch | ClientFrame::ShutdownIfIdle) {
            // Watchers and SHUTDOWN_IF_IDLE callers do not keep an idle server alive.
            live.take();
        }
        if wire_tx.send(WireKind::Frame { conn, frame }).is_err() {
            return;
        }
    }
    let _ = wire_tx.send(WireKind::ConnClosed { conn });
}

fn append_event_record(dir: &Path, record: &EventRecord) {
    let Ok(mut line) = serde_json::to_string(record) else {
        return;
    };
    line.push('\n');
    let path = events::month_path(dir, record.t_ms());
    let _ = std::fs::create_dir_all(dir).and_then(|_| {
        OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)?
            .write_all(line.as_bytes())
    });
}

/// Safely signals `pgid` with `SIGTERM` followed by `SIGCONT` (so stopped processes wake and
/// handle `SIGTERM`), validating the `leader` `ProcKey` to prevent killing a recycled PID; refuses
/// without one.
fn safe_kill_pgid(pgid: i32, leader: Option<ProcKey>) -> bool {
    // Only a group whose leader's start time is known: a bare number may be another's group.
    let Some(expected) = leader.filter(|l| pgid > 0 && l.pid == pgid) else {
        return false;
    };
    if sampler::proc_key_of(expected.pid).map(|k| k.start_time) != Some(expected.start_time) {
        return false;
    }
    #[cfg(target_os = "linux")]
    {
        // Linux 6.9+ race-free `pidfd_send_signal(PIDFD_SIGNAL_PROCESS_GROUP)` with fallback.
        let pidfd = unsafe { libc::syscall(libc::SYS_pidfd_open, pgid as libc::c_int, 0u32) };
        if pidfd >= 0 {
            let ok = sampler::proc_key_of(expected.pid).map(|k| k.start_time)
                == Some(expected.start_time);
            let sent = if ok {
                let rc = unsafe {
                    libc::syscall(
                        libc::SYS_pidfd_send_signal,
                        pidfd as libc::c_int,
                        libc::SIGTERM,
                        std::ptr::null::<libc::siginfo_t>(),
                        libc::PIDFD_SIGNAL_PROCESS_GROUP,
                    )
                };
                if rc == 0 {
                    // Wake stopped group members so queued SIGTERM is delivered immediately.
                    let _ = unsafe {
                        libc::syscall(
                            libc::SYS_pidfd_send_signal,
                            pidfd as libc::c_int,
                            libc::SIGCONT,
                            std::ptr::null::<libc::siginfo_t>(),
                            libc::PIDFD_SIGNAL_PROCESS_GROUP,
                        )
                    };
                    Some(true)
                } else {
                    let err = io::Error::last_os_error().raw_os_error();
                    if matches!(err, Some(libc::EINVAL) | Some(libc::ENOSYS)) {
                        None // older kernel: fall back to killpg
                    } else {
                        Some(false)
                    }
                }
            } else {
                Some(false)
            };
            unsafe { libc::close(pidfd as libc::c_int) };
            if let Some(res) = sent {
                return res;
            }
        }
    }
    let ok = unsafe { libc::killpg(pgid, libc::SIGTERM) == 0 };
    if ok {
        unsafe { libc::killpg(pgid, libc::SIGCONT) };
    }
    ok
}

fn leave_cleanup(sock: &Path) {
    let _ = std::fs::remove_file(sock);
    left_identity(sock);
}

fn left_identity(sock: &Path) {
    identity::remove_if_mine(sock);
    eprintln!("nicely: server exiting");
}

/// The server's socket and who is on it. Connections are accepted only under `gate`, so a check
/// under it sees every client: accepted and not yet closed (`live`), or still in the backlog.
pub(crate) struct Door {
    listener: UnixListener,
    gate: Mutex<()>,
    live: AtomicUsize,
}

/// An accepted connection, counted until it's dropped.
pub(crate) struct Live(Arc<Door>);

impl Drop for Live {
    fn drop(&mut self) {
        self.0.live.fetch_sub(1, Ordering::SeqCst);
    }
}

impl Door {
    pub(crate) fn bind(sock: &Path) -> io::Result<Arc<Door>> {
        let listener = UnixListener::bind(sock)
            .map_err(|e| io::Error::new(e.kind(), format!("bind {}: {e}", sock.display())))?;
        // Accepting polls first, so it never blocks while holding the gate.
        listener.set_nonblocking(true)?;
        Ok(Arc::new(Door {
            listener,
            gate: Mutex::new(()),
            live: AtomicUsize::new(0),
        }))
    }

    /// Whether a connection is waiting in the backlog, within `ms` (-1: until one is).
    fn waiting(&self, ms: i32) -> bool {
        let mut p = libc::pollfd {
            fd: self.listener.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        unsafe { libc::poll(&mut p, 1, ms) > 0 && p.revents & libc::POLLIN != 0 }
    }

    /// Waits for a client and accepts it.
    pub(crate) fn accept(self: &Arc<Self>) -> io::Result<(UnixStream, Live)> {
        loop {
            self.waiting(-1);
            let _g = self.gate.lock().unwrap();
            match self.listener.accept() {
                Ok((stream, _)) => {
                    // macOS hands the listener's O_NONBLOCK on to the connection.
                    stream.set_nonblocking(false)?;
                    self.live.fetch_add(1, Ordering::SeqCst);
                    return Ok((stream, Live(self.clone())));
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                Err(e) => return Err(e),
            }
        }
    }

    /// No client connected, and none waiting to be.
    pub(crate) fn quiet(&self) -> bool {
        let _g = self.gate.lock().unwrap();
        self.live.load(Ordering::SeqCst) == 0 && !self.waiting(0)
    }
}

pub(crate) enum LeaveAttempt {
    Left(Option<File>),
    Busy,
    RestoreFailed(String),
}

fn socket_missing(sock: &Path) -> bool {
    std::fs::symlink_metadata(sock).is_err_and(|e| e.kind() == io::ErrorKind::NotFound)
}

fn try_leave_after_socket_loss(sock: &Path, door: &Door) -> LeaveAttempt {
    // A wrapper may be holding the start lock while waiting for us to release the server lock.
    // The missing path prevents new connects. Leave any replacement path untouched.
    if socket_missing(sock) && door.quiet() {
        LeaveAttempt::Left(None)
    } else {
        LeaveAttempt::Busy
    }
}

/// Leaves the socket only if nobody is on it or about to be, moving the socket aside under the
/// start lock before checking `Door` (ADR 0001 §2, preserving v0.5.0's atomic race-free exit).
pub(crate) fn try_leave_atomic(sock: &Path, door: &Door) -> LeaveAttempt {
    let start = File::create(sock.with_extension("start")).ok();
    if let Some(f) = &start
        && unsafe { libc::flock(f.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0
    {
        return LeaveAttempt::Busy;
    }
    let aside = sock.with_extension("leaving");
    match std::fs::rename(sock, &aside) {
        Ok(()) if !door.quiet() => match std::fs::rename(&aside, sock) {
            Ok(()) => LeaveAttempt::Busy,
            Err(e) => LeaveAttempt::RestoreFailed(format!("restore socket: {e}")),
        },
        Ok(()) => {
            let _ = std::fs::remove_file(&aside);
            LeaveAttempt::Left(start)
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            if door.quiet() {
                LeaveAttempt::Left(start)
            } else {
                LeaveAttempt::Busy
            }
        }
        Err(_) => LeaveAttempt::Busy,
    }
}
