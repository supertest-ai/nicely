//! Layer 1 — Session & Frame projection.
//! Converts raw Layer 0 `WirePacket`s into strongly typed `DomainFact`s.
//! Role binding happens once per connection; cross-role frames cannot reach Layer 2.
use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::engine::types::{ConnId, LeaseId, OpId, OwnerId, ProcKey, TaskId, UserId, WatcherId};
use crate::engine::wire::{
    ClientFrame, LeaveOutcome, MachineSample, RawNested, ReqObservation, WantFrame, WireKind,
    WirePacket,
};

/// Connection role fixed by the first role-binding frame on a connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ConnRole {
    Unbound,
    Task(TaskId),
    Lease(LeaseId),
    Watcher(WatcherId),
    Status,
    ShutdownIfIdle,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConnEntry {
    pub role: ConnRole,
    pub peer: Option<ProcKey>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user: Option<UserId>,
}

/// Layer 1 carried state: active connections and monotonic entity ID allocators.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionState {
    pub conns: BTreeMap<ConnId, ConnEntry>,
    pub next_task_id: u64,
    pub next_lease_id: u64,
    pub next_watcher_id: u64,
    pub rejected_frames: u64,
}

impl SessionState {
    pub fn new() -> Self {
        Self {
            conns: BTreeMap::new(),
            next_task_id: 1,
            next_lease_id: 1,
            next_watcher_id: 1,
            rejected_frames: 0,
        }
    }

    /// Number of open connections that keep the server from idle-exiting.
    /// Watchers (`WATCH`) and `SHUTDOWN_IF_IDLE` requesters are exempt (v0.5.0 contract).
    pub fn non_exempt_count(&self) -> usize {
        self.conns
            .values()
            .filter(|c| !matches!(c.role, ConnRole::Watcher(_) | ConnRole::ShutdownIfIdle))
            .count()
    }

    #[cfg(test)]
    pub fn role_of(&self, conn: ConnId) -> Option<ConnRole> {
        self.conns.get(&conn).map(|c| c.role)
    }
}

/// Strongly typed domain facts emitted by Layer 1 and consumed by Layer 2 (`WorldState`).
/// Never re-queued onto the outer FIFO.
#[derive(Clone, Debug, PartialEq)]
pub enum DomainFact {
    TaskArrived {
        task: TaskId,
        conn: ConnId,
        peer: Option<ProcKey>,
        user: Option<UserId>,
        want: Box<WantFrame>,
    },
    TaskPgid {
        task: TaskId,
        pgid: i32,
        leader_start_time: Option<u64>,
    },
    TaskDone {
        task: TaskId,
    },
    TaskCpu {
        task: TaskId,
        ms: u64,
    },
    TaskPeakMc {
        task: TaskId,
        mc: u64,
    },
    TaskThrottledUsec {
        task: TaskId,
        us: u64,
    },
    TaskContainerPeakMb {
        task: TaskId,
        mb: u64,
    },
    /// Task containers were measured through rootful Docker's root-level slice.
    TaskRootfulTwin {
        task: TaskId,
    },
    /// Task containers in rootful Docker's root-level slice were still running at command exit.
    TaskContainerLeftRunning {
        task: TaskId,
    },
    /// Wrapper terminated a stopped child (`SIGTTIN`/`SIGTTOU`/`SIGSTOP`/`SIGTSTP`).
    TaskStopped {
        task: TaskId,
        sig: String,
    },
    TaskExit {
        task: TaskId,
        rc: i32,
        peak_mb: u64,
    },
    TaskOom {
        task: TaskId,
        grant_mb: usize,
        cap_mb: usize,
        peak_mb: usize,
    },
    TaskClosed {
        task: TaskId,
        conn: ConnId,
    },
    LeaseArrived {
        lease: LeaseId,
        conn: ConnId,
        user: Option<UserId>,
        obs: ReqObservation,
    },
    LeasePgid {
        lease: LeaseId,
        pgid: i32,
        leader_start_time: Option<u64>,
    },
    LeaseDone {
        lease: LeaseId,
    },
    LeaseClosed {
        lease: LeaseId,
        conn: ConnId,
    },
    NestedReported {
        user: Option<UserId>,
        record: RawNested,
    },
    WatcherJoined {
        watcher: WatcherId,
        conn: ConnId,
    },
    WatcherClosed {
        watcher: WatcherId,
        conn: ConnId,
    },
    StatusRequested {
        conn: ConnId,
    },
    /// `SHUTDOWN_IF_IDLE`, or `RETIRE_WHEN_IDLE` when `when_idle`.
    ShutdownIfIdleRequested {
        conn: ConnId,
        when_idle: bool,
    },
    ProtocolError {
        conn: ConnId,
        message: String,
    },
    Tick {
        socket_missing: bool,
    },
    Signal,
    MachineSampled {
        op: OpId,
        sample: Box<MachineSample>,
    },
    ContainerVmProbed {
        op: OpId,
        vm_mem_mb: Option<usize>,
    },
    FifoMade {
        op: OpId,
        lease: LeaseId,
    },
    TokensTaken {
        op: OpId,
        lease: LeaseId,
        n: usize,
    },
    TokensPut {
        op: OpId,
        lease: LeaseId,
        n: usize,
    },
    FifoRemoved {
        op: OpId,
        lease: LeaseId,
    },
    KillDone {
        op: OpId,
        target: OwnerId,
        killed: bool,
    },
    /// A `KILL_HANDLE` frame, on a task's connection (`task`) or any other (`None`: refused).
    KillHandle {
        conn: ConnId,
        task: Option<TaskId>,
        slice: String,
        cgroup: Option<String>,
        refused: Option<String>,
    },
    LeaveResult {
        op: OpId,
        outcome: LeaveOutcome,
    },
    OpFailed {
        op: OpId,
        error: String,
    },
}

/// Projects one Layer 0 `WirePacket` through Layer 1 (`SessionState`) into 0..N `DomainFact`s.
/// `SHUTDOWN_IF_IDLE`, or `RETIRE_WHEN_IDLE` when `when_idle`, on a connection that has said
/// nothing else yet: it becomes a requester, which doesn't keep an idle server up.
fn leave_requested(
    entry: &mut ConnEntry,
    conn: ConnId,
    when_idle: bool,
    rejected_frames: &mut u64,
    out: &mut Vec<DomainFact>,
) {
    if entry.role == ConnRole::Unbound {
        entry.role = ConnRole::ShutdownIfIdle;
        out.push(DomainFact::ShutdownIfIdleRequested { conn, when_idle });
    } else {
        *rejected_frames += 1;
    }
}

pub fn project_wire(
    sessions: &mut SessionState,
    pkt: &WirePacket,
    server_version: &str,
    server_protocol: u32,
    server_pid: u32,
) -> Vec<DomainFact> {
    let mut out = Vec::new();
    match &pkt.kind {
        WireKind::ConnOpened { conn, peer, user } => {
            sessions.conns.insert(
                *conn,
                ConnEntry {
                    role: ConnRole::Unbound,
                    peer: *peer,
                    user: *user,
                },
            );
        }
        WireKind::ConnClosed { conn } => {
            if let Some(entry) = sessions.conns.remove(conn) {
                match entry.role {
                    ConnRole::Task(task) => out.push(DomainFact::TaskClosed { task, conn: *conn }),
                    ConnRole::Lease(lease) => {
                        out.push(DomainFact::LeaseClosed { lease, conn: *conn })
                    }
                    ConnRole::Watcher(watcher) => out.push(DomainFact::WatcherClosed {
                        watcher,
                        conn: *conn,
                    }),
                    ConnRole::Unbound | ConnRole::Status | ConnRole::ShutdownIfIdle => {}
                }
            }
        }
        WireKind::Frame { conn, frame } => {
            let Some(entry) = sessions.conns.get_mut(conn) else {
                sessions.rejected_frames += 1;
                return out;
            };
            match frame {
                // Role-neutral frames (CONTRIBUTING.md + tests/lifecycle.rs:366).
                ClientFrame::Unknown => {}
                ClientFrame::Nested { record } => {
                    out.push(DomainFact::NestedReported {
                        user: entry.user,
                        record: record.clone(),
                    });
                }
                ClientFrame::ProtocolMismatch { client_proto } => {
                    out.push(DomainFact::ProtocolError {
                        conn: *conn,
                        message: format!(
                            "protocol {client_proto} not supported: this server is nicely {server_version} (protocol {server_protocol}); stop it (kill {server_pid}) or use its binary"
                        ),
                    });
                }
                ClientFrame::RunClientTooOld => {
                    out.push(DomainFact::ProtocolError {
                        conn: *conn,
                        message: format!(
                            "protocol not given: nicely run before {min} is not supported by this server, nicely {server_version} (protocol {server_protocol}); use nicely {min} or later",
                            min = crate::identity::RUN_MIN_CLIENT_VERSION
                        ),
                    });
                }
                ClientFrame::FifoRefused { reason } => {
                    out.push(DomainFact::ProtocolError {
                        conn: *conn,
                        message: format!("jobserver FIFO refused: {reason}"),
                    });
                }
                ClientFrame::BadRequest => {
                    out.push(DomainFact::ProtocolError {
                        conn: *conn,
                        message: "bad request".into(),
                    });
                }
                // Role-binding frames: valid only while Unbound.
                ClientFrame::Want(want) => {
                    if entry.role == ConnRole::Unbound {
                        let task = TaskId(sessions.next_task_id);
                        sessions.next_task_id += 1;
                        entry.role = ConnRole::Task(task);
                        out.push(DomainFact::TaskArrived {
                            task,
                            conn: *conn,
                            peer: entry.peer,
                            user: entry.user,
                            want: want.clone(),
                        });
                    } else {
                        sessions.rejected_frames += 1;
                    }
                }
                ClientFrame::Req(obs) => {
                    if entry.role == ConnRole::Unbound {
                        let lease = LeaseId(sessions.next_lease_id);
                        sessions.next_lease_id += 1;
                        entry.role = ConnRole::Lease(lease);
                        let mut obs = obs.clone();
                        if obs.peer.is_none() {
                            obs.peer = entry.peer;
                        }
                        out.push(DomainFact::LeaseArrived {
                            lease,
                            conn: *conn,
                            user: entry.user,
                            obs,
                        });
                    } else {
                        sessions.rejected_frames += 1;
                    }
                }
                ClientFrame::Watch => {
                    if entry.role == ConnRole::Unbound {
                        let watcher = WatcherId(sessions.next_watcher_id);
                        sessions.next_watcher_id += 1;
                        entry.role = ConnRole::Watcher(watcher);
                        out.push(DomainFact::WatcherJoined {
                            watcher,
                            conn: *conn,
                        });
                    } else {
                        sessions.rejected_frames += 1;
                    }
                }
                ClientFrame::Status => {
                    if entry.role == ConnRole::Unbound {
                        entry.role = ConnRole::Status;
                        out.push(DomainFact::StatusRequested { conn: *conn });
                    } else {
                        sessions.rejected_frames += 1;
                    }
                }
                ClientFrame::ShutdownIfIdle | ClientFrame::RetireWhenIdle => {
                    let when_idle = matches!(frame, ClientFrame::RetireWhenIdle);
                    let rejected = &mut sessions.rejected_frames;
                    leave_requested(entry, *conn, when_idle, rejected, &mut out);
                }
                // Role-specific frames: strictly typed by connection role.
                ClientFrame::Pgid {
                    pgid,
                    leader_start_time,
                } => match entry.role {
                    ConnRole::Task(task) => out.push(DomainFact::TaskPgid {
                        task,
                        pgid: *pgid,
                        leader_start_time: *leader_start_time,
                    }),
                    ConnRole::Lease(lease) => out.push(DomainFact::LeasePgid {
                        lease,
                        pgid: *pgid,
                        leader_start_time: *leader_start_time,
                    }),
                    _ => sessions.rejected_frames += 1,
                },
                ClientFrame::KillHandle {
                    slice,
                    cgroup,
                    refused,
                } => out.push(DomainFact::KillHandle {
                    conn: *conn,
                    task: match entry.role {
                        ConnRole::Task(task) => Some(task),
                        _ => None,
                    },
                    slice: slice.clone(),
                    cgroup: cgroup.clone(),
                    refused: refused.clone(),
                }),
                ClientFrame::Done => match entry.role {
                    ConnRole::Task(task) => out.push(DomainFact::TaskDone { task }),
                    ConnRole::Lease(lease) => out.push(DomainFact::LeaseDone { lease }),
                    _ => sessions.rejected_frames += 1,
                },
                ClientFrame::Cpu { ms } => match entry.role {
                    ConnRole::Task(task) => out.push(DomainFact::TaskCpu { task, ms: *ms }),
                    _ => sessions.rejected_frames += 1,
                },
                ClientFrame::PeakMc { mc } => match entry.role {
                    ConnRole::Task(task) => out.push(DomainFact::TaskPeakMc { task, mc: *mc }),
                    _ => sessions.rejected_frames += 1,
                },
                ClientFrame::ThrottledUsec { us } => match entry.role {
                    ConnRole::Task(task) => {
                        out.push(DomainFact::TaskThrottledUsec { task, us: *us })
                    }
                    _ => sessions.rejected_frames += 1,
                },
                ClientFrame::ContainerPeakMb { mb } => match entry.role {
                    ConnRole::Task(task) => {
                        out.push(DomainFact::TaskContainerPeakMb { task, mb: *mb })
                    }
                    _ => sessions.rejected_frames += 1,
                },
                ClientFrame::RootfulTwin => match entry.role {
                    ConnRole::Task(task) => out.push(DomainFact::TaskRootfulTwin { task }),
                    _ => sessions.rejected_frames += 1,
                },
                ClientFrame::ContainerLeftRunning => match entry.role {
                    ConnRole::Task(task) => out.push(DomainFact::TaskContainerLeftRunning { task }),
                    _ => sessions.rejected_frames += 1,
                },
                ClientFrame::Stopped { sig } => match entry.role {
                    ConnRole::Task(task) => out.push(DomainFact::TaskStopped {
                        task,
                        sig: sig.clone(),
                    }),
                    ConnRole::Lease(_) => {}
                    _ => sessions.rejected_frames += 1,
                },
                ClientFrame::Exit { rc, peak_mb } => match entry.role {
                    ConnRole::Task(task) => out.push(DomainFact::TaskExit {
                        task,
                        rc: *rc,
                        peak_mb: *peak_mb,
                    }),
                    _ => sessions.rejected_frames += 1,
                },
                ClientFrame::Oom {
                    grant_mb,
                    cap_mb,
                    peak_mb,
                } => match entry.role {
                    ConnRole::Task(task) => out.push(DomainFact::TaskOom {
                        task,
                        grant_mb: *grant_mb,
                        cap_mb: *cap_mb,
                        peak_mb: *peak_mb,
                    }),
                    _ => sessions.rejected_frames += 1,
                },
            }
        }
        WireKind::Tick | WireKind::TickWithoutSocket => out.push(DomainFact::Tick {
            socket_missing: matches!(&pkt.kind, WireKind::TickWithoutSocket),
        }),
        WireKind::Signal { .. } => out.push(DomainFact::Signal),
        WireKind::Sampled { op, sample } => out.push(DomainFact::MachineSampled {
            op: *op,
            sample: sample.clone(),
        }),
        WireKind::ContainerVmProbed { op, vm_mem_mb } => out.push(DomainFact::ContainerVmProbed {
            op: *op,
            vm_mem_mb: *vm_mem_mb,
        }),
        WireKind::FifoMade { op, lease } => out.push(DomainFact::FifoMade {
            op: *op,
            lease: *lease,
        }),
        WireKind::TokensTaken { op, lease, n } => out.push(DomainFact::TokensTaken {
            op: *op,
            lease: *lease,
            n: *n,
        }),
        WireKind::TokensPut { op, lease, n } => out.push(DomainFact::TokensPut {
            op: *op,
            lease: *lease,
            n: *n,
        }),
        WireKind::FifoRemoved { op, lease } => out.push(DomainFact::FifoRemoved {
            op: *op,
            lease: *lease,
        }),
        WireKind::KillDone { op, target, killed } => out.push(DomainFact::KillDone {
            op: *op,
            target: *target,
            killed: *killed,
        }),
        WireKind::LeaveResult { op, outcome } => out.push(DomainFact::LeaveResult {
            op: *op,
            outcome: outcome.clone(),
        }),
        WireKind::OpFailed { op, error } => out.push(DomainFact::OpFailed {
            op: *op,
            error: error.clone(),
        }),
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::types::PriorityClass;
    use crate::pool::Want;

    fn pkt(kind: WireKind) -> WirePacket {
        WirePacket {
            seq: 1,
            batch_id: 1,
            mono_ms: 100,
            wall_ms: 1_700_000_000_000,
            kind,
        }
    }

    #[test]
    fn nested_and_unknown_before_want_do_not_bind_connection_role() {
        let mut s = SessionState::new();
        let c = ConnId(1);
        project_wire(
            &mut s,
            &pkt(WireKind::ConnOpened {
                conn: c,
                peer: None,
                user: None,
            }),
            "0.5.0",
            1,
            42,
        );
        let f1 = project_wire(
            &mut s,
            &pkt(WireKind::Frame {
                conn: c,
                frame: ClientFrame::Unknown,
            }),
            "0.5.0",
            1,
            42,
        );
        assert!(f1.is_empty());
        assert_eq!(s.role_of(c), Some(ConnRole::Unbound));

        let mut fields = serde_json::Map::new();
        fields.insert("task".into(), "inner".into());
        let f2 = project_wire(
            &mut s,
            &pkt(WireKind::Frame {
                conn: c,
                frame: ClientFrame::Nested {
                    record: RawNested { fields },
                },
            }),
            "0.5.0",
            1,
            42,
        );
        assert!(matches!(f2.as_slice(), [DomainFact::NestedReported { .. }]));
        assert_eq!(s.role_of(c), Some(ConnRole::Unbound));

        let f3 = project_wire(
            &mut s,
            &pkt(WireKind::Frame {
                conn: c,
                frame: ClientFrame::Want(Box::new(WantFrame {
                    want: Want {
                        cpu_min: 1,
                        cpu_max: 1,
                        mem_per_worker: 0,
                        mem_fixed: 0,
                        mem_cap: None,
                    },
                    class: PriorityClass::Background,
                    est_ms: 0,
                    group: "g".into(),
                    task: "t".into(),
                    run: String::new(),
                    thread: None,
                    task_id: None,
                    tags: Default::default(),
                    repo: None,
                    pid: None,
                    enforce: None,
                    hist_mb: None,
                    hist_cores: None,
                    hist_cap: None,
                    hist_peak_mc: None,
                    model: vec![],
                    wait_updates: false,
                    container_mem_mb: 0,
                    container_mem_per_worker_mb: 0,
                    unmeasured: false,
                    share: None,
                    docker_declared: None,
                    unscoped: false,
                    arrived_ms: None,
                })),
            }),
            "0.5.0",
            1,
            42,
        );
        assert!(matches!(f3.as_slice(), [DomainFact::TaskArrived { .. }]));
        assert_eq!(s.role_of(c), Some(ConnRole::Task(TaskId(1))));
    }

    #[test]
    fn cpu_frame_on_lease_connection_is_rejected_at_layer_1() {
        let mut s = SessionState::new();
        let c = ConnId(1);
        project_wire(
            &mut s,
            &pkt(WireKind::ConnOpened {
                conn: c,
                peer: None,
                user: None,
            }),
            "0.5.0",
            1,
            42,
        );
        project_wire(
            &mut s,
            &pkt(WireKind::Frame {
                conn: c,
                frame: ClientFrame::Req(ReqObservation {
                    want: 1,
                    class: PriorityClass::Gate,
                    peer: None,
                    peer_pgid: None,
                    ancestors: vec![],
                    pgrp_leader_parent: None,
                    mem_fixed_mb: 0,
                    mem_per_worker_mb: 0,
                    task: String::new(),
                }),
            }),
            "0.5.0",
            1,
            42,
        );
        assert_eq!(s.role_of(c), Some(ConnRole::Lease(LeaseId(1))));

        let res = project_wire(
            &mut s,
            &pkt(WireKind::Frame {
                conn: c,
                frame: ClientFrame::Cpu { ms: 500 },
            }),
            "0.5.0",
            1,
            42,
        );
        assert!(res.is_empty());
        assert_eq!(s.rejected_frames, 1);
    }

    #[test]
    fn watchers_and_shutdown_requesters_are_exempt_from_non_exempt_count() {
        let mut s = SessionState::new();
        for id in 1..=3 {
            project_wire(
                &mut s,
                &pkt(WireKind::ConnOpened {
                    conn: ConnId(id),
                    peer: None,
                    user: None,
                }),
                "0.5.0",
                1,
                42,
            );
        }
        assert_eq!(s.non_exempt_count(), 3);
        project_wire(
            &mut s,
            &pkt(WireKind::Frame {
                conn: ConnId(1),
                frame: ClientFrame::Watch,
            }),
            "0.5.0",
            1,
            42,
        );
        project_wire(
            &mut s,
            &pkt(WireKind::Frame {
                conn: ConnId(2),
                frame: ClientFrame::ShutdownIfIdle,
            }),
            "0.5.0",
            1,
            42,
        );
        assert_eq!(s.non_exempt_count(), 1);
    }
}
