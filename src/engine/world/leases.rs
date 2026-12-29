use super::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ImplicitSlot {
    SelfHeld,
    LentTo(LeaseId),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum LeasePhase {
    Waiting,
    Opening { op: OpId, target_tokens: usize },
    SetupPut { op: OpId, target_tokens: usize },
    Active,
    Closing(ClosingState),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClosingState {
    pub awaiting_make_fifo: Option<OpId>,
    pub awaiting_puts: BTreeSet<OpId>,
    pub awaiting_remove_fifo: Option<OpId>,
    pub awaiting_kill: Option<OpId>,
    pub awaiting_eof: bool,
    pub teardown_tokens: Vec<(TokenSource, usize)>,
    #[serde(rename = "holds_own_implicit")]
    pub holds_owner_slot: bool,
}

impl ClosingState {
    pub fn is_settled(&self) -> bool {
        self.awaiting_make_fifo.is_none()
            && self.awaiting_puts.is_empty()
            && self.awaiting_remove_fifo.is_none()
            && self.awaiting_kill.is_none()
            && !self.awaiting_eof
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum TokenSource {
    BorrowedFrom(OwnerId),
    PoolRoot(LeaseId),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum TakePurpose {
    ReclaimToPool,
    RestoreToOwner,
    TransferToChild { child: LeaseId },
    FundChildImplicit { child: LeaseId },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct LeaseState {
    pub id: LeaseId,
    pub conn: ConnId,
    pub seq: u64,
    pub want: usize,
    pub class: PriorityClass,
    pub arrival_mono_ms: u64,
    pub arrival_wall_ms: u64,
    pub peer: Option<ProcKey>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user: Option<UserId>,
    pub pgid: Option<i32>,
    pub leader_start_time: Option<u64>,
    pub phase: LeasePhase,
    pub owner: Option<OwnerId>,
    pub implicit: ImplicitSlot,
    pub issued_explicit: usize,
    pub lent_bytes: BTreeMap<LeaseId, usize>,
    pub lent_implicit_from_explicit: BTreeSet<LeaseId>,
    pub local_queue: VecDeque<LeaseId>,
    pub root_charge_mc: u64,
    pub done: bool,
    pub cancelled: bool,
    pub eof: bool,
    pub grant_sent: bool,
    pub taker_armed: Option<OpId>,
    #[serde(default)]
    pub mem_fixed_mb: usize,
    #[serde(default)]
    pub mem_per_worker_mb: usize,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub task: String,
}

impl LeaseState {
    #[allow(clippy::too_many_arguments)]
    pub fn arrived(
        id: LeaseId,
        conn: ConnId,
        seq: u64,
        user: Option<UserId>,
        owner: Option<OwnerId>,
        obs: &crate::engine::wire::ReqObservation,
        arrival_mono_ms: u64,
        arrival_wall_ms: u64,
    ) -> Self {
        Self {
            id,
            conn,
            seq,
            want: obs.want,
            class: obs.class,
            arrival_mono_ms,
            arrival_wall_ms,
            peer: obs.peer,
            user,
            pgid: None,
            leader_start_time: None,
            phase: LeasePhase::Waiting,
            owner,
            implicit: ImplicitSlot::SelfHeld,
            issued_explicit: 0,
            lent_bytes: BTreeMap::new(),
            lent_implicit_from_explicit: BTreeSet::new(),
            local_queue: VecDeque::new(),
            root_charge_mc: 0,
            done: false,
            cancelled: false,
            eof: false,
            grant_sent: false,
            taker_armed: None,
            mem_fixed_mb: if owner.is_none() { obs.mem_fixed_mb } else { 0 },
            mem_per_worker_mb: if owner.is_none() {
                obs.mem_per_worker_mb
            } else {
                0
            },
            task: obs.task.clone(),
        }
    }

    pub fn mem_at(&self, tokens: usize) -> usize {
        if tokens == 0 {
            return 0;
        }
        self.mem_fixed_mb
            .saturating_add(tokens.saturating_mul(self.mem_per_worker_mb))
    }

    pub fn reserved_mem_mb(&self) -> usize {
        self.mem_at((self.root_charge_mc / 1000) as usize)
    }

    pub fn tokens_fitting_mem(&self, held: usize, free_mem: usize) -> usize {
        let room = free_mem.saturating_add(self.mem_at(held));
        match self.mem_per_worker_mb {
            0 if self.mem_fixed_mb <= room => usize::MAX,
            0 => 0,
            pw => room
                .checked_sub(self.mem_fixed_mb)
                .map_or(0, |r| (r / pw).saturating_sub(held)),
        }
    }

    pub fn is_active(&self) -> bool {
        matches!(self.phase, LeasePhase::Active)
    }

    pub fn is_closing(&self) -> bool {
        matches!(self.phase, LeasePhase::Closing(_))
    }

    pub fn is_waiting(&self) -> bool {
        matches!(self.phase, LeasePhase::Waiting)
    }

    pub fn is_eligible_owner(&self) -> bool {
        self.is_active() && !self.done && !self.cancelled
    }

    pub fn held_tokens(&self) -> usize {
        if self.is_waiting() || self.is_closing() {
            0
        } else {
            1 + self.issued_explicit
        }
    }
}

impl WorldState {
    pub fn queued_demand(&self) -> (usize, u64) {
        let tasks = self.tasks.values().filter(|t| t.grant.is_none());
        let leases = self
            .leases
            .values()
            .filter(|l| l.is_waiting() && l.owner.is_none());
        (tasks.map(|t| t.arrival_mono_ms))
            .chain(leases.map(|l| l.arrival_mono_ms))
            .fold((0, 0), |(n, oldest), a| {
                (n + 1, oldest.max(self.now_mono_ms.saturating_sub(a)))
            })
    }

    pub fn lease_mem_mb(&self) -> usize {
        self.leases.values().map(LeaseState::reserved_mem_mb).sum()
    }

    pub fn begin_close_lease(&mut self, lease: LeaseId, cancelled: bool, delta: &mut WorldDelta) {
        let Some(l) = self.leases.get(&lease) else {
            return;
        };
        if l.is_closing() {
            if cancelled && !l.cancelled {
                self.propagate_cancel_to_closing(lease, delta);
            }
            return;
        }

        for other in self.tasks.values_mut() {
            if other.past_head == Some(QueueId::Lease(lease)) {
                other.past_head = None;
            }
        }

        let old_phase = l.phase.clone();
        let owner = l.owner;
        let implicit = l.implicit;
        let issued_explicit = l.issued_explicit;
        let lent_bytes = l.lent_bytes.clone();
        let lent_implicit_from_explicit = l.lent_implicit_from_explicit.clone();
        let local_queue: Vec<LeaseId> = l.local_queue.iter().copied().collect();
        let pgid = l.pgid;
        let leader_start = l.leader_start_time;
        let eof = l.eof;
        let taker_armed = l.taker_armed;
        let root_charge_mc = l.root_charge_mc;

        if taker_armed.is_some() {
            delta.immediate_cancel_takers.push(lease);
        }

        if matches!(old_phase, LeasePhase::Waiting) {
            if let Some(owner_id) = owner {
                match owner_id {
                    OwnerId::Lease(plid) => {
                        if let Some(pl) = self.leases.get_mut(&plid) {
                            pl.local_queue.retain(|&id| id != lease);
                        }
                    }
                    OwnerId::Task(ptid) => {
                        if let Some(pt) = self.tasks.get_mut(&ptid) {
                            pt.local_queue.retain(|&id| id != lease);
                        }
                    }
                }
            }
            self.leases.remove(&lease);
            self.repay_debt();
            return;
        }

        let mut all_children: BTreeSet<LeaseId> = BTreeSet::new();
        if let ImplicitSlot::LentTo(g) = implicit {
            all_children.insert(g);
        }
        all_children.extend(lent_implicit_from_explicit.iter().copied());
        all_children.extend(lent_bytes.keys().copied());
        for (&clid, cl) in &self.leases {
            if cl.owner == Some(OwnerId::Lease(lease)) && cl.is_closing() {
                all_children.insert(clid);
            }
        }

        let mut holds_owner_slot = false;
        match owner {
            Some(OwnerId::Lease(parent_id)) => {
                let parent_held_implicit = self
                    .leases
                    .get(&parent_id)
                    .is_some_and(|p| p.implicit == ImplicitSlot::LentTo(lease));
                let parent_funded_explicit = self
                    .leases
                    .get(&parent_id)
                    .is_some_and(|p| p.lent_implicit_from_explicit.contains(&lease));

                match implicit {
                    ImplicitSlot::SelfHeld => {
                        holds_owner_slot = parent_held_implicit || parent_funded_explicit;
                    }
                    ImplicitSlot::LentTo(g) => {
                        if let Some(p) = self.leases.get_mut(&parent_id) {
                            if parent_held_implicit {
                                p.implicit = ImplicitSlot::LentTo(g);
                            } else if parent_funded_explicit {
                                p.lent_implicit_from_explicit.remove(&lease);
                                p.lent_implicit_from_explicit.insert(g);
                            }
                        }
                        if let Some(gl) = self.leases.get_mut(&g) {
                            gl.owner = Some(OwnerId::Lease(parent_id));
                        }
                    }
                }

                for &ch in &all_children {
                    if let Some(cl) = self.leases.get_mut(&ch) {
                        cl.owner = Some(OwnerId::Lease(parent_id));
                        if let LeasePhase::Closing(ref mut ch_cs) = cl.phase {
                            for (src, _) in &mut ch_cs.teardown_tokens {
                                if *src == TokenSource::BorrowedFrom(OwnerId::Lease(lease)) {
                                    *src = TokenSource::BorrowedFrom(OwnerId::Lease(parent_id));
                                }
                            }
                        }
                    }
                }
                if let Some(p) = self.leases.get_mut(&parent_id) {
                    for (&ch, &bytes) in &lent_bytes {
                        *p.lent_bytes.entry(ch).or_default() += bytes;
                    }
                    for &ch in &lent_implicit_from_explicit {
                        p.lent_implicit_from_explicit.insert(ch);
                    }
                    p.lent_bytes.remove(&lease);
                    if !holds_owner_slot {
                        p.lent_implicit_from_explicit.remove(&lease);
                    }
                    for w in local_queue {
                        p.local_queue.push_back(w);
                    }
                }
                for w in &self
                    .leases
                    .get(&parent_id)
                    .map(|p| p.local_queue.clone())
                    .unwrap_or_default()
                {
                    if let Some(wl) = self.leases.get_mut(w)
                        && wl.owner == Some(OwnerId::Lease(lease))
                    {
                        wl.owner = Some(OwnerId::Lease(parent_id));
                    }
                }
                for op in self.pending_ops.values_mut() {
                    match op {
                        PendingOp::PutTokens { source, .. }
                            if *source == TokenSource::BorrowedFrom(OwnerId::Lease(lease)) =>
                        {
                            *source = TokenSource::BorrowedFrom(OwnerId::Lease(parent_id));
                        }
                        PendingOp::TakeTokens {
                            accounting_owner, ..
                        } if *accounting_owner == lease => {
                            *accounting_owner = parent_id;
                        }
                        _ => {}
                    }
                }
            }
            Some(OwnerId::Task(task_id)) => {
                let old_source = TokenSource::BorrowedFrom(OwnerId::Lease(lease));
                let new_source = TokenSource::BorrowedFrom(OwnerId::Task(task_id));
                if let Some(t) = self.tasks.get_mut(&task_id) {
                    holds_owner_slot = matches!(implicit, ImplicitSlot::SelfHeld);
                    let reserved = t.lent_slots_by_lease.remove(&lease).unwrap_or(0);
                    let mut transferred = 0;
                    for &ch in &all_children {
                        if let Some(cl) = self.leases.get_mut(&ch) {
                            cl.owner = Some(OwnerId::Task(task_id));
                            let ch_holds_implicit = implicit == ImplicitSlot::LentTo(ch)
                                || lent_implicit_from_explicit.contains(&ch);
                            let mut ch_tokens = usize::from(ch_holds_implicit)
                                + lent_bytes.get(&ch).copied().unwrap_or(0);
                            for op in self.pending_ops.values_mut() {
                                if let PendingOp::PutTokens {
                                    target,
                                    source,
                                    requested,
                                    ..
                                } = op
                                    && *target == ch
                                    && *source == old_source
                                {
                                    *source = new_source;
                                    ch_tokens += *requested;
                                }
                            }
                            if let LeasePhase::Closing(ref mut ch_cs) = cl.phase {
                                for (src, n) in &mut ch_cs.teardown_tokens {
                                    if *src == old_source {
                                        *src = new_source;
                                        ch_tokens += *n;
                                    }
                                }
                            }
                            if ch_tokens > 0 {
                                *t.lent_slots_by_lease.entry(ch).or_default() += ch_tokens;
                                transferred += ch_tokens;
                            }
                        }
                    }
                    let retiring = reserved.saturating_sub(transferred);
                    if retiring > 0 {
                        t.lent_slots_by_lease.insert(lease, retiring);
                    }
                    for w in local_queue {
                        t.local_queue.push_back(w);
                        if let Some(wl) = self.leases.get_mut(&w) {
                            wl.owner = Some(OwnerId::Task(task_id));
                        }
                    }
                }
            }
            None => {
                let mut remaining_charge = root_charge_mc;
                for &ch in &all_children {
                    let ch_explicit = lent_bytes.get(&ch).copied().unwrap_or(0);
                    let ch_teardown_tokens: usize = self
                        .leases
                        .get(&ch)
                        .and_then(|cl| match &cl.phase {
                            LeasePhase::Closing(cs) => Some(
                                cs.teardown_tokens
                                    .iter()
                                    .filter(|(s, _)| {
                                        *s == TokenSource::BorrowedFrom(OwnerId::Lease(lease))
                                    })
                                    .map(|(_, n)| *n)
                                    .sum::<usize>(),
                            ),
                            _ => None,
                        })
                        .unwrap_or(0);
                    let ch_pending_puts: usize = self
                        .pending_ops
                        .values()
                        .filter_map(|op| match op {
                            PendingOp::PutTokens {
                                target,
                                source,
                                requested,
                                ..
                            } if *target == ch
                                && *source == TokenSource::BorrowedFrom(OwnerId::Lease(lease)) =>
                            {
                                Some(*requested)
                            }
                            _ => None,
                        })
                        .sum();
                    let ch_holds_implicit = implicit == ImplicitSlot::LentTo(ch)
                        || lent_implicit_from_explicit.contains(&ch);
                    let ch_tokens = usize::from(ch_holds_implicit)
                        + ch_explicit
                        + ch_teardown_tokens
                        + ch_pending_puts;
                    let transfer = ((ch_tokens as u64) * 1000).min(remaining_charge);
                    remaining_charge = remaining_charge.saturating_sub(transfer);
                    if let Some(cl) = self.leases.get_mut(&ch) {
                        cl.owner = None;
                        cl.root_charge_mc = cl.root_charge_mc.saturating_add(transfer);
                        if let LeasePhase::Closing(ref mut ch_cs) = cl.phase {
                            for (src, _) in &mut ch_cs.teardown_tokens {
                                if *src == TokenSource::BorrowedFrom(OwnerId::Lease(lease)) {
                                    *src = TokenSource::PoolRoot(ch);
                                }
                            }
                        }
                    }
                    for op in self.pending_ops.values_mut() {
                        if let PendingOp::PutTokens { target, source, .. } = op
                            && *target == ch
                            && *source == TokenSource::BorrowedFrom(OwnerId::Lease(lease))
                        {
                            *source = TokenSource::PoolRoot(ch);
                        }
                    }
                }
                if let Some(l) = self.leases.get_mut(&lease) {
                    l.root_charge_mc = remaining_charge;
                }
                for w in local_queue {
                    if let Some(wl) = self.leases.get_mut(&w) {
                        wl.owner = None;
                    }
                }
            }
        }

        let awaiting_puts: BTreeSet<OpId> = self
            .pending_ops
            .iter()
            .filter_map(|(&op_id, op)| match op {
                PendingOp::PutTokens { target, .. } if *target == lease => Some(op_id),
                _ => None,
            })
            .collect();

        let mut cs = ClosingState {
            awaiting_make_fifo: None,
            awaiting_puts,
            awaiting_remove_fifo: None,
            awaiting_kill: None,
            awaiting_eof: false,
            teardown_tokens: Vec::new(),
            holds_owner_slot,
        };

        if issued_explicit > 0 {
            let src = match owner {
                Some(o) => TokenSource::BorrowedFrom(o),
                None => TokenSource::PoolRoot(lease),
            };
            cs.teardown_tokens.push((src, issued_explicit));
        }

        match old_phase {
            LeasePhase::Opening { op, .. } => {
                cs.awaiting_make_fifo = Some(op);
            }
            LeasePhase::SetupPut { .. } | LeasePhase::Active => {
                let rm_op = self.alloc_op();
                self.pending_ops
                    .insert(rm_op, PendingOp::RemoveFifo { lease });
                cs.awaiting_remove_fifo = Some(rm_op);
                delta.immediate_remove_fifos.push((rm_op, lease));
            }
            LeasePhase::Waiting | LeasePhase::Closing(_) => unreachable!(),
        }

        if cancelled {
            if let Some(pg) = pgid {
                let leader = leader_start.map(|st| ProcKey {
                    pid: pg,
                    start_time: st,
                });
                let kill_op = self.alloc_op();
                self.pending_ops.insert(
                    kill_op,
                    PendingOp::Kill {
                        target: OwnerId::Lease(lease),
                        pgid: pg,
                        charge_mc: 0,
                        mem_mb: 0,
                        releasable_mem_mb: 0,
                        container_mem_mb: 0,
                        run_alone: false,
                    },
                );
                cs.awaiting_kill = Some(kill_op);
                delta
                    .immediate_kills
                    .push((kill_op, OwnerId::Lease(lease), pg, leader));
            } else if self.leases[&lease].grant_sent && !eof {
                cs.awaiting_eof = true;
            }
        }

        if let Some(l) = self.leases.get_mut(&lease) {
            l.cancelled = l.cancelled || cancelled;
            l.issued_explicit = 0;
            l.lent_bytes.clear();
            l.lent_implicit_from_explicit.clear();
            l.local_queue.clear();
            l.implicit = ImplicitSlot::SelfHeld;
            l.taker_armed = None;
            l.phase = LeasePhase::Closing(cs);
        }

        if cancelled {
            for ch in all_children {
                self.begin_close_lease(ch, true, delta);
            }
        }

        self.try_finalize_closing_lease(lease, delta);
    }

    pub(super) fn propagate_cancel_to_closing(&mut self, lease: LeaseId, delta: &mut WorldDelta) {
        let (pgid, leader_start, grant_sent, eof) = {
            let Some(l) = self.leases.get_mut(&lease) else {
                return;
            };
            l.cancelled = true;
            (l.pgid, l.leader_start_time, l.grant_sent, l.eof)
        };
        if let Some(pg) = pgid {
            let already = matches!(
                self.leases.get(&lease).map(|l| &l.phase),
                Some(LeasePhase::Closing(cs)) if cs.awaiting_kill.is_some()
            );
            if !already {
                let leader = leader_start.map(|st| ProcKey {
                    pid: pg,
                    start_time: st,
                });
                let kill_op = self.alloc_op();
                self.pending_ops.insert(
                    kill_op,
                    PendingOp::Kill {
                        target: OwnerId::Lease(lease),
                        pgid: pg,
                        charge_mc: 0,
                        mem_mb: 0,
                        releasable_mem_mb: 0,
                        container_mem_mb: 0,
                        run_alone: false,
                    },
                );
                if let Some(l) = self.leases.get_mut(&lease)
                    && let LeasePhase::Closing(ref mut cs) = l.phase
                {
                    cs.awaiting_kill = Some(kill_op);
                }
                delta
                    .immediate_kills
                    .push((kill_op, OwnerId::Lease(lease), pg, leader));
            }
        } else if grant_sent
            && !eof
            && let Some(l) = self.leases.get_mut(&lease)
            && let LeasePhase::Closing(ref mut cs) = l.phase
        {
            cs.awaiting_eof = true;
        }
    }

    pub(super) fn try_finalize_closing_lease(&mut self, lease: LeaseId, delta: &mut WorldDelta) {
        let ready = matches!(
            self.leases.get(&lease).map(|l| &l.phase),
            Some(LeasePhase::Closing(cs)) if cs.is_settled()
        );
        if ready {
            let booked = self
                .leases
                .get(&lease)
                .map_or(0, LeaseState::reserved_mem_mb);
            self.record_released_mem(booked);
            if let Some(closed) = self.leases.remove(&lease)
                && let LeasePhase::Closing(cs) = closed.phase
            {
                for (source, n) in cs.teardown_tokens {
                    if matches!(source, TokenSource::BorrowedFrom(_)) {
                        self.return_tokens_to_source(source, n, delta);
                    }
                }
                match closed.owner {
                    Some(OwnerId::Lease(parent_id)) if cs.holds_owner_slot => {
                        let parent_held_implicit = self
                            .leases
                            .get(&parent_id)
                            .is_some_and(|p| p.implicit == ImplicitSlot::LentTo(lease));
                        let parent_funded_explicit = self
                            .leases
                            .get(&parent_id)
                            .is_some_and(|p| p.lent_implicit_from_explicit.contains(&lease));
                        if parent_held_implicit {
                            if let Some(p) = self.leases.get_mut(&parent_id) {
                                p.implicit = ImplicitSlot::SelfHeld;
                            }
                        } else if parent_funded_explicit {
                            if let Some(parent) = self.leases.get_mut(&parent_id) {
                                parent.lent_implicit_from_explicit.remove(&lease);
                            }
                            self.return_tokens_to_source(
                                TokenSource::BorrowedFrom(OwnerId::Lease(parent_id)),
                                1,
                                delta,
                            );
                        }
                    }
                    Some(OwnerId::Task(task_id)) => {
                        if let Some(t) = self.tasks.get_mut(&task_id) {
                            t.lent_slots_by_lease.remove(&lease);
                        }
                    }
                    _ => {}
                }
            }
            self.repay_debt();
        }
    }
}
