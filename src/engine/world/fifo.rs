//! Settle the results of asynchronous FIFO operations.
use super::*;

impl WorldState {
    pub(super) fn apply_fifo_made(
        &mut self,
        op: OpId,
        lease: LeaseId,
        path: String,
        delta: &mut WorldDelta,
    ) {
        let Some(PendingOp::MakeFifo { tokens, .. }) = self.pending_ops.remove(&op) else {
            // Late FifoMade for an unknown/stale op: still clean up the created FIFO!
            let rm_op = self.alloc_op();
            self.pending_ops.insert(
                rm_op,
                PendingOp::RemoveFifo {
                    lease,
                    path: path.clone(),
                },
            );
            delta.immediate_remove_fifos.push((rm_op, lease, path));
            self.dropped_results += 1;
            return;
        };
        let phase_snap = self
            .leases
            .get(&lease)
            .map(|l| (l.phase.clone(), l.conn, l.owner));
        let Some((phase, conn, owner)) = phase_snap else {
            let rm_op = self.alloc_op();
            self.pending_ops.insert(
                rm_op,
                PendingOp::RemoveFifo {
                    lease,
                    path: path.clone(),
                },
            );
            delta.immediate_remove_fifos.push((rm_op, lease, path));
            return;
        };

        match phase {
            LeasePhase::Closing(_) => {
                // Rule 2: lease disconnected while MakeFifo was unresolved -> suppress GRANT,
                // immediately emit RemoveFifo, and hold charge until FifoRemoved settles.
                let rm_op = self.alloc_op();
                self.pending_ops.insert(
                    rm_op,
                    PendingOp::RemoveFifo {
                        lease,
                        path: path.clone(),
                    },
                );
                if let Some(l) = self.leases.get_mut(&lease)
                    && let LeasePhase::Closing(ref mut cs) = l.phase
                {
                    cs.awaiting_make_fifo = None;
                    cs.fifo_path = Some(path.clone());
                    cs.awaiting_remove_fifo = Some(rm_op);
                }
                delta.immediate_remove_fifos.push((rm_op, lease, path));
            }
            LeasePhase::Opening {
                op: expected_op, ..
            } if expected_op == op => {
                let extra = tokens.saturating_sub(1);
                if extra == 0 {
                    // 1-token lease: no initial PutTokens needed; send GRANT immediately.
                    if let Some(l) = self.leases.get_mut(&lease) {
                        l.phase = LeasePhase::Active { path: path.clone() };
                        l.grant_sent = true;
                    }
                    delta.immediate_grants.push((conn, lease, 1, path));
                } else {
                    // Multi-token lease: enqueue initial PutTokens tracked in pending_ops.
                    let source = match owner {
                        Some(o) => TokenSource::BorrowedFrom(o),
                        None => TokenSource::PoolRoot(lease),
                    };
                    let put_op = self.alloc_op();
                    self.pending_ops.insert(
                        put_op,
                        PendingOp::PutTokens {
                            target: lease,
                            source,
                            requested: extra,
                            is_initial_setup: true,
                        },
                    );
                    if let Some(l) = self.leases.get_mut(&lease) {
                        l.phase = LeasePhase::SetupPut {
                            op: put_op,
                            path,
                            target_tokens: tokens,
                        };
                    }
                    delta.immediate_puts.push((put_op, lease, extra));
                }
            }
            _ => {
                self.dropped_results += 1;
            }
        }
    }

    pub(super) fn apply_tokens_put(
        &mut self,
        op: OpId,
        lease: LeaseId,
        n: usize,
        delta: &mut WorldDelta,
    ) {
        let Some(PendingOp::PutTokens {
            target,
            source,
            requested,
            is_initial_setup,
            ..
        }) = self.pending_ops.get(&op)
        else {
            self.dropped_results += 1;
            return;
        };
        if *target != lease {
            self.dropped_results += 1;
            return;
        }
        let (target, source, requested, is_initial_setup) =
            (*target, *source, *requested, *is_initial_setup);
        self.pending_ops.remove(&op);
        let delivered = n.min(requested);
        let unwritten = requested.saturating_sub(delivered);

        let target_state = self.leases.get(&target).map(|l| l.phase.clone());
        match target_state {
            Some(LeasePhase::SetupPut {
                op: expected_op,
                path,
                ..
            }) if expected_op == op => {
                // Active initial setup completing: credit delivered bytes and send GRANT!
                let granted_tokens = 1 + delivered;
                if let Some(l) = self.leases.get_mut(&target) {
                    l.issued_explicit += delivered;
                    l.phase = LeasePhase::Active { path: path.clone() };
                    l.grant_sent = true;
                    let conn = l.conn;
                    delta
                        .immediate_grants
                        .push((conn, target, granted_tokens, path));
                }
                self.credit_borrow_and_return_unwritten(
                    target, source, delivered, unwritten, delta,
                );
            }
            Some(LeasePhase::Active { .. }) => {
                // Disjoint active branch (includes live spliced/reparented children and promoted roots).
                if let Some(l) = self.leases.get_mut(&target) {
                    l.issued_explicit += delivered;
                }
                if !is_initial_setup || delivered > 0 || unwritten > 0 {
                    self.credit_borrow_and_return_unwritten(
                        target, source, delivered, unwritten, delta,
                    );
                }
            }
            Some(LeasePhase::Closing(_)) => {
                // Disjoint closing branch: do NOT recreate parent.lent_bytes[target]; settle all
                // `requested` bytes into `target`'s closing FIFO teardown ledger.
                if let Some(l) = self.leases.get_mut(&target)
                    && let LeasePhase::Closing(ref mut cs) = l.phase
                {
                    cs.awaiting_puts.remove(&op);
                    cs.teardown_tokens.push((source, requested));
                }
                self.try_finalize_closing_lease(target, delta);
            }
            _ => {
                // Target already retired: return all `requested` bytes to live source/pool.
                self.return_tokens_to_source(source, requested, delta);
            }
        }
    }

    fn credit_borrow_and_return_unwritten(
        &mut self,
        target: LeaseId,
        source: TokenSource,
        delivered: usize,
        unwritten: usize,
        delta: &mut WorldDelta,
    ) {
        match source {
            TokenSource::BorrowedFrom(OwnerId::Lease(owner_lid)) => {
                if delivered > 0
                    && let Some(owner) = self.leases.get_mut(&owner_lid)
                    && owner.is_active()
                {
                    *owner.lent_bytes.entry(target).or_default() += delivered;
                }
                if unwritten > 0 {
                    self.return_tokens_to_source(source, unwritten, delta);
                }
            }
            TokenSource::BorrowedFrom(OwnerId::Task(task)) => {
                if unwritten > 0
                    && let Some(slots) = self
                        .tasks
                        .get_mut(&task)
                        .and_then(|t| t.legacy_children.get_mut(&target))
                {
                    *slots = slots.saturating_sub(unwritten);
                }
            }
            TokenSource::PoolRoot(root_lid) => {
                if unwritten > 0 {
                    if let Some(l) = self.leases.get_mut(&root_lid) {
                        l.root_charge_mc =
                            l.root_charge_mc.saturating_sub((unwritten as u64) * 1000);
                    }
                    self.repay_debt();
                }
            }
        }
    }

    fn debit_lease_lend(&mut self, owner: OwnerId, child: LeaseId, n: usize) {
        if let OwnerId::Lease(parent) = owner
            && let Some(parent) = self.leases.get_mut(&parent)
            && let Some(bytes) = parent.lent_bytes.get_mut(&child)
        {
            *bytes = bytes.saturating_sub(n);
            if *bytes == 0 {
                parent.lent_bytes.remove(&child);
            }
        }
    }

    pub(crate) fn reclaim_lease_tokens(&mut self, mut lease: LeaseId, n: usize) {
        while let Some(owner) = self.leases.get(&lease).and_then(|l| l.owner) {
            match owner {
                OwnerId::Lease(parent) => {
                    self.debit_lease_lend(owner, lease, n);
                    lease = parent;
                }
                OwnerId::Task(task) => {
                    if let Some(slots) = self
                        .tasks
                        .get_mut(&task)
                        .and_then(|t| t.legacy_children.get_mut(&lease))
                    {
                        *slots = slots.saturating_sub(n);
                    }
                    return;
                }
            }
        }
        if let Some(root) = self.leases.get_mut(&lease) {
            root.root_charge_mc = root.root_charge_mc.saturating_sub((n as u64) * 1000);
        }
        self.repay_debt();
    }

    pub(crate) fn restore_fifo_tokens(&mut self, lease: LeaseId, n: usize) -> OpId {
        let source = self.leases[&lease]
            .owner
            .map_or(TokenSource::PoolRoot(lease), |owner| {
                // These tokens were already counted as delivered to this subtree. Move that
                // reservation back into the write so only the delivered bytes are credited again.
                self.debit_lease_lend(owner, lease, n);
                TokenSource::BorrowedFrom(owner)
            });
        let op = self.alloc_op();
        self.pending_ops.insert(
            op,
            PendingOp::PutTokens {
                target: lease,
                source,
                requested: n,
                is_initial_setup: false,
            },
        );
        op
    }

    pub(super) fn return_tokens_to_source(
        &mut self,
        mut source: TokenSource,
        n: usize,
        delta: &mut WorldDelta,
    ) {
        if n == 0 {
            return;
        }
        loop {
            match source {
                TokenSource::BorrowedFrom(OwnerId::Lease(lease)) => {
                    let Some(owner) = self.leases.get(&lease) else {
                        return;
                    };
                    if owner.is_active() && !owner.done && !owner.cancelled {
                        delta
                            .taken_for_routing
                            .push((lease, TakePurpose::RestoreToOwner, n));
                        return;
                    }
                    if let Some(parent) = owner.owner {
                        self.debit_lease_lend(parent, lease, n);
                        source = TokenSource::BorrowedFrom(parent);
                    } else {
                        source = TokenSource::PoolRoot(lease);
                    }
                }
                TokenSource::BorrowedFrom(OwnerId::Task(_)) => return,
                TokenSource::PoolRoot(lease) => {
                    self.reclaim_lease_tokens(lease, n);
                    return;
                }
            }
        }
    }

    pub(super) fn apply_tokens_taken(
        &mut self,
        op: OpId,
        lease: LeaseId,
        n: usize,
        delta: &mut WorldDelta,
    ) {
        let Some(PendingOp::TakeTokens {
            accounting_owner,
            purpose,
            ..
        }) = self.pending_ops.remove(&op)
        else {
            self.dropped_results += 1;
            return;
        };
        let active_fifo = match self.leases.get_mut(&lease) {
            Some(l) if !l.is_closing() => {
                l.issued_explicit = l.issued_explicit.saturating_sub(n);
                if l.taker_armed == Some(op) {
                    l.taker_armed = None;
                }
                true
            }
            Some(l) => {
                // Lease is already closing: teardown (`FifoRemoved`) owns its remaining charge.
                if l.taker_armed == Some(op) {
                    l.taker_armed = None;
                }
                false
            }
            None => false,
        };
        if n == 0 || !active_fifo {
            return;
        }
        match purpose {
            TakePurpose::ReclaimToPool => {
                self.reclaim_lease_tokens(lease, n);
            }
            TakePurpose::TransferToChild { .. }
            | TakePurpose::FundChildImplicit { .. }
            | TakePurpose::RestoreToOwner => {
                // Keep `n` bytes charged as unassigned in-transit tokens so Layer 3 evaluates
                // projected subtree holdings (`current_held + in_transit`) against queue demand
                // before routing (ADR §3 queue-first settlement!).
                delta.taken_for_routing.push((accounting_owner, purpose, n));
            }
        }
    }

    pub(super) fn apply_fifo_removed(&mut self, op: OpId, lease: LeaseId, delta: &mut WorldDelta) {
        if self.pending_ops.remove(&op).is_none() {
            self.dropped_results += 1;
            return;
        }
        let teardown = if let Some(l) = self.leases.get_mut(&lease)
            && let LeasePhase::Closing(ref mut cs) = l.phase
            && cs.awaiting_remove_fifo == Some(op)
        {
            cs.awaiting_remove_fifo = None;
            std::mem::take(&mut cs.teardown_tokens)
        } else {
            return;
        };
        for (src, n) in teardown {
            // Only return borrowed tokens back to a live parent (root charge releases on finalization).
            if matches!(src, TokenSource::BorrowedFrom(_)) {
                self.return_tokens_to_source(src, n, delta);
            }
        }
        self.try_finalize_closing_lease(lease, delta);
    }
}
