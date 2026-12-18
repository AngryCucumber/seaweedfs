package license

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
)

// CheckBootstrap is called before raft bootstraps a new configuration with
// peers masters (contract 5.1).
func (m *Manager) CheckBootstrap(peers int) error {
	now := m.now()
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.certs.Newest == nil {
		if peers <= 1 {
			return nil
		}
		return errorf(CodeNodeLimitExceeded, "master %d/0 no license imported; run `weed license.init -mdir=<mdir>` on every master and start them with -license.file", peers)
	}
	if limit := m.certs.Limits(now).MaxMasterNodes; int64(peers) > limit {
		return errorf(CodeNodeLimitExceeded, "master %d/%d", peers, limit)
	}
	return nil
}

func (m *Manager) noLicenseHint(err *Error) error {
	if m.certs.Newest == nil {
		err.Message += " no license imported"
	}
	return err
}

func (m *Manager) retryPromotions() {
	m.mu.Lock()
	due := len(m.pendingVoters) > 0 && m.timeNow().Sub(m.lastPromote) >= retryInterval
	pending := make(map[string]string, len(m.pendingVoters))
	for id, addr := range m.pendingVoters {
		pending[id] = addr
	}
	if due {
		m.lastPromote = m.timeNow()
	}
	m.mu.Unlock()
	if !due || !m.promoteRun.CompareAndSwap(false, true) {
		return
	}
	go func() {
		defer m.promoteRun.Store(false)
		for id, addr := range pending {
			if err := m.probePeer(id, addr); err != nil {
				glog.V(1).Infof("license: master %s to be promoted does not answer: %v", id, err)
				continue
			}
			ctx, cancel := context.WithTimeout(context.Background(), retryInterval)
			if err := m.joinMaster(ctx, id, addr, true, true); err != nil {
				glog.V(1).Infof("license: promoting master %s again: %v", id, err)
			}
			cancel()
		}
	}()
}

// probePeer pushes the license state to a master once, outside opMu.
func (m *Manager) probePeer(id, _ string) error {
	term, err := m.leaderTerm()
	if err != nil {
		return err
	}
	mem, err := m.raft.Membership()
	if err != nil {
		return err
	}
	m.mu.Lock()
	st := m.stateLocked()
	m.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), peerRPCTimeout)
	defer cancel()
	res := m.push(ctx, LeaderInfo{Address: m.self, Term: term}, mem, []string{id}, &st, nil)
	if len(res.ahead) > 0 {
		m.adoptAhead(res.ahead)
	}
	if !res.ok[id] {
		return errors.New(res.failed[id])
	}
	return nil
}

type peerProber interface {
	Probe(ctx context.Context, peer string) error
}

// ProbeMaster checks that a prospective master peer at address responds over
// gRPC before removing an existing voter to free a license slot. Uses the
// public GetLicense status RPC when available so a fresh replacement master
// whose -peers excludes the outgoing leader does not reject the probe with
// PermissionDenied.
func (m *Manager) ProbeMaster(ctx context.Context, address string) error {
	if m.peers == nil {
		return nil
	}
	probeCtx, cancel := context.WithTimeout(ctx, peerRPCTimeout)
	defer cancel()
	if prober, ok := m.peers.(peerProber); ok {
		return prober.Probe(probeCtx, address)
	}
	_, err := m.peers.GetLicense(probeCtx, address)
	return err
}

// RetryPromotion promotes id again if JoinMaster left it a nonvoter, probing
// outside opMu first so flapping peers never stall imports or removals.
func (m *Manager) RetryPromotion(ctx context.Context, id string) error {
	m.mu.Lock()
	addr, pending := m.pendingVoters[id]
	m.mu.Unlock()
	if !pending {
		return nil
	}
	if err := m.probePeer(id, addr); err != nil {
		return err
	}
	return m.joinMaster(ctx, id, addr, true, true)
}

// JoinMaster adds a master in two phases (plan 3.3 item 7): add as nonvoter,
// push license state and ledger, then re-verify term & state rev before
// promoting to voter.
func (m *Manager) JoinMaster(ctx context.Context, id, address string, voter bool) error {
	return m.joinMaster(ctx, id, address, voter, false)
}

func (m *Manager) joinMaster(ctx context.Context, id, address string, voter, pendingOnly bool) error {
	m.opMu.Lock()
	defer m.opMu.Unlock()
	term, err := m.leaderTerm()
	if err != nil {
		return err
	}
	mem, err := m.raft.Membership()
	if err != nil {
		return err
	}
	if pendingOnly {
		m.mu.Lock()
		_, stillPending := m.pendingVoters[id]
		m.mu.Unlock()
		if !stillPending || !mem.has(id) {
			return nil
		}
	}
	if mem.isVoter(id) {
		m.mu.Lock()
		delete(m.pendingVoters, id)
		m.mu.Unlock()
		return nil
	}
	if !voter && mem.has(id) {
		return nil
	}
	if !mem.has(id) {
		now := m.now()
		m.mu.Lock()
		limit := m.certs.Limits(now).MaxMasterNodes
		if mem.size() >= limit {
			err := m.noLicenseHint(errorf(CodeNodeLimitExceeded, "master %d/%d", mem.size(), limit))
			m.mu.Unlock()
			return err
		}
		m.mu.Unlock()
		if err := m.raft.AddNonvoter(id, address); err != nil {
			return err
		}
		glog.V(0).Infof("license: added master %s as nonvoter", id)
	}
	if !voter {
		return nil
	}
	m.mu.Lock()
	if m.pendingVoters == nil {
		m.pendingVoters = make(map[string]string)
	}
	m.pendingVoters[id] = address
	m.mu.Unlock()

	ctx, cancel := context.WithTimeout(ctx, lockedOpTimeout)
	defer cancel()
	var rev uint64
	for {
		if !m.raft.IsLeader() || m.raft.Term() != term {
			return errorf(CodeNotLeader, "leadership changed while promoting %s", id)
		}
		curMem, err := m.raft.Membership()
		if err != nil {
			return err
		}
		m.mu.Lock()
		st := m.stateLocked()
		rev = m.rev
		led := m.ledgerForPushLocked(term)
		m.mu.Unlock()
		res := m.push(ctx, LeaderInfo{Address: m.self, Term: term}, curMem, []string{id}, &st, &led)
		if len(res.ahead) > 0 {
			m.adoptAhead(res.ahead)
		}
		if res.ok[id] {
			break
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("master %s stays nonvoter: license state not confirmed: %s", id, res.failed[id])
		case <-time.After(200 * time.Millisecond):
		}
	}
	// Fence before AddVoter: term and license revision must still match what was pushed.
	m.mu.Lock()
	sameRev := m.rev == rev
	if sameRev && m.ackedTerm == term {
		m.acked[id] = rev
	}
	m.mu.Unlock()
	if !m.raft.IsLeader() || m.raft.Term() != term {
		return errorf(CodeNotLeader, "leadership changed before promoting %s", id)
	}
	if !sameRev {
		return errorf(CodeMembershipChanged, "license state changed while promoting %s; retry", id)
	}
	if err := m.raft.AddVoter(id, address); err != nil {
		return err
	}
	m.mu.Lock()
	delete(m.pendingVoters, id)
	m.mu.Unlock()
	glog.V(0).Infof("license: promoted master %s to voter", id)
	return nil
}

// RemoveMaster commits license state and ledger to a majority of remaining
// voters and verifies term, membership, rev, ledgerVer, and repairSeq before
// executing remove.
func (m *Manager) RemoveMaster(ctx context.Context, id string, remove func() error) error {
	m.opMu.Lock()
	defer m.opMu.Unlock()
	term, err := m.leaderTerm()
	if err != nil {
		return err
	}
	mem, err := m.raft.Membership()
	if err != nil {
		return err
	}
	m.mu.Lock()
	delete(m.pendingVoters, id)
	m.mu.Unlock()
	if !mem.isVoter(id) {
		return remove()
	}
	remaining := without(mem.Voters, id)
	m.mu.Lock()
	st, rev, repairSeq := m.stateLocked(), m.rev, m.clock.RepairSeq
	led := m.ledgerForPushLocked(term)
	m.mu.Unlock()

	ctx, cancel := context.WithTimeout(ctx, lockedOpTimeout)
	defer cancel()
	res := m.push(ctx, LeaderInfo{Address: m.self, Term: term}, mem, without(remaining, m.self), &st, &led)
	if err := m.ensureDurable(); err != nil {
		res.failed[m.self] = "write state: " + err.Error()
	} else {
		res.ok[m.self] = true
	}
	if !majority(remaining, res.ok) {
		var failed []string
		for p := range res.failed {
			failed = append(failed, p)
		}
		sort.Strings(failed)
		return errorf(CodePartialCommit, "removing %s needs %d of the remaining %d voters to confirm the license state; failed: %s",
			id, len(remaining)/2+1, len(remaining), strings.Join(failed, ","))
	}
	if !m.raft.IsLeader() || m.raft.Term() != term {
		return errorf(CodeNotLeader, "leadership changed while removing %s", id)
	}
	after, err := m.raft.Membership()
	if err != nil {
		return err
	}
	m.mu.Lock()
	unchanged := m.rev == rev && m.ledgerVer == led.LedgerVersion && m.clock.RepairSeq == repairSeq
	m.mu.Unlock()
	if !after.sameServers(mem) || !unchanged {
		return errorf(CodeMembershipChanged, "license state or raft configuration changed while removing %s; retry", id)
	}
	if err := remove(); err != nil {
		return err
	}
	glog.V(0).Infof("license: removed master %s", id)
	return nil
}

// AdmitNode registers a volume server or filer under its quota on the leader.
func (m *Manager) AdmitNode(t NodeType, addr, instance string) error {
	if !m.raft.IsLeader() {
		return errorf(CodeNotLeader, "leader is %q", m.raft.Leader())
	}
	if m.Reconciling() {
		return &Error{Code: CodeReconciling}
	}
	now := m.now()
	key := ledgerKey{t, addr}
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.raft.IsLeader() {
		return errorf(CodeNotLeader, "leader is %q", m.raft.Leader())
	}
	if m.reconciled.Load() != m.raft.Term()+1 {
		return &Error{Code: CodeReconciling}
	}
	if m.conns[key] > 0 && m.connInstance[key] != instance {
		err := errorf(CodeNodeLimitExceeded, "%s %s is registered by another running instance", t, addr)
		m.logRejectLocked(t, addr, err)
		return err
	}
	if err := m.ledger.Admit(t, addr, now, m.certs.Limits(now)); err != nil {
		if e, ok := err.(*Error); ok {
			err = m.noLicenseHint(e)
		}
		m.logRejectLocked(t, addr, err)
		return err
	}
	m.conns[key]++
	m.connInstance[key] = instance
	m.ledgerDirty = true
	return nil
}

func (m *Manager) logRejectLocked(t NodeType, addr string, err error) {
	now := m.timeNow()
	if !m.rejectLogAt.IsZero() && now.Sub(m.rejectLogAt) >= 0 && now.Sub(m.rejectLogAt) < time.Minute {
		m.rejectsSinceLog++
		return
	}
	msg := strings.TrimPrefix(err.Error(), "license: ")
	if m.rejectsSinceLog > 0 {
		glog.Warningf("license: refused %s %s: %s (%d more refused registrations in the last minute)", t, addr, msg, m.rejectsSinceLog)
	} else {
		glog.Warningf("license: refused %s %s: %s", t, addr, msg)
	}
	m.rejectLogAt, m.rejectsSinceLog = now, 0
}

// DisconnectNode ends one stream of a node admitted by AdmitNode.
func (m *Manager) DisconnectNode(t NodeType, addr string) {
	key := ledgerKey{t, addr}
	m.mu.Lock()
	defer m.mu.Unlock()
	if n := m.conns[key]; n > 1 {
		m.conns[key] = n - 1
		return
	} else if n == 0 {
		return
	}
	delete(m.conns, key)
	delete(m.connInstance, key)
	// Check leadership and that reconcile has already established this term's
	// exclusive ledger epoch (m.epochFor == term+1) inside m.mu:
	// - Before reconcile commits Phase A (m.epochFor != term+1), returning early
	//   prevents forging a colliding LedgerVersion in a previous leader's term,
	//   and Phase A will mark the node offline from m.conns.
	// - Once Phase A sets m.epochFor == term+1 (including during m.commit()),
	//   mutating m.ledger uses this leader's exclusive epoch and never drops a
	//   disconnect arriving during the commit RPC window.
	if !m.raft.IsLeader() || m.epochFor != m.raft.Term()+1 {
		return
	}
	if m.ledger.Disconnect(t, addr, m.now()) {
		m.ledgerDirty = true
	}
}

// ReleaseNode drops the offline ledger entries of addr.
func (m *Manager) ReleaseNode(addr string) error {
	if _, err := m.leaderTerm(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.raft.IsLeader() {
		return errorf(CodeNotLeader, "leader is %q", m.raft.Leader())
	}
	if m.reconciled.Load() != m.raft.Term()+1 {
		return &Error{Code: CodeReconciling}
	}
	var matched []NodeType
	for _, t := range []NodeType{NodeVolumeServer, NodeFiler} {
		if e, ok := m.ledger.entries[ledgerKey{t, addr}]; ok {
			if e.Online {
				return errorf(CodeNodeOnline, "%s %s is online", e.Type, addr)
			}
			matched = append(matched, t)
		}
	}
	if len(matched) == 0 {
		return errorf(CodeNodeNotFound, "%s is not in the ledger", addr)
	}
	for _, t := range matched {
		if err := m.ledger.Release(t, addr); err != nil {
			return err
		}
	}
	m.ledgerDirty = true
	return nil
}
