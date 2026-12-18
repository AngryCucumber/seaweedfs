package license

import (
	"bytes"
	"context"
	"fmt"
	"sort"
	"sync"

	"github.com/seaweedfs/seaweedfs/weed/glog"
)

type peerReply struct {
	peer   string
	state  State
	ledger LedgerSnapshot
	err    error
}

type candidate struct {
	clusterID string
	certs     Certs
	key       []byte
	clock     ClockState
}

type pushResult struct {
	ok     map[string]bool
	failed map[string]string
	ahead  []State
}

// reconcile reads license state and ledger from a voter majority, merges with
// the current local state under a strict leadership/term fence, persists
// write-ahead, and writes both back to a voter majority before opening
// registrations.
func (m *Manager) reconcile(term uint64) {
	m.opMu.Lock()
	defer m.opMu.Unlock()
	if !m.raft.IsLeader() || m.raft.Term() != term || m.reconciled.Load() == term+1 {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), lockedOpTimeout)
	defer cancel()
	err := m.reconcileLocked(ctx, term)
	m.mu.Lock()
	m.lastReconcile = m.timeNow()
	m.mu.Unlock()
	if err != nil {
		glog.Warningf("license: reconcile for term %d: %v; retry in %v", term, err, retryInterval)
		return
	}
	m.mu.Lock()
	m.pendingVoters = nil
	m.reconciled.Store(term + 1)
	m.notifyReconciledLocked()
	m.mu.Unlock()
	glog.V(0).Infof("license: reconciled for term %d, registrations are open", term)
}

func (m *Manager) reconcileLocked(ctx context.Context, term uint64) error {
	mem, err := m.raft.Membership()
	if err != nil {
		return err
	}
	replies := m.collect(ctx, mem, without(mem.all(), m.self))
	answered := map[string]bool{m.self: true}
	for _, r := range replies {
		if r.err == nil {
			answered[r.peer] = true
		} else {
			glog.V(1).Infof("license: reconcile: %s: %v", r.peer, r.err)
		}
	}
	if !majority(mem.Voters, answered) {
		return fmt.Errorf("only %d of %d voters answered", countIn(mem.Voters, answered), len(mem.Voters))
	}

	// Verify all peer certificates outside locks so m.mu is never held across Ed25519 verification.
	type parsedPeer struct {
		peer   string
		state  State
		certs  Certs
		ledger LedgerSnapshot
	}
	parsed := make([]parsedPeer, 0, len(replies))
	for _, r := range replies {
		if r.err != nil {
			continue
		}
		certs, perr := parseCertPair(m.trust, r.state.Newest, r.state.Prev)
		if perr == nil && certs.Newest != nil && certs.Newest.Claims.DeploymentID != r.state.ClusterID {
			perr = fmt.Errorf("certificate is for deployment %s, not %s", certs.Newest.Claims.DeploymentID, r.state.ClusterID)
		}
		if perr == nil && r.state.ClusterID != "" && !canonicalUUID.MatchString(r.state.ClusterID) {
			perr = fmt.Errorf("cluster_id %q is not a canonical UUID", r.state.ClusterID)
		}
		if perr != nil {
			glog.Warningf("license: reconcile: ignore state of %s: %v", r.peer, perr)
			continue
		}
		parsed = append(parsed, parsedPeer{peer: r.peer, state: r.state, certs: certs, ledger: r.ledger})
	}

	// Re-check term and merge against CURRENT in-memory state under persistMu + mu
	// so a deposed leader can NEVER overwrite newer ApplySync/ApplyLedgerSync state!
	now := m.now()
	m.persistMu.Lock()
	if !m.raft.IsLeader() || m.raft.Term() != term {
		m.persistMu.Unlock()
		return errorf(CodeNotLeader, "lost leadership during reconcile for term %d", term)
	}
	m.mu.Lock()
	// If this node only holds untrusted m.kept certificates (certs.Newest==nil),
	// its RepairSeq belongs to the old trust root's sequence space and must not
	// override or poison trusted migrated peers during reconcile.
	bestClock := m.clock
	if m.certs.Newest == nil {
		bestClock.RepairSeq = 0
	}
	best := candidate{clusterID: m.clusterID, certs: m.certs, key: m.key, clock: bestClock}
	bestLedger := m.snapshotLedgerLocked()
	for _, p := range parsed {
		mergeParsed(&best, p.peer, p.state, p.certs)
		if bestLedger.LedgerVersion.Less(p.ledger.LedgerVersion) {
			bestLedger = p.ledger
		}
	}
	if best.clusterID == "" {
		best.clusterID = newClusterID()
		glog.V(0).Infof("license: generated cluster_id %s", best.clusterID)
	}
	if len(best.key) != InternalKeySize {
		best.key = newInternalKey()
	}
	recovered := NewLedger(bestLedger.Entries)
	recovered.TakeOver(now)
	for key := range m.conns {
		recovered.markOnline(key.t, key.addr, now)
	}

	stateChanged := best.clusterID != m.clusterID || rawOf(best.certs.Newest) != rawOf(m.certs.Newest) ||
		rawOf(best.certs.Prev) != rawOf(m.certs.Prev) || !bytes.Equal(best.key, m.key)
	clearKept := best.certs.Newest != nil && m.kept.newest != ""
	nextRev := m.rev
	if stateChanged {
		nextRev++
	}
	nextClock := m.clock
	if clearKept {
		nextClock.RepairSeq = 0
	}
	if best.certs.Newest != nil && best.clock.RepairSeq > nextClock.RepairSeq {
		nextClock = nextClock.MergeWithCerts(best.clock, best.certs, now)
	} else if clearKept && best.certs.Newest != nil {
		nextClock = nextClock.RepairOnImport(best.certs.Newest, now)
	}
	seen := maxVersion(m.ledgerVer, bestLedger.LedgerVersion)
	nextEpoch := m.ledgerEpoch
	if m.epochFor != term+1 || seen.Term > nextEpoch {
		nextEpoch = ledgerEpochFor(seen, term)
	}
	nextLedgerVer := nextLedgerVersion(seen, nextEpoch)
	led := LedgerSnapshot{LedgerVersion: nextLedgerVer, Entries: recovered.Entries()}
	newestToWrite, prevToWrite := rawOf(best.certs.Newest), rawOf(best.certs.Prev)
	if newestToWrite == "" && m.kept.newest != "" {
		newestToWrite, prevToWrite = m.kept.newest, m.kept.prev
	}
	sf := m.buildStateFileLocked(best.clusterID, newestToWrite, prevToWrite, best.key, nextClock, led)
	m.lastClockSave = m.timeNow()
	m.diskRev = 0
	m.mu.Unlock()

	if err := m.writeFile(sf); err != nil {
		m.persistMu.Unlock()
		return err
	}

	// Re-verify leadership/term before committing to memory. If we stepped down
	// after writing sf, immediately rewrite state.json from committed memory
	// while persistMu is still held so restarts never resurrect aborted state.
	if !m.raft.IsLeader() || m.raft.Term() != term {
		m.rollbackDiskWithPersistHeld()
		m.persistMu.Unlock()
		return errorf(CodeNotLeader, "lost leadership before committing reconcile for term %d", term)
	}
	m.mu.Lock()
	if stateChanged {
		m.clusterID, m.certs, m.key = best.clusterID, best.certs, best.key
		if clearKept {
			m.kept = keptCerts{}
		}
		m.rev = nextRev
		m.version.Add(1)
	}
	m.clock = nextClock
	m.syncDenyReasonLocked(now)
	// Re-apply any connection changes (e.g., DisconnectNode) that arrived
	// while m.mu was released for disk persistence so disconnected nodes are
	// never stuck permanently Online: true.
	connsChanged := false
	nowCommit := m.now()
	for k, e := range recovered.entries {
		if e.Online && m.conns[k] == 0 {
			if recovered.Disconnect(k.t, k.addr, nowCommit) {
				connsChanged = true
			}
		}
	}
	for k := range m.conns {
		if e := recovered.entries[k]; e == nil || !e.Online {
			recovered.markOnline(k.t, k.addr, nowCommit)
			connsChanged = true
		}
	}
	m.ledger = recovered
	m.ledgerEpoch, m.epochFor = nextEpoch, term+1
	m.ledgerVer = nextLedgerVer
	m.ledgerDirty, m.ledgerPending = connsChanged, true
	m.diskRev, m.diskLedgerVer, m.diskRepairSeq = m.rev, m.ledgerVer, m.clock.RepairSeq
	st, rev := m.stateLocked(), m.rev
	m.mu.Unlock()
	m.persistMu.Unlock()

	votersOK, failed, ok := m.commit(ctx, term, rev, &st, &led)
	if !ok {
		return fmt.Errorf("write-back reached %d voters %v, failed %v", len(votersOK), votersOK, failed)
	}
	m.mu.Lock()
	if m.ledgerVer == led.LedgerVersion {
		m.ledgerPending = false
	}
	changed := m.rev != rev
	m.mu.Unlock()
	if changed {
		return fmt.Errorf("a peer holds newer license state; adopted it")
	}
	return nil
}

func maxVersion(a, b LedgerVersion) LedgerVersion {
	if a.Less(b) {
		return b
	}
	return a
}

func countIn(ids []string, set map[string]bool) int {
	n := 0
	for _, id := range ids {
		if set[id] {
			n++
		}
	}
	return n
}

func (m *Manager) collect(ctx context.Context, mem Membership, peers []string) []peerReply {
	replies := make([]peerReply, len(peers))
	var wg sync.WaitGroup
	for i, p := range peers {
		wg.Add(1)
		go func(i int, p string) {
			defer wg.Done()
			cctx, cancel := context.WithTimeout(ctx, peerRPCTimeout)
			defer cancel()
			addr := mem.Addr(p)
			r := peerReply{peer: p}
			if r.state, r.err = m.peers.GetLicense(cctx, addr); r.err == nil {
				r.ledger, r.err = m.peers.GetLedger(cctx, addr)
			}
			replies[i] = r
		}(i, p)
	}
	wg.Wait()
	sort.Slice(replies, func(i, j int) bool { return replies[i].peer < replies[j].peer })
	return replies
}

func mergeParsed(best *candidate, peer string, s State, certs Certs) {
	if best.certs.Newest != nil && certs.Newest != nil && best.clusterID != s.ClusterID {
		glog.Errorf("license: reconcile: %s holds a license of deployment %s, this cluster is %s; ignored", peer, s.ClusterID, best.clusterID)
		return
	}
	replace, err := best.certs.Compare(certs)
	switch {
	case err != nil && codeOf(err) == CodeSequenceConflict:
		glog.Errorf("license: reconcile: %s: %v", peer, err)
		return
	case replace && certs.Newest.SameBytes(best.certs.Newest):
		best.certs = certs
	case replace:
		best.clusterID, best.certs = s.ClusterID, certs
		if len(s.InternalReadKey) == InternalKeySize {
			best.key = append([]byte(nil), s.InternalReadKey...)
		}
	case best.certs.Newest == nil && best.clusterID == "" && s.ClusterID != "":
		best.clusterID = s.ClusterID
		if len(s.InternalReadKey) == InternalKeySize {
			best.key = append([]byte(nil), s.InternalReadKey...)
		}
	}
	if len(best.key) != InternalKeySize && len(s.InternalReadKey) == InternalKeySize && best.clusterID == s.ClusterID {
		best.key = append([]byte(nil), s.InternalReadKey...)
	}
	// Only accept RepairSeq from peers presenting a verified certificate matching
	// best.clusterID with RepairSeq <= Newest.Sequence, so unmigrated peers holding
	// untrusted m.kept certs (Newest==nil, old high RepairSeq) cannot poison the cluster.
	if certs.Newest != nil && s.ClusterID == best.clusterID &&
		s.Clock.RepairSeq <= certs.Newest.Claims.Sequence &&
		s.Clock.RepairSeq > best.clock.RepairSeq {
		best.clock = s.Clock
	}
}

func codeOf(err error) Code {
	if e, ok := err.(*Error); ok {
		return e.Code
	}
	return ""
}

func (m *Manager) push(ctx context.Context, from LeaderInfo, mem Membership, targets []string, st *State, led *LedgerSnapshot) pushResult {
	res := pushResult{ok: map[string]bool{}, failed: map[string]string{}}
	var mu sync.Mutex
	var wg sync.WaitGroup
	for _, p := range targets {
		wg.Add(1)
		go func(p string) {
			defer wg.Done()
			got, err := m.pushOne(ctx, from, mem.Addr(p), st, led)
			mu.Lock()
			defer mu.Unlock()
			switch {
			case err != nil:
				res.failed[p] = err.Error()
			case st != nil && !holds(got, *st):
				res.failed[p] = "peer holds other license state"
				res.ahead = append(res.ahead, got)
			default:
				res.ok[p] = true
			}
		}(p)
	}
	wg.Wait()
	return res
}

func (m *Manager) pushOne(ctx context.Context, from LeaderInfo, peerAddr string, st *State, led *LedgerSnapshot) (State, error) {
	ctx, cancel := context.WithTimeout(ctx, peerRPCTimeout)
	defer cancel()
	var got State
	if st != nil {
		var err error
		if got, err = m.peers.SyncLicense(ctx, peerAddr, from, *st); err != nil {
			return got, err
		}
	}
	if led != nil {
		if err := m.peers.SyncLedger(ctx, peerAddr, from, *led); err != nil {
			return got, err
		}
	}
	return got, nil
}

func holds(got, want State) bool {
	return got.ClusterID == want.ClusterID && got.Newest == want.Newest && got.Prev == want.Prev &&
		bytes.Equal(got.InternalReadKey, want.InternalReadKey)
}

func (m *Manager) commit(ctx context.Context, term, rev uint64, st *State, led *LedgerSnapshot) (votersOK, failed []string, ok bool) {
	attempted := map[string]bool{m.self: true}
	okSet := map[string]bool{}
	failedSet := map[string]string{}
	if err := m.ensureDurable(); err != nil {
		failedSet[m.self] = "write state: " + err.Error()
	} else {
		okSet[m.self] = true
	}
	votersOK, failed = []string{}, []string{}
	var mem Membership
	for round := 0; round < commitRounds; round++ {
		cur, err := m.raft.Membership()
		if err != nil {
			glog.Warningf("license: read raft configuration: %v", err)
			break
		}
		mem = cur
		var targets []string
		for _, id := range mem.all() {
			if !attempted[id] {
				attempted[id] = true
				targets = append(targets, id)
			}
		}
		if len(targets) == 0 {
			break
		}
		res := m.push(ctx, LeaderInfo{Address: m.self, Term: term}, mem, targets, st, led)
		for p := range res.ok {
			okSet[p] = true
		}
		for p, e := range res.failed {
			failedSet[p] = e
		}
		if len(res.ahead) > 0 {
			m.adoptAhead(res.ahead)
		}
	}
	for _, v := range mem.Voters {
		if okSet[v] {
			votersOK = append(votersOK, v)
		}
	}
	for p, e := range failedSet {
		if mem.has(p) {
			failed = append(failed, p)
			glog.Warningf("license: sync to %s: %s", p, e)
		}
	}
	sort.Strings(votersOK)
	sort.Strings(failed)
	if st != nil {
		m.mu.Lock()
		if m.ackedTerm != term {
			m.acked, m.ackedTerm = map[string]uint64{}, term
		}
		for p := range okSet {
			m.acked[p] = rev
		}
		m.mu.Unlock()
	}
	return votersOK, failed, majority(mem.Voters, okSet)
}

func (m *Manager) adoptAhead(states []State) {
	type parsedAhead struct {
		state State
		certs Certs
	}
	parsed := make([]parsedAhead, 0, len(states))
	for _, s := range states {
		certs, err := parseCertPair(m.trust, s.Newest, s.Prev)
		if err != nil || certs.Newest == nil || certs.Newest.Claims.DeploymentID != s.ClusterID {
			continue
		}
		parsed = append(parsed, parsedAhead{state: s, certs: certs})
	}
	if len(parsed) == 0 {
		return
	}

	now := m.now()
	m.persistMu.Lock()
	defer m.persistMu.Unlock()

	m.mu.Lock()
	nextClusterID, nextCerts, nextKey, nextClock := m.clusterID, m.certs, m.key, m.clock
	clearKept := false
	changed := false
	repaired := false
	for _, p := range parsed {
		s, certs := p.state, p.certs
		if replace, err := nextCerts.Compare(certs); err == nil && replace && (nextCerts.Newest == nil || nextClusterID == s.ClusterID) {
			if certs.Newest.SameBytes(nextCerts.Newest) {
				glog.Warningf("license: a peer holds previous certificate sequence %d under sequence %d; adopted it", certs.Prev.Claims.Sequence, certs.Newest.Claims.Sequence)
			} else {
				glog.Warningf("license: a peer holds license sequence %d; adopted it", certs.Newest.Claims.Sequence)
				if len(s.InternalReadKey) == InternalKeySize {
					nextKey = append([]byte(nil), s.InternalReadKey...)
				}
			}
			if m.kept.newest != "" && !clearKept {
				clearKept = true
				nextClock.RepairSeq = 0
			}
			nextClusterID, nextCerts = s.ClusterID, certs
			changed = true
		}
		if nextClusterID == s.ClusterID && nextCerts.Newest != nil &&
			s.Clock.RepairSeq <= nextCerts.Newest.Claims.Sequence &&
			s.Clock.RepairSeq > nextClock.RepairSeq {
			merged := nextClock.MergeWithCerts(s.Clock, nextCerts, now)
			if merged != nextClock {
				nextClock = merged
				repaired = true
			}
		} else if clearKept && nextClock.RepairSeq == 0 && nextCerts.Newest != nil {
			merged := nextClock.RepairOnImport(nextCerts.Newest, now)
			if merged != nextClock {
				nextClock = merged
				repaired = true
			}
		}
	}
	if !changed && !repaired {
		m.mu.Unlock()
		return
	}
	led := m.snapshotLedgerLocked()
	newestToWrite, prevToWrite := rawOf(nextCerts.Newest), rawOf(nextCerts.Prev)
	if newestToWrite == "" && m.kept.newest != "" {
		newestToWrite, prevToWrite = m.kept.newest, m.kept.prev
	}
	sf := m.buildStateFileLocked(nextClusterID, newestToWrite, prevToWrite, nextKey, nextClock, led)
	m.lastClockSave = m.timeNow()
	m.mu.Unlock()

	if err := m.writeFile(sf); err != nil {
		glog.Errorf("license: persist adopted state failed: %v", err)
		return
	}

	m.mu.Lock()
	m.clusterID, m.certs, m.key, m.clock = nextClusterID, nextCerts, nextKey, nextClock
	if clearKept {
		m.kept = keptCerts{}
	}
	if changed {
		m.bumpLocked()
	}
	m.syncDenyReasonLocked(now)
	m.diskRev, m.diskLedgerVer, m.diskRepairSeq = m.rev, led.LedgerVersion, m.clock.RepairSeq
	m.mu.Unlock()
}

func (m *Manager) replicateLedger(term uint64) {
	m.mu.Lock()
	if !m.raft.IsLeader() || m.raft.Term() != term || m.reconciled.Load() != term+1 {
		m.mu.Unlock()
		return
	}
	if !(m.ledgerDirty || m.ledgerPending) || m.ledgerSending || m.timeNow().Sub(m.lastLedgerSend) < retryInterval {
		m.mu.Unlock()
		return
	}
	led := m.ledgerForPushLocked(term)
	m.ledgerSending, m.lastLedgerSend = true, m.timeNow()
	m.mu.Unlock()
	go func() {
		if err := m.persist(); err != nil {
			glog.Errorf("license: write %s: %v", m.stateFile, err)
			m.mu.Lock()
			m.ledgerSending = false
			if m.ledgerVer == led.LedgerVersion && m.raft.IsLeader() && m.raft.Term() == term {
				m.ledgerDirty = true
			}
			m.mu.Unlock()
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), ledgerSyncTimeout)
		defer cancel()
		_, failed, ok := m.commit(ctx, term, 0, nil, &led)
		m.mu.Lock()
		defer m.mu.Unlock()
		m.ledgerSending = false
		switch {
		case m.ledgerVer != led.LedgerVersion:
		case ok:
			m.ledgerPending = false
		case m.raft.IsLeader() && m.raft.Term() == term:
			m.ledgerDirty = true
			glog.Warningf("license: ledger %d/%d not confirmed by a voter majority, failed %v", led.Term, led.Revision, failed)
		}
	}()
}

// pushPending pushes the license state (and ledger if present) to every peer
// once per retryInterval, ensuring empty-disk recovered followers heal both
// certificates and ledger while keeping voters_acked accurate.
func (m *Manager) pushPending(term uint64) {
	m.mu.Lock()
	if m.timeNow().Sub(m.lastPush) < retryInterval {
		m.mu.Unlock()
		return
	}
	m.lastPush = m.timeNow()
	if m.ackedTerm != term {
		m.acked, m.ackedTerm = map[string]uint64{}, term
	}
	stateDurable := m.diskRev == m.rev && m.diskRepairSeq == m.clock.RepairSeq
	ledgerDurable := !m.ledgerDirty && m.diskLedgerVer == m.ledgerVer
	st, rev := m.stateLocked(), m.rev
	var ledPtr *LedgerSnapshot
	if stateDurable && ledgerDurable && m.ledgerVer.Term > 0 {
		snap := LedgerSnapshot{LedgerVersion: m.ledgerVer, Entries: m.ledger.Entries()}
		ledPtr = &snap
	}
	m.mu.Unlock()
	if !stateDurable {
		return
	}
	mem, err := m.raft.Membership()
	if err != nil {
		return
	}
	targets := without(mem.all(), m.self)
	if len(targets) == 0 || !m.pushRun.CompareAndSwap(false, true) {
		return
	}
	go func() {
		defer m.pushRun.Store(false)
		ctx, cancel := context.WithTimeout(context.Background(), peerRPCTimeout)
		defer cancel()
		res := m.push(ctx, LeaderInfo{Address: m.self, Term: term}, mem, targets, &st, ledPtr)
		if len(res.ahead) > 0 {
			m.adoptAhead(res.ahead)
		}
		m.mu.Lock()
		defer m.mu.Unlock()
		if m.ackedTerm == term && m.rev == rev {
			for p := range res.ok {
				m.acked[p] = rev
			}
			for p := range res.failed {
				delete(m.acked, p)
			}
		}
	}()
}

// ApplySync applies SyncLicense from the leader using a zero-crypto fast path
// when the incoming raw certificates match local already-verified certificates,
// and write-ahead persistence on any state mutation.
func (m *Manager) ApplySync(from LeaderInfo, in State) (State, error) {
	if err := m.checkSender(from); err != nil {
		return State{}, err
	}
	if in.ClusterID != "" && !canonicalUUID.MatchString(in.ClusterID) {
		return State{}, errorf(CodeMalformed, "cluster_id %q is not a canonical UUID", in.ClusterID)
	}

	// Fast path (>500x faster): steady-state push with identical verified certs & key.
	now := m.now()
	m.mu.Lock()
	if from.Term < m.lastSyncTerm {
		last := m.lastSyncTerm
		m.mu.Unlock()
		return State{}, errorf(CodeNotLeader, "stale leader term %d < %d", from.Term, last)
	}
	if in.Newest == rawOf(m.certs.Newest) && in.Prev == rawOf(m.certs.Prev) &&
		(in.ClusterID == m.clusterID || (in.ClusterID == "" && in.Newest == "")) &&
		(len(in.InternalReadKey) != InternalKeySize || bytes.Equal(m.key, in.InternalReadKey)) {
		inClock := in.Clock
		if m.certs.Newest == nil || inClock.RepairSeq > m.certs.Newest.Claims.Sequence {
			inClock.RepairSeq = 0
		}
		clock := m.clock.MergeWithCerts(inClock, m.certs, now)
		if clock.RepairSeq == m.clock.RepairSeq && m.isDurableLocked() {
			m.clock = clock
			if from.Term > m.lastSyncTerm {
				m.lastSyncTerm = from.Term
			}
			m.syncDenyReasonLocked(now)
			st := m.stateLocked()
			m.mu.Unlock()
			return st, nil
		}
	}
	m.mu.Unlock()

	incoming, err := parseCertPair(m.trust, in.Newest, in.Prev)
	if err != nil {
		return State{}, err
	}
	if incoming.Newest != nil && incoming.Newest.Claims.DeploymentID != in.ClusterID {
		return State{}, errorf(CodeDeploymentMismatch, "certificate is for deployment %s, not %s", incoming.Newest.Claims.DeploymentID, in.ClusterID)
	}

	// Write-ahead persist serialized by persistMu (concurrent duplicate sync waits for disk).
	m.persistMu.Lock()
	defer m.persistMu.Unlock()
	if err := m.checkSender(from); err != nil {
		return State{}, err
	}

	m.mu.Lock()
	if from.Term < m.lastSyncTerm {
		last := m.lastSyncTerm
		m.mu.Unlock()
		return State{}, errorf(CodeNotLeader, "stale leader term %d < %d", from.Term, last)
	}
	nextClusterID := m.clusterID
	nextCerts := m.certs
	nextKey := m.key
	changed := false
	switch {
	case in.ClusterID == "" || in.ClusterID == m.clusterID:
	case m.certs.Newest != nil && incoming.Newest != nil:
		curID := m.clusterID
		m.mu.Unlock()
		glog.Errorf("license: leader %s sends deployment %s, this master holds a license of %s", from.Address, in.ClusterID, curID)
		return State{}, errorf(CodeDeploymentMismatch, "this master holds a license of deployment %s", curID)
	case m.certs.Newest != nil:
		st := m.stateLocked()
		m.mu.Unlock()
		return st, nil
	default:
		nextClusterID = in.ClusterID
		changed = true
	}
	clearKept := false
	replace, err := m.certs.Compare(incoming)
	switch {
	case err != nil && codeOf(err) == CodeSequenceNotIncreased:
		st := m.stateLocked()
		m.mu.Unlock()
		return st, nil
	case err != nil:
		m.mu.Unlock()
		glog.Errorf("license: leader %s: %v", from.Address, err)
		return State{}, err
	case replace:
		nextCerts = incoming
		if nextCerts.Newest != nil && m.kept.newest != "" {
			clearKept = true
		}
		changed = true
	}
	if rawOf(nextCerts.Newest) == in.Newest && len(in.InternalReadKey) == InternalKeySize && !bytes.Equal(nextKey, in.InternalReadKey) {
		nextKey = append([]byte(nil), in.InternalReadKey...)
		changed = true
	}
	baseClock := m.clock
	if clearKept {
		baseClock.RepairSeq = 0
	}
	// Never accept RepairSeq from a sender without a verified certificate at or
	// above in.Clock.RepairSeq; otherwise an unmigrated empty-cert leader with
	// old m.kept RepairSeq would poison fresh or lower-seq followers.
	inClock := in.Clock
	if incoming.Newest == nil || inClock.RepairSeq > incoming.Newest.Claims.Sequence {
		inClock.RepairSeq = 0
	}
	nextClock := baseClock.MergeWithCerts(inClock, nextCerts, now)
	if clearKept && nextClock.RepairSeq == 0 && nextCerts.Newest != nil {
		nextClock = nextClock.RepairOnImport(nextCerts.Newest, now)
	}
	repaired := nextClock.RepairSeq != m.clock.RepairSeq || clearKept
	needWrite := changed || repaired || !m.isDurableLocked()
	led := m.snapshotLedgerLocked()
	var sf *stateFile
	if needWrite {
		newestToWrite, prevToWrite := rawOf(nextCerts.Newest), rawOf(nextCerts.Prev)
		if newestToWrite == "" && m.kept.newest != "" {
			newestToWrite, prevToWrite = m.kept.newest, m.kept.prev
		}
		sf = m.buildStateFileLocked(nextClusterID, newestToWrite, prevToWrite, nextKey, nextClock, led)
		m.lastClockSave = m.timeNow()
		m.diskRev = 0
	}
	m.mu.Unlock()

	if needWrite {
		if err := m.writeFile(sf); err != nil {
			return State{}, err
		}
	}

	if err := m.checkSender(from); err != nil {
		if needWrite {
			m.rollbackDiskWithPersistHeld()
		}
		return State{}, err
	}
	m.mu.Lock()
	if from.Term < m.lastSyncTerm {
		last := m.lastSyncTerm
		m.mu.Unlock()
		if needWrite {
			m.rollbackDiskWithPersistHeld()
		}
		return State{}, errorf(CodeNotLeader, "stale leader term %d < %d", from.Term, last)
	}
	if from.Term > m.lastSyncTerm {
		m.lastSyncTerm = from.Term
	}
	m.clusterID, m.certs, m.key, m.clock = nextClusterID, nextCerts, nextKey, nextClock
	if clearKept {
		m.kept = keptCerts{}
	}
	if changed {
		m.bumpLocked()
	}
	m.syncDenyReasonLocked(now)
	if needWrite {
		m.diskRev, m.diskLedgerVer, m.diskRepairSeq = m.rev, led.LedgerVersion, m.clock.RepairSeq
	}
	st := m.stateLocked()
	m.mu.Unlock()
	return st, nil
}

// ApplyLedgerSync applies SyncLedger from the leader with write-ahead persistence.
func (m *Manager) ApplyLedgerSync(from LeaderInfo, in LedgerSnapshot) error {
	if err := m.checkSender(from); err != nil {
		return err
	}
	m.persistMu.Lock()
	defer m.persistMu.Unlock()
	if err := m.checkSender(from); err != nil {
		return err
	}

	m.mu.Lock()
	if from.Term < m.lastSyncTerm {
		last := m.lastSyncTerm
		m.mu.Unlock()
		return errorf(CodeNotLeader, "stale leader term %d < %d", from.Term, last)
	}
	switch {
	case m.ledgerVer.Less(in.LedgerVersion):
		nextLedger := NewLedger(in.Entries)
		newest, prev := m.certsToWriteLocked()
		led := LedgerSnapshot{LedgerVersion: in.LedgerVersion, Entries: nextLedger.Entries()}
		sf := m.buildStateFileLocked(m.clusterID, newest, prev, m.key, m.clock, led)
		m.lastClockSave = m.timeNow()
		m.diskRev = 0
		m.mu.Unlock()

		if err := m.writeFile(sf); err != nil {
			return err
		}
		if err := m.checkSender(from); err != nil {
			m.rollbackDiskWithPersistHeld()
			return err
		}
		m.mu.Lock()
		if from.Term < m.lastSyncTerm {
			last := m.lastSyncTerm
			m.mu.Unlock()
			m.rollbackDiskWithPersistHeld()
			return errorf(CodeNotLeader, "stale leader term %d < %d", from.Term, last)
		}
		if from.Term > m.lastSyncTerm {
			m.lastSyncTerm = from.Term
		}
		m.ledger = nextLedger
		m.ledgerVer = in.LedgerVersion
		if in.LedgerVersion.Term > m.ledgerEpoch {
			m.epochFor = 0
		}
		m.ledgerDirty, m.ledgerPending = false, false
		m.diskRev, m.diskLedgerVer, m.diskRepairSeq = m.rev, m.ledgerVer, m.clock.RepairSeq
		m.mu.Unlock()
		return nil

	case m.ledgerVer == in.LedgerVersion:
		same := m.ledger.equalsEntries(in.Entries)
		durable := m.isDurableLocked()
		if same && from.Term > m.lastSyncTerm {
			m.lastSyncTerm = from.Term
		}
		m.mu.Unlock()
		if !same {
			glog.Errorf("license: ledger %d/%d from %s differs from the local copy", in.Term, in.Revision, from.Address)
			return fmt.Errorf("license: ledger %d/%d differs from the local copy", in.Term, in.Revision)
		}
		if durable {
			return nil
		}
		return m.persistWithLockHeld()

	default:
		cur := m.ledgerVer
		m.mu.Unlock()
		return fmt.Errorf("license: ledger %d/%d is older than the local %d/%d", in.Term, in.Revision, cur.Term, cur.Revision)
	}
}

func sameEntries(a, b []LedgerEntry) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
