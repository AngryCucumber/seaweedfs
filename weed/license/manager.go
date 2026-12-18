package license

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
)

const (
	// MaxRequestBytes bounds import and validate request bodies.
	MaxRequestBytes = 96 * 1024

	peerRPCTimeout          = 3 * time.Second
	lockedOpTimeout         = 10 * time.Second
	retryInterval           = 5 * time.Second
	ledgerSyncTimeout       = 5 * time.Second
	managerTickInterval     = time.Second
	watermarkPersistSeconds = 60
	validatePerMinute       = 10
	commitRounds            = 3
)

// Membership is a raft configuration. Ids are master raft IDs; Addresses
// optionally maps each ID to its network address when ID differs from address.
type Membership struct {
	Voters    []string
	Nonvoters []string
	Addresses map[string]string
}

// Addr returns the dialable address for id, falling back to id itself.
func (ms Membership) Addr(id string) string {
	if addr := ms.Addresses[id]; addr != "" {
		return addr
	}
	return id
}

func (ms Membership) sameServers(o Membership) bool {
	return sameSet(ms.Voters, o.Voters) && sameSet(ms.Nonvoters, o.Nonvoters)
}

func sameSet(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	a, b = append([]string(nil), a...), append([]string(nil), b...)
	sort.Strings(a)
	sort.Strings(b)
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func (ms Membership) all() []string {
	return append(append([]string(nil), ms.Voters...), ms.Nonvoters...)
}

func (ms Membership) isVoter(id string) bool { return contains(ms.Voters, id) }
func (ms Membership) has(id string) bool     { return ms.isVoter(id) || contains(ms.Nonvoters, id) }
func (ms Membership) size() int64            { return int64(len(ms.Voters) + len(ms.Nonvoters)) }

func contains(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}
	return false
}

func without(list []string, s string) []string {
	out := make([]string, 0, len(list))
	for _, v := range list {
		if v != s {
			out = append(out, v)
		}
	}
	return out
}

func majority(voters []string, ok map[string]bool) bool {
	n := 0
	for _, v := range voters {
		if ok[v] {
			n++
		}
	}
	return len(voters) > 0 && n >= len(voters)/2+1
}

// Raft is the manager's view of the master raft group. Implementations
// must not call back into the manager.
type Raft interface {
	IsLeader() bool
	Leader() string
	Term() uint64
	Membership() (Membership, error)
	AddNonvoter(id, address string) error
	AddVoter(id, address string) error
	RemoveServer(id string) error
}

// LeaderInfo identifies the sender of SyncLicense and SyncLedger.
type LeaderInfo struct {
	Address string
	Term    uint64
}

// Peers sends license RPCs to other masters.
type Peers interface {
	GetLicense(ctx context.Context, peer string) (State, error)
	GetLedger(ctx context.Context, peer string) (LedgerSnapshot, error)
	SyncLicense(ctx context.Context, peer string, from LeaderInfo, s State) (State, error)
	SyncLedger(ctx context.Context, peer string, from LeaderInfo, l LedgerSnapshot) error
}

// ManagerOption configures a Manager.
type ManagerOption struct {
	Dir         string
	Self        string
	Trust       *TrustStore
	Raft        Raft
	Peers       Peers
	LicenseFile string
	Now         func() time.Time
}

// keptCerts are certificates of state.json that this build cannot verify.
type keptCerts struct {
	newest, prev string
	reason       string
}

// Manager is the license state of one master. Lock order is strictly
// opMu -> persistMu -> mu; neither raft nor peer RPCs are called under mu or
// persistMu.
type Manager struct {
	self      string
	stateFile string
	trust     *TrustStore
	raft      Raft
	peers     Peers
	timeNow   func() time.Time

	opMu      sync.Mutex
	persistMu sync.Mutex

	mu            sync.Mutex
	clusterID     string
	certs         Certs
	kept          keptCerts
	key           []byte
	clock         ClockState
	ledger        *Ledger
	ledgerVer     LedgerVersion
	ledgerEpoch   uint64
	epochFor      uint64
	rev           uint64
	diskRev       uint64
	diskLedgerVer LedgerVersion
	diskRepairSeq int64
	acked         map[string]uint64
	ackedTerm     uint64
	pendingVoters map[string]string
	lastPromote   time.Time
	promoteRun    atomic.Bool
	denyReason    Reason

	ledgerDirty    bool
	ledgerPending  bool
	ledgerSending  bool
	lastLedgerSend time.Time
	lastPush       time.Time
	lastReconcile  time.Time
	lastClockSave  time.Time

	validateTokens float64
	validateAt     time.Time

	conns           map[ledgerKey]int
	connInstance    map[ledgerKey]string
	lastSyncTerm    uint64
	rejectLogAt     time.Time
	rejectsSinceLog int

	reconcileCh  chan struct{}
	reconciled   atomic.Uint64
	reconcileRun atomic.Bool
	pushRun      atomic.Bool
	version      atomic.Uint64
}

// writeState writes state.json; tests replace it to inject failures.
var writeState = writeStateFile

// NewManager loads <dir>/state.json and applies opt.LicenseFile.
func NewManager(opt ManagerOption) (*Manager, error) {
	m := &Manager{
		self:           opt.Self,
		trust:          opt.Trust,
		raft:           opt.Raft,
		peers:          opt.Peers,
		timeNow:        opt.Now,
		ledger:         NewLedger(nil),
		rev:            1, // never 0, so map zero-value never collides with m.rev in VotersAcked
		acked:          map[string]uint64{},
		conns:          map[ledgerKey]int{},
		connInstance:   map[ledgerKey]string{},
		validateTokens: validatePerMinute,
		reconcileCh:    make(chan struct{}),
	}
	if m.timeNow == nil {
		m.timeNow = time.Now
	}
	m.version.Store(1)
	if opt.Dir != "" {
		m.stateFile = filepath.Join(opt.Dir, StateFileName)
		if err := os.MkdirAll(opt.Dir, 0700); err != nil {
			return nil, err
		}
		if err := m.load(); err != nil {
			return nil, err
		}
	}
	m.diskRev, m.diskLedgerVer, m.diskRepairSeq = m.rev, m.ledgerVer, m.clock.RepairSeq
	if opt.LicenseFile != "" {
		if err := m.applyLicenseFile(opt.LicenseFile); err != nil {
			return nil, err
		}
	}
	m.refreshClock(m.now())
	return m, nil
}

func (m *Manager) now() int64 { return m.timeNow().Unix() }

func (m *Manager) load() error {
	s, err := readStateFile(m.stateFile)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	m.clusterID = s.ClusterID
	m.key = decodeInternalKey(s.InternalReadKey)
	m.clock = ClockState{Watermark: s.Watermark, RepairSeq: s.RepairSeq}
	if s.Ledger != nil {
		m.ledger = NewLedger(s.Ledger.Entries)
		m.ledgerVer = s.Ledger.LedgerVersion
	}
	certs, err := parseCertPair(m.trust, s.Newest, s.Prev)
	if err == nil && certs.Newest != nil && certs.Newest.Claims.DeploymentID != m.clusterID {
		err = fmt.Errorf("deployment %s is not cluster %s", certs.Newest.Claims.DeploymentID, m.clusterID)
	}
	if err != nil {
		m.kept = keptCerts{newest: s.Newest, prev: s.Prev, reason: err.Error()}
		glog.Errorf("license: the certificates in %s cannot be used: %v; running without a license. They stay in the file until a certificate is imported; a binary that trusts them still finds them (operations manual section 7)", m.stateFile, err)
		return nil
	}
	m.certs = certs
	return nil
}

func (m *Manager) certsToWriteLocked() (newest, prev string) {
	newest, prev = rawOf(m.certs.Newest), rawOf(m.certs.Prev)
	if newest == "" && prev == "" {
		return m.kept.newest, m.kept.prev
	}
	return newest, prev
}

func (m *Manager) applyLicenseFile(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("-license.file: %v", err)
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, MaxRequestBytes+1))
	if err != nil {
		return fmt.Errorf("-license.file: %v", err)
	}
	if len(raw) > MaxRequestBytes {
		return fmt.Errorf("-license.file %s: exceeds %d bytes", path, MaxRequestBytes)
	}
	c, err := ParseCertificate(bytes.TrimSpace(raw), m.trust)
	if err != nil {
		return fmt.Errorf("-license.file %s: %v", path, err)
	}
	if m.clusterID == "" {
		return fmt.Errorf("-license.file %s: this master has no cluster_id; run `weed license.init -mdir=<mdir> -clusterId=%s` first", path, c.Claims.DeploymentID)
	}
	if c.Claims.DeploymentID != m.clusterID {
		return fmt.Errorf("-license.file %s: %v", path, errorf(CodeDeploymentMismatch, "certificate is for another deployment"))
	}
	if n := m.certs.Newest; n != nil && (c.SameBytes(n) || c.Claims.Sequence < n.Claims.Sequence) {
		glog.V(0).Infof("license: -license.file sequence %d is already applied or superseded by %d", c.Claims.Sequence, n.Claims.Sequence)
		return nil
	}
	now := m.now()
	res, err := m.certs.CheckImport(c, m.clusterID, now, m.ledger.UsageAt(now))
	if err != nil {
		return fmt.Errorf("-license.file %s: %v", path, err)
	}
	m.certs = res.Certs
	if m.kept.newest != "" {
		m.kept = keptCerts{}
		m.clock.RepairSeq = 0
	}
	m.clock = m.clock.RepairOnImport(c, now)
	m.rev++
	glog.V(0).Infof("license: applied -license.file %s sequence %d%s", c.Claims.LicenseID, c.Claims.Sequence, changeNotice(res.Changes))
	return m.persist()
}

func (m *Manager) buildStateFileLocked(clusterID, newest, prev string, key []byte, clock ClockState, led LedgerSnapshot) *stateFile {
	if newest == "" && prev == "" {
		newest, prev = m.kept.newest, m.kept.prev
	}
	s := &stateFile{
		ClusterID: clusterID,
		Newest:    newest,
		Prev:      prev,
		Watermark: clock.Watermark,
		RepairSeq: clock.RepairSeq,
		Ledger:    &LedgerSnapshot{LedgerVersion: led.LedgerVersion, Entries: led.Entries},
	}
	if len(key) == InternalKeySize {
		s.InternalReadKey = EncodeInternalToken(key)
	}
	return s
}

func (m *Manager) writeFile(s *stateFile) error {
	if m.stateFile == "" {
		return nil
	}
	return writeState(m.stateFile, s)
}

func (m *Manager) isDurableLocked() bool {
	return !m.ledgerDirty && m.diskRev == m.rev && m.diskLedgerVer == m.ledgerVer && m.diskRepairSeq == m.clock.RepairSeq
}

// snapshotLedgerLocked returns a versioned copy of the ledger. Whenever
// m.ledgerDirty is set, a fresh LedgerVersion is assigned BEFORE returning so
// two different entry sets never share the same LedgerVersion.
func (m *Manager) snapshotLedgerLocked() LedgerSnapshot {
	if m.ledgerDirty {
		epoch := m.ledgerVer.Term
		if m.epochFor != 0 && m.ledgerEpoch > epoch {
			epoch = m.ledgerEpoch
		}
		if epoch == 0 {
			epoch = 1
		}
		m.ledgerVer = nextLedgerVersion(m.ledgerVer, epoch)
		m.ledgerDirty = false
		m.ledgerPending = true
	}
	return LedgerSnapshot{LedgerVersion: m.ledgerVer, Entries: m.ledger.Entries()}
}

// persist writes the current state.json under persistMu. Must be called without mu.
func (m *Manager) persist() error {
	m.persistMu.Lock()
	defer m.persistMu.Unlock()
	return m.persistWithLockHeld()
}

func (m *Manager) persistWithLockHeld() error {
	m.mu.Lock()
	newest, prev := m.certsToWriteLocked()
	led := m.snapshotLedgerLocked()
	s := m.buildStateFileLocked(m.clusterID, newest, prev, m.key, m.clock, led)
	rev, ledgerVer, repairSeq := m.rev, led.LedgerVersion, m.clock.RepairSeq
	m.lastClockSave = m.timeNow()
	m.mu.Unlock()
	if err := m.writeFile(s); err != nil {
		return err
	}
	m.mu.Lock()
	m.diskRev, m.diskLedgerVer, m.diskRepairSeq = rev, ledgerVer, repairSeq
	m.mu.Unlock()
	return nil
}

// ensureDurable returns once state.json holds the current state, serializing
// behind any in-flight write via persistMu.
func (m *Manager) ensureDurable() error {
	m.mu.Lock()
	durable := m.isDurableLocked()
	m.mu.Unlock()
	if durable {
		return nil
	}
	m.persistMu.Lock()
	defer m.persistMu.Unlock()
	m.mu.Lock()
	durable = m.isDurableLocked()
	m.mu.Unlock()
	if durable {
		return nil
	}
	return m.persistWithLockHeld()
}

func (m *Manager) persistOrLog() {
	if err := m.persist(); err != nil {
		glog.Errorf("license: write %s: %v", m.stateFile, err)
	}
}

// rollbackDiskWithPersistHeld immediately rewrites state.json from committed
// in-memory state after a post-writeFile abort while persistMu is still held,
// preventing a subsequent restart from resurrecting aborted state.
func (m *Manager) rollbackDiskWithPersistHeld() {
	m.mu.Lock()
	m.diskRev = 0
	m.mu.Unlock()
	if err := m.persistWithLockHeld(); err != nil {
		glog.Errorf("license: rollback %s: %v", m.stateFile, err)
	}
}

func (m *Manager) bumpLocked() {
	m.rev++
	m.version.Add(1)
}

func (m *Manager) stateLocked() State {
	return State{
		ClusterID:       m.clusterID,
		Newest:          rawOf(m.certs.Newest),
		Prev:            rawOf(m.certs.Prev),
		InternalReadKey: append([]byte(nil), m.key...),
		Clock:           m.clock,
	}
}

func (m *Manager) ledgerForPushLocked(term uint64) LedgerSnapshot {
	epoch := term
	if m.epochFor == term+1 {
		epoch = m.ledgerEpoch
	}
	if m.ledgerDirty || m.ledgerVer.Term != epoch {
		m.ledgerVer = nextLedgerVersion(m.ledgerVer, epoch)
		m.ledgerDirty, m.ledgerPending = false, true
	}
	return LedgerSnapshot{LedgerVersion: m.ledgerVer, Entries: m.ledger.Entries()}
}

func ledgerEpochFor(seen LedgerVersion, term uint64) uint64 {
	if seen.Term >= term {
		return seen.Term + 1
	}
	return term
}

func nextLedgerVersion(cur LedgerVersion, term uint64) LedgerVersion {
	if term < cur.Term {
		term = cur.Term
	}
	if cur.Term == term {
		return LedgerVersion{Term: term, Revision: cur.Revision + 1}
	}
	return LedgerVersion{Term: term, Revision: 1}
}

// Run drives clock checks, reconcile retries, ledger batches and state pushes
// until stop is closed.
func (m *Manager) Run(stop <-chan struct{}) {
	ticker := time.NewTicker(managerTickInterval)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			m.tick()
		}
	}
}

func (m *Manager) tick() {
	now := m.now()
	m.refreshClock(now)
	m.mu.Lock()
	saveClock := !m.isDurableLocked() || m.timeNow().Sub(m.lastClockSave) >= watermarkPersistSeconds*time.Second
	m.mu.Unlock()
	if saveClock {
		m.persistOrLog()
	}

	if !m.raft.IsLeader() {
		m.mu.Lock()
		m.pendingVoters = nil
		m.mu.Unlock()
		return
	}
	term := m.raft.Term()
	if m.reconciled.Load() != term+1 {
		m.mu.Lock()
		due := m.timeNow().Sub(m.lastReconcile) >= retryInterval
		m.mu.Unlock()
		if due && m.reconcileRun.CompareAndSwap(false, true) {
			go func() {
				defer m.reconcileRun.Store(false)
				m.reconcile(term)
			}()
		}
		return
	}
	m.mu.Lock()
	if !m.raft.IsLeader() || m.raft.Term() != term || m.reconciled.Load() != term+1 {
		m.mu.Unlock()
		return
	}
	if m.ledger.ExpireGrace(now) > 0 {
		m.ledgerDirty = true
	}
	m.mu.Unlock()
	m.replicateLedger(term)
	m.pushPending(term)
	m.retryPromotions()
}

func (m *Manager) refreshClock(now int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.refreshClockLocked(now)
}

func (m *Manager) syncDenyReasonLocked(now int64) {
	var deny Reason
	if m.clock.Suspect(now) {
		deny = ReasonClockSuspect
	}
	if deny != m.denyReason {
		if deny != "" {
			glog.Errorf("license: wall clock %d is behind watermark %d; data reads are denied with %s", now, m.clock.Watermark, deny)
		} else {
			glog.Warningf("license: wall clock has passed the watermark again")
		}
		m.denyReason = deny
		m.version.Add(1)
	}
}

func (m *Manager) refreshClockLocked(now int64) {
	if !m.clock.Suspect(now) {
		m.clock = m.clock.Advance(now)
	}
	m.syncDenyReasonLocked(now)
}

func (m *Manager) notifyReconciledLocked() {
	close(m.reconcileCh)
	m.reconcileCh = make(chan struct{})
}

// Reconciling reports whether this master is leader but has not finished
// reconciling for the current term.
func (m *Manager) Reconciling() bool {
	return m.raft != nil && m.raft.IsLeader() && m.reconciled.Load() != m.raft.Term()+1
}

// WaitReconciled waits until this master is a reconciled leader, waking
// immediately when reconcile completes.
func (m *Manager) WaitReconciled(ctx context.Context) error {
	isReconciledLeader := func() bool {
		if !m.raft.IsLeader() {
			return false
		}
		term := m.raft.Term()
		return m.reconciled.Load() == term+1 && m.raft.IsLeader()
	}
	for {
		if isReconciledLeader() {
			return nil
		}
		m.mu.Lock()
		ch := m.reconcileCh
		m.mu.Unlock()
		if isReconciledLeader() {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ch:
		case <-time.After(200 * time.Millisecond):
		}
	}
}

func (m *Manager) leaderTerm() (uint64, error) {
	if !m.raft.IsLeader() {
		return 0, errorf(CodeNotLeader, "leader is %q", m.raft.Leader())
	}
	term := m.raft.Term()
	if m.reconciled.Load() != term+1 {
		return 0, &Error{Code: CodeReconciling}
	}
	return term, nil
}

// ImportOutcome is the result of POST /license/import.
type ImportOutcome struct {
	Accepted     bool                `json:"accepted"`
	Unchanged    bool                `json:"unchanged"`
	EffectiveNow bool                `json:"effective_now"`
	StateVersion uint64              `json:"state_version"`
	VotersOK     []string            `json:"voters_ok"`
	PeersFailed  []string            `json:"peers_failed"`
	Certificate  *CertificateSummary `json:"certificate"`
	Changes      []Change            `json:"changes"`
}

// ValidateOutcome is the result of POST /license/validate.
type ValidateOutcome struct {
	Valid        bool                `json:"valid"`
	Unchanged    bool                `json:"unchanged"`
	EffectiveNow bool                `json:"effective_now"`
	Certificate  *CertificateSummary `json:"certificate"`
	Changes      []Change            `json:"changes"`
}

// Import imports a certificate on the leader (contract 1.5) using write-ahead
// persistence (so disk failure never mutates memory or pushes unpersisted
// state) and commits it to a voter majority.
func (m *Manager) Import(raw []byte) (*ImportOutcome, error) {
	c, err := ParseCertificate(bytes.TrimSpace(raw), m.trust)
	if err != nil {
		return nil, err
	}
	m.opMu.Lock()
	defer m.opMu.Unlock()
	term, err := m.leaderTerm()
	if err != nil {
		return nil, err
	}
	mem, err := m.raft.Membership()
	if err != nil {
		return nil, err
	}
	now := m.now()

	m.persistMu.Lock()
	if !m.raft.IsLeader() || m.raft.Term() != term {
		m.persistMu.Unlock()
		return nil, errorf(CodeNotLeader, "lost leadership before importing certificate")
	}
	m.mu.Lock()
	if m.ledger.ExpireGrace(now) > 0 {
		m.ledgerDirty = true
	}
	used := m.ledger.Usage()
	used.Masters = mem.size()
	res, err := m.certs.CheckImport(c, m.clusterID, now, used)
	if err != nil {
		m.mu.Unlock()
		m.persistMu.Unlock()
		return nil, err
	}
	nextCerts := m.certs
	nextClock := m.clock
	nextRev := m.rev
	clearKept := false
	if !res.Unchanged {
		nextCerts = res.Certs
		if m.kept.newest != "" {
			clearKept = true
			nextClock.RepairSeq = 0
		}
		nextClock = nextClock.RepairOnImport(c, now)
		nextRev++
	} else {
		nextClock = nextClock.RepairOnImport(c, now)
	}
	needWrite := !res.Unchanged || nextClock.RepairSeq != m.clock.RepairSeq || !m.isDurableLocked()
	led := m.snapshotLedgerLocked()
	var sf *stateFile
	if needWrite {
		sf = m.buildStateFileLocked(m.clusterID, rawOf(nextCerts.Newest), rawOf(nextCerts.Prev), m.key, nextClock, led)
		m.lastClockSave = m.timeNow()
		// Invalidate diskRev BEFORE speculative writeFile so concurrent lock-free
		// fast paths (ApplySync / ensureDurable) cannot treat uncommitted disk
		// bytes as durable while persistMu is held.
		m.diskRev = 0
	}
	m.mu.Unlock()

	if needWrite {
		if err := m.writeFile(sf); err != nil {
			m.persistMu.Unlock()
			return nil, err
		}
	}

	if !m.raft.IsLeader() || m.raft.Term() != term {
		if needWrite {
			m.rollbackDiskWithPersistHeld()
		}
		m.persistMu.Unlock()
		return nil, errorf(CodeNotLeader, "lost leadership while persisting certificate")
	}
	m.mu.Lock()
	if !res.Unchanged {
		m.certs = nextCerts
		if clearKept {
			m.kept = keptCerts{}
		}
		m.rev = nextRev
		m.version.Add(1)
	}
	m.clock = nextClock
	m.syncDenyReasonLocked(now)
	if needWrite {
		m.diskRev, m.diskLedgerVer, m.diskRepairSeq = m.rev, led.LedgerVersion, m.clock.RepairSeq
	}
	st, rev := m.stateLocked(), m.rev
	m.mu.Unlock()
	m.persistMu.Unlock()

	if !res.Unchanged {
		glog.V(0).Infof("license: imported %s sequence %d%s", c.Claims.LicenseID, c.Claims.Sequence, changeNotice(res.Changes))
	}

	ctx, cancel := context.WithTimeout(context.Background(), lockedOpTimeout)
	defer cancel()
	votersOK, failed, ok := m.commit(ctx, term, rev, &st, nil)

	// If commit() adopted a higher certificate from a peer, do not falsely
	// report this lower sequence as Accepted=true.
	m.mu.Lock()
	superseded := m.rev != rev
	summary := c.Summary()
	if superseded && m.certs.Newest != nil {
		summary = m.certs.Newest.Summary()
	}
	m.mu.Unlock()

	out := &ImportOutcome{
		Accepted:     ok && !superseded,
		Unchanged:    res.Unchanged,
		EffectiveNow: c.Claims.NotBefore <= now,
		StateVersion: m.version.Load(),
		VotersOK:     votersOK,
		PeersFailed:  failed,
		Certificate:  summary,
		Changes:      res.Changes,
	}
	if !ok {
		return out, errorf(CodePartialCommit, "%d of %d voters confirmed; failed: %s", len(votersOK), len(votersOK)+len(failed), strings.Join(failed, ","))
	}
	return out, nil
}

// Validate runs the import checks without changing anything. Rate-limited per process.
func (m *Manager) Validate(raw []byte) (*ValidateOutcome, error) {
	if !m.takeValidateToken() {
		return nil, errorf(CodeRateLimited, "at most %d validations per minute", validatePerMinute)
	}
	c, err := ParseCertificate(bytes.TrimSpace(raw), m.trust)
	if err != nil {
		return nil, err
	}
	if m.Reconciling() {
		return nil, &Error{Code: CodeReconciling}
	}
	mem, err := m.raft.Membership()
	if err != nil {
		return nil, err
	}
	now := m.now()
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.clusterID == "" {
		return nil, &Error{Code: CodeReconciling}
	}
	// Count only non-expired ledger entries without mutating follower ledger state.
	used := Usage{Masters: mem.size()}
	for _, e := range m.ledger.entries {
		if e.Online || now-e.LastSeen < LedgerGraceSeconds {
			used.add(e.Type, 1)
		}
	}
	res, err := m.certs.CheckImport(c, m.clusterID, now, used)
	if err != nil {
		return nil, err
	}
	return &ValidateOutcome{Valid: true, Unchanged: res.Unchanged, EffectiveNow: c.Claims.NotBefore <= now, Certificate: c.Summary(), Changes: res.Changes}, nil
}

func changeNotice(changes []Change) string {
	if len(changes) == 0 {
		return ""
	}
	codes := make([]string, len(changes))
	for i, c := range changes {
		codes[i] = fmt.Sprint(c["code"])
	}
	return "; changes: " + strings.Join(codes, ", ")
}

func (m *Manager) takeValidateToken() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	t := m.timeNow()
	if !m.validateAt.IsZero() {
		if dt := t.Sub(m.validateAt); dt > 0 {
			m.validateTokens = min(validatePerMinute, m.validateTokens+dt.Minutes()*validatePerMinute)
		}
	}
	m.validateAt = t
	if m.validateTokens < 1 {
		return false
	}
	m.validateTokens--
	return true
}

func (m *Manager) checkSender(from LeaderInfo) error {
	leader, term := m.raft.Leader(), m.raft.Term()
	if from.Address == m.self || from.Address != leader || from.Term != term {
		return errorf(CodeNotLeader, "sender %s term %d is not the current leader %q term %d", from.Address, from.Term, leader, term)
	}
	return nil
}

// State returns the local license state (GetLicense with include_state).
func (m *Manager) State() State {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.stateLocked()
}

// Ledger returns a versioned local ledger snapshot (GetLedger).
func (m *Manager) Ledger() LedgerSnapshot {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.snapshotLedgerLocked()
}
