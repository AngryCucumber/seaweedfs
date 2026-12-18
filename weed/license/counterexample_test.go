package license

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestCounterexample_P0_1_StaleReconcileClobbersCommittedStateAndBumpsEpoch
// Proves that a deposed leader resuming reconcileLocked after another leader
// committed seq 2 + ledger (2,2) overwrites its own disk back to seq 1 with an
// empty ledger stamped at a HIGHER epoch (3,1), causing permanent rollback of
// committed certificates and committed ledger entries.
func TestCounterexample_P0_1_StaleReconcileClobbersCommittedStateAndBumpsEpoch(t *testing.T) {
	// Prepare a stale reconcile on m1 for term 2 with enough peers so m.merge()
	// (lines 695-713, outside m.mu) takes ~2ms of Ed25519 verification while m2
	// wins term 3, imports seq 2, admits v1, and commits both to m1.
	c := newFakeCluster(t, "m1", "m2", "m3", "m4", "m5", "m6", "m7")
	c.startAll()
	c.elect("m1")
	if _, err := c.m("m1").Import(certRaw(t, 1, withLimits(7, 10, 2))); err != nil {
		t.Fatal(err)
	}

	// Retry up to 20 times to hit the unlocked m.merge() window (lines 694-714).
	for attempt := 0; attempt < 20; attempt++ {
		c.mu.Lock()
		c.leader = "m1"
		c.term += 2
		staleTerm := c.term
		newTerm := staleTerm + 1
		c.onCollect = nil
		c.mu.Unlock()

		var collectedCount atomic.Int32
		allCollected := make(chan struct{})
		var closeOnce sync.Once
		c.mu.Lock()
		c.onCollect = func(peer string) {
			if collectedCount.Add(1) == 6 {
				closeOnce.Do(func() { close(allCollected) })
			}
		}
		c.mu.Unlock()

		reconcileDone := make(chan struct{})
		go func() {
			defer close(reconcileDone)
			c.m("m1").reconcile(staleTerm)
		}()
		<-allCollected

		// Immediately step m2 to newTerm and push seq 2 + ledger [v1] to m1
		// while m1 is verifying 6 peers' Ed25519 signatures in m.merge() (lines 695-713).
		c.mu.Lock()
		c.leader = "m2"
		c.term = newTerm
		c.onCollect = nil
		c.mu.Unlock()
		seq2 := mustCert(t, func(cl map[string]interface{}) {
			cl["sequence"] = int64(attempt + 2)
			cl["limits"] = map[string]interface{}{"max_master_nodes": 7, "max_volume_servers": 10, "max_filers": 2}
		})
		st2 := State{
			ClusterID:       testDeployment,
			Newest:          seq2.Raw(),
			InternalReadKey: c.m("m2").State().InternalReadKey,
		}
		if _, err := c.m("m1").ApplySync(LeaderInfo{Address: "m2", Term: newTerm}, st2); err != nil {
			t.Fatalf("m1 ApplySync: %v", err)
		}
		committedLed := LedgerSnapshot{
			LedgerVersion: LedgerVersion{Term: newTerm, Revision: 2},
			Entries:       []LedgerEntry{{Address: "10.0.0.1:8080", Type: NodeVolumeServer, LastSeen: c.now.Load(), Online: true}},
		}
		if err := c.m("m1").ApplyLedgerSync(LeaderInfo{Address: "m2", Term: newTerm}, committedLed); err != nil {
			t.Fatalf("m1 ApplyLedgerSync: %v", err)
		}
		<-reconcileDone

		gotSeq := c.m("m1").Status().Newest.Sequence
		m1Led := c.m("m1").Ledger()
		if gotSeq < seq2.Claims.Sequence {
			t.Fatalf("COUNTEREXAMPLE [P0-1] (attempt %d): stale reconcile downgraded m1 from committed seq %d back to seq %d; ledger=%+v (%d entries) vs committed %+v (1 entry)",
				attempt, seq2.Claims.Sequence, gotSeq, m1Led.LedgerVersion, len(m1Led.Entries), committedLed.LedgerVersion)
		}
		if len(m1Led.Entries) == 0 && !m1Led.LedgerVersion.Less(committedLed.LedgerVersion) {
			t.Fatalf("COUNTEREXAMPLE [P0-1] (attempt %d): stale reconcile erased ledger [v1] and stamped empty ledger with higher version %+v > committed %+v",
				attempt, m1Led.LedgerVersion, committedLed.LedgerVersion)
		}
		// Reset m1 back to seq 1 for next attempt if m1 beat us before line 691.
		c.m("m1").mu.Lock()
		c.m("m1").certs = Certs{Newest: mustCert(t, func(cl map[string]interface{}) {
			cl["sequence"] = 1
			cl["limits"] = map[string]interface{}{"max_master_nodes": 7, "max_volume_servers": 10, "max_filers": 2}
		})}
		c.m("m1").ledger = NewLedger(nil)
		c.m("m1").mu.Unlock()
	}
}

// TestCounterexample_P0_2_JoinRemoveMasterBreaksQuorumIntersection
// Proves that because JoinMaster does not check term/rev before AddVoter, a
// deposed leader holding opMu can promote an outdated nonvoter after seq 2 was
// committed to a majority, allowing a subsequent election on {m3(seq1), m4(seq1)}
// or removal of m2 to lose committed seq 2.
func TestCounterexample_P0_2_JoinRemoveMasterBreaksQuorumIntersection(t *testing.T) {
	c := newFakeCluster(t, "m1", "m2", "m3")
	c.startAll()
	c.elect("m1")
	if _, err := c.m("m1").Import(certRaw(t, 1, withLimits(5, 10, 2))); err != nil {
		t.Fatal(err)
	}
	c.start("m4", nil)

	// Hook SyncLedger delivery to m4 so JoinMaster pauses right after syncing
	// seq 1 to m4 and before calling AddVoter.
	syncedM4 := make(chan struct{})
	resumeJoin := make(chan struct{})
	var once sync.Once
	c.mu.Lock()
	c.onLedgerSync = func(peer string) {
		if peer == "m4" {
			once.Do(func() {
				close(syncedM4)
				<-resumeJoin
			})
		}
	}
	c.mu.Unlock()
	baseRaftM1 := c.m("m1").raft

	joinDone := make(chan error, 1)
	go func() {
		joinDone <- c.m("m1").JoinMaster(context.Background(), "m4", "m4", true)
	}()
	<-syncedM4
	c.mu.Lock()
	c.onLedgerSync = nil
	c.mu.Unlock()

	// Meanwhile m2 wins term 2, imports seq 2, and commits to {m1, m2} (m3 and m4 unreachable).
	c.setDown(true, "m3", "m4")
	c.elect("m2")
	if _, err := c.m("m2").Import(certRaw(t, 2, withLimits(5, 10, 2))); err != nil {
		t.Fatalf("m2 import seq 2: %v", err)
	}
	c.setDown(false, "m3", "m4")

	// m1 regains leadership in term 3 (reconcile is blocked behind JoinMaster's opMu)
	// and resumes AddVoter(m4) without checking term or rev!
	c.mu.Lock()
	c.leader = "m1"
	c.term++
	c.mu.Unlock()
	close(resumeJoin)
	if err := <-joinDone; err != nil {
		// If JoinMaster properly rejected stale term/rev, it would return an error.
		return
	}

	// Now m4 (still holding seq 1!) was promoted to voter even though seq 2 was committed!
	mem, _ := baseRaftM1.Membership()
	if mem.isVoter("m4") && c.m("m4").Status().Newest.Sequence < 2 {
		t.Fatalf("COUNTEREXAMPLE [P0-2]: stale JoinMaster promoted m4 (seq %d) to voter after seq 2 was committed; voters=%v",
			c.m("m4").Status().Newest.Sequence, mem.Voters)
	}
}

type hookedRaft struct {
	Raft
	onAddVoter func(id, addr string) error
}

func (h *hookedRaft) AddVoter(id, addr string) error {
	if h.onAddVoter != nil {
		return h.onAddVoter(id, addr)
	}
	return h.Raft.AddVoter(id, addr)
}

// TestCounterexample_P1_2_VotersAckedZeroValueBugOnDeadPeer
// Proves that after restart/failover when m.rev == 0, Status().VotersAcked
// reports completely dead/down voters as acknowledged due to Go map zero-value
// m.acked[v] == 0 == m.rev.
func TestCounterexample_P1_2_VotersAckedZeroValueBugOnDeadPeer(t *testing.T) {
	c := newFakeCluster(t, "m1", "m2", "m3")
	c.startAll()
	c.elect("m1")
	if _, err := c.m("m1").Import(certRaw(t, 1, withLimits(3, 10, 2))); err != nil {
		t.Fatal(err)
	}

	// Restart m1 from disk (m.rev starts at 0) while m3 is completely down.
	c.setDown(true, "m3")
	c.start("m1", nil)
	c.elect("m1")

	st := c.m("m1").Status()
	for _, v := range st.VotersAcked {
		if v == "m3" {
			t.Fatalf("COUNTEREXAMPLE [P1-2]: dead voter m3 reported in VotersAcked=%v (VotersPending=%v) because m.rev==0 matches map zero value",
				st.VotersAcked, st.VotersPending)
		}
	}
}

// TestCounterexample_P1_3_ClockMergeErasesClockSuspectOnFutureIssuedCert
// Proves that ClockState.Merge clamps in.Watermark to local now before checking
// in.RepairSeq > c.RepairSeq, clearing CLOCK_SUSPECT on a rolled-back master
// when a routine renewal issued in the future (issued_at > local now) is synced.
func TestCounterexample_P1_3_ClockMergeErasesClockSuspectOnFutureIssuedCert(t *testing.T) {
	const year2020 = int64(1577836800)
	const year2027 = int64(t2027)

	// Follower had watermark 2027 (seq 1), then its system clock was rolled back to 2020.
	rolledBack := ClockState{Watermark: year2027, RepairSeq: 1}
	if !rolledBack.Suspect(year2020) {
		t.Fatal("precondition: follower must be CLOCK_SUSPECT at 2020")
	}

	// Healthy leader imports routine renewal seq 2 issued in 2027 (issued_at > 2020)
	// and syncs {Watermark: 2027, RepairSeq: 2} to the rolled-back follower.
	leaderClock := ClockState{Watermark: year2027, RepairSeq: 2}
	merged := rolledBack.Merge(leaderClock, year2020)

	if !merged.Suspect(year2020) {
		t.Fatalf("COUNTEREXAMPLE [P1-3]: routine future-issued sync erased CLOCK_SUSPECT on rolled-back follower (watermark dropped %d -> %d)",
			rolledBack.Watermark, merged.Watermark)
	}
}

// TestCounterexample_P1_4_FailedPersistMutatesMemoryAndPushesToNodes
// Proves that when persist() fails during Import, Import returns an error yet
// leaves the new certificate in memory and bumps StateVersion so nodes
// immediately receive the unpersisted certificate.
func TestCounterexample_P1_4_FailedPersistMutatesMemoryAndPushesToNodes(t *testing.T) {
	c := newFakeCluster(t, "m1")
	c.startAll()
	c.elect("m1")
	if _, err := c.m("m1").Import(certRaw(t, 1, withLimits(3, 10, 2))); err != nil {
		t.Fatal(err)
	}
	vBefore := c.m("m1").StateVersion()

	origWrite := writeState
	writeState = func(string, *stateFile) error { return errors.New("ENOSPC") }
	defer func() { writeState = origWrite }()

	_, err := c.m("m1").Import(certRaw(t, 2, withLimits(3, 10, 2)))
	if err == nil {
		t.Fatal("expected persist error")
	}

	// Invariant: a failed persist must not mutate memory or push unpersisted state to nodes.
	u := c.m("m1").Update(false)
	if c.m("m1").StateVersion() != vBefore || c.m("m1").Status().Newest.Sequence != 1 || u.NewestCertificate != c.m("m1").certs.Newest.Raw() {
		if c.m("m1").Status().Newest.Sequence == 2 {
			t.Fatalf("COUNTEREXAMPLE [P1-4]: failed Import (ENOSPC) mutated memory to seq 2 and bumped StateVersion %d -> %d",
				vBefore, c.m("m1").StateVersion())
		}
	}
}

// TestCounterexample_P1_5_NodeTickApplyRaceCausesBlackout
// Proves that Guard.clock advancing before Guard.snap swaps on a seamless
// Prev -> Newest boundary causes spurious 403 EXPIRED on AllowRead.
func TestCounterexample_P1_5_NodeTickApplyRaceCausesBlackout(t *testing.T) {
	trust := testTrust(t)
	now := int64(t2026 + 999)
	n := NewNode(trust, "")
	n.clock.timeNow = func() time.Time { return time.Unix(now, 0) }

	prev := certWith(t, 1, t2026, t2026+1000, FeatureDataRead)
	newest := certWith(t, 2, t2026+1000, t2027, FeatureDataRead)
	n.Apply(&Update{
		NewestCertificate: newest.Raw(),
		PrevCertificate:   prev.Raw(),
		MasterNowUnixMs:   now * 1000,
		ClusterID:         testDeployment,
	})
	if ok, _ := n.Guard().AllowRead(); !ok {
		t.Fatal("precondition: must be allowed at t=t2026+999")
	}

	// Hold n.mu (simulating concurrent Apply or slow lock acquisition) while Tick runs
	// at the exact seamless transition boundary t = t2026+1000.
	now = t2026 + 1000
	n.mu.Lock()
	tickDone := make(chan struct{})
	go func() {
		defer close(tickDone)
		n.Tick()
	}()
	// Wait briefly until Tick has stored g.clock = t2026+1000 before blocking on n.mu.
	deadline := time.Now().Add(time.Second)
	for n.Guard().Now() < now && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	ok, snap := n.Guard().AllowRead()
	n.mu.Unlock()
	<-tickDone

	if !ok {
		t.Fatalf("COUNTEREXAMPLE [P1-5]: AllowRead() denied with %s at seamless Prev->Newest boundary during Tick()",
			snap.Reason(n.Guard().Now()))
	}
}

// TestCounterexample_P1_6_DirtyLedgerBreaksVersionImmutability
// Proves that calling GetLedger() / persist() while ledgerDirty == true returns
// two distinct entry sets under the exact same LedgerVersion (Term, Revision).
func TestCounterexample_P1_6_DirtyLedgerBreaksVersionImmutability(t *testing.T) {
	c := newFakeCluster(t, "m1")
	c.startAll()
	c.elect("m1")
	if _, err := c.m("m1").Import(certRaw(t, 1, withLimits(3, 10, 2))); err != nil {
		t.Fatal(err)
	}

	snap1 := c.m("m1").Ledger()
	if err := c.m("m1").AdmitNode(NodeVolumeServer, "10.0.0.1:8080", "i1"); err != nil {
		t.Fatal(err)
	}
	snap2 := c.m("m1").Ledger()

	if snap1.LedgerVersion == snap2.LedgerVersion && !sameEntries(snap1.Entries, snap2.Entries) {
		t.Fatalf("COUNTEREXAMPLE [P1-6]: same LedgerVersion %+v served two different entry sets (%d vs %d entries)",
			snap1.LedgerVersion, len(snap1.Entries), len(snap2.Entries))
	}
}

// TestCounterexample_P2_3_ImportReturnsOKAfterAdoptAhead
// Proves Import(seq 2) returns accepted=true / nil error even after commit()
// adopted seq 3 from a peer via adoptAhead.
func TestCounterexample_P2_3_ImportReturnsOKAfterAdoptAhead(t *testing.T) {
	c := newFakeCluster(t, "m1", "m2", "m3")
	c.startAll()
	c.elect("m1")
	if _, err := c.m("m1").Import(certRaw(t, 1, withLimits(3, 10, 2))); err != nil {
		t.Fatal(err)
	}

	// m3 privately holds seq 3 (e.g. started with -license.file).
	c.m("m3").mu.Lock()
	c.m("m3").certs = Certs{Newest: mustCert(t, func(cl map[string]interface{}) { cl["sequence"] = 3 })}
	c.m("m3").mu.Unlock()

	out, err := c.m("m1").Import(certRaw(t, 2, withLimits(3, 10, 2)))
	if err == nil && out.Accepted && c.m("m1").Status().Newest.Sequence == 3 {
		t.Fatalf("COUNTEREXAMPLE [P2-3]: Import(seq 2) returned Accepted=true (err=nil) while manager actually adopted seq 3")
	}
}

// TestCounterexample_P2_4_MasterAcceptsMismatchedPrevDeployment
// Proves parseCertPair and Manager.ApplySync fail to validate Prev.DeploymentID,
// accepting a pair that volume servers / filers will reject.
func TestCounterexample_P2_4_MasterAcceptsMismatchedPrevDeployment(t *testing.T) {
	otherDeploy := "11111111-2222-3333-4444-555555555555"
	newest := certWith(t, 2, t2026+1000, t2027, FeatureDataRead)
	prevOther := mustCert(t, func(c map[string]interface{}) {
		c["sequence"] = 1
		c["deployment_id"] = otherDeploy
	})
	c := newFakeCluster(t, "m1", "m2")
	c.startAll()
	term := c.elect("m1")

	_, err := c.m("m2").ApplySync(LeaderInfo{Address: "m1", Term: term}, State{
		ClusterID: testDeployment,
		Newest:    newest.Raw(),
		Prev:      prevOther.Raw(),
	})
	if err == nil {
		t.Fatalf("COUNTEREXAMPLE [P2-4]: ApplySync accepted Prev certificate belonging to deployment %s under cluster %s",
			otherDeploy, testDeployment)
	}
}

// TestCounterexample_P2_6_StaleDenyReasonAfterClockRepair
// Proves that importing a clock-repairing certificate leaves m.denyReason =
// CLOCK_SUSPECT until the next 1s tick, pushing CLOCK_SUSPECT in Update().
func TestCounterexample_P2_6_StaleDenyReasonAfterClockRepair(t *testing.T) {
	c := newFakeCluster(t, "m1")
	c.startAll()
	c.elect("m1")
	if _, err := c.m("m1").Import(certRaw(t, 1, withLimits(3, 10, 2))); err != nil {
		t.Fatal(err)
	}
	// Advance watermark to current clock, then roll clock back 100s -> CLOCK_SUSPECT.
	c.m("m1").refreshClock(c.now.Load())
	c.now.Add(-100)
	c.m("m1").refreshClock(c.now.Load())
	if c.m("m1").Status().Status != ReasonClockSuspect {
		t.Fatal("precondition: must be CLOCK_SUSPECT")
	}
	// Import seq 2 with issued_at <= now to repair clock.
	now := c.now.Load()
	if _, err := c.m("m1").Import(certRaw(t, 2, func(cl map[string]interface{}) {
		cl["issued_at"] = now - 10
		cl["not_before"] = now - 10
		cl["expires_at"] = t2027
	})); err != nil {
		t.Fatal(err)
	}
	if u := c.m("m1").Update(false); u.MasterDenyReason == string(ReasonClockSuspect) {
		t.Fatalf("COUNTEREXAMPLE [P2-6]: Update() still sends MasterDenyReason=%q immediately after successful clock-repair Import",
			u.MasterDenyReason)
	}
}

// TestCounterexample_P2_9_ApplyLicenseFileCountsExpiredGrace
// Proves that NewManager with -license.file fails with LICENSE_NODE_LIMIT_TOO_SMALL
// against offline ledger entries whose 10-minute grace period expired hours ago.
func TestCounterexample_P2_9_ApplyLicenseFileCountsExpiredGrace(t *testing.T) {
	mdir := t.TempDir()
	if _, err := InitState(mdir, testDeployment); err != nil {
		t.Fatal(err)
	}
	stateDir := filepath.Join(mdir, StateDirName)
	now := int64(t2026 + 3600)
	// Write state.json with 2 offline volume servers whose grace expired 1 hour ago.
	st := &stateFile{
		ClusterID: testDeployment,
		Ledger: &LedgerSnapshot{
			LedgerVersion: LedgerVersion{Term: 1, Revision: 2},
			Entries: []LedgerEntry{
				{Address: "v1:8080", Type: NodeVolumeServer, LastSeen: now - LedgerGraceSeconds - 3600, Online: false},
				{Address: "v2:8080", Type: NodeVolumeServer, LastSeen: now - LedgerGraceSeconds - 3600, Online: false},
			},
		},
	}
	if err := writeStateFile(filepath.Join(stateDir, StateFileName), st); err != nil {
		t.Fatal(err)
	}
	licFile := filepath.Join(t.TempDir(), "lic.jws")
	if err := os.WriteFile(licFile, certRaw(t, 1, withLimits(3, 1, 1)), 0600); err != nil {
		t.Fatal(err)
	}

	_, err := NewManager(ManagerOption{
		Dir:         stateDir,
		Self:        "m1",
		Trust:       testTrust(t),
		LicenseFile: licFile,
		Now:         func() time.Time { return time.Unix(now, 0) },
	})
	if err != nil && strings.Contains(err.Error(), string(CodeNodeLimitTooSmall)) {
		t.Fatalf("COUNTEREXAMPLE [P2-9]: applyLicenseFile rejected downgrade because expired grace entries were not expired: %v", err)
	}
}

// TestCounterexample_P3_1_WriteDeniedFalseFeatureMissing
// Proves that if clock advances from notBefore-1 to notBefore between AllowRead
// returning false and WriteDenied calling s.Reason(g.Now()), WriteDenied reports
// a bogus FEATURE_MISSING header for a certificate that HAS DATA_READ.
func TestCounterexample_P3_1_WriteDeniedFalseFeatureMissing(t *testing.T) {
	cert := certWith(t, 1, t2026+100, t2027, FeatureDataRead)
	g := newGuard()
	g.setState(newSnapshot("", cert, testDeployment), t2026+99) // NOT_YET_VALID

	ok, snap := g.AllowRead()
	if ok {
		t.Fatal("precondition: expected denied at notBefore-1")
	}
	// Clock ticks across notBefore right before WriteDenied runs.
	g.setState(newSnapshot("", cert, testDeployment), t2026+100)
	rec := httptest.NewRecorder()
	g.WriteDenied(rec, snap)

	gotReason := rec.Header().Get(ReasonHeader)
	if gotReason == string(ReasonFeatureMissing) && rec.Code == http.StatusForbidden {
		t.Fatalf("COUNTEREXAMPLE [P3-1]: WriteDenied emitted bogus %s for a cert with DATA_READ across notBefore boundary", gotReason)
	}
}

// TestRegression_P0_ClockMergeWithNormalNTPSkewDoesNotBurnRepairSeq covers P0-REG-1:
// 1. A follower lagging 2s behind the leader's ticking clock must still repair
//    CLOCK_SUSPECT cleanly when receiving a repair certificate with issued_at <= followerNow.
// 2. A genuinely rolled-back follower refusing a future-issued repair certificate
//    must NOT burn its RepairSeq, so fixing the clock and retrying the same sync
//    repairs CLOCK_SUSPECT without requiring a brand-new certificate sequence.
func TestRegression_P0_ClockMergeWithNormalNTPSkewDoesNotBurnRepairSeq(t *testing.T) {
	c := newFakeCluster(t, "m1", "m2")
	var m2Lag atomic.Int64
	c.start("m1", nil)
	c.start("m2", func(opt *ManagerOption) {
		opt.Now = func() time.Time { return time.Unix(c.now.Load()-m2Lag.Load(), 0) }
	})
	c.elect("m1")

	baseNow := c.now.Load()
	if _, err := c.m("m1").Import(certRaw(t, 1, withLimits(3, 10, 2))); err != nil {
		t.Fatal(err)
	}

	// Simulate clock jump forward by 1 day on both nodes, then back to baseNow -> CLOCK_SUSPECT.
	c.now.Store(baseNow + 86400)
	c.m("m1").refreshClock(c.now.Load())
	c.m("m2").refreshClock(c.now.Load())
	c.now.Store(baseNow + 20)
	// Normal 2s NTP lag on follower m2 relative to leader m1.
	m2Lag.Store(2)
	c.m("m1").refreshClock(c.now.Load())
	c.m("m2").refreshClock(c.now.Load() - m2Lag.Load())

	if c.m("m1").Status().Status != ReasonClockSuspect || c.m("m2").Status().Status != ReasonClockSuspect {
		t.Fatalf("precondition: expected both masters CLOCK_SUSPECT, got m1=%s m2=%s",
			c.m("m1").Status().Status, c.m("m2").Status().Status)
	}

	// Leader imports repair cert seq 2 issued 60s in the past (issued_at <= both m1 and m2).
	// Leader's clock watermark advances to leaderNow = baseNow + 20 (2s ahead of m2).
	repairCert := certRaw(t, 2, func(cl map[string]interface{}) {
		cl["issued_at"] = baseNow - 40
		cl["not_before"] = baseNow - 40
		cl["expires_at"] = t2027
		cl["limits"] = map[string]interface{}{"max_master_nodes": 3, "max_volume_servers": 10, "max_filers": 2}
	})
	if _, err := c.m("m1").Import(repairCert); err != nil {
		t.Fatalf("import repair cert seq 2: %v", err)
	}
	// Leader ticks its watermark forward, then re-syncs m2.
	c.m("m1").refreshClock(c.now.Load())
	st1 := c.m("m1").State()
	if _, err := c.m("m2").ApplySync(LeaderInfo{Address: "m1", Term: c.term}, st1); err != nil {
		t.Fatalf("m2 ApplySync: %v", err)
	}

	if got := c.m("m2").Status().Status; got == ReasonClockSuspect {
		t.Fatalf("P0-REG-1 regression: follower m2 stuck in CLOCK_SUSPECT despite valid repair cert (issued_at <= followerNow) under 2s NTP skew; clock=%+v",
			c.m("m2").State().Clock)
	}

	// Part 2: Rolled-back follower (clock in 2020) refuses future-issued seq 3
	// WITHOUT burning RepairSeq, then repairs once its clock is corrected.
	const year2020 = int64(1577836800)
	cert3 := mustCert(t, func(cl map[string]interface{}) {
		cl["sequence"] = 3
		cl["issued_at"] = baseNow
		cl["not_before"] = baseNow
		cl["expires_at"] = t2027
	})
	rolledBack := ClockState{Watermark: baseNow + 86400, RepairSeq: 2}
	leaderClock := ClockState{Watermark: baseNow + 30, RepairSeq: 3}

	refused := rolledBack.MergeWithCert(leaderClock, cert3, year2020)
	if !refused.Suspect(year2020) {
		t.Fatalf("future-issued cert must not clear CLOCK_SUSPECT on rolled-back clock: %+v", refused)
	}
	if refused.RepairSeq != 2 {
		t.Fatalf("P0-REG-1 regression: refusing future-issued repair burned RepairSeq %d -> %d", rolledBack.RepairSeq, refused.RepairSeq)
	}

	// Once follower's clock is fixed to baseNow + 28 (still 2s behind leader's watermark!),
	// retrying the SAME sync must now succeed.
	repaired := refused.MergeWithCert(leaderClock, cert3, baseNow+28)
	if repaired.Suspect(baseNow+28) || repaired.RepairSeq != 3 {
		t.Fatalf("P0-REG-1 regression: follower failed to repair after fixing clock: %+v", repaired)
	}
}

// TestRegression_P0_ApplySyncClearsKeptAndRepairSeqOnTrustRootMigration covers P0-REM-3:
// When a cluster migrates trust roots and restarts with a new TrustStore (making old seq-5
// certs unreadable and stored in m.kept while clock holds high watermark + RepairSeq=5),
// followers receiving a trusted seq-1 cert via ApplySync must clear m.kept and RepairSeq,
// clear CLOCK_SUSPECT, and never re-infect the cluster on failover.
func TestRegression_P0_ApplySyncClearsKeptAndRepairSeqOnTrustRootMigration(t *testing.T) {
	c := newFakeCluster(t, "m1", "m2", "m3")
	c.startAll()
	c.elect("m1")

	baseNow := c.now.Load()
	// Install seq 5 under the old trust root, then simulate a future watermark + RepairSeq=5.
	if _, err := c.m("m1").Import(certRaw(t, 5, func(cl map[string]interface{}) {
		cl["issued_at"] = baseNow - 60
		cl["not_before"] = baseNow - 60
		cl["expires_at"] = t2027
		cl["limits"] = map[string]interface{}{"max_master_nodes": 3, "max_volume_servers": 10, "max_filers": 2}
	})); err != nil {
		t.Fatal(err)
	}
	// Push watermark 1 day ahead on all masters, then roll back clock to baseNow (CLOCK_SUSPECT).
	c.now.Store(baseNow + 86400)
	for _, id := range []string{"m1", "m2", "m3"} {
		c.m(id).refreshClock(c.now.Load())
		c.m(id).persistOrLog()
	}
	c.now.Store(baseNow)

	// Migrate all 3 masters to a brand-new Ed25519 trust root; old seq-5 certs move into m.kept.
	newKey := ed25519.NewKeyFromSeed([]byte("massdb-oss-rotated-trust-root-26"))
	newKid := "rotated-2026"
	newTrust, err := NewTrustStore(nil, trustManifestFor(newKid, newKey.Public().(ed25519.PublicKey)))
	if err != nil {
		t.Fatal(err)
	}
	c.trust = newTrust
	c.startAll()
	c.elect("m1")

	// Sign seq 1 under the new trust root.
	claims := baseClaims()
	claims["sequence"] = 1
	claims["issued_at"] = baseNow - 10
	claims["not_before"] = baseNow - 10
	claims["expires_at"] = t2027
	claims["limits"] = map[string]interface{}{"max_master_nodes": 3, "max_volume_servers": 10, "max_filers": 2}
	hdr, _ := json.Marshal(map[string]string{"alg": "Ed25519", "typ": certificateType, "kid": newKid})
	pay, _ := json.Marshal(claims)
	input := b64(hdr) + "." + b64(pay)
	newSeq1Raw := []byte(input + "." + b64(ed25519.Sign(newKey, []byte(input))))

	if _, err := c.m("m1").Import(newSeq1Raw); err != nil {
		t.Fatalf("import new trust-root seq 1 on m1: %v", err)
	}

	// Verify all followers cleared CLOCK_SUSPECT, cleared kept, and adopted seq 1.
	for _, id := range []string{"m1", "m2", "m3"} {
		st := c.m(id).Status()
		if st.Status != ReasonValid {
			t.Fatalf("P0-REM-3 regression: %s status=%s after trust-root migration sync (want VALID); clock=%+v",
				id, st.Status, c.m(id).State().Clock)
		}
		if st.Newest == nil || st.Newest.Sequence != 1 {
			t.Fatalf("%s newest=%v, want seq 1", id, st.Newest)
		}
		if c.m(id).kept.newest != "" {
			t.Fatalf("P0-REM-3 regression: %s still retains stale kept cert after syncing trusted seq 1", id)
		}
	}

	// Failover to follower m2 and verify m2 does NOT re-infect the cluster with CLOCK_SUSPECT.
	c.elect("m2")
	for _, id := range []string{"m1", "m2", "m3"} {
		if st := c.m(id).Status().Status; st != ReasonValid {
			t.Fatalf("P0-REM-3 regression: failover to m2 left %s in status=%s (want VALID)", id, st)
		}
	}
}

// TestRegression_P1_ApplyLicenseFilePreservesLedgerVersionImmutability covers P1-REG-1:
// Starting with -license.file against expired grace entries must succeed WITHOUT
// mutating the persisted ledger under the same LedgerVersion, so a subsequent
// SyncLedger from the leader at that version never fails with "differs from the local copy".
func TestRegression_P1_ApplyLicenseFilePreservesLedgerVersionImmutability(t *testing.T) {
	c := newFakeCluster(t, "m1", "m2")
	c.start("m1", nil)
	now := c.now.Load()

	// Seed m2's state.json with LedgerVersion 1/2 containing 2 expired offline nodes.
	mdir := t.TempDir()
	if _, err := InitState(mdir, testDeployment); err != nil {
		t.Fatal(err)
	}
	c.dirs["m2"] = mdir
	entries := []LedgerEntry{
		{Address: "v1:8080", Type: NodeVolumeServer, LastSeen: now - LedgerGraceSeconds - 3600, Online: false},
		{Address: "v2:8080", Type: NodeVolumeServer, LastSeen: now - LedgerGraceSeconds - 3600, Online: false},
	}
	st := &stateFile{
		ClusterID: testDeployment,
		Ledger:    &LedgerSnapshot{LedgerVersion: LedgerVersion{Term: 1, Revision: 2}, Entries: entries},
	}
	if err := writeStateFile(filepath.Join(mdir, StateDirName, StateFileName), st); err != nil {
		t.Fatal(err)
	}
	licFile := filepath.Join(t.TempDir(), "lic.jws")
	if err := os.WriteFile(licFile, certRaw(t, 1, withLimits(3, 1, 1)), 0600); err != nil {
		t.Fatal(err)
	}

	m2 := c.start("m2", func(opt *ManagerOption) {
		opt.LicenseFile = licFile
	})
	c.mu.Lock()
	c.leader = "m1"
	c.term = 1
	c.mu.Unlock()

	if err := m2.ApplyLedgerSync(LeaderInfo{Address: "m1", Term: 1}, LedgerSnapshot{
		LedgerVersion: LedgerVersion{Term: 1, Revision: 2},
		Entries:       entries,
	}); err != nil {
		t.Fatalf("P1-REG-1 regression: ApplyLedgerSync at version 1/2 failed after -license.file startup: %v", err)
	}
}

// TestRegression_P1_AdoptAheadWriteAheadAndPersistMuSerialized covers P1-REM-1:
// adoptAhead must serialize under persistMu and write-ahead persist before mutating
// memory or bumping StateVersion.
func TestRegression_P1_AdoptAheadWriteAheadAndPersistMuSerialized(t *testing.T) {
	c := newFakeCluster(t, "m1")
	c.startAll()
	c.elect("m1")
	if _, err := c.m("m1").Import(certRaw(t, 1, withLimits(3, 10, 2))); err != nil {
		t.Fatal(err)
	}
	vBefore := c.m("m1").StateVersion()

	origWrite := writeState
	writeState = func(string, *stateFile) error { return errors.New("ENOSPC") }
	defer func() { writeState = origWrite }()

	seq3 := mustCert(t, func(cl map[string]interface{}) {
		cl["sequence"] = 3
		cl["limits"] = map[string]interface{}{"max_master_nodes": 3, "max_volume_servers": 10, "max_filers": 2}
	})
	c.m("m1").adoptAhead([]State{{
		ClusterID:       testDeployment,
		Newest:          seq3.Raw(),
		InternalReadKey: c.m("m1").State().InternalReadKey,
	}})

	if c.m("m1").Status().Newest.Sequence != 1 || c.m("m1").StateVersion() != vBefore {
		t.Fatalf("P1-REM-1 regression: adoptAhead mutated memory/StateVersion despite ENOSPC (seq=%d ver=%d->%d)",
			c.m("m1").Status().Newest.Sequence, vBefore, c.m("m1").StateVersion())
	}
}

// TestRegression_P1_SnapshotLedgerVersionNeverRegressesAndFollowerCannotMutate covers P1-REM-2:
// After leading term 1 (epochFor=2, ledgerEpoch=1) and stepping down to receive
// term-2 ledger (2,1), snapshotLedgerLocked must never regress LedgerVersion back
// to (1,1), and follower AdmitNode/ReleaseNode must fail.
func TestRegression_P1_SnapshotLedgerVersionNeverRegressesAndFollowerCannotMutate(t *testing.T) {
	c := newFakeCluster(t, "m1", "m2")
	c.startAll()
	c.elect("m1")
	if _, err := c.m("m1").Import(certRaw(t, 1, withLimits(3, 10, 2))); err != nil {
		t.Fatal(err)
	}

	// Step m1 down; m2 wins term 2 and syncs ledger version (2,1) to m1.
	c.mu.Lock()
	c.leader = "m2"
	c.term = 2
	c.mu.Unlock()
	if err := c.m("m1").ApplyLedgerSync(LeaderInfo{Address: "m2", Term: 2}, LedgerSnapshot{
		LedgerVersion: LedgerVersion{Term: 2, Revision: 1},
		Entries:       []LedgerEntry{{Address: "v1:8080", Type: NodeVolumeServer, LastSeen: c.now.Load(), Online: false}},
	}); err != nil {
		t.Fatalf("ApplyLedgerSync (2,1): %v", err)
	}

	// Follower m1 must refuse AdmitNode and ReleaseNode.
	if err := c.m("m1").AdmitNode(NodeVolumeServer, "v2:8080", "i2"); err == nil {
		t.Fatal("follower AdmitNode unexpectedly succeeded")
	}
	if err := c.m("m1").ReleaseNode("v1:8080"); err == nil {
		t.Fatal("follower ReleaseNode unexpectedly succeeded")
	}

	// Even if ledgerDirty were set, snapshotLedgerLocked must advance monotonically (never regress to Term 1).
	c.m("m1").mu.Lock()
	c.m("m1").ledgerDirty = true
	snap := c.m("m1").snapshotLedgerLocked()
	c.m("m1").mu.Unlock()
	if snap.LedgerVersion.Term < 2 || !(LedgerVersion{Term: 2, Revision: 1}).Less(snap.LedgerVersion) {
		t.Fatalf("P1-REM-2 regression: snapshotLedgerLocked regressed LedgerVersion to %+v (want > {2 1})", snap.LedgerVersion)
	}
}

// TestRegression_P1_ReconcilePreservesDisconnectDuringDiskWrite covers P1-REM-3:
// A DisconnectNode arriving while reconcileLocked released m.mu during writeFile
// must not be overwritten with Online: true.
func TestRegression_P1_ReconcilePreservesDisconnectDuringDiskWrite(t *testing.T) {
	c := newFakeCluster(t, "m1")
	c.startAll()
	c.elect("m1")
	if _, err := c.m("m1").Import(certRaw(t, 1, withLimits(3, 10, 2))); err != nil {
		t.Fatal(err)
	}
	if err := c.m("m1").AdmitNode(NodeVolumeServer, "v1:8080", "inst1"); err != nil {
		t.Fatal(err)
	}

	// Intercept writeState during the next reconcile to fire DisconnectNode concurrently.
	origWrite := writeState
	var fired atomic.Bool
	writeState = func(p string, s *stateFile) error {
		if fired.CompareAndSwap(false, true) {
			c.m("m1").DisconnectNode(NodeVolumeServer, "v1:8080")
		}
		return origWrite(p, s)
	}
	defer func() { writeState = origWrite }()

	c.elect("m1")
	snap := c.m("m1").Ledger()
	for _, e := range snap.Entries {
		if e.Address == "v1:8080" && e.Online {
			t.Fatalf("P1-REM-3 regression: v1:8080 remained permanently Online=true after DisconnectNode during reconcile writeFile")
		}
	}
	// ReleaseNode must now succeed (not fail with NODE_ONLINE).
	if err := c.m("m1").ReleaseNode("v1:8080"); err != nil {
		t.Fatalf("P1-REM-3 regression: ReleaseNode failed on disconnected node: %v", err)
	}
}

// TestRegression_P1_ApplySyncAndImportFencedByTermInsidePersistMu covers P1-REM-4:
// A delayed old-term ApplySync waiting on persistMu must not overwrite a newer term's
// InternalReadKey, and a deposed leader's Import must fail once it loses leadership.
func TestRegression_P1_ApplySyncAndImportFencedByTermInsidePersistMu(t *testing.T) {
	c := newFakeCluster(t, "m1", "m2", "m3")
	c.startAll()
	term1 := c.elect("m1")
	if _, err := c.m("m1").Import(certRaw(t, 1, withLimits(3, 10, 2))); err != nil {
		t.Fatal(err)
	}

	// Hold m3.persistMu to simulate a delayed term-1 ApplySync racing with term-2 failover.
	keyTerm1 := append([]byte(nil), c.m("m1").State().InternalReadKey...)
	keyTerm2 := newInternalKey()
	stTerm1 := c.m("m1").State()
	stTerm1.InternalReadKey = keyTerm1

	// Advance cluster to term 2 led by m2 and deliver term-2 key to m3.
	c.mu.Lock()
	c.leader = "m2"
	c.term = term1 + 1
	term2 := c.term
	c.mu.Unlock()

	stTerm2 := stTerm1
	stTerm2.InternalReadKey = keyTerm2
	if _, err := c.m("m3").ApplySync(LeaderInfo{Address: "m2", Term: term2}, stTerm2); err != nil {
		t.Fatalf("term-2 ApplySync failed: %v", err)
	}

	// Now a delayed term-1 ApplySync arrives (or even if raft.Leader/Term momentarily
	// pointed back to m1 at term1, lastSyncTerm blocks lower term).
	if _, err := c.m("m3").ApplySync(LeaderInfo{Address: "m1", Term: term1}, stTerm1); err == nil {
		t.Fatal("P1-REM-4 regression: delayed term-1 ApplySync succeeded after term-2 sync")
	}
	if string(c.m("m3").State().InternalReadKey) != string(keyTerm2) {
		t.Fatal("P1-REM-4 regression: delayed term-1 ApplySync overwrote term-2 InternalReadKey")
	}

	// Deposed leader m1 blocked on persistMu during Import must reject with CodeNotLeader.
	c.mu.Lock()
	c.leader = "m1"
	c.term++
	term3 := c.term
	c.mu.Unlock()
	c.m("m1").reconcile(term3)

	c.m("m1").persistMu.Lock()
	importErrCh := make(chan error, 1)
	go func() {
		_, err := c.m("m1").Import(certRaw(t, 2, withLimits(3, 10, 2)))
		importErrCh <- err
	}()
	// Wait briefly until Import reaches persistMu.Lock, then depose m1 to term4.
	time.Sleep(15 * time.Millisecond)
	c.mu.Lock()
	c.leader = "m2"
	c.term++
	c.mu.Unlock()
	c.m("m1").persistMu.Unlock()

	err := <-importErrCh
	if codeOf(err) != CodeNotLeader {
		t.Fatalf("P1-REM-4 regression: deposed leader Import returned %v, want CodeNotLeader", err)
	}
	if c.m("m1").Status().Newest.Sequence != 1 {
		t.Fatalf("P1-REM-4 regression: deposed leader Import mutated local seq to %d", c.m("m1").Status().Newest.Sequence)
	}
}

// TestRegression_P1_NodeApplyCacheNeverOverwrittenOutOfOrder covers P1-REM-5:
// Concurrent Node.Apply calls switching clusters must never persist a stale older
// cluster's valid certificate over the latest cluster state in license-cache.json.
func TestRegression_P1_NodeApplyCacheNeverOverwrittenOutOfOrder(t *testing.T) {
	trust := testTrust(t)
	cachePath := filepath.Join(t.TempDir(), "license-cache.json")
	n := NewNode(trust, cachePath)
	now := int64(t2026 + 3600)
	n.clock.timeNow = func() time.Time { return time.Unix(now, 0) }

	validCert := certWith(t, 1, t2026, t2027, FeatureDataRead)
	otherCluster := "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"

	// Hold cacheMu so goroutine 1 (cluster A, valid cert) updates memory and blocks
	// before persisting, while goroutine 2 (cluster B, no cert) updates memory afterward.
	n.cacheMu.Lock()
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		n.Apply(&Update{
			ClusterID:         testDeployment,
			NewestCertificate: validCert.Raw(),
			MasterNowUnixMs:   now * 1000,
		})
	}()
	deadline := time.Now().Add(time.Second)
	for {
		n.mu.Lock()
		gotA := n.clusterID == testDeployment && n.certs.Newest != nil
		n.mu.Unlock()
		if gotA || time.Now().After(deadline) {
			break
		}
		time.Sleep(time.Millisecond)
	}

	// Goroutine 2 switches to cluster B (dropping cluster A's cert) before cacheMu unlocks.
	wg.Add(1)
	go func() {
		defer wg.Done()
		n.Apply(&Update{
			ClusterID:       otherCluster,
			MasterNowUnixMs: now * 1000,
		})
	}()
	deadline = time.Now().Add(time.Second)
	for {
		n.mu.Lock()
		gotB := n.clusterID == otherCluster && n.certs.Newest == nil
		n.mu.Unlock()
		if gotB || time.Now().After(deadline) {
			break
		}
		time.Sleep(time.Millisecond)
	}

	// Release cacheMu so both persistCache calls drain in arbitrary order.
	n.cacheMu.Unlock()
	wg.Wait()

	// Reload from cachePath on a fresh Node: must see cluster B with NO valid cert!
	reloaded := NewNode(trust, cachePath)
	reloaded.clock.timeNow = func() time.Time { return time.Unix(now, 0) }
	if ok, _ := reloaded.Guard().AllowRead(); ok {
		t.Fatal("P1-REM-5 regression: stale cluster A valid cert overwrote cluster B in license-cache.json")
	}
}

// TestRegression_P2_LicenseEdgeCases covers the remaining license P2/P3 items:
//   - WaitReconciled never returns nil on a follower / unreconciled node
//   - pushPending pushes empty ledger snapshots so recovered followers clear ghost nodes
//   - Node.Apply with MasterDenyReason=NODE_REJECTED clears InternalReadKey
//   - Manager.Status handles nil TrustStore without panicking
//   - ApplySync fast path rejects empty ClusterID with non-empty Newest
func TestRegression_P2_LicenseEdgeCases(t *testing.T) {
	// 1. Node.Apply(NODE_REJECTED) clears InternalReadKey.
	trust := testTrust(t)
	n := NewNode(trust, "")
	key := newInternalKey()
	n.Apply(&Update{ClusterID: testDeployment, InternalReadKey: key, MasterNowUnixMs: t2026 * 1000})
	if got := n.InternalKey(); len(got) != InternalKeySize {
		t.Fatalf("precondition: expected InternalKey, got len=%d", len(got))
	}
	n.Apply(&Update{ClusterID: testDeployment, InternalReadKey: key, MasterDenyReason: string(ReasonNodeRejected), MasterNowUnixMs: t2026 * 1000})
	if got := n.InternalKey(); got != nil {
		t.Fatalf("P2 regression: Node.Apply(NODE_REJECTED) retained InternalReadKey")
	}

	// 2. Manager.Status with nil TrustStore must not panic.
	mNilTrust, err := NewManager(ManagerOption{Self: "m1", Raft: &fakeRaft{c: newFakeCluster(t, "m1"), self: "m1"}})
	if err != nil {
		t.Fatal(err)
	}
	if st := mNilTrust.Status(); st.TrustRoot != "production" {
		t.Fatalf("expected TrustRoot=production for nil Trust, got %q", st.TrustRoot)
	}

	// 3. pushPending pushes empty ledger snapshots to clear ghost entries on a recovered follower.
	c := newFakeCluster(t, "m1", "m2")
	c.startAll()
	term := c.elect("m1")
	if _, err := c.m("m1").Import(certRaw(t, 1, withLimits(3, 10, 2))); err != nil {
		t.Fatal(err)
	}
	if err := c.m("m1").AdmitNode(NodeVolumeServer, "ghost:8080", "g1"); err != nil {
		t.Fatal(err)
	}
	c.m("m1").replicateLedger(term)
	// Wait briefly for ghost:8080 to replicate to m2.
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && len(c.m("m2").Ledger().Entries) == 0 {
		time.Sleep(10 * time.Millisecond)
	}
	if len(c.m("m2").Ledger().Entries) != 1 {
		t.Fatalf("precondition: expected 1 ledger entry on m2, got %d", len(c.m("m2").Ledger().Entries))
	}
	// Now disconnect and release ghost:8080 on m1 while m2 is temporarily down.
	c.setDown(true, "m2")
	c.m("m1").DisconnectNode(NodeVolumeServer, "ghost:8080")
	if err := c.m("m1").ReleaseNode("ghost:8080"); err != nil {
		t.Fatal(err)
	}
	// Persist the released empty ledger on m1 before pushing to recovered m2.
	c.m("m1").persistOrLog()
	c.setDown(false, "m2")
	c.m("m1").mu.Lock()
	c.m("m1").lastPush = time.Time{}
	c.m("m1").mu.Unlock()
	c.m("m1").pushPending(term)
	deadline = time.Now().Add(time.Second)
	for time.Now().Before(deadline) && len(c.m("m2").Ledger().Entries) != 0 {
		time.Sleep(10 * time.Millisecond)
	}
	if len(c.m("m2").Ledger().Entries) != 0 {
		t.Fatalf("P2 regression: pushPending skipped empty ledger sync, leaving %d ghost entries on m2", len(c.m("m2").Ledger().Entries))
	}

	// 4. WaitReconciled must respect context deadline on a follower (never return nil).
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if err := c.m("m2").WaitReconciled(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("WaitReconciled on follower returned %v, want DeadlineExceeded", err)
	}

	// 5. ApplySync fast path rejects ClusterID="" with non-empty Newest.
	stBad := c.m("m1").State()
	stBad.ClusterID = ""
	if _, err := c.m("m2").ApplySync(LeaderInfo{Address: "m1", Term: term}, stBad); err == nil {
		t.Fatal("P2 regression: ApplySync accepted empty ClusterID with non-empty Newest")
	}
}

func comboSignWithKey(key ed25519.PrivateKey, kid string, claims map[string]interface{}) []byte {
	hdr, _ := json.Marshal(map[string]string{"alg": "Ed25519", "typ": certificateType, "kid": kid})
	pay, _ := json.Marshal(claims)
	input := b64(hdr) + "." + b64(pay)
	return []byte(input + "." + b64(ed25519.Sign(key, []byte(input))))
}

func comboSetupMigratedCluster(t *testing.T, clockJump bool, voters ...string) (*fakeCluster, int64, ed25519.PrivateKey, string) {
	t.Helper()
	c := newFakeCluster(t, voters...)
	c.startAll()
	c.elect(voters[0])
	baseNow := c.now.Load()

	if _, err := c.m(voters[0]).Import(certRaw(t, 5, func(cl map[string]interface{}) {
		cl["issued_at"] = baseNow - 60
		cl["not_before"] = baseNow - 60
		cl["expires_at"] = t2027
		cl["limits"] = map[string]interface{}{"max_master_nodes": 5, "max_volume_servers": 10, "max_filers": 2}
	})); err != nil {
		t.Fatal(err)
	}
	if clockJump {
		c.now.Store(baseNow + 86400)
		for _, id := range voters {
			c.m(id).refreshClock(c.now.Load())
			c.m(id).persistOrLog()
		}
		c.now.Store(baseNow)
	} else {
		for _, id := range voters {
			c.m(id).refreshClock(baseNow)
			c.m(id).persistOrLog()
		}
	}

	newKey := ed25519.NewKeyFromSeed([]byte("combo-audit-rotated-trust-root-1"))
	newKid := "combo-rotated-2026"
	newTrust, err := NewTrustStore(nil, trustManifestFor(newKid, newKey.Public().(ed25519.PublicKey)))
	if err != nil {
		t.Fatal(err)
	}
	c.trust = newTrust
	c.startAll()
	return c, baseNow, newKey, newKid
}

func comboNewTrustCert(key ed25519.PrivateKey, kid string, seq, issuedAt, notBefore int64) []byte {
	cl := baseClaims()
	cl["sequence"] = seq
	cl["issued_at"] = issuedAt
	cl["not_before"] = notBefore
	cl["expires_at"] = t2027
	cl["limits"] = map[string]interface{}{"max_master_nodes": 5, "max_volume_servers": 10, "max_filers": 2}
	return comboSignWithKey(key, kid, cl)
}

// TestComboRegression_LicenseTrustMigrationReconcileAndPeerKept covers:
//   - P0 #1: self-kept leader winning election after trust migration must not get
//     stuck in CLOCK_SUSPECT or poison cluster RepairSeq from old kept cert
//   - P0 #2a: mergeParsed ignores unverified empty-cert peer RepairSeq
//   - P0 #2b: ApplySync ignores unverified empty-cert leader RepairSeq
func TestComboRegression_LicenseTrustMigrationReconcileAndPeerKept(t *testing.T) {
	t.Run("SelfKeptLeaderRecoversFromClockSuspect", func(t *testing.T) {
		c, baseNow, newKey, newKid := comboSetupMigratedCluster(t, true, "m1", "m2", "m3")
		c.elect("m1")
		c.setDown(true, "m2")
		seq1 := comboNewTrustCert(newKey, newKid, 1, baseNow-10, baseNow-10)
		if _, err := c.m("m1").Import(seq1); err != nil {
			t.Fatalf("import seq1: %v", err)
		}
		c.setDown(false, "m2")
		c.elect("m2")
		st2 := c.m("m2").Status()
		if st2.Status != ReasonValid || st2.RepairSeq != 1 {
			t.Fatalf("self-kept leader stuck: status=%s rseq=%d clock=%+v", st2.Status, st2.RepairSeq, c.m("m2").State().Clock)
		}
	})

	t.Run("SelfKeptLeaderDoesNotPoisonRepairSeq", func(t *testing.T) {
		c, baseNow, newKey, newKid := comboSetupMigratedCluster(t, false, "m1", "m2", "m3")
		c.elect("m1")
		c.setDown(true, "m2")
		seq1 := comboNewTrustCert(newKey, newKid, 1, baseNow-10, baseNow-10)
		if _, err := c.m("m1").Import(seq1); err != nil {
			t.Fatalf("import seq1: %v", err)
		}
		c.setDown(false, "m2")
		c.elect("m2")
		for _, id := range []string{"m1", "m2", "m3"} {
			if rseq := c.m(id).State().Clock.RepairSeq; rseq != 1 {
				t.Fatalf("%s has seq=1 but RepairSeq=%d (want 1)", id, rseq)
			}
		}
		// Subsequent rollback must be repairable by seq 2.
		c.now.Store(baseNow + 86400)
		for _, id := range []string{"m1", "m2", "m3"} {
			c.m(id).refreshClock(c.now.Load())
		}
		c.now.Store(baseNow + 100)
		for _, id := range []string{"m1", "m2", "m3"} {
			c.m(id).refreshClock(c.now.Load())
		}
		seq2 := comboNewTrustCert(newKey, newKid, 2, baseNow+50, baseNow+50)
		if _, err := c.m("m2").Import(seq2); err != nil {
			t.Fatalf("import seq2: %v", err)
		}
		for _, id := range []string{"m1", "m2", "m3"} {
			if got := c.m(id).Status().Status; got != ReasonValid {
				t.Fatalf("seq 2 failed to repair %s: status=%s", id, got)
			}
		}
	})

	t.Run("MergeParsedIgnoresPeerKeptRepairSeq", func(t *testing.T) {
		c, baseNow, newKey, newKid := comboSetupMigratedCluster(t, false, "m1", "m2", "m3")
		c.elect("m1")
		c.setDown(true, "m3")
		if _, err := c.m("m1").Import(comboNewTrustCert(newKey, newKid, 1, baseNow-10, baseNow-10)); err != nil {
			t.Fatalf("import seq1: %v", err)
		}
		c.setDown(false, "m3")
		c.elect("m2")
		for _, id := range []string{"m1", "m2", "m3"} {
			if rseq := c.m(id).State().Clock.RepairSeq; rseq != 1 {
				t.Fatalf("%s poisoned with RepairSeq=%d (want 1)", id, rseq)
			}
		}
	})

	t.Run("ApplySyncIgnoresEmptyCertLeaderRepairSeq", func(t *testing.T) {
		c, baseNow, newKey, newKid := comboSetupMigratedCluster(t, false, "m1", "m2")
		seq1 := comboNewTrustCert(newKey, newKid, 1, baseNow-10, baseNow-10)
		licFile := filepath.Join(t.TempDir(), "seq1.jws")
		if err := os.WriteFile(licFile, seq1, 0600); err != nil {
			t.Fatal(err)
		}
		c.start("m2", func(opt *ManagerOption) { opt.LicenseFile = licFile })
		c.mu.Lock()
		c.leader, c.term = "m1", 1
		c.mu.Unlock()
		if _, err := c.m("m2").ApplySync(LeaderInfo{Address: "m1", Term: 1}, c.m("m1").State()); err != nil {
			t.Fatalf("ApplySync: %v", err)
		}
		if rseq := c.m("m2").State().Clock.RepairSeq; rseq != 1 {
			t.Fatalf("m2 RepairSeq poisoned to %d (want 1)", rseq)
		}
	})
}

// TestComboRegression_UnreconciledDisconnectNodeDoesNotForgeLedgerVersion covers P0 #3:
// An unreconciled new leader processing a stale DisconnectNode must not mutate its
// synced ledger copy or forge a colliding LedgerVersion in the previous leader's term.
func TestComboRegression_UnreconciledDisconnectNodeDoesNotForgeLedgerVersion(t *testing.T) {
	c := newFakeCluster(t, "m1", "m2", "m3")
	c.startAll()
	term1 := c.elect("m1")
	if _, err := c.m("m1").Import(certRaw(t, 1, withLimits(3, 10, 2))); err != nil {
		t.Fatal(err)
	}
	if err := c.m("m1").AdmitNode(NodeVolumeServer, "v1:8080", "i1"); err != nil {
		t.Fatal(err)
	}
	c.m("m1").mu.Lock()
	c.m("m1").lastLedgerSend = time.Time{}
	c.m("m1").mu.Unlock()
	c.m("m1").replicateLedger(term1)
	waitFor(t, "m2 gets v1", func() bool { return len(c.m("m2").Ledger().Entries) == 1 })

	term2 := c.elect("m2")
	if err := c.m("m2").AdmitNode(NodeVolumeServer, "v1:8080", "i1"); err != nil {
		t.Fatal(err)
	}
	c.m("m2").mu.Lock()
	c.m("m2").lastLedgerSend = time.Time{}
	c.m("m2").mu.Unlock()
	c.m("m2").replicateLedger(term2)
	waitFor(t, "m1 gets {2,2}", func() bool {
		c.m("m2").mu.Lock()
		sending := c.m("m2").ledgerSending
		c.m("m2").mu.Unlock()
		return !sending && c.m("m1").Ledger().LedgerVersion == (LedgerVersion{Term: 2, Revision: 2})
	})

	c.setDown(true, "m1")
	if err := c.m("m2").AdmitNode(NodeVolumeServer, "v2:8080", "i2"); err != nil {
		t.Fatal(err)
	}
	c.m("m2").mu.Lock()
	c.m("m2").lastLedgerSend = time.Time{}
	c.m("m2").mu.Unlock()
	c.m("m2").replicateLedger(term2)
	waitFor(t, "m3 gets {2,3}", func() bool {
		c.m("m2").mu.Lock()
		sending := c.m("m2").ledgerSending
		c.m("m2").mu.Unlock()
		return !sending && c.m("m3").Ledger().LedgerVersion == (LedgerVersion{Term: 2, Revision: 3}) && len(c.m("m3").Ledger().Entries) == 2
	})

	// m1 becomes leader in term 3 (unreconciled), receives stale DisconnectNode(v1),
	// then reconciles and must retain v2:8080 without forging {2,3}.
	c.setDown(false, "m1")
	c.mu.Lock()
	c.leader, c.term = "m1", term2+1
	term3 := c.term
	c.mu.Unlock()

	c.m("m1").DisconnectNode(NodeVolumeServer, "v1:8080")
	if got := c.m("m1").Ledger().LedgerVersion; got != (LedgerVersion{Term: 2, Revision: 2}) {
		t.Fatalf("unreconciled DisconnectNode bumped LedgerVersion to %+v", got)
	}

	c.m("m1").reconcile(term3)
	hasV2 := false
	for _, e := range c.m("m1").Ledger().Entries {
		if e.Address == "v2:8080" {
			hasV2 = true
		}
	}
	if !hasV2 {
		t.Fatalf("m1 dropped committed v2:8080 during reconcile: %+v", c.m("m1").Ledger().Entries)
	}
}

// TestComboRegression_PostWriteFileAbortsInvalidateDiskRev covers P1 #4:
// Stepping down or losing sender validity after writeFile in Import, ApplySync,
// and ApplyLedgerSync invalidates diskRev so subsequent syncs rewrite disk and
// restarts never resurrect aborted state.
func TestComboRegression_PostWriteFileAbortsInvalidateDiskRev(t *testing.T) {
	t.Run("Import", func(t *testing.T) {
		c := newFakeCluster(t, "m1", "m2")
		c.startAll()
		c.elect("m1")
		if _, err := c.m("m1").Import(certRaw(t, 1, withLimits(3, 10, 2))); err != nil {
			t.Fatal(err)
		}
		origWrite := writeState
		var fired atomic.Bool
		writeState = func(p string, s *stateFile) error {
			err := origWrite(p, s)
			if fired.CompareAndSwap(false, true) {
				c.mu.Lock()
				c.leader, c.term = "m2", 2
				c.mu.Unlock()
			}
			return err
		}
		defer func() { writeState = origWrite }()
		_, err := c.m("m1").Import(certRaw(t, 2, withLimits(3, 10, 2)))
		wantCode(t, err, CodeNotLeader)
		if _, err := c.m("m1").ApplySync(LeaderInfo{Address: "m2", Term: 2}, c.m("m2").State()); err != nil {
			t.Fatal(err)
		}
		c.start("m1", nil)
		if got := newestSeq(c.m("m1")); got != 1 {
			t.Fatalf("restarted m1 resurrected rejected seq %d (want 1)", got)
		}
	})

	t.Run("ApplySync", func(t *testing.T) {
		c := newFakeCluster(t, "m1", "m2", "m3")
		c.startAll()
		c.elect("m1")
		if _, err := c.m("m1").Import(certRaw(t, 1, withLimits(3, 10, 2))); err != nil {
			t.Fatal(err)
		}
		stSeq2 := c.m("m1").State()
		stSeq2.Newest = string(certRaw(t, 2, withLimits(3, 10, 2)))
		origWrite := writeState
		var fired atomic.Bool
		writeState = func(p string, s *stateFile) error {
			err := origWrite(p, s)
			if fired.CompareAndSwap(false, true) {
				c.mu.Lock()
				c.leader, c.term = "m3", 2
				c.mu.Unlock()
			}
			return err
		}
		defer func() { writeState = origWrite }()
		_, err := c.m("m2").ApplySync(LeaderInfo{Address: "m1", Term: 1}, stSeq2)
		wantCode(t, err, CodeNotLeader)
		if _, err := c.m("m2").ApplySync(LeaderInfo{Address: "m3", Term: 2}, c.m("m3").State()); err != nil {
			t.Fatal(err)
		}
		c.start("m2", nil)
		if got := newestSeq(c.m("m2")); got != 1 {
			t.Fatalf("restarted m2 resurrected rejected seq %d (want 1)", got)
		}
	})

	t.Run("ApplyLedgerSync", func(t *testing.T) {
		c := newFakeCluster(t, "m1", "m2", "m3")
		c.startAll()
		c.elect("m1")
		if _, err := c.m("m1").Import(certRaw(t, 1, withLimits(3, 10, 2))); err != nil {
			t.Fatal(err)
		}
		baseSnap := c.m("m2").Ledger()
		badSnap := LedgerSnapshot{
			LedgerVersion: LedgerVersion{Term: 1, Revision: 9},
			Entries:       []LedgerEntry{{Address: "ghost:8080", Type: NodeVolumeServer, LastSeen: c.now.Load(), Online: true}},
		}
		origWrite := writeState
		var fired atomic.Bool
		writeState = func(p string, s *stateFile) error {
			err := origWrite(p, s)
			if fired.CompareAndSwap(false, true) {
				c.mu.Lock()
				c.leader, c.term = "m3", 2
				c.mu.Unlock()
			}
			return err
		}
		defer func() { writeState = origWrite }()
		err := c.m("m2").ApplyLedgerSync(LeaderInfo{Address: "m1", Term: 1}, badSnap)
		wantCode(t, err, CodeNotLeader)
		if err := c.m("m2").ApplyLedgerSync(LeaderInfo{Address: "m3", Term: 2}, baseSnap); err != nil {
			t.Fatal(err)
		}
		c.start("m2", nil)
		if got := c.m("m2").Ledger(); got.LedgerVersion != baseSnap.LedgerVersion || len(got.Entries) != 0 {
			t.Fatalf("restarted m2 resurrected rejected ledger %+v (want %+v)", got, baseSnap)
		}
	})
}

// TestComboRegression_MergeWithCertsMatchesPrevUnderNTPSkew covers P1 #5:
// Follower with 2s NTP lag recovers from CLOCK_SUSPECT when repair cert seq 2
// moved to Prev behind a future-issued renewal seq 3.
func TestComboRegression_MergeWithCertsMatchesPrevUnderNTPSkew(t *testing.T) {
	c := newFakeCluster(t, "m1", "m2")
	var m2Lag atomic.Int64
	c.start("m1", nil)
	c.start("m2", func(opt *ManagerOption) {
		opt.Now = func() time.Time { return time.Unix(c.now.Load()-m2Lag.Load(), 0) }
	})
	c.elect("m1")
	baseNow := c.now.Load()
	if _, err := c.m("m1").Import(certRaw(t, 1, withLimits(3, 10, 2))); err != nil {
		t.Fatal(err)
	}
	c.now.Store(baseNow + 86400)
	c.m("m1").refreshClock(c.now.Load())
	c.m("m2").refreshClock(c.now.Load())
	c.now.Store(baseNow + 20)
	m2Lag.Store(2)
	c.m("m1").refreshClock(c.now.Load())
	c.m("m2").refreshClock(c.now.Load() - m2Lag.Load())

	c.setDown(true, "m2")
	_, _ = c.m("m1").Import(certRaw(t, 2, func(cl map[string]interface{}) {
		cl["issued_at"] = baseNow - 100
		cl["not_before"] = baseNow - 100
		cl["expires_at"] = t2027
		cl["limits"] = map[string]interface{}{"max_master_nodes": 3, "max_volume_servers": 10, "max_filers": 2}
	}))
	c.m("m1").refreshClock(c.now.Load())
	_, _ = c.m("m1").Import(certRaw(t, 3, func(cl map[string]interface{}) {
		cl["issued_at"] = baseNow + 3600
		cl["not_before"] = baseNow + 3600
		cl["expires_at"] = t2027
		cl["limits"] = map[string]interface{}{"max_master_nodes": 3, "max_volume_servers": 10, "max_filers": 2}
	}))
	c.m("m1").refreshClock(c.now.Load())

	c.setDown(false, "m2")
	if _, err := c.m("m2").ApplySync(LeaderInfo{Address: "m1", Term: c.term}, c.m("m1").State()); err != nil {
		t.Fatalf("m2 ApplySync: %v", err)
	}
	if got := c.m("m2").Status().Status; got == ReasonClockSuspect {
		t.Fatalf("m2 stuck in CLOCK_SUSPECT with repair cert in Prev: clock=%+v", c.m("m2").State().Clock)
	}
}

// TestComboRegression_PushPendingDurabilityApplyLedgerTermNilRaft covers:
//   - P2 #6: pushPending does not push unpersisted dirty ledger
//   - P2 #7: ApplyLedgerSync enforces monotonic lastSyncTerm
//   - P3 #8: Status/Metrics/Reconciling do not panic when Raft is nil
func TestComboRegression_PushPendingDurabilityApplyLedgerTermNilRaft(t *testing.T) {
	// P2 #6: pushPending skips unpersisted ledger mutation.
	c := newFakeCluster(t, "m1", "m2")
	c.startAll()
	term := c.elect("m1")
	if _, err := c.m("m1").Import(certRaw(t, 1, withLimits(3, 10, 2))); err != nil {
		t.Fatal(err)
	}
	if err := c.m("m1").AdmitNode(NodeVolumeServer, "unpersisted:8080", "iu"); err != nil {
		t.Fatal(err)
	}
	c.m("m1").mu.Lock()
	c.m("m1").lastPush = time.Time{}
	m1DiskVer := c.m("m1").diskLedgerVer
	c.m("m1").mu.Unlock()
	c.m("m1").pushPending(term)
	time.Sleep(40 * time.Millisecond)
	if m2Snap := c.m("m2").Ledger(); m1DiskVer.Less(m2Snap.LedgerVersion) {
		t.Fatalf("pushPending pushed unpersisted ledger %+v > disk %+v", m2Snap.LedgerVersion, m1DiskVer)
	}

	// P2 #7: ApplyLedgerSync rejects stale lower-term sync after higher-term ApplySync.
	c2 := newFakeCluster(t, "m1", "m2", "m3")
	c2.startAll()
	c2.mu.Lock()
	c2.leader, c2.term = "m2", 2
	c2.mu.Unlock()
	if _, err := c2.m("m3").ApplySync(LeaderInfo{Address: "m2", Term: 2}, State{ClusterID: testDeployment}); err != nil {
		t.Fatal(err)
	}
	c2.mu.Lock()
	c2.leader, c2.term = "m1", 1
	c2.mu.Unlock()
	if err := c2.m("m3").ApplyLedgerSync(LeaderInfo{Address: "m1", Term: 1}, LedgerSnapshot{
		LedgerVersion: LedgerVersion{Term: 1, Revision: 1},
		Entries:       []LedgerEntry{{Address: "stale:8080", Type: NodeVolumeServer, LastSeen: c2.now.Load(), Online: true}},
	}); err == nil {
		t.Fatal("ApplyLedgerSync accepted term-1 sync after term-2 ApplySync")
	}

	// P3 #8: nil Raft in Status/Metrics/Reconciling must not panic.
	mNilRaft, err := NewManager(ManagerOption{Self: "m1"})
	if err != nil {
		t.Fatal(err)
	}
	_ = mNilRaft.Status()
	_ = mNilRaft.Metrics()
	_ = mNilRaft.Reconciling()

	// Randomized multi-master + multi-node state machine under -race.
	rng := rand.New(rand.NewPCG(20261218, 1))
	c3 := newFakeCluster(t, "m1", "m2", "m3")
	ids := []string{"m1", "m2", "m3"}
	var skew [3]atomic.Int64
	for idx, id := range ids {
		i := idx
		c3.start(id, func(opt *ManagerOption) {
			opt.Now = func() time.Time { return time.Unix(c3.now.Load()+skew[i].Load(), 0) }
		})
	}
	c3.elect("m1")
	baseNow := c3.now.Load()
	if _, err := c3.m("m1").Import(certRaw(t, 1, func(cl map[string]interface{}) {
		cl["issued_at"] = baseNow - 100
		cl["not_before"] = baseNow - 100
		cl["expires_at"] = t2027
		cl["limits"] = map[string]interface{}{"max_master_nodes": 3, "max_volume_servers": 4, "max_filers": 2}
	})); err != nil {
		t.Fatal(err)
	}
	nextSeq := int64(2)
	maxSeq := make(map[string]int64)
	for step := 0; step < 60; step++ {
		switch rng.IntN(6) {
		case 0:
			for i := range skew {
				skew[i].Store(int64(rng.IntN(5)) - 2)
			}
			c3.elect(ids[rng.IntN(3)])
		case 1:
			c3.mu.Lock()
			ldr := c3.leader
			c3.mu.Unlock()
			now := c3.now.Load()
			raw := certRaw(t, nextSeq, func(cl map[string]interface{}) {
				cl["issued_at"] = now - 30
				cl["not_before"] = now - 30
				cl["expires_at"] = t2027
				cl["limits"] = map[string]interface{}{"max_master_nodes": 3, "max_volume_servers": 4, "max_filers": 2}
			})
			if out, err := c3.m(ldr).Import(raw); err == nil && out.Accepted {
				nextSeq++
			}
		case 2:
			c3.mu.Lock()
			ldr := c3.leader
			c3.mu.Unlock()
			_ = c3.m(ldr).AdmitNode(NodeVolumeServer, fmt.Sprintf("v%d:8080", rng.IntN(4)+1), "inst")
		case 3:
			c3.mu.Lock()
			ldr := c3.leader
			c3.mu.Unlock()
			c3.m(ldr).DisconnectNode(NodeVolumeServer, fmt.Sprintf("v%d:8080", rng.IntN(4)+1))
		case 4:
			c3.now.Add(int64(rng.IntN(100) + 1))
			for _, id := range ids {
				c3.m(id).refreshClock(c3.m(id).now())
			}
		case 5:
			c3.mu.Lock()
			ldr, tm := c3.leader, c3.term
			c3.mu.Unlock()
			for _, id := range ids {
				if id != ldr {
					_, _ = c3.m(id).ApplySync(LeaderInfo{Address: ldr, Term: tm}, c3.m(ldr).State())
					_ = c3.m(id).ApplyLedgerSync(LeaderInfo{Address: ldr, Term: tm}, c3.m(ldr).Ledger())
				}
			}
		}
		for _, id := range ids {
			seq := newestSeq(c3.m(id))
			if seq < maxSeq[id] {
				t.Fatalf("step %d: %s seq regressed %d -> %d", step, id, maxSeq[id], seq)
			}
			maxSeq[id] = seq
		}
	}
	c3.elect("m1")
	want := c3.m("m1").State()
	for _, id := range ids {
		if !bytes.Equal([]byte(c3.m(id).State().Newest), []byte(want.Newest)) {
			t.Fatalf("%s failed to converge certs with leader", id)
		}
	}
}

// TestRootFix_LicenseInvariants covers all 4 Step 1 root-cause invariants:
//   - P0 #4: Empty-cert leader with old RepairSeq=99 must never poison fresh or lower-kept followers
//   - P1 #9: DisconnectNode during reconcileLocked's m.commit() RPC window never leaks Online=true
//   - P1 #11: Post-writeFile aborts immediately rollback disk so immediate restart never resurrects aborted state
//   - P2 #26: replicateLedger under ENOSPC never pushes unpersisted ledger or clears ledgerPending
func TestRootFix_LicenseInvariants(t *testing.T) {
	// 1. P0 #4: Empty-cert leader (RepairSeq=99) syncing to fresh empty-disk follower m3.
	t.Run("EmptyCertLeaderNeverPoisonsFreshFollowerRepairSeq", func(t *testing.T) {
		c, baseNow, newKey, newKid := comboSetupMigratedCluster(t, false, "m1", "m2", "m3")
		// Give m1 high old RepairSeq=99 (unmigrated kept cert) and reset m3 to brand-new empty disk.
		c.m("m1").mu.Lock()
		c.m("m1").clock.RepairSeq = 99
		c.m("m1").mu.Unlock()
		c.dirs["m3"] = t.TempDir()
		if _, err := InitState(c.dirs["m3"], testDeployment); err != nil {
			t.Fatal(err)
		}
		c.start("m3", nil)

		c.mu.Lock()
		c.leader, c.term = "m1", 1
		c.mu.Unlock()
		if _, err := c.m("m3").ApplySync(LeaderInfo{Address: "m1", Term: 1}, c.m("m1").State()); err != nil {
			t.Fatal(err)
		}
		if rseq := c.m("m3").State().Clock.RepairSeq; rseq != 0 {
			t.Fatalf("P0 #4 regression: fresh follower m3 poisoned with RepairSeq=%d (want 0)", rseq)
		}
		// Now import new-trust seq=1, trigger CLOCK_SUSPECT, and verify seq=2 repairs m3!
		c.elect("m1")
		if _, err := c.m("m1").Import(comboNewTrustCert(newKey, newKid, 1, baseNow-20, baseNow-20)); err != nil {
			t.Fatal(err)
		}
		c.now.Store(baseNow + 86400)
		c.m("m3").refreshClock(c.now.Load())
		c.now.Store(baseNow + 10)
		c.m("m3").refreshClock(c.now.Load())
		if _, err := c.m("m1").Import(comboNewTrustCert(newKey, newKid, 2, baseNow, baseNow)); err != nil {
			t.Fatal(err)
		}
		if st := c.m("m3").Status(); st.Status != ReasonValid || st.RepairSeq != 2 {
			t.Fatalf("P0 #4 regression: m3 failed to repair with seq=2: status=%s rseq=%d", st.Status, st.RepairSeq)
		}
	})

	// 2. P1 #9: DisconnectNode during reconcileLocked's m.commit() RPC window must mark node offline.
	t.Run("DisconnectDuringReconcileCommitWindowDoesNotLeakOnline", func(t *testing.T) {
		c := newFakeCluster(t, "m1", "m2", "m3")
		c.startAll()
		c.elect("m1")
		if _, err := c.m("m1").Import(certRaw(t, 1, withLimits(3, 1, 2))); err != nil {
			t.Fatal(err)
		}
		if err := c.m("m1").AdmitNode(NodeVolumeServer, "v1:8080", "i1"); err != nil {
			t.Fatal(err)
		}
		// Force a new term reconcile on m1; fire DisconnectNode DURING m.commit() (onSync)!
		var fired atomic.Bool
		c.onSync = func(peer string) {
			if fired.CompareAndSwap(false, true) {
				c.m("m1").DisconnectNode(NodeVolumeServer, "v1:8080")
			}
		}
		defer func() { c.onSync = nil }()
		c.elect("m1")

		for _, e := range c.m("m1").Ledger().Entries {
			if e.Address == "v1:8080" && e.Online {
				t.Fatalf("P1 #9 regression: v1:8080 stayed permanently Online=true after DisconnectNode during reconcile commit")
			}
		}
		if err := c.m("m1").ReleaseNode("v1:8080"); err != nil {
			t.Fatalf("P1 #9 regression: ReleaseNode failed: %v", err)
		}
		if err := c.m("m1").AdmitNode(NodeVolumeServer, "v2:8080", "i2"); err != nil {
			t.Fatalf("P1 #9 regression: AdmitNode(v2) at quota 1 failed: %v", err)
		}
	})

	// 3. P1 #11: Post-writeFile aborts immediately rollback disk so immediate restart never resurrects aborted state.
	t.Run("PostWriteFileAbortsRollbackDiskImmediately", func(t *testing.T) {
		// Import abort -> immediate restart WITHOUT any follow-up sync!
		c := newFakeCluster(t, "m1", "m2")
		c.startAll()
		c.elect("m1")
		if _, err := c.m("m1").Import(certRaw(t, 1, withLimits(3, 10, 2))); err != nil {
			t.Fatal(err)
		}
		origWrite := writeState
		var fired atomic.Bool
		writeState = func(p string, s *stateFile) error {
			err := origWrite(p, s)
			if fired.CompareAndSwap(false, true) {
				c.mu.Lock()
				c.leader, c.term = "m2", 2
				c.mu.Unlock()
			}
			return err
		}
		_, err := c.m("m1").Import(certRaw(t, 2, withLimits(3, 10, 2)))
		writeState = origWrite
		wantCode(t, err, CodeNotLeader)
		// Restart m1 IMMEDIATELY without calling ApplySync!
		c.start("m1", nil)
		if got := newestSeq(c.m("m1")); got != 1 {
			t.Fatalf("P1 #11 regression (Import): immediate restart resurrected aborted seq=%d (want 1)", got)
		}

		// ApplyLedgerSync abort -> immediate restart WITHOUT any follow-up sync!
		c2 := newFakeCluster(t, "m1", "m2", "m3")
		c2.startAll()
		c2.elect("m1")
		if _, err := c2.m("m1").Import(certRaw(t, 1, withLimits(3, 10, 2))); err != nil {
			t.Fatal(err)
		}
		baseSnap := c2.m("m2").Ledger()
		fired.Store(false)
		writeState = func(p string, s *stateFile) error {
			err := origWrite(p, s)
			if fired.CompareAndSwap(false, true) {
				c2.mu.Lock()
				c2.leader, c2.term = "m3", 2
				c2.mu.Unlock()
			}
			return err
		}
		err = c2.m("m2").ApplyLedgerSync(LeaderInfo{Address: "m1", Term: 1}, LedgerSnapshot{
			LedgerVersion: LedgerVersion{Term: 1, Revision: 99},
			Entries:       []LedgerEntry{{Address: "ghost:8080", Type: NodeVolumeServer, LastSeen: c2.now.Load(), Online: true}},
		})
		writeState = origWrite
		wantCode(t, err, CodeNotLeader)
		c2.start("m2", nil)
		if got := c2.m("m2").Ledger(); got.LedgerVersion != baseSnap.LedgerVersion || len(got.Entries) != 0 {
			t.Fatalf("P1 #11 regression (ApplyLedgerSync): immediate restart resurrected %+v (want %+v)", got, baseSnap)
		}
	})

	// 4. P2 #26: replicateLedger under ENOSPC must NOT push unpersisted ledger or clear ledgerPending.
	t.Run("ReplicateLedgerENOSPCAbortsPush", func(t *testing.T) {
		c := newFakeCluster(t, "m1", "m2", "m3")
		c.startAll()
		term := c.elect("m1")
		if _, err := c.m("m1").Import(certRaw(t, 1, withLimits(3, 10, 2))); err != nil {
			t.Fatal(err)
		}
		if err := c.m("m1").AdmitNode(NodeVolumeServer, "v1:8080", "i1"); err != nil {
			t.Fatal(err)
		}
		origWrite := writeState
		writeState = func(string, *stateFile) error { return errors.New("ENOSPC") }
		defer func() { writeState = origWrite }()

		c.m("m1").mu.Lock()
		c.m("m1").lastLedgerSend = time.Time{}
		diskVer := c.m("m1").diskLedgerVer
		c.m("m1").mu.Unlock()
		c.m("m1").replicateLedger(term)
		waitFor(t, "replicateLedger exits", func() bool {
			c.m("m1").mu.Lock()
			defer c.m("m1").mu.Unlock()
			return !c.m("m1").ledgerSending
		})
		if m2Ver := c.m("m2").Ledger().LedgerVersion; diskVer.Less(m2Ver) {
			t.Fatalf("P2 #26 regression: replicateLedger pushed unpersisted ledger %+v > disk %+v under ENOSPC", m2Ver, diskVer)
		}
		c.m("m1").mu.Lock()
		pending, dirty := c.m("m1").ledgerPending, c.m("m1").ledgerDirty
		c.m("m1").mu.Unlock()
		if !pending || !dirty {
			t.Fatalf("P2 #26 regression: replicateLedger cleared ledgerPending=%v ledgerDirty=%v under ENOSPC", pending, dirty)
		}
	})
}

// TestRootFixR4_LicenseConcurrencyAndDurability covers Round-4 Step 1 fixes:
//   - A1: replicateLedger persist error after failover never sets ledgerDirty on follower / forges new leader's term
//   - A2: tick() ExpireGrace re-verifies leadership & term under m.mu before mutating ledger
//   - A-P1-1: ApplySync fast path cannot bypass persistMu during speculative Import writeFile
//   - A-P1-2: retryPromotions & RetryPromotion never resurrect a master removed by RemoveMaster during probePeer
func TestRootFixR4_LicenseConcurrencyAndDurability(t *testing.T) {
	// A1: replicateLedger ENOSPC + failover + ApplyLedgerSync(2/1) must not forge 2/2.
	t.Run("A1_ReplicateLedgerPersistErrorNoCrossTermForgery", func(t *testing.T) {
		c := newFakeCluster(t, "m1", "m2", "m3")
		c.startAll()
		term1 := c.elect("m1")
		if _, err := c.m("m1").Import(certRaw(t, 1, withLimits(3, 10, 2))); err != nil {
			t.Fatal(err)
		}
		if err := c.m("m1").AdmitNode(NodeVolumeServer, "v1:8080", "i1"); err != nil {
			t.Fatal(err)
		}
		origWrite := writeState
		failEntered := make(chan struct{})
		releaseFail := make(chan struct{})
		var failOnce atomic.Bool
		writeState = func(p string, s *stateFile) error {
			if p == c.m("m1").stateFile && failOnce.CompareAndSwap(false, true) {
				close(failEntered)
				<-releaseFail
				return errors.New("ENOSPC")
			}
			return origWrite(p, s)
		}
		defer func() { writeState = origWrite }()

		c.m("m1").mu.Lock()
		c.m("m1").lastLedgerSend = time.Time{}
		c.m("m1").mu.Unlock()
		c.m("m1").replicateLedger(term1)
		<-failEntered

		// Failover to m2 in term 2 while replicateLedger's persist() is blocked on
		// writeState. Once writeState returns ENOSPC, m1 is already a follower in
		// term 2, so replicateLedger MUST NOT set m.ledgerDirty=true (which would
		// cause snapshotLedgerLocked / Ledger() to forge a higher version!).
		c.mu.Lock()
		c.leader = "m2"
		c.term = term1 + 1
		term2 := c.term
		c.mu.Unlock()
		close(releaseFail)
		waitFor(t, "replicateLedger exits", func() bool {
			c.m("m1").mu.Lock()
			defer c.m("m1").mu.Unlock()
			return !c.m("m1").ledgerSending
		})
		c.m("m1").mu.Lock()
		dirty := c.m("m1").ledgerDirty
		c.m("m1").mu.Unlock()
		if dirty {
			t.Fatalf("A1 regression: follower m1 set ledgerDirty=true after term-1 persist() error in term %d", term2)
		}
		if err := c.m("m1").ApplyLedgerSync(LeaderInfo{Address: "m2", Term: term2}, LedgerSnapshot{
			LedgerVersion: LedgerVersion{Term: term2, Revision: 1},
			Entries:       []LedgerEntry{{Address: "v1:8080", Type: NodeVolumeServer, LastSeen: c.now.Load(), Online: true}},
		}); err != nil {
			t.Fatalf("ApplyLedgerSync (2,1): %v", err)
		}
		if got := c.m("m1").Ledger().LedgerVersion; got != (LedgerVersion{Term: term2, Revision: 1}) {
			t.Fatalf("A1 regression: follower m1 Ledger() mutated version to %+v, want (2,1)", got)
		}
		// Leader m2 now pushes real (2,2) -> m1 MUST accept it!
		if err := c.m("m1").ApplyLedgerSync(LeaderInfo{Address: "m2", Term: term2}, LedgerSnapshot{
			LedgerVersion: LedgerVersion{Term: term2, Revision: 2},
			Entries: []LedgerEntry{
				{Address: "v1:8080", Type: NodeVolumeServer, LastSeen: c.now.Load(), Online: true},
				{Address: "v2:8080", Type: NodeVolumeServer, LastSeen: c.now.Load(), Online: true},
			},
		}); err != nil {
			t.Fatalf("A1 regression: follower m1 forged term-2 version and rejected real (2,2): %v", err)
		}
	})

	// A1 (commit branch): replicateLedger commit() failure after failover must not set ledgerDirty.
	t.Run("A1_ReplicateLedgerCommitFailNoCrossTermForgery", func(t *testing.T) {
		c := newFakeCluster(t, "m1", "m2", "m3")
		c.startAll()
		term1 := c.elect("m1")
		if _, err := c.m("m1").Import(certRaw(t, 1, withLimits(3, 10, 2))); err != nil {
			t.Fatal(err)
		}
		if err := c.m("m1").AdmitNode(NodeVolumeServer, "v1:8080", "i1"); err != nil {
			t.Fatal(err)
		}
		syncEntered := make(chan struct{})
		releaseSync := make(chan struct{})
		var hooked atomic.Bool
		c.onLedgerSync = func(peer string) {
			if hooked.CompareAndSwap(false, true) {
				close(syncEntered)
				<-releaseSync
			}
		}
		defer func() { c.onLedgerSync = nil }()

		c.m("m1").mu.Lock()
		c.m("m1").lastLedgerSend = time.Time{}
		c.m("m1").mu.Unlock()
		c.m("m1").replicateLedger(term1)
		<-syncEntered

		// Failover to m2 in term 2, reject term-1 SyncLedger RPCs, and apply (2,1) to m1.
		c.mu.Lock()
		c.leader = "m2"
		c.term = term1 + 1
		term2 := c.term
		c.mu.Unlock()
		if err := c.m("m1").ApplyLedgerSync(LeaderInfo{Address: "m2", Term: term2}, LedgerSnapshot{
			LedgerVersion: LedgerVersion{Term: term2, Revision: 1},
			Entries:       []LedgerEntry{{Address: "v1:8080", Type: NodeVolumeServer, LastSeen: c.now.Load(), Online: true}},
		}); err != nil {
			t.Fatalf("ApplyLedgerSync (2,1): %v", err)
		}
		close(releaseSync)
		waitFor(t, "replicateLedger exits", func() bool {
			c.m("m1").mu.Lock()
			defer c.m("m1").mu.Unlock()
			return !c.m("m1").ledgerSending
		})
		if got := c.m("m1").Ledger().LedgerVersion; got != (LedgerVersion{Term: term2, Revision: 1}) {
			t.Fatalf("A1 commit-fail regression: follower m1 Ledger() mutated version to %+v, want (2,1)", got)
		}
	})

	// A2: tick() ExpireGrace racing with failover must not forge new leader's term.
	t.Run("A2_TickExpireGraceNoCrossTermForgery", func(t *testing.T) {
		c := newFakeCluster(t, "m1", "m2", "m3")
		c.startAll()
		term1 := c.elect("m1")
		if _, err := c.m("m1").Import(certRaw(t, 1, withLimits(3, 10, 2))); err != nil {
			t.Fatal(err)
		}
		// Pause m1 inside tick() right after reading leadership by holding m.mu briefly,
		// fail over to m2 in term 2, and apply an offline expired entry at (2,1).
		c.m("m1").mu.Lock()
		done := make(chan struct{})
		go func() {
			defer close(done)
			c.m("m1").tick()
		}()
		time.Sleep(15 * time.Millisecond)
		c.mu.Lock()
		c.leader = "m2"
		c.term = term1 + 1
		term2 := c.term
		c.mu.Unlock()
		c.m("m1").ledger = NewLedger([]LedgerEntry{{Address: "old:8080", Type: NodeVolumeServer, LastSeen: c.now.Load() - 100000, Online: false}})
		c.m("m1").ledgerVer = LedgerVersion{Term: term2, Revision: 1}
		c.m("m1").ledgerDirty = false
		c.m("m1").mu.Unlock()
		<-done

		if err := c.m("m1").ApplyLedgerSync(LeaderInfo{Address: "m2", Term: term2}, LedgerSnapshot{
			LedgerVersion: LedgerVersion{Term: term2, Revision: 2},
			Entries:       []LedgerEntry{{Address: "fresh:8080", Type: NodeVolumeServer, LastSeen: c.now.Load(), Online: true}},
		}); err != nil {
			t.Fatalf("A2 regression: tick ExpireGrace forged term-2 version and rejected real (2,2): %v", err)
		}
	})

	// A-P1-1: ApplySync fast path must wait for persistMu (and rollback) during speculative Import writeFile.
	t.Run("AP1_1_ApplySyncFastPathSerializesBehindSpeculativeWrite", func(t *testing.T) {
		c := newFakeCluster(t, "m1", "m2", "m3")
		c.startAll()
		c.elect("m1")
		if _, err := c.m("m1").Import(certRaw(t, 1, withLimits(3, 10, 2))); err != nil {
			t.Fatal(err)
		}
		st1 := c.m("m1").State()

		origWrite := writeState
		wroteSeq2 := make(chan struct{})
		releaseImport := make(chan struct{})
		var hooked atomic.Bool
		writeState = func(p string, s *stateFile) error {
			err := origWrite(p, s)
			if p == c.m("m1").stateFile && hooked.CompareAndSwap(false, true) {
				close(wroteSeq2)
				<-releaseImport
			}
			return err
		}
		defer func() { writeState = origWrite }()

		importDone := make(chan error, 1)
		go func() {
			_, err := c.m("m1").Import(certRaw(t, 2, withLimits(3, 10, 2)))
			importDone <- err
		}()
		<-wroteSeq2

		// Failover to m2 in term 2 while m1 still holds persistMu with uncommitted seq=2 on disk!
		c.mu.Lock()
		c.leader = "m2"
		c.term++
		term2 := c.term
		c.mu.Unlock()

		syncDone := make(chan error, 1)
		go func() {
			_, err := c.m("m1").ApplySync(LeaderInfo{Address: "m2", Term: term2}, st1)
			syncDone <- err
		}()
		select {
		case err := <-syncDone:
			t.Fatalf("A-P1-1 regression: ApplySync fast path returned early (err=%v) while speculative seq=2 was still on disk!", err)
		case <-time.After(40 * time.Millisecond):
		}
		close(releaseImport)
		if err := <-importDone; codeOf(err) != CodeNotLeader {
			t.Fatalf("expected Import to abort with CodeNotLeader, got %v", err)
		}
		if err := <-syncDone; err != nil {
			t.Fatalf("ApplySync after rollback failed: %v", err)
		}
		// Restart m1 and verify seq=1 (never aborted seq=2) is durable on disk.
		c.start("m1", nil)
		if got := c.m("m1").Status().Newest.Sequence; got != 1 {
			t.Fatalf("A-P1-1 regression: restarted m1 loaded seq=%d, want 1", got)
		}
	})

	// A-P1-2: RetryPromotion & retryPromotions never resurrect a master removed during probePeer.
	t.Run("AP1_2_RetryPromotionNeverResurrectsRemovedMaster", func(t *testing.T) {
		c := newFakeCluster(t, "m1", "m2")
		c.startAll()
		c.elect("m1")
		if _, err := c.m("m1").Import(certRaw(t, 1, withLimits(3, 10, 2))); err != nil {
			t.Fatal(err)
		}
		c.start("m3", nil)
		c.setDown(true, "m3")
		jCtx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		_ = c.m("m1").JoinMaster(jCtx, "m3", "m3", true)
		cancel()
		c.setDown(false, "m3")

		// Block SyncLicense to m3 during probePeer, remove m3 via RemoveMaster, then release probePeer.
		probeEntered := make(chan struct{})
		releaseProbe := make(chan struct{})
		var once atomic.Bool
		c.onSync = func(peer string) {
			if peer == "m3" && once.CompareAndSwap(false, true) {
				close(probeEntered)
				<-releaseProbe
			}
		}
		defer func() { c.onSync = nil }()
		retryDone := make(chan error, 1)
		go func() {
			retryDone <- c.m("m1").RetryPromotion(context.Background(), "m3")
		}()
		<-probeEntered
		if err := c.m("m1").RemoveMaster(context.Background(), "m3", func() error {
			return c.m("m1").raft.RemoveServer("m3")
		}); err != nil {
			t.Fatalf("RemoveMaster(m3): %v", err)
		}
		close(releaseProbe)
		if err := <-retryDone; err != nil {
			t.Fatalf("RetryPromotion returned unexpected error: %v", err)
		}
		mem, _ := c.m("m1").raft.Membership()
		if mem.has("m3") {
			t.Fatalf("A-P1-2 regression: RetryPromotion resurrected explicitly removed master m3! mem=%+v", mem)
		}
	})
}
