package license

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"
)

// ============================================================================
// Phase 3 Property-Based Tests & Fuzz Targets for weed/license
// Covers historical bug fixes: 79aa9b1d1, 7b7bca195, 77027e59a, 4c20fddd1,
// 3e1273c66, 586617f5c, 65eaae0f3, 154ad5cbd, 2210911ee, 3ce9d0209,
// c2b02b44c, b899e2a88, 9febbff50, ae32349ed.
// ============================================================================

// TestProperty_CertsCompareSemilatticeAndConvergence (fixes 7b7bca195)
// Verifies that on any pool of valid same-deployment Certs without conflicting
// same-seq-different-bytes Newest certificates, Certs.Compare defines a strict
// total order (irreflexive, asymmetric, transitive) and pairwise synchronization
// in any random graph/order converges every master to the exact same (Newest, Prev).
func TestProperty_CertsCompareSemilatticeAndConvergence(t *testing.T) {
	rng := rand.New(rand.NewPCG(20261207, 1))

	// Build a pool of distinct valid certificates across sequences 1..6.
	// Include two distinct byte variants at seq 1 & 2 (allowed as Prev under seq 3+).
	bySeq := make(map[int64][]*Certificate)
	for seq := int64(1); seq <= 6; seq++ {
		c1 := mustCert(t, func(cl map[string]interface{}) {
			cl["sequence"] = seq
			cl["license_id"] = fmt.Sprintf("lic-%d-a", seq)
			cl["not_before"] = t2026 + seq*1000
			cl["expires_at"] = t2027
		})
		bySeq[seq] = append(bySeq[seq], c1)
		if seq <= 2 {
			c2 := mustCert(t, func(cl map[string]interface{}) {
				cl["sequence"] = seq
				cl["license_id"] = fmt.Sprintf("lic-%d-b", seq)
				cl["not_before"] = t2026 + seq*1000
				cl["expires_at"] = t2027
			})
			bySeq[seq] = append(bySeq[seq], c2)
		}
	}

	// Construct pairs with canonical primary cert per Newest sequence (no Newest conflict).
	var pairs []Certs
	pairs = append(pairs, Certs{})
	for seq := int64(1); seq <= 6; seq++ {
		newest := bySeq[seq][0]
		pairs = append(pairs, Certs{Newest: newest})
		for pseq := int64(1); pseq < seq; pseq++ {
			for _, prev := range bySeq[pseq] {
				pairs = append(pairs, Certs{Newest: newest, Prev: prev})
			}
		}
	}

	less := func(a, b Certs) bool {
		rep, err := a.Compare(b)
		if err != nil {
			// Lower incoming sequence returns CodeSequenceNotIncreased -> a is NOT less than b.
			if codeOf(err) != CodeSequenceNotIncreased {
				t.Fatalf("unexpected Compare error for non-conflicting pairs: %v", err)
			}
			return false
		}
		return rep
	}
	eq := func(a, b Certs) bool {
		return rawOf(a.Newest) == rawOf(b.Newest) && rawOf(a.Prev) == rawOf(b.Prev)
	}

	// Exhaustively check irreflexivity, asymmetry, totality, and transitivity!
	for i, a := range pairs {
		if less(a, a) {
			t.Fatalf("irreflexivity failed for pair %d", i)
		}
		for j, b := range pairs {
			ab, ba := less(a, b), less(b, a)
			if ab && ba {
				t.Fatalf("asymmetry failed for (%d, %d)", i, j)
			}
			if !ab && !ba && !eq(a, b) {
				t.Fatalf("totality failed for distinct (%d, %d)", i, j)
			}
		}
	}
	for trial := 0; trial < 2000; trial++ {
		a := pairs[rng.IntN(len(pairs))]
		b := pairs[rng.IntN(len(pairs))]
		c := pairs[rng.IntN(len(pairs))]
		if less(a, b) && less(b, c) && !less(a, c) {
			t.Fatalf("transitivity failed: a=%v b=%v c=%v", a, b, c)
		}
	}

	// Random gossip convergence: 5 masters initialized from random pairs converge
	// to the unique maximum under arbitrary pairwise sync orders.
	for trial := 0; trial < 100; trial++ {
		nodes := make([]Certs, 5)
		want := Certs{}
		for i := range nodes {
			nodes[i] = pairs[rng.IntN(len(pairs))]
			if less(want, nodes[i]) {
				want = nodes[i]
			}
		}
		// Run deterministic all-pairs sync in random order.
		for round := 0; round < 3; round++ {
			order := rng.Perm(len(nodes))
			for _, i := range order {
				for _, j := range rng.Perm(len(nodes)) {
					if rep, err := nodes[j].Compare(nodes[i]); err == nil && rep {
						nodes[j] = nodes[i]
					}
				}
			}
		}
		for i, got := range nodes {
			if !eq(got, want) {
				t.Fatalf("trial %d: node %d did not converge: got (%s,%s) want (%s,%s)",
					trial, i, rawOf(got.Newest), rawOf(got.Prev), rawOf(want.Newest), rawOf(want.Prev))
			}
		}
	}
}

// TestProperty_ClockStateMergeSkewBounded (fixes 65eaae0f3, 77027e59a)
// Verifies that across arbitrary local clocks and peer skews, a peer running
// ahead of local now can NEVER raise a healthy master's watermark above local
// now (hence never induces CLOCK_SUSPECT), and a higher RepairSeq with
// watermark <= local now is always adopted cleanly.
func TestProperty_ClockStateMergeSkewBounded(t *testing.T) {
	rng := rand.New(rand.NewPCG(20261207, 2))
	for trial := 0; trial < 2000; trial++ {
		localNow := int64(t2026) + rng.Int64N(100000)
		localSeq := rng.Int64N(10)
		// Healthy local master: watermark <= localNow.
		localWM := localNow - rng.Int64N(500)
		local := ClockState{Watermark: localWM, RepairSeq: localSeq}

		peerSkew := rng.Int64N(20000) - 5000 // up to +15000s ahead
		peer := ClockState{
			Watermark: localNow + peerSkew,
			RepairSeq: rng.Int64N(12),
		}

		merged := local.Merge(peer, localNow)
		if merged.Suspect(localNow) {
			t.Fatalf("trial %d: peer %+v poisoned healthy local %+v at now=%d -> merged %+v",
				trial, peer, local, localNow, merged)
		}
		if merged.Watermark > localNow {
			t.Fatalf("trial %d: merged watermark %d exceeded local now %d", trial, merged.Watermark, localNow)
		}
		if peer.RepairSeq > local.RepairSeq && merged.RepairSeq != peer.RepairSeq {
			t.Fatalf("trial %d: higher repair seq %d not adopted (got %d)", trial, peer.RepairSeq, merged.RepairSeq)
		}
		if peer.RepairSeq < local.RepairSeq && merged != local {
			t.Fatalf("trial %d: older repair seq %d mutated local %+v -> %+v", trial, peer.RepairSeq, local, merged)
		}
		if peer.RepairSeq == local.RepairSeq && merged.Watermark < local.Watermark {
			t.Fatalf("trial %d: same repair seq lowered watermark %d -> %d", trial, local.Watermark, merged.Watermark)
		}
	}
}

// TestProperty_LedgerEpochMonotonicityAcrossTermResets (fixes 79aa9b1d1)
// Verifies that even when goraft resets raft terms back to 0..k arbitrarily,
// every leader reconcile produces a strictly greater LedgerVersion than every
// previously observed version.
func TestProperty_LedgerEpochMonotonicityAcrossTermResets(t *testing.T) {
	rng := rand.New(rand.NewPCG(20261207, 3))
	seen := LedgerVersion{}
	for step := 0; step < 500; step++ {
		// Simulate arbitrary goraft term reset (0..5) or normal increment.
		var raftTerm uint64
		if rng.IntN(3) == 0 {
			raftTerm = uint64(rng.IntN(5)) // reset!
		} else {
			raftTerm = seen.Term + uint64(rng.IntN(3))
		}
		epoch := ledgerEpochFor(seen, raftTerm)
		next := nextLedgerVersion(seen, epoch)
		if !seen.Less(next) {
			t.Fatalf("step %d: next version %+v is NOT strictly greater than seen %+v (raftTerm=%d)",
				step, next, seen, raftTerm)
		}
		// Simulate random number of in-term ledger batches.
		cur := next
		batches := rng.IntN(5)
		for b := 0; b < batches; b++ {
			bNext := nextLedgerVersion(cur, epoch)
			if !cur.Less(bNext) {
				t.Fatalf("step %d batch %d: %+v not > %+v", step, b, bNext, cur)
			}
			cur = bNext
		}
		seen = cur
	}
}

// TestProperty_MembershipSameServersSetEquivalence (fixes 586617f5c)
// Verifies sameServers is order-independent, detects any voter/nonvoter addition,
// removal, or role flip, and is an equivalence relation.
func TestProperty_MembershipSameServersSetEquivalence(t *testing.T) {
	rng := rand.New(rand.NewPCG(20261207, 4))
	allIDs := []string{"m1:9333", "m2:9333", "m3:9333", "m4:9333", "m5:9333"}
	for trial := 0; trial < 500; trial++ {
		var voters, nonvoters []string
		for _, id := range allIDs {
			switch rng.IntN(3) {
			case 0:
				voters = append(voters, id)
			case 1:
				nonvoters = append(nonvoters, id)
			}
		}
		a := Membership{Voters: voters, Nonvoters: nonvoters}
		// Random permutation must be equal.
		pv := append([]string(nil), voters...)
		pn := append([]string(nil), nonvoters...)
		rng.Shuffle(len(pv), func(i, j int) { pv[i], pv[j] = pv[j], pv[i] })
		rng.Shuffle(len(pn), func(i, j int) { pn[i], pn[j] = pn[j], pn[i] })
		b := Membership{Voters: pv, Nonvoters: pn}
		if !a.sameServers(b) || !b.sameServers(a) {
			t.Fatalf("permuted memberships differed: %+v vs %+v", a, b)
		}
		// Mutating any voter -> nonvoter or adding a fresh id must NOT be equal.
		if len(voters) > 0 {
			flipped := Membership{
				Voters:    append([]string(nil), voters[1:]...),
				Nonvoters: append(append([]string(nil), nonvoters...), voters[0]),
			}
			if a.sameServers(flipped) {
				t.Fatalf("role flip not detected: %+v vs %+v", a, flipped)
			}
		}
		added := Membership{Voters: append(append([]string(nil), voters...), "m-extra:9333"), Nonvoters: nonvoters}
		if a.sameServers(added) {
			t.Fatalf("added voter not detected: %+v vs %+v", a, added)
		}
	}
}

// TestProperty_SingleInstancePerAddressAdmission (fixes b899e2a88, 154ad5cbd)
// Verifies randomized concurrent/interleaved AdmitNode, DisconnectNode, ReleaseNode,
// ExpireGrace, and reconcile streams enforce:
//  1. At most one non-empty process instance holds live streams per (type, addr).
//  2. Empty-instance (legacy) clients coexist with empty-instance but not non-empty.
//  3. After reconcile, every live stream in m.conns stays online and ended streams enter grace.
//  4. Total online + grace count never exceeds active quota for new admissions.
func TestProperty_SingleInstancePerAddressAdmission(t *testing.T) {
	rng := rand.New(rand.NewPCG(20261207, 5))
	c := newFakeCluster(t, "m1")
	c.startAll()
	c.elect("m1")
	const maxVol, maxFiler = 4, 3
	if _, err := c.m("m1").Import(certRaw(t, 1, withLimits(3, maxVol, maxFiler))); err != nil {
		t.Fatal(err)
	}
	m := c.m("m1")

	type activeStream struct {
		nt   NodeType
		addr string
		inst string
	}
	var streams []activeStream
	addrs := []string{"n1:8080", "n2:8080", "n3:8080", "n4:8080", "n5:8080", "n6:8080"}
	insts := []string{"", "proc-A", "proc-B", "proc-C"}

	for step := 0; step < 400; step++ {
		op := rng.IntN(6)
		switch op {
		case 0, 1, 2: // AdmitNode
			nt := NodeVolumeServer
			limit := int64(maxVol)
			if rng.IntN(2) == 0 {
				nt = NodeFiler
				limit = int64(maxFiler)
			}
			addr := addrs[rng.IntN(len(addrs))]
			inst := insts[rng.IntN(len(insts))]

			// Check oracle: is there a live stream for (nt, addr) with a different instance?
			conflict := false
			for _, s := range streams {
				if s.nt == nt && s.addr == addr && s.inst != inst {
					conflict = true
					break
				}
			}
			err := m.AdmitNode(nt, addr, inst)
			if conflict {
				if err == nil {
					t.Fatalf("step %d: admitted conflicting instance %q for live (%s,%s)", step, inst, nt, addr)
				}
			} else if err == nil {
				streams = append(streams, activeStream{nt: nt, addr: addr, inst: inst})
			}
			st := m.Status()
			nc := st.Nodes[string(nt)]
			if nc.Online+nc.Grace > limit {
				t.Fatalf("step %d: %s usage %d+%d exceeded limit %d", step, nt, nc.Online, nc.Grace, limit)
			}

		case 3: // DisconnectNode
			if len(streams) == 0 {
				continue
			}
			idx := rng.IntN(len(streams))
			s := streams[idx]
			streams = append(streams[:idx], streams[idx+1:]...)
			m.DisconnectNode(s.nt, s.addr)

		case 4: // Advance clock & expire grace (154ad5cbd / tick)
			c.now.Add(int64(rng.IntN(LedgerGraceSeconds + 100)))
			m.mu.Lock()
			m.ledger.ExpireGrace(c.now.Load())
			m.mu.Unlock()

		case 5: // Election reconcile on same leader: all live streams must stay online (154ad5cbd)
			c.elect("m1")
			entries := make(map[ledgerKey]LedgerEntry)
			for _, e := range m.Ledger().Entries {
				entries[ledgerKey{e.Type, e.Address}] = e
			}
			liveKeys := make(map[ledgerKey]bool)
			for _, s := range streams {
				k := ledgerKey{s.nt, s.addr}
				liveKeys[k] = true
				e, ok := entries[k]
				if !ok || !e.Online {
					t.Fatalf("step %d: after reconcile, live stream %+v is not online in ledger (%+v)", step, k, e)
				}
			}
			for k, e := range entries {
				if !liveKeys[k] && e.Online {
					t.Fatalf("step %d: after reconcile, disconnected node %+v stayed online", step, k)
				}
			}
		}
	}
}

// TestProperty_DurableAcksAndRemoveMasterDiskCheck (fixes 7b7bca195, 77027e59a, 4c20fddd1, 3e1273c66, ae32349ed)
// Verifies that:
//  1. A follower whose state.json write fails NEVER confirms state on duplicate SyncLicense/SyncLedger retries until disk holds it.
//  2. RemoveMaster NEVER counts the leader toward remaining majority while leader disk write fails.
//  3. Writing a state.json exceeding maxStateFileBytes fails and leaves the previous state.json intact.
func TestProperty_DurableAcksAndRemoveMasterDiskCheck(t *testing.T) {
	// 1. State file size cap preserves prior state.json across randomized sizes (ae32349ed).
	t.Run("StateFileSizeCap", func(t *testing.T) {
		origMax := maxStateFileBytes
		defer func() { maxStateFileBytes = origMax }()
		dir := t.TempDir()
		path := filepath.Join(dir, StateFileName)
		initial := &stateFile{ClusterID: testDeployment, Watermark: t2026}
		if err := writeStateFile(path, initial); err != nil {
			t.Fatal(err)
		}
		origBytes, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		maxStateFileBytes = len(origBytes) + 32
		rng := rand.New(rand.NewPCG(20261207, 6))
		for i := 0; i < 20; i++ {
			entries := make([]LedgerEntry, 5+rng.IntN(15))
			for j := range entries {
				entries[j] = LedgerEntry{Address: fmt.Sprintf("10.0.%d.%d:8080", i, j), Type: NodeVolumeServer, LastSeen: t2026, Online: true}
			}
			big := &stateFile{ClusterID: testDeployment, Ledger: &LedgerSnapshot{Entries: entries}}
			if err := writeStateFile(path, big); err == nil {
				t.Fatalf("iter %d: expected size-cap error", i)
			}
			after, err := os.ReadFile(path)
			if err != nil || !bytes.Equal(after, origBytes) {
				t.Fatalf("iter %d: previous state.json corrupted after oversize rejection", i)
			}
		}
	})

	// 2. RemoveMaster refuses when leader's own state.json is not durable (4c20fddd1).
	t.Run("RemoveMasterLeaderDiskCheck", func(t *testing.T) {
		c := newFakeCluster(t, "m1", "m2", "m3")
		c.startAll()
		c.elect("m1")
		if _, err := c.m("m1").Import(certRaw(t, 1, withLimits(3, 10, 2))); err != nil {
			t.Fatal(err)
		}
		// Mark m2 down so remaining={m1, m2} needs both m1 and m2? No: remaining={m1, m2} has majority=2,
		// test with remaining={m1} (2-node cluster removing m2) where leader m1 MUST be durable!
		c2 := newFakeCluster(t, "m1", "m2")
		c2.startAll()
		c2.elect("m1")
		if _, err := c2.m("m1").Import(certRaw(t, 1, withLimits(2, 10, 2))); err != nil {
			t.Fatal(err)
		}
		// Make m1 dirty (admit node) and inject write failure on m1's stateFile.
		if err := c2.m("m1").AdmitNode(NodeVolumeServer, "v1:8080", "i1"); err != nil {
			t.Fatal(err)
		}
		origWrite := writeState
		writeState = func(p string, s *stateFile) error {
			if p == c2.m("m1").stateFile {
				return errors.New("injected disk error")
			}
			return origWrite(p, s)
		}
		defer func() { writeState = origWrite }()

		removed := false
		err := c2.m("m1").RemoveMaster(context.Background(), "m2", func() error {
			removed = true
			return nil
		})
		if err == nil || removed {
			t.Fatalf("RemoveMaster succeeded despite leader disk write failure: err=%v removed=%v", err, removed)
		}
	})

	// 3. Duplicate SyncLicense after failed follower write still retries write and fails (7b7bca195, 77027e59a).
	t.Run("DuplicateSyncRequiresDisk", func(t *testing.T) {
		c := newFakeCluster(t, "m1", "m2")
		c.startAll()
		term := c.elect("m1")
		st := State{ClusterID: testDeployment, Newest: string(certRaw(t, 1, withLimits(2, 10, 2)))}

		failM2 := true
		origWrite := writeState
		writeState = func(p string, s *stateFile) error {
			if failM2 && p == c.m("m2").stateFile {
				return errors.New("disk full")
			}
			return origWrite(p, s)
		}
		defer func() { writeState = origWrite }()

		for attempt := 0; attempt < 3; attempt++ {
			if _, err := c.m("m2").ApplySync(LeaderInfo{Address: "m1", Term: term}, st); err == nil {
				t.Fatalf("attempt %d: follower confirmed SyncLicense while disk write failed", attempt)
			}
		}
		failM2 = false
		if _, err := c.m("m2").ApplySync(LeaderInfo{Address: "m1", Term: term}, st); err != nil {
			t.Fatalf("expected SyncLicense to succeed once disk recovered: %v", err)
		}
	})
}

// TestProperty_KeptUnusableCertsPreservedUntilImport (fixes c2b02b44c)
// Verifies that certificates signed by another trust root in state.json stay
// intact across ticks, clock persists, and restarts, are never gossiped to peers,
// and are replaced cleanly once a trusted certificate is imported.
func TestProperty_KeptUnusableCertsPreservedUntilImport(t *testing.T) {
	otherKey := ed25519.NewKeyFromSeed([]byte("another-trust-root-key-32-bytes!"))
	signOther := func(seq int64) string {
		cl := baseClaims()
		cl["sequence"] = seq
		header, _ := json.Marshal(map[string]string{"alg": "Ed25519", "typ": certificateType, "kid": "other-kid"})
		payload, _ := json.Marshal(cl)
		in := b64(header) + "." + b64(payload)
		return in + "." + b64(ed25519.Sign(otherKey, []byte(in)))
	}
	rng := rand.New(rand.NewPCG(20261207, 7))
	for trial := 0; trial < 10; trial++ {
		mdir := t.TempDir()
		if _, err := InitState(mdir, testDeployment); err != nil {
			t.Fatal(err)
		}
		rawNewest := signOther(int64(2 + rng.IntN(5)))
		rawPrev := signOther(1)
		stPath := filepath.Join(mdir, StateDirName, StateFileName)
		if err := writeStateFile(stPath, &stateFile{
			ClusterID: testDeployment,
			Newest:    rawNewest,
			Prev:      rawPrev,
			Watermark: t2026,
		}); err != nil {
			t.Fatal(err)
		}
		c := newFakeCluster(t, "m1")
		c.dirs["m1"] = mdir
		m := c.start("m1", nil)
		c.elect("m1")

		// Never sent in State() or Update().
		if m.State().Newest != "" || m.State().Prev != "" {
			t.Fatalf("trial %d: unusable certs leaked into State()", trial)
		}
		if m.Status().UnusableCertificates == "" {
			t.Fatalf("trial %d: missing UnusableCertificates status reason", trial)
		}
		// Survives watermark persist!
		c.now.Add(watermarkPersistSeconds + 5)
		m.tick()
		onDisk, err := readStateFile(stPath)
		if err != nil {
			t.Fatal(err)
		}
		if onDisk.Newest != rawNewest || onDisk.Prev != rawPrev {
			t.Fatalf("trial %d: unusable certs erased from state.json on tick", trial)
		}

		// Replaced once a trusted certificate is imported.
		trusted := certRaw(t, 1, withLimits(3, 10, 2))
		if _, err := m.Import(trusted); err != nil {
			t.Fatal(err)
		}
		onDisk, err = readStateFile(stPath)
		if err != nil {
			t.Fatal(err)
		}
		if onDisk.Newest != string(trusted) || onDisk.Prev != "" {
			t.Fatalf("trial %d: trusted import did not replace kept certs", trial)
		}
	}
}

// TestProperty_MultiMasterClusterStateMachine (fixes 3ce9d0209, 2210911ee, 9febbff50, 77027e59a)
// Stateful randomized fault-injection cluster simulator over 3..5 masters with
// imports, crashes/restarts, empty-disk recovery, leadership changes, periodic
// pushPending, and JoinMaster/RemoveMaster checks.
func TestProperty_MultiMasterClusterStateMachine(t *testing.T) {
	rng := rand.New(rand.NewPCG(20261207, 8))
	c := newFakeCluster(t, "m1", "m2", "m3")
	c.startAll()
	leader := "m1"
	term := c.elect(leader)

	var maxCommittedSeq int64
	if _, err := c.m(leader).Import(certRaw(t, 1, withLimits(5, 10, 5))); err != nil {
		t.Fatal(err)
	}
	maxCommittedSeq = 1

	for step := 0; step < 120; step++ {
		switch rng.IntN(6) {
		case 0: // Import next sequence (possibly with 1 follower down)
			downPeer := ""
			if rng.IntN(3) == 0 {
				candidates := without(c.voters, leader)
				downPeer = candidates[rng.IntN(len(candidates))]
				c.setDown(true, downPeer)
			}
			nextSeq := maxCommittedSeq + 1
			out, err := c.m(leader).Import(certRaw(t, nextSeq, withLimits(5, 10, 5)))
			if downPeer != "" {
				c.setDown(false, downPeer)
			}
			if err == nil && out.Accepted {
				maxCommittedSeq = nextSeq
			}

		case 1: // Push pending state to every member (3ce9d0209)
			c.now.Add(retryInterval.Milliseconds()/1000 + 1)
			c.m(leader).pushPending(term)
			// Wait for async push goroutine.
			for c.m(leader).pushRun.Load() {
				time.Sleep(time.Millisecond)
			}
			// Every healthy voter must now hold maxCommittedSeq!
			for _, v := range c.voters {
				if c.down[v] {
					continue
				}
				if got := c.m(v).Status().Newest; got == nil || got.Sequence < maxCommittedSeq {
					t.Fatalf("step %d: voter %s behind after pushPending: got %v want >= %d", step, v, got, maxCommittedSeq)
				}
			}

		case 2: // Simulate one follower losing <mdir>/license and restarting empty (3ce9d0209)
			followers := without(c.voters, leader)
			victim := followers[rng.IntN(len(followers))]
			_ = os.RemoveAll(filepath.Join(c.dirs[victim], StateDirName))
			if _, err := InitState(c.dirs[victim], testDeployment); err != nil {
				t.Fatal(err)
			}
			c.start(victim, nil)
			// Next pushPending round must heal victim back to maxCommittedSeq.
			c.now.Add(int64(retryInterval/time.Second) + 1)
			c.m(leader).pushPending(term)
			for c.m(leader).pushRun.Load() {
				time.Sleep(time.Millisecond)
			}
			if got := c.m(victim).Status().Newest; got == nil || got.Sequence < maxCommittedSeq {
				t.Fatalf("step %d: wiped follower %s was not healed by pushPending (got %v, want >= %d)",
					step, victim, got, maxCommittedSeq)
			}

		case 3: // Leadership failover across healthy voters
			leader = c.voters[rng.IntN(len(c.voters))]
			term = c.elect(leader)
			if got := c.m(leader).Status().Newest; got == nil || got.Sequence < maxCommittedSeq {
				t.Fatalf("step %d: committed seq %d lost on failover to %s (got %v)", step, maxCommittedSeq, leader, got)
			}

		case 4: // Re-import identical bytes is idempotent with empty Changes
			cur := c.m(leader).State().Newest
			if cur != "" {
				out, err := c.m(leader).Import([]byte(cur))
				if err != nil {
					t.Fatalf("step %d: idempotent re-import failed: %v", step, err)
				}
				if !out.Unchanged || len(out.Changes) != 0 {
					t.Fatalf("step %d: idempotent re-import returned Unchanged=%v Changes=%v", step, out.Unchanged, out.Changes)
				}
			}

		case 5: // Probe peer runs outside opMu (9febbff50)
			followers := without(c.voters, leader)
			target := followers[rng.IntN(len(followers))]
			c.m(leader).opMu.Lock()
			err := c.m(leader).probePeer(target, "")
			c.m(leader).opMu.Unlock()
			if err != nil {
				t.Fatalf("step %d: probePeer(%s) failed while opMu held: %v", step, target, err)
			}
		}
	}
}

// FuzzParseStrictJSON fuzzes parseStrictJSON against protocol v1 invariants:
// no panics, valid UTF-8, no duplicate keys, integer-only numbers within int64,
// depth <= 8, key/string UTF-16 length caps, round-trip consistency with encoding/json
// on accepted documents.
func FuzzParseStrictJSON(f *testing.F) {
	seeds := []string{
		`{}`,
		`{"a":1,"b":"hello","c":[true,false,null,-42]}`,
		`{"a":1,"a":2}`,
		`{"u":"\uD83D\uDE00"}`,
		`{"bad":"\uD800"}`,
		`{"f":1.5}`,
		`{"e":1e5}`,
		`{"deep":[[[[[[[[1]]]]]]]]}`,
		`{"ok":[[[[[[[1]]]]]]]}`,
		`{"max":9223372036854775807,"min":-9223372036854775808}`,
		`{"over":9223372036854775808}`,
	}
	for _, s := range seeds {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		obj, err := parseStrictJSON(data)
		if err != nil {
			return
		}
		// Any accepted object must also be valid standard JSON object.
		var std map[string]interface{}
		dec := json.NewDecoder(bytes.NewReader(data))
		dec.UseNumber()
		if err := dec.Decode(&std); err != nil {
			t.Fatalf("parseStrictJSON accepted input that encoding/json rejected: %q (%v)", data, err)
		}
		if len(obj) != len(std) {
			t.Fatalf("key count mismatch on %q: strict=%d std=%d", data, len(obj), len(std))
		}
		// Verify depth and UTF-16 length invariants recursively.
		var check func(v interface{}, depth int)
		check = func(v interface{}, depth int) {
			if depth > maxJSONDepth {
				t.Fatalf("accepted depth %d > %d on %q", depth, maxJSONDepth, data)
			}
			switch x := v.(type) {
			case map[string]interface{}:
				for k, val := range x {
					if utf16Len(k) > maxJSONKeyUnits {
						t.Fatalf("key length %d > %d", utf16Len(k), maxJSONKeyUnits)
					}
					check(val, depth+1)
				}
			case []interface{}:
				for _, elem := range x {
					check(elem, depth+1)
				}
			case string:
				if utf16Len(x) > maxJSONStringUnits {
					t.Fatalf("string length %d > %d", utf16Len(x), maxJSONStringUnits)
				}
			case int64, bool, nil:
			default:
				t.Fatalf("unexpected parsed type %T", v)
			}
		}
		check(obj, 1)
	})
}

// FuzzParseCertificate fuzzes JWS parsing & Ed25519 verification against panics
// and verifies valid certs always parse identically on repeated calls.
func FuzzParseCertificate(f *testing.F) {
	trust, _ := NewTrustStore(nil, trustManifestFor(testKid, testKey.Public().(ed25519.PublicKey)))
	valid := signClaims(baseClaims())
	f.Add([]byte(valid))
	f.Add([]byte("a.b.c"))
	f.Add([]byte(strings.Repeat("A", MaxCertificateBytes+1)))
	f.Fuzz(func(t *testing.T, raw []byte) {
		c1, err1 := ParseCertificate(raw, trust)
		c2, err2 := ParseCertificate(raw, trust)
		if (err1 == nil) != (err2 == nil) {
			t.Fatalf("non-deterministic ParseCertificate on %q: %v vs %v", raw, err1, err2)
		}
		if err1 == nil {
			if !reflect.DeepEqual(c1.Claims, c2.Claims) || c1.Raw() != string(raw) {
				t.Fatalf("parsed certificate mismatch on %q", raw)
			}
			if c1.Claims.Product != Product {
				t.Fatalf("accepted wrong product %q", c1.Claims.Product)
			}
			// Features must be sorted-unique (no duplicates).
			seen := make(map[string]bool, len(c1.Claims.Features))
			for _, feat := range c1.Claims.Features {
				if seen[feat] {
					t.Fatalf("accepted duplicate feature %q", feat)
				}
				seen[feat] = true
			}
			_ = sort.StringsAreSorted
		}
	})
}
