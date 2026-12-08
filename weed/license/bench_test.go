package license

import (
	"fmt"
	"net/http/httptest"
	"testing"
)

func BenchmarkGuardInternalTokenValid(b *testing.B) {
	c := certWith(b, 1, t2026, t2027, FeatureDataRead)
	g := newGuard()
	g.setState(newSnapshot("", c, testDeployment), t2026+100)
	key := newInternalKey()
	g.setKey(key)
	token := EncodeInternalToken(key)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if !g.InternalTokenValid(token) {
			b.Fatal("invalid token")
		}
	}
}

func BenchmarkParseStrictJSON(b *testing.B) {
	payload := []byte(`{"schema_version":1,"policy_version":1,"license_id":"oss-001","issuer":"MassDB Issuer","customer_id":"Customer A","edition":"Enterprise","product":"MassDB OSS","deployment_id":"c9b82051-a34e-455b-bff3-2f09306c6aa8","issued_at":1767225600,"not_before":1767225600,"expires_at":1798761600,"sequence":1,"features":["DATA_READ"],"limits":{"max_master_nodes":3,"max_volume_servers":10,"max_filers":2}}`)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := parseStrictJSON(payload); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkParseCertificate(b *testing.B) {
	trust := testTrust(b)
	raw := []byte(signClaims(baseClaims()))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := ParseCertificate(raw, trust); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkManagerApplySyncUnchanged(b *testing.B) {
	trust := testTrust(b)
	prev := certWith(b, 1, t2026, t2026+3600, FeatureDataRead)
	newest := certWith(b, 2, t2026+3600, t2027, FeatureDataRead)
	key := newInternalKey()

	raft := &benchRaft{leader: "m1", term: 5, voters: []string{"m1", "m2"}}
	m, err := NewManager(ManagerOption{
		Self:  "m2",
		Trust: trust,
		Raft:  raft,
	})
	if err != nil {
		b.Fatal(err)
	}
	st := State{
		ClusterID:       testDeployment,
		Newest:          newest.Raw(),
		Prev:            prev.Raw(),
		InternalReadKey: key,
		Clock:           ClockState{Watermark: t2026 + 100, RepairSeq: 2},
	}
	from := LeaderInfo{Address: "m1", Term: 5}
	if _, err := m.ApplySync(from, st); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := m.ApplySync(from, st); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkLedgerAdmit_1000Nodes(b *testing.B) {
	entries := make([]LedgerEntry, 1000)
	for i := range entries {
		entries[i] = LedgerEntry{Address: fmt.Sprintf("10.0.%d.%d:8080", i/256, i%256), Type: NodeVolumeServer, LastSeen: t2026, Online: true}
	}
	limits := Limits{MaxMasterNodes: 5, MaxVolumeServers: 2000, MaxFilers: 100}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		l := NewLedger(entries)
		if err := l.Admit(NodeVolumeServer, "10.9.9.9:8080", t2026+10, limits); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkLedgerUsage_1000Nodes(b *testing.B) {
	entries := make([]LedgerEntry, 1000)
	for i := range entries {
		entries[i] = LedgerEntry{Address: fmt.Sprintf("10.0.%d.%d:8080", i/256, i%256), Type: NodeVolumeServer, LastSeen: t2026, Online: true}
	}
	l := NewLedger(entries)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = l.Usage()
	}
}

func BenchmarkLedgerEntriesAndSameEntries_1000Nodes(b *testing.B) {
	entries := make([]LedgerEntry, 1000)
	for i := range entries {
		entries[i] = LedgerEntry{Address: fmt.Sprintf("10.0.%d.%d:8080", i/256, i%256), Type: NodeVolumeServer, LastSeen: t2026, Online: true}
	}
	l := NewLedger(entries)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if !sameEntries(l.Entries(), NewLedger(entries).Entries()) {
			b.Fatal("mismatch")
		}
	}
}

func BenchmarkManagerStatus_1000Nodes(b *testing.B) {
	trust := testTrust(b)
	raft := &benchRaft{leader: "m1", term: 1, voters: []string{"m1", "m2", "m3"}}
	m, err := NewManager(ManagerOption{Self: "m1", Trust: trust, Raft: raft})
	if err != nil {
		b.Fatal(err)
	}
	entries := make([]LedgerEntry, 1000)
	for i := range entries {
		entries[i] = LedgerEntry{Address: fmt.Sprintf("10.0.%d.%d:8080", i/256, i%256), Type: NodeVolumeServer, LastSeen: t2026, Online: i%5 != 0}
	}
	m.ledger = NewLedger(entries)
	m.certs = Certs{Newest: certWith(b, 1, t2026, t2027, FeatureDataRead)}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = m.Status()
	}
}

func BenchmarkGuardWriteDenied(b *testing.B) {
	g := newGuard()
	g.setState(newSnapshot(ReasonExpired, certWith(b, 1, t2026, t2026+10, FeatureDataRead), testDeployment), t2026+20)
	_, snap := g.AllowRead()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rec := httptest.NewRecorder()
		g.WriteDenied(rec, snap)
	}
}

func BenchmarkManagerMetrics_1000Nodes(b *testing.B) {
	trust := testTrust(b)
	raft := &benchRaft{leader: "m1", term: 1, voters: []string{"m1", "m2", "m3"}}
	m, err := NewManager(ManagerOption{Self: "m1", Trust: trust, Raft: raft})
	if err != nil {
		b.Fatal(err)
	}
	entries := make([]LedgerEntry, 1000)
	for i := range entries {
		entries[i] = LedgerEntry{Address: fmt.Sprintf("10.0.%d.%d:8080", i/256, i%256), Type: NodeVolumeServer, LastSeen: t2026, Online: i%5 != 0}
	}
	m.ledger = NewLedger(entries)
	m.certs = Certs{Newest: certWith(b, 1, t2026, t2027, FeatureDataRead)}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = m.Metrics()
	}
}

type benchRaft struct {
	leader string
	term   uint64
	voters []string
}

func (r *benchRaft) IsLeader() bool                 { return r.leader == "m1" }
func (r *benchRaft) Leader() string                 { return r.leader }
func (r *benchRaft) Term() uint64                   { return r.term }
func (r *benchRaft) Membership() (Membership, error) { return Membership{Voters: r.voters}, nil }
func (r *benchRaft) AddNonvoter(string, string) error { return nil }
func (r *benchRaft) AddVoter(string, string) error    { return nil }
func (r *benchRaft) RemoveServer(string) error        { return nil }
