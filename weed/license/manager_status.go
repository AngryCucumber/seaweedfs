package license

// Update returns the LicenseUpdate sent to a node. withKey adds
// internal_read_key for volume servers and filers only.
func (m *Manager) Update(withKey bool) *Update {
	m.mu.Lock()
	defer m.mu.Unlock()
	u := &Update{
		NewestCertificate: rawOf(m.certs.Newest),
		PrevCertificate:   rawOf(m.certs.Prev),
		MasterNowUnixMs:   m.timeNow().UnixMilli(),
		ClusterID:         m.clusterID,
		MasterDenyReason:  string(m.denyReason),
		StateVersion:      m.version.Load(),
	}
	if withKey {
		u.InternalReadKey = append([]byte(nil), m.key...)
	}
	return u
}

// StateVersion returns LicenseUpdate.state_version.
func (m *Manager) StateVersion() uint64 { return m.version.Load() }

// Deployment returns the license request DTO.
func (m *Manager) Deployment() (DeploymentRequest, error) {
	mem, err := m.raft.Membership()
	if err != nil {
		return DeploymentRequest{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.clusterID == "" {
		return DeploymentRequest{}, errorf(CodeReconciling, "cluster_id is not known yet")
	}
	used := m.ledger.Usage()
	used.Masters = mem.size()
	return newDeploymentRequest(m.clusterID, used), nil
}

// NodeCount is one node type in Status.
type NodeCount struct {
	Online int64 `json:"online"`
	Grace  int64 `json:"grace"`
	Limit  int64 `json:"limit"`
}

// GraceNode is a ledger entry in its grace period.
type GraceNode struct {
	Type      NodeType `json:"type"`
	Address   string   `json:"address"`
	LastSeen  int64    `json:"last_seen"`
	ReleaseAt int64    `json:"release_at"`
}

// Status is GET /license.
type Status struct {
	Status               Reason               `json:"status"`
	Role                 string               `json:"role"`
	Leader               string               `json:"leader"`
	ClusterID            string               `json:"cluster_id"`
	TrustRoot            string               `json:"trust_root"`
	Now                  int64                `json:"now"`
	ExpiresAt            int64                `json:"expires_at"`
	DaysRemaining        int64                `json:"days_remaining"`
	Effective            *CertificateSummary  `json:"effective"`
	Newest               *CertificateSummary  `json:"newest"`
	Prev                 *CertificateSummary  `json:"prev"`
	Nodes                map[string]NodeCount `json:"nodes"`
	GraceNodes           []GraceNode          `json:"grace_nodes"`
	StateVersion         uint64               `json:"state_version"`
	Watermark            int64                `json:"watermark"`
	RepairSeq            int64                `json:"repair_seq"`
	LedgerVersion        LedgerVersion        `json:"ledger_version"`
	VotersAcked          []string             `json:"voters_acked"`
	VotersPending        []string             `json:"voters_pending"`
	UnusableCertificates string               `json:"unusable_certificates,omitempty"`
}

// MetricsSnapshot holds the lightweight O(1) values exported to Prometheus
// without copying or sorting the member ledger.
type MetricsSnapshot struct {
	Status    Reason
	ExpiresAt int64
	Masters   NodeCount
	Volumes   NodeCount
	Filers    NodeCount
}

// Metrics returns O(1) gauge values for Prometheus scraping.
func (m *Manager) Metrics() MetricsSnapshot {
	now := m.now()
	reconciling := m.Reconciling()
	var mem Membership
	if m.raft != nil {
		mem, _ = m.raft.Membership()
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	eff := m.certs.Effective(now)
	limits := m.certs.Limits(now)
	usage := m.ledger.Usage()
	online := m.ledger.OnlineUsage()

	ms := MetricsSnapshot{
		Status:  m.statusReasonLocked(reconciling, now),
		Masters: NodeCount{Online: mem.size(), Limit: limits.MaxMasterNodes},
		Volumes: NodeCount{Online: online.VolumeServers, Grace: usage.VolumeServers - online.VolumeServers, Limit: limits.MaxVolumeServers},
		Filers:  NodeCount{Online: online.Filers, Grace: usage.Filers - online.Filers, Limit: limits.MaxFilers},
	}
	if eff != nil {
		ms.ExpiresAt = eff.Claims.ExpiresAt
	}
	return ms
}

func (m *Manager) statusReasonLocked(reconciling bool, now int64) Reason {
	switch {
	case reconciling:
		return ReasonReconciling
	case m.denyReason != "":
		return m.denyReason
	default:
		return m.certs.Status(now)
	}
}

// Status describes the license state as seen by this master.
func (m *Manager) Status() *Status {
	now := m.now()
	var (
		leader      bool
		term        uint64
		reconciling bool
		leaderID    string
		mem         Membership
	)
	if m.raft != nil {
		leader = m.raft.IsLeader()
		term = m.raft.Term()
		reconciling = leader && m.reconciled.Load() != term+1
		leaderID = m.raft.Leader()
		mem, _ = m.raft.Membership()
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	eff := m.certs.Effective(now)
	limits := m.certs.Limits(now)
	usage := m.ledger.Usage()
	online := m.ledger.OnlineUsage()

	s := &Status{
		Status:        m.statusReasonLocked(reconciling, now),
		Role:          "follower",
		Leader:        leaderID,
		ClusterID:     m.clusterID,
		TrustRoot:     "production",
		Now:           now,
		Effective:     eff.Summary(),
		Newest:        m.certs.Newest.Summary(),
		Prev:          m.certs.Prev.Summary(),
		Nodes:         map[string]NodeCount{},
		GraceNodes:    []GraceNode{},
		StateVersion:  m.version.Load(),
		Watermark:     m.clock.Watermark,
		RepairSeq:     m.clock.RepairSeq,
		LedgerVersion: m.ledgerVer,
		VotersAcked:   []string{},
		VotersPending: []string{},
	}
	if m.trust != nil && m.trust.IsTest() {
		s.TrustRoot = "test"
	}
	if m.certs.Newest == nil && m.certs.Prev == nil && m.kept.reason != "" {
		s.UnusableCertificates = m.kept.reason
	}
	if eff != nil {
		s.ExpiresAt = eff.Claims.ExpiresAt
		s.DaysRemaining = (eff.Claims.ExpiresAt - now) / 86400
	}
	s.Nodes[string(NodeMaster)] = NodeCount{Online: mem.size(), Limit: limits.MaxMasterNodes}
	s.Nodes[string(NodeVolumeServer)] = NodeCount{Online: online.VolumeServers, Grace: usage.VolumeServers - online.VolumeServers, Limit: limits.MaxVolumeServers}
	s.Nodes[string(NodeFiler)] = NodeCount{Online: online.Filers, Grace: usage.Filers - online.Filers, Limit: limits.MaxFilers}
	if usage.VolumeServers > online.VolumeServers || usage.Filers > online.Filers {
		for _, e := range m.ledger.sortedView() {
			if !e.Online {
				s.GraceNodes = append(s.GraceNodes, GraceNode{Type: e.Type, Address: e.Address, LastSeen: e.LastSeen, ReleaseAt: e.LastSeen + LedgerGraceSeconds})
			}
		}
	}
	if leader {
		s.Role = "leader"
		for _, v := range mem.Voters {
			if (v == m.self && m.diskRev == m.rev) || (v != m.self && m.ackedTerm == term && m.acked[v] == m.rev) {
				s.VotersAcked = append(s.VotersAcked, v)
			} else {
				s.VotersPending = append(s.VotersPending, v)
			}
		}
	}
	return s
}
