package license

import "sort"

// LedgerGraceSeconds is how long a disconnected node keeps its slot.
const LedgerGraceSeconds = 10 * 60

// NodeType is a node kind with its own quota.
type NodeType string

const (
	NodeMaster       NodeType = "master"
	NodeVolumeServer NodeType = "volume_server"
	NodeFiler        NodeType = "filer"
)

// For returns the quota of one node type.
func (l Limits) For(t NodeType) int64 {
	switch t {
	case NodeMaster:
		return l.MaxMasterNodes
	case NodeVolumeServer:
		return l.MaxVolumeServers
	case NodeFiler:
		return l.MaxFilers
	}
	return 0
}

func (u *Usage) add(t NodeType, delta int64) {
	switch t {
	case NodeMaster:
		u.Masters += delta
	case NodeVolumeServer:
		u.VolumeServers += delta
	case NodeFiler:
		u.Filers += delta
	}
}

// For returns the usage of one node type.
func (u Usage) For(t NodeType) int64 {
	return Limits{u.Masters, u.VolumeServers, u.Filers}.For(t)
}

// LedgerEntry is one registered node, online or within its grace period.
type LedgerEntry struct {
	Address  string   `json:"address"`
	Type     NodeType `json:"node_type"`
	LastSeen int64    `json:"last_seen_unix"`
	Online   bool     `json:"online"`
}

// LedgerVersion orders ledger snapshots across leader terms.
type LedgerVersion struct {
	Term     uint64 `json:"term"`
	Revision uint64 `json:"revision"`
}

// Less orders by term, then revision.
func (v LedgerVersion) Less(o LedgerVersion) bool {
	return v.Term < o.Term || (v.Term == o.Term && v.Revision < o.Revision)
}

type ledgerKey struct {
	t    NodeType
	addr string
}

// Ledger is the member ledger: every registered node counts against its
// quota while online and for LedgerGraceSeconds after disconnecting, so a
// node that reconnects within the grace period never loses its slot.
// Incremental total & online counters make Usage() and metrics O(1), and a
// cached sorted slice avoids repeated O(N log N) sorting between mutations.
type Ledger struct {
	entries     map[ledgerKey]*LedgerEntry
	usage       Usage
	online      Usage
	cached      []LedgerEntry
	cachedValid bool
}

// NewLedger returns a ledger holding entries.
func NewLedger(entries []LedgerEntry) *Ledger {
	l := &Ledger{entries: make(map[ledgerKey]*LedgerEntry, len(entries))}
	for i := range entries {
		e := entries[i]
		key := ledgerKey{e.Type, e.Address}
		if prev, exists := l.entries[key]; exists {
			if prev.Online {
				l.online.add(prev.Type, -1)
			}
			l.usage.add(prev.Type, -1)
		}
		l.entries[key] = &e
		l.usage.add(e.Type, 1)
		if e.Online {
			l.online.add(e.Type, 1)
		}
	}
	return l
}

// Admit registers a node. An address already in the ledger always comes
// back online; a new address needs a free slot under limits.
func (l *Ledger) Admit(t NodeType, addr string, now int64, limits Limits) error {
	key := ledgerKey{t, addr}
	if e, ok := l.entries[key]; ok {
		if !e.Online {
			l.online.add(t, 1)
		}
		e.Online, e.LastSeen = true, now
		l.cachedValid = false
		return nil
	}
	used, limit := l.usage.For(t), limits.For(t)
	if used >= limit {
		return errorf(CodeNodeLimitExceeded, "%s %d/%d", t, used, limit)
	}
	l.entries[key] = &LedgerEntry{Address: addr, Type: t, LastSeen: now, Online: true}
	l.usage.add(t, 1)
	l.online.add(t, 1)
	l.cachedValid = false
	return nil
}

// Disconnect starts the grace period of an online node and reports
// whether it did. An offline node keeps its deadline.
func (l *Ledger) Disconnect(t NodeType, addr string, now int64) bool {
	if e, ok := l.entries[ledgerKey{t, addr}]; ok && e.Online {
		e.Online, e.LastSeen = false, now
		l.online.add(t, -1)
		l.cachedValid = false
		return true
	}
	return false
}

// ExpireGrace drops offline entries whose grace period has ended and
// reports how many were dropped.
func (l *Ledger) ExpireGrace(now int64) int {
	removed := 0
	for k, e := range l.entries {
		if !e.Online && now-e.LastSeen >= LedgerGraceSeconds {
			delete(l.entries, k)
			l.usage.add(e.Type, -1)
			removed++
		}
	}
	if removed > 0 {
		l.cachedValid = false
	}
	return removed
}

// Release drops an offline entry before its grace period ends. Online
// nodes are never removed.
func (l *Ledger) Release(t NodeType, addr string) error {
	key := ledgerKey{t, addr}
	e, ok := l.entries[key]
	if !ok {
		return errorf(CodeNodeNotFound, "%s %s is not in the ledger", t, addr)
	}
	if e.Online {
		return errorf(CodeNodeOnline, "%s %s is online", t, addr)
	}
	delete(l.entries, key)
	l.usage.add(e.Type, -1)
	l.cachedValid = false
	return nil
}

// TakeOver prepares a ledger recovered by a new leader: nodes the old
// leader saw online get a full grace period from now, since their state is
// unknown; offline nodes keep their original deadline.
func (l *Ledger) TakeOver(now int64) {
	for _, e := range l.entries {
		if e.Online {
			e.Online, e.LastSeen = false, now
		}
	}
	l.online = Usage{}
	l.cachedValid = false
}

// markOnline puts a node that is connected right now back online,
// whether or not it fits the quota: it is already registered.
func (l *Ledger) markOnline(t NodeType, addr string, now int64) {
	key := ledgerKey{t, addr}
	if e, ok := l.entries[key]; ok {
		if !e.Online {
			l.online.add(t, 1)
		}
		e.Online, e.LastSeen = true, now
		l.cachedValid = false
		return
	}
	l.entries[key] = &LedgerEntry{Address: addr, Type: t, LastSeen: now, Online: true}
	l.usage.add(t, 1)
	l.online.add(t, 1)
	l.cachedValid = false
}

// Usage returns total entries (online + grace) per node type in O(1).
func (l *Ledger) Usage() Usage { return l.usage }

// UsageAt returns the usage of entries that are either online or still within
// their grace period at now, without mutating the ledger.
func (l *Ledger) UsageAt(now int64) Usage {
	var u Usage
	for _, e := range l.entries {
		if e.Online || now-e.LastSeen < LedgerGraceSeconds {
			u.add(e.Type, 1)
		}
	}
	return u
}

// OnlineUsage returns online entries per node type in O(1).
func (l *Ledger) OnlineUsage() Usage { return l.online }

// Entries returns a copy of all entries sorted by type and address.
func (l *Ledger) Entries() []LedgerEntry {
	sorted := l.sortedView()
	out := make([]LedgerEntry, len(sorted))
	copy(out, sorted)
	return out
}

// sortedView returns a cached read-only sorted slice of all entries.
func (l *Ledger) sortedView() []LedgerEntry {
	if l.cachedValid {
		return l.cached
	}
	out := make([]LedgerEntry, 0, len(l.entries))
	for _, e := range l.entries {
		out = append(out, *e)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Type != out[j].Type {
			return out[i].Type < out[j].Type
		}
		return out[i].Address < out[j].Address
	})
	l.cached = out
	l.cachedValid = true
	return out
}

// equalsEntries reports whether l holds the exact same set of entries as raw
// without allocating a temporary map when raw is already sorted (the common
// case for SyncLedger from a leader).
func (l *Ledger) equalsEntries(raw []LedgerEntry) bool {
	if len(raw) == 0 && len(l.entries) == 0 {
		return true
	}
	// Fast path: raw is already sorted and unique (standard leader output).
	if len(raw) == len(l.entries) {
		sorted := true
		for i := 1; i < len(raw); i++ {
			a, b := raw[i-1], raw[i]
			if a.Type > b.Type || (a.Type == b.Type && a.Address >= b.Address) {
				sorted = false
				break
			}
		}
		if sorted {
			return sameEntries(l.sortedView(), raw)
		}
	}
	return sameEntries(l.sortedView(), NewLedger(raw).sortedView())
}
