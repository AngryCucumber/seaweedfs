package license

import (
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"strconv"
	"sync/atomic"
)

const (
	// InternalReadHeader carries the internal read token on filer
	// maintenance reads from volume servers.
	InternalReadHeader = "X-MassDB-Internal-Read"
	// InternalReadMetadataKey carries the same token on volume-to-volume
	// and filer-to-filer gRPC calls.
	InternalReadMetadataKey = "x-massdb-internal-read"
	// ReasonHeader tells clients, and the S3 gateway, why a read was denied.
	ReasonHeader = "X-MassDB-License-Reason"
	// ContentHiddenHeader marks metadata responses whose inline content was hidden.
	ContentHiddenHeader = "X-MassDB-Content-Hidden"
	// InternalKeySize is the size of internal_read_key.
	InternalKeySize = 32
	// encodedInternalKeySize is the canonical padded base64 length of a 32-byte key.
	encodedInternalKeySize = 44
)

// Snapshot is an immutable read decision. A guard swaps whole snapshots,
// so readers never lock.
type Snapshot struct {
	allowRead bool
	// reason is a deny reason that does not depend on time; empty when the
	// effective certificate decides.
	reason    Reason
	notBefore int64
	expiresAt int64
	clusterID string
	cert      *Certificate
	bodies    map[Reason][]byte
}

func newSnapshot(reason Reason, cert *Certificate, clusterID string) *Snapshot {
	s := &Snapshot{reason: reason, cert: cert, clusterID: clusterID}
	if cert != nil {
		s.notBefore, s.expiresAt = cert.Claims.NotBefore, cert.Claims.ExpiresAt
	}
	reasons := []Reason{reason}
	if reason == "" && cert != nil {
		s.allowRead = cert.Claims.HasFeature(FeatureDataRead)
		reasons = []Reason{ReasonNotYetValid, ReasonExpired, ReasonFeatureMissing}
	}
	s.bodies = make(map[Reason][]byte, len(reasons))
	for _, r := range reasons {
		s.bodies[r] = denyBody(r, s.expiresAt, clusterID)
	}
	return s
}

func denyBody(reason Reason, expiresAt int64, clusterID string) []byte {
	body, _ := json.Marshal(struct {
		Error     string `json:"error"`
		Reason    Reason `json:"reason"`
		ExpiresAt int64  `json:"expires_at"`
		ClusterID string `json:"cluster_id"`
	}{"license_denied", reason, expiresAt, clusterID})
	return body
}

// Reason returns why a read at now is denied. Call it only after AllowRead
// returned false. A certificate carrying DATA_READ never falls through to
// FEATURE_MISSING even if the clock ticked across notBefore concurrently.
func (s *Snapshot) Reason(now int64) Reason {
	switch {
	case s.reason != "":
		return s.reason
	case now < s.notBefore:
		return ReasonNotYetValid
	case now >= s.expiresAt:
		return ReasonExpired
	case !s.allowRead:
		return ReasonFeatureMissing
	default:
		return ReasonNotYetValid
	}
}

// Certificate returns the certificate in effect when the snapshot was built.
func (s *Snapshot) Certificate() *Certificate { return s.cert }

// guardState bundles Snapshot, clock, and precomputed allow flag so readers
// observe a single atomic consistent view (eliminating clock/snapshot tearing
// across seamless Prev -> Newest boundaries).
type guardState struct {
	snap  *Snapshot
	now   int64
	allow bool
}

// internalKeyBundle holds both the raw key and its canonical 44-byte base64
// representation for zero-decode, zero-allocation constant-time validation.
type internalKeyBundle struct {
	raw     [InternalKeySize]byte
	encoded [encodedInternalKeySize]byte
}

// Guard answers whether reads are allowed. AllowRead is lock-free,
// single-atomic-load, and allocation-free; everything else runs only on the
// deny path.
type Guard struct {
	state atomic.Pointer[guardState]
	key   atomic.Pointer[internalKeyBundle]
}

func newGuard() *Guard {
	g := &Guard{}
	g.setState(newSnapshot(ReasonNotReady, nil, ""), 0)
	return g
}

func (g *Guard) setState(s *Snapshot, now int64) {
	allow := s.allowRead && now >= s.notBefore && now < s.expiresAt
	g.state.Store(&guardState{snap: s, now: now, allow: allow})
}

func (g *Guard) snapshot() *Snapshot {
	return g.state.Load().snap
}

// AllowRead reports whether a data read is allowed now. On false it also
// returns the snapshot to build the denial from.
func (g *Guard) AllowRead() (bool, *Snapshot) {
	st := g.state.Load()
	if st.allow {
		return true, nil
	}
	return false, st.snap
}

// Now returns the guard's clock in Unix seconds.
func (g *Guard) Now() int64 {
	return g.state.Load().now
}

// InternalTokenValid checks an internal read token from a request header or
// gRPC metadata. It never accepts while the node is NOT_READY, NODE_REJECTED,
// or has no key. Compares directly against the pre-encoded canonical base64
// bytes with zero decoding and zero heap allocations.
func (g *Guard) InternalTokenValid(token string) bool {
	kb := g.key.Load()
	if kb == nil || len(token) != encodedInternalKeySize {
		return false
	}
	reason := g.state.Load().snap.reason
	if reason == ReasonNotReady || reason == ReasonNodeRejected {
		return false
	}
	var diff byte
	for i := 0; i < encodedInternalKeySize; i++ {
		diff |= token[i] ^ kb.encoded[i]
	}
	return subtle.ConstantTimeByteEq(diff, 0) == 1
}

// WriteDenied writes the 403 license denial for snapshot s.
func (g *Guard) WriteDenied(w http.ResponseWriter, s *Snapshot) {
	reason := s.Reason(g.Now())
	body := s.bodies[reason]
	if body == nil {
		body = denyBody(reason, s.expiresAt, s.clusterID)
	}
	h := w.Header()
	h.Set("Content-Type", "application/json")
	h.Set("Content-Length", strconv.Itoa(len(body)))
	h.Set(ReasonHeader, string(reason))
	w.WriteHeader(http.StatusForbidden)
	_, _ = w.Write(body)
}

// WriteDeniedStatus writes a 403 with only the reason header, for entry
// points that run before the server's own authentication: the filer's
// chunk proxy (F2) sits before its JWT check, so an unauthenticated caller
// learns the reason but not cluster_id or expires_at.
func (g *Guard) WriteDeniedStatus(w http.ResponseWriter, s *Snapshot) {
	w.Header().Set(ReasonHeader, string(s.Reason(g.Now())))
	w.WriteHeader(http.StatusForbidden)
}

func (g *Guard) setKey(key []byte) {
	if len(key) != InternalKeySize {
		g.key.Store(nil)
		return
	}
	kb := &internalKeyBundle{}
	copy(kb.raw[:], key)
	base64.StdEncoding.Encode(kb.encoded[:], kb.raw[:])
	g.key.Store(kb)
}

// EncodeInternalToken encodes internal_read_key for InternalReadHeader and
// InternalReadMetadataKey.
func EncodeInternalToken(key []byte) string {
	return base64.StdEncoding.EncodeToString(key)
}
