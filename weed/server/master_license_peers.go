package weed_server

import (
	"context"
	"fmt"
	"net"
	"net/netip"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
)

const (
	// licensePeerResolveTTL is how long resolved master host names are
	// reused, and how long a failed lookup is not repeated.
	licensePeerResolveTTL = 10 * time.Second
	// licensePeerResolveTimeout bounds one host name lookup. Multiple slow
	// names resolve concurrently after licensePeerResolveHedge so total
	// worst-case delay stays under peerRPCTimeout (3s).
	licensePeerResolveTimeout = time.Second
	// licensePeerResolveHedge is how long allows() waits on the first uncached
	// host name before fanning out remaining uncached names in parallel.
	licensePeerResolveHedge = 50 * time.Millisecond
	// licensePeerDenyLogInterval rate-limits the refusal log.
	licensePeerDenyLogInterval = time.Minute
)

// licensePeerGuard admits the RPCs that only masters send each other:
// GetLicense with include_state, GetLedger, SyncLicense and SyncLedger. The
// license state they carry includes internal_read_key, so the caller must
// connect from the address of a raft member, a -peers master, or an address
// in master.license.peer_ips (plan 1.3). It does not depend on gRPC TLS.
type licensePeerGuard struct {
	static     []string       // hosts of this master and its -peers (used before Raft membership is ready)
	extra      []netip.Prefix // master.license.peer_ips (unzoned IPs and CIDRs)
	extraAddrs []netip.Addr   // master.license.peer_ips (zoned IPv6 link-local literals)

	mu          sync.Mutex
	resolved    map[string]resolvedHost
	inflight    map[string]*resolveCall
	lastDenyLog time.Time
	deniedSince int
}

type resolvedHost struct {
	ips []netip.Addr
	at  time.Time
}

type resolveCall struct {
	done chan struct{}
	ips  []netip.Addr
}

func newLicensePeerGuard(self pb.ServerAddress, peers map[string]pb.ServerAddress, extra string) *licensePeerGuard {
	g := &licensePeerGuard{
		resolved: make(map[string]resolvedHost),
		inflight: make(map[string]*resolveCall),
	}
	addStatic := func(raw string) {
		h := licensePeerHost(raw)
		if h != "" {
			g.static = append(g.static, h)
		}
	}
	addStatic(string(self))
	for _, p := range peers {
		addStatic(string(p))
	}
	for _, s := range strings.Split(extra, ",") {
		s = strings.TrimSpace(s)
		if s == "" {
			continue
		}
		if addr, err := netip.ParseAddr(s); err == nil {
			addr = addr.Unmap()
			if addr.Zone() != "" {
				g.extraAddrs = append(g.extraAddrs, addr)
			} else {
				g.extra = append(g.extra, netip.PrefixFrom(addr, addr.BitLen()))
			}
			continue
		}
		pfx, err := netip.ParsePrefix(s)
		if err != nil {
			glog.Fatalf("license: master.license.peer_ips: %q is not an IP or CIDR", s)
		}
		if pfx.Addr().Is4In6() && pfx.Bits() >= 96 {
			pfx = netip.PrefixFrom(pfx.Addr().Unmap(), pfx.Bits()-96)
		}
		g.extra = append(g.extra, pfx.Masked())
	}
	return g
}

// licensePeerLookupIP resolves a master host name; tests replace it.
var licensePeerLookupIP = func(ctx context.Context, host string) ([]net.IP, error) {
	return net.DefaultResolver.LookupIP(ctx, "ip", host)
}

// licensePeerHost returns the host of a master address or raft server id,
// which may carry a gRPC port as host:port.grpcPort or bracketed IPv6.
func licensePeerHost(addr string) string {
	host, _, err := net.SplitHostPort(addr)
	if err == nil {
		return host
	}
	return strings.TrimPrefix(strings.TrimSuffix(addr, "]"), "[")
}

// checkLicensePeer returns PermissionDenied unless the caller is a master
// of this cluster. Once Raft membership is available, only active Raft
// voters/nonvoters (plus explicit master.license.peer_ips) are accepted so
// a removed master loses access immediately.
func (ms *MasterServer) checkLicensePeer(ctx context.Context) error {
	caller, hasCaller := licenseCallerAddr(ctx)
	var hosts []string
	if m, err := (masterRaft{ms}).Membership(); err == nil && (len(m.Voters) > 0 || len(m.Nonvoters) > 0) {
		for _, id := range m.Voters {
			hosts = append(hosts, licensePeerHost(m.Addr(id)))
		}
		for _, id := range m.Nonvoters {
			hosts = append(hosts, licensePeerHost(m.Addr(id)))
		}
	} else {
		hosts = append(hosts, ms.licensePeers.static...)
	}
	if hasCaller && ms.licensePeers.allowsAddr(ctx, caller, hosts) {
		return nil
	}
	callerStr := "<nil>"
	if hasCaller {
		callerStr = caller.String()
	}
	ms.licensePeers.logDenied(callerStr, hosts)
	return status.Errorf(codes.PermissionDenied, "license: caller %s is not a master of this cluster", callerStr)
}

func licenseCallerAddr(ctx context.Context) (netip.Addr, bool) {
	pr, ok := peer.FromContext(ctx)
	if !ok || pr.Addr == nil {
		return netip.Addr{}, false
	}
	if a, ok := pr.Addr.(*net.TCPAddr); ok {
		addr, ok := netip.AddrFromSlice(a.IP)
		if !ok {
			return netip.Addr{}, false
		}
		if a.Zone != "" {
			addr = addr.WithZone(a.Zone)
		}
		return addr.Unmap(), true
	}
	host, _, err := net.SplitHostPort(pr.Addr.String())
	if err != nil {
		return netip.Addr{}, false
	}
	addr, err := netip.ParseAddr(host)
	if err != nil {
		return netip.Addr{}, false
	}
	return addr.Unmap(), true
}

func licenseCallerIP(ctx context.Context) net.IP {
	addr, ok := licenseCallerAddr(ctx)
	if !ok {
		return nil
	}
	return addr.AsSlice()
}

// allows reports whether ip is in master.license.peer_ips or is an address
// of one of hosts. IP literals are compared first with zero allocations; names
// are resolved only when no literal matches, each once (hosts lists -peers and
// raft members, which usually name the same masters).
func (g *licensePeerGuard) allows(ctx context.Context, ip net.IP, hosts []string) bool {
	caller, ok := netip.AddrFromSlice(ip)
	if !ok {
		return false
	}
	return g.allowsAddr(ctx, caller, hosts)
}

func (g *licensePeerGuard) allowsAddr(ctx context.Context, caller netip.Addr, hosts []string) bool {
	if !caller.IsValid() {
		return false
	}
	caller = caller.Unmap()
	for _, a := range g.extraAddrs {
		if a == caller {
			return true
		}
	}
	callerNoZone := caller.WithZone("")
	for _, n := range g.extra {
		if n.Contains(callerNoZone) {
			return true
		}
	}
	hasNames := false
	for _, h := range hosts {
		if h == "" {
			continue
		}
		if hip, err := netip.ParseAddr(h); err == nil {
			if hip.Unmap() == caller {
				return true
			}
		} else {
			hasNames = true
		}
	}
	if !hasNames || ctx.Err() != nil {
		return false
	}
	seen := make(map[string]struct{}, len(hosts))
	var names []string
	for _, h := range hosts {
		if h == "" {
			continue
		}
		if _, dup := seen[h]; dup {
			continue
		}
		seen[h] = struct{}{}
		if _, err := netip.ParseAddr(h); err == nil {
			continue
		}
		names = append(names, h)
	}
	// Check fresh cached entries first under a single lock so warm DNS hits
	// never spawn goroutines or issue unnecessary lookups.
	var uncached []string
	now := time.Now()
	g.mu.Lock()
	for _, h := range names {
		if r, ok := g.resolved[h]; ok && now.Sub(r.at) < licensePeerResolveTTL {
			if addrInSlice(r.ips, caller) {
				g.mu.Unlock()
				return true
			}
			continue
		}
		uncached = append(uncached, h)
	}
	g.mu.Unlock()
	if len(uncached) == 0 {
		return false
	}
	return g.allowsUncached(ctx, caller, uncached)
}

func addrInSlice(addrs []netip.Addr, target netip.Addr) bool {
	for _, a := range addrs {
		if a == target {
			return true
		}
	}
	return false
}

// allowsUncached resolves multiple uncached host names using hedged parallel
// lookups: the first host starts immediately so a fast match avoids redundant
// DNS queries; if it does not match within licensePeerResolveHedge (or fails
// fast), the remaining hosts resolve concurrently so slow/dead names stay
// bounded by ~1x licensePeerResolveTimeout instead of N*timeout.
func (g *licensePeerGuard) allowsUncached(ctx context.Context, caller netip.Addr, uncached []string) bool {
	resCh := make(chan bool, len(uncached))
	launch := func(host string) {
		go func() {
			resCh <- addrInSlice(g.resolve(host), caller)
		}()
	}
	launch(uncached[0])
	remaining := 1
	launchedRest := false
	launchRest := func() {
		if launchedRest {
			return
		}
		launchedRest = true
		for _, h := range uncached[1:] {
			remaining++
			launch(h)
		}
	}
	hedge := time.NewTimer(licensePeerResolveHedge)
	defer hedge.Stop()
	for remaining > 0 {
		if !launchedRest {
			select {
			case matched := <-resCh:
				remaining--
				if matched {
					return true
				}
				launchRest()
			case <-hedge.C:
				launchRest()
			case <-ctx.Done():
				return false
			}
		} else {
			select {
			case matched := <-resCh:
				remaining--
				if matched {
					return true
				}
			case <-ctx.Done():
				return false
			}
		}
	}
	return false
}

// resolve looks up a master host name, reusing a recent result and coalescing
// concurrent in-flight lookups (singleflight) for the same host. The lookup
// uses an independent bounded context rather than the caller's RPC context so
// an unauthorized client cancelling its RPC cannot poison the negative cache.
func (g *licensePeerGuard) resolve(host string) []netip.Addr {
	g.mu.Lock()
	if r, ok := g.resolved[host]; ok && time.Since(r.at) < licensePeerResolveTTL {
		g.mu.Unlock()
		return r.ips
	}
	if call, ok := g.inflight[host]; ok {
		g.mu.Unlock()
		<-call.done
		return call.ips
	}
	prev := g.resolved[host].ips
	call := &resolveCall{done: make(chan struct{})}
	if g.inflight == nil {
		g.inflight = make(map[string]*resolveCall)
	}
	g.inflight[host] = call
	g.mu.Unlock()

	lookupCtx, cancel := context.WithTimeout(context.Background(), licensePeerResolveTimeout)
	defer cancel()
	rawIPs, err := licensePeerLookupIP(lookupCtx, host)
	var addrs []netip.Addr
	if err != nil {
		glog.V(1).Infof("license: resolve master %s: %v; keeping %v for %v", host, err, prev, licensePeerResolveTTL)
		addrs = prev
	} else {
		addrs = make([]netip.Addr, 0, len(rawIPs))
		for _, rip := range rawIPs {
			if a, ok := netip.AddrFromSlice(rip); ok {
				addrs = append(addrs, a.Unmap())
			}
		}
	}

	g.mu.Lock()
	if g.resolved == nil {
		g.resolved = make(map[string]resolvedHost)
	}
	g.resolved[host] = resolvedHost{ips: addrs, at: time.Now()}
	delete(g.inflight, host)
	call.ips = addrs
	close(call.done)
	g.mu.Unlock()
	return addrs
}

func (g *licensePeerGuard) logDenied(caller string, hosts []string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if time.Since(g.lastDenyLog) < licensePeerDenyLogInterval {
		g.deniedSince++
		return
	}
	seen := make(map[string]bool)
	var masters []string
	for _, h := range hosts {
		if !seen[h] {
			seen[h] = true
			masters = append(masters, h)
		}
	}
	more := ""
	if g.deniedSince > 0 {
		more = fmt.Sprintf(" (%d more refused in the last minute)", g.deniedSince)
	}
	glog.Warningf("license: refused a master-to-master license RPC from %s%s; master hosts: %s; add the address to master.license.peer_ips if a master connects from it (NAT, another interface)",
		caller, more, strings.Join(masters, ","))
	g.lastDenyLog = time.Now()
	g.deniedSince = 0
}
