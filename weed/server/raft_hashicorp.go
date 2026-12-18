package weed_server

// https://yusufs.medium.com/creating-distributed-kv-database-by-implementing-raft-consensus-using-golang-d0884eef2e28
// https://github.com/Jille/raft-grpc-example/blob/cd5bcab0218f008e044fbeee4facdd01b06018ad/application.go#L18

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"time"

	transport "github.com/Jille/raft-grpc-transport"
	"github.com/armon/go-metrics"
	"github.com/armon/go-metrics/prometheus"
	"github.com/hashicorp/raft"
	boltdb "github.com/hashicorp/raft-boltdb/v2"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/license"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/stats"
	"google.golang.org/grpc"
)

const (
	ldbFile            = "logs.dat"
	sdbFile            = "stable.dat"
	updatePeersTimeout = 15 * time.Minute
)

func getPeerIdx(self pb.ServerAddress, mapPeers map[string]pb.ServerAddress) int {
	peers := make([]pb.ServerAddress, 0, len(mapPeers))
	for _, peer := range mapPeers {
		peers = append(peers, peer)
	}
	sort.Slice(peers, func(i, j int) bool {
		return strings.Compare(string(peers[i]), string(peers[j])) < 0
	})
	for i, peer := range peers {
		if string(peer) == string(self) {
			return i
		}
	}
	return -1
}

func (s *RaftServer) AddPeersConfiguration() (cfg raft.Configuration) {
	for _, peer := range s.peers {
		cfg.Servers = append(cfg.Servers, raft.Server{
			Suffrage: raft.Voter,
			ID:       raft.ServerID(peer),
			Address:  raft.ServerAddress(peer.ToGrpcAddress()),
		})
	}
	return cfg
}

func (s *RaftServer) monitorLeaderLoop(updatePeers bool) {
	for {
		prevLeader, _ := s.RaftHashicorp.LeaderWithID()
		select {
		case isLeader := <-s.RaftHashicorp.LeaderCh():
			leader, _ := s.RaftHashicorp.LeaderWithID()
			if isLeader {

				if updatePeers {
					go s.updatePeers()
					updatePeers = false
				}

				s.topo.DoBarrier()

				stats.MasterLeaderChangeCounter.WithLabelValues(fmt.Sprintf("%+v", leader)).Inc()
			} else {
				s.topo.BarrierReset()
			}
			glog.V(0).Infof("is leader %+v change event: %+v => %+v", isLeader, prevLeader, leader)
			prevLeader = leader
			s.topo.LastLeaderChangeTime = time.Now()
		}
	}
}

// updatePeers aligns the raft configuration with -peers. Joins and
// removals go through the license manager, which needs the leader's
// license reconcile to finish first.
func (s *RaftServer) updatePeers() {
	ctx, cancel := context.WithTimeout(context.Background(), updatePeersTimeout)
	defer cancel()
	s.updatePeersWithContext(ctx)
}

func (s *RaftServer) updatePeersWithContext(ctx context.Context) {
	if err := s.license.WaitReconciled(ctx); err != nil {
		glog.Warningf("not updating raft peers: %v", err)
		return
	}
	cfgFuture := s.RaftHashicorp.GetConfiguration()
	if err := cfgFuture.Error(); err != nil {
		glog.Warningf("reading raft configuration: %v", err)
		return
	}
	remove := func(peer string) error {
		err := s.license.RemoveMaster(ctx, peer, func() error {
			return s.RaftHashicorp.RemoveServer(raft.ServerID(peer), 0, 0).Error()
		})
		if err != nil {
			glog.Warningf("removing raft peer %s: %v", peer, err)
		}
		return err
	}
	peerLeader := string(s.serverAddr)
	existingVoters := make(map[string]bool)
	existingNonvoters := make(map[string]bool)
	for _, server := range cfgFuture.Configuration().Servers {
		id := string(server.ID)
		if id == peerLeader {
			continue
		}
		if server.Suffrage == raft.Voter {
			existingVoters[id] = true
		} else {
			existingNonvoters[id] = true
		}
	}
	// Rolling peer replacement: add/promote new peers BEFORE removing obsolete
	// peers so unreachable replacement peers never collapse an HA quorum.
	// Order obsolete removals with nonvoters first so quota swaps prefer
	// freeing nonvoter slots before touching voting members.
	var toRemoveNonvoters, toRemoveVoters []string
	for peer := range existingNonvoters {
		if _, found := s.peers[peer]; !found {
			toRemoveNonvoters = append(toRemoveNonvoters, peer)
		}
	}
	for peer := range existingVoters {
		if _, found := s.peers[peer]; !found {
			toRemoveVoters = append(toRemoveVoters, peer)
		}
	}
	sort.Strings(toRemoveNonvoters)
	sort.Strings(toRemoveVoters)
	toRemove := append(toRemoveNonvoters, toRemoveVoters...)

	// Promote staying nonvoters FIRST (0 extra master slots needed and raises
	// stayingVoters before any quota swap or leader abdication), then join
	// brand-new peers.
	var toPromote, toJoin []pb.ServerAddress
	for _, peer := range s.peers {
		peerName := string(peer)
		if peerName == peerLeader || existingVoters[peerName] {
			continue
		}
		if existingNonvoters[peerName] {
			toPromote = append(toPromote, peer)
		} else {
			toJoin = append(toJoin, peer)
		}
	}
	sort.Slice(toPromote, func(i, j int) bool { return string(toPromote[i]) < string(toPromote[j]) })
	sort.Slice(toJoin, func(i, j int) bool { return string(toJoin[i]) < string(toJoin[j]) })
	toAdd := append(toPromote, toJoin...)

	_, leaderStays := s.peers[peerLeader]
	hadAddFailure := false
	for _, peer := range toAdd {
		peerName := string(peer)
		glog.V(0).Infof("adding new peer: %s", peerName)
		err := s.license.JoinMaster(ctx, peerName, peer.ToGrpcAddress(), true)
		var le *license.Error
		if errors.As(err, &le) && le.Code == license.CodeNodeLimitExceeded {
			// Verify the replacement peer is reachable BEFORE evicting any
			// healthy voter so unreachable peers never collapse an HA quorum.
			if probeErr := s.license.ProbeMaster(ctx, peer.ToGrpcAddress()); probeErr != nil {
				glog.Warningf("skipping unreachable replacement peer %s at master quota: %v", peerName, probeErr)
				hadAddFailure = true
				continue
			}
			// Try removing one obsolete peer (nonvoters first), skipping any
			// peer whose removal fails (e.g. PARTIAL_COMMIT when another peer
			// is down) without discarding it from toRemove.
			freed := false
			evictedVoter := false
			for i := 0; i < len(toRemove); i++ {
				obsolete := toRemove[i]
				glog.V(0).Infof("removing old peer %s to free master slot for %s", obsolete, peerName)
				if rmErr := remove(obsolete); rmErr == nil {
					if existingVoters[obsolete] {
						evictedVoter = true
					}
					delete(existingVoters, obsolete)
					delete(existingNonvoters, obsolete)
					toRemove = append(toRemove[:i], toRemove[i+1:]...)
					freed = true
					break
				}
			}
			if freed {
				err = s.license.JoinMaster(ctx, peerName, peer.ToGrpcAddress(), true)
				if err != nil {
					glog.Warningf("adding raft peer %s after freeing slot: %v", peerName, err)
					hadAddFailure = true
					// Clean up a newly-added failed nonvoter so it does not occupy
					// the freed slot, and stop swapping if a voter was already
					// evicted so flapping replacements cannot collapse quorum.
					if !existingNonvoters[peerName] {
						_ = remove(peerName)
					}
					if evictedVoter {
						break
					}
					continue
				}
			} else if len(toRemove) == 0 && !leaderStays && !hadAddFailure {
				// All remaining non-leader peers are staying and only the
				// leader itself is obsolete at max_master_nodes. Only hand off
				// if at least one staying voter exists so we never create a
				// 0-voter deadlocked cluster.
				stayingVoters := 0
				for v := range existingVoters {
					if _, ok := s.peers[v]; ok {
						stayingVoters++
					}
				}
				if stayingVoters > 0 {
					glog.V(0).Infof("removing old leader peer %s to free master slot for reachable %s", peerLeader, peerName)
					if rmErr := remove(peerLeader); rmErr == nil {
						return
					}
					hadAddFailure = true
					continue
				}
			}
		}
		if err != nil {
			glog.Warningf("adding raft peer %s: %v", peerName, err)
			hadAddFailure = true
			// If a brand-new peer was added as a Raft nonvoter before probe/sync
			// failed (e.g. below quota), remove the leaked nonvoter so it cannot
			// occupy a master slot and starve subsequent healthy peers.
			if !existingNonvoters[peerName] && !(errors.As(err, &le) && le.Code == license.CodeNodeLimitExceeded) {
				_ = remove(peerName)
			}
			continue
		}
		delete(existingNonvoters, peerName)
		existingVoters[peerName] = true
	}
	hadRemoveFailure := false
	if !hadAddFailure {
		for _, peer := range toRemove {
			glog.V(0).Infof("removing old peer: %s", peer)
			if rmErr := remove(peer); rmErr != nil {
				hadRemoveFailure = true
			}
		}
	}
	if !hadAddFailure && !hadRemoveFailure && !leaderStays {
		stayingVoters := 0
		for v := range existingVoters {
			if _, ok := s.peers[v]; ok {
				stayingVoters++
			}
		}
		if stayingVoters > 0 {
			glog.V(0).Infof("removing old leader peer: %s", peerLeader)
			_ = remove(peerLeader)
		}
	}
}

func NewHashicorpRaftServer(option *RaftServerOption) (*RaftServer, error) {
	s := &RaftServer{
		peers:      option.Peers,
		serverAddr: option.ServerAddr,
		dataDir:    option.DataDir,
		topo:       option.Topo,
		license:    option.License,
	}

	c := raft.DefaultConfig()
	c.LocalID = raft.ServerID(s.serverAddr) // TODO maybee the IP:port address will change
	c.HeartbeatTimeout = time.Duration(float64(option.HeartbeatInterval) * (rand.Float64()*0.25 + 1))
	c.ElectionTimeout = option.ElectionTimeout
	if c.LeaderLeaseTimeout > c.HeartbeatTimeout {
		c.LeaderLeaseTimeout = c.HeartbeatTimeout
	}
	if glog.V(4) {
		c.LogLevel = "Debug"
	} else if glog.V(2) {
		c.LogLevel = "Info"
	} else if glog.V(1) {
		c.LogLevel = "Warn"
	} else if glog.V(0) {
		c.LogLevel = "Error"
	}

	if err := raft.ValidateConfig(c); err != nil {
		return nil, fmt.Errorf(`raft.ValidateConfig: %v`, err)
	}

	if option.RaftBootstrap {
		// Check before the raft data is wiped.
		if err := s.license.CheckBootstrap(len(s.peers)); err != nil {
			return nil, err
		}
		os.RemoveAll(path.Join(s.dataDir, ldbFile))
		os.RemoveAll(path.Join(s.dataDir, sdbFile))
		os.RemoveAll(path.Join(s.dataDir, "snapshots"))
	}
	if err := os.MkdirAll(path.Join(s.dataDir, "snapshots"), os.ModePerm); err != nil {
		return nil, err
	}
	baseDir := s.dataDir

	ldb, err := boltdb.NewBoltStore(filepath.Join(baseDir, ldbFile))
	if err != nil {
		return nil, fmt.Errorf(`boltdb.NewBoltStore(%q): %v`, filepath.Join(baseDir, "logs.dat"), err)
	}

	sdb, err := boltdb.NewBoltStore(filepath.Join(baseDir, sdbFile))
	if err != nil {
		return nil, fmt.Errorf(`boltdb.NewBoltStore(%q): %v`, filepath.Join(baseDir, "stable.dat"), err)
	}

	fss, err := raft.NewFileSnapshotStore(baseDir, 3, os.Stderr)
	if err != nil {
		return nil, fmt.Errorf(`raft.NewFileSnapshotStore(%q, ...): %v`, baseDir, err)
	}

	s.TransportManager = transport.New(raft.ServerAddress(s.serverAddr), []grpc.DialOption{option.GrpcDialOption})

	stateMachine := StateMachine{topo: option.Topo}
	s.RaftHashicorp, err = raft.NewRaft(c, &stateMachine, ldb, sdb, fss, s.TransportManager.Transport())
	if err != nil {
		return nil, fmt.Errorf("raft.NewRaft: %v", err)
	}

	updatePeers := false
	if option.RaftBootstrap || len(s.RaftHashicorp.GetConfiguration().Configuration().Servers) == 0 {
		// A new configuration needs the license check; members with an
		// existing configuration restart without it (contract 5.1).
		if err := s.license.CheckBootstrap(len(s.peers)); err != nil {
			return nil, err
		}
		cfg := s.AddPeersConfiguration()
		// Need to get lock, in case all servers do this at the same time.
		peerIdx := getPeerIdx(s.serverAddr, s.peers)
		timeSleep := time.Duration(float64(c.LeaderLeaseTimeout) * (rand.Float64()*0.25 + 1) * float64(peerIdx))
		glog.V(0).Infof("Bootstrapping idx: %d sleep: %v new cluster: %+v", peerIdx, timeSleep, cfg)
		time.Sleep(timeSleep)
		f := s.RaftHashicorp.BootstrapCluster(cfg)
		if err := f.Error(); err != nil {
			return nil, fmt.Errorf("raft.Raft.BootstrapCluster: %v", err)
		}
	} else {
		updatePeers = true
	}

	go s.monitorLeaderLoop(updatePeers)

	ticker := time.NewTicker(c.HeartbeatTimeout * 10)
	if glog.V(4) {
		go func() {
			for {
				select {
				case <-ticker.C:
					cfuture := s.RaftHashicorp.GetConfiguration()
					if err = cfuture.Error(); err != nil {
						glog.Fatalf("error getting config: %s", err)
					}
					configuration := cfuture.Configuration()
					glog.V(4).Infof("Showing peers known by %s:\n%+v", s.RaftHashicorp.String(), configuration.Servers)
				}
			}
		}()
	}

	// Configure a prometheus sink as the raft metrics sink
	if sink, err := prometheus.NewPrometheusSinkFrom(prometheus.PrometheusOpts{
		Registerer: stats.Gather,
	}); err != nil {
		return nil, fmt.Errorf("NewPrometheusSink: %v", err)
	} else {
		metricsConf := metrics.DefaultConfig(stats.Namespace)
		metricsConf.EnableRuntimeMetrics = false
		if _, err = metrics.NewGlobal(metricsConf, sink); err != nil {
			return nil, fmt.Errorf("metrics.NewGlobal: %v", err)
		}
	}

	return s, nil
}
