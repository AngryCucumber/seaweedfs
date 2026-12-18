package weed_server

import (
	"context"
	"net"
	"net/http"
	"net/netip"
	"strings"
	"sync"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"

	"google.golang.org/grpc"

	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/util"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/license"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/storage"
)

type VolumeServer struct {
	volume_server_pb.UnimplementedVolumeServerServer
	inFlightUploadDataSize        int64
	inFlightDownloadDataSize      int64
	concurrentUploadLimit         int64
	concurrentDownloadLimit       int64
	inFlightUploadDataLimitCond   *sync.Cond
	inFlightDownloadDataLimitCond *sync.Cond
	inflightUploadDataTimeout     time.Duration
	hasSlowRead                   bool
	readBufferSizeMB              int

	SeedMasterNodes []pb.ServerAddress
	whiteList       []string
	currentMaster   pb.ServerAddress
	pulseSeconds    int
	dataCenter      string
	rack            string
	store           *storage.Store
	guard           *security.Guard
	grpcDialOption  grpc.DialOption

	needleMapKind           storage.NeedleMapKind
	ldbTimout               int64
	FixJpgOrientation       bool
	ReadMode                string
	compactionBytePerSecond int64
	metricsAddress          string
	metricsIntervalSec      int
	fileSizeLimitBytes      int64
	isHeartbeating          bool
	stopChan                chan bool
	license                 *license.Node
	licenseStop             chan struct{}
	licenseStopOnce         sync.Once
	knownVolMu              sync.Mutex
	knownVolServers         map[string]struct{}
	knownVolDenied          map[string]time.Time
	knownVolRefreshedAt     time.Time
	knownVolNextSeq         uint64
	knownVolAppliedSeq      uint64
}

func NewVolumeServer(adminMux, publicMux *http.ServeMux, ip string,
	port int, grpcPort int, publicUrl string,
	folders []string, maxCounts []int32, minFreeSpaces []util.MinFreeSpace, diskTypes []types.DiskType,
	idxFolder string,
	needleMapKind storage.NeedleMapKind,
	masterNodes []pb.ServerAddress, pulseSeconds int,
	dataCenter string, rack string,
	whiteList []string,
	fixJpgOrientation bool,
	readMode string,
	compactionMBPerSecond int,
	fileSizeLimitMB int,
	concurrentUploadLimit int64,
	concurrentDownloadLimit int64,
	inflightUploadDataTimeout time.Duration,
	hasSlowRead bool,
	readBufferSizeMB int,
	ldbTimeout int64,
) *VolumeServer {

	v := util.GetViper()
	signingKey := v.GetString("jwt.signing.key")
	v.SetDefault("jwt.signing.expires_after_seconds", 10)
	expiresAfterSec := v.GetInt("jwt.signing.expires_after_seconds")
	enableUiAccess := v.GetBool("access.ui")

	readSigningKey := v.GetString("jwt.signing.read.key")
	v.SetDefault("jwt.signing.read.expires_after_seconds", 60)
	readExpiresAfterSec := v.GetInt("jwt.signing.read.expires_after_seconds")

	vs := &VolumeServer{
		pulseSeconds:                  pulseSeconds,
		dataCenter:                    dataCenter,
		rack:                          rack,
		needleMapKind:                 needleMapKind,
		FixJpgOrientation:             fixJpgOrientation,
		ReadMode:                      readMode,
		grpcDialOption:                security.LoadClientTLS(util.GetViper(), "grpc.volume"),
		compactionBytePerSecond:       int64(compactionMBPerSecond) * 1024 * 1024,
		fileSizeLimitBytes:            int64(fileSizeLimitMB) * 1024 * 1024,
		isHeartbeating:                true,
		stopChan:                      make(chan bool),
		licenseStop:                   make(chan struct{}),
		inFlightUploadDataLimitCond:   sync.NewCond(new(sync.Mutex)),
		inFlightDownloadDataLimitCond: sync.NewCond(new(sync.Mutex)),
		concurrentUploadLimit:         concurrentUploadLimit,
		concurrentDownloadLimit:       concurrentDownloadLimit,
		inflightUploadDataTimeout:     inflightUploadDataTimeout,
		hasSlowRead:                   hasSlowRead,
		readBufferSizeMB:              readBufferSizeMB,
		ldbTimout:                     ldbTimeout,
		whiteList:                     whiteList,
	}

	whiteList = append(whiteList, util.StringSplit(v.GetString("guard.white_list"), ",")...)
	vs.SeedMasterNodes = masterNodes

	licenseCacheDir := ""
	if len(folders) > 0 {
		licenseCacheDir = util.ResolvePath(folders[0])
	}
	vs.license = newLicenseNode(licenseCacheDir, vs.licenseStop)

	vs.checkWithMaster()

	vs.store = storage.NewStore(vs.grpcDialOption, ip, port, grpcPort, publicUrl, folders, maxCounts, minFreeSpaces, idxFolder, vs.needleMapKind, diskTypes, ldbTimeout)
	vs.store.InternalReadContext = func(ctx context.Context) context.Context {
		return licenseOutgoingContext(vs.license, ctx)
	}
	vs.guard = security.NewGuard(whiteList, signingKey, expiresAfterSec, readSigningKey, readExpiresAfterSec)

	handleStaticResources(adminMux)
	adminMux.HandleFunc("/status", vs.statusHandler)
	adminMux.HandleFunc("/healthz", vs.healthzHandler)
	if signingKey == "" || enableUiAccess {
		// only expose the volume server details for safe environments
		adminMux.HandleFunc("/ui/index.html", vs.uiStatusHandler)
		/*
			adminMux.HandleFunc("/stats/counter", vs.guard.WhiteList(statsCounterHandler))
			adminMux.HandleFunc("/stats/memory", vs.guard.WhiteList(statsMemoryHandler))
			adminMux.HandleFunc("/stats/disk", vs.guard.WhiteList(vs.statsDiskHandler))
		*/
	}
	adminMux.HandleFunc("/", vs.privateStoreHandler)
	if publicMux != adminMux {
		// separated admin and public port
		handleStaticResources(publicMux)
		publicMux.HandleFunc("/", vs.publicReadOnlyHandler)
	}

	go vs.heartbeat()
	go stats.LoopPushingMetric("volumeServer", util.JoinHostPort(ip, port), vs.metricsAddress, vs.metricsIntervalSec)

	return vs
}

func (vs *VolumeServer) SetStopping() {
	glog.V(0).Infoln("Stopping volume server...")
	vs.store.SetStopping()
}

func (vs *VolumeServer) LoadNewVolumes() {
	glog.V(0).Infoln(" Loading new volume ids ...")
	vs.store.LoadNewVolumes()
}

func (vs *VolumeServer) Shutdown() {
	glog.V(0).Infoln("Shutting down volume server...")
	vs.licenseStopOnce.Do(func() {
		if vs.licenseStop != nil {
			close(vs.licenseStop)
		}
	})
	vs.store.Close()
	glog.V(0).Infoln("Shut down successfully!")
}

func canonicalVolumePeerAddr(addr string) (string, error) {
	gaddr, err := safeMasterGrpcAddress(addr)
	if err != nil {
		return "", err
	}
	host, port, err := net.SplitHostPort(gaddr)
	if err != nil {
		return "", err
	}
	if ip, ipErr := netip.ParseAddr(host); ipErr == nil {
		host = ip.Unmap().String()
	} else {
		host = strings.ToLower(host)
	}
	return net.JoinHostPort(host, port), nil
}

// isClusterVolumeServer verifies that addr matches a volume server currently
// registered in the cluster topology on the master. Internal read tokens are
// only attached to VolumeCopy / VolumeEcShardsCopy / VolumeTailReceiver calls
// targeting verified cluster members, preventing SSRF exfiltration of
// internal_read_key to caller-supplied addresses.
func (vs *VolumeServer) isClusterVolumeServer(ctx context.Context, addr pb.ServerAddress) bool {
	target, err := canonicalVolumePeerAddr(string(addr))
	if err != nil {
		return false
	}
	const (
		cacheTTL         = 5 * time.Second
		negCacheTTL      = time.Second
		maxNegCacheSize  = 64
		masterRPCTimeout = 3 * time.Second
	)
	now := time.Now()
	vs.knownVolMu.Lock()
	for k, ts := range vs.knownVolDenied {
		if now.Sub(ts) >= negCacheTTL {
			delete(vs.knownVolDenied, k)
		}
	}
	if vs.knownVolServers != nil && now.Sub(vs.knownVolRefreshedAt) < cacheTTL {
		if _, ok := vs.knownVolServers[target]; ok {
			vs.knownVolMu.Unlock()
			return true
		}
		if _, ok := vs.knownVolDenied[target]; ok {
			vs.knownVolMu.Unlock()
			return false
		}
		// Bound refresh frequency only if many distinct unknown targets are
		// probed within negCacheTTL; a single newly joined volume server
		// triggers an immediate topology refresh instead of a 1s blackout.
		if len(vs.knownVolDenied) >= maxNegCacheSize && now.Sub(vs.knownVolRefreshedAt) < negCacheTTL {
			vs.knownVolMu.Unlock()
			return false
		}
	}
	vs.knownVolNextSeq++
	refreshSeq := vs.knownVolNextSeq
	vs.knownVolMu.Unlock()

	master := vs.GetMaster(ctx)
	if master == "" {
		return false
	}
	queryCtx, cancel := context.WithTimeout(ctx, masterRPCTimeout)
	defer cancel()
	servers := make(map[string]struct{})
	err = pb.WithMasterClient(false, master, vs.grpcDialOption, false, func(client master_pb.SeaweedClient) error {
		resp, err := client.VolumeList(queryCtx, &master_pb.VolumeListRequest{})
		if err != nil {
			return err
		}
		if resp.TopologyInfo == nil {
			return nil
		}
		for _, dc := range resp.TopologyInfo.DataCenterInfos {
			for _, rack := range dc.RackInfos {
				for _, dn := range rack.DataNodeInfos {
					sa := pb.NewServerAddressFromDataNode(dn)
					if gaddr, gerr := canonicalVolumePeerAddr(string(sa)); gerr == nil {
						servers[gaddr] = struct{}{}
					}
				}
			}
		}
		return nil
	})
	if err != nil {
		glog.V(1).Infof("license: verify volume peer %s against master %s: %v", addr, master, err)
		return false
	}
	refreshedAt := time.Now()
	vs.knownVolMu.Lock()
	for k, ts := range vs.knownVolDenied {
		if refreshedAt.Sub(ts) >= negCacheTTL {
			delete(vs.knownVolDenied, k)
		}
	}
	if refreshSeq > vs.knownVolAppliedSeq {
		vs.knownVolServers = servers
		vs.knownVolRefreshedAt = refreshedAt
		vs.knownVolAppliedSeq = refreshSeq
	}
	_, ok := vs.knownVolServers[target]
	if ok {
		delete(vs.knownVolDenied, target)
	} else if refreshedAt.Sub(vs.knownVolRefreshedAt) < negCacheTTL {
		if vs.knownVolDenied == nil {
			vs.knownVolDenied = make(map[string]time.Time)
		}
		if len(vs.knownVolDenied) < maxNegCacheSize {
			vs.knownVolDenied[target] = vs.knownVolRefreshedAt
		}
	}
	vs.knownVolMu.Unlock()
	return ok
}

func (vs *VolumeServer) Reload() {
	glog.V(0).Infoln("Reload volume server...")

	util.LoadConfiguration("security", false)
	v := util.GetViper()
	vs.guard.UpdateWhiteList(append(vs.whiteList, util.StringSplit(v.GetString("guard.white_list"), ",")...))
}
