package http

import (
	"sync"
	"sync/atomic"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	util_http_client "github.com/seaweedfs/seaweedfs/weed/util/http/client"
)

var (
	globalHttpClient atomic.Pointer[util_http_client.HTTPClient]
	globalHttpMu     sync.Mutex
)

func NewGlobalHttpClient(opt ...util_http_client.HttpClientOpt) (*util_http_client.HTTPClient, error) {
	return util_http_client.NewHttpClient(util_http_client.Client, opt...)
}

func GetGlobalHttpClient() *util_http_client.HTTPClient {
	if c := globalHttpClient.Load(); c != nil {
		return c
	}
	globalHttpMu.Lock()
	defer globalHttpMu.Unlock()
	if c := globalHttpClient.Load(); c != nil {
		return c
	}
	c, err := NewGlobalHttpClient()
	if err != nil {
		glog.Fatalf("error init global http client: %v", err)
	}
	globalHttpClient.Store(c)
	return c
}

func InitGlobalHttpClient() {
	globalHttpMu.Lock()
	defer globalHttpMu.Unlock()
	c, err := NewGlobalHttpClient()
	if err != nil {
		glog.Fatalf("error init global http client: %v", err)
	}
	globalHttpClient.Store(c)
}
