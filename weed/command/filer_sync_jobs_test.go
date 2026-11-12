package command

import (
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
)

// filer.sync: a job whose data the license denies is retried and holds the
// watermark, so the saved offset does not pass the event; other errors are
// logged and skipped as upstream (plan 8.23, review item A).
func TestMetadataProcessorHoldsLicenseDeniedJob(t *testing.T) {
	saved := licenseDeniedRetryInterval
	licenseDeniedRetryInterval = 10 * time.Millisecond
	defer func() { licenseDeniedRetryInterval = saved }()
	event := func(ts int64) *filer_pb.SubscribeMetadataResponse {
		return &filer_pb.SubscribeMetadataResponse{Directory: "/d", TsNs: ts, EventNotification: &filer_pb.EventNotification{NewEntry: &filer_pb.Entry{Name: fmt.Sprint(ts)}}}
	}
	waitFor := func(what string, cond func() bool) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for !cond() {
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for %s", what)
			}
			time.Sleep(time.Millisecond)
		}
	}

	var calls atomic.Int32
	var allowed atomic.Bool
	p := NewMetadataProcessor(func(*filer_pb.SubscribeMetadataResponse) error {
		calls.Add(1)
		if !allowed.Load() {
			return fmt.Errorf("copy 3,01: %w", util_http.ErrLicenseDenied)
		}
		return nil
	}, 4, 100)
	p.AddSyncJob(event(200))
	waitFor("retries", func() bool { return calls.Load() >= 3 })
	if w := p.processedTsWatermark.Load(); w != 100 {
		t.Fatalf("watermark %d while the license denies the event", w)
	}
	allowed.Store(true)
	waitFor("the watermark", func() bool { return p.processedTsWatermark.Load() == 200 })

	var other atomic.Int32
	q := NewMetadataProcessor(func(*filer_pb.SubscribeMetadataResponse) error {
		other.Add(1)
		return errors.New("bad request")
	}, 4, 100)
	q.AddSyncJob(event(300))
	waitFor("the watermark", func() bool { return q.processedTsWatermark.Load() == 300 })
	if n := other.Load(); n != 1 {
		t.Fatalf("%d attempts of a job that failed for another reason", n)
	}
}
