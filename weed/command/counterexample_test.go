package command

import (
	"fmt"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/replication/sink"
	"github.com/seaweedfs/seaweedfs/weed/replication/source"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

type spySyncSink struct {
	updateCalls int
	deletedKeys []string
	failFirst   bool
}

func (s *spySyncSink) GetName() string                                                    { return "spy" }
func (s *spySyncSink) Initialize(util.Configuration, string) error                        { return nil }
func (s *spySyncSink) SetSourceFiler(*source.FilerSource)                                 {}
func (s *spySyncSink) IsIncremental() bool                                                { return false }
func (s *spySyncSink) GetSinkToDirectory() string                                         { return "/dst" }
func (s *spySyncSink) CreateEntry(string, *filer_pb.Entry, []int32) error                 { return nil }
func (s *spySyncSink) DeleteEntry(key string, _ bool, _ bool, _ []int32) error {
	s.deletedKeys = append(s.deletedKeys, key)
	return nil
}
func (s *spySyncSink) UpdateEntry(key string, _ *filer_pb.Entry, newParentPath string, _ *filer_pb.Entry, _ bool, _ []int32) (bool, error) {
	s.updateCalls++
	if s.failFirst && s.updateCalls == 1 {
		return true, fmt.Errorf("volume 403: %w", util_http.ErrLicenseDenied)
	}
	return true, nil
}

var _ sink.ReplicationSink = (*spySyncSink)(nil)

// TestCounterexample_Command_P1_2_FilerSyncRetryDeletesTargetFile
// Proves that genProcessFunction mutates message.NewParentPath in place on an
// update event, so retrying the same event after ErrLicenseDenied permanently
// deletes the target file and returns nil!
func TestCounterexample_Command_P1_2_FilerSyncRetryDeletesTargetFile(t *testing.T) {
	sp := &spySyncSink{failFirst: true}
	fn := genProcessFunction("/src", "/dst", nil, nil, sp, true, false)

	resp := &filer_pb.SubscribeMetadataResponse{
		Directory: "/src/sub",
		EventNotification: &filer_pb.EventNotification{
			OldEntry:      &filer_pb.Entry{Name: "f.bin"},
			NewEntry:      &filer_pb.Entry{Name: "f.bin"},
			NewParentPath: "/src/sub",
		},
	}

	// Attempt 1: denied by license.
	if err := fn(resp); err == nil {
		t.Fatal("precondition: first attempt must return ErrLicenseDenied")
	}
	// Attempt 2: MetadataProcessor retries with the SAME resp pointer.
	_ = fn(resp)

	if len(sp.deletedKeys) > 0 {
		t.Fatalf("COUNTEREXAMPLE [DataPath P1-2]: retrying update event after ErrLicenseDenied DELETED target keys %v!", sp.deletedKeys)
	}
}
