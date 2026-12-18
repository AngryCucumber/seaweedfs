package weed_server

import (
	"bytes"
	"context"
	"net/http"
	"path"
	"slices"
	"strings"
	"sync"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/license"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/remote_storage"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// licenseKvMaxOffsetBytes is the size of the sync offsets KvGet still
// returns while the license denies reads.
const licenseKvMaxOffsetBytes = 8

// licenseKvOffsetPrefixes are the KvGet keys of filer.sync, filer.backup,
// remote sync and peer metadata offsets (contract 5.3). "sync." and
// "backup." are command.SyncKeyPrefix and command.BackupKeyPrefix, which
// this package cannot import.
var licenseKvOffsetPrefixes = [][]byte{
	[]byte(filer.MetaOffsetPrefix),
	[]byte("sync."),
	[]byte("backup."),
	[]byte(remote_storage.SyncKeyPrefix),
}

// licenseContentExempt reports whether the inline content of dir/name is
// configuration that S3, IAM, filers, mount and MQ read over gRPC; it is
// never hidden (contract 5.3). Lookups resolve "." and ".." in the joined
// path (util.JoinPath), so the decision uses the resolved path of the
// entry: dir "/etc/../data" or name "../data/a" under "/etc" is /data.
func licenseContentExempt(dir, name string) bool {
	// Zero-allocation fast path when dir is already canonical (starts with '/',
	// no "//", no "/." segments, no trailing '/' except root) and name is a
	// single canonical path segment.
	if len(dir) > 0 && dir[0] == '/' &&
		len(name) > 0 && name != "." && name != ".." &&
		strings.IndexByte(name, '/') < 0 &&
		(len(dir) == 1 || dir[len(dir)-1] != '/') &&
		strings.Index(dir, "//") < 0 &&
		strings.Index(dir, "/.") < 0 {
		return isCleanPathExempt(dir, name)
	}
	full := path.Clean(dir + "/" + name)
	if !strings.HasPrefix(full, "/") {
		return false
	}
	return isCleanPathExempt(path.Dir(full), path.Base(full))
}

func isCleanPathExempt(dir, name string) bool {
	if dir == "/etc" || strings.HasPrefix(dir, filer.DirectoryEtcRoot) {
		return true
	}
	if dir == filer.TopicsDir || strings.HasPrefix(dir, filer.TopicsDir+"/") {
		return name == filer.TopicConfFile || strings.HasSuffix(name, ".offset")
	}
	return false
}

// licenseCanRename conservatively checks whether moving oldParent/oldName to
// newParent/newName could launder hidden inline content into an exempt path
// when the entry type (file vs directory) is unknown. Callers that have looked
// up oldEntry should call licenseCanRenameEntry with oldEntry.IsDirectory().
func (fs *FilerServer) licenseCanRename(oldParent util.FullPath, oldName string, newParent util.FullPath, newName string) error {
	if err := fs.licenseCanRenameEntry(oldParent, oldName, false, newParent, newName); err != nil {
		return err
	}
	return fs.licenseCanRenameEntry(oldParent, oldName, true, newParent, newName)
}

// licenseCanRenameEntry blocks moving a protected entry or directory tree into
// a path that would expose previously hidden inline content while reads are
// denied. For directories, moving from /topics into /etc is blocked because
// non-exempt children would become exempt; for regular files, a non-exempt file
// (including a regular file literally named /etc) cannot move to an exempt path,
// while non-exempt file-to-file renames inside /topics stay allowed.
func (fs *FilerServer) licenseCanRenameEntry(oldParent util.FullPath, oldName string, isDir bool, newParent util.FullPath, newName string) error {
	if fs.licenseAllowRead() {
		return nil
	}
	if !strings.HasPrefix(string(oldParent), "/") || !strings.HasPrefix(string(newParent), "/") {
		return status.Error(codes.InvalidArgument, "license: rename paths must be absolute")
	}
	src := path.Clean(string(oldParent.Child(oldName)))
	dst := path.Clean(string(newParent.Child(newName)))
	srcDir, srcBase := path.Dir(src), path.Base(src)
	dstDir, dstBase := path.Dir(dst), path.Base(dst)
	inEtc := func(p string) bool {
		return p == "/etc" || strings.HasPrefix(p, filer.DirectoryEtcRoot)
	}
	inTopics := func(p string) bool {
		return p == filer.TopicsDir || strings.HasPrefix(p, filer.TopicsDir+"/")
	}
	if isDir {
		if inEtc(dst) {
			if inEtc(src) {
				return nil
			}
			return status.Error(codes.PermissionDenied, "license: cannot move protected directory into /etc while reads are denied")
		}
		if inTopics(dst) {
			if inEtc(src) || inTopics(src) {
				return nil
			}
			return status.Error(codes.PermissionDenied, "license: cannot move protected directory into /topics while reads are denied")
		}
		return nil
	}
	if !licenseContentExempt(dstDir, dstBase) && dst != "/etc" && dst != filer.TopicsDir {
		return nil
	}
	if licenseContentExempt(srcDir, srcBase) {
		return nil
	}
	return status.Error(codes.PermissionDenied, "license: cannot move protected entry into exempt directory while reads are denied")
}

// licenseContentFilter hides inline file content in the entries one gRPC
// call sends while the license denies reads (contract 5.3, G1). Filers
// calling each other present the internal read token and see everything.
// The token string is extracted from gRPC metadata once and validated against
// the live guard on each denied entry so key rotation or rejection takes
// effect immediately on long-lived streams.
type licenseContentFilter struct {
	ctx       context.Context
	node      *license.Node
	extracted bool
	hasToken  bool
	token     string
}

func (fs *FilerServer) newLicenseContentFilter(ctx context.Context) *licenseContentFilter {
	return &licenseContentFilter{ctx: ctx, node: fs.license}
}

func (f *licenseContentFilter) isInternal(guard *license.Guard) bool {
	if !f.extracted {
		values := metadata.ValueFromIncomingContext(f.ctx, license.InternalReadMetadataKey)
		if len(values) == 1 {
			f.hasToken = true
			f.token = values[0]
		}
		f.extracted = true
	}
	return f.hasToken && guard.InternalTokenValid(f.token)
}

// apply hides the inline content of e, sent as an entry of directory dir,
// if reads are denied now. The file size stays visible.
func (f *licenseContentFilter) apply(dir string, e *filer_pb.Entry) {
	if e == nil || len(e.Content) == 0 {
		return
	}
	guard := f.node.Guard()
	ok, snap := guard.AllowRead()
	if ok {
		return
	}
	if f.isInternal(guard) || licenseContentExempt(dir, e.Name) {
		return
	}
	if e.Attributes == nil {
		e.Attributes = &filer_pb.FuseAttributes{}
	}
	if e.Attributes.FileSize < uint64(len(e.Content)) {
		e.Attributes.FileSize = uint64(len(e.Content))
	}
	e.Content = nil
	e.ContentHidden = true
	licenseNoteDenied(f.node, snap, "filer", licensePathFilerGrpc)
}

// applyEvent hides the inline content of both entries of a metadata event.
func (f *licenseContentFilter) applyEvent(dir string, event *filer_pb.EventNotification) {
	if event == nil {
		return
	}
	f.apply(dir, event.OldEntry)
	if event.NewParentPath != "" {
		f.apply(event.NewParentPath, event.NewEntry)
	} else {
		f.apply(dir, event.NewEntry)
	}
}

// licenseHideEntry returns entry for an HTTP metadata response (M1), or a
// copy without its inline content when the license denies reads.
func (fs *FilerServer) licenseHideEntry(entry *filer.Entry) (*filer.Entry, bool) {
	if len(entry.Content) == 0 {
		return entry, false
	}
	if ok, _ := fs.license.Guard().AllowRead(); ok {
		return entry, false
	}
	if dir, name := entry.FullPath.DirAndName(); licenseContentExempt(dir, name) {
		return entry, false
	}
	hidden := *entry
	if hidden.FileSize < uint64(len(entry.Content)) {
		hidden.FileSize = uint64(len(entry.Content))
	}
	hidden.Content = nil
	hidden.ContentHidden = true
	return &hidden, true
}

// licenseHideEntries is licenseHideEntry for a directory listing; it
// copies the slice only when an entry is hidden.
func (fs *FilerServer) licenseHideEntries(entries []*filer.Entry) ([]*filer.Entry, bool) {
	var out []*filer.Entry
	for i, entry := range entries {
		hidden, ok := fs.licenseHideEntry(entry)
		if !ok {
			if out != nil {
				out = append(out, entry)
			}
			continue
		}
		if out == nil {
			out = append(make([]*filer.Entry, 0, len(entries)), entries[:i]...)
		}
		out = append(out, hidden)
	}
	if out == nil {
		return entries, false
	}
	return out, true
}

func setContentHiddenHeader(w http.ResponseWriter, hidden bool) {
	if hidden {
		w.Header().Set(license.ContentHiddenHeader, "true")
	}
}

// licenseCheckHardLinkExempt blocks binding an existing persisted HardLinkId
// (whose shared KV blob holds content, chunks, or remote object data) into a
// License-exempt path (/etc/*, /topics/*/*.offset, /topics/topic.conf) while
// reads are denied, unless the caller is an internal cluster peer or the
// exact path already referenced that same HardLinkId.
func (fs *FilerServer) licenseCheckHardLinkExempt(ctx context.Context, dir, name string, pathExisting *filer.Entry, in *filer_pb.Entry) error {
	if len(in.HardLinkId) == 0 || fs.licenseAllowRead() || licenseGrpcTokenValid(fs.license, ctx) {
		return nil
	}
	if !licenseContentExempt(dir, name) {
		return nil
	}
	fullpath := util.FullPath(path.Clean(dir + "/" + name))
	if pathExisting == nil {
		found, err := fs.filer.FindEntry(ctx, fullpath)
		if err != nil && err != filer_pb.ErrNotFound {
			return err
		}
		pathExisting = found
	}
	if pathExisting != nil && bytes.Equal(pathExisting.HardLinkId, in.HardLinkId) {
		return nil
	}
	hlExisting, err := fs.hardLinkEntry(ctx, in.HardLinkId)
	if err != nil {
		return err
	}
	if hlExisting != nil && (len(hlExisting.Content) > 0 || len(hlExisting.GetChunks()) > 0 || hlExisting.Remote != nil) {
		return status.Error(codes.PermissionDenied, "license: cannot hard-link hidden content into exempt path while reads are denied")
	}
	return nil
}

// licenseMergeHiddenContent applies the write rules of contract 5.3 to an
// incoming entry that has content_hidden set. When in references an
// already-persisted HardLinkId different from existing, the shared hard-link
// KV blob is authoritative so overwriting an unrelated file at fullpath never
// leaks its bytes into the target hard link.
func (fs *FilerServer) licenseMergeHiddenContent(ctx context.Context, fullpath util.FullPath, existing *filer.Entry, in *filer_pb.Entry) error {
	if len(in.Content) == 0 {
		if len(in.HardLinkId) > 0 && (existing == nil || !bytes.Equal(existing.HardLinkId, in.HardLinkId)) {
			hlExisting, err := fs.hardLinkEntry(ctx, in.HardLinkId)
			if err != nil {
				return err
			}
			if hlExisting != nil {
				existing = hlExisting
			}
		}
		if existing == nil {
			found, err := fs.filer.FindEntry(ctx, fullpath)
			if err != nil && err != filer_pb.ErrNotFound {
				return err
			}
			existing = found
		}
	}
	return mergeHiddenContent(existing, in)
}

// licensePreserveLegacyContent resolves the authoritative stored entry for a
// flagless (content_hidden==false) client write and restores its stored inline
// content when appropriate (8.23 item M5 / 8.24 N4). When in references an
// already-persisted HardLinkId, the shared hard-link KV blob takes precedence
// over any unrelated entry currently at fullpath.
func (fs *FilerServer) licensePreserveLegacyContent(ctx context.Context, fullpath util.FullPath, pathExisting *filer.Entry, lookupPath bool, in *filer_pb.Entry) error {
	if len(in.Content) != 0 || len(in.GetChunks()) != 0 || filer.FileSize(in) == 0 {
		return nil
	}
	allowRead := fs.licenseAllowRead()
	existing := pathExisting
	fromDifferentHardLink := false
	if len(in.HardLinkId) > 0 {
		hlFound, hlErr := fs.hardLinkEntry(ctx, in.HardLinkId)
		if hlErr != nil {
			return hlErr
		}
		if hlFound != nil {
			if existing == nil && lookupPath {
				if found, findErr := fs.filer.FindEntry(ctx, fullpath); findErr == nil {
					existing = found
				}
			}
			if existing == nil || !bytes.Equal(existing.HardLinkId, in.HardLinkId) {
				fromDifferentHardLink = true
			}
			existing = hlFound
		}
	}
	if existing == nil && lookupPath {
		if found, findErr := fs.filer.FindEntry(ctx, fullpath); findErr == nil {
			existing = found
		}
	}
	if existing == nil {
		return nil
	}
	if fromDifferentHardLink {
		if len(existing.Content) == 0 {
			return nil
		}
		var inMd5 []byte
		if in.Attributes != nil {
			inMd5 = in.Attributes.Md5
		}
		if len(existing.GetChunks()) == 0 &&
			filer.FileSize(in) == uint64(len(existing.Content)) &&
			existing.Size() == uint64(len(existing.Content)) &&
			proto.Equal(existing.Remote, in.RemoteEntry) &&
			(len(inMd5) == 0 || bytes.Equal(existing.Md5, inMd5)) {
			in.Content = existing.Content
			if len(inMd5) == 0 && len(existing.Md5) > 0 && in.Attributes != nil {
				in.Attributes.Md5 = existing.Md5
			}
			return nil
		}
		if !allowRead {
			return status.Error(codes.FailedPrecondition, "license: "+string(license.CodeContentHidden))
		}
		return nil
	}
	if licenseKeepsStoredContentWithMode(existing, in, allowRead) {
		in.Content = existing.Content
	}
	return nil
}

// hardLinkEntry returns the shared data of a hard link, or nil.
func (fs *FilerServer) hardLinkEntry(ctx context.Context, id []byte) (*filer.Entry, error) {
	blob, err := fs.filer.Store.KvGet(ctx, id)
	if err == filer.ErrKvNotFound {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	entry := &filer.Entry{}
	if err := entry.DecodeAttributesAndChunks(blob); err != nil {
		return nil, err
	}
	filer_pb.AfterEntryDeserialization(entry.GetChunks())
	return entry, nil
}

// mergeHiddenContent: a metadata-only update keeps the stored inline
// content, an entry whose bytes cannot be known is refused with
// CONTENT_HIDDEN, and anything else (new content, changed chunks, a
// truncation) is written as sent. The flag itself is never stored.
//
// An update is metadata-only when it has the size, chunks and remote object
// of the stored entry: the client then saw the content that is stored. A
// client holding an older entry, such as one from before the file became a
// remote object, would otherwise drop what the stored entry points to.
func mergeHiddenContent(existing *filer.Entry, in *filer_pb.Entry) error {
	in.ContentHidden = false
	if len(in.Content) > 0 {
		return nil
	}
	if existing != nil && filer.FileSize(in) == existing.Size() && sameChunks(existing.GetChunks(), in.GetChunks()) &&
		proto.Equal(existing.Remote, in.RemoteEntry) {
		in.Content = existing.Content
		return nil
	}
	if len(in.GetChunks()) == 0 && filer.FileSize(in) > 0 {
		return status.Error(codes.FailedPrecondition, "license: "+string(license.CodeContentHidden))
	}
	return nil
}

// licenseKeepsStoredContent reports an update that keeps the stored inline
// content although it does not carry the content_hidden flag: no content,
// no chunks, the stored remote object and the size of the stored content.
// Clients of earlier versions (weed mount, filer.sync, an S3 gateway) drop
// the flag they do not know, and their chmod, touch or setfattr of a file
// whose content was hidden would otherwise store it empty (8.23 item M5).
// To avoid silently resurrecting old inline bytes over an intentional sparse
// zero overwrite under a valid license, require either a metadata change or
// a denied license state (and reject if an existing MD5 was explicitly altered).
func licenseKeepsStoredContent(existing *filer.Entry, in *filer_pb.Entry) bool {
	return licenseKeepsStoredContentWithMode(existing, in, true)
}

func licenseKeepsStoredContentWithMode(existing *filer.Entry, in *filer_pb.Entry, allowRead bool) bool {
	if existing == nil || len(existing.Content) == 0 || len(in.Content) != 0 ||
		len(existing.GetChunks()) != 0 || len(in.GetChunks()) != 0 ||
		filer.FileSize(in) != uint64(len(existing.Content)) || existing.Size() != uint64(len(existing.Content)) ||
		!proto.Equal(existing.Remote, in.RemoteEntry) {
		return false
	}
	var inMd5 []byte
	if in.Attributes != nil {
		inMd5 = in.Attributes.Md5
	}
	if (len(existing.Md5) > 0 || len(inMd5) > 0) && !bytes.Equal(existing.Md5, inMd5) {
		return false
	}
	md5Matched := len(existing.Md5) > 0 && bytes.Equal(existing.Md5, inMd5)
	if allowRead && !md5Matched {
		// Under a valid license without matching content MD5:
		// changing Crtime or dropping HardLinkId signals file replacement,
		// not an in-place metadata edit (chmod/chown/setxattr), so never
		// resurrect old inline bytes.
		if len(existing.HardLinkId) > 0 && len(in.HardLinkId) == 0 {
			return false
		}
		if in.Attributes != nil && in.Attributes.Crtime != 0 && in.Attributes.Crtime != existing.Crtime.Unix() {
			return false
		}
		if !hasNonMtimeMetadataMutation(existing, in) {
			return false
		}
	}
	return true
}

func hasNonMtimeMetadataMutation(existing *filer.Entry, in *filer_pb.Entry) bool {
	if (len(in.HardLinkId) > 0 && !bytes.Equal(existing.HardLinkId, in.HardLinkId)) ||
		existing.HardLinkCounter != in.HardLinkCounter ||
		existing.Quota != in.Quota ||
		!equalExtendedMap(existing.Extended, in.Extended) {
		return true
	}
	attr := in.Attributes
	if attr == nil {
		return false
	}
	if uint32(existing.Mode) != attr.FileMode ||
		existing.Uid != attr.Uid ||
		existing.Gid != attr.Gid ||
		existing.Mime != attr.Mime ||
		existing.TtlSec != attr.TtlSec ||
		existing.UserName != attr.UserName ||
		existing.SymlinkTarget != attr.SymlinkTarget ||
		existing.Rdev != attr.Rdev ||
		!slices.Equal(existing.GroupNames, attr.GroupName) {
		return true
	}
	return false
}

func equalExtendedMap(a, b map[string][]byte) bool {
	if len(a) != len(b) {
		return false
	}
	for k, va := range a {
		vb, ok := b[k]
		if !ok || !bytes.Equal(va, vb) {
			return false
		}
	}
	return true
}

func (fs *FilerServer) licenseAllowRead() bool {
	if fs.license == nil {
		return true
	}
	ok, _ := fs.license.Guard().AllowRead()
	return ok
}

func sameChunks(a, b []*filer_pb.FileChunk) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !proto.Equal(a[i], b[i]) {
			return false
		}
	}
	return true
}

// licenseKvGetCheck decides a KvGet while the license denies reads. Hard
// link blobs hold whole entries with their content, so only the small sync
// offsets stay readable (contract 5.3): with offsetOnly set, the caller
// must also refuse values longer than licenseKvMaxOffsetBytes.
func (fs *FilerServer) licenseKvGetCheck(ctx context.Context, key []byte) (offsetOnly bool, err error) {
	ok, snap := fs.license.Guard().AllowRead()
	if ok || licenseGrpcTokenValid(fs.license, ctx) {
		return false, nil
	}
	for _, prefix := range licenseKvOffsetPrefixes {
		if bytes.HasPrefix(key, prefix) {
			return true, nil
		}
	}
	return false, fs.licenseKvDenied(snap)
}

func (fs *FilerServer) licenseKvDenied(snap *license.Snapshot) error {
	licenseNoteDenied(fs.license, snap, "filer", licensePathFilerGrpc)
	return status.Error(codes.PermissionDenied, "license: "+string(snap.Reason(fs.license.Guard().Now())))
}

// bootstrapGate stops the bootstrap of a fresh filer when the master
// refuses this filer while it runs: the internal read token the peer's
// hidden content waits for will not come. Refusals before the bootstrap
// starts do not count: a fresh filer refused before it is admitted (no
// license yet, quota full) waits for the master and bootstraps once
// admitted (8.23 item M1).
type bootstrapGate struct {
	mu    sync.Mutex
	abort context.CancelCauseFunc
}

// start returns the context of a bootstrap; done ends it.
func (g *bootstrapGate) start() (ctx context.Context, done func()) {
	ctx, abort := context.WithCancelCause(context.Background())
	g.mu.Lock()
	g.abort = abort
	g.mu.Unlock()
	return ctx, func() {
		g.mu.Lock()
		g.abort = nil
		g.mu.Unlock()
		abort(nil)
	}
}

// refuse stops the running bootstrap, if any, with cause.
func (g *bootstrapGate) refuse(cause error) {
	g.mu.Lock()
	abort := g.abort
	g.mu.Unlock()
	if abort != nil {
		abort(cause)
	}
}
