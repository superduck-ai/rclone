package gitfs

import (
	"bytes"
	"compress/zlib"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// CAS is a host-shared, lock-free content-addressable store backed by atomic rename.
//
// Layout:
//   - <root>/blobs/<oid[:2]>/<oid[2:]>    uncompressed raw blob bytes (fast FUSE reads)
//   - <root>/objects/<oid[:2]>/<oid[2:]>  zlib-compressed Git loose objects (for .git/objects)
type CAS struct {
	root string
}

// NewCAS initializes a CAS rooted at dir.
func NewCAS(dir string) (*CAS, error) {
	for _, sub := range []string{"blobs", "objects", "trees", "packs"} {
		if err := os.MkdirAll(filepath.Join(dir, sub), 0o755); err != nil {
			return nil, fmt.Errorf("create cas %s dir: %w", sub, err)
		}
	}
	return &CAS{root: dir}, nil
}

// StoreCommitPack atomically stores a single Git .pack + .idx pair for commitSHA
// so thousands of tree objects are served via one mmap-able packfile instead of
// thousands of individual loose files.
func (c *CAS) StoreCommitPack(commitSHA, packSHA string, packBytes, idxBytes []byte) error {
	commitSHA, err := validateOID(commitSHA)
	if err != nil {
		return err
	}
	packSHA, err = validateOID(packSHA)
	if err != nil {
		return err
	}
	packBase := "pack-" + packSHA
	if err := atomicWriteFile(filepath.Join(c.root, "packs", packBase+".pack"), packBytes); err != nil {
		return err
	}
	if err := atomicWriteFile(filepath.Join(c.root, "packs", packBase+".idx"), idxBytes); err != nil {
		return err
	}
	return atomicWriteFile(filepath.Join(c.root, "packs", commitSHA+".packref"), []byte(packBase))
}

// CommitPackPaths returns the pack base name and absolute .pack/.idx paths for commitSHA if cached.
func (c *CAS) CommitPackPaths(commitSHA string) (packBase, packPath, idxPath string, ok bool) {
	commitSHA, err := validateOID(commitSHA)
	if err != nil {
		return "", "", "", false
	}
	raw, err := os.ReadFile(filepath.Join(c.root, "packs", commitSHA+".packref"))
	if err != nil {
		return "", "", "", false
	}
	packBase = strings.TrimSpace(string(raw))
	if packBase == "" {
		return "", "", "", false
	}
	packPath = filepath.Join(c.root, "packs", packBase+".pack")
	idxPath = filepath.Join(c.root, "packs", packBase+".idx")
	if _, err := os.Stat(packPath); err != nil {
		return "", "", "", false
	}
	if _, err := os.Stat(idxPath); err != nil {
		return "", "", "", false
	}
	return packBase, packPath, idxPath, true
}

// HasCommitPack reports whether commitSHA has a cached commit+tree packfile in CAS.
func (c *CAS) HasCommitPack(commitSHA string) bool {
	_, _, _, ok := c.CommitPackPaths(commitSHA)
	return ok
}

// CachedTree is the host-shared cached metadata snapshot for a commit SHA,
// allowing warm sandbox starts to skip GitHub Trees API round-trips completely.
type CachedTree struct {
	CommitSHA  string         `json:"commit_sha"`
	TreeSHA    string         `json:"tree_sha"`
	CommitTime time.Time      `json:"commit_time"`
	Entries    []RawTreeEntry `json:"entries"`
}

// TreeCachePath returns the path to the cached tree JSON for commitSHA.
func (c *CAS) TreeCachePath(commitSHA string) string {
	commitSHA = strings.ToLower(commitSHA)
	if len(commitSHA) < 4 {
		return ""
	}
	return filepath.Join(c.root, "trees", commitSHA+".json")
}

// LoadCachedTree loads a cached commit tree snapshot from CAS if present.
func (c *CAS) LoadCachedTree(commitSHA string) (*CachedTree, bool) {
	oid, err := validateOID(commitSHA)
	if err != nil {
		return nil, false
	}
	raw, err := os.ReadFile(c.TreeCachePath(oid))
	if err != nil {
		return nil, false
	}
	var ct CachedTree
	if err := json.Unmarshal(raw, &ct); err != nil || ct.CommitSHA == "" || ct.TreeSHA == "" {
		return nil, false
	}
	return &ct, true
}

// StoreCachedTree atomically persists a commit tree snapshot in CAS for warm starts.
func (c *CAS) StoreCachedTree(ct *CachedTree) error {
	if ct == nil {
		return nil
	}
	oid, err := validateOID(ct.CommitSHA)
	if err != nil {
		return err
	}
	raw, err := json.Marshal(ct)
	if err != nil {
		return err
	}
	return atomicWriteFile(c.TreeCachePath(oid), raw)
}

// Root returns the CAS root directory.
func (c *CAS) Root() string {
	return c.root
}

func validateOID(oid string) (string, error) {
	oid = strings.ToLower(strings.TrimSpace(oid))
	if len(oid) != 40 {
		return "", fmt.Errorf("invalid git oid %q", oid)
	}
	for i := 0; i < 40; i++ {
		ch := oid[i]
		if !((ch >= '0' && ch <= '9') || (ch >= 'a' && ch <= 'f')) {
			return "", fmt.Errorf("invalid hex char in oid %q", oid)
		}
	}
	return oid, nil
}

// BlobPath returns the path to the raw uncompressed blob for oid.
func (c *CAS) BlobPath(oid string) string {
	oid = strings.ToLower(oid)
	if len(oid) < 4 {
		return ""
	}
	return filepath.Join(c.root, "blobs", oid[:2], oid[2:])
}

// GitObjectPath returns the path to the zlib-compressed Git loose object for oid.
func (c *CAS) GitObjectPath(oid string) string {
	oid = strings.ToLower(oid)
	if len(oid) < 4 {
		return ""
	}
	return filepath.Join(c.root, "objects", oid[:2], oid[2:])
}

// HasBlob reports whether the raw blob for oid exists in CAS.
func (c *CAS) HasBlob(oid string) bool {
	p := c.BlobPath(oid)
	if p == "" {
		return false
	}
	_, err := os.Stat(p)
	return err == nil
}

// HasGitObject reports whether the loose Git object for oid exists in CAS.
func (c *CAS) HasGitObject(oid string) bool {
	p := c.GitObjectPath(oid)
	if p == "" {
		return false
	}
	_, err := os.Stat(p)
	return err == nil
}

func atomicWriteFile(dst string, data []byte) error {
	if _, err := os.Stat(dst); err == nil {
		return nil
	}
	dir := filepath.Dir(dst)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	success := false
	defer func() {
		if !success {
			_ = os.Remove(tmpName)
		}
	}()

	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Chmod(0o444); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, dst); err != nil {
		// Another concurrent writer may have raced and succeeded; ignore if target exists.
		if _, statErr := os.Stat(dst); statErr == nil {
			_ = os.Remove(tmpName)
			success = true
			return nil
		}
		return err
	}
	success = true
	return nil
}

// StoreObject writes a Git object into CAS atomically.
// Blobs are stored uncompressed under blobs/; commit/tree/tag objects are stored as
// zlib-compressed loose objects under objects/. Blobs can be converted to loose objects
// lazily via EnsureLooseFromBlob to avoid doubling disk writes on the hot path.
func (c *CAS) StoreObject(objType ObjectType, oid string, payload []byte) error {
	oid, err := validateOID(oid)
	if err != nil {
		return err
	}
	if objType == TypeBlob {
		return atomicWriteFile(c.BlobPath(oid), payload)
	}
	loose, err := encodeLooseObject(objType, payload)
	if err != nil {
		return err
	}
	return atomicWriteFile(c.GitObjectPath(oid), loose)
}

// EnsureLooseFromBlob materializes a zlib-compressed Git loose object from an already
// cached raw blob without any network traffic.
func (c *CAS) EnsureLooseFromBlob(oid string) (string, bool, error) {
	oid, err := validateOID(oid)
	if err != nil {
		return "", false, err
	}
	objPath := c.GitObjectPath(oid)
	if _, err := os.Stat(objPath); err == nil {
		return objPath, true, nil
	}
	blobPath := c.BlobPath(oid)
	raw, err := os.ReadFile(blobPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", false, nil
		}
		return "", false, err
	}
	loose, err := encodeLooseObject(TypeBlob, raw)
	if err != nil {
		return "", false, err
	}
	if err := atomicWriteFile(objPath, loose); err != nil {
		return "", false, err
	}
	return objPath, true, nil
}

// LookupBase implements BaseLookupFn so REF_DELTA pack entries can resolve against
// objects already stored in CAS.
func (c *CAS) LookupBase(oid string) (ObjectType, []byte, bool) {
	oid, err := validateOID(oid)
	if err != nil {
		return 0, nil, false
	}
	if raw, err := os.ReadFile(c.BlobPath(oid)); err == nil {
		return TypeBlob, raw, true
	}
	loose, err := os.ReadFile(c.GitObjectPath(oid))
	if err != nil {
		return 0, nil, false
	}
	objType, payload, err := decodeLooseObject(loose)
	if err != nil {
		return 0, nil, false
	}
	return objType, payload, true
}

func encodeLooseObject(objType ObjectType, payload []byte) ([]byte, error) {
	var buf bytes.Buffer
	zw := zlib.NewWriter(&buf)
	if _, err := fmt.Fprintf(zw, "%s %d\x00", objType.String(), len(payload)); err != nil {
		_ = zw.Close()
		return nil, err
	}
	if _, err := zw.Write(payload); err != nil {
		_ = zw.Close()
		return nil, err
	}
	if err := zw.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func decodeLooseObject(compressed []byte) (ObjectType, []byte, error) {
	zr, err := zlib.NewReader(bytes.NewReader(compressed))
	if err != nil {
		return 0, nil, err
	}
	defer func() { _ = zr.Close() }()
	raw, err := io.ReadAll(zr)
	if err != nil {
		return 0, nil, err
	}
	nul := bytes.IndexByte(raw, 0)
	if nul < 0 {
		return 0, nil, errors.New("malformed loose git object: missing header NUL")
	}
	hdr := string(raw[:nul])
	space := strings.IndexByte(hdr, ' ')
	if space < 0 {
		return 0, nil, fmt.Errorf("malformed loose git object header %q", hdr)
	}
	var objType ObjectType
	switch hdr[:space] {
	case "commit":
		objType = TypeCommit
	case "tree":
		objType = TypeTree
	case "blob":
		objType = TypeBlob
	case "tag":
		objType = TypeTag
	default:
		return 0, nil, fmt.Errorf("unknown loose git object type %q", hdr[:space])
	}
	return objType, raw[nul+1:], nil
}

// BlobFetcher fetches a batch of Git objects (blobs, trees, commits) and streams each
// reconstructed object to onObject.
type BlobFetcher interface {
	FetchObjects(ctx context.Context, oids []string, onObject ObjectCallback) error
}

// GitHubPackFetcher implements BlobFetcher using Git Protocol v2 `git-upload-pack`.
type GitHubPackFetcher struct {
	Client *GitHubClient
	Repo   string
	CAS    *CAS
}

// FetchObjects fetches oids via a single batched Git Protocol v2 packfile stream.
func (f *GitHubPackFetcher) FetchObjects(ctx context.Context, oids []string, onObject ObjectCallback) error {
	var lookup BaseLookupFn
	if f.CAS != nil {
		lookup = f.CAS.LookupBase
	}
	return f.Client.FetchPack(ctx, f.Repo, oids, FetchOptions{}, lookup, onObject)
}

// HydratorOptions configures the dual-channel P0/P1/P2 async hydrator.
type HydratorOptions struct {
	P0BatchWindow  time.Duration // micro-batching window for foreground cache misses (default 5ms)
	P0BatchSize    int           // max OIDs per foreground micro-batch (default 32)
	P0Workers      int           // concurrent foreground fetch workers (default 4)
	BgBatchSize    int           // OIDs per background hydration batch (default 128)
	BgWorkers      int           // concurrent background workers (default 2)
	MaxHydrateSize int64         // skip background pre-hydration for files larger than this (default 5 MiB)
}

func (o *HydratorOptions) applyDefaults() {
	if o.P0BatchWindow <= 0 {
		o.P0BatchWindow = 5 * time.Millisecond
	}
	if o.P0BatchSize <= 0 {
		o.P0BatchSize = 32
	}
	if o.P0Workers <= 0 {
		o.P0Workers = 4
	}
	if o.BgBatchSize <= 0 {
		o.BgBatchSize = 128
	}
	if o.BgWorkers <= 0 {
		o.BgWorkers = 2
	}
	if o.MaxHydrateSize <= 0 {
		o.MaxHydrateSize = 5 * 1024 * 1024
	}
}

type waiter struct {
	done chan struct{}
	err  error
}

// Hydrator coordinates on-demand P0 micro-batched fetches, P1 directory-locality prefetches,
// and P2 background streaming hydration with singleflight deduplication and streaming wakeup.
type Hydrator struct {
	cas     *CAS
	fetcher BlobFetcher
	tree    *Tree
	opts    HydratorOptions

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu       sync.Mutex
	inflight map[string]*waiter
	p1Dirs   map[string]struct{}

	p0ReqCh chan string
	p1Ch    chan []string
}

// NewHydrator creates a Hydrator bound to cas, tree, and fetcher, and starts the P0 fast lane.
func NewHydrator(cas *CAS, tree *Tree, fetcher BlobFetcher, opts HydratorOptions) *Hydrator {
	opts.applyDefaults()
	ctx, cancel := context.WithCancel(context.Background())
	h := &Hydrator{
		cas:      cas,
		fetcher:  fetcher,
		tree:     tree,
		opts:     opts,
		ctx:      ctx,
		cancel:   cancel,
		inflight: make(map[string]*waiter),
		p1Dirs:   make(map[string]struct{}),
		p0ReqCh:  make(chan string, 1024),
		p1Ch:     make(chan []string, 256),
	}

	h.wg.Add(1)
	go h.runP0Batcher()
	return h
}

// Close cancels background hydration and waits for all workers to stop.
func (h *Hydrator) Close() {
	h.cancel()
	h.wg.Wait()
}

// EnsureBlob ensures the raw blob for oid is present in CAS and returns its local file path.
func (h *Hydrator) EnsureBlob(ctx context.Context, oid string) (string, error) {
	oid, err := validateOID(oid)
	if err != nil {
		return "", err
	}
	if h.cas.HasBlob(oid) {
		return h.cas.BlobPath(oid), nil
	}
	if err := h.waitOrFetchP0(ctx, oid); err != nil {
		return "", err
	}
	if !h.cas.HasBlob(oid) {
		return "", fmt.Errorf("blob %s not found after fetch", oid)
	}
	return h.cas.BlobPath(oid), nil
}

// EnsureGitObject ensures the zlib-compressed loose Git object for oid exists in CAS
// and returns its local file path.
func (h *Hydrator) EnsureGitObject(ctx context.Context, oid string) (string, error) {
	oid, err := validateOID(oid)
	if err != nil {
		return "", err
	}
	if h.cas.HasGitObject(oid) {
		return h.cas.GitObjectPath(oid), nil
	}
	// Fast path: if we already have the raw blob in CAS, wrap it locally without hitting the network.
	if p, ok, err := h.cas.EnsureLooseFromBlob(oid); err != nil {
		return "", err
	} else if ok {
		return p, nil
	}
	if err := h.waitOrFetchP0(ctx, oid); err != nil {
		return "", err
	}
	if h.cas.HasGitObject(oid) {
		return h.cas.GitObjectPath(oid), nil
	}
	if p, ok, err := h.cas.EnsureLooseFromBlob(oid); err != nil {
		return "", err
	} else if ok {
		return p, nil
	}
	return "", fmt.Errorf("git object %s not found after fetch", oid)
}

func (h *Hydrator) waitOrFetchP0(ctx context.Context, oid string) error {
	h.mu.Lock()
	if h.cas.HasBlob(oid) || h.cas.HasGitObject(oid) {
		h.mu.Unlock()
		return nil
	}
	w, exists := h.inflight[oid]
	if !exists {
		w = &waiter{done: make(chan struct{})}
		h.inflight[oid] = w
	}
	h.mu.Unlock()

	if !exists {
		select {
		case h.p0ReqCh <- oid:
		case <-ctx.Done():
			return ctx.Err()
		case <-h.ctx.Done():
			return h.ctx.Err()
		}
	}

	select {
	case <-w.done:
		return w.err
	case <-ctx.Done():
		return ctx.Err()
	case <-h.ctx.Done():
		return h.ctx.Err()
	}
}

// StoreAndNotify writes an unpacked object into CAS and immediately wakes any waiters
// blocked on that OID (streaming wakeup).
func (h *Hydrator) StoreAndNotify(objType ObjectType, oid string, data []byte) error {
	if err := h.cas.StoreObject(objType, oid, data); err != nil {
		return err
	}
	if objType == TypeBlob && h.tree != nil {
		for _, fe := range h.tree.ByOID[oid] {
			if fe.IsSymlink() {
				fe.SetSymlinkTarget(string(data))
			}
		}
	}
	h.finishWaiter(oid, nil)
	return nil
}

func (h *Hydrator) finishWaiter(oid string, err error) {
	h.mu.Lock()
	w, ok := h.inflight[oid]
	if ok {
		w.err = err
		delete(h.inflight, oid)
	}
	h.mu.Unlock()
	if ok {
		close(w.done)
	}
}

func (h *Hydrator) runP0Batcher() {
	defer h.wg.Done()
	sem := make(chan struct{}, h.opts.P0Workers)
	var workerWG sync.WaitGroup
	defer workerWG.Wait()

	dispatch := func(batch []string) {
		if len(batch) == 0 {
			return
		}
		select {
		case sem <- struct{}{}:
		case <-h.ctx.Done():
			for _, oid := range batch {
				h.finishWaiter(oid, h.ctx.Err())
			}
			return
		}
		workerWG.Add(1)
		go func(oids []string) {
			defer workerWG.Done()
			defer func() { <-sem }()
			err := h.fetchBatch(h.ctx, oids)
			for _, oid := range oids {
				// Any OID that succeeded was already woken by StoreAndNotify;
				// this ensures missing/failed OIDs never deadlock waiters.
				if err != nil {
					h.finishWaiter(oid, err)
				} else if !h.cas.HasBlob(oid) && !h.cas.HasGitObject(oid) {
					h.finishWaiter(oid, fmt.Errorf("remote did not return object %s", oid))
				}
			}
		}(batch)
	}

	for {
		var first string
		select {
		case <-h.ctx.Done():
			return
		case first = <-h.p0ReqCh:
		}

		batch := make([]string, 0, h.opts.P0BatchSize)
		seen := map[string]struct{}{first: {}}
		batch = append(batch, first)

		timer := time.NewTimer(h.opts.P0BatchWindow)
	collect:
		for len(batch) < h.opts.P0BatchSize {
			select {
			case <-h.ctx.Done():
				timer.Stop()
				dispatch(batch)
				return
			case oid := <-h.p0ReqCh:
				if _, dup := seen[oid]; !dup {
					seen[oid] = struct{}{}
					batch = append(batch, oid)
				}
			case <-timer.C:
				break collect
			}
		}
		timer.Stop()
		dispatch(batch)
	}
}

func (h *Hydrator) fetchBatch(ctx context.Context, oids []string) error {
	missing := make([]string, 0, len(oids))
	for _, oid := range oids {
		if h.cas.HasBlob(oid) || h.cas.HasGitObject(oid) {
			h.finishWaiter(oid, nil)
			continue
		}
		missing = append(missing, oid)
	}
	if len(missing) == 0 {
		return nil
	}
	if h.fetcher == nil {
		return errors.New("no blob fetcher configured")
	}
	return h.fetcher.FetchObjects(ctx, missing, h.StoreAndNotify)
}

// PrefetchMetadata synchronously fetches symlinks and .gitignore files in one batch
// right after tree discovery so Readlink and ripgrep directory walks don't stall.
func (h *Hydrator) PrefetchMetadata(ctx context.Context) error {
	if h.tree == nil || h.fetcher == nil {
		return nil
	}
	seen := make(map[string]struct{})
	var batch []string
	for _, oid := range append(h.tree.SymlinkOIDs(), h.tree.GitignoreOIDs()...) {
		if h.cas.HasBlob(oid) {
			if raw, err := os.ReadFile(h.cas.BlobPath(oid)); err == nil {
				for _, fe := range h.tree.ByOID[oid] {
					if fe.IsSymlink() {
						fe.SetSymlinkTarget(string(raw))
					}
				}
			}
			continue
		}
		if _, dup := seen[oid]; !dup {
			seen[oid] = struct{}{}
			batch = append(batch, oid)
		}
	}
	if len(batch) == 0 {
		return nil
	}
	return h.fetchBatch(ctx, batch)
}

// PrioritizeDir enqueues uncached files in dirPath into the P1 high-priority channel.
// Triggered non-blockingly by FUSE Readdir for directory-locality prefetching.
func (h *Hydrator) PrioritizeDir(dirPath string) {
	if h.tree == nil || h.fetcher == nil {
		return
	}
	h.mu.Lock()
	if _, already := h.p1Dirs[dirPath]; already {
		h.mu.Unlock()
		return
	}
	h.p1Dirs[dirPath] = struct{}{}
	h.mu.Unlock()

	oids := h.tree.DirFileOIDs(dirPath, h.opts.MaxHydrateSize)
	if len(oids) == 0 {
		return
	}
	select {
	case h.p1Ch <- oids:
	default:
		// Non-blocking: drop if P1 queue is saturated; P2 or P0 will still cover them.
	}
}

// StartBackground launches the asynchronous P1/P2 background hydration workers.
func (h *Hydrator) StartBackground() {
	if h.tree == nil || h.fetcher == nil {
		return
	}
	allOIDs := h.tree.AllHydratableOIDs(h.opts.MaxHydrateSize)
	p2Ch := make(chan []string, h.opts.BgWorkers*2)

	// Producer: chunk P2 OIDs into batches.
	h.wg.Add(1)
	go func() {
		defer h.wg.Done()
		defer close(p2Ch)
		for i := 0; i < len(allOIDs); i += h.opts.BgBatchSize {
			end := i + h.opts.BgBatchSize
			if end > len(allOIDs) {
				end = len(allOIDs)
			}
			select {
			case <-h.ctx.Done():
				return
			case p2Ch <- allOIDs[i:end]:
			}
		}
	}()

	// Workers: always drain P1 before pulling from P2.
	for w := 0; w < h.opts.BgWorkers; w++ {
		h.wg.Add(1)
		go func() {
			defer h.wg.Done()
			for {
				// Prioritize P1 first.
				select {
				case <-h.ctx.Done():
					return
				case p1Batch := <-h.p1Ch:
					_ = h.fetchBatch(h.ctx, p1Batch)
					continue
				default:
				}

				select {
				case <-h.ctx.Done():
					return
				case p1Batch := <-h.p1Ch:
					_ = h.fetchBatch(h.ctx, p1Batch)
				case p2Batch, ok := <-p2Ch:
					if !ok {
						// P2 finished; keep serving P1 until shutdown.
						for {
							select {
							case <-h.ctx.Done():
								return
							case p1Batch := <-h.p1Ch:
								_ = h.fetchBatch(h.ctx, p1Batch)
							}
						}
					}
					_ = h.fetchBatch(h.ctx, p2Batch)
				}
			}
		}()
	}
}
