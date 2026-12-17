package gitfs

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func buildSimpleDelta(base, target []byte, copyPrefixLen int) []byte {
	var buf bytes.Buffer
	writeVarint := func(v uint64) {
		for {
			b := byte(v & 0x7f)
			v >>= 7
			if v > 0 {
				b |= 0x80
			}
			buf.WriteByte(b)
			if v == 0 {
				break
			}
		}
	}
	writeVarint(uint64(len(base)))
	writeVarint(uint64(len(target)))

	// Copy prefix from base[0:copyPrefixLen].
	if copyPrefixLen > 0 {
		buf.WriteByte(0x80 | 0x10) // copy with offset=0, 1-byte size
		buf.WriteByte(byte(copyPrefixLen))
	}
	// Insert remaining bytes literally.
	rem := target[copyPrefixLen:]
	for len(rem) > 0 {
		n := len(rem)
		if n > 127 {
			n = 127
		}
		buf.WriteByte(byte(n))
		buf.Write(rem[:n])
		rem = rem[n:]
	}
	return buf.Bytes()
}

func wrapSidebandPack(pack []byte) []byte {
	var resp bytes.Buffer
	resp.WriteString(EncodePktLine("packfile\n"))
	const chunkSize = 1024
	for off := 0; off < len(pack); off += chunkSize {
		end := off + chunkSize
		if end > len(pack) {
			end = len(pack)
		}
		var payload bytes.Buffer
		payload.WriteByte(1) // sideband channel 1 = pack data
		payload.Write(pack[off:end])
		resp.WriteString(EncodePktLine(payload.String()))
	}
	// Also test channel 2 progress message gets ignored cleanly.
	resp.WriteString(EncodePktLine("\x02Counting objects: done.\n"))
	resp.WriteString(pktFlush)
	return resp.Bytes()
}

func TestBuildTreeAndDeterministicInodes(t *testing.T) {
	ts := time.Date(2026, 12, 1, 10, 20, 30, 500, time.UTC)
	entries := []RawTreeEntry{
		{Path: "README.md", Mode: "100644", Type: "blob", SHA: strings.Repeat("a", 40), Size: 12},
		{Path: "scripts/run.sh", Mode: "100755", Type: "blob", SHA: strings.Repeat("b", 40), Size: 42},
		{Path: "link_readme", Mode: "120000", Type: "blob", SHA: strings.Repeat("c", 40), Size: 9},
		{Path: ".gitignore", Mode: "100644", Type: "blob", SHA: strings.Repeat("d", 40), Size: 7},
		{Path: "scripts", Mode: "040000", Type: "tree", SHA: strings.Repeat("e", 40)},
		{Path: "submod", Mode: "160000", Type: "commit", SHA: strings.Repeat("f", 40)},
	}

	commitSHA := strings.Repeat("1", 40)
	treeSHA := strings.Repeat("2", 40)
	tree1 := BuildTree(commitSHA, treeSHA, "main", ts, entries)
	tree2 := BuildTree(commitSHA, treeSHA, "main", ts, entries)

	assert.Equal(t, ts.Truncate(time.Second), tree1.CommitTime)
	assert.Equal(t, uint64(1), tree1.Root.Ino)
	assert.Equal(t, tree1.Files["scripts/run.sh"].Ino, tree2.Files["scripts/run.sh"].Ino)
	assert.Equal(t, uint32(0o100755), tree1.Files["scripts/run.sh"].Mode)
	assert.True(t, tree1.Files["link_readme"].IsSymlink())
	assert.Equal(t, []string{strings.Repeat("c", 40)}, tree1.SymlinkOIDs())
	assert.Equal(t, []string{strings.Repeat("d", 40)}, tree1.GitignoreOIDs())
	assert.True(t, tree1.HasOID(commitSHA))
	assert.True(t, tree1.HasOID(treeSHA))
	assert.True(t, tree1.HasOID(strings.Repeat("e", 40)))
	assert.True(t, tree1.HasOID(strings.Repeat("a", 40)))
	assert.False(t, tree1.HasOID(strings.Repeat("9", 40)))
	assert.Contains(t, tree1.Dirs, "submod")
}

func TestGitHubClientResolveAndTruncatedTree(t *testing.T) {
	commitSHA := strings.Repeat("1", 40)
	rootTreeSHA := strings.Repeat("2", 40)
	subTreeSHA := strings.Repeat("3", 40)
	blobSHA := strings.Repeat("4", 40)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "Bearer test-token", r.Header.Get("Authorization"))
		switch {
		case r.URL.Path == "/repos/acme/demo/commits/main":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"sha": commitSHA,
				"commit": map[string]any{
					"tree":      map[string]any{"sha": rootTreeSHA},
					"committer": map[string]any{"date": "2026-12-01T00:00:00Z"},
				},
			})
		case r.URL.Path == "/repos/acme/demo/git/trees/"+rootTreeSHA && r.URL.Query().Get("recursive") == "1":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"sha":       rootTreeSHA,
				"truncated": true,
				"tree":      []RawTreeEntry{},
			})
		case r.URL.Path == "/repos/acme/demo/git/trees/"+rootTreeSHA:
			_ = json.NewEncoder(w).Encode(map[string]any{
				"sha": rootTreeSHA,
				"tree": []RawTreeEntry{
					{Path: "pkg", Mode: "040000", Type: "tree", SHA: subTreeSHA},
				},
			})
		case r.URL.Path == "/repos/acme/demo/git/trees/"+subTreeSHA:
			_ = json.NewEncoder(w).Encode(map[string]any{
				"sha": subTreeSHA,
				"tree": []RawTreeEntry{
					{Path: "hello.go", Mode: "100644", Type: "blob", SHA: blobSHA, Size: 15},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	client := NewGitHubClient(srv.URL, srv.URL, "test-token", srv.Client())
	info, err := client.ResolveRef(context.Background(), "acme/demo", "main")
	require.NoError(t, err)
	assert.Equal(t, commitSHA, info.CommitSHA)
	assert.Equal(t, rootTreeSHA, info.TreeSHA)

	entries, err := client.FetchTreeRecursive(context.Background(), "acme/demo", rootTreeSHA)
	require.NoError(t, err)
	tree := BuildTree(info.CommitSHA, info.TreeSHA, "main", info.CommitTime, entries)
	require.Contains(t, tree.Files, "pkg/hello.go")
	assert.Equal(t, blobSHA, tree.Files["pkg/hello.go"].OID)
	assert.Equal(t, int64(15), tree.Files["pkg/hello.go"].Size)
}

func TestPackfileUnpackWithOfsAndRefDelta(t *testing.T) {
	baseBlob := []byte("hello world from base blob\n")
	baseOID := ComputeGitOID(TypeBlob, baseBlob)

	ofsTarget := []byte("hello world from ofs_delta blob!\n")
	ofsDelta := buildSimpleDelta(baseBlob, ofsTarget, len("hello world from "))
	ofsOID := ComputeGitOID(TypeBlob, ofsTarget)

	refTarget := []byte("hello world from ref_delta blob!\n")
	refDelta := buildSimpleDelta(baseBlob, refTarget, len("hello world from "))
	refOID := ComputeGitOID(TypeBlob, refTarget)

	// Place REF_DELTA BEFORE its base object to verify out-of-order deferred resolution,
	// and place OFS_DELTA AFTER its base object to verify negative-offset resolution.
	packBytes, err := BuildPackfile([]PackBuildEntry{
		{Type: TypeRefDelta, Data: refDelta, BaseOID: baseOID},
		{Type: TypeBlob, Data: baseBlob},
		{Type: TypeOfsDelta, Data: ofsDelta, BaseIdx: 1},
	})
	require.NoError(t, err)

	var gotProtocolHeader string
	var gotRequestBody string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotProtocolHeader = r.Header.Get("Git-Protocol")
		body, _ := os.ReadFile("/dev/null")
		_ = body
		var b bytes.Buffer
		_, _ = b.ReadFrom(r.Body)
		gotRequestBody = b.String()
		w.Header().Set("Content-Type", "application/x-git-upload-pack-result")
		_, _ = w.Write(wrapSidebandPack(packBytes))
	}))
	defer srv.Close()

	client := NewGitHubClient(srv.URL, srv.URL, "secret-tok", srv.Client())
	got := make(map[string][]byte)
	err = client.FetchPack(
		context.Background(),
		"acme/demo",
		[]string{baseOID, ofsOID, refOID},
		FetchOptions{},
		nil,
		func(objType ObjectType, oid string, payload []byte) error {
			assert.Equal(t, TypeBlob, objType)
			got[oid] = append([]byte(nil), payload...)
			return nil
		},
	)
	require.NoError(t, err)
	assert.Equal(t, "version=2", gotProtocolHeader)
	assert.Contains(t, gotRequestBody, "command=fetch")
	assert.Contains(t, gotRequestBody, "want "+baseOID)
	assert.Equal(t, baseBlob, got[baseOID])
	assert.Equal(t, ofsTarget, got[ofsOID])
	assert.Equal(t, refTarget, got[refOID])
}

func TestCASAtomicAndLazyLooseConversion(t *testing.T) {
	cas, err := NewCAS(t.TempDir())
	require.NoError(t, err)

	content := []byte("package main\nfunc main() {}\n")
	oid := ComputeGitOID(TypeBlob, content)

	// Concurrent writers storing the same blob should succeed without errors.
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			assert.NoError(t, cas.StoreObject(TypeBlob, oid, content))
		}()
	}
	wg.Wait()

	assert.True(t, cas.HasBlob(oid))
	assert.False(t, cas.HasGitObject(oid))

	// Lazy conversion materializes loose git object locally without network.
	loosePath, ok, err := cas.EnsureLooseFromBlob(oid)
	require.NoError(t, err)
	assert.True(t, ok)
	assert.True(t, cas.HasGitObject(oid))

	looseBytes, err := os.ReadFile(loosePath)
	require.NoError(t, err)
	objType, decoded, err := decodeLooseObject(looseBytes)
	require.NoError(t, err)
	assert.Equal(t, TypeBlob, objType)
	assert.Equal(t, content, decoded)

	bt, bd, found := cas.LookupBase(oid)
	assert.True(t, found)
	assert.Equal(t, TypeBlob, bt)
	assert.Equal(t, content, bd)
}

type mockFetcher struct {
	mu          sync.Mutex
	objects     map[string][]byte
	fetchCalls  atomic.Int32
	fetchedOIDs []string
	perObjDelay time.Duration
}

func (m *mockFetcher) FetchObjects(ctx context.Context, oids []string, onObject ObjectCallback) error {
	m.fetchCalls.Add(1)
	m.mu.Lock()
	m.fetchedOIDs = append(m.fetchedOIDs, oids...)
	m.mu.Unlock()

	for _, oid := range oids {
		if m.perObjDelay > 0 {
			select {
			case <-time.After(m.perObjDelay):
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		m.mu.Lock()
		data, ok := m.objects[oid]
		m.mu.Unlock()
		if ok {
			if err := onObject(TypeBlob, oid, data); err != nil {
				return err
			}
		}
	}
	return nil
}

func TestHydratorP0MicroBatchSingleflightAndBackground(t *testing.T) {
	cas, err := NewCAS(t.TempDir())
	require.NoError(t, err)

	blobs := map[string][]byte{
		"a.txt":        []byte("alpha"),
		"b.txt":        []byte("beta"),
		"c.txt":        []byte("gamma"),
		"dir/d.txt":    []byte("delta"),
		"dir/big.bin":  bytes.Repeat([]byte("X"), 1024), // exceeds tiny MaxHydrateSize in test
		".gitignore":   []byte("*.log\n"),
		"sym_to_alpha": []byte("a.txt"),
	}

	rawEntries := make([]RawTreeEntry, 0, len(blobs))
	byOID := make(map[string][]byte)
	oidByPath := make(map[string]string)
	for p, data := range blobs {
		oid := ComputeGitOID(TypeBlob, data)
		byOID[oid] = data
		oidByPath[p] = oid
		mode := "100644"
		if p == "sym_to_alpha" {
			mode = "120000"
		}
		rawEntries = append(rawEntries, RawTreeEntry{
			Path: p,
			Mode: mode,
			Type: "blob",
			SHA:  oid,
			Size: int64(len(data)),
		})
	}

	tree := BuildTree(strings.Repeat("1", 40), strings.Repeat("2", 40), "main", time.Now(), rawEntries)
	fetcher := &mockFetcher{objects: byOID}

	hydrator := NewHydrator(cas, tree, fetcher, HydratorOptions{
		P0BatchWindow:  15 * time.Millisecond,
		P0BatchSize:    32,
		P0Workers:      2,
		BgBatchSize:    16,
		BgWorkers:      2,
		MaxHydrateSize: 512, // skip dir/big.bin during background hydration
	})
	defer hydrator.Close()

	// 1. Metadata prefetch fetches .gitignore and symlink target in one batch.
	require.NoError(t, hydrator.PrefetchMetadata(context.Background()))
	target, loaded := tree.Files["sym_to_alpha"].SymlinkTarget()
	assert.True(t, loaded)
	assert.Equal(t, "a.txt", target)
	assert.True(t, cas.HasBlob(oidByPath[".gitignore"]))

	// 2. Concurrent P0 misses for a.txt and b.txt should coalesce into a single micro-batch.
	callsBefore := fetcher.fetchCalls.Load()
	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		pathKey := "a.txt"
		if i%2 == 1 {
			pathKey = "b.txt"
		}
		wg.Add(1)
		go func(k string) {
			defer wg.Done()
			p, err := hydrator.EnsureBlob(context.Background(), oidByPath[k])
			require.NoError(t, err)
			got, err := os.ReadFile(p)
			require.NoError(t, err)
			assert.Equal(t, blobs[k], got)
		}(pathKey)
	}
	wg.Wait()
	assert.Equal(t, int32(1), fetcher.fetchCalls.Load()-callsBefore, "concurrent misses should coalesce into 1 P0 batch")

	// 3. Start background P1/P2 hydration: c.txt and dir/d.txt should hydrate, dir/big.bin skipped.
	hydrator.PrioritizeDir("dir")
	hydrator.StartBackground()

	require.Eventually(t, func() bool {
		return cas.HasBlob(oidByPath["c.txt"]) && cas.HasBlob(oidByPath["dir/d.txt"])
	}, 2*time.Second, 10*time.Millisecond)
	assert.False(t, cas.HasBlob(oidByPath["dir/big.bin"]), "oversized blob should remain lazy")

	// On-demand P0 can still fetch dir/big.bin when explicitly requested.
	p, err := hydrator.EnsureBlob(context.Background(), oidByPath["dir/big.bin"])
	require.NoError(t, err)
	gotBig, err := os.ReadFile(p)
	require.NoError(t, err)
	assert.Equal(t, blobs["dir/big.bin"], gotBig)
}

func TestInitUpperGitDirAndGitIndexFormat(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git binary not found")
	}

	ts := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	readmeData := []byte("# Demo Repo\n")
	scriptData := []byte("#!/bin/sh\necho ok\n")
	readmeOID := ComputeGitOID(TypeBlob, readmeData)
	scriptOID := ComputeGitOID(TypeBlob, scriptData)

	treeOID, treePayload, err := BuildTreeObject([]TreeObjectEntry{
		{Mode: "100644", Name: "README.md", OID: readmeOID},
		{Mode: "100755", Name: "run.sh", OID: scriptOID},
	})
	require.NoError(t, err)
	commitOID, commitPayload := BuildCommitObject(treeOID, "Dev", "dev@example.com", "init", ts)

	tree := BuildTree(commitOID, treeOID, "main", ts, []RawTreeEntry{
		{Path: "README.md", Mode: "100644", Type: "blob", SHA: readmeOID, Size: int64(len(readmeData))},
		{Path: "run.sh", Mode: "100755", Type: "blob", SHA: scriptOID, Size: int64(len(scriptData))},
	})

	workDir := t.TempDir()
	require.NoError(t, InitUpperGitDir(workDir, tree, GitMetaOptions{
		RemoteURL: "https://github.com/acme/demo.git",
		Branch:    "main",
	}))

	// Write commit + tree objects into workDir/.git/objects so `git` can verify everything.
	cas, err := NewCAS(t.TempDir())
	require.NoError(t, err)
	require.NoError(t, cas.StoreObject(TypeCommit, commitOID, commitPayload))
	require.NoError(t, cas.StoreObject(TypeTree, treeOID, treePayload))
	for _, oid := range []string{commitOID, treeOID} {
		data, err := os.ReadFile(cas.GitObjectPath(oid))
		require.NoError(t, err)
		dst := filepath.Join(workDir, ".git", "objects", oid[:2], oid[2:])
		require.NoError(t, os.MkdirAll(filepath.Dir(dst), 0o755))
		require.NoError(t, os.WriteFile(dst, data, 0o444))
	}

	// Verify git accepts our synthesized .git/index verbatim via `git ls-files --stage`.
	cmd := exec.Command("git", "-C", workDir, "ls-files", "--stage")
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "git ls-files failed: %s", string(out))
	lines := strings.TrimSpace(string(out))
	assert.Contains(t, lines, "100644 "+readmeOID+" 0\tREADME.md")
	assert.Contains(t, lines, "100755 "+scriptOID+" 0\trun.sh")

	// Verify git rev-parse HEAD resolves to our commit OID on branch main.
	headOut, err := exec.Command("git", "-C", workDir, "rev-parse", "HEAD").CombinedOutput()
	require.NoError(t, err, string(headOut))
	assert.Equal(t, commitOID, strings.TrimSpace(string(headOut)))

	// Verify TREE cache-tree extension is valid and `git write-tree` matches treeOID verbatim.
	wtOut, err := exec.Command("git", "-C", workDir, "write-tree").CombinedOutput()
	require.NoError(t, err, "git write-tree failed: %s", string(wtOut))
	assert.Equal(t, treeOID, strings.TrimSpace(string(wtOut)))
}

func TestWriteGitIndexNestedCacheTreeExtension(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git binary not found")
	}

	ts := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	aData := []byte("file a\n")
	bData := []byte("file b\n")
	aOID := ComputeGitOID(TypeBlob, aData)
	bOID := ComputeGitOID(TypeBlob, bData)

	subTreeOID, subTreePayload, err := BuildTreeObject([]TreeObjectEntry{
		{Mode: "100644", Name: "b.txt", OID: bOID},
	})
	require.NoError(t, err)
	rootTreeOID, rootTreePayload, err := BuildTreeObject([]TreeObjectEntry{
		{Mode: "100644", Name: "a.txt", OID: aOID},
		{Mode: "40000", Name: "sub", OID: subTreeOID, IsDir: true},
	})
	require.NoError(t, err)
	commitOID, commitPayload := BuildCommitObject(rootTreeOID, "Dev", "dev@example.com", "nested", ts)

	tree := BuildTree(commitOID, rootTreeOID, "main", ts, []RawTreeEntry{
		{Path: "a.txt", Mode: "100644", Type: "blob", SHA: aOID, Size: int64(len(aData))},
		{Path: "sub", Mode: "040000", Type: "tree", SHA: subTreeOID},
		{Path: "sub/b.txt", Mode: "100644", Type: "blob", SHA: bOID, Size: int64(len(bData))},
	})

	workDir := t.TempDir()
	require.NoError(t, InitUpperGitDir(workDir, tree, GitMetaOptions{Branch: "main"}))

	// Check raw index file contains the TREE extension signature.
	rawIndex, err := os.ReadFile(filepath.Join(workDir, ".git", "index"))
	require.NoError(t, err)
	assert.Contains(t, string(rawIndex), "TREE")

	// Write only commit + tree objects (no blobs!) and verify `git write-tree` succeeds
	// purely via the TREE cache-tree extension without needing any blob objects on disk.
	cas, err := NewCAS(t.TempDir())
	require.NoError(t, err)
	require.NoError(t, cas.StoreObject(TypeCommit, commitOID, commitPayload))
	require.NoError(t, cas.StoreObject(TypeTree, rootTreeOID, rootTreePayload))
	require.NoError(t, cas.StoreObject(TypeTree, subTreeOID, subTreePayload))
	for _, oid := range []string{commitOID, rootTreeOID, subTreeOID} {
		data, err := os.ReadFile(cas.GitObjectPath(oid))
		require.NoError(t, err)
		dst := filepath.Join(workDir, ".git", "objects", oid[:2], oid[2:])
		require.NoError(t, os.MkdirAll(filepath.Dir(dst), 0o755))
		require.NoError(t, os.WriteFile(dst, data, 0o444))
	}

	wtOut, err := exec.Command("git", "-C", workDir, "write-tree").CombinedOutput()
	require.NoError(t, err, "git write-tree with TREE extension failed: %s", string(wtOut))
	assert.Equal(t, rootTreeOID, strings.TrimSpace(string(wtOut)))
}

func TestBootstrapWarmTreeCacheZeroAPICalls(t *testing.T) {
	ts := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	readmeData := []byte("hello\n")
	readmeOID := ComputeGitOID(TypeBlob, readmeData)
	treeOID, treePayload, err := BuildTreeObject([]TreeObjectEntry{
		{Mode: "100644", Name: "README.md", OID: readmeOID},
	})
	require.NoError(t, err)
	commitOID, commitPayload := BuildCommitObject(treeOID, "Dev", "dev@example.com", "init", ts)

	var apiCalls atomic.Int32
	var restCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		apiCalls.Add(1)
		switch {
		case strings.HasPrefix(r.URL.Path, "/repos/acme/demo/commits/"):
			restCalls.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"sha": commitOID,
				"commit": map[string]any{
					"tree":      map[string]any{"sha": treeOID},
					"committer": map[string]any{"date": ts.Format(time.RFC3339)},
				},
			})
		case r.URL.Path == "/repos/acme/demo/git/trees/"+treeOID || r.URL.Path == "/repos/acme/demo/git/trees/"+commitOID:
			restCalls.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"sha":       treeOID,
				"truncated": false,
				"tree": []RawTreeEntry{
					{Path: "README.md", Mode: "100644", Type: "blob", SHA: readmeOID, Size: int64(len(readmeData))},
				},
			})
		case r.URL.Path == "/acme/demo.git/git-upload-pack":
			var reqBuf bytes.Buffer
			_, _ = reqBuf.ReadFrom(r.Body)
			if strings.Contains(reqBuf.String(), "command=ls-refs") {
				_, _ = w.Write([]byte(EncodePktLine(commitOID+" refs/heads/main\n") + pktFlush))
				return
			}
			packBytes, err := BuildPackfile([]PackBuildEntry{
				{Type: TypeCommit, Data: commitPayload},
				{Type: TypeTree, Data: treePayload},
			})
			require.NoError(t, err)
			_, _ = w.Write(wrapSidebandPack(packBytes))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	casDir := t.TempDir()
	// Cold start: ls-refs + parallel (tree JSON + commit/tree packfile) — zero ResolveRef REST calls!
	tree1, h1, err := Bootstrap(context.Background(), BootstrapConfig{
		Repo:             "acme/demo",
		Ref:              "main",
		APIBaseURL:       srv.URL,
		GitBaseURL:       srv.URL,
		CASDir:           casDir,
		EnableGitObjects: true,
	})
	require.NoError(t, err)
	h1.Close()
	assert.Equal(t, commitOID, tree1.CommitSHA)
	assert.Equal(t, int32(3), apiCalls.Load())
	assert.Equal(t, int32(1), restCalls.Load(), "cold start should only make 1 REST call (Trees API)")

	// Warm start with exact commit SHA: 0 HTTP calls!
	callsBeforeWarmSHA := apiCalls.Load()
	tree2, h2, err := Bootstrap(context.Background(), BootstrapConfig{
		Repo:             "acme/demo",
		Ref:              commitOID,
		APIBaseURL:       srv.URL,
		GitBaseURL:       srv.URL,
		CASDir:           casDir,
		EnableGitObjects: true,
	})
	require.NoError(t, err)
	h2.Close()
	assert.Equal(t, commitOID, tree2.CommitSHA)
	assert.Equal(t, callsBeforeWarmSHA, apiCalls.Load(), "warm SHA bootstrap must make zero HTTP requests")

	// Warm start with branch name: only 1 Git v2 ls-refs call and 0 REST API calls!
	callsBeforeWarmBranch := apiCalls.Load()
	restBeforeWarmBranch := restCalls.Load()
	_, h3, err := Bootstrap(context.Background(), BootstrapConfig{
		Repo:             "acme/demo",
		Ref:              "main",
		APIBaseURL:       srv.URL,
		GitBaseURL:       srv.URL,
		CASDir:           casDir,
		EnableGitObjects: true,
	})
	require.NoError(t, err)
	h3.Close()
	assert.Equal(t, callsBeforeWarmBranch+1, apiCalls.Load(), "warm branch bootstrap must only call ls-refs")
	assert.Equal(t, restBeforeWarmBranch, restCalls.Load(), "warm branch bootstrap must use 0 REST API calls")
}

func TestIndexPackfileGitVerifyPack(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git binary not found")
	}

	ts := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	baseBlob := []byte("hello world base content\n")
	baseOID := ComputeGitOID(TypeBlob, baseBlob)
	deltaTarget := []byte("hello world delta content!\n")
	deltaPayload := buildSimpleDelta(baseBlob, deltaTarget, len("hello world "))
	deltaOID := ComputeGitOID(TypeBlob, deltaTarget)

	treeOID, treePayload, err := BuildTreeObject([]TreeObjectEntry{
		{Mode: "100644", Name: "base.txt", OID: baseOID},
		{Mode: "100644", Name: "delta.txt", OID: deltaOID},
	})
	require.NoError(t, err)
	commitOID, commitPayload := BuildCommitObject(treeOID, "Dev", "dev@example.com", "pack idx test", ts)

	packBytes, err := BuildPackfile([]PackBuildEntry{
		{Type: TypeCommit, Data: commitPayload},
		{Type: TypeTree, Data: treePayload},
		{Type: TypeBlob, Data: baseBlob},
		{Type: TypeOfsDelta, Data: deltaPayload, BaseIdx: 2},
	})
	require.NoError(t, err)

	idxBytes, packSHA, commitInfo, err := IndexPackfile(packBytes, nil)
	require.NoError(t, err)
	require.NotNil(t, commitInfo)
	assert.Equal(t, commitOID, commitInfo.CommitSHA)
	assert.Equal(t, treeOID, commitInfo.TreeSHA)
	assert.Equal(t, ts, commitInfo.CommitTime)

	dir := t.TempDir()
	packPath := filepath.Join(dir, "pack-"+packSHA+".pack")
	idxPath := filepath.Join(dir, "pack-"+packSHA+".idx")
	require.NoError(t, os.WriteFile(packPath, packBytes, 0o444))
	require.NoError(t, os.WriteFile(idxPath, idxBytes, 0o444))

	// Validate our generated .idx against real `git verify-pack -v`.
	out, err := exec.Command("git", "verify-pack", "-v", idxPath).CombinedOutput()
	require.NoError(t, err, "git verify-pack failed: %s", string(out))
	assert.Contains(t, string(out), commitOID)
	assert.Contains(t, string(out), treeOID)
	assert.Contains(t, string(out), deltaOID)
}
