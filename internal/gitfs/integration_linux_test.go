//go:build linux

package gitfs

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

// TestLinuxFUSEOverlayNativeGitEndToEnd mounts a real read-only gitfs FUSE filesystem
// layered beneath Linux OverlayFS and exercises:
//   - zero-blob-fetch `git status`
//   - on-demand P0 file reads, symlinks, and executable bits
//   - CoW writes via OverlayFS + native `git diff` + `git add` + `git commit`
//   - strict reverse-order unmount
//
// Run inside OrbStack/Docker with:
//
//	docker run --rm --cap-add SYS_ADMIN --device /dev/fuse --security-opt apparmor=unconfined ...
func TestLinuxFUSEOverlayNativeGitEndToEnd(t *testing.T) {
	if _, err := os.Stat("/dev/fuse"); err != nil {
		t.Skip("/dev/fuse not available")
	}
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git binary not available")
	}

	// Mount a tmpfs scratch root so OverlayFS upperdir/workdir are never on top of Docker's overlayfs rootfs.
	scratch := t.TempDir()
	if err := unix.Mount("tmpfs", scratch, "tmpfs", 0, "size=64m"); err != nil {
		t.Skipf("cannot mount tmpfs (needs CAP_SYS_ADMIN): %v", err)
	}
	t.Cleanup(func() { _ = unix.Unmount(scratch, 0) })

	ts := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	files := map[string]struct {
		mode string
		data []byte
	}{
		".gitignore":     {mode: "100644", data: []byte("*.tmp\n")},
		"README.md":      {mode: "100644", data: []byte("# Hello GitFS\nLine 2\n")},
		"run.sh":         {mode: "100755", data: []byte("#!/bin/sh\necho ok\n")},
		"link_readme":    {mode: "120000", data: []byte("README.md")},
		"untouched.txt":  {mode: "100644", data: []byte("never downloaded on git status\n")},
	}

	allObjects := make(map[string]struct {
		objType ObjectType
		data    []byte
	})
	treeEntries := make([]TreeObjectEntry, 0, len(files))
	rawEntries := make([]RawTreeEntry, 0, len(files))
	oidByName := make(map[string]string)

	for name, f := range files {
		oid := ComputeGitOID(TypeBlob, f.data)
		oidByName[name] = oid
		allObjects[oid] = struct {
			objType ObjectType
			data    []byte
		}{objType: TypeBlob, data: f.data}
		treeEntries = append(treeEntries, TreeObjectEntry{Mode: f.mode, Name: name, OID: oid})
		rawEntries = append(rawEntries, RawTreeEntry{
			Path: name, Mode: f.mode, Type: "blob", SHA: oid, Size: int64(len(f.data)),
		})
	}

	treeOID, treePayload, err := BuildTreeObject(treeEntries)
	require.NoError(t, err)
	allObjects[treeOID] = struct {
		objType ObjectType
		data    []byte
	}{objType: TypeTree, data: treePayload}

	commitOID, commitPayload := BuildCommitObject(treeOID, "Tester", "test@example.com", "initial commit", ts)
	allObjects[commitOID] = struct {
		objType ObjectType
		data    []byte
	}{objType: TypeCommit, data: commitPayload}

	var fetchMu sync.Mutex
	requestedOIDs := make(map[string]int)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/repos/acme/demo/commits/main":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"sha": commitOID,
				"commit": map[string]any{
					"tree":      map[string]any{"sha": treeOID},
					"committer": map[string]any{"date": ts.Format(time.RFC3339)},
				},
			})
		case r.URL.Path == "/repos/acme/demo/git/trees/"+treeOID:
			_ = json.NewEncoder(w).Encode(map[string]any{
				"sha":       treeOID,
				"truncated": false,
				"tree":      rawEntries,
			})
		case r.URL.Path == "/acme/demo.git/git-upload-pack":
			var reqBuf bytes.Buffer
			_, _ = reqBuf.ReadFrom(r.Body)
			reqStr := reqBuf.String()

			var packEntries []PackBuildEntry
			isBlobless := strings.Contains(reqStr, "filter blob:none")
			for _, line := range strings.Split(reqStr, "\n") {
				idx := strings.Index(line, "want ")
				if idx < 0 {
					continue
				}
				oid := strings.TrimSpace(line[idx+5:])
				fetchMu.Lock()
				requestedOIDs[oid]++
				fetchMu.Unlock()
				if oid == commitOID && isBlobless {
					packEntries = append(packEntries,
						PackBuildEntry{Type: TypeCommit, Data: commitPayload},
						PackBuildEntry{Type: TypeTree, Data: treePayload},
					)
					continue
				}
				if obj, ok := allObjects[oid]; ok {
					packEntries = append(packEntries, PackBuildEntry{Type: obj.objType, Data: obj.data})
				}
			}
			packBytes, err := BuildPackfile(packEntries)
			require.NoError(t, err)
			w.Header().Set("Content-Type", "application/x-git-upload-pack-result")
			_, _ = w.Write(wrapSidebandPack(packBytes))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	casDir := filepath.Join(scratch, "cas")
	lowerDir := filepath.Join(scratch, "lower")
	upperDir := filepath.Join(scratch, "upper")
	workDir := filepath.Join(scratch, "work")
	destDir := filepath.Join(scratch, "workspace")
	for _, d := range []string{lowerDir, upperDir, workDir, destDir} {
		require.NoError(t, os.MkdirAll(d, 0o755))
	}

	ctx := context.Background()
	tree, hydrator, err := Bootstrap(ctx, BootstrapConfig{
		Repo:             "acme/demo",
		Ref:              "main",
		APIBaseURL:       srv.URL,
		GitBaseURL:       srv.URL,
		CASDir:           casDir,
		EnableGitObjects: true,
	})
	require.NoError(t, err)

	mounted, err := MountReadOnly(ctx, MountConfig{
		MountPoint:        lowerDir,
		Tree:              tree,
		Hydrator:          hydrator,
		DeviceName:        "gitfs-e2e-test",
		AllowOther:        false,
		DirectMountStrict: true,
		ExposeGitObjects:  true,
	})
	require.NoError(t, err)

	require.NoError(t, InitUpperGitDir(upperDir, tree, GitMetaOptions{
		RemoteURL: "https://github.com/acme/demo.git",
		Branch:    "main",
	}))

	opts := fmt.Sprintf("lowerdir=%s,upperdir=%s,workdir=%s,index=off,metacopy=off", lowerDir, upperDir, workDir)
	if err := unix.Mount("overlay", destDir, "overlay", 0, opts); err != nil {
		_ = mounted.Unmount()
		t.Skipf("overlay mount failed in this environment: %v", err)
	}
	t.Cleanup(func() {
		assert.NoError(t, unix.Unmount(destDir, 0))
		assert.NoError(t, mounted.Unmount())
	})

	runGit := func(args ...string) string {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-C", destDir}, args...)...)
		cmd.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=Agent",
			"GIT_AUTHOR_EMAIL=agent@example.com",
			"GIT_COMMITTER_NAME=Agent",
			"GIT_COMMITTER_EMAIL=agent@example.com",
		)
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, "git %v failed: %s", args, string(out))
		return string(out)
	}

	// 1. `git status --porcelain` must report clean WITHOUT downloading untouched.txt or README.md!
	status := strings.TrimSpace(runGit("status", "--porcelain"))
	assert.Empty(t, status)
	fetchMu.Lock()
	assert.Equal(t, 0, requestedOIDs[oidByName["untouched.txt"]], "git status must not download untouched blobs")
	assert.Equal(t, 0, requestedOIDs[oidByName["README.md"]], "git status must not download README.md")
	fetchMu.Unlock()

	// 2. Symlink and executable permissions work natively.
	linkTarget, err := os.Readlink(filepath.Join(destDir, "link_readme"))
	require.NoError(t, err)
	assert.Equal(t, "README.md", linkTarget)

	st, err := os.Stat(filepath.Join(destDir, "run.sh"))
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o755), st.Mode().Perm())

	// 3. CoW write to README.md via OverlayFS + native `git diff`.
	readmePath := filepath.Join(destDir, "README.md")
	require.NoError(t, os.WriteFile(readmePath, []byte("# Hello GitFS\nLine 2 edited\n"), 0o644))
	diffOut := runGit("diff")
	assert.Contains(t, diffOut, "-Line 2")
	assert.Contains(t, diffOut, "+Line 2 edited")

	// untouched.txt should STILL not have been downloaded!
	fetchMu.Lock()
	assert.Equal(t, 0, requestedOIDs[oidByName["untouched.txt"]])
	fetchMu.Unlock()

	// 4. Create new file + `git add` + `git commit` natively in OverlayFS upperdir.
	require.NoError(t, os.WriteFile(filepath.Join(destDir, "newfile.txt"), []byte("created in sandbox\n"), 0o644))
	runGit("add", "README.md", "newfile.txt")
	runGit("commit", "-m", "sandbox edit")

	statusAfterCommit := strings.TrimSpace(runGit("status", "--porcelain"))
	assert.Empty(t, statusAfterCommit)
	logOut := runGit("log", "-n", "2", "--oneline")
	assert.Contains(t, logOut, "sandbox edit")
	assert.Contains(t, logOut, "initial commit")

	// Verify brand-new blob OID was NEVER requested from the remote server.
	newBlobOID := ComputeGitOID(TypeBlob, []byte("created in sandbox\n"))
	fetchMu.Lock()
	assert.Equal(t, 0, requestedOIDs[newBlobOID], "new local object must not trigger remote fetch")
	fetchMu.Unlock()
}
