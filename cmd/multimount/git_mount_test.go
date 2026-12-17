package multimount

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/rclone/rclone/internal/gitfs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLoadConfigGitMountValidation(t *testing.T) {
	writeCfg := func(cfg MultiMountConfig) string {
		t.Helper()
		p := filepath.Join(t.TempDir(), "config.json")
		raw, err := json.Marshal(cfg)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(p, raw, 0o644))
		return p
	}

	t.Run("public git mount needs no service_url or auth_token", func(t *testing.T) {
		p := writeCfg(MultiMountConfig{
			StateDir:  "/tmp/state",
			ReadyFile: "/tmp/ready",
			Mounts: []MountSpec{{
				GitRepo:     "openai/codex",
				GitRef:      "main",
				Destination: "/workspace/codex",
			}},
		})
		cfg, err := loadConfig(p)
		require.NoError(t, err)
		require.Len(t, cfg.Mounts, 1)
		assert.Equal(t, "git_openai_codex", cfg.Mounts[0].identifier())
	})

	t.Run("rejects mount setting both filesystem_id and git_repo", func(t *testing.T) {
		p := writeCfg(MultiMountConfig{
			StateDir:   "/tmp/state",
			ReadyFile:  "/tmp/ready",
			ServiceURL: "http://localhost:9112",
			Mounts: []MountSpec{{
				FilesystemID: "fs-1",
				GitRepo:      "openai/codex",
				Destination:  "/workspace",
				AuthToken:    "tok",
			}},
		})
		_, err := loadConfig(p)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "exactly one")
	})

	t.Run("filestore mount still requires service_url and auth_token", func(t *testing.T) {
		p := writeCfg(MultiMountConfig{
			StateDir:  "/tmp/state",
			ReadyFile: "/tmp/ready",
			Mounts: []MountSpec{{
				FilesystemID: "fs-1",
				Destination:  "/workspace",
				AuthToken:    "tok",
			}},
		})
		_, err := loadConfig(p)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "service_url")
	})
}

func TestStartGitMountOverlayLifecycle(t *testing.T) {
	origBootstrap := gitBootstrapFn
	origMountRO := gitMountReadOnlyFn
	origOverlayMount := mountOverlayFn
	origOverlayUnmount := unmountOverlayFn
	t.Cleanup(func() {
		gitBootstrapFn = origBootstrap
		gitMountReadOnlyFn = origMountRO
		mountOverlayFn = origOverlayMount
		unmountOverlayFn = origOverlayUnmount
	})

	var events []string
	var capturedLower, capturedUpper, capturedWork, capturedTarget string

	commitSHA := strings.Repeat("1", 40)
	treeSHA := strings.Repeat("2", 40)
	blobSHA := strings.Repeat("a", 40)

	gitBootstrapFn = func(_ context.Context, cfg gitfs.BootstrapConfig) (*gitfs.Tree, *gitfs.Hydrator, error) {
		events = append(events, "bootstrap:"+cfg.Repo)
		cas, err := gitfs.NewCAS(cfg.CASDir)
		require.NoError(t, err)
		tree := gitfs.BuildTree(commitSHA, treeSHA, "main", time.Unix(1700000000, 0).UTC(), []gitfs.RawTreeEntry{
			{Path: "README.md", Mode: "100644", Type: "blob", SHA: blobSHA, Size: 5},
		})
		hydrator := gitfs.NewHydrator(cas, tree, nil, gitfs.HydratorOptions{})
		return tree, hydrator, nil
	}

	gitMountReadOnlyFn = func(_ context.Context, cfg gitfs.MountConfig) (*gitfs.MountedFS, error) {
		events = append(events, "mount_lower")
		assert.True(t, cfg.ExposeGitObjects)
		return &gitfs.MountedFS{
			MountPoint: cfg.MountPoint,
			Hydrator:   cfg.Hydrator,
		}, nil
	}

	mountOverlayFn = func(lowerDir, upperDir, workDir, target string) error {
		events = append(events, "mount_overlay")
		capturedLower = lowerDir
		capturedUpper = upperDir
		capturedWork = workDir
		capturedTarget = target
		return nil
	}

	unmountOverlayFn = func(target string) error {
		events = append(events, "unmount_overlay:"+target)
		return nil
	}

	tmp := t.TempDir()
	cfg := &MultiMountConfig{
		StateDir:  filepath.Join(tmp, "state"),
		ReadyFile: filepath.Join(tmp, "ready"),
	}
	dest := filepath.Join(tmp, "repo")
	state, err := startMount(context.Background(), cfg, MountSpec{
		GitRepo:     "acme/demo",
		GitRef:      "main",
		Destination: dest,
	})
	require.NoError(t, err)

	assert.Equal(t, dest, capturedTarget)
	assert.DirExists(t, capturedLower)
	assert.DirExists(t, capturedUpper)
	assert.DirExists(t, capturedWork)
	assert.FileExists(t, filepath.Join(capturedUpper, ".git", "HEAD"))
	assert.FileExists(t, filepath.Join(capturedUpper, ".git", "index"))
	assert.FileExists(t, filepath.Join(capturedUpper, ".git", "config"))

	require.NoError(t, state.unmountFn())
	assert.Equal(t, []string{
		"bootstrap:acme/demo",
		"mount_lower",
		"mount_overlay",
		"unmount_overlay:" + dest,
	}, events)
}

func TestStartGitMountReadOnlySkipsOverlay(t *testing.T) {
	origBootstrap := gitBootstrapFn
	origMountRO := gitMountReadOnlyFn
	origOverlayMount := mountOverlayFn
	t.Cleanup(func() {
		gitBootstrapFn = origBootstrap
		gitMountReadOnlyFn = origMountRO
		mountOverlayFn = origOverlayMount
	})

	overlayCalled := false
	gitBootstrapFn = func(_ context.Context, cfg gitfs.BootstrapConfig) (*gitfs.Tree, *gitfs.Hydrator, error) {
		cas, err := gitfs.NewCAS(cfg.CASDir)
		require.NoError(t, err)
		tree := gitfs.BuildTree(strings.Repeat("1", 40), strings.Repeat("2", 40), "main", time.Unix(1700000000, 0).UTC(), nil)
		return tree, gitfs.NewHydrator(cas, tree, nil, gitfs.HydratorOptions{}), nil
	}
	gitMountReadOnlyFn = func(_ context.Context, cfg gitfs.MountConfig) (*gitfs.MountedFS, error) {
		assert.False(t, cfg.ExposeGitObjects)
		return &gitfs.MountedFS{MountPoint: cfg.MountPoint, Hydrator: cfg.Hydrator}, nil
	}
	mountOverlayFn = func(_, _, _, _ string) error {
		overlayCalled = true
		return nil
	}

	tmp := t.TempDir()
	state, err := startMount(context.Background(), &MultiMountConfig{
		StateDir:  filepath.Join(tmp, "state"),
		ReadyFile: filepath.Join(tmp, "ready"),
	}, MountSpec{
		GitRepo:     "acme/demo",
		Destination: filepath.Join(tmp, "ro-repo"),
		ReadOnly:    true,
	})
	require.NoError(t, err)
	assert.False(t, overlayCalled)
	require.NoError(t, state.unmountFn())
}
