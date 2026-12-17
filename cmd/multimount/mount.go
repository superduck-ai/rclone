package multimount

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/rclone/rclone/cmd/mount2"
	"github.com/rclone/rclone/cmd/mountlib"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config/configmap"
	"github.com/rclone/rclone/internal/gitfs"
	"github.com/rclone/rclone/vfs"
	"github.com/rclone/rclone/vfs/vfscommon"
)

type mountState struct {
	spec      MountSpec
	unmountFn func() error
	stateDir  string
}

type mountFunction func(*vfs.VFS, string, *mountlib.Options) (<-chan error, func() error, string, error)

var (
	mountDirect        mountFunction = mount2.Mount
	mountOverlayFn                   = mountOverlay
	unmountOverlayFn                 = unmountOverlay
	gitBootstrapFn                   = gitfs.Bootstrap
	gitMountReadOnlyFn               = gitfs.MountReadOnly
)

func (spec MountSpec) identifier() string {
	if spec.GitRepo != "" {
		return "git_" + strings.ReplaceAll(strings.Trim(spec.GitRepo, "/"), "/", "_")
	}
	if spec.MemoryStoreID != "" {
		return spec.MemoryStoreID
	}
	return spec.FilesystemID
}

func mountSlug(spec MountSpec) string {
	cleaned := strings.ReplaceAll(spec.Destination, "/", "_")
	cleaned = strings.Trim(cleaned, "_")
	if cleaned == "" {
		cleaned = "root"
	}
	return spec.identifier() + "_" + cleaned
}

func resolveBackend(cfg *MultiMountConfig, spec MountSpec) (string, configmap.Simple) {
	values := configmap.Simple{
		"url":        cfg.ServiceURL,
		"auth_token": spec.AuthToken,
	}
	if spec.MemoryStoreID != "" {
		values["memory_store_id"] = spec.MemoryStoreID
		if spec.BackendCacheTTL != "" {
			values["cache_ttl"] = spec.BackendCacheTTL
		}
		return "rclone-memory", values
	}
	values["filesystem_id"] = spec.FilesystemID
	return "rclone-filestore", values
}

func parseCacheMode(value string) vfscommon.CacheMode {
	switch strings.ToLower(value) {
	case "minimal":
		return vfscommon.CacheModeMinimal
	case "writes":
		return vfscommon.CacheModeWrites
	case "full":
		return vfscommon.CacheModeFull
	default:
		return vfscommon.CacheModeOff
	}
}

func parseDirCacheTime(seconds float64) time.Duration {
	if seconds <= 0 {
		return 5 * time.Minute
	}
	return time.Duration(seconds * float64(time.Second))
}

func parseSizeSuffix(value string) fs.SizeSuffix {
	if value == "" {
		return 0
	}
	var size fs.SizeSuffix
	if err := size.Set(value); err != nil {
		fs.Logf(nil, "invalid size %q, using 0: %v", value, err)
		return 0
	}
	return size
}

func parseFileMode(value string) vfscommon.FileMode {
	mode, err := strconv.ParseUint(value, 8, 32)
	if err != nil {
		fs.Logf(nil, "invalid file mode %q, using 0: %v", value, err)
		return 0
	}
	return vfscommon.FileMode(mode)
}

func startMount(ctx context.Context, cfg *MultiMountConfig, spec MountSpec) (*mountState, error) {
	if spec.GitRepo != "" {
		return startGitMount(ctx, cfg, spec)
	}
	slug := mountSlug(spec)
	stateDir := filepath.Join(cfg.StateDir, slug)
	if err := os.MkdirAll(stateDir, 0o755); err != nil {
		return nil, fmt.Errorf("creating state dir %s: %w", stateDir, err)
	}
	if err := os.MkdirAll(spec.Destination, 0o755); err != nil {
		return nil, fmt.Errorf("creating mount target %s: %w", spec.Destination, err)
	}

	source := spec.Source
	if source == "" {
		source = "/"
	}
	backendName, values := resolveBackend(cfg, spec)
	regInfo, err := fs.Find(backendName)
	if err != nil {
		return nil, fmt.Errorf("finding %s backend: %w", backendName, err)
	}
	backend, err := regInfo.NewFs(ctx, slug, source, values)
	if err != nil {
		return nil, fmt.Errorf("creating backend for %s: %w", spec.Destination, err)
	}

	vfsOpt := vfscommon.Opt
	vfsOpt.ReadOnly = spec.ReadOnly
	vfsOpt.CacheMode = parseCacheMode(spec.VFSCacheMode)
	vfsOpt.CacheMaxSize = parseSizeSuffix(spec.VFSCacheMaxSize)
	duration := parseDirCacheTime(spec.CacheDurationS)
	vfsOpt.DirCacheTime = fs.Duration(duration)
	vfsOpt.CachePollInterval = fs.Duration(duration)
	if spec.MemoryStoreID != "" && !spec.ReadOnly {
		vfsOpt.WriteBack = 0
		vfsOpt.CachePollInterval = vfscommon.Opt.CachePollInterval
	}
	if spec.UID != 0 {
		vfsOpt.UID = spec.UID
	}
	if spec.GID != 0 {
		vfsOpt.GID = spec.GID
	}
	if spec.DirPerms != "" {
		vfsOpt.DirPerms = parseFileMode(spec.DirPerms)
	}
	if spec.FilePerms != "" {
		vfsOpt.FilePerms = parseFileMode(spec.FilePerms)
	}

	vfsInstance := vfs.New(ctx, backend, &vfsOpt)
	mountOpt := mountlib.Options{
		AllowNonEmpty:     true,
		AllowOther:        true,
		AttrTimeout:       fs.Duration(time.Second),
		DeviceName:        fmt.Sprintf("%s:%s:%s", backendName, spec.identifier(), spec.Destination),
		DirectMountStrict: true,
	}
	serveErr, unmountFn, _, err := mountDirect(vfsInstance, spec.Destination, &mountOpt)
	if err != nil {
		vfsInstance.Shutdown()
		return nil, fmt.Errorf("mounting %s: %w", spec.Destination, err)
	}

	go func() {
		if err := <-serveErr; err != nil {
			fs.Logf(nil, "mount %s serve error: %v", spec.Destination, err)
		}
	}()
	go func() {
		entries, err := os.ReadDir(spec.Destination)
		if err != nil {
			fs.Logf(nil, "cache prime for %s: ReadDir returned %v (mount may still be initializing)", spec.Destination, err)
			return
		}
		fs.Logf(nil, "cache primed for %s: %d entries", spec.Destination, len(entries))
	}()

	return &mountState{spec: spec, unmountFn: unmountFn, stateDir: stateDir}, nil
}

func startGitMount(ctx context.Context, cfg *MultiMountConfig, spec MountSpec) (*mountState, error) {
	slug := mountSlug(spec)
	stateDir := filepath.Join(cfg.StateDir, slug)
	if err := os.MkdirAll(stateDir, 0o755); err != nil {
		return nil, fmt.Errorf("creating state dir %s: %w", stateDir, err)
	}
	if err := os.MkdirAll(spec.Destination, 0o755); err != nil {
		return nil, fmt.Errorf("creating mount target %s: %w", spec.Destination, err)
	}

	casDir := spec.GitCASDir
	if casDir == "" {
		casDir = filepath.Join(cfg.StateDir, "git-cas")
	}

	tree, hydrator, err := gitBootstrapFn(ctx, gitfs.BootstrapConfig{
		Repo:             spec.GitRepo,
		Ref:              spec.GitRef,
		APIBaseURL:       spec.GitAPIBase,
		GitBaseURL:       spec.GitBaseURL,
		Token:            spec.AuthToken,
		CASDir:           casDir,
		EnableGitObjects: true,
	})
	if err != nil {
		return nil, fmt.Errorf("bootstrapping git repo %s: %w", spec.GitRepo, err)
	}

	devName := fmt.Sprintf("gitfs:%s:%s", spec.identifier(), spec.Destination)

	if spec.ReadOnly {
		mounted, err := gitMountReadOnlyFn(ctx, gitfs.MountConfig{
			MountPoint:        spec.Destination,
			Tree:              tree,
			Hydrator:          hydrator,
			DeviceName:        devName,
			AllowOther:        true,
			DirectMountStrict: true,
			UID:               spec.UID,
			GID:               spec.GID,
			ExposeGitObjects:  false,
		})
		if err != nil {
			hydrator.Close()
			return nil, fmt.Errorf("mounting read-only gitfs %s: %w", spec.Destination, err)
		}
		hydrator.StartBackground()
		return &mountState{
			spec:      spec,
			unmountFn: mounted.Unmount,
			stateDir:  stateDir,
		}, nil
	}

	lowerDir := filepath.Join(stateDir, "lower")
	upperDir := filepath.Join(stateDir, "upper")
	workDir := filepath.Join(stateDir, "work")
	for _, d := range []string{lowerDir, upperDir, workDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			hydrator.Close()
			return nil, fmt.Errorf("creating overlay dir %s: %w", d, err)
		}
	}

	lowerMounted, err := gitMountReadOnlyFn(ctx, gitfs.MountConfig{
		MountPoint:        lowerDir,
		Tree:              tree,
		Hydrator:          hydrator,
		DeviceName:        devName,
		AllowOther:        true,
		DirectMountStrict: true,
		UID:               spec.UID,
		GID:               spec.GID,
		ExposeGitObjects:  true,
	})
	if err != nil {
		hydrator.Close()
		return nil, fmt.Errorf("mounting lower gitfs %s: %w", lowerDir, err)
	}

	if err := gitfs.InitUpperGitDir(upperDir, tree, gitfs.GitMetaOptions{
		RemoteURL: gitfs.CleanRemoteURL(spec.GitBaseURL, spec.GitRepo),
		Branch:    spec.GitRef,
	}); err != nil {
		_ = lowerMounted.Unmount()
		return nil, fmt.Errorf("initializing upper .git dir %s: %w", upperDir, err)
	}

	if err := mountOverlayFn(lowerDir, upperDir, workDir, spec.Destination); err != nil {
		_ = lowerMounted.Unmount()
		return nil, fmt.Errorf("mounting overlayfs %s: %w", spec.Destination, err)
	}

	hydrator.StartBackground()

	unmountFn := func() error {
		// Strict reverse order: unmount OverlayFS first, then lower read-only gitfs.
		overlayErr := unmountOverlayFn(spec.Destination)
		lowerErr := lowerMounted.Unmount()
		return errors.Join(overlayErr, lowerErr)
	}
	return &mountState{
		spec:      spec,
		unmountFn: unmountFn,
		stateDir:  stateDir,
	}, nil
}
