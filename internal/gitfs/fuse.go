package gitfs

import (
	"context"
	"fmt"
	"hash/fnv"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
)

const (
	// High reserved inode namespace for virtual .git/objects nodes so they never
	// collide with monotonic working-tree inodes (1..tree.NextIno).
	gitMetaBaseIno    uint64 = 1 << 60
	gitDirIno         uint64 = gitMetaBaseIno + 1
	gitObjectsDirIno  uint64 = gitMetaBaseIno + 2
	gitPackDirIno     uint64 = gitMetaBaseIno + 3
	gitPackFileIno    uint64 = gitMetaBaseIno + 4
	gitPackIdxIno     uint64 = gitMetaBaseIno + 5
	gitFanoutBaseIno  uint64 = gitMetaBaseIno + 10
	gitObjectBaseIno  uint64 = gitMetaBaseIno + 1000
	defaultCacheTTL          = 24 * time.Hour
	defaultMaxRead           = 1024 * 1024
)

// MountConfig configures a read-only gitfs FUSE mount.
type MountConfig struct {
	MountPoint        string
	Tree              *Tree
	Hydrator          *Hydrator
	DeviceName        string
	AllowOther        bool
	DirectMountStrict bool
	UID               uint32
	GID               uint32
	ExposeGitObjects  bool // Expose virtual .git/objects/<xx>/<yyyy> for OverlayFS native git support
}

// MountedFS represents a live read-only gitfs FUSE mount.
type MountedFS struct {
	Server     *fuse.Server
	MountPoint string
	Hydrator   *Hydrator
}

// Unmount stops background hydration and unmounts the FUSE filesystem.
func (m *MountedFS) Unmount() error {
	if m.Hydrator != nil {
		m.Hydrator.Close()
	}
	if m.Server != nil {
		return m.Server.Unmount()
	}
	return nil
}

// MountReadOnly mounts the immutable Git tree as a read-only go-fuse/v2 filesystem.
// Designed to serve as the lowerdir beneath Linux OverlayFS or standalone read-only.
func MountReadOnly(ctx context.Context, cfg MountConfig) (*MountedFS, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if cfg.Tree == nil {
		return nil, fmt.Errorf("gitfs: Tree is required")
	}
	if cfg.Hydrator == nil {
		return nil, fmt.Errorf("gitfs: Hydrator is required")
	}
	if err := os.MkdirAll(cfg.MountPoint, 0o755); err != nil {
		return nil, fmt.Errorf("gitfs: create mountpoint %s: %w", cfg.MountPoint, err)
	}

	shared := &gitFSState{
		tree:             cfg.Tree,
		hydrator:         cfg.Hydrator,
		uid:              cfg.UID,
		gid:              cfg.GID,
		exposeGitObjects: cfg.ExposeGitObjects,
	}
	root := &gitDirNode{
		state:  shared,
		dir:    cfg.Tree.Root,
		isRoot: true,
	}

	ttl := defaultCacheTTL
	devName := cfg.DeviceName
	if devName == "" {
		devName = "gitfs"
	}

	opts := &fs.Options{
		MountOptions: fuse.MountOptions{
			Name:                     devName,
			FsName:                   devName,
			AllowOther:               cfg.AllowOther,
			DisableReadDirPlus:       false, // Enabled for fast ripgrep / find traversal.
			EnableSymlinkCaching:     true,  // Immutable symlinks cached directly in kernel.
			ExplicitDataCacheControl: true,  // Prevent spurious kernel page-cache invalidations.
			MaxStackDepth:            1,     // Keep at 1 so FUSE_PASSTHROUGH (0->1) still stacks under OverlayFS (1->2 <= FILESYSTEM_MAX_STACK_DEPTH).
			MaxWrite:                 defaultMaxRead,
			DirectMount:              cfg.DirectMountStrict,
			DirectMountStrict:        cfg.DirectMountStrict,
			Options:                  []string{"ro"},
		},
		EntryTimeout: &ttl,
		AttrTimeout:  &ttl,
		UID:          cfg.UID,
		GID:          cfg.GID,
		RootStableAttr: &fs.StableAttr{
			Mode: syscall.S_IFDIR,
			Ino:  cfg.Tree.Root.Ino,
		},
	}

	server, err := fs.Mount(cfg.MountPoint, root, opts)
	if err != nil {
		return nil, fmt.Errorf("gitfs: fuse mount %s: %w", cfg.MountPoint, err)
	}

	waitDone := make(chan error, 1)
	go func() {
		waitDone <- server.WaitMount()
	}()
	select {
	case err = <-waitDone:
	case <-ctx.Done():
		_ = server.Unmount()
		return nil, ctx.Err()
	}
	if err != nil {
		_ = server.Unmount()
		return nil, fmt.Errorf("gitfs: wait mount %s: %w", cfg.MountPoint, err)
	}

	return &MountedFS{
		Server:     server,
		MountPoint: cfg.MountPoint,
		Hydrator:   cfg.Hydrator,
	}, nil
}

type gitFSState struct {
	tree             *Tree
	hydrator         *Hydrator
	uid              uint32
	gid              uint32
	exposeGitObjects bool
}

func (s *gitFSState) fillAttr(out *fuse.Attr, ino uint64, mode uint32, size uint64) {
	out.Ino = ino
	out.Mode = mode
	out.Size = size
	out.Uid = s.uid
	out.Gid = s.gid
	ts := s.tree.CommitTime
	out.SetTimes(&ts, &ts, &ts)
	if mode&syscall.S_IFMT == syscall.S_IFDIR {
		out.Nlink = 2
	} else {
		out.Nlink = 1
	}
}

// gitDirNode represents a read-only directory from the Git tree.
type gitDirNode struct {
	fs.Inode
	state  *gitFSState
	dir    *DirNode
	isRoot bool
}

var (
	_ fs.NodeGetattrer = (*gitDirNode)(nil)
	_ fs.NodeLookuper  = (*gitDirNode)(nil)
	_ fs.NodeReaddirer = (*gitDirNode)(nil)
)

func (n *gitDirNode) Getattr(_ context.Context, _ fs.FileHandle, out *fuse.AttrOut) syscall.Errno {
	n.state.fillAttr(&out.Attr, n.dir.Ino, syscall.S_IFDIR|0o755, 0)
	return 0
}

func (n *gitDirNode) Lookup(ctx context.Context, name string, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	if n.isRoot && name == ".git" && n.state.exposeGitObjects {
		child := &gitMetaDirNode{state: n.state}
		n.state.fillAttr(&out.Attr, gitDirIno, syscall.S_IFDIR|0o755, 0)
		return n.NewInode(ctx, child, fs.StableAttr{Mode: syscall.S_IFDIR, Ino: gitDirIno}), 0
	}

	entry, ok := n.dir.Children[name]
	if !ok {
		return nil, syscall.ENOENT
	}
	if entry.IsDir {
		child := &gitDirNode{state: n.state, dir: entry.Dir}
		n.state.fillAttr(&out.Attr, entry.Dir.Ino, syscall.S_IFDIR|0o755, 0)
		return n.NewInode(ctx, child, fs.StableAttr{Mode: syscall.S_IFDIR, Ino: entry.Dir.Ino}), 0
	}
	if entry.File.IsSymlink() {
		child := &gitSymlinkNode{state: n.state, file: entry.File}
		n.state.fillAttr(&out.Attr, entry.File.Ino, syscall.S_IFLNK|0o777, uint64(entry.File.Size))
		return n.NewInode(ctx, child, fs.StableAttr{Mode: syscall.S_IFLNK, Ino: entry.File.Ino}), 0
	}
	child := &gitFileNode{state: n.state, file: entry.File}
	n.state.fillAttr(&out.Attr, entry.File.Ino, entry.File.Mode, uint64(entry.File.Size))
	return n.NewInode(ctx, child, fs.StableAttr{Mode: syscall.S_IFREG, Ino: entry.File.Ino}), 0
}

func (n *gitDirNode) Readdir(_ context.Context) (fs.DirStream, syscall.Errno) {
	// Trigger non-blocking P1 directory-locality prefetching for files in this directory.
	n.state.hydrator.PrioritizeDir(n.dir.Path)

	entries := make([]fuse.DirEntry, 0, len(n.dir.SortedNames)+1)
	if n.isRoot && n.state.exposeGitObjects {
		entries = append(entries, fuse.DirEntry{
			Name: ".git",
			Ino:  gitDirIno,
			Mode: syscall.S_IFDIR,
		})
	}
	for _, name := range n.dir.SortedNames {
		child := n.dir.Children[name]
		if child.IsDir {
			entries = append(entries, fuse.DirEntry{
				Name: name,
				Ino:  child.Dir.Ino,
				Mode: syscall.S_IFDIR,
			})
			continue
		}
		mode := uint32(syscall.S_IFREG)
		if child.File.IsSymlink() {
			mode = syscall.S_IFLNK
		}
		entries = append(entries, fuse.DirEntry{
			Name: name,
			Ino:  child.File.Ino,
			Mode: mode,
		})
	}
	return fs.NewListDirStream(entries), 0
}

// gitFileNode represents a read-only regular file backed by CAS + lazy hydration.
type gitFileNode struct {
	fs.Inode
	state *gitFSState
	file  *FileEntry
}

var (
	_ fs.NodeGetattrer = (*gitFileNode)(nil)
	_ fs.NodeOpener    = (*gitFileNode)(nil)
)

func (n *gitFileNode) Getattr(_ context.Context, _ fs.FileHandle, out *fuse.AttrOut) syscall.Errno {
	n.state.fillAttr(&out.Attr, n.file.Ino, n.file.Mode, uint64(n.file.Size))
	return 0
}

func (n *gitFileNode) Open(ctx context.Context, flags uint32) (fs.FileHandle, uint32, syscall.Errno) {
	if flags&(syscall.O_WRONLY|syscall.O_RDWR|syscall.O_APPEND|syscall.O_TRUNC) != 0 {
		return nil, 0, syscall.EROFS
	}
	casPath, err := n.state.hydrator.EnsureBlob(ctx, n.file.OID)
	if err != nil {
		return nil, 0, syscall.EIO
	}
	fd, err := syscall.Open(casPath, syscall.O_RDONLY, 0)
	if err != nil {
		return nil, 0, fs.ToErrno(err)
	}
	return fs.NewLoopbackFile(fd), fuse.FOPEN_KEEP_CACHE, 0
}

// gitSymlinkNode represents a read-only Git symbolic link (mode 120000).
type gitSymlinkNode struct {
	fs.Inode
	state *gitFSState
	file  *FileEntry
}

var (
	_ fs.NodeGetattrer  = (*gitSymlinkNode)(nil)
	_ fs.NodeReadlinker = (*gitSymlinkNode)(nil)
)

func (n *gitSymlinkNode) Getattr(_ context.Context, _ fs.FileHandle, out *fuse.AttrOut) syscall.Errno {
	n.state.fillAttr(&out.Attr, n.file.Ino, syscall.S_IFLNK|0o777, uint64(n.file.Size))
	return 0
}

func (n *gitSymlinkNode) Readlink(ctx context.Context) ([]byte, syscall.Errno) {
	if target, ok := n.file.SymlinkTarget(); ok {
		return []byte(target), 0
	}
	casPath, err := n.state.hydrator.EnsureBlob(ctx, n.file.OID)
	if err != nil {
		return nil, syscall.EIO
	}
	data, err := os.ReadFile(casPath)
	if err != nil {
		return nil, fs.ToErrno(err)
	}
	target := string(data)
	n.file.SetSymlinkTarget(target)
	return data, 0
}

// --- Virtual .git/objects/ read-only nodes (merged seamlessly by OverlayFS with upper/.git) ---

type gitMetaDirNode struct {
	fs.Inode
	state *gitFSState
}

var (
	_ fs.NodeGetattrer = (*gitMetaDirNode)(nil)
	_ fs.NodeLookuper  = (*gitMetaDirNode)(nil)
	_ fs.NodeReaddirer = (*gitMetaDirNode)(nil)
)

func (n *gitMetaDirNode) Getattr(_ context.Context, _ fs.FileHandle, out *fuse.AttrOut) syscall.Errno {
	n.state.fillAttr(&out.Attr, gitDirIno, syscall.S_IFDIR|0o755, 0)
	return 0
}

func (n *gitMetaDirNode) Lookup(ctx context.Context, name string, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	if name != "objects" {
		return nil, syscall.ENOENT
	}
	child := &gitObjectsDirNode{state: n.state}
	n.state.fillAttr(&out.Attr, gitObjectsDirIno, syscall.S_IFDIR|0o755, 0)
	return n.NewInode(ctx, child, fs.StableAttr{Mode: syscall.S_IFDIR, Ino: gitObjectsDirIno}), 0
}

func (n *gitMetaDirNode) Readdir(_ context.Context) (fs.DirStream, syscall.Errno) {
	return fs.NewListDirStream([]fuse.DirEntry{{
		Name: "objects",
		Ino:  gitObjectsDirIno,
		Mode: syscall.S_IFDIR,
	}}), 0
}

type gitObjectsDirNode struct {
	fs.Inode
	state *gitFSState
}

var (
	_ fs.NodeGetattrer = (*gitObjectsDirNode)(nil)
	_ fs.NodeLookuper  = (*gitObjectsDirNode)(nil)
	_ fs.NodeReaddirer = (*gitObjectsDirNode)(nil)
)

func parseHexByte(s string) (uint8, bool) {
	if len(s) != 2 {
		return 0, false
	}
	var v uint8
	for i := 0; i < 2; i++ {
		c := s[i]
		v <<= 4
		switch {
		case c >= '0' && c <= '9':
			v |= c - '0'
		case c >= 'a' && c <= 'f':
			v |= c - 'a' + 10
		default:
			return 0, false
		}
	}
	return v, true
}

func (n *gitObjectsDirNode) Getattr(_ context.Context, _ fs.FileHandle, out *fuse.AttrOut) syscall.Errno {
	n.state.fillAttr(&out.Attr, gitObjectsDirIno, syscall.S_IFDIR|0o755, 0)
	return 0
}

func (n *gitObjectsDirNode) Lookup(ctx context.Context, name string, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	if name == "pack" {
		child := &gitPackDirNode{state: n.state}
		n.state.fillAttr(&out.Attr, gitPackDirIno, syscall.S_IFDIR|0o755, 0)
		return n.NewInode(ctx, child, fs.StableAttr{Mode: syscall.S_IFDIR, Ino: gitPackDirIno}), 0
	}
	b, ok := parseHexByte(name)
	if !ok {
		return nil, syscall.ENOENT
	}
	ino := gitFanoutBaseIno + uint64(b)
	child := &gitFanoutDirNode{state: n.state, prefix: name, ino: ino}
	n.state.fillAttr(&out.Attr, ino, syscall.S_IFDIR|0o755, 0)
	return n.NewInode(ctx, child, fs.StableAttr{Mode: syscall.S_IFDIR, Ino: ino}), 0
}

func (n *gitObjectsDirNode) Readdir(_ context.Context) (fs.DirStream, syscall.Errno) {
	entries := make([]fuse.DirEntry, 0, 257)
	entries = append(entries, fuse.DirEntry{
		Name: "pack",
		Ino:  gitPackDirIno,
		Mode: syscall.S_IFDIR,
	})
	for i := 0; i < 256; i++ {
		entries = append(entries, fuse.DirEntry{
			Name: fmt.Sprintf("%02x", i),
			Ino:  gitFanoutBaseIno + uint64(i),
			Mode: syscall.S_IFDIR,
		})
	}
	return fs.NewListDirStream(entries), 0
}

type gitPackDirNode struct {
	fs.Inode
	state *gitFSState
}

var (
	_ fs.NodeGetattrer = (*gitPackDirNode)(nil)
	_ fs.NodeLookuper  = (*gitPackDirNode)(nil)
	_ fs.NodeReaddirer = (*gitPackDirNode)(nil)
)

func (n *gitPackDirNode) Getattr(_ context.Context, _ fs.FileHandle, out *fuse.AttrOut) syscall.Errno {
	n.state.fillAttr(&out.Attr, gitPackDirIno, syscall.S_IFDIR|0o755, 0)
	return 0
}

func (n *gitPackDirNode) Lookup(ctx context.Context, name string, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	packBase, packPath, idxPath, ok := n.state.hydrator.cas.CommitPackPaths(n.state.tree.CommitSHA)
	if !ok {
		return nil, syscall.ENOENT
	}
	var targetPath string
	var ino uint64
	switch name {
	case packBase + ".pack":
		targetPath = packPath
		ino = gitPackFileIno
	case packBase + ".idx":
		targetPath = idxPath
		ino = gitPackIdxIno
	default:
		return nil, syscall.ENOENT
	}
	st, err := os.Stat(targetPath)
	if err != nil {
		return nil, syscall.ENOENT
	}
	child := &gitObjectFileNode{
		state:        n.state,
		ino:          ino,
		objPath:      targetPath,
		size:         uint64(st.Size()),
		materialized: true,
	}
	n.state.fillAttr(&out.Attr, ino, syscall.S_IFREG|0o444, child.size)
	return n.NewInode(ctx, child, fs.StableAttr{Mode: syscall.S_IFREG, Ino: ino}), 0
}

func (n *gitPackDirNode) Readdir(_ context.Context) (fs.DirStream, syscall.Errno) {
	packBase, _, _, ok := n.state.hydrator.cas.CommitPackPaths(n.state.tree.CommitSHA)
	if !ok {
		return fs.NewListDirStream(nil), 0
	}
	return fs.NewListDirStream([]fuse.DirEntry{
		{Name: packBase + ".idx", Ino: gitPackIdxIno, Mode: syscall.S_IFREG},
		{Name: packBase + ".pack", Ino: gitPackFileIno, Mode: syscall.S_IFREG},
	}), 0
}

type gitFanoutDirNode struct {
	fs.Inode
	state  *gitFSState
	prefix string
	ino    uint64
}

var (
	_ fs.NodeGetattrer = (*gitFanoutDirNode)(nil)
	_ fs.NodeLookuper  = (*gitFanoutDirNode)(nil)
	_ fs.NodeReaddirer = (*gitFanoutDirNode)(nil)
)

func oidIno(oid string) uint64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(oid))
	// Keep within the high reserved range above gitObjectBaseIno.
	return gitObjectBaseIno + (h.Sum64() & ((1 << 59) - 1))
}

func (n *gitFanoutDirNode) Getattr(_ context.Context, _ fs.FileHandle, out *fuse.AttrOut) syscall.Errno {
	n.state.fillAttr(&out.Attr, n.ino, syscall.S_IFDIR|0o755, 0)
	return 0
}

func (n *gitFanoutDirNode) Lookup(ctx context.Context, name string, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	if len(name) != 38 {
		return nil, syscall.ENOENT
	}
	oid, err := validateOID(n.prefix + name)
	if err != nil {
		return nil, syscall.ENOENT
	}
	// Fast-reject unknown OIDs (e.g. brand-new objects probed by `git add`/`git commit`)
	// so we never trigger remote fetches for objects that don't exist in the base commit.
	if !n.state.hydrator.cas.HasGitObject(oid) &&
		!n.state.hydrator.cas.HasBlob(oid) &&
		!n.state.tree.HasOID(oid) {
		return nil, syscall.ENOENT
	}
	ino := oidIno(oid)
	child := &gitObjectFileNode{
		state: n.state,
		oid:   oid,
		ino:   ino,
	}

	// Fast path: if the loose object is already on disk, or the raw blob is already in CAS
	// (e.g. any file read or copied-up by OverlayFS before `git diff`), materialize the
	// loose object locally in microseconds (zero network) so OverlayFS gets exact st_size.
	var readyObjPath string
	if n.state.hydrator.cas.HasGitObject(oid) {
		readyObjPath = n.state.hydrator.cas.GitObjectPath(oid)
	} else if p, ok, err := n.state.hydrator.cas.EnsureLooseFromBlob(oid); err == nil && ok {
		readyObjPath = p
	}
	if readyObjPath != "" {
		if st, err := os.Stat(readyObjPath); err == nil {
			child.objPath = readyObjPath
			child.size = uint64(st.Size())
			child.materialized = true
			n.state.fillAttr(&out.Attr, ino, syscall.S_IFREG|0o444, child.size)
			return n.NewInode(ctx, child, fs.StableAttr{Mode: syscall.S_IFREG, Ino: ino}), 0
		}
	}

	// Non-zero placeholder size for untouched blobs until Open() materializes the compressed
	// loose object (keeps `git commit` existence probes across thousands of blobs instantaneous).
	placeholderSize := uint64(64)
	if files := n.state.tree.ByOID[oid]; len(files) > 0 && files[0].Size > 0 {
		placeholderSize = uint64(files[0].Size)
	}
	child.size = placeholderSize
	n.state.fillAttr(&out.Attr, ino, syscall.S_IFREG|0o444, placeholderSize)
	out.SetAttrTimeout(0)
	out.SetEntryTimeout(0)
	return n.NewInode(ctx, child, fs.StableAttr{Mode: syscall.S_IFREG, Ino: ino}), 0
}

func (n *gitFanoutDirNode) Readdir(_ context.Context) (fs.DirStream, syscall.Errno) {
	dirPath := filepath.Join(n.state.hydrator.cas.Root(), "objects", n.prefix)
	dirEntries, err := os.ReadDir(dirPath)
	if err != nil {
		return fs.NewListDirStream(nil), 0
	}
	entries := make([]fuse.DirEntry, 0, len(dirEntries))
	for _, de := range dirEntries {
		if len(de.Name()) != 38 {
			continue
		}
		entries = append(entries, fuse.DirEntry{
			Name: de.Name(),
			Ino:  oidIno(n.prefix + de.Name()),
			Mode: syscall.S_IFREG,
		})
	}
	return fs.NewListDirStream(entries), 0
}

type gitObjectFileNode struct {
	fs.Inode
	state *gitFSState
	oid   string
	ino   uint64

	mu           sync.RWMutex
	objPath      string
	size         uint64
	materialized bool
}

var (
	_ fs.NodeGetattrer = (*gitObjectFileNode)(nil)
	_ fs.NodeOpener    = (*gitObjectFileNode)(nil)
)

func (n *gitObjectFileNode) Getattr(_ context.Context, _ fs.FileHandle, out *fuse.AttrOut) syscall.Errno {
	n.mu.RLock()
	size := n.size
	mat := n.materialized
	n.mu.RUnlock()

	n.state.fillAttr(&out.Attr, n.ino, syscall.S_IFREG|0o444, size)
	if !mat {
		out.SetTimeout(0)
	}
	return 0
}

func (n *gitObjectFileNode) Open(ctx context.Context, flags uint32) (fs.FileHandle, uint32, syscall.Errno) {
	if flags&(syscall.O_WRONLY|syscall.O_RDWR|syscall.O_APPEND|syscall.O_TRUNC) != 0 {
		return nil, 0, syscall.EROFS
	}
	n.mu.RLock()
	objPath := n.objPath
	mat := n.materialized
	n.mu.RUnlock()

	if !mat {
		p, err := n.state.hydrator.EnsureGitObject(ctx, n.oid)
		if err != nil {
			return nil, 0, syscall.EIO
		}
		st, err := os.Stat(p)
		if err != nil {
			return nil, 0, fs.ToErrno(err)
		}
		n.mu.Lock()
		n.objPath = p
		n.size = uint64(st.Size())
		n.materialized = true
		objPath = p
		n.mu.Unlock()
	}

	fd, err := syscall.Open(objPath, syscall.O_RDONLY, 0)
	if err != nil {
		return nil, 0, fs.ToErrno(err)
	}
	openFlags := uint32(0)
	if mat {
		openFlags = fuse.FOPEN_KEEP_CACHE
	}
	return fs.NewLoopbackFile(fd), openFlags, 0
}
