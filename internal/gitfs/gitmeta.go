package gitfs

import (
	"bytes"
	"crypto/sha1"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// GitMetaOptions controls how the writable upperdir's .git directory is initialized.
type GitMetaOptions struct {
	RemoteURL string // optional origin URL (never embed auth tokens here)
	Branch    string // optional branch name (if empty or a 40-char SHA, uses detached HEAD)
}

// isHexSHA1 reports whether s is a 40-character hexadecimal SHA-1 string.
func isHexSHA1(s string) bool {
	if len(s) != 40 {
		return false
	}
	for i := 0; i < 40; i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')) {
			return false
		}
	}
	return true
}

// indexModeForEntry maps FileEntry.Mode to the canonical Git index mode value.
func indexModeForEntry(fe *FileEntry) uint32 {
	if fe.IsSymlink() {
		return 0o120000
	}
	if fe.Mode&0o111 != 0 {
		return 0o100755
	}
	return 0o100644
}

// WriteGitIndex synthesizes a valid Git Index v2 file directly from the in-memory Tree
// without needing any file contents to be downloaded.
func WriteGitIndex(indexPath string, tree *Tree) error {
	paths := make([]string, 0, len(tree.Files))
	for p := range tree.Files {
		paths = append(paths, p)
	}
	sort.Strings(paths)

	var buf bytes.Buffer
	// 12-byte header: "DIRC", version 2, entry count.
	buf.WriteString("DIRC")
	_ = binary.Write(&buf, binary.BigEndian, uint32(2))
	_ = binary.Write(&buf, binary.BigEndian, uint32(len(paths)))

	mtimeSec := uint32(tree.CommitTime.Unix())

	for _, p := range paths {
		fe := tree.Files[p]
		rawOID, err := hex.DecodeString(fe.OID)
		if err != nil || len(rawOID) != 20 {
			return fmt.Errorf("invalid oid %q for path %q", fe.OID, p)
		}

		// 62-byte fixed entry header.
		_ = binary.Write(&buf, binary.BigEndian, mtimeSec)             // ctime sec
		_ = binary.Write(&buf, binary.BigEndian, uint32(0))            // ctime nsec
		_ = binary.Write(&buf, binary.BigEndian, mtimeSec)             // mtime sec
		_ = binary.Write(&buf, binary.BigEndian, uint32(0))            // mtime nsec
		_ = binary.Write(&buf, binary.BigEndian, uint32(0))            // dev
		_ = binary.Write(&buf, binary.BigEndian, uint32(0))            // ino
		_ = binary.Write(&buf, binary.BigEndian, indexModeForEntry(fe)) // mode
		_ = binary.Write(&buf, binary.BigEndian, uint32(0))            // uid
		_ = binary.Write(&buf, binary.BigEndian, uint32(0))            // gid
		_ = binary.Write(&buf, binary.BigEndian, uint32(fe.Size))      // file size (truncated to 32-bit per Git index spec)
		buf.Write(rawOID)

		nameLen := len(p)
		if nameLen > 0x0FFF {
			nameLen = 0x0FFF
		}
		_ = binary.Write(&buf, binary.BigEndian, uint16(nameLen))
		buf.WriteString(p)

		// Pad with 1..8 NUL bytes so (62 + len(p) + pad) is a multiple of 8.
		entryLen := 62 + len(p)
		pad := 8 - (entryLen % 8)
		for i := 0; i < pad; i++ {
			buf.WriteByte(0)
		}
	}

	// Append the optional TREE (cache-tree) extension when all non-empty directories have
	// valid Git tree SHAs so `git commit` only re-hashes modified directory paths instead of
	// re-walking and stat-checking every blob in the index.
	if extData, ok := buildCacheTreeExtension(tree); ok {
		buf.WriteString("TREE")
		_ = binary.Write(&buf, binary.BigEndian, uint32(len(extData)))
		buf.Write(extData)
	}

	checksum := sha1.Sum(buf.Bytes())
	buf.Write(checksum[:])

	if err := os.MkdirAll(filepath.Dir(indexPath), 0o755); err != nil {
		return err
	}
	return os.WriteFile(indexPath, buf.Bytes(), 0o644)
}

func buildCacheTreeExtension(tree *Tree) ([]byte, bool) {
	if tree == nil || tree.Root == nil || len(tree.Files) == 0 || tree.HasSubmodules {
		return nil, false
	}

	counts := make(map[*DirNode]int, len(tree.Dirs))
	subs := make(map[*DirNode][]*DirNode, len(tree.Dirs))

	var analyze func(dir *DirNode) (int, bool)
	analyze = func(dir *DirNode) (int, bool) {
		count := 0
		var childDirs []*DirNode
		for _, name := range dir.SortedNames {
			child := dir.Children[name]
			if !child.IsDir {
				count++
				continue
			}
			subCount, ok := analyze(child.Dir)
			if !ok {
				return 0, false
			}
			if subCount > 0 {
				count += subCount
				childDirs = append(childDirs, child.Dir)
			}
		}
		if count > 0 && !isHexSHA1(dir.TreeSHA) {
			return 0, false
		}
		counts[dir] = count
		subs[dir] = childDirs
		return count, true
	}

	rootCount, ok := analyze(tree.Root)
	if !ok || rootCount != len(tree.Files) {
		return nil, false
	}

	var ext bytes.Buffer
	var serialize func(dir *DirNode, name string) bool
	serialize = func(dir *DirNode, name string) bool {
		rawSHA, err := hex.DecodeString(dir.TreeSHA)
		if err != nil || len(rawSHA) != 20 {
			return false
		}
		ext.WriteString(name)
		ext.WriteByte(0)
		_, _ = fmt.Fprintf(&ext, "%d %d\n", counts[dir], len(subs[dir]))
		ext.Write(rawSHA)
		for _, sub := range subs[dir] {
			if !serialize(sub, sub.Name) {
				return false
			}
		}
		return true
	}
	if !serialize(tree.Root, "") {
		return nil, false
	}
	return ext.Bytes(), true
}

// InitUpperGitDir populates upperDir/.git with HEAD, config, refs, empty object dirs,
// and a synthesized .git/index so `git status`, `git diff`, and `git commit` work
// immediately on top of OverlayFS without downloading untouched blobs.
func InitUpperGitDir(upperDir string, tree *Tree, opts GitMetaOptions) error {
	gitDir := filepath.Join(upperDir, ".git")
	dirs := []string{
		filepath.Join(gitDir, "objects", "info"),
		filepath.Join(gitDir, "objects", "pack"),
		filepath.Join(gitDir, "refs", "heads"),
		filepath.Join(gitDir, "refs", "tags"),
	}
	for _, d := range dirs {
		if err := os.MkdirAll(d, 0o755); err != nil {
			return fmt.Errorf("create %s: %w", d, err)
		}
	}

	branch := strings.TrimPrefix(strings.TrimSpace(opts.Branch), "refs/heads/")
	if branch == "" {
		branch = strings.TrimPrefix(strings.TrimSpace(tree.Branch), "refs/heads/")
	}

	var headContent string
	if branch != "" && branch != "HEAD" && !isHexSHA1(branch) {
		refPath := filepath.Join(gitDir, "refs", "heads", filepath.FromSlash(branch))
		if err := os.MkdirAll(filepath.Dir(refPath), 0o755); err != nil {
			return fmt.Errorf("create branch ref dir: %w", err)
		}
		if err := os.WriteFile(refPath, []byte(tree.CommitSHA+"\n"), 0o644); err != nil {
			return fmt.Errorf("write branch ref: %w", err)
		}
		headContent = fmt.Sprintf("ref: refs/heads/%s\n", branch)
	} else {
		headContent = tree.CommitSHA + "\n"
	}
	if err := os.WriteFile(filepath.Join(gitDir, "HEAD"), []byte(headContent), 0o644); err != nil {
		return fmt.Errorf("write HEAD: %w", err)
	}
	// Mark the base commit as a shallow boundary so `git log` / `git rev-list` stop cleanly
	// without attempting to traverse missing parent commits.
	if err := os.WriteFile(filepath.Join(gitDir, "shallow"), []byte(tree.CommitSHA+"\n"), 0o644); err != nil {
		return fmt.Errorf("write shallow: %w", err)
	}

	// core.checkStat=minimal makes git compare only whole-second mtime and size against .git/index,
	// avoiding false dirty triggers across OverlayFS dev/ino differences.
	var cfg strings.Builder
	cfg.WriteString("[core]\n")
	cfg.WriteString("\trepositoryformatversion = 0\n")
	cfg.WriteString("\tfilemode = true\n")
	cfg.WriteString("\tbare = false\n")
	cfg.WriteString("\tlogallrefupdates = true\n")
	cfg.WriteString("\tcheckStat = minimal\n")
	cfg.WriteString("\ttrustctime = false\n")
	if opts.RemoteURL != "" {
		cfg.WriteString("[remote \"origin\"]\n")
		cfg.WriteString("\turl = " + opts.RemoteURL + "\n")
		cfg.WriteString("\tfetch = +refs/heads/*:refs/remotes/origin/*\n")
	}
	if err := os.WriteFile(filepath.Join(gitDir, "config"), []byte(cfg.String()), 0o644); err != nil {
		return fmt.Errorf("write config: %w", err)
	}

	if err := WriteGitIndex(filepath.Join(gitDir, "index"), tree); err != nil {
		return fmt.Errorf("write git index: %w", err)
	}
	return nil
}

// TreeObjectEntry describes a single entry for BuildTreeObject.
type TreeObjectEntry struct {
	Mode  string // "100644", "100755", "120000", "40000"
	Name  string
	OID   string
	IsDir bool
}

// BuildTreeObject constructs a canonical Git binary tree object and computes its SHA-1 OID.
func BuildTreeObject(entries []TreeObjectEntry) (string, []byte, error) {
	sorted := make([]TreeObjectEntry, len(entries))
	copy(sorted, entries)
	sort.Slice(sorted, func(i, j int) bool {
		a := sorted[i].Name
		if sorted[i].IsDir {
			a += "/"
		}
		b := sorted[j].Name
		if sorted[j].IsDir {
			b += "/"
		}
		return a < b
	})

	var buf bytes.Buffer
	for _, e := range sorted {
		mode := strings.TrimLeft(e.Mode, "0")
		if mode == "" {
			if e.IsDir {
				mode = "40000"
			} else {
				mode = "100644"
			}
		}
		rawOID, err := hex.DecodeString(e.OID)
		if err != nil || len(rawOID) != 20 {
			return "", nil, fmt.Errorf("invalid tree entry oid %q", e.OID)
		}
		buf.WriteString(mode)
		buf.WriteByte(' ')
		buf.WriteString(e.Name)
		buf.WriteByte(0)
		buf.Write(rawOID)
	}
	payload := buf.Bytes()
	return ComputeGitOID(TypeTree, payload), payload, nil
}

// BuildCommitObject constructs a canonical Git commit object and computes its SHA-1 OID.
func BuildCommitObject(treeSHA, authorName, authorEmail, message string, ts time.Time) (string, []byte) {
	unixSec := ts.UTC().Unix()
	var buf bytes.Buffer
	fmt.Fprintf(&buf, "tree %s\n", strings.ToLower(treeSHA))
	fmt.Fprintf(&buf, "author %s <%s> %d +0000\n", authorName, authorEmail, unixSec)
	fmt.Fprintf(&buf, "committer %s <%s> %d +0000\n", authorName, authorEmail, unixSec)
	buf.WriteByte('\n')
	buf.WriteString(message)
	if !strings.HasSuffix(message, "\n") {
		buf.WriteByte('\n')
	}
	payload := buf.Bytes()
	return ComputeGitOID(TypeCommit, payload), payload
}
