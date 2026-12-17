package gitfs

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// ObjectType represents a Git object type.
type ObjectType uint8

const (
	TypeCommit   ObjectType = 1
	TypeTree     ObjectType = 2
	TypeBlob     ObjectType = 3
	TypeTag      ObjectType = 4
	TypeOfsDelta ObjectType = 6
	TypeRefDelta ObjectType = 7
)

// String returns the canonical Git object type name.
func (t ObjectType) String() string {
	switch t {
	case TypeCommit:
		return "commit"
	case TypeTree:
		return "tree"
	case TypeBlob:
		return "blob"
	case TypeTag:
		return "tag"
	default:
		return "unknown"
	}
}

// RawTreeEntry describes a single entry returned by the GitHub Git Trees API
// or parsed from Git tree objects.
type RawTreeEntry struct {
	Path string `json:"path"`
	Mode string `json:"mode"`
	Type string `json:"type"`
	SHA  string `json:"sha"`
	Size int64  `json:"size"`
}

// FileEntry holds immutable metadata for a file or symlink in the repository tree.
type FileEntry struct {
	Path string
	Name string
	OID  string
	Size int64
	Mode uint32 // Unix permission + type bits (e.g. 0100644, 0100755, 0120000)
	Ino  uint64

	symlinkMu     sync.RWMutex
	symlinkTarget string
	symlinkLoaded bool
}

// IsSymlink reports whether this entry is a Git symbolic link (mode 120000).
func (f *FileEntry) IsSymlink() bool {
	return (f.Mode & 0o170000) == 0o120000
}

// SetSymlinkTarget caches the resolved symlink target string.
func (f *FileEntry) SetSymlinkTarget(target string) {
	f.symlinkMu.Lock()
	f.symlinkTarget = target
	f.symlinkLoaded = true
	f.symlinkMu.Unlock()
}

// SymlinkTarget returns the cached symlink target if loaded.
func (f *FileEntry) SymlinkTarget() (string, bool) {
	f.symlinkMu.RLock()
	defer f.symlinkMu.RUnlock()
	return f.symlinkTarget, f.symlinkLoaded
}

// DirNode holds an immutable directory in the repository tree.
type DirNode struct {
	Ino         uint64
	Path        string
	Name        string
	TreeSHA     string
	Children    map[string]*Node
	SortedNames []string
}

// Node represents either a directory or a file/symlink in the read-only tree.
type Node struct {
	IsDir bool
	Dir   *DirNode
	File  *FileEntry
}

// Tree is the read-only in-memory representation of a Git commit's working tree.
type Tree struct {
	CommitSHA  string
	TreeSHA       string
	Branch        string
	CommitTime    time.Time
	Root          *DirNode
	Files         map[string]*FileEntry
	Dirs          map[string]*DirNode
	ByOID         map[string][]*FileEntry
	KnownOIDs     map[string]struct{}
	HasSubmodules bool
	NextIno       uint64
}

// HasOID reports whether oid belongs to the base commit (commit, tree, or blob).
func (t *Tree) HasOID(oid string) bool {
	if t == nil {
		return false
	}
	_, ok := t.KnownOIDs[strings.ToLower(oid)]
	return ok
}

// ParseGitMode converts a Git octal mode string (e.g. "100644", "100755", "120000")
// into Unix mode bits.
func ParseGitMode(modeStr string) uint32 {
	v, err := strconv.ParseUint(modeStr, 8, 32)
	if err != nil {
		return 0o100644
	}
	mode := uint32(v)
	switch mode & 0o170000 {
	case 0o120000:
		return 0o120777
	case 0o100000:
		if mode&0o111 != 0 {
			return 0o100755
		}
		return 0o100644
	case 0o040000:
		return 0o040755
	default:
		return 0o100644
	}
}

// BuildTree constructs an in-memory Tree with deterministic stable inode numbers
// from a flat list of RawTreeEntry records.
func BuildTree(commitSHA, treeSHA, branch string, commitTime time.Time, entries []RawTreeEntry) *Tree {
	if commitTime.IsZero() {
		commitTime = time.Unix(1700000000, 0).UTC()
	}
	// Truncate to whole seconds so Git's core.checkStat=minimal matches deterministically.
	commitTime = commitTime.Truncate(time.Second)

	root := &DirNode{
		Ino:      1,
		Path:     "",
		Name:     "",
		TreeSHA:  strings.ToLower(treeSHA),
		Children: make(map[string]*Node),
	}
	t := &Tree{
		CommitSHA:  strings.ToLower(commitSHA),
		TreeSHA:    strings.ToLower(treeSHA),
		Branch:     branch,
		CommitTime: commitTime,
		Root:       root,
		Files:      make(map[string]*FileEntry),
		Dirs:       map[string]*DirNode{"": root},
		ByOID:      make(map[string][]*FileEntry),
		KnownOIDs:  make(map[string]struct{}),
		NextIno:    2,
	}
	if t.CommitSHA != "" {
		t.KnownOIDs[t.CommitSHA] = struct{}{}
	}
	if t.TreeSHA != "" {
		t.KnownOIDs[t.TreeSHA] = struct{}{}
	}

	// Sort entries by path so inode assignment is 100% deterministic.
	sorted := make([]RawTreeEntry, len(entries))
	copy(sorted, entries)
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i].Path < sorted[j].Path
	})

	ensureDir := func(dirPath string) *DirNode {
		if dirPath == "" || dirPath == "." {
			return t.Root
		}
		if existing, ok := t.Dirs[dirPath]; ok {
			return existing
		}
		parts := strings.Split(dirPath, "/")
		curr := t.Root
		var acc strings.Builder
		for i, part := range parts {
			if i > 0 {
				acc.WriteByte('/')
			}
			acc.WriteString(part)
			subPath := acc.String()
			if next, ok := t.Dirs[subPath]; ok {
				curr = next
				continue
			}
			dir := &DirNode{
				Ino:      t.NextIno,
				Path:     subPath,
				Name:     part,
				Children: make(map[string]*Node),
			}
			t.NextIno++
			t.Dirs[subPath] = dir
			curr.Children[part] = &Node{IsDir: true, Dir: dir}
			curr = dir
		}
		return curr
	}

	for _, e := range sorted {
		cleanPath := strings.TrimPrefix(path.Clean(e.Path), "/")
		if cleanPath == "" || cleanPath == "." || cleanPath == ".git" || strings.HasPrefix(cleanPath, ".git/") {
			continue
		}
		switch e.Type {
		case "tree", "commit":
			// "commit" entries are git submodules; represent as an empty directory like git checkout.
			dir := ensureDir(cleanPath)
			if e.Type == "commit" {
				t.HasSubmodules = true
			}
			if e.Type == "tree" && e.SHA != "" {
				sha := strings.ToLower(e.SHA)
				dir.TreeSHA = sha
				t.KnownOIDs[sha] = struct{}{}
			}
		case "blob", "":
			dirPath := path.Dir(cleanPath)
			if dirPath == "." {
				dirPath = ""
			}
			parent := ensureDir(dirPath)
			baseName := path.Base(cleanPath)
			oid := strings.ToLower(e.SHA)
			fe := &FileEntry{
				Path: cleanPath,
				Name: baseName,
				OID:  oid,
				Size: e.Size,
				Mode: ParseGitMode(e.Mode),
				Ino:  t.NextIno,
			}
			t.NextIno++
			parent.Children[baseName] = &Node{IsDir: false, File: fe}
			t.Files[cleanPath] = fe
			t.ByOID[oid] = append(t.ByOID[oid], fe)
			if oid != "" {
				t.KnownOIDs[oid] = struct{}{}
			}
		}
	}

	for _, dir := range t.Dirs {
		names := make([]string, 0, len(dir.Children))
		for name := range dir.Children {
			names = append(names, name)
		}
		sort.Strings(names)
		dir.SortedNames = names
	}

	return t
}

// SymlinkOIDs returns deduplicated OIDs for all symlink entries in the tree.
func (t *Tree) SymlinkOIDs() []string {
	seen := make(map[string]struct{})
	var oids []string
	for _, fe := range t.Files {
		if fe.IsSymlink() {
			if _, ok := seen[fe.OID]; !ok {
				seen[fe.OID] = struct{}{}
				oids = append(oids, fe.OID)
			}
		}
	}
	sort.Strings(oids)
	return oids
}

// GitignoreOIDs returns deduplicated OIDs for ignore/config files (.gitignore, .ignore,
// .rgignore, .gitattributes, .gitmodules) that `git status` and `rg` read immediately.
func (t *Tree) GitignoreOIDs() []string {
	seen := make(map[string]struct{})
	var oids []string
	for _, fe := range t.Files {
		switch fe.Name {
		case ".gitignore", ".ignore", ".rgignore", ".gitattributes", ".gitmodules":
			if _, ok := seen[fe.OID]; !ok {
				seen[fe.OID] = struct{}{}
				oids = append(oids, fe.OID)
			}
		}
	}
	sort.Strings(oids)
	return oids
}

// DirFileOIDs returns all non-symlink file OIDs directly inside dirPath.
func (t *Tree) DirFileOIDs(dirPath string, maxSize int64) []string {
	dir, ok := t.Dirs[dirPath]
	if !ok {
		return nil
	}
	seen := make(map[string]struct{})
	var oids []string
	for _, name := range dir.SortedNames {
		child := dir.Children[name]
		if child.IsDir {
			continue
		}
		if maxSize > 0 && child.File.Size > maxSize {
			continue
		}
		if _, dup := seen[child.File.OID]; !dup {
			seen[child.File.OID] = struct{}{}
			oids = append(oids, child.File.OID)
		}
	}
	return oids
}

// AllHydratableOIDs returns deduplicated OIDs for all files up to maxSize bytes,
// ordered deterministically by path.
func (t *Tree) AllHydratableOIDs(maxSize int64) []string {
	paths := make([]string, 0, len(t.Files))
	for p := range t.Files {
		paths = append(paths, p)
	}
	sort.Strings(paths)

	seen := make(map[string]struct{})
	var oids []string
	for _, p := range paths {
		fe := t.Files[p]
		if maxSize > 0 && fe.Size > maxSize {
			continue
		}
		if _, ok := seen[fe.OID]; !ok {
			seen[fe.OID] = struct{}{}
			oids = append(oids, fe.OID)
		}
	}
	return oids
}

// GitHubClient fetches repository metadata from the GitHub REST API and
// Git objects from the Smart HTTP v2 endpoint.
type GitHubClient struct {
	APIBaseURL string
	GitBaseURL string
	Token      string
	HTTPClient *http.Client
}

// NewGitHubClient constructs a GitHubClient with sensible defaults.
func NewGitHubClient(apiBase, gitBase, token string, httpClient *http.Client) *GitHubClient {
	if apiBase == "" {
		apiBase = "https://api.github.com"
	}
	if gitBase == "" {
		gitBase = "https://github.com"
	}
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 60 * time.Second}
	}
	return &GitHubClient{
		APIBaseURL: strings.TrimRight(apiBase, "/"),
		GitBaseURL: strings.TrimRight(gitBase, "/"),
		Token:      token,
		HTTPClient: httpClient,
	}
}

// CommitInfo holds the resolved commit metadata from GitHub.
type CommitInfo struct {
	CommitSHA  string
	TreeSHA    string
	CommitTime time.Time
}

type githubCommitResponse struct {
	SHA    string `json:"sha"`
	Commit struct {
		Tree struct {
			SHA string `json:"sha"`
		} `json:"tree"`
		Committer struct {
			Date time.Time `json:"date"`
		} `json:"committer"`
		Author struct {
			Date time.Time `json:"date"`
		} `json:"author"`
	} `json:"commit"`
}

type githubTreeResponse struct {
	SHA       string         `json:"sha"`
	Tree      []RawTreeEntry `json:"tree"`
	Truncated bool           `json:"truncated"`
}

func (c *GitHubClient) doAPIJSON(ctx context.Context, endpoint string, out any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("User-Agent", "rclone-gitfs/0.1")
	if c.Token != "" {
		req.Header.Set("Authorization", "Bearer "+c.Token)
	}

	resp, err := c.HTTPClient.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("github API %s returned %d: %s", endpoint, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

// ResolveRef resolves a branch, tag, or commit SHA to its CommitInfo.
func (c *GitHubClient) ResolveRef(ctx context.Context, repo, ref string) (*CommitInfo, error) {
	if ref == "" {
		ref = "HEAD"
	}
	endpoint := fmt.Sprintf("%s/repos/%s/commits/%s", c.APIBaseURL, strings.Trim(repo, "/"), url.PathEscape(ref))
	var resp githubCommitResponse
	if err := c.doAPIJSON(ctx, endpoint, &resp); err != nil {
		return nil, fmt.Errorf("resolve ref %s@%s: %w", repo, ref, err)
	}
	if resp.SHA == "" || resp.Commit.Tree.SHA == "" {
		return nil, fmt.Errorf("resolve ref %s@%s: incomplete commit response", repo, ref)
	}
	ts := resp.Commit.Committer.Date
	if ts.IsZero() {
		ts = resp.Commit.Author.Date
	}
	return &CommitInfo{
		CommitSHA:  strings.ToLower(resp.SHA),
		TreeSHA:    strings.ToLower(resp.Commit.Tree.SHA),
		CommitTime: ts.UTC(),
	}, nil
}

// FetchTreeRecursive fetches all entries under treeSHA. If the recursive API response
// is truncated (very large monorepos), it falls back to fetching missing subtrees.
func (c *GitHubClient) FetchTreeRecursive(ctx context.Context, repo, treeSHA string) ([]RawTreeEntry, error) {
	cleanRepo := strings.Trim(repo, "/")
	endpoint := fmt.Sprintf("%s/repos/%s/git/trees/%s?recursive=1", c.APIBaseURL, cleanRepo, url.PathEscape(treeSHA))
	var resp githubTreeResponse
	if err := c.doAPIJSON(ctx, endpoint, &resp); err != nil {
		return nil, fmt.Errorf("fetch recursive tree %s@%s: %w", cleanRepo, treeSHA, err)
	}
	if !resp.Truncated {
		return resp.Tree, nil
	}
	// Truncated response: traverse non-recursively from the root tree SHA to ensure completeness.
	return c.fetchTreeWalk(ctx, cleanRepo, treeSHA, "")
}

func (c *GitHubClient) fetchTreeWalk(ctx context.Context, cleanRepo, treeSHA, prefix string) ([]RawTreeEntry, error) {
	endpoint := fmt.Sprintf("%s/repos/%s/git/trees/%s", c.APIBaseURL, cleanRepo, url.PathEscape(treeSHA))
	var resp githubTreeResponse
	if err := c.doAPIJSON(ctx, endpoint, &resp); err != nil {
		return nil, fmt.Errorf("fetch subtree %s (%s): %w", prefix, treeSHA, err)
	}
	out := make([]RawTreeEntry, 0, len(resp.Tree))
	for _, entry := range resp.Tree {
		fullPath := entry.Path
		if prefix != "" {
			fullPath = prefix + "/" + entry.Path
		}
		entry.Path = fullPath
		out = append(out, entry)
		if entry.Type == "tree" {
			subEntries, err := c.fetchTreeWalk(ctx, cleanRepo, entry.SHA, fullPath)
			if err != nil {
				return nil, err
			}
			out = append(out, subEntries...)
		}
	}
	return out, nil
}
