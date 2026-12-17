package gitfs

import (
	"context"
	"fmt"
	"strings"
	"sync"
)

// BootstrapConfig configures loading a GitHub repository into a read-only Tree + Hydrator.
type BootstrapConfig struct {
	Repo             string // "owner/repo"
	Ref              string // branch, tag, or commit SHA (default "HEAD")
	APIBaseURL       string // optional override (default https://api.github.com)
	GitBaseURL       string // optional override (default https://github.com)
	Token            string // optional GitHub PAT or Installation Token
	CASDir           string // host-shared CAS directory
	HydratorOptions  HydratorOptions
	EnableGitObjects bool // fetch shallow commit+tree packfile for native git status/diff/commit
}

// Bootstrap resolves the target ref, builds the in-memory tree (reusing cached tree
// snapshots and commit+tree packfiles in CAS on warm starts), initializes Hydrator,
// and prefetches symlinks and ignore/attribute files.
func Bootstrap(ctx context.Context, cfg BootstrapConfig) (*Tree, *Hydrator, error) {
	if cfg.Repo == "" {
		return nil, nil, fmt.Errorf("gitfs: Repo is required")
	}
	if cfg.CASDir == "" {
		return nil, nil, fmt.Errorf("gitfs: CASDir is required")
	}

	cas, err := NewCAS(cfg.CASDir)
	if err != nil {
		return nil, nil, err
	}
	client := NewGitHubClient(cfg.APIBaseURL, cfg.GitBaseURL, cfg.Token, nil)

	var (
		commitInfo *CommitInfo
		rawEntries []RawTreeEntry
		treeCached bool
	)

	// Step 1: Resolve ref to commit SHA via zero-REST-quota Git v2 ls-refs (or raw SHA).
	candidateSHA := ""
	if isHexSHA1(cfg.Ref) {
		candidateSHA = strings.ToLower(cfg.Ref)
	} else if sha, lsErr := client.ResolveRefViaLsRefs(ctx, cfg.Repo, cfg.Ref); lsErr == nil {
		candidateSHA = sha
	}
	if candidateSHA != "" {
		if ct, ok := cas.LoadCachedTree(candidateSHA); ok {
			commitInfo = &CommitInfo{
				CommitSHA:  ct.CommitSHA,
				TreeSHA:    ct.TreeSHA,
				CommitTime: ct.CommitTime,
			}
			rawEntries = ct.Entries
			treeCached = true
		}
	}

	// Step 2: Cold path — fetch commit+tree packfile and recursive tree JSON concurrently.
	// When candidateSHA is known and EnableGitObjects is true, we skip ResolveRef completely
	// because GitHub's Git Trees API accepts commit SHAs directly and IndexPackfile extracts
	// the exact TreeSHA and CommitTime from the commit object inside the packfile!
	if commitInfo == nil && (candidateSHA == "" || !cfg.EnableGitObjects) {
		refToResolve := cfg.Ref
		if candidateSHA != "" {
			refToResolve = candidateSHA
		}
		commitInfo, err = client.ResolveRef(ctx, cfg.Repo, refToResolve)
		if err != nil {
			return nil, nil, err
		}
		candidateSHA = commitInfo.CommitSHA
		if ct, ok := cas.LoadCachedTree(commitInfo.CommitSHA); ok {
			rawEntries = ct.Entries
			treeCached = true
		}
	}

	targetCommitSHA := candidateSHA
	if commitInfo != nil {
		targetCommitSHA = commitInfo.CommitSHA
	}
	needGitPack := cfg.EnableGitObjects && !cas.HasCommitPack(targetCommitSHA) && !cas.HasGitObject(targetCommitSHA)

	var (
		treeErr    error
		packErr    error
		packCommit *CommitInfo
		wg         sync.WaitGroup
	)
	if !treeCached {
		treeTarget := targetCommitSHA
		if commitInfo != nil && commitInfo.TreeSHA != "" {
			treeTarget = commitInfo.TreeSHA
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			rawEntries, treeErr = client.FetchTreeRecursive(ctx, cfg.Repo, treeTarget)
		}()
	}
	if needGitPack {
		wg.Add(1)
		go func() {
			defer wg.Done()
			packBytes, fetchErr := client.FetchRawPack(
				ctx,
				cfg.Repo,
				[]string{targetCommitSHA},
				FetchOptions{Deepen: 1, Filter: "blob:none"},
			)
			if fetchErr != nil {
				packErr = fetchErr
				return
			}
			idxBytes, packSHA, parsedCommit, idxErr := IndexPackfile(packBytes, cas.LookupBase)
			if idxErr != nil {
				packErr = idxErr
				return
			}
			if storeErr := cas.StoreCommitPack(targetCommitSHA, packSHA, packBytes, idxBytes); storeErr != nil {
				packErr = storeErr
				return
			}
			packCommit = parsedCommit
		}()
	}
	wg.Wait()

	if packErr != nil {
		return nil, nil, fmt.Errorf("gitfs: fetch commit/tree pack: %w", packErr)
	}
	if commitInfo == nil {
		if packCommit != nil {
			commitInfo = packCommit
		} else {
			commitInfo, err = client.ResolveRef(ctx, cfg.Repo, targetCommitSHA)
			if err != nil {
				return nil, nil, err
			}
		}
	}
	if treeErr != nil {
		// Fallback in case a mock or non-GitHub endpoint only accepts TreeSHA (not CommitSHA).
		if commitInfo.TreeSHA != "" && commitInfo.TreeSHA != targetCommitSHA {
			rawEntries, treeErr = client.FetchTreeRecursive(ctx, cfg.Repo, commitInfo.TreeSHA)
		}
		if treeErr != nil {
			return nil, nil, treeErr
		}
	}

	if !treeCached {
		_ = cas.StoreCachedTree(&CachedTree{
			CommitSHA:  commitInfo.CommitSHA,
			TreeSHA:    commitInfo.TreeSHA,
			CommitTime: commitInfo.CommitTime,
			Entries:    rawEntries,
		})
	}

	branch := cfg.Ref
	if isHexSHA1(branch) || branch == "HEAD" {
		branch = ""
	}
	tree := BuildTree(commitInfo.CommitSHA, commitInfo.TreeSHA, branch, commitInfo.CommitTime, rawEntries)

	fetcher := &GitHubPackFetcher{
		Client: client,
		Repo:   cfg.Repo,
		CAS:    cas,
	}
	hydrator := NewHydrator(cas, tree, fetcher, cfg.HydratorOptions)

	// Synchronously prefetch symlinks, .gitignore, and .gitattributes in one small batch
	// (no-op on warm starts when already in CAS).
	if err := hydrator.PrefetchMetadata(ctx); err != nil {
		hydrator.Close()
		return nil, nil, fmt.Errorf("gitfs: prefetch metadata: %w", err)
	}

	return tree, hydrator, nil
}

// CleanRemoteURL returns a token-free HTTPS Git remote URL for .git/config.
func CleanRemoteURL(gitBase, repo string) string {
	if gitBase == "" {
		gitBase = "https://github.com"
	}
	cleanBase := strings.TrimRight(gitBase, "/")
	cleanRepo := strings.TrimSuffix(strings.Trim(repo, "/"), ".git")
	return fmt.Sprintf("%s/%s.git", cleanBase, cleanRepo)
}
