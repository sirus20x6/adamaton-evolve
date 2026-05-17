package importer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// DefaultHFEndpoint is the upstream HuggingFace Hub root. Overridable
// per HFImporter so tests can point at an httptest server.
const DefaultHFEndpoint = "https://huggingface.co"

// HFConfig configures an HFImporter. Endpoint and HTTPClient have
// safe defaults; Token is optional (only required for private/gated
// datasets) and is sent as a Bearer header.
type HFConfig struct {
	Endpoint   string
	Token      string
	HTTPClient *http.Client
	// StagingRoot is the parent directory for per-fetch tempdirs. Empty
	// means os.TempDir(). Useful for tests that want to inspect the
	// staging directory, or for production deployments that prefer to
	// confine downloads to a known volume.
	StagingRoot string
	// UserAgent is sent on every request. Defaults to "adam-dataset/0.1".
	UserAgent string
}

// HFImporter pulls dataset files from the HuggingFace Hub via the
// public REST API. LFS-stored files are handled transparently because
// /resolve/ follows the LFS pointer redirect server-side; the response
// body is always the real bytes.
type HFImporter struct {
	cfg HFConfig
}

// NewHF builds an HFImporter. Defaults: 60s HTTP timeout (per request,
// not per fetch — large LFS files may need longer; consider raising
// for big datasets), public Hub endpoint, no token.
func NewHF(cfg HFConfig) *HFImporter {
	if cfg.Endpoint == "" {
		cfg.Endpoint = DefaultHFEndpoint
	}
	cfg.Endpoint = strings.TrimRight(cfg.Endpoint, "/")
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = &http.Client{Timeout: 60 * time.Second}
	}
	if cfg.UserAgent == "" {
		cfg.UserAgent = "adam-dataset/0.1"
	}
	return &HFImporter{cfg: cfg}
}

// Fetch resolves ref (a HuggingFace dataset repo, optionally with
// @revision suffix), downloads every sibling into a fresh tempdir, and
// returns a Fetched whose Cleanup removes the tempdir.
//
// ref forms:
//
//	owner/name              -> revision = "main"
//	owner/name@branch       -> revision = "branch"
//	owner/name@deadbeef     -> revision = "deadbeef" (sha or short sha)
//	owner/name@refs/convert/parquet
func (h *HFImporter) Fetch(ctx context.Context, ref string) (*Fetched, error) {
	repo, revision, err := parseHFRef(ref)
	if err != nil {
		return nil, err
	}

	meta, err := h.fetchMetadata(ctx, repo, revision)
	if err != nil {
		return nil, err
	}
	if len(meta.Siblings) == 0 {
		return nil, fmt.Errorf("hf importer: dataset %q@%s has no siblings", repo, revision)
	}

	workdir, err := os.MkdirTemp(h.cfg.StagingRoot, "hf-fetch-*")
	if err != nil {
		return nil, fmt.Errorf("hf importer: mkdtemp: %w", err)
	}
	cleanup := func() error { return os.RemoveAll(workdir) }

	// Pre-sort siblings so the resulting Files slice is deterministic
	// regardless of Hub response ordering.
	sort.Slice(meta.Siblings, func(i, j int) bool {
		return meta.Siblings[i].RFilename < meta.Siblings[j].RFilename
	})

	files := make([]string, 0, len(meta.Siblings))
	for _, sib := range meta.Siblings {
		if isMetadataOnly(sib.RFilename) {
			// Skip Hub-specific repo files — README.md, .gitattributes,
			// and friends. They are not part of the dataset content.
			continue
		}
		dest := filepath.Join(workdir, filepath.FromSlash(sib.RFilename))
		if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
			_ = cleanup()
			return nil, fmt.Errorf("hf importer: mkdir %q: %w", filepath.Dir(dest), err)
		}
		if err := h.downloadOne(ctx, repo, meta.Sha, sib.RFilename, dest); err != nil {
			_ = cleanup()
			return nil, err
		}
		files = append(files, dest)
	}
	if len(files) == 0 {
		_ = cleanup()
		return nil, fmt.Errorf("hf importer: dataset %q@%s contained only metadata files", repo, revision)
	}

	license := ""
	if meta.CardData != nil && meta.CardData.License != "" {
		license = meta.CardData.License
	}
	raw := map[string]any{
		"repo":     repo,
		"revision": revision,
		"siblings": len(meta.Siblings),
		"tags":     meta.Tags,
	}

	return &Fetched{
		Source: Source{
			Kind:        "huggingface",
			Ref:         fmt.Sprintf("%s@%s", repo, revision),
			CommitHash:  meta.Sha,
			License:     license,
			RawMetadata: raw,
		},
		LocalDir: workdir,
		Files:    files,
		Cleanup:  cleanup,
	}, nil
}

// hfDatasetMeta is the subset of the Hub /api/datasets response we
// care about. The full payload is much larger; unmarshalling only the
// fields we use keeps the importer resilient to upstream additions.
type hfDatasetMeta struct {
	Sha      string `json:"sha"`
	Siblings []struct {
		RFilename string `json:"rfilename"`
	} `json:"siblings"`
	CardData *struct {
		License string `json:"license"`
	} `json:"cardData"`
	Tags []string `json:"tags"`
}

func (h *HFImporter) fetchMetadata(ctx context.Context, repo, revision string) (*hfDatasetMeta, error) {
	u := fmt.Sprintf("%s/api/datasets/%s", h.cfg.Endpoint, repo)
	if revision != "" {
		u += "?revision=" + url.QueryEscape(revision)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, fmt.Errorf("hf importer: build meta request: %w", err)
	}
	h.applyHeaders(req)

	resp, err := h.cfg.HTTPClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("hf importer: get metadata %q@%s: %w", repo, revision, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, fmt.Errorf("hf importer: metadata %q@%s: HTTP %d: %s",
			repo, revision, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var meta hfDatasetMeta
	if err := json.NewDecoder(resp.Body).Decode(&meta); err != nil {
		return nil, fmt.Errorf("hf importer: decode metadata %q@%s: %w", repo, revision, err)
	}
	if meta.Sha == "" {
		return nil, fmt.Errorf("hf importer: metadata %q@%s returned empty sha", repo, revision)
	}
	return &meta, nil
}

func (h *HFImporter) downloadOne(ctx context.Context, repo, sha, rfilename, dest string) error {
	u := fmt.Sprintf("%s/datasets/%s/resolve/%s/%s",
		h.cfg.Endpoint, repo, url.PathEscape(sha), escapePath(rfilename))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return fmt.Errorf("hf importer: build download request %q: %w", rfilename, err)
	}
	h.applyHeaders(req)

	resp, err := h.cfg.HTTPClient.Do(req)
	if err != nil {
		return fmt.Errorf("hf importer: download %q: %w", rfilename, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("hf importer: download %q: HTTP %d: %s",
			rfilename, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	f, err := os.Create(dest)
	if err != nil {
		return fmt.Errorf("hf importer: create %q: %w", dest, err)
	}
	if _, err := io.Copy(f, resp.Body); err != nil {
		_ = f.Close()
		_ = os.Remove(dest)
		return fmt.Errorf("hf importer: write %q: %w", dest, err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("hf importer: close %q: %w", dest, err)
	}
	return nil
}

func (h *HFImporter) applyHeaders(req *http.Request) {
	req.Header.Set("User-Agent", h.cfg.UserAgent)
	req.Header.Set("Accept", "application/json")
	if h.cfg.Token != "" {
		req.Header.Set("Authorization", "Bearer "+h.cfg.Token)
	}
}

// parseHFRef splits "owner/name[@revision]" into repo + revision.
// Default revision is "main" when none is specified.
func parseHFRef(ref string) (string, string, error) {
	ref = strings.TrimSpace(ref)
	if ref == "" {
		return "", "", errors.New("hf importer: empty ref")
	}
	repo := ref
	revision := "main"
	if at := strings.Index(ref, "@"); at >= 0 {
		repo = ref[:at]
		revision = ref[at+1:]
	}
	if repo == "" || !strings.Contains(repo, "/") {
		return "", "", fmt.Errorf("hf importer: ref %q is not in owner/name form", ref)
	}
	if revision == "" {
		return "", "", fmt.Errorf("hf importer: ref %q has empty revision", ref)
	}
	return repo, revision, nil
}

// escapePath escapes individual path segments while preserving the /
// separators — net/url.PathEscape would also escape slashes.
func escapePath(p string) string {
	parts := strings.Split(p, "/")
	for i, s := range parts {
		parts[i] = url.PathEscape(s)
	}
	return strings.Join(parts, "/")
}

// isMetadataOnly returns true for repo-management files that are not
// part of the dataset content. README, .gitattributes, etc. The list
// is conservative — anything else (including subdirectory files) is
// treated as data and downloaded.
func isMetadataOnly(rfilename string) bool {
	base := filepath.Base(rfilename)
	switch base {
	case "README.md", ".gitattributes", ".gitignore":
		return true
	}
	return false
}

var _ Importer = (*HFImporter)(nil)
