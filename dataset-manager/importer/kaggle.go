package importer

import (
	"archive/zip"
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

// DefaultKaggleEndpoint is the upstream Kaggle API root. Overridable
// per KaggleImporter so tests can point at an httptest server.
const DefaultKaggleEndpoint = "https://www.kaggle.com"

// KaggleConfig configures a KaggleImporter. Username + Key are required
// for any download (Kaggle does not allow anonymous dataset pulls).
// Endpoint and HTTPClient have safe defaults.
type KaggleConfig struct {
	Endpoint    string
	Username    string
	Key         string
	HTTPClient  *http.Client
	StagingRoot string
	UserAgent   string
}

// KaggleImporter pulls dataset files from the Kaggle API. The API
// always returns a ZIP archive — even for single-file datasets — so
// Fetch unzips into a tempdir and returns the unpacked file list.
type KaggleImporter struct {
	cfg KaggleConfig
}

// NewKaggle builds a KaggleImporter. Returns an error if username or
// key is empty (Kaggle rejects unauthenticated requests, so failing
// fast at construction beats a confusing 401 mid-fetch).
func NewKaggle(cfg KaggleConfig) (*KaggleImporter, error) {
	if cfg.Username == "" || cfg.Key == "" {
		return nil, errors.New("kaggle importer: Username and Key are required")
	}
	if cfg.Endpoint == "" {
		cfg.Endpoint = DefaultKaggleEndpoint
	}
	cfg.Endpoint = strings.TrimRight(cfg.Endpoint, "/")
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = &http.Client{Timeout: 5 * time.Minute}
	}
	if cfg.UserAgent == "" {
		cfg.UserAgent = "adam-dataset/0.1"
	}
	return &KaggleImporter{cfg: cfg}, nil
}

// Fetch downloads a Kaggle dataset by ref. ref is "owner/slug" or
// "owner/slug?version=N" — the version query param maps to Kaggle's
// dataset versionNumber and pins the download to a specific snapshot.
// Without it Kaggle serves the latest version.
func (k *KaggleImporter) Fetch(ctx context.Context, ref string) (*Fetched, error) {
	owner, slug, version, err := parseKaggleRef(ref)
	if err != nil {
		return nil, err
	}

	workdir, err := os.MkdirTemp(k.cfg.StagingRoot, "kaggle-fetch-*")
	if err != nil {
		return nil, fmt.Errorf("kaggle importer: mkdtemp: %w", err)
	}
	cleanup := func() error { return os.RemoveAll(workdir) }

	zipPath, err := k.downloadZIP(ctx, owner, slug, version, workdir)
	if err != nil {
		_ = cleanup()
		return nil, err
	}

	// Kaggle returns the zip in workdir; unpack siblings into workdir
	// itself so Files[] is just the unpacked paths.
	files, err := unzipInto(zipPath, workdir)
	if err != nil {
		_ = cleanup()
		return nil, err
	}
	// Remove the zip from the working set so it doesn't end up in
	// dataset_files as a sibling. Best-effort — leaving it behind would
	// just inflate byte_count slightly.
	_ = os.Remove(zipPath)
	files = filterOut(files, zipPath)

	if len(files) == 0 {
		_ = cleanup()
		return nil, fmt.Errorf("kaggle importer: %s/%s zip was empty", owner, slug)
	}
	sort.Strings(files)

	// Best-effort metadata fetch: not fatal if it fails — the download
	// is what matters. CommitHash gets set to versionNumber if the
	// metadata response includes it.
	commit := ""
	license := ""
	if version != "" {
		commit = version
	}
	if meta, mErr := k.fetchMetadata(ctx, owner, slug); mErr == nil {
		if commit == "" && meta.CurrentVersionNumber != 0 {
			commit = fmt.Sprintf("%d", meta.CurrentVersionNumber)
		}
		if meta.LicenseName != "" {
			license = meta.LicenseName
		}
	}

	return &Fetched{
		Source: Source{
			Kind:       "kaggle",
			Ref:        fmt.Sprintf("%s/%s", owner, slug),
			CommitHash: commit,
			License:    license,
			RawMetadata: map[string]any{
				"owner":   owner,
				"slug":    slug,
				"version": version,
			},
		},
		LocalDir: workdir,
		Files:    files,
		Cleanup:  cleanup,
	}, nil
}

type kaggleMeta struct {
	LicenseName          string `json:"licenseName"`
	CurrentVersionNumber int    `json:"currentVersionNumber"`
}

func (k *KaggleImporter) fetchMetadata(ctx context.Context, owner, slug string) (*kaggleMeta, error) {
	u := fmt.Sprintf("%s/api/v1/datasets/view/%s/%s",
		k.cfg.Endpoint, url.PathEscape(owner), url.PathEscape(slug))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	k.applyHeaders(req)
	resp, err := k.cfg.HTTPClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	var m kaggleMeta
	if err := json.NewDecoder(resp.Body).Decode(&m); err != nil {
		return nil, err
	}
	return &m, nil
}

func (k *KaggleImporter) downloadZIP(ctx context.Context, owner, slug, version, workdir string) (string, error) {
	u := fmt.Sprintf("%s/api/v1/datasets/download/%s/%s",
		k.cfg.Endpoint, url.PathEscape(owner), url.PathEscape(slug))
	if version != "" {
		u += "?datasetVersionNumber=" + url.QueryEscape(version)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return "", fmt.Errorf("kaggle importer: build download request: %w", err)
	}
	k.applyHeaders(req)
	req.Header.Set("Accept", "application/zip")

	resp, err := k.cfg.HTTPClient.Do(req)
	if err != nil {
		return "", fmt.Errorf("kaggle importer: download %s/%s: %w", owner, slug, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return "", fmt.Errorf("kaggle importer: download %s/%s: HTTP %d: %s",
			owner, slug, resp.StatusCode, strings.TrimSpace(string(body)))
	}

	zipPath := filepath.Join(workdir, slug+".zip")
	f, err := os.Create(zipPath)
	if err != nil {
		return "", fmt.Errorf("kaggle importer: create zip %q: %w", zipPath, err)
	}
	if _, err := io.Copy(f, resp.Body); err != nil {
		_ = f.Close()
		return "", fmt.Errorf("kaggle importer: write zip %q: %w", zipPath, err)
	}
	if err := f.Close(); err != nil {
		return "", fmt.Errorf("kaggle importer: close zip %q: %w", zipPath, err)
	}
	return zipPath, nil
}

func (k *KaggleImporter) applyHeaders(req *http.Request) {
	req.Header.Set("User-Agent", k.cfg.UserAgent)
	req.Header.Set("Accept", "application/json")
	req.SetBasicAuth(k.cfg.Username, k.cfg.Key)
}

// parseKaggleRef accepts "owner/slug" or "owner/slug?version=N" and
// returns the parts. Empty owner / slug / both-with-extra-slashes are
// rejected so a typo doesn't reach the Kaggle API as a confusing 404.
func parseKaggleRef(ref string) (string, string, string, error) {
	ref = strings.TrimSpace(ref)
	if ref == "" {
		return "", "", "", errors.New("kaggle importer: empty ref")
	}
	version := ""
	if q := strings.Index(ref, "?"); q >= 0 {
		query, err := url.ParseQuery(ref[q+1:])
		if err != nil {
			return "", "", "", fmt.Errorf("kaggle importer: ref %q: %w", ref, err)
		}
		version = query.Get("version")
		ref = ref[:q]
	}
	parts := strings.Split(ref, "/")
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return "", "", "", fmt.Errorf("kaggle importer: ref %q is not in owner/slug form", ref)
	}
	return parts[0], parts[1], version, nil
}

// unzipInto extracts zipPath under destDir and returns the list of
// absolute paths of extracted regular files. Directories are created
// as needed; entries that try to escape destDir via .. are rejected.
func unzipInto(zipPath, destDir string) ([]string, error) {
	r, err := zip.OpenReader(zipPath)
	if err != nil {
		return nil, fmt.Errorf("unzip: open %q: %w", zipPath, err)
	}
	defer r.Close()

	destAbs, err := filepath.Abs(destDir)
	if err != nil {
		return nil, fmt.Errorf("unzip: abs %q: %w", destDir, err)
	}

	var out []string
	for _, e := range r.File {
		// Reject zip-slip: any entry whose cleaned path escapes destAbs.
		target := filepath.Join(destAbs, e.Name)
		if !strings.HasPrefix(target, destAbs+string(os.PathSeparator)) && target != destAbs {
			return nil, fmt.Errorf("unzip: %q would escape %q", e.Name, destDir)
		}
		if e.FileInfo().IsDir() {
			if err := os.MkdirAll(target, 0o755); err != nil {
				return nil, fmt.Errorf("unzip: mkdir %q: %w", target, err)
			}
			continue
		}
		if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
			return nil, fmt.Errorf("unzip: mkdir parent of %q: %w", target, err)
		}

		rc, err := e.Open()
		if err != nil {
			return nil, fmt.Errorf("unzip: open entry %q: %w", e.Name, err)
		}
		w, err := os.Create(target)
		if err != nil {
			rc.Close()
			return nil, fmt.Errorf("unzip: create %q: %w", target, err)
		}
		if _, err := io.Copy(w, rc); err != nil {
			rc.Close()
			w.Close()
			return nil, fmt.Errorf("unzip: write %q: %w", target, err)
		}
		rc.Close()
		if err := w.Close(); err != nil {
			return nil, fmt.Errorf("unzip: close %q: %w", target, err)
		}
		out = append(out, target)
	}
	return out, nil
}

// filterOut returns files with target removed (used to drop the
// download zip after unpack so it doesn't ship as part of the dataset).
func filterOut(files []string, target string) []string {
	out := make([]string, 0, len(files))
	for _, f := range files {
		if f != target {
			out = append(out, f)
		}
	}
	return out
}

var _ Importer = (*KaggleImporter)(nil)
