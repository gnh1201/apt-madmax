package main

import (
	"bytes"
	"compress/gzip"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ulikunitz/xz"
)

// fakeMirror serves a tiny Debian archive with Range support.
func fakeMirror(t *testing.T, files map[string][]byte, hits *atomic.Int64, noRange bool) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, ok := files[r.URL.Path]
		if !ok {
			http.NotFound(w, r)
			return
		}
		if hits != nil && r.Method == http.MethodGet {
			hits.Add(1)
		}
		if noRange {
			w.Header().Set("Content-Length", fmt.Sprint(len(b)))
			w.Write(b)
			return
		}
		http.ServeContent(w, r, "", time.Time{}, bytes.NewReader(b))
	}))
}

func setup(t *testing.T, size int, badSum bool, noRange bool) (*httptest.Server, []byte, []*atomic.Int64, string) {
	pkg := make([]byte, size)
	rand.Read(pkg)
	sum := sha256.Sum256(pkg)
	hexsum := hex.EncodeToString(sum[:])
	if badSum {
		hexsum = strings.Repeat("0", 64)
	}
	var idx bytes.Buffer
	zw := gzip.NewWriter(&idx)
	fmt.Fprintf(zw, "Package: foo\nFilename: pool/main/f/foo/foo_1.0_amd64.deb\nSHA256: %s\n\n", hexsum)
	zw.Close()
	files := map[string][]byte{
		"/dists/test/main/binary-amd64/Packages.gz": idx.Bytes(),
		"/pool/main/f/foo/foo_1.0_amd64.deb":        pkg,
	}
	var mirrors []string
	var hits []*atomic.Int64
	for i := 0; i < 3; i++ {
		h := &atomic.Int64{}
		m := fakeMirror(t, files, h, noRange)
		t.Cleanup(m.Close)
		mirrors = append(mirrors, m.URL)
		hits = append(hits, h)
	}
	cache := t.TempDir()
	cfg := &Config{CacheDir: cache, ChunkSize: 64 << 10, MinSplitSize: 256 << 10, Repos: map[string][]string{"deb": mirrors}}
	if err := cfg.applyDefaults(); err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(newServer(cfg))
	t.Cleanup(srv.Close)
	return srv, pkg, hits, cache
}

func get(t *testing.T, u string) []byte {
	resp, err := http.Get(u)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != 200 {
		t.Fatalf("%s: %s", u, resp.Status)
	}
	return b
}

func waitCached(path string) bool {
	for i := 0; i < 100; i++ {
		if _, err := os.Stat(path); err == nil {
			return true
		}
		time.Sleep(20 * time.Millisecond)
	}
	return false
}

func testFetch(t *testing.T, size int, noRange bool) {
	srv, pkg, hits, cache := setup(t, size, false, noRange)
	get(t, srv.URL+"/deb/dists/test/main/binary-amd64/Packages.gz")
	got := get(t, srv.URL+"/deb/pool/main/f/foo/foo_1.0_amd64.deb")
	if !bytes.Equal(got, pkg) {
		t.Fatal("served content differs")
	}
	dst := filepath.Join(cache, "deb/pool/main/f/foo/foo_1.0_amd64.deb")
	if !waitCached(dst) {
		t.Fatal("not cached")
	}
	used := 0
	for _, h := range hits {
		if h.Load() > 0 {
			used++
		}
	}
	t.Logf("size=%d mirrors used=%d", size, used)
	if !bytes.Equal(get(t, srv.URL+"/deb/pool/main/f/foo/foo_1.0_amd64.deb"), pkg) {
		t.Fatal("cache hit content differs")
	}
}

func TestSplitDownload(t *testing.T)  { testFetch(t, 1<<20+12345, false) }
func TestSmallDownload(t *testing.T)  { testFetch(t, 1000, false) }
func TestNoRangeMirrors(t *testing.T) { testFetch(t, 1<<20, true) }

func TestChecksumMismatchNotCached(t *testing.T) {
	srv, _, _, cache := setup(t, 1<<20, true, false)
	get(t, srv.URL+"/deb/dists/test/main/binary-amd64/Packages.gz")
	get(t, srv.URL+"/deb/pool/main/f/foo/foo_1.0_amd64.deb")
	time.Sleep(300 * time.Millisecond)
	if _, err := os.Stat(filepath.Join(cache, "deb/pool/main/f/foo/foo_1.0_amd64.deb")); err == nil {
		t.Fatal("file with wrong SHA256 must not be cached")
	}
}

func TestLearnXZIndex(t *testing.T) {
	var idx bytes.Buffer
	zw, err := xz.NewWriter(&idx)
	if err != nil {
		t.Fatal(err)
	}
	sum := strings.Repeat("ab", 32)
	fmt.Fprintf(zw, "Package: foo\nFilename: pool/main/f/foo/foo_1.0_amd64.deb\nSHA256: %s\n\n", sum)
	zw.Close()
	for _, p := range []string{
		"deb/dists/test/main/binary-amd64/Packages.xz",
		"deb/dists/test/main/binary-amd64/by-hash/SHA256/" + strings.Repeat("cd", 32),
	} {
		cs := newChecksumStore()
		n, err := cs.learn(p, indexKind(p), bytes.NewReader(idx.Bytes()))
		if err != nil || n != 1 {
			t.Fatalf("%s: learned %d, err %v", p, n, err)
		}
		if got, _ := cs.get("deb/pool/main/f/foo/foo_1.0_amd64.deb"); got != sum {
			t.Fatalf("%s: got sum %q", p, got)
		}
	}
}

func TestMissingPackageIs404(t *testing.T) {
	srv, _, _, _ := setup(t, 1000, false, false)
	for _, m := range []string{http.MethodGet, http.MethodHead} {
		req, _ := http.NewRequest(m, srv.URL+"/deb/pool/main/n/nope/nope_1.0_amd64.deb", nil)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("%s: got %s, want 404", m, resp.Status)
		}
	}
}

func TestHeadDoesNotDownload(t *testing.T) {
	srv, _, hits, cache := setup(t, 1<<20, false, false)
	resp, err := http.Head(srv.URL + "/deb/pool/main/f/foo/foo_1.0_amd64.deb")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 200 || resp.ContentLength != 1<<20 {
		t.Fatalf("HEAD: %s, length %d", resp.Status, resp.ContentLength)
	}
	for _, h := range hits {
		if h.Load() != 0 {
			t.Fatal("HEAD must not download the file")
		}
	}
	if _, err := os.Stat(filepath.Join(cache, "deb/pool/main/f/foo/foo_1.0_amd64.deb.part")); err == nil {
		t.Fatal("HEAD must not create a part file")
	}
}

func TestConditionalIndexAfterRestart(t *testing.T) {
	sum := strings.Repeat("ab", 32)
	var idx bytes.Buffer
	zw := gzip.NewWriter(&idx)
	fmt.Fprintf(zw, "Package: foo\nFilename: pool/main/f/foo/foo_1.0_amd64.deb\nSHA256: %s\n\n", sum)
	zw.Close()
	mirror := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("If-Modified-Since") != "" {
			w.WriteHeader(http.StatusNotModified) // apt already has this index
			return
		}
		w.Write(idx.Bytes())
	}))
	defer mirror.Close()
	cfg := &Config{CacheDir: t.TempDir(), Repos: map[string][]string{"deb": {mirror.URL}}}
	if err := cfg.applyDefaults(); err != nil {
		t.Fatal(err)
	}
	s := newServer(cfg) // a freshly (re)started proxy with an empty checksum map
	srv := httptest.NewServer(s)
	defer srv.Close()
	status := func() int {
		req, _ := http.NewRequest(http.MethodGet, srv.URL+"/deb/dists/test/main/binary-amd64/Packages.gz", nil)
		req.Header.Set("If-Modified-Since", "Wed, 09 Dec 2026 00:00:00 GMT")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		return resp.StatusCode
	}
	if got := status(); got != http.StatusOK {
		t.Fatalf("first conditional request after start: got %d, want 200", got)
	}
	if got, _ := s.sums.get("deb/pool/main/f/foo/foo_1.0_amd64.deb"); got != sum {
		t.Fatalf("checksum not learned: %q", got)
	}
	if got := status(); got != http.StatusNotModified {
		t.Fatalf("later conditional request: got %d, want 304 passed through", got)
	}
}

func TestEvictOldestFirst(t *testing.T) {
	dir := t.TempDir()
	s := newServer(&Config{CacheDir: dir})
	now := time.Now()
	for i, name := range []string{"old.deb", "mid.deb", "new.deb", "x.deb.part"} {
		p := filepath.Join(dir, "deb", name)
		os.MkdirAll(filepath.Dir(p), 0o755)
		os.WriteFile(p, make([]byte, 1000), 0o644)
		mt := now.Add(time.Duration(i-3) * time.Hour)
		os.Chtimes(p, mt, mt)
	}
	s.evict(2000)
	for name, want := range map[string]bool{"old.deb": false, "mid.deb": true, "new.deb": true, "x.deb.part": true} {
		_, err := os.Stat(filepath.Join(dir, "deb", name))
		if (err == nil) != want {
			t.Fatalf("%s: exists=%v, want %v", name, err == nil, want)
		}
	}
}
