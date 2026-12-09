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
