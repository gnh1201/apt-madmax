// apt-madmax: a caching proxy for APT/YUM repositories that downloads large
// packages in parallel chunks from several mirrors at once.
package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type Server struct {
	cfg         *Config
	client      *http.Client
	probeClient *http.Client
	sums        *checksumStore
	mu          sync.Mutex
	inflight    map[string]*download
	evicting    atomic.Bool
}

func newServer(cfg *Config) *Server {
	tr := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		MaxIdleConnsPerHost:   32,
		IdleConnTimeout:       90 * time.Second,
		ResponseHeaderTimeout: 30 * time.Second,
	}
	return &Server{
		cfg:         cfg,
		client:      &http.Client{Transport: tr},
		probeClient: &http.Client{Transport: tr, Timeout: 10 * time.Second},
		sums:        newChecksumStore(),
		inflight:    map[string]*download{},
	}
}

func dirOf(p string) string { return filepath.Dir(p) }

func isPackage(p string) bool {
	switch path.Ext(p) {
	case ".deb", ".udeb", ".ddeb", ".rpm":
		return true
	}
	return false
}

func contentTypeFor(p string) string {
	if path.Ext(p) == ".rpm" {
		return "application/x-rpm"
	}
	return "application/vnd.debian.binary-package"
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	clean := path.Clean("/" + r.URL.Path)
	repo, rest, _ := strings.Cut(strings.TrimPrefix(clean, "/"), "/")
	mirrors, ok := s.cfg.Repos[repo]
	if !ok || rest == "" {
		http.NotFound(w, r)
		return
	}
	escaped := (&url.URL{Path: "/" + rest}).EscapedPath()
	urls := make([]string, len(mirrors))
	for i, m := range mirrors {
		urls[i] = m + escaped
	}
	key := repo + "/" + rest
	if isPackage(rest) {
		s.servePackage(w, r, key, urls)
		return
	}
	s.proxyIndex(w, r, key, urls)
}

func (s *Server) servePackage(w http.ResponseWriter, r *http.Request, key string, urls []string) {
	dst := filepath.Join(s.cfg.CacheDir, filepath.FromSlash(key))
	s.mu.Lock()
	if _, err := os.Stat(dst); err == nil {
		s.mu.Unlock()
		now := time.Now()
		os.Chtimes(dst, now, now) // mtime = last use, for LRU eviction
		w.Header().Set("Content-Type", contentTypeFor(key))
		http.ServeFile(w, r, dst) // cache hit (also handles client Range requests)
		return
	}
	d := s.inflight[key]
	if d == nil && r.Method == http.MethodHead {
		// HEAD on a cache miss: answer from the mirrors without downloading.
		s.mu.Unlock()
		size, _, _, err := s.probe(urls)
		if err != nil {
			http.Error(w, err.Error(), probeStatus(err))
			return
		}
		w.Header().Set("Content-Type", contentTypeFor(key))
		if size >= 0 {
			w.Header().Set("Content-Length", fmt.Sprint(size))
		}
		w.WriteHeader(http.StatusOK)
		return
	}
	if d == nil {
		var err error
		if d, err = s.startDownload(key, dst, urls); err != nil {
			s.mu.Unlock()
			log.Printf("fetch %s: %v", key, err)
			http.Error(w, err.Error(), probeStatus(err))
			return
		}
		s.inflight[key] = d
	}
	rd, err := os.Open(d.part)
	s.mu.Unlock()
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	d.serve(w, r, rd)
}

// probeStatus maps a download start error to the status sent to the client:
// a file that every mirror reports as missing is a 404 for apt, not a 502.
func probeStatus(err error) int {
	if errors.Is(err, errNotFound) {
		return http.StatusNotFound
	}
	return http.StatusBadGateway
}

var passRequestHeaders = []string{"If-Modified-Since", "If-None-Match", "Range", "Cache-Control"}
var passResponseHeaders = []string{"Content-Type", "Content-Length", "Last-Modified", "ETag", "Content-Range", "Accept-Ranges", "Cache-Control", "Expires"}

// proxyIndex passes index files (InRelease, Packages, repomd.xml, ...) through
// from the first mirror that answers, so every index comes from one consistent
// snapshot. Checksums are learned from Packages / primary.xml on the way.
func (s *Server) proxyIndex(w http.ResponseWriter, r *http.Request, key string, urls []string) {
	kind := indexKind(key)
	// The checksum map lives in memory. If this process has not parsed the
	// index yet (e.g. after a restart), drop the conditional/range headers so
	// the mirror sends the full index instead of 304 and we can learn from it.
	fresh := kind != indexNone && r.Method == http.MethodGet && !s.sums.hasLearned(key)
	var lastErr string
	for _, u := range urls {
		req, err := http.NewRequestWithContext(r.Context(), r.Method, u, nil)
		if err != nil {
			lastErr = err.Error()
			continue
		}
		for _, h := range passRequestHeaders {
			if fresh && h != "Cache-Control" {
				continue
			}
			if v := r.Header.Get(h); v != "" {
				req.Header.Set(h, v)
			}
		}
		req.Header.Set("Accept-Encoding", "identity")
		resp, err := s.client.Do(req)
		if err != nil {
			lastErr = err.Error()
			continue
		}
		if resp.StatusCode >= 500 {
			resp.Body.Close()
			lastErr = u + ": " + resp.Status
			continue
		}
		defer resp.Body.Close()
		for _, h := range passResponseHeaders {
			if v := resp.Header.Get(h); v != "" {
				w.Header().Set(h, v)
			}
		}
		w.WriteHeader(resp.StatusCode)
		if r.Method != http.MethodGet || resp.StatusCode != http.StatusOK || kind == indexNone {
			io.Copy(w, resp.Body)
			return
		}
		pr, pw := io.Pipe()
		parsed := make(chan struct{})
		go func() {
			defer close(parsed)
			n, err := s.sums.learn(key, kind, pr)
			if err != nil {
				log.Printf("index %s: parse: %v", key, err)
			} else {
				s.sums.markLearned(key)
				if n > 0 {
					log.Printf("index %s: learned %d checksums", key, n)
				}
			}
			io.Copy(io.Discard, pr)
		}()
		_, err = io.Copy(io.MultiWriter(w, pw), resp.Body)
		pw.CloseWithError(err)
		<-parsed
		return
	}
	http.Error(w, "all mirrors failed: "+lastErr, http.StatusBadGateway)
}

func main() {
	cfgPath := flag.String("config", "config.json", "path to the JSON config file")
	flag.Parse()
	cfg, err := loadConfig(*cfgPath)
	if err != nil {
		log.Fatal(err)
	}
	if err := os.MkdirAll(cfg.CacheDir, 0o755); err != nil {
		log.Fatal(err)
	}
	for name, m := range cfg.Repos {
		log.Printf("repo /%s/ -> %s", name, strings.Join(m, ", "))
	}
	log.Printf("apt-madmax listening on %s (cache %s)", cfg.Listen, cfg.CacheDir)
	hs := &http.Server{
		Addr:              cfg.Listen,
		Handler:           newServer(cfg),
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		IdleTimeout:       120 * time.Second,
		// No WriteTimeout: large packages are streamed for as long as the
		// client keeps reading; stalled mirrors are bounded by chunk_timeout_ms.
	}
	log.Fatal(hs.ListenAndServe())
}
