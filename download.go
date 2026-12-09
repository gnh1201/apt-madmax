package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

var (
	errNoMirror = errors.New("no healthy mirror left for this file")
	errNotFound = errors.New("not found on any mirror")
)

// chunk is one byte range [off, end] of a split download.
type chunk struct {
	off, end   int64
	done       chan struct{}
	once       sync.Once
	err        error
	attempts   atomic.Int32
	lastMirror atomic.Int32
	hedged     atomic.Bool
}

// download is one in-flight fetch of a package file. Every client asking for
// the same file while it is in flight attaches to the same download.
type download struct {
	srv     *Server
	key     string // "<repo>/<path>"
	dst     string // final cache path
	part    string // dst + ".part"
	size    int64  // -1 when unknown
	split   bool
	mirrors []string // full URLs of the file, one per mirror
	file    *os.File // writer

	// split mode
	chunks    []*chunk
	jobs      chan *chunk
	bad       []atomic.Bool
	workers   atomic.Int64
	remaining atomic.Int64

	// stream mode
	mu         sync.Mutex
	cond       *sync.Cond
	written    int64
	streamDone bool
	streamErr  error

	finished chan struct{}
}

type probeResult struct {
	url      string
	size     int64
	ranges   bool
	ok       bool
	notFound bool
}

// probe sends HEAD to every mirror in parallel. The first mirror in config
// order that has the file defines the size; mirrors that report another size
// (out of sync) or no Range support are not used for split downloads.
func (s *Server) probe(urls []string) (size int64, all []string, ranged []string, err error) {
	res := make([]probeResult, len(urls))
	var wg sync.WaitGroup
	for i, u := range urls {
		wg.Add(1)
		go func(i int, u string) {
			defer wg.Done()
			req, e := http.NewRequest(http.MethodHead, u, nil)
			if e != nil {
				return
			}
			req.Header.Set("Accept-Encoding", "identity")
			resp, e := s.probeClient.Do(req)
			if e != nil {
				return
			}
			resp.Body.Close()
			if resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusGone {
				res[i].notFound = true
				return
			}
			if resp.StatusCode != http.StatusOK {
				return
			}
			res[i] = probeResult{u, resp.ContentLength, resp.Header.Get("Accept-Ranges") == "bytes", true, false}
		}(i, u)
	}
	wg.Wait()
	size = -2
	for _, r := range res {
		if !r.ok {
			continue
		}
		if size == -2 {
			size = r.size
		}
		if r.size != size {
			continue
		}
		all = append(all, r.url)
		if r.ranges && size > 0 {
			ranged = append(ranged, r.url)
		}
	}
	if size == -2 {
		// No mirror has it: 404 if at least one mirror said so, else a mirror error.
		for _, r := range res {
			if r.notFound {
				return 0, nil, nil, errNotFound
			}
		}
		return 0, nil, nil, errNoMirror
	}
	return size, all, ranged, nil
}

func (s *Server) startDownload(key, dst string, urls []string) (*download, error) {
	size, all, ranged, err := s.probe(urls)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(dirOf(dst), 0o755); err != nil {
		return nil, err
	}
	f, err := os.Create(dst + ".part")
	if err != nil {
		return nil, err
	}
	d := &download{srv: s, key: key, dst: dst, part: dst + ".part", size: size, file: f, finished: make(chan struct{})}
	d.cond = sync.NewCond(&d.mu)
	if size >= s.cfg.MinSplitSize && len(ranged) > 0 {
		if err := f.Truncate(size); err != nil {
			f.Close()
			os.Remove(d.part)
			return nil, err
		}
		d.split = true
		d.mirrors = ranged
		d.runSplit() // builds the chunk list before any client attaches; workers run in goroutines
	} else {
		d.mirrors = all
		go d.runStream()
	}
	log.Printf("fetch %s size=%d split=%v mirrors=%d", key, size, d.split, len(d.mirrors))
	return d, nil
}

// ---- split mode: many chunks from many mirrors at once ----

func (d *download) runSplit() {
	cs := d.srv.cfg.ChunkSize
	for off := int64(0); off < d.size; off += cs {
		c := &chunk{off: off, end: min(off+cs, d.size) - 1, done: make(chan struct{})}
		c.lastMirror.Store(-1)
		d.chunks = append(d.chunks, c)
	}
	d.remaining.Store(int64(len(d.chunks)))
	d.jobs = make(chan *chunk, len(d.chunks)*(d.srv.cfg.MaxChunkAttempts+2))
	for _, c := range d.chunks {
		d.jobs <- c
	}
	d.bad = make([]atomic.Bool, len(d.mirrors))
	n := len(d.mirrors) * d.srv.cfg.WorkersPerMirror
	d.workers.Store(int64(n))
	// Shared queue: faster mirrors naturally take more chunks.
	for k := 0; k < d.srv.cfg.WorkersPerMirror; k++ {
		for i := range d.mirrors {
			go d.worker(i)
		}
	}
}

func (d *download) worker(i int) {
	defer func() {
		if d.workers.Add(-1) == 0 {
			// Last worker gone: fail whatever is still pending.
			for _, c := range d.chunks {
				d.resolve(c, nil, errNoMirror)
			}
		}
	}()
	for {
		if d.bad[i].Load() {
			return
		}
		select {
		case <-d.finished:
			return
		case c := <-d.jobs:
			select {
			case <-c.done:
				continue // already served by a hedged request
			default:
			}
			c.lastMirror.Store(int32(i))
			data, err := d.srv.fetchRange(d.mirrors[i], c.off, c.end)
			if err != nil {
				log.Printf("chunk %s [%d-%d] from %s: %v (mirror disabled for this file)", d.key, c.off, c.end, d.mirrors[i], err)
				d.bad[i].Store(true)
				if int(c.attempts.Add(1)) < d.srv.cfg.MaxChunkAttempts {
					d.jobs <- c
				} else {
					d.resolve(c, nil, err)
				}
				return
			}
			d.resolve(c, data, nil)
		}
	}
}

// resolve completes a chunk exactly once: writes its data to the part file and
// wakes the serving loops waiting on it.
func (d *download) resolve(c *chunk, data []byte, err error) {
	c.once.Do(func() {
		if err == nil {
			_, err = d.file.WriteAt(data, c.off)
		}
		c.err = err
		close(c.done)
		if d.remaining.Add(-1) == 0 {
			go d.finish()
		}
	})
}

// hedge re-requests a slow chunk from another healthy mirror; whichever
// response arrives first wins.
func (d *download) hedge(c *chunk) {
	if c.hedged.Swap(true) {
		return
	}
	last := int(c.lastMirror.Load())
	pick := -1
	for i := range d.mirrors {
		if i != last && !d.bad[i].Load() {
			pick = i
			break
		}
	}
	if pick < 0 {
		return
	}
	go func() {
		data, err := d.srv.fetchRange(d.mirrors[pick], c.off, c.end)
		if err != nil {
			log.Printf("hedge %s [%d-%d] from %s: %v", d.key, c.off, c.end, d.mirrors[pick], err)
			return
		}
		d.resolve(c, data, nil)
	}()
}

func (s *Server) fetchRange(u string, off, end int64) ([]byte, error) {
	// A stalled mirror must not hold a chunk (and its worker) forever.
	ctx, cancel := context.WithTimeout(context.Background(), s.cfg.chunkTimeout())
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", off, end))
	req.Header.Set("Accept-Encoding", "identity")
	resp, err := s.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusPartialContent {
		return nil, fmt.Errorf("expected 206, got %s", resp.Status)
	}
	if cr := resp.Header.Get("Content-Range"); !strings.HasPrefix(cr, fmt.Sprintf("bytes %d-%d/", off, end)) {
		return nil, fmt.Errorf("unexpected Content-Range %q", cr)
	}
	want := end - off + 1
	data, err := io.ReadAll(io.LimitReader(resp.Body, want+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) != want {
		return nil, fmt.Errorf("short chunk: got %d of %d bytes", len(data), want)
	}
	return data, nil
}

// ---- stream mode: small files or mirrors without Range support ----

type progressWriter struct{ d *download }

func (p progressWriter) Write(b []byte) (int, error) {
	n, err := p.d.file.Write(b)
	p.d.mu.Lock()
	p.d.written += int64(n)
	p.d.cond.Broadcast()
	p.d.mu.Unlock()
	return n, err
}

func (d *download) runStream() {
	var err error = errNoMirror
	for _, u := range d.mirrors {
		var resp *http.Response
		req, e := http.NewRequest(http.MethodGet, u, nil)
		if e != nil {
			err = e
			continue
		}
		req.Header.Set("Accept-Encoding", "identity")
		resp, e = d.srv.client.Do(req)
		if e != nil {
			err = e
			continue
		}
		if resp.StatusCode != http.StatusOK {
			resp.Body.Close()
			err = fmt.Errorf("%s: %s", u, resp.Status)
			continue
		}
		n, e := io.Copy(progressWriter{d}, resp.Body)
		resp.Body.Close()
		if e == nil && d.size >= 0 && n != d.size {
			e = fmt.Errorf("%s: got %d of %d bytes", u, n, d.size)
		}
		err = e
		break // bytes may already be streamed to clients: never switch mirrors mid-file
	}
	d.mu.Lock()
	d.streamDone, d.streamErr = true, err
	d.cond.Broadcast()
	d.mu.Unlock()
	d.finish()
}

// ---- completion: verify and publish to the cache ----

func (d *download) finish() {
	var err error
	if d.split {
		for _, c := range d.chunks {
			if c.err != nil {
				err = c.err
				break
			}
		}
	} else {
		err = d.streamErr
	}
	if e := d.file.Sync(); err == nil && e != nil {
		err = e
	}
	d.file.Close()
	if err == nil {
		err = d.verify()
	}
	d.srv.mu.Lock()
	delete(d.srv.inflight, d.key)
	if err == nil {
		err = os.Rename(d.part, d.dst)
	}
	if err != nil {
		os.Remove(d.part)
	}
	d.srv.mu.Unlock()
	if err != nil {
		log.Printf("fetch %s failed, not cached: %v", d.key, err)
	} else {
		log.Printf("fetch %s cached", d.key)
		d.srv.maybeEvict()
	}
	close(d.finished)
}

func (d *download) verify() error {
	want, ok := d.srv.sums.get(d.key)
	if !ok {
		if d.srv.cfg.RequireChecksum {
			return fmt.Errorf("no known SHA256 (require_checksum is on)")
		}
		return nil
	}
	f, err := os.Open(d.part)
	if err != nil {
		return err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return err
	}
	if got := hex.EncodeToString(h.Sum(nil)); got != want {
		return fmt.Errorf("SHA256 mismatch: got %s, want %s", got, want)
	}
	return nil
}

// ---- serving an in-flight download ----

// serve streams the file to one client in order. rd is a read handle on the
// part file opened while the download was registered as in flight.
func (d *download) serve(w http.ResponseWriter, r *http.Request, rd *os.File) {
	defer rd.Close()
	w.Header().Set("Content-Type", contentTypeFor(d.key))
	if d.size >= 0 {
		w.Header().Set("Content-Length", fmt.Sprint(d.size))
	}
	w.WriteHeader(http.StatusOK)
	if r.Method == http.MethodHead {
		return
	}
	fl, _ := w.(http.Flusher)
	if d.split {
		hedgeAfter := d.srv.cfg.hedgeAfter()
		for _, c := range d.chunks {
			// Serve sequentially: only send the next chunk once it is complete.
			select {
			case <-c.done:
			case <-r.Context().Done():
				return
			case <-time.After(hedgeAfter):
				d.hedge(c)
				select {
				case <-c.done:
				case <-r.Context().Done():
					return
				}
			}
			if c.err != nil {
				panic(http.ErrAbortHandler)
			}
			if _, err := io.Copy(w, io.NewSectionReader(rd, c.off, c.end-c.off+1)); err != nil {
				return
			}
			if fl != nil {
				fl.Flush()
			}
		}
		return
	}
	var pos int64
	for {
		d.mu.Lock()
		for d.written <= pos && !d.streamDone {
			d.cond.Wait()
		}
		avail, done, err := d.written, d.streamDone, d.streamErr
		d.mu.Unlock()
		if avail > pos {
			if _, e := io.Copy(w, io.NewSectionReader(rd, pos, avail-pos)); e != nil {
				return
			}
			pos = avail
			if fl != nil {
				fl.Flush()
			}
			continue
		}
		if done {
			if err != nil {
				panic(http.ErrAbortHandler)
			}
			return
		}
	}
}
