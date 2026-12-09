package main

import (
	"io/fs"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// maybeEvict starts one background eviction pass when max_cache_mb is set.
func (s *Server) maybeEvict() {
	if s.cfg.MaxCacheMB <= 0 || !s.evicting.CompareAndSwap(false, true) {
		return
	}
	go func() {
		defer s.evicting.Store(false)
		s.evict(s.cfg.MaxCacheMB << 20)
	}()
}

// evict removes the least recently used cached packages (oldest mtime first;
// cache hits refresh the mtime) until the cache fits in limit bytes.
// In-flight "*.part" files are never touched.
func (s *Server) evict(limit int64) {
	type entry struct {
		path string
		size int64
		mod  time.Time
	}
	var files []entry
	var total int64
	filepath.WalkDir(s.cfg.CacheDir, func(p string, de fs.DirEntry, err error) error {
		if err != nil || de.IsDir() || strings.HasSuffix(p, ".part") {
			return nil
		}
		info, err := de.Info()
		if err != nil || !info.Mode().IsRegular() {
			return nil
		}
		files = append(files, entry{p, info.Size(), info.ModTime()})
		total += info.Size()
		return nil
	})
	if total <= limit {
		return
	}
	sort.Slice(files, func(i, j int) bool { return files[i].mod.Before(files[j].mod) })
	removed := 0
	for _, f := range files {
		if total <= limit {
			break
		}
		if err := os.Remove(f.path); err == nil {
			total -= f.size
			removed++
		}
	}
	log.Printf("cache: evicted %d files, %d MiB in use (limit %d MiB)", removed, total>>20, limit>>20)
}
