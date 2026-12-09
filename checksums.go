package main

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"encoding/xml"
	"io"
	"path"
	"strings"
	"sync"

	"github.com/ulikunitz/xz"
)

// checksumStore maps a cache key ("<repo>/<path inside the archive>") to the
// expected SHA256 learned from the indexes that passed through the proxy.
type checksumStore struct {
	mu      sync.RWMutex
	m       map[string]string
	learned map[string]bool // index keys parsed since this process started
}

func newChecksumStore() *checksumStore {
	return &checksumStore{m: map[string]string{}, learned: map[string]bool{}}
}

// hasLearned reports whether the index at key was parsed by this process.
// Until it was, the proxy fetches it without conditional headers so a 304
// after a restart cannot leave the checksums unlearned.
func (s *checksumStore) hasLearned(key string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.learned[key]
}

func (s *checksumStore) markLearned(key string) {
	s.mu.Lock()
	s.learned[key] = true
	s.mu.Unlock()
}

func (s *checksumStore) get(key string) (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	v, ok := s.m[key]
	return v, ok
}

func (s *checksumStore) set(key, sum string) {
	s.mu.Lock()
	s.m[key] = strings.ToLower(sum)
	s.mu.Unlock()
}

const (
	indexNone = iota
	indexDeb
	indexRpm
)

// indexKind tells whether a proxied (cleaned, repo-prefixed) path is an index
// we can learn checksums from. Plain, gzip and xz compressed indexes are
// supported.
func indexKind(p string) int {
	base := path.Base(p)
	switch {
	case base == "Packages" || base == "Packages.gz" || base == "Packages.xz":
		return indexDeb
	case strings.Contains(p, "/binary-") && strings.Contains(p, "/by-hash/SHA256/"):
		return indexDeb // Acquire-By-Hash: the name is the hash, sniff the content
	case strings.HasSuffix(base, "primary.xml") || strings.HasSuffix(base, "primary.xml.gz") || strings.HasSuffix(base, "primary.xml.xz"):
		return indexRpm
	}
	return indexNone
}

// maybeDecompress returns a reader that transparently decompresses gzip or xz
// input. Other compressions (zstd, bzip2) are reported as unsupported via ok=false.
func maybeDecompress(r io.Reader) (io.Reader, bool, error) {
	br := bufio.NewReader(r)
	magic, err := br.Peek(6)
	if err != nil && err != io.EOF {
		return nil, false, err
	}
	switch {
	case bytes.HasPrefix(magic, []byte{0x1f, 0x8b}):
		zr, err := gzip.NewReader(br)
		if err != nil {
			return nil, false, err
		}
		return zr, true, nil
	case bytes.HasPrefix(magic, []byte{0xfd, '7', 'z', 'X', 'Z', 0x00}):
		zr, err := xz.NewReader(br)
		if err != nil {
			return nil, false, err
		}
		return zr, true, nil
	case bytes.HasPrefix(magic, []byte{0x28, 0xb5, 0x2f, 0xfd}),
		bytes.HasPrefix(magic, []byte("BZh")):
		return nil, false, nil
	}
	return br, true, nil
}

// learn parses an index body and records the checksums it lists.
// p is the cleaned request path without the leading slash, e.g.
// "ubuntu/dists/noble/main/binary-amd64/Packages.gz".
func (s *checksumStore) learn(p string, kind int, r io.Reader) (int, error) {
	rd, ok, err := maybeDecompress(r)
	if err != nil || !ok {
		return 0, err
	}
	switch kind {
	case indexDeb:
		repo := strings.SplitN(p, "/", 2)[0]
		return s.learnDeb(repo, rd)
	case indexRpm:
		i := strings.LastIndex(p, "/repodata/")
		if i < 0 {
			return 0, nil
		}
		return s.learnRpm(p[:i], rd)
	}
	return 0, nil
}

// learnDeb reads a Debian "Packages" file; Filename is relative to the archive root.
func (s *checksumStore) learnDeb(repo string, r io.Reader) (int, error) {
	br := bufio.NewReaderSize(r, 64<<10)
	n := 0
	var filename, sum string
	flush := func() {
		if filename != "" && len(sum) == 64 {
			s.set(repo+"/"+strings.TrimPrefix(path.Clean("/"+filename), "/"), sum)
			n++
		}
		filename, sum = "", ""
	}
	for {
		line, err := br.ReadString('\n')
		t := strings.TrimRight(line, "\r\n")
		if t == "" {
			flush()
		} else if v, ok := strings.CutPrefix(t, "Filename:"); ok {
			filename = strings.TrimSpace(v)
		} else if v, ok := strings.CutPrefix(t, "SHA256:"); ok {
			sum = strings.TrimSpace(v)
		}
		if err == io.EOF {
			flush()
			return n, nil
		}
		if err != nil {
			return n, err
		}
	}
}

// learnRpm reads a YUM/DNF primary.xml; location href is relative to the repo base
// (the directory that contains "repodata/").
func (s *checksumStore) learnRpm(base string, r io.Reader) (int, error) {
	dec := xml.NewDecoder(r)
	n := 0
	for {
		tok, err := dec.Token()
		if err == io.EOF {
			return n, nil
		}
		if err != nil {
			return n, err
		}
		se, ok := tok.(xml.StartElement)
		if !ok || se.Name.Local != "package" {
			continue
		}
		var pkg struct {
			Checksum struct {
				Type  string `xml:"type,attr"`
				Value string `xml:",chardata"`
			} `xml:"checksum"`
			Location struct {
				Href string `xml:"href,attr"`
			} `xml:"location"`
		}
		if err := dec.DecodeElement(&pkg, &se); err != nil {
			return n, err
		}
		sum := strings.TrimSpace(pkg.Checksum.Value)
		if pkg.Checksum.Type == "sha256" && pkg.Location.Href != "" && len(sum) == 64 {
			s.set(base+"/"+strings.TrimPrefix(path.Clean("/"+pkg.Location.Href), "/"), sum)
			n++
		}
	}
}
