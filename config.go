package main

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"time"
)

// Config is loaded from a JSON file (see config.example.json).
type Config struct {
	Listen           string              `json:"listen"`
	CacheDir         string              `json:"cache_dir"`
	ChunkSize        int64               `json:"chunk_size"`
	MinSplitSize     int64               `json:"min_split_size"`
	WorkersPerMirror int                 `json:"workers_per_mirror"`
	HedgeAfterMs     int                 `json:"hedge_after_ms"`
	MaxChunkAttempts int                 `json:"max_chunk_attempts"`
	ChunkTimeoutMs   int                 `json:"chunk_timeout_ms"`
	RequireChecksum  bool                `json:"require_checksum"`
	MaxCacheMB       int64               `json:"max_cache_mb"`
	Repos            map[string][]string `json:"repos"`
}

func (c *Config) hedgeAfter() time.Duration {
	return time.Duration(c.HedgeAfterMs) * time.Millisecond
}

func (c *Config) chunkTimeout() time.Duration {
	return time.Duration(c.ChunkTimeoutMs) * time.Millisecond
}

func (c *Config) applyDefaults() error {
	if c.Listen == "" {
		c.Listen = ":3142"
	}
	if c.CacheDir == "" {
		c.CacheDir = "./cache"
	}
	if c.ChunkSize <= 0 {
		c.ChunkSize = 1 << 20
	}
	if c.MinSplitSize <= 0 {
		c.MinSplitSize = 4 << 20
	}
	if c.WorkersPerMirror <= 0 {
		c.WorkersPerMirror = 2
	}
	if c.HedgeAfterMs <= 0 {
		c.HedgeAfterMs = 2000
	}
	if c.MaxChunkAttempts <= 0 {
		c.MaxChunkAttempts = 3
	}
	if c.ChunkTimeoutMs <= 0 {
		c.ChunkTimeoutMs = 60000
	}
	if len(c.Repos) == 0 {
		return fmt.Errorf("config: at least one repo with mirrors is required")
	}
	for name, mirrors := range c.Repos {
		if name == "" || strings.ContainsAny(name, "/\\.") {
			return fmt.Errorf("config: invalid repo name %q", name)
		}
		if len(mirrors) == 0 {
			return fmt.Errorf("config: repo %q has no mirrors", name)
		}
		for i, m := range mirrors {
			if !strings.HasPrefix(m, "http://") && !strings.HasPrefix(m, "https://") {
				return fmt.Errorf("config: repo %q mirror %q must start with http:// or https://", name, m)
			}
			mirrors[i] = strings.TrimRight(m, "/")
		}
	}
	return nil
}

func loadConfig(path string) (*Config, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var c Config
	if err := json.Unmarshal(b, &c); err != nil {
		return nil, fmt.Errorf("config: %w", err)
	}
	if err := c.applyDefaults(); err != nil {
		return nil, err
	}
	return &c, nil
}
