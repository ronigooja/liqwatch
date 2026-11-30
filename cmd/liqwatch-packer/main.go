package main

import (
	"errors"
	"flag"
	"fmt"
	"github.com/ronigooja/liqwatch/internal/config"
	"github.com/ronigooja/liqwatch/internal/manifest"
	"github.com/ronigooja/liqwatch/internal/pack"
	"github.com/ronigooja/liqwatch/internal/retention"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"time"
)

func main() {
	path := flag.String("config", "/etc/liqwatch/config.toml", "configuration file")
	flag.Parse()
	cfg, err := config.Load(*path)
	if err == nil {
		err = run(*cfg)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

var ensureCapacity = retention.Ensure
var lockRetention = retention.Lock

func run(cfg config.Config) error {
	if cfg.Archive.Mode == "local" {
		return runLocal(cfg)
	}
	return runWebDAV(cfg)
}

func runWebDAV(cfg config.Config) error {
	raw := filepath.Join(cfg.DataDir, "raw")
	if err := os.MkdirAll(filepath.Dir(cfg.ManifestPath()), 0750); err != nil {
		return err
	}
	s, err := manifest.Open(cfg.ManifestPath())
	if err != nil {
		return err
	}
	defer s.Close()
	count, skipped := 0, 0
	venues, err := os.ReadDir(raw)
	if errors.Is(err, os.ErrNotExist) {
		fmt.Println("packed=0 skipped=0")
		return nil
	}
	if err != nil {
		return err
	}
	for _, v := range venues {
		if !v.IsDir() {
			continue
		}
		symbols, e := os.ReadDir(filepath.Join(raw, v.Name()))
		if e != nil {
			return e
		}
		for _, sym := range symbols {
			if !sym.IsDir() {
				continue
			}
			days, e := os.ReadDir(filepath.Join(raw, v.Name(), sym.Name()))
			if e != nil {
				return e
			}
			for _, d := range days {
				if !d.IsDir() {
					continue
				}
				if _, e = time.Parse("20060102", d.Name()); e != nil {
					continue
				}
				known := false
				for _, ext := range []string{".tar.zst", ".tar"} {
					found, err := s.KnownPack(filepath.Join(v.Name(), sym.Name(), d.Name()+ext))
					if err != nil {
						return err
					}
					known = known || found
				}
				if known {
					skipped++
					continue
				}
				r, e := pack.Pack(raw, v.Name(), sym.Name(), d.Name(), pack.Options{PackRoot: cfg.PacksPath(), Unit: cfg.Pack.Unit, Level: cfg.Pack.Level, QuietPeriod: time.Duration(cfg.Pack.QuietMinutes) * time.Minute})
				if errors.Is(e, pack.ErrIncomplete) {
					skipped++
					continue
				}
				if e != nil {
					return e
				}
				day, e := strconv.Atoi(d.Name())
				if e != nil {
					return e
				}
				p := manifest.Pack{Venue: v.Name(), Symbol: sym.Name(), Day: day, Path: r.Path, Bytes: r.Bytes, SHA256: r.SHA256, State: manifest.StateClosed, ClosedAt: time.Now().UTC()}
				for _, m := range r.Members {
					p.Members = append(p.Members, manifest.Member{Name: m.Name, Bytes: m.Bytes, SHA256: m.SHA256, MtimeNS: m.MtimeNS})
				}
				if e = s.RegisterPack(p); e != nil {
					return e
				}
				count++
			}
		}
	}
	fmt.Printf("packed=%d skipped=%d\n", count, skipped)
	return nil
}

// A plan is only a capacity estimate: Pack revalidates each day before writing.
type batch struct{ venue, symbol, day string }

func addBound(a, b uint64) uint64 {
	if math.MaxUint64-a < b {
		return math.MaxUint64
	}
	return a + b
}

func runLocal(cfg config.Config) error {
	if err := os.MkdirAll(filepath.Dir(cfg.ManifestPath()), 0750); err != nil {
		return err
	}
	release, err := lockRetention(cfg)
	if err != nil {
		return err
	}
	defer release()
	s, err := manifest.Open(cfg.ManifestPath())
	if err != nil {
		return err
	}
	defer s.Close()
	raw := filepath.Join(cfg.DataDir, "raw")
	opts := pack.Options{PackRoot: cfg.PacksPath(), Unit: cfg.Pack.Unit, Level: cfg.Pack.Level, QuietPeriod: time.Duration(cfg.Pack.QuietMinutes) * time.Minute, Now: time.Now()}
	var plan []batch
	var required, maxSpool uint64
	skipped := 0
	venues, err := os.ReadDir(raw)
	if errors.Is(err, os.ErrNotExist) {
		fmt.Println("packed=0 skipped=0")
		return nil
	}
	if err != nil {
		return err
	}
	for _, v := range venues {
		if !v.IsDir() {
			continue
		}
		symbols, err := os.ReadDir(filepath.Join(raw, v.Name()))
		if err != nil {
			return err
		}
		for _, sym := range symbols {
			if !sym.IsDir() {
				continue
			}
			days, err := os.ReadDir(filepath.Join(raw, v.Name(), sym.Name()))
			if err != nil {
				return err
			}
			for _, d := range days {
				if !d.IsDir() {
					continue
				}
				if _, err := time.Parse("20060102", d.Name()); err != nil {
					continue
				}
				known := false
				for _, ext := range []string{".tar.zst", ".tar"} {
					found, err := s.KnownPack(filepath.Join(v.Name(), sym.Name(), d.Name()+ext))
					if err != nil {
						return err
					}
					known = known || found
				}
				if known {
					skipped++
					continue
				}
				unit, infos, err := pack.Inspect(raw, v.Name(), sym.Name(), d.Name(), opts)
				if errors.Is(err, pack.ErrIncomplete) {
					skipped++
					continue
				}
				if err != nil {
					return err
				}
				// Per-member allowance covers tar padding, PAX headers, and allocation rounding.
				// Legacy compression gets extra expansion headroom; stored tar does not.
				var batchBytes, largest uint64
				for _, info := range infos {
					n := uint64(info.Size())
					if unit != pack.StoredTar {
						n = addBound(n, n/8)
					}
					n = addBound(n, 16384)
					batchBytes = addBound(batchBytes, n)
					if n > largest {
						largest = n
					}
				}
				required = addBound(required, addBound(batchBytes, 16<<10))
				if unit == pack.ZstdThenTar && largest > maxSpool {
					maxSpool = largest
				}
				plan = append(plan, batch{v.Name(), sym.Name(), d.Name()})
			}
		}
	}
	if len(plan) == 0 {
		fmt.Printf("packed=0 skipped=%d\n", skipped)
		return nil
	}
	// Fixed batch allowance covers SQLite and allocator slack for this workload.
	required = addBound(addBound(required, maxSpool), 64<<20)
	free, err := ensureCapacity(cfg, s, required)
	if err != nil {
		return err
	}
	if free < required {
		fmt.Fprintf(os.Stderr, "insufficient pack capacity: needed=%d available=%d\n", required, free)
		return nil
	}
	count := 0
	for _, b := range plan {
		r, err := pack.Pack(raw, b.venue, b.symbol, b.day, opts)
		if errors.Is(err, pack.ErrIncomplete) {
			skipped++
			continue
		}
		if err != nil {
			return err
		}
		day, err := strconv.Atoi(b.day)
		if err != nil {
			return err
		}
		p := manifest.Pack{Venue: b.venue, Symbol: b.symbol, Day: day, Path: r.Path, Bytes: r.Bytes, SHA256: r.SHA256, State: manifest.StateClosed, ClosedAt: time.Now().UTC()}
		for _, m := range r.Members {
			p.Members = append(p.Members, manifest.Member{Name: m.Name, Bytes: m.Bytes, SHA256: m.SHA256, MtimeNS: m.MtimeNS})
		}
		if err := s.RegisterPack(p); err != nil {
			return err
		}
		count++
	}
	fmt.Printf("packed=%d skipped=%d\n", count, skipped)
	return nil
}
