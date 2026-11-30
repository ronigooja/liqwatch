package retention

import (
	"fmt"
	"io/fs"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/ronigooja/liqwatch/internal/config"
	"github.com/ronigooja/liqwatch/internal/manifest"
	"golang.org/x/sys/unix"
)

type diskUsage struct {
	free uint64
	pct  float64
}

var archiveUsage = func(path string) (diskUsage, error) {
	var st unix.Statfs_t
	if err := unix.Statfs(path, &st); err != nil {
		return diskUsage{}, err
	}
	return usage(uint64(st.Blocks), uint64(st.Bfree), uint64(st.Bavail), uint64(st.Bsize)), nil
}

func usage(blocks, bfree, bavail, size uint64) diskUsage {
	used := blocks - bfree
	usable := used + bavail
	var pct float64
	if usable != 0 {
		pct = float64(used) * 100 / float64(usable)
	}
	return diskUsage{free: bavail * size, pct: pct}
}

// Lock serializes local archive and pack operations on the manifest filesystem.
func Lock(cfg config.Config) (func(), error) {
	dir := filepath.Dir(cfg.ManifestPath())
	if err := os.MkdirAll(dir, 0750); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(filepath.Join(dir, "retention.lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err := unix.Flock(int(f.Fd()), unix.LOCK_EX); err != nil {
		f.Close()
		return nil, err
	}
	return func() { _ = unix.Flock(int(f.Fd()), unix.LOCK_UN); _ = f.Close() }, nil
}

// Ensure applies safe retention if necessary and returns available unprivileged bytes.
func Ensure(cfg config.Config, s *manifest.SQLiteStore, required uint64) (free uint64, err error) {
	u, err := archiveUsage(cfg.PackDir())
	if err != nil {
		return 0, err
	}
	free = u.free
	if !cfg.Archive.Retention {
		return free, nil
	}
	// Inspect files even below the watermark: never silently adopt unknown packs.
	newest := 0
	err = filepath.WalkDir(cfg.PacksPath(), func(path string, d fs.DirEntry, err error) error {
		if os.IsNotExist(err) && path == cfg.PacksPath() {
			return nil
		}
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		name := strings.TrimSuffix(strings.TrimSuffix(d.Name(), ".zst"), ".tar")
		day, e := time.Parse("20060102", name)
		if e != nil {
			return nil
		}
		n := day.Year()*10000 + int(day.Month())*100 + day.Day()
		if n > newest {
			newest = n
		}
		rel, e := filepath.Rel(cfg.PacksPath(), path)
		if e != nil {
			return e
		}
		known, e := s.KnownPack(rel)
		if e != nil {
			return e
		}
		if !known {
			log.Printf("WARNING local retention unknown pack=%s; untouched", rel)
		}
		return nil
	})
	if err != nil {
		return free, err
	}
	pct := u.pct
	if pct < float64(cfg.Archive.RetentionHighPct) && free >= required {
		return free, nil
	}
	ps, err := s.ListByState(manifest.StateLocalDeleted)
	if err != nil {
		return free, err
	}
	sort.Slice(ps, func(i, j int) bool {
		a, b := ps[i], ps[j]
		if a.Day != b.Day {
			return a.Day < b.Day
		}
		if a.Venue != b.Venue {
			return a.Venue < b.Venue
		}
		return a.Symbol < b.Symbol
	})
	days := 0
	for i := 0; i < len(ps) && (pct > float64(cfg.Archive.RetentionLowPct) || free < required); {
		end := i + 1
		for end < len(ps) && ps[end].Day == ps[i].Day {
			end++
		}
		group := ps[i:end]
		i = end
		if group[0].Day >= newest {
			continue
		}
		if days >= cfg.Archive.RetentionMaxDaysPerRun {
			break
		}
		count := 0
		var freed int64
		for _, p := range group {
			raw, err := exists(rawDay(cfg, p))
			if err != nil {
				return free, err
			}
			deleting, err := exists(rawDay(cfg, p) + ".deleting")
			if err != nil {
				return free, err
			}
			if raw || deleting {
				continue
			}
			day := fmt.Sprintf("%08d", p.Day)
			if p.Path != filepath.Join(p.Venue, p.Symbol, day+".tar") && p.Path != filepath.Join(p.Venue, p.Symbol, day+".tar.zst") {
				return free, fmt.Errorf("unsafe retention pack path %q", p.Path)
			}
			filename := filepath.Join(cfg.PacksPath(), p.Path)
			st, err := os.Lstat(filename)
			if err != nil && !os.IsNotExist(err) {
				return free, err
			}
			if err == nil {
				if !st.Mode().IsRegular() {
					return free, fmt.Errorf("unsafe retention file %s", filename)
				}
				if err = os.Remove(filename); err != nil {
					return free, err
				}
				freed += st.Size()
				if err = syncParent(filename); err != nil {
					return free, err
				}
			}
			// Missing file can be a crash after unlink and before state update.
			if err = s.SetState(p.ID, manifest.StatePruned); err != nil {
				return free, err
			}
			count++
		}
		if count == 0 {
			continue
		}
		days++
		log.Printf("local pruned day=%08d packs=%d bytes=%d", group[0].Day, count, freed)
		u, err = archiveUsage(cfg.PackDir())
		if err != nil {
			return free, err
		}
		pct, free = u.pct, u.free
	}
	if required == 0 && pct >= float64(cfg.Archive.RetentionHighPct) {
		log.Printf("WARNING local retention usage=%.1f%% remains above high=%d%% pruned_days=%d cap=%d", pct, cfg.Archive.RetentionHighPct, days, cfg.Archive.RetentionMaxDaysPerRun)
		return free, fmt.Errorf("local retention: usage remains above high watermark")
	}
	return free, nil
}

func rawDay(cfg config.Config, p manifest.Pack) string {
	return filepath.Join(cfg.DataDir, "raw", p.Venue, p.Symbol, fmt.Sprintf("%08d", p.Day))
}
func exists(path string) (bool, error) {
	_, err := os.Lstat(path)
	if os.IsNotExist(err) {
		return false, nil
	}
	return err == nil, err
}
func syncParent(path string) error {
	f, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}
