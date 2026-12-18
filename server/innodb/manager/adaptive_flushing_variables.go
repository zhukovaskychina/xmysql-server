package manager

import (
	"fmt"
	"strconv"
	"strings"
)

type flushSettings struct {
	enabled                     bool
	io, maxIO                   int
	dirtyLow, dirtyHigh, walLow float64
}

func defaultFlushSettings() flushSettings {
	return flushSettings{true, 200, MAX_FLUSH_PAGES_PER_SEC, 0.10, AGGRESSIVE_FLUSH_RATIO, 0.10}
}

func normalizeFlushVariable(name string, value any) (any, error) {
	var lo, hi int64
	switch name {
	case "innodb_adaptive_flushing":
		switch strings.ToUpper(strings.TrimSpace(fmt.Sprint(value))) {
		case "ON", "1", "TRUE":
			return "ON", nil
		case "OFF", "0", "FALSE":
			return "OFF", nil
		}
		return nil, fmt.Errorf("%s requires ON or OFF", name)
	case "innodb_page_cleaners":
		lo, hi = 1, maxCleanerWorkers
	case "innodb_io_capacity", "innodb_io_capacity_max":
		lo, hi = 1, MAX_FLUSH_PAGES_PER_SEC
	case "innodb_max_dirty_pages_pct":
		lo, hi = 1, 100
	case "innodb_max_dirty_pages_pct_lwm":
		lo, hi = 0, 99
	case "innodb_adaptive_flushing_lwm":
		lo, hi = 0, 74
	default:
		return value, nil
	}
	n, err := strconv.ParseInt(strings.TrimSpace(fmt.Sprint(value)), 10, 64)
	if err != nil || n < lo || n > hi {
		return nil, fmt.Errorf("%s must be an integer in [%d,%d]", name, lo, hi)
	}
	return n, nil
}

// The variable manager normalizes values on both startup and runtime writes.
// Take one snapshot without holding a variable lock over WAL or page I/O.
func (mgr *SystemVariablesManager) flushSettings() flushSettings {
	if mgr == nil {
		return defaultFlushSettings()
	}
	mgr.mu.RLock()
	defer mgr.mu.RUnlock()
	v := mgr.globalVars
	percent := func(name string) float64 { return float64(v[name].(int64)) / 100 }
	cfg := flushSettings{
		enabled:   v["innodb_adaptive_flushing"] == "ON",
		io:        int(v["innodb_io_capacity"].(int64)),
		maxIO:     int(v["innodb_io_capacity_max"].(int64)),
		dirtyHigh: percent("innodb_max_dirty_pages_pct"),
		dirtyLow:  percent("innodb_max_dirty_pages_pct_lwm"),
		walLow:    percent("innodb_adaptive_flushing_lwm"),
	}
	cfg.dirtyLow = min(cfg.dirtyLow, cfg.dirtyHigh-0.01)
	return cfg
}
