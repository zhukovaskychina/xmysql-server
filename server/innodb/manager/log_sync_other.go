//go:build !linux

package manager

import "os"

func syncLogData(f *os.File) error { return f.Sync() }
