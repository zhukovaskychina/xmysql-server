package ibd

import (
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"runtime"
)

// Keep identity outside the page stream. Page zero can itself be encrypted,
// compressed or torn. A missing identity denotes a pre-epoch tablespace.
func readEpoch(path string) (uint64, error) {
	b, err := os.ReadFile(path + ".epoch")
	if os.IsNotExist(err) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	if len(b) != 16 || string(b[:4]) != "XID1" || binary.LittleEndian.Uint32(b[12:]) != crc32.ChecksumIEEE(b[:12]) || binary.LittleEndian.Uint64(b[4:]) == 0 {
		return 0, fmt.Errorf("invalid tablespace identity for %s", path)
	}
	return binary.LittleEndian.Uint64(b[4:]), nil
}

func newEpoch(path string) (uint64, error) {
	var b [16]byte
	copy(b[:], "XID1")
	for binary.LittleEndian.Uint64(b[4:]) == 0 {
		if _, err := rand.Read(b[4:12]); err != nil {
			return 0, err
		}
	}
	binary.LittleEndian.PutUint32(b[12:], crc32.ChecksumIEEE(b[:12]))
	dir := filepath.Dir(path)
	f, err := os.CreateTemp(dir, ".ibd-epoch-*")
	if err != nil {
		return 0, err
	}
	defer os.Remove(f.Name())
	_, err = f.Write(b[:])
	if err == nil {
		err = f.Sync()
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return 0, err
	}
	if err = os.Rename(f.Name(), path+".epoch"); err != nil {
		return 0, err
	}
	if runtime.GOOS != "windows" {
		d, err := os.Open(dir)
		if err != nil {
			return 0, err
		}
		defer d.Close()
		if err = d.Sync(); err != nil {
			return 0, err
		}
	}
	return binary.LittleEndian.Uint64(b[4:]), nil
}

func (f *IBD_File) Epoch() uint64 {
	f.RLock()
	defer f.RUnlock()
	return f.epoch
}

// RenameTablespace moves the allocation metadata with the file. Keep the
// old name usable on a synchronous failure, including on Windows.
func RenameTablespace(from, to string) error {
	if err := discardDoublewritePages(from, 0); err != nil {
		return err
	}
	if err := discardDoublewritePages(to, 0); err != nil {
		return err
	}
	suffixes := []string{".epoch", ".freehint", ""}
	moved := []string{}
	for _, suffix := range suffixes {
		var err error
		if _, e := os.Stat(to + suffix); e == nil {
			err = os.ErrExist
		} else if !os.IsNotExist(e) {
			err = e
		} else {
			err = os.Rename(from+suffix, to+suffix)
			if suffix != "" && os.IsNotExist(err) {
				continue
			}
		}
		if err != nil {
			for i := len(moved) - 1; i >= 0; i-- {
				_ = os.Rename(to+moved[i], from+moved[i])
			}
			return err
		}
		moved = append(moved, suffix)
	}
	return nil
}
