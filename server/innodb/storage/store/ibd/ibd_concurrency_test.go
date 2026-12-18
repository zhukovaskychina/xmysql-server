package ibd

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestDoublewriteCircularReplay(t *testing.T) {
	dir := t.TempDir()
	dw, err := EnableDoublewrite(dir)
	require.NoError(t, err)
	f := NewIBDFile(dir, "ring", 7)
	require.NoError(t, f.Create())
	for i := 0; i < 35; i++ {
		require.NoError(t, f.WritePage(2, bytes.Repeat([]byte{byte(i)}, PageSize)))
	}
	require.NoError(t, f.Close())
	ReleaseDoublewrite(dir, dw)
	dw, err = EnableDoublewrite(dir)
	require.NoError(t, err)
	defer ReleaseDoublewrite(dir, dw)
	require.NoError(t, Restore(dir))
	require.NoError(t, f.Open())
	defer f.Close()
	got, err := f.ReadPage(2)
	require.NoError(t, err)
	require.Equal(t, byte(34), got[0], "ring wrap must not restore an older page over a complete newer page")
	require.NoError(t, f.WritePage(2, bytes.Repeat([]byte{99}, PageSize)))
	require.NoError(t, f.Close())
	raw, err := os.OpenFile(f.filePath, os.O_RDWR, 0)
	require.NoError(t, err)
	_, err = raw.WriteAt(make([]byte, 64), int64(2*PageSize))
	require.NoError(t, err)
	require.NoError(t, raw.Close())
	require.NoError(t, Restore(dir))
	require.NoError(t, f.Open())
	got, err = f.ReadPage(2)
	require.NoError(t, err)
	require.True(t, bytes.Equal(got, bytes.Repeat([]byte{99}, PageSize)))
}

func TestIBDWriteDuringSharedFileAccess(t *testing.T) {
	f := NewIBDFile(t.TempDir(), "parallel", 22)
	require.NoError(t, f.Create())
	defer f.Close()
	f.RLock()
	done := make(chan error, 1)
	go func() { done <- f.WritePage(1, bytes.Repeat([]byte{19}, PageSize)) }()
	select {
	case err := <-done:
		f.RUnlock()
		require.NoError(t, err)
	case <-time.After(time.Second):
		f.RUnlock()
		<-done
		t.Fatal("writing a page required exclusive access to the file handle")
	}
}

func TestIBDConcurrentPageImages(t *testing.T) {
	dir := t.TempDir()
	dw, err := EnableDoublewrite(dir)
	require.NoError(t, err)
	defer ReleaseDoublewrite(dir, dw)
	f := NewIBDFile(dir, "parallel", 23)
	require.NoError(t, f.Create())
	defer f.Close()
	require.NoError(t, f.EnsurePageCount(8))
	var wg sync.WaitGroup
	for worker := 1; worker <= 8; worker++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			no := uint32(worker%4) + 2
			for n := 0; n < 12; n++ {
				if err := f.WritePage(no, bytes.Repeat([]byte{byte(worker)}, PageSize)); err != nil {
					t.Error(err)
					return
				}
				b, err := f.ReadPage(no)
				if err != nil {
					t.Error(err)
					return
				}
				if !bytes.Equal(b, bytes.Repeat(b[:1], PageSize)) {
					t.Errorf("torn page %d", no)
					return
				}
			}
		}()
	}
	wg.Wait()
	require.NoError(t, f.Sync())
}

func TestDoublewriteDoesNotResurrectRemovedPages(t *testing.T) {
	for _, op := range []string{"truncate", "recreate"} {
		t.Run(op, func(t *testing.T) {
			dir := t.TempDir()
			d, err := EnableDoublewrite(dir)
			require.NoError(t, err)
			defer ReleaseDoublewrite(dir, d)
			f := NewIBDFile(dir, "old", 31)
			require.NoError(t, f.Create())
			defer f.Close()
			require.NoError(t, f.WritePage(4, bytes.Repeat([]byte{7}, PageSize)))
			if op == "truncate" {
				require.NoError(t, f.TruncateToPages(2))
			} else {
				require.NoError(t, f.Delete())
				require.NoError(t, f.Create())
			}
			require.NoError(t, f.EnsurePageCount(5))
			require.NoError(t, Restore(dir))
			page, err := f.ReadPage(4)
			require.NoError(t, err)
			require.Zero(t, page[0])
		})
	}
}

func TestDoublewriteDamagedSlotRefusesReplay(t *testing.T) {
	dir := t.TempDir()
	d, err := EnableDoublewrite(dir)
	require.NoError(t, err)
	defer ReleaseDoublewrite(dir, d)
	f := NewIBDFile(dir, "damaged", 32)
	require.NoError(t, f.Create())
	defer f.Close()
	require.NoError(t, f.WritePage(3, bytes.Repeat([]byte{4}, PageSize)))
	require.NoError(t, f.WritePage(3, bytes.Repeat([]byte{5}, PageSize)))
	_, err = d.file.WriteAt([]byte{9}, int64(doublewriteHeader+doublewriteSlotSize()+8))
	require.NoError(t, err)
	require.ErrorContains(t, Restore(dir), "checksum")
	p, err := f.ReadPage(3)
	require.NoError(t, err)
	require.Equal(t, byte(5), p[0])
}

func TestDoublewriteLegacyAmbiguity(t *testing.T) {
	dir := t.TempDir()
	f := NewIBDFile(dir, "legacy", 38)
	// Model a file written before tablespace identities were introduced.
	require.NoError(t, os.WriteFile(f.filePath, make([]byte, 2*PageSize), 0600))
	require.NoError(t, f.Open())
	defer f.Close()
	original := bytes.Repeat([]byte{7}, PageSize)
	require.NoError(t, f.WritePage(2, original))
	d, err := EnableDoublewrite(dir)
	require.NoError(t, err)
	defer ReleaseDoublewrite(dir, d)
	for i, v := range []byte{7, 8} {
		slot := make([]byte, doublewriteSlotSize())
		binary.LittleEndian.PutUint32(slot, 1)
		binary.LittleEndian.PutUint32(slot[4:], 38)
		binary.LittleEndian.PutUint32(slot[8:], 2)
		binary.LittleEndian.PutUint32(slot[12:], uint32(len(f.filePath)))
		copy(slot[16:], f.filePath)
		page := bytes.Repeat([]byte{v}, PageSize)
		copy(slot[16+doublewritePathLen:], page)
		binary.LittleEndian.PutUint32(slot[len(slot)-4:], crc32.ChecksumIEEE(page))
		_, err = d.file.WriteAt(slot, int64(doublewriteHeader+i*len(slot)))
		require.NoError(t, err)
	}
	require.NoError(t, Restore(dir))
	page, err := f.ReadPage(2)
	require.NoError(t, err)
	require.True(t, bytes.Equal(original, page))
	_, err = f.file.WriteAt([]byte{0}, 2*PageSize)
	require.NoError(t, err)
	require.ErrorContains(t, Restore(dir), "ambiguous legacy")
}

func TestDoublewritePinnedSlotNotOverwritten(t *testing.T) {
	dir := t.TempDir()
	d, err := EnableDoublewrite(dir)
	require.NoError(t, err)
	defer ReleaseDoublewrite(dir, d)
	path := NewIBDFile(dir, "pinned", 42).filePath
	page := make([]byte, PageSize)
	unpin, err := d.protectUntilSynced(42, 3, path, page)
	require.NoError(t, err)
	release := sync.OnceFunc(unpin)
	defer release()
	for i := 1; i < doublewriteSlots; i++ {
		require.NoError(t, d.Protect(42, uint32(i+4), path, page))
	}
	done := make(chan error, 1)
	go func() { done <- d.Protect(42, 100, path, page) }()
	select {
	case err := <-done:
		t.Fatalf("slot overwritten before target sync: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	release()
	require.NoError(t, <-done)
}
