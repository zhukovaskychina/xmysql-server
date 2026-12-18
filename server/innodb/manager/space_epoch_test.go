package manager

import (
	"context"
	"github.com/stretchr/testify/require"
	"testing"
)

func TestPageWALMatchingAddressDifferentEpoch(t *testing.T) {
	ctx := context.Background()
	a, old := routingFixture(t, 0)
	b, fresh := routingFixture(t, 0)
	require.Equal(t, a.spaceID, b.spaceID)
	require.Equal(t, a.rootPageNo, b.rootPageNo)
	dir := t.TempDir()
	redo := openPageRedo(t, dir)
	require.NoError(t, old.storageManager.BindPageRedo(redo))
	require.NoError(t, a.Insert(ctx, "stale", []byte("previous")))
	require.NoError(t, redo.Close())
	next := openPageRedo(t, dir)
	require.NoError(t, fresh.storageManager.BindPageRedo(next))
	require.Positive(t, next.GetStats().PagesSkipped)
	require.Zero(t, next.GetStats().PagesReplayed)
	require.NoError(t, fresh.LoadFromStorage(ctx))
	_, err := b.currentImage(ctx, []byte("stale"))
	require.NoError(t, err)
	epoch, err := old.storageManager.SpaceEpoch(a.spaceID)
	require.NoError(t, err)
	require.NotZero(t, epoch)
	v := ClusteredUndo{Tx: 7, Table: "app.route", Epoch: epoch, Space: a.spaceID, Root: a.rootPageNo, Key: []byte("stale"), Before: []byte("previous")}
	decoded, err := decodeRowUndo(v.entry())
	require.NoError(t, err)
	require.Equal(t, v.Epoch, decoded.Epoch)
	require.ErrorContains(t, b.RestoreClustered(ctx, decoded), "epoch changed")
	image, err := b.currentImage(ctx, v.Key)
	require.NoError(t, err)
	require.Nil(t, image)
}

func TestUndoTailFollowsPhysicalOrder(t *testing.T) {
	dir := t.TempDir()
	u, err := NewUndoLogManager(dir)
	require.NoError(t, err)
	var first, second UndoLogEntry
	first.TrxID = 33
	first.Data = []byte("first")
	second.TrxID = 1
	second.Data = []byte("second")
	_, err = u.pages.frame(dir, &first)
	require.NoError(t, err)
	_, err = u.pages.frame(dir, &second)
	require.NoError(t, err)
	require.NoError(t, u.pages.sync())
	for _, entry := range []UndoLogEntry{second, first} {
		_, err = u.undoFile.Write(u.pages.descriptor(entry))
		require.NoError(t, err)
	}
	require.NoError(t, u.Close())
	u, err = NewUndoLogManager(dir)
	require.NoError(t, err)
	defer u.Close()
	require.NoError(t, u.Append(&UndoLogEntry{TrxID: 65, Data: []byte("third!")}))
	require.Equal(t, "second", string(u.GetLogs(1)[0].Data))
}
