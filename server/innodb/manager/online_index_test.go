package manager

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/metadata"
)

func TestOnlineIndexDeltaBudget(t *testing.T) {
	ctx := context.Background()
	a, _ := routingFixture(t, 0)
	def := metadata.IndexMeta{Name: "ix", Columns: []string{"k"}}
	build, err := a.BeginOnlineIndex(42, &metadata.TableMeta{Name: "t"}, def)
	require.NoError(t, err)
	build.budget = 33
	require.NoError(t, a.Insert(ctx, "1", []byte("a")))
	require.NoError(t, a.Delete(ctx, "1"))
	require.Len(t, build.dirty, 1)
	require.NoError(t, a.Insert(ctx, "2", []byte("b")))
	require.ErrorContains(t, build.CatchUp(ctx), "budget")
	require.NoError(t, build.Close())
	require.Nil(t, a.online.Load())
	got, err := a.currentImage(ctx, []byte("2"))
	require.NoError(t, err)
	require.Equal(t, []byte("b"), got)
}

func TestOnlineIndexCancellation(t *testing.T) {
	a, _ := routingFixture(t, 0)
	def := metadata.IndexMeta{Name: "ix", Columns: []string{"k"}}
	b, err := a.BeginOnlineIndex(42, &metadata.TableMeta{Name: "t"}, def)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, b.Backfill(ctx), context.Canceled)
	require.NoError(t, b.Close())
	require.Nil(t, a.online.Load())
}

func TestOnlineIndexParallelLeafChanges(t *testing.T) {
	f := newIndexRepairFixture(t)
	for i := int64(1); i <= 80; i++ {
		f.insertClusteredUser(t, i, "initial")
	}
	tree, err := f.tableStorage.CreateBTreeManagerForTable(f.ctx, "app", "users")
	require.NoError(t, err)
	a := tree.(*EnhancedBTreeAdapter)
	tableID := SecondaryIndexTableID("app", "users")
	b, err := a.BeginOnlineIndex(tableID, f.tableMeta, f.tableMeta.Indices[0])
	require.NoError(t, err)
	defer func() { require.NoError(t, b.Close()) }()
	backfill := make(chan error, 1)
	go func() { backfill <- b.Backfill(f.ctx) }()
	for i := int64(1); i <= 40; i++ {
		require.NoError(t, a.Delete(f.ctx, i))
		f.insertClusteredUser(t, 80+i, "concurrent")
	}
	require.NoError(t, <-backfill)
	require.NoError(t, b.Publish(f.ctx, f.indexManager, func() error { return nil }))
	require.NoError(t, f.indexManager.ValidateIndex(SecondaryIndexID(tableID, "idx_email")))
}
