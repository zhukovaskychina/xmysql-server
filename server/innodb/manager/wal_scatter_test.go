package manager

import (
	"context"
	"fmt"
	"github.com/stretchr/testify/require"
	"testing"
)

func TestPageWALScatterCheckpoint(t *testing.T) {
	for _, foreground := range []bool{true, false} {
		a, _, pool, redo := deferredTree(t, 48)
		for i := range 8 {
			require.NoError(t, a.Insert(context.Background(), fmt.Sprintf("k%04dx", i*5), []byte("v")))
		}
		pages := pool.CheckpointPagesByAge()
		require.Greater(t, len(pages), 3)
		before := pool.io.runPages.Load()
		if foreground {
			require.NoError(t, redo.CheckpointPages())
		} else {
			n, err := pool.FlushCheckpointBatch(16)
			require.NoError(t, err)
			require.Equal(t, len(pages), n)
		}
		require.GreaterOrEqual(t, pool.io.runPages.Load()-before, uint64(4))
		for _, p := range pages {
			b, err := pool.storage.ReadPage(p.Page.GetSpaceID(), p.Page.GetPageNo())
			require.NoError(t, err)
			require.Equal(t, p.Page.GetLSN(), imageLSN(b))
		}
	}
}
