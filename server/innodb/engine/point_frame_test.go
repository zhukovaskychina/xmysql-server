package engine

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPrimaryProbeFrameIsolation(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.Mkdir(filepath.Join(dir, "app"), 0700))
	path := filepath.Join(dir, "app", "t.frm")
	put := func(name string) {
		raw := []byte(`{"columns":[{"name":"` + name + `","type":"int","primary":true,"enum_values":["x","y"]}],"indexes":[{"name":"idx","columns":["n"]}]}`)
		require.NoError(t, os.WriteFile(path, raw, 0600))
	}
	put("a")
	initial, err := os.Stat(path)
	require.NoError(t, err)
	cache := new(pointPlanCache)
	se := &SelectExecutor{pointPlans: cache}
	load := func() string {
		m, err := se.loadTableMetaFromFrm(dir, "app", "t")
		require.NoError(t, err)
		name := m.Columns[0].Name
		require.Equal(t, name, m.PrimaryKey[0])
		require.Equal(t, "x", m.Columns[0].EnumValues[0])
		m.Columns[0].EnumValues[0] = "z"
		m.Columns[0].Name = "changed"
		m.PrimaryKey[0] = "changed"
		if len(m.Indices) > 0 {
			require.Equal(t, "n", m.Indices[0].Columns[0])
			m.Indices[0].Columns[0] = "changed"
		}
		return name
	}
	require.Equal(t, "a", load())
	slot := &cache.frames[cache.frameIndex(path)]
	snapshot := slot.Load()
	require.NotNil(t, snapshot)
	require.Equal(t, "a", load())
	require.Same(t, snapshot, slot.Load())
	put("b")
	require.NoError(t, os.Chtimes(path, initial.ModTime(), initial.ModTime()))
	require.Equal(t, "b", load())
	require.NotSame(t, snapshot, slot.Load())
	require.NoError(t, os.Remove(path))
	_, err = se.loadTableMetaFromFrm(dir, "app", "t")
	require.Error(t, err)
}
