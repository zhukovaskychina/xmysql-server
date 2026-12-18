package engine

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/manager"
)

func TestStableClusteredRootSkipsMetadataPublish(t *testing.T) {
	dir := t.TempDir()
	info := &manager.TableStorageInfo{SchemaName: "app", TableName: "items", RootPageNo: 64, SpaceID: 17, TablespaceName: "app/items", OwnsTablespace: true}
	path := filepath.Join(dir, "app", "items.frm")
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0755))
	raw := []byte(`{"storage_space_id":17,"storage_root_page":64,"tablespace_name":"app/items","owns_tablespace":true,"opaque":9007199254740993}`)
	require.NoError(t, os.WriteFile(path, raw, 0644))
	dml := &StorageIntegratedDMLExecutor{dataDir: dir, schemaName: "app", tableName: "items"}
	for name, fn := range map[string]func() error{
		"insert": func() error { return dml.persistTableRootPage(info) },
		"lookup": func() error { return persistTableStorageIdentity(dir, info) },
	} {
		t.Run(name, func(t *testing.T) {
			require.NoError(t, os.WriteFile(path, raw, 0644))
			require.NoError(t, fn())
			got, err := os.ReadFile(path)
			require.NoError(t, err)
			require.Equal(t, string(raw), string(got))
		})
	}
	info.RootPageNo = 88
	require.NoError(t, dml.persistTableRootPage(info))
	got, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Contains(t, string(got), "9007199254740993")
	require.Contains(t, string(got), `"storage_root_page": 88`)
}
