package engine

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCreateVectorTable(t *testing.T) {
	e := newTestStorageIntegratedExecutor(t, t.TempDir())
	s := newTestMySQLSession()
	mustExecSessionSQL(t, e, s, "", "CREATE DATABASE app")
	mustExecSessionSQL(t, e, s, "app", "CREATE TABLE app.docs (id BIGINT PRIMARY KEY, v VECTOR(3))")
	rows := mustQuerySessionSQL(t, e, s, "app",
		"SELECT column_type FROM information_schema.columns WHERE table_schema='app' AND table_name='docs' AND column_name='v'")
	require.Equal(t, "vector(3)", strings.ToLower(fmt.Sprint(rows[0][0])))
}
