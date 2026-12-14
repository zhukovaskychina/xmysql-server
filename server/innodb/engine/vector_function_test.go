package engine

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/plan"
)

func TestVectorFunctions(t *testing.T) {
	ctx := &plan.EvalContext{Row: map[string]interface{}{}}
	toVec := &plan.Function{FuncName: "STRING_TO_VECTOR", FuncArgs: []plan.Expression{&plan.Constant{Value: "[1,0,0]"}}}
	v, err := toVec.Eval(ctx)
	require.NoError(t, err)
	require.Equal(t, 12, len(v.([]byte)))

	dimExpr := &plan.Function{FuncName: "VECTOR_DIM", FuncArgs: []plan.Expression{&plan.Constant{Value: v}}}
	dim, err := dimExpr.Eval(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(3), dim)

	distExpr := &plan.Function{FuncName: "DISTANCE", FuncArgs: []plan.Expression{
		&plan.Constant{Value: v}, &plan.Constant{Value: v}, &plan.Constant{Value: "COSINE"},
	}}
	d, err := distExpr.Eval(ctx)
	require.NoError(t, err)
	require.InDelta(t, 0, d.(float64), 1e-6)
}
