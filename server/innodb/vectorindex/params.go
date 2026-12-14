package vectorindex

import "github.com/zhukovaskychina/xmysql-server/server/innodb/vector"

const (
	defaultM              = 16
	defaultEfConstruction = 64
	defaultMaxLevel       = 16
)

// Params controls HNSW graph construction and search.
type Params struct {
	M              int
	EfConstruction int
	MaxLevel       int
	Metric         vector.Metric
	Seed           int64
}

type Hit struct {
	ID       uint64
	Distance float64
}

func (p Params) normalized() Params {
	if p.M <= 0 {
		p.M = defaultM
	}
	if p.EfConstruction <= 0 {
		p.EfConstruction = defaultEfConstruction
	}
	if p.MaxLevel <= 0 {
		p.MaxLevel = defaultMaxLevel
	}
	if p.Metric == 0 {
		p.Metric = vector.L2
	}
	return p
}
