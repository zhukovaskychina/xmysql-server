package engine

import (
	"bytes"
	"github.com/zhukovaskychina/xmysql-server/server/innodb/metadata"
	"hash/maphash"
	"slices"
)

// Match actual bytes, including same-size, same-mtime DDL. No open files,
// transactions, or mutable column pointers escape to a caller.
type pointFrame struct {
	path string
	raw  []byte
	meta *metadata.TableMeta
}

var frameSeed = maphash.MakeSeed()

func (c *pointPlanCache) frameIndex(path string) uint64 {
	return maphash.String(frameSeed, path) % uint64(len(c.frames))
}
func (c *pointPlanCache) lookupFrame(path string, raw []byte) *metadata.TableMeta {
	f := c.frames[c.frameIndex(path)].Load()
	if f == nil || f.path != path || !bytes.Equal(f.raw, raw) {
		return nil
	}
	return copyFrameMeta(f.meta)
}
func copyFrameMeta(src *metadata.TableMeta) *metadata.TableMeta {
	m := *src
	m.PrimaryKey = slices.Clone(src.PrimaryKey)
	m.Indices = slices.Clone(src.Indices)
	for i := range m.Indices {
		m.Indices[i].Columns = slices.Clone(m.Indices[i].Columns)
	}
	m.Columns = make([]*metadata.ColumnMeta, len(src.Columns))
	cols := make([]metadata.ColumnMeta, len(src.Columns))
	for i, c := range src.Columns {
		switch c.DefaultValue.(type) {
		case nil, bool, float64, string:
		default:
			return nil // never cache nested JSON defaults
		}
		cols[i] = *c
		cols[i].EnumValues = slices.Clone(c.EnumValues)
		m.Columns[i] = &cols[i]
	}
	return &m
}
