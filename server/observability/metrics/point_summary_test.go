package metrics

import (
	"fmt"
	"testing"
	"time"
)

func TestPointDigestBounded(t *testing.T) {
	r := NewRuntimeRecorder(NewRegistry())
	r.SetStatementHistoryLimits(4, 8)
	for i := 0; i < 6000; i++ {
		r.RecordStatement("app", fmt.Sprintf("select n from t where id=%d", i), "SELECT", "ok", time.Duration(i+1))
	}
	rows := r.StatementSummary()
	if len(rows) != 1 || rows[0].Count != 6000 || len(rows[0].LatencySamples) > 256 {
		t.Fatalf("unbounded raw statements: %d", len(rows))
	}
	digests := r.StatementDigestSummary()
	if len(digests) != 1 || digests[0].Count != 6000 || len(digests[0].LatencySamples) > 4096 {
		t.Fatal("digest sample growth")
	}
	total := func(b StatementBuckets) (n int64) {
		for _, v := range b {
			n += v
		}
		return
	}
	if total(digests[0].Buckets) != 6000 || total(r.StatementHistogramCounts()) != 6000 {
		t.Fatal("histogram lost events")
	}
	r.ResetStatementHistogramGlobal()
	if total(r.StatementHistogramCounts()) != 0 || total(r.StatementDigestSummary()[0].Buckets) != 6000 {
		t.Fatal("global truncate affected digest")
	}
	r.ResetStatementHistogramByDigest()
	if total(r.StatementDigestSummary()[0].Buckets) != 0 || r.StatementDigestSummary()[0].Count != 6000 {
		t.Fatal("digest truncate affected summary")
	}
	r.SetStatementHistoryLimits(2, 3)
	h := r.StatementHistory()
	if len(h) != 3 || h[0].SQL != "select n from t where id=5997" || h[2].SQL != "select n from t where id=5999" {
		t.Fatal("history ring order")
	}
}
