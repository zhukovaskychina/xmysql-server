package engine

import "strings"

// Keep counters for each identity and dimension, independent of the two
// transaction history windows. A dimension reset must not touch the others.
type transactionSummary struct {
	threadID                                 int64
	user, host                               string
	count, readWrite, readOnly               int64
	sum, min, max                            int64
	sumReadWrite, minReadWrite, maxReadWrite int64
	sumReadOnly, minReadOnly, maxReadOnly    int64
}

func addTransactionTimer(t int64, count, sum, low, high *int64) {
	*count++
	*sum += t
	if *count == 1 || t < *low {
		*low = t
	}
	if t > *high {
		*high = t
	}
}

func (e *XMySQLExecutor) observeTransactionLocked(id int64, event performanceSchemaTransactionEvent, accessMode string) {
	if e.performanceSchemaTransactionSummaries == nil {
		e.performanceSchemaTransactionSummaries = make(map[string]map[string]*transactionSummary)
	}
	user, host := event.User, event.Host
	if host == "" {
		host = "localhost"
	}
	for _, d := range []string{"thread", "account", "user", "host", "global"} {
		rows := e.performanceSchemaTransactionSummaries[d]
		if rows == nil {
			rows = make(map[string]*transactionSummary)
			e.performanceSchemaTransactionSummaries[d] = rows
		}
		key := performanceSchemaTransactionSummaryKey(id, user, host, d)
		s := rows[key]
		if s == nil {
			s = &transactionSummary{threadID: id, user: user, host: host}
			rows[key] = s
		}
		addTransactionTimer(event.TimerWait, &s.count, &s.sum, &s.min, &s.max)
		if strings.EqualFold(accessMode, "READ ONLY") {
			addTransactionTimer(event.TimerWait, &s.readOnly, &s.sumReadOnly, &s.minReadOnly, &s.maxReadOnly)
		} else {
			addTransactionTimer(event.TimerWait, &s.readWrite, &s.sumReadWrite, &s.minReadWrite, &s.maxReadWrite)
		}
	}
}
func (e *XMySQLExecutor) resetPerformanceSchemaTransactionSummaries() {
	e.resetPerformanceSchemaTransactionSummaryDimension("global")
}
func (e *XMySQLExecutor) resetPerformanceSchemaTransactionSummaryDimension(d string) {
	if e == nil {
		return
	}
	e.performanceSchemaMu.Lock()
	defer e.performanceSchemaMu.Unlock()
	for dimension, rows := range e.performanceSchemaTransactionSummaries {
		if d != "global" && d != dimension {
			continue
		}
		for _, s := range rows {
			*s = transactionSummary{threadID: s.threadID, user: s.user, host: s.host}
		}
	}
}
