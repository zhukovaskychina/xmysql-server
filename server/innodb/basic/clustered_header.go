package basic

import (
	"encoding/binary"
	"fmt"
)

// ClusteredHeader returns the position of the column count, DB_TRX_ID and
// DB_ROLL_PTR. Version 1 rows predate physical row versioning.
func ClusteredHeader(data []byte) (int, int64, uint64, error) {
	if len(data) < 7 {
		return 0, 0, 0, fmt.Errorf("clustered record payload too short")
	}
	if string(data[:4]) != "XIR1" {
		return 0, 0, 0, fmt.Errorf("invalid clustered record magic")
	}
	switch data[4] {
	case 1:
		return 5, 0, 0, nil
	case 2:
		if len(data) < 23 {
			return 0, 0, 0, fmt.Errorf("short clustered MVCC header")
		}
		tx := int64(binary.BigEndian.Uint64(data[5:]))
		ptr := binary.BigEndian.Uint64(data[13:])
		if tx <= 0 || ptr == 0 {
			return 0, 0, 0, fmt.Errorf("invalid clustered MVCC header")
		}
		return 21, tx, ptr, nil
	default:
		return 0, 0, 0, fmt.Errorf("unsupported clustered record version: %d", data[4])
	}
}
