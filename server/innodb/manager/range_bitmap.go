package manager

import "math/bits"

// Record blocks group 64 signed integers or 64 possible last bytes
// sharing the entire preceding byte string. Never hash or truncate the
// prefix. Include the bitmap kind in the key to distinguish real ranges.
type heldKey struct {
	keyGuard
	kind, base byte
}

const (
	integerBlock byte = iota + 1
	bytesBlock
	tupleBlock
)

func recordKey(g keyGuard) (heldKey, uint64) {
	k := heldKey{keyGuard: g}
	s := &k.span
	if s.StatementID != 0 || s.Low != s.High || (s.Mode != LOCK_MODE_RECORD && s.Mode != LOCK_MODE_INSERT_INTENTION) {
		return k, 0
	}
	var last byte
	switch {
	case s.Index != "":
		if s.Index != "PRIMARY" || s.Start == "" || s.Start != s.End {
			return k, 0
		}
		last = s.Start[len(s.Start)-1]
		k.kind = tupleBlock
		s.Start, s.End = s.Start[:len(s.Start)-1], ""
	case s.Opaque != "":
		if s.End != "" {
			return k, 0
		}
		last = s.Opaque[len(s.Opaque)-1]
		k.kind = bytesBlock
		s.Opaque = s.Opaque[:len(s.Opaque)-1]
	default:
		k.kind = integerBlock
		mask := uint64(1) << uint(s.Low&63)
		s.Low &^= 63
		s.High = s.Low + 63
		return k, mask
	}
	k.base = last & 0xc0
	return k, uint64(1) << (last & 63)
}

// Construct endpoints only when the block is first granted. Conversion
// through a one-byte array preserves arbitrary bytes including invalid UTF-8.
func (k heldKey) interval() KeyRange {
	s := k.span
	switch k.kind {
	case bytesBlock:
		s.Opaque, s.End = s.Opaque+string([]byte{k.base}), s.Opaque+string([]byte{k.base + 63})
	case tupleBlock:
		s.Start, s.End = s.Start+string([]byte{k.base}), s.Start+string([]byte{k.base + 63})
	}
	return s
}

// Called only after the bounding intervals overlap. A longer lower bound
// sorts after the shorter stored key with the same final byte.
func suffixMask(first, last, low, high string) uint64 {
	i := len(first) - 1
	lo, hi := 0, 63
	if low > first {
		lo = int(low[i] & 63)
		if len(low) > len(first) {
			lo++
		}
	}
	if high < last {
		hi = int(high[i] & 63)
	}
	return (^uint64(0) << lo) & (^uint64(0) >> (63 - hi))
}

func (n *rangeGrant) covers(bit uint64, x bool) bool {
	if bit == 0 {
		return n.exclusive || !x
	}
	if x {
		return n.writers&bit != 0
	}
	return n.records&bit != 0
}

// The interval tree supplies candidates. Test only the requested bits,
// so gaps between records and S/X upgrades never affect adjacent rows.
func (n *rangeGrant) conflict(q *KeyRange, x bool) (bool, bool) {
	if !n.span.overlaps(*q) {
		return false, false
	}
	if n.records == 0 {
		return n.exclusive, n.exclusive || x
	}
	mask := ^uint64(0)
	switch {
	case n.span.Index != "":
		mask = suffixMask(n.span.Start, n.span.End, q.Start, q.End)
	case n.span.Opaque != "" && q.Opaque != "":
		mask = suffixMask(n.span.Opaque, n.span.End, q.Opaque, q.opaqueHigh())
	case n.span.Opaque == "" && q.Opaque == "":
		lo := max(q.Low, n.span.Low) - n.span.Low
		hi := min(q.High, n.span.High) - n.span.Low
		mask = (mask << uint(lo)) & (mask >> uint(63-hi))
	}
	writer := n.writers&mask != 0
	return writer, writer || x && n.records&mask != 0
}

// XA manifests keep their original per-key representation.
func (n *rangeGrant) eachRecord(emit func(KeyRange, bool)) {
	if n.records == 0 {
		emit(n.span, n.exclusive)
		return
	}
	for m := n.records; m != 0; m &= m - 1 {
		pos := bits.TrailingZeros64(m)
		s := n.span
		switch {
		case s.Index != "":
			i := len(s.Start) - 1
			s.Start = s.Start[:i] + string([]byte{s.Start[i] + byte(pos)})
			s.End = s.Start
		case s.Opaque != "":
			i := len(s.Opaque) - 1
			s.Opaque = s.Opaque[:i] + string([]byte{s.Opaque[i] + byte(pos)})
			s.End = ""
		default:
			s.Low += int64(pos)
			s.High = s.Low
		}
		emit(s, n.writers&(uint64(1)<<pos) != 0)
	}
}
