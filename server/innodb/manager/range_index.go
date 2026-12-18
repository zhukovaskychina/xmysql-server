package manager

import "time"

// Each table/index has an AVL tree of granted intervals. Ownership maps
// point to the same nodes, so rotations and deletion must preserve identity.
// maxEnd points at the greatest inclusive right endpoint in this subtree.
type rangeGrant struct {
	point               *pointHistory
	acquired            time.Time
	records, writers    uint64
	span                KeyRange
	tx                  int64
	serial              uint64
	exclusive           bool
	height              int
	left, right, maxEnd *rangeGrant
}

func (n *rangeGrant) depth() int {
	if n == nil {
		return 0
	}
	return n.height
}

// Within each tree bounds are either signed integers, encoded tuples or
// opaque equality keys. Byte ordering of opaque keys is internal only.
func (s *KeyRange) opaqueKey() bool { return s.Index == "" && s.Opaque != "" }

func (n *rangeGrant) before(other *rangeGrant) bool {
	a, b := &n.span, &other.span
	switch {
	case a.Index != "":
		if a.Start != b.Start {
			return a.Start < b.Start
		}
	case a.opaqueKey():
		if a.Opaque != b.Opaque {
			return a.Opaque < b.Opaque
		}
	default:
		if a.Low != b.Low {
			return a.Low < b.Low
		}
	}
	return n.serial < other.serial
}

func (a *KeyRange) endsBefore(b *KeyRange) bool {
	if a.Index != "" {
		return a.End < b.Start
	}
	if a.opaqueKey() {
		return a.opaqueHigh() < b.Opaque
	}
	return a.High < b.Low
}

func (a *KeyRange) endsEarlier(b *KeyRange) bool {
	if a.Index != "" {
		return a.End < b.End
	}
	if a.opaqueKey() {
		return a.opaqueHigh() < b.opaqueHigh()
	}
	return a.High < b.High
}

func (n *rangeGrant) update() {
	n.height = 1 + max(n.left.depth(), n.right.depth())
	n.maxEnd = n
	for _, c := range [2]*rangeGrant{n.left, n.right} {
		if c != nil && n.maxEnd.span.endsEarlier(&c.maxEnd.span) {
			n.maxEnd = c.maxEnd
		}
	}
}

func (n *rangeGrant) rotateLeft() *rangeGrant {
	r := n.right
	n.right, r.left = r.left, n
	n.update()
	r.update()
	return r
}

func (n *rangeGrant) rotateRight() *rangeGrant {
	l := n.left
	n.left, l.right = l.right, n
	n.update()
	l.update()
	return l
}

func (n *rangeGrant) balance() *rangeGrant {
	n.update()
	if n.left.depth() > n.right.depth()+1 {
		if n.left.right.depth() > n.left.left.depth() {
			n.left = n.left.rotateLeft()
		}
		return n.rotateRight()
	}
	if n.right.depth() > n.left.depth()+1 {
		if n.right.left.depth() > n.right.right.depth() {
			n.right = n.right.rotateRight()
		}
		return n.rotateLeft()
	}
	return n
}

func (n *rangeGrant) insert(g *rangeGrant) *rangeGrant {
	if n == nil {
		g.update()
		return g
	}
	if g.before(n) {
		n.left = n.left.insert(g)
	} else {
		n.right = n.right.insert(g)
	}
	return n.balance()
}

func (n *rangeGrant) remove(g *rangeGrant) *rangeGrant {
	if n == g {
		if n.left == nil {
			return n.right
		}
		if n.right == nil {
			return n.left
		}
		successor := n.right
		for successor.left != nil {
			successor = successor.left
		}
		right := n.right.remove(successor)
		successor.left, successor.right = n.left, right
		return successor.balance()
	}
	if g.before(n) {
		n.left = n.left.remove(g)
	} else {
		n.right = n.right.remove(g)
	}
	return n.balance()
}

// A nil query visits the entire tree. Mixed opaque/integer comparisons
// must remain conservative as required by KeyRange.overlaps.
func (n *rangeGrant) visit(q *KeyRange, fn func(*rangeGrant)) {
	if n == nil || (q != nil && n.maxEnd.span.endsBefore(q)) {
		return
	}
	n.left.visit(q, fn)
	if q != nil && q.endsBefore(&n.span) {
		return
	}
	if q == nil || !n.span.endsBefore(q) {
		fn(n)
	}
	n.right.visit(q, fn)
}

func (b *rangeBucket) root(s *KeyRange) **rangeGrant {
	if s.opaqueKey() {
		return &b.opaque
	}
	return &b.ordered
}

func (b *rangeBucket) add(g *rangeGrant) {
	if g.span.Mode == LOCK_MODE_GAP {
		b.shard.gaps.Add(1)
	}
	b.serial++
	g.serial = b.serial
	root := b.root(&g.span)
	*root = (*root).insert(g)
}

func (b *rangeBucket) remove(g *rangeGrant) {
	root := b.root(&g.span)
	*root = (*root).remove(g)
	if g.span.Mode == LOCK_MODE_GAP {
		b.shard.gaps.Add(-1)
	}
}

func (b *rangeBucket) visit(q *KeyRange, fn func(*rangeGrant)) {
	if q.opaqueKey() {
		b.opaque.visit(q, fn)
		b.ordered.visit(nil, fn)
	} else {
		b.ordered.visit(q, fn)
		b.opaque.visit(nil, fn)
	}
}
