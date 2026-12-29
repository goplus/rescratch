package postgres

import (
	"math/big"
	"math/bits"
	"math/rand/v2"

	d "github.com/goplus/rescratch/internal/discovery"
)

// 非负用量按单位对象比较。128 位交叉乘法不会溢出，也不提前舍入。
type fraction struct{ num, den int64 }

func (x fraction) less(y fraction) bool {
	a, b := bits.Mul64(uint64(x.num), uint64(y.den))
	c, e := bits.Mul64(uint64(y.num), uint64(x.den))
	return a < c || a == c && b < e
}

func (x fraction) rat() *big.Rat { return big.NewRat(x.num, x.den) }

// 随机平衡树按值合并重复样本。size 包括左右子树和当前值的全部副本。
type rankNode struct {
	value        fraction
	priority     uint64
	copies, size int
	left, right  *rankNode
}

func (n *rankNode) count() int {
	if n == nil {
		return 0
	}
	return n.size
}

func (n *rankNode) recount() *rankNode {
	n.size = n.left.count() + n.copies + n.right.count()
	return n
}

func mergeRanks(a, b *rankNode) *rankNode {
	if a == nil {
		return b
	}
	if b == nil {
		return a
	}
	if a.priority > b.priority {
		a.right = mergeRanks(a.right, b)
		return a.recount()
	}
	b.left = mergeRanks(a, b.left)
	return b.recount()
}

func (n *rankNode) change(v fraction, delta int) *rankNode {
	if n == nil {
		return &rankNode{value: v, priority: rand.Uint64(), copies: 1, size: 1}
	}
	switch {
	case v.less(n.value):
		l := n.left.change(v, delta)
		n.left = l
		if l != nil && l.priority > n.priority {
			n.left = l.right
			l.right = n.recount()
			return l.recount()
		}
	case n.value.less(v):
		r := n.right.change(v, delta)
		n.right = r
		if r != nil && r.priority > n.priority {
			n.right = r.left
			r.left = n.recount()
			return r.recount()
		}
	default:
		n.copies += delta
		if n.copies == 0 {
			return mergeRanks(n.left, n.right)
		}
	}
	return n.recount()
}

func (n *rankNode) at(k int) fraction {
	for {
		left := n.left.count()
		if k < left {
			n = n.left
		} else if k < left+n.copies {
			return n.value
		} else {
			k -= left + n.copies
			n = n.right
		}
	}
}

type distribution struct {
	tree   *rankNode
	sum    big.Rat
	count  int
	cached *big.Rat
}

func (s *distribution) change(v fraction, mean bool, delta int) {
	if v.num < 0 {
		return
	}
	s.cached = nil
	s.count += delta
	if mean {
		var r big.Rat
		s.sum.Add(&s.sum, r.SetFrac64(v.num*int64(delta), v.den))
	} else {
		s.tree = s.tree.change(v, delta)
	}
}

func (s *distribution) read() d.UsageStatistic {
	if s.count > 0 && s.cached == nil {
		n := s.count
		if s.tree == nil {
			s.cached = new(big.Rat).Quo(&s.sum, big.NewRat(int64(n), 1))
		} else {
			m := s.tree.at(n / 2).rat()
			if n%2 == 0 {
				m.Add(m, s.tree.at(n/2-1).rat())
				m.Quo(m, big.NewRat(2, 1))
			}
			s.cached = m
		}
	}
	return d.UsageStatistic{Count: d.Count(s.count), Rate: s.cached}
}
