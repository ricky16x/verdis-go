package store

// list is a minimal doubly-linked list, used as the backing structure
// for Redis List commands (LPUSH/RPUSH/LPOP/RPOP/LRANGE/...).
//
// Why a linked list instead of a Go slice: push/pop from the *front* of
// a slice is O(n) because every remaining element has to shift. Redis
// lists need O(1) push/pop from both ends (that's the whole point of
// LPUSH vs RPUSH), so a doubly-linked list is the right structure —
// same tradeoff real Redis makes internally (quicklist/linked list).
type listNode struct {
	val        string
	prev, next *listNode
}

type list struct {
	head, tail *listNode
	length     int
}

func newList() *list {
	return &list{}
}

func (l *list) pushFront(val string) {
	n := &listNode{val: val}
	if l.head == nil {
		l.head, l.tail = n, n
	} else {
		n.next = l.head
		l.head.prev = n
		l.head = n
	}
	l.length++
}

func (l *list) pushBack(val string) {
	n := &listNode{val: val}
	if l.tail == nil {
		l.head, l.tail = n, n
	} else {
		n.prev = l.tail
		l.tail.next = n
		l.tail = n
	}
	l.length++
}

// popFront removes and returns the head element. ok is false if the list
// is empty.
func (l *list) popFront() (val string, ok bool) {
	if l.head == nil {
		return "", false
	}
	n := l.head
	l.head = n.next
	if l.head != nil {
		l.head.prev = nil
	} else {
		l.tail = nil // list is now empty
	}
	l.length--
	return n.val, true
}

func (l *list) popBack() (val string, ok bool) {
	if l.tail == nil {
		return "", false
	}
	n := l.tail
	l.tail = n.prev
	if l.tail != nil {
		l.tail.next = nil
	} else {
		l.head = nil
	}
	l.length--
	return n.val, true
}

// nodeAt walks to the node at logical index idx (0-based from head).
// Negative indices count from the tail, matching Redis's LINDEX/LRANGE
// semantics (-1 is the last element). Returns nil if out of range.
func (l *list) nodeAt(idx int) *listNode {
	if idx < 0 {
		idx = l.length + idx
	}
	if idx < 0 || idx >= l.length {
		return nil
	}
	// Walk from whichever end is closer — keeps LINDEX reasonable even
	// on a list with many elements, rather than always walking from head.
	if idx <= l.length/2 {
		n := l.head
		for i := 0; i < idx; i++ {
			n = n.next
		}
		return n
	}
	n := l.tail
	for i := l.length - 1; i > idx; i-- {
		n = n.prev
	}
	return n
}

// toSlice materializes the full list as a []string, in head-to-tail
// order. Used by LRANGE with the full bounds, and internally.
func (l *list) toSlice() []string {
	out := make([]string, 0, l.length)
	for n := l.head; n != nil; n = n.next {
		out = append(out, n.val)
	}
	return out
}

// ---------------------------------------------------------------------
// Store methods — these are what internal/command/list_cmds.go calls.
// Everything routes through Store.mutate() for atomicity, same pattern
// as strings.go.
// ---------------------------------------------------------------------

// LPush pushes one or more values onto the front of the list at key,
// creating the list if it doesn't exist. Values are pushed one at a time
// in argument order, meaning the *last* argument ends up closest to the
// head — this matches real Redis's documented LPUSH behavior.
func (s *Store) LPush(key string, vals ...string) (newLen int, err error) {
	err = s.mutate(key, func(cur *Entry) (*Entry, error) {
		var l *list
		if cur == nil {
			l = newList()
		} else {
			if cur.Type != TypeList {
				return nil, ErrWrongType
			}
			l = cur.Value.(*list)
		}
		for _, v := range vals {
			l.pushFront(v)
		}
		newLen = l.length
		if cur == nil {
			return &Entry{Type: TypeList, Value: l}, nil
		}
		return cur, nil
	})
	return newLen, err
}

func (s *Store) RPush(key string, vals ...string) (newLen int, err error) {
	err = s.mutate(key, func(cur *Entry) (*Entry, error) {
		var l *list
		if cur == nil {
			l = newList()
		} else {
			if cur.Type != TypeList {
				return nil, ErrWrongType
			}
			l = cur.Value.(*list)
		}
		for _, v := range vals {
			l.pushBack(v)
		}
		newLen = l.length
		if cur == nil {
			return &Entry{Type: TypeList, Value: l}, nil
		}
		return cur, nil
	})
	return newLen, err
}

// LPop removes and returns up to count values from the front of the
// list. If the list becomes empty, the key is deleted entirely —
// matching real Redis, which never leaves an empty list key lying around.
func (s *Store) LPop(key string, count int) (vals []string, err error) {
	err = s.mutate(key, func(cur *Entry) (*Entry, error) {
		if cur == nil {
			return nil, nil // key absent — mutate treats nil,nil as "no-op delete", fine since it's already gone
		}
		if cur.Type != TypeList {
			return nil, ErrWrongType
		}
		l := cur.Value.(*list)
		for i := 0; i < count; i++ {
			cur.copying.beforePopFront(l)
			v, ok := l.popFront()
			if !ok {
				break
			}
			vals = append(vals, v)
		}
		if l.length == 0 {
			return nil, nil // delete the now-empty list key
		}
		return cur, nil
	})
	return vals, err
}

func (s *Store) RPop(key string, count int) (vals []string, err error) {
	err = s.mutate(key, func(cur *Entry) (*Entry, error) {
		if cur == nil {
			return nil, nil
		}
		if cur.Type != TypeList {
			return nil, ErrWrongType
		}
		l := cur.Value.(*list)
		for i := 0; i < count; i++ {
			cur.copying.beforePopBack(l)
			v, ok := l.popBack()
			if !ok {
				break
			}
			vals = append(vals, v)
		}
		if l.length == 0 {
			return nil, nil
		}
		return cur, nil
	})
	return vals, err
}

// LLen returns the length of the list at key, or 0 if it doesn't exist.
func (s *Store) LLen(key string) (int, error) {
	var n int
	err := s.read(key, func(e *Entry) error {
		if e == nil {
			return nil
		}
		if e.Type != TypeList {
			return ErrWrongType
		}
		n = e.Value.(*list).length
		return nil
	})
	return n, err
}

// LIndex returns the element at idx (supports negative indices from the
// tail). ok is false if idx is out of range or the key doesn't exist.
func (s *Store) LIndex(key string, idx int) (val string, ok bool, err error) {
	err = s.read(key, func(e *Entry) error {
		if e == nil {
			return nil
		}
		if e.Type != TypeList {
			return ErrWrongType
		}
		l := e.Value.(*list)
		n := l.nodeAt(idx)
		if n == nil {
			return nil
		}
		val = n.val
		ok = true
		return nil
	})
	return val, ok, err
}

// LRange returns elements from start to stop inclusive (both support
// negative indices), clamped to the list's actual bounds — matching
// Redis's forgiving-of-out-of-range-bounds LRANGE behavior rather than
// erroring.
func (s *Store) LRange(key string, start, stop int) ([]string, error) {
	var out []string
	err := s.read(key, func(e *Entry) error {
		if e == nil {
			return nil
		}
		if e.Type != TypeList {
			return ErrWrongType
		}
		l := e.Value.(*list)

		sIdx, eIdx := start, stop
		if sIdx < 0 {
			sIdx = l.length + sIdx
		}
		if eIdx < 0 {
			eIdx = l.length + eIdx
		}
		if sIdx < 0 {
			sIdx = 0
		}
		if eIdx >= l.length {
			eIdx = l.length - 1
		}
		if sIdx > eIdx || l.length == 0 {
			out = []string{}
			return nil
		}

		out = make([]string, 0, eIdx-sIdx+1)
		n := l.nodeAt(sIdx)
		for i := sIdx; i <= eIdx && n != nil; i++ {
			out = append(out, n.val)
			n = n.next
		}
		return nil
	})
	return out, err
}
