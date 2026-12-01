package sema

import "sync"

// Permit holds an acquired weight until Release is called. Release is
// idempotent, so a double release cannot corrupt the semaphore's counts.
type Permit struct {
	s    *Weighted
	n    int64
	once sync.Once
}

// Release returns the held weight. Calling it more than once is a no-op.
func (p *Permit) Release() {
	p.once.Do(func() { p.s.Release(p.n) })
}
