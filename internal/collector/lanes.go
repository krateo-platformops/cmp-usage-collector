package collector

import (
	"context"
	"errors"
	"sync"
	"time"
)

// lanes are the slots of one loop (docs/design.md, "Installations are asked independently"). They bound how many installations are asked
// at once without letting one that does not answer hold up another:
//
//   - whoever still waits for an answer after a short first deadline leaves its normal slot. It goes on in a slow one; when none is free it
//     is stopped and asked again later;
//   - whoever took long the last time is asked in a slow slot from the start.
//
// So a normal slot is free again after the first deadline at the latest, also when many installations stop answering at the same moment.
type lanes struct {
	normal, slow chan struct{}
	running      sync.WaitGroup

	mu     sync.Mutex
	busy   map[string]bool
	slowly map[string]bool // used by run; the billing loop keeps this in the installation's state
}

const (
	// slowPerNormal is how many slow slots there are for each normal one.
	slowPerNormal = 4
	// firstDeadline is the part of an attempt's time after which it leaves its normal slot.
	firstDeadline = 10
)

// errHandedBack is the cause of a context that ended because the slot was needed by others.
var errHandedBack = errors.New("no answer within the first deadline, and no slow slot is free")

func newLanes(n int) *lanes {
	return &lanes{normal: make(chan struct{}, n), slow: make(chan struct{}, n*slowPerNormal), busy: map[string]bool{}, slowly: map[string]bool{}}
}

// slot is a place in one of the two lanes. It belongs to one goroutine.
type slot struct {
	l  *lanes
	in chan struct{}
}

// take waits for a slot; nil when ctx ends first.
func (l *lanes) take(ctx context.Context, slow bool) *slot {
	in := l.normal
	if slow {
		in = l.slow
	}
	select {
	case in <- struct{}{}:
		return &slot{l: l, in: in}
	case <-ctx.Done():
		return nil
	}
}

func (s *slot) free() { <-s.in }

// reading returns the context for what is asked of an installation, and a function to call when it has answered. In between, the slot is
// left after the first deadline (see lanes).
func (s *slot) reading(ctx context.Context, after time.Duration) (context.Context, func()) {
	ctx, cancel := context.WithCancelCause(ctx)
	if s.in == s.l.slow {
		return ctx, func() { cancel(nil) }
	}
	answered, left := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(left)
		t := time.NewTimer(after)
		defer t.Stop()
		select {
		case <-answered:
			return
		case <-ctx.Done():
			return
		case <-t.C:
		}
		select {
		case s.l.slow <- struct{}{}:
			<-s.l.normal
			s.in = s.l.slow
		default:
			cancel(errHandedBack)
		}
	}()
	var once sync.Once
	return ctx, func() {
		once.Do(func() {
			close(answered)
			<-left // from here on s.in does not change
			cancel(nil)
		})
	}
}

func handedBack(ctx context.Context) bool { return errors.Is(context.Cause(ctx), errHandedBack) }

// run calls f in a slot, and once more in a slow one if the slot had to be handed back. It reports whether the last call was neither
// stopped for others nor cut off by ctx; otherwise what f found out says nothing about the installation.
func (l *lanes) run(ctx context.Context, key string, limit time.Duration, f func(ctx context.Context)) bool {
	for {
		l.mu.Lock()
		slow := l.slowly[key]
		l.mu.Unlock()
		s := l.take(ctx, slow)
		if s == nil {
			return false
		}
		began := time.Now()
		one, cancel := context.WithTimeout(ctx, limit)
		asked, answered := s.reading(one, limit/firstDeadline)
		f(asked)
		back := handedBack(asked)
		answered()
		cancel()
		s.free()
		l.mu.Lock()
		if back || time.Since(began) >= limit/firstDeadline {
			l.slowly[key] = true
		} else {
			delete(l.slowly, key)
		}
		l.mu.Unlock()
		if !back {
			return ctx.Err() == nil
		}
	}
}

// start runs f in a goroutine of its own unless the one started before for this key is still running.
func (l *lanes) start(key string, f func()) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.busy[key] {
		return false
	}
	l.busy[key] = true
	l.running.Add(1)
	go func() {
		defer l.running.Done()
		defer func() {
			l.mu.Lock()
			delete(l.busy, key)
			l.mu.Unlock()
		}()
		f()
	}()
	return true
}
