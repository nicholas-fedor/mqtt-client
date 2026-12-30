// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package order

import "sync"

// Sequence handles items one at a time and in order.
//
// The one that adds an item never waits. A goroutine runs only while there are items.
type Sequence[T any] struct {
	// handle handles an item.
	handle func(item T)
	// waiting holds the items that nobody has started on.
	waiting []T
	// mu guards waiting and running.
	mu sync.Mutex
	// running reports that a goroutine handles the items.
	running bool
}

// NewSequence returns a sequence without items.
//
// Parameters:
//   - handle: handles an item. It can add others.
//
// Returns:
//   - *Sequence[T]: the sequence.
func NewSequence[T any](handle func(item T)) *Sequence[T] {
	return &Sequence[T]{handle: handle, waiting: nil, mu: sync.Mutex{}, running: false}
}

// Add handles an item after those that were added before.
//
// Parameters:
//   - item: the item.
func (s *Sequence[T]) Add(item T) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.waiting = append(s.waiting, item)

	if !s.running {
		s.running = true

		go s.run()
	}
}

// next takes the first item.
//
// Returns:
//   - T: the item.
//   - bool: false when there is none. The goroutine then has to end.
func (s *Sequence[T]) next() (T, bool) { //nolint:ireturn // T is the item.
	s.mu.Lock()
	defer s.mu.Unlock()

	var none T

	if len(s.waiting) == 0 {
		s.waiting = nil
		s.running = false

		return none, false
	}

	item := s.waiting[0]

	s.waiting[0] = none
	s.waiting = s.waiting[1:]

	return item, true
}

// run handles the items until none is left.
func (s *Sequence[T]) run() {
	for item, found := s.next(); found; item, found = s.next() {
		s.handle(item)
	}
}
