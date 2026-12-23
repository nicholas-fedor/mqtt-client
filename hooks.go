// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import "sync"

// hooks calls the functions of the application one at a time and in order.
//
// The caller never waits for them. A goroutine runs only while there are calls.
type hooks struct {
	// waiting holds the calls that have not started.
	waiting []func()
	// mu guards the fields.
	mu sync.Mutex
	// running reports that a goroutine makes the calls.
	running bool
}

// add makes a call after those that were added before.
//
// Parameters:
//   - call: the call.
func (h *hooks) add(call func()) {
	h.mu.Lock()
	defer h.mu.Unlock()

	h.waiting = append(h.waiting, call)

	if !h.running {
		h.running = true

		go h.run()
	}
}

// next takes the first call that waits.
//
// Returns:
//   - func(): the call, or nil when there is none. The goroutine then has to end.
func (h *hooks) next() func() {
	h.mu.Lock()
	defer h.mu.Unlock()

	if len(h.waiting) == 0 {
		h.waiting = nil
		h.running = false

		return nil
	}

	call := h.waiting[0]

	h.waiting[0] = nil
	h.waiting = h.waiting[1:]

	return call
}

// run makes the calls until none waits.
func (h *hooks) run() {
	for call := h.next(); call != nil; call = h.next() {
		call()
	}
}
