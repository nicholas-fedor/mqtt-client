// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package order

import "context"

// Turn lets one caller at a time do something.
type Turn struct {
	// taken holds a value while a caller has the turn.
	taken chan struct{}
}

// NewTurn returns a turn that nobody has.
//
// Returns:
//   - Turn: the turn.
func NewTurn() Turn {
	return Turn{taken: make(chan struct{}, 1)}
}

// Await waits for the turn as long as it takes.
//
// It is for a caller that knows that the turn gets passed on soon. The caller then has to pass it on too.
func (t Turn) Await() {
	t.taken <- struct{}{}
}

// Pass lets the next caller have the turn.
func (t Turn) Pass() {
	<-t.taken
}

// Take waits for the turn.
//
// Parameters:
//   - ctx: bounds the wait.
//
// Returns:
//   - error: the cause of the end of the context, or nil. The caller then has to pass the turn on.
func (t Turn) Take(ctx context.Context) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}

	select {
	case t.taken <- struct{}{}:
		return nil
	case <-ctx.Done():
		return context.Cause(ctx)
	}
}
