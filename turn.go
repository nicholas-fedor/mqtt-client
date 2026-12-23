// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import "context"

// turn lets one caller at a time do something.
type turn chan struct{}

// newTurn returns a turn that nobody has.
//
// Returns:
//   - turn: the turn.
func newTurn() turn {
	return make(turn, 1)
}

// pass lets the next caller have the turn.
func (t turn) pass() {
	<-t
}

// take waits for the turn.
//
// Parameters:
//   - ctx: bounds the wait.
//
// Returns:
//   - error: the cause of the end of the context, or nil. The caller then has to pass the turn on.
func (t turn) take(ctx context.Context) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}

	select {
	case t <- struct{}{}:
		return nil
	case <-ctx.Done():
		return context.Cause(ctx)
	}
}

// notify puts a signal into a channel with room for one. It never blocks, and a signal that nobody has taken
// yet stands for this one too.
//
// Parameters:
//   - signal: the channel.
func notify(signal chan<- struct{}) {
	select {
	case signal <- struct{}{}:
	default:
	}
}

// within returns a context that also ends with the life of a connection or a client.
//
// Parameters:
//   - ctx: the context of a call.
//   - life: the life. Its cause becomes the cause of the new context.
//
// Returns:
//   - [context.Context]: the context.
//   - func(): frees the context after the call.
func within(ctx, life context.Context) (context.Context, func()) {
	ctx, cancel := context.WithCancelCause(ctx)
	stop := context.AfterFunc(life, func() { cancel(context.Cause(life)) })

	return ctx, func() {
		stop()
		cancel(nil)
	}
}
