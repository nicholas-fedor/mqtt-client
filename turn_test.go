// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestTurn proves that a turn has one owner, and that the wait for it ends with the context.
func TestTurn(t *testing.T) {
	t.Parallel()

	turn := newTurn()
	require.NoError(t, turn.take(t.Context()))

	ctx, cancel := context.WithCancelCause(t.Context())
	cancel(errStub)
	require.ErrorIs(t, turn.take(ctx), errStub)

	turn.pass()
	require.ErrorIs(t, turn.take(ctx), errStub, "the turn is free, but the context has ended")
	require.NoError(t, turn.take(t.Context()))
}

// TestTurnOrder proves that the callers get the turn in the order in which they came.
func TestTurnOrder(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var order []int

		turn := newTurn()
		require.NoError(t, turn.take(t.Context()))

		for caller := range 5 {
			go func() {
				assert.NoError(t, turn.take(t.Context()))

				order = append(order, caller)

				turn.pass()
			}()

			synctest.Wait()
		}

		turn.pass()
		synctest.Wait()
		assert.Equal(t, []int{0, 1, 2, 3, 4}, order)
	})
}

// TestTurnEndsWhileWaiting proves that the end of the context ends the wait.
func TestTurnEndsWhileWaiting(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		turn := newTurn()
		require.NoError(t, turn.take(t.Context()))

		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()

		require.ErrorIs(t, turn.take(ctx), context.DeadlineExceeded)
	})
}

// TestNotify proves that a signal is kept and that a second one does not block.
func TestNotify(t *testing.T) {
	t.Parallel()

	signal := make(chan struct{}, 1)

	notify(signal)
	notify(signal)
	assert.Len(t, signal, 1)
}

// TestWithin proves that a context ends with either of the two it is made from, with the cause of that
// one, and that its release does not end the life.
func TestWithin(t *testing.T) {
	t.Parallel()

	life, finish := context.WithCancelCause(t.Context())
	call, cancel := context.WithCancelCause(t.Context())

	ctx, release := within(call, life)
	release()
	<-ctx.Done()
	require.NoError(t, life.Err())

	ctx, release = within(call, life)
	defer release()

	cancel(errStub)
	<-ctx.Done()
	require.ErrorIs(t, context.Cause(ctx), errStub)

	ctx, release = within(t.Context(), life)
	defer release()

	finish(ErrClosed)
	<-ctx.Done()
	assert.Equal(t, ErrClosed, context.Cause(ctx))
}
