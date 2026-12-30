// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package order

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// errStub is the cause of the end of a context.
var errStub = errors.New("stub")

// TestTurn proves that a turn has one owner, and that the wait for it ends with the context.
func TestTurn(t *testing.T) {
	t.Parallel()

	turn := NewTurn()
	require.NoError(t, turn.Take(t.Context()))

	ctx, cancel := context.WithCancelCause(t.Context())
	cancel(errStub)
	require.ErrorIs(t, turn.Take(ctx), errStub)

	turn.Pass()
	require.ErrorIs(t, turn.Take(ctx), errStub, "the turn is free, but the context has ended")
	require.NoError(t, turn.Take(t.Context()))
}

// TestTurnAwait proves that a wait without a context gets the turn once it is free.
func TestTurnAwait(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		turn := NewTurn()
		require.NoError(t, turn.Take(t.Context()))

		var got bool

		go func() {
			turn.Await()

			got = true

			turn.Pass()
		}()

		synctest.Wait()
		assert.False(t, got)

		turn.Pass()
		synctest.Wait()
		assert.True(t, got)
	})
}

// TestTurnOrder proves that the callers get the turn in the order in which they came.
func TestTurnOrder(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var order []int

		turn := NewTurn()
		require.NoError(t, turn.Take(t.Context()))

		for caller := range 5 {
			go func() {
				assert.NoError(t, turn.Take(t.Context()))

				order = append(order, caller)

				turn.Pass()
			}()

			synctest.Wait()
		}

		turn.Pass()
		synctest.Wait()
		assert.Equal(t, []int{0, 1, 2, 3, 4}, order)
	})
}

// TestTurnEndsWhileWaiting proves that the end of the context ends the wait.
func TestTurnEndsWhileWaiting(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		turn := NewTurn()
		require.NoError(t, turn.Take(t.Context()))

		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()

		require.ErrorIs(t, turn.Take(ctx), context.DeadlineExceeded)
	})
}
