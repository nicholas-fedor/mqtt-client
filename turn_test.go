// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"context"
	"testing"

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
	require.NoError(t, turn.take(t.Context()))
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
