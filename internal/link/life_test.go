// Copyright (c) Nicholas Fedor 2027 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package link

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestWithin proves that a context ends with either of the two it is made from, with the cause of that
// one, and that its release does not end the life.
func TestWithin(t *testing.T) {
	t.Parallel()

	life, finish := context.WithCancelCause(t.Context())
	call, cancel := context.WithCancelCause(t.Context())

	ctx, release := Within(call, life)
	release()
	<-ctx.Done()
	require.NoError(t, life.Err())

	ctx, release = Within(call, life)
	defer release()

	cancel(errStub)
	<-ctx.Done()
	require.ErrorIs(t, context.Cause(ctx), errStub)

	ctx, release = Within(t.Context(), life)
	defer release()

	finish(ErrClosed)
	<-ctx.Done()
	assert.Equal(t, ErrClosed, context.Cause(ctx))
}
