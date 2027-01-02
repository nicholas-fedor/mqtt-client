// Copyright (c) Nicholas Fedor 2027 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

//go:build !js

package proxy

import (
	"context"
	"fmt"
	"io"
	"net"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// deciding is an error that says itself if another attempt can help.
type deciding struct{}

// Error describes the error.
func (deciding) Error() string { return "decided" }

// Permanent reports whether another attempt is of no use.
func (deciding) Permanent() bool { return false }

// TestConceal proves that only an error that can quote an answer is replaced.
func TestConceal(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancelCause(t.Context())
	cancel(errStub)

	for _, kept := range []error{errStub, deciding{}, io.ErrUnexpectedEOF, new(net.OpError)} {
		assert.Equal(t, kept, conceal(ctx, kept))
	}

	require.Equal(t, errAnswer, conceal(t.Context(), errStub))
}

// TestDecides proves that an error decides itself with a method Permanent, whatever the method returns.
func TestDecides(t *testing.T) {
	t.Parallel()

	assert.True(t, Decides(fmt.Errorf("wrapped: %w", deciding{})))
	assert.False(t, Decides(errStub))
	assert.False(t, Decides(nil))
}
