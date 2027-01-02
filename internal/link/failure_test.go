// Copyright (c) Nicholas Fedor 2027 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package link

import (
	"crypto/tls"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// stubError is an error of a dial function that says whether it is permanent.
type stubError bool

// Error returns the text.
func (p stubError) Error() string { return "stub" }

// Permanent tells what the test wants.
func (p stubError) Permanent() bool { return bool(p) }

// TestLostError proves that a lost connection tells its reason.
func TestLostError(t *testing.T) {
	t.Parallel()

	failure := &LostError{Err: errStub}
	require.ErrorIs(t, failure, ErrConnectionLost)
	require.ErrorIs(t, failure, errStub)
	assert.EqualError(t, failure, "connection lost: "+errStub.Error())
}

// TestNetworkErrorIsFinal proves that the dial function has the first say about another attempt, and TLS the next.
func TestNetworkErrorIsFinal(t *testing.T) {
	t.Parallel()

	noTLS := tls.RecordHeaderError{Msg: "not TLS"}

	for name, test := range map[string]struct {
		err     error
		want    bool
		decides bool
	}{
		"no answer":                    {errNoAnswer, false, false},
		"can pass":                     {stubError(false), false, true},
		"permanent":                    {fmt.Errorf("dial: %w", stubError(true)), true, true},
		"can pass in spite of its TLS": {errors.Join(stubError(false), noTLS), false, true},
		"certificate":                  {&tls.CertificateVerificationError{Err: errStub}, true, false},
		"not TLS":                      {noTLS, true, false},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			failure := &NetworkError{Err: test.err}
			assert.Equal(t, test.want, failure.IsFinal())
			assert.Equal(t, test.decides, failure.Decides())
			assert.ErrorIs(t, failure, test.err)
		})
	}
}

// TestIsPlainClose proves that an error that wraps [ErrClosed] counts as a failure.
func TestIsPlainClose(t *testing.T) {
	t.Parallel()

	assert.True(t, IsPlainClose(ErrClosed))
	assert.False(t, IsPlainClose(fmt.Errorf("another client: %w", ErrClosed)))
	assert.False(t, IsPlainClose(nil))
}
