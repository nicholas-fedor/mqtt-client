// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package session

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nicholas-fedor/mqtt-client/packet"
)

// TestRequestError proves that only the error of a packet that is too large changes, and that its text stays.
func TestRequestError(t *testing.T) {
	t.Parallel()

	require.ErrorIs(t, ErrRequestTooLarge, packet.ErrTooLarge)

	// Each case is an error of a packet, and whether the packet is too large.
	tests := []struct {
		failure  error
		name     string
		tooLarge bool
	}{
		{nil, "no error", false},
		{errStub, "another error", false},
		{fmt.Errorf("%w: PUBLISH of 9 bytes", packet.ErrTooLarge), "packet too large", true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			err := RequestError(test.failure)
			if !test.tooLarge {
				assert.Equal(t, test.failure, err)

				return
			}

			require.ErrorIs(t, err, ErrRequestTooLarge)
			require.ErrorIs(t, err, test.failure)
			require.EqualError(t, err, test.failure.Error())
		})
	}
}
