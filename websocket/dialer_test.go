// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package websocket

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestDialerRefusesTheURL proves that a URL that cannot work is a permanent error, which does not show a password.
func TestDialerRefusesTheURL(t *testing.T) {
	t.Parallel()

	for _, address := range []string{
		"ws://user:hidden@example.com:port", "ws://user:hidden/word@example.com", "mqtt://user:hidden@example.com", "example.com/hidden", "ws:///hidden", "",
	} {
		_, err := Dialer(address, Options{})(t.Context(), "", "")
		require.ErrorIs(t, err, ErrURL, address)
		assert.True(t, isPermanent(err), address)
		assert.NotContains(t, err.Error(), "hidden")
	}
}
