// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package packet

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	wire "github.com/nicholas-fedor/mqtt-client/internal/mqtttest"
)

// TestValidateString checks the rules for strings, MQTT-1.5.4-1 and MQTT-1.5.4-2 of 5.0, which are
// MQTT-1.5.3-1 and MQTT-1.5.3-2 of 3.1.1. The error must not show the string.
func TestValidateString(t *testing.T) {
	t.Parallel()

	for _, text := range []string{"", "é", "\U0010FFFF", "\uFEFF", "\x01", strings.Repeat("x", 65_535)} {
		require.NoError(t, validateString("text", text), text)
	}

	for _, text := range []string{
		"hunter2\xff", "hunter2\x00", "hunter2\xED\xA0\x80", strings.Repeat("hunter2", 10_000),
	} {
		err := validateString("text", text)
		require.ErrorIs(t, err, ErrMalformed)
		assert.NotContains(t, err.Error(), "hunter2")
	}
}

// TestReadKeepsAByteOrderMark proves that U+FEFF stays in a string, MQTT-1.5.4-3 of 5.0 and
// MQTT-1.5.3-3 of 3.1.1.
func TestReadKeepsAByteOrderMark(t *testing.T) {
	t.Parallel()

	got, err := readOne(wire.Packet(0x30, wire.Data("\xEF\xBB\xBFa")), V311)
	require.NoError(t, err)
	assert.Equal(t, &Publish{Topic: "\uFEFFa", Payload: []byte{}}, got)
}
