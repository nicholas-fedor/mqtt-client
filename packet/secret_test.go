// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package packet

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestSecretDoesNotShow prints, logs and marshals a packet with credentials in every common way.
func TestSecretDoesNotShow(t *testing.T) {
	t.Parallel()

	const key = "connect"

	secret := Secret("hunter2")
	connect := &Connect{
		Password: secret, Properties: &Properties{AuthenticationMethod: "m", AuthenticationData: secret},
	}

	var shown bytes.Buffer

	for _, value := range []any{secret, connect, *connect.Properties} {
		attribute := slog.Any(key, value)
		slog.New(slog.NewTextHandler(&shown, nil)).LogAttrs(t.Context(), slog.LevelInfo, "Text", attribute)
		slog.New(slog.NewJSONHandler(&shown, nil)).LogAttrs(t.Context(), slog.LevelInfo, "JSON", attribute)
		require.NoError(t, json.NewEncoder(&shown).Encode(value))

		for _, verb := range []string{"%v", "%+v", "%#v"} {
			fmt.Fprintf(&shown, verb, value)
		}
	}

	for _, verb := range []string{"%s", "%q", "%x", "%X", "%d"} {
		fmt.Fprintf(&shown, verb, secret)
	}

	shown.WriteString(secret.String())

	for _, leak := range []string{"hunter2", "68756e74657232", "68756E74657232", "104 117", "aHVudGVyMg", "0x68, 0x75"} {
		assert.NotContains(t, shown.String(), leak)
	}

	assert.Contains(t, shown.String(), "[redacted]")
}
