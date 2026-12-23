// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package packet

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestCodeOf checks the reason code of each error, also when it is wrapped.
func TestCodeOf(t *testing.T) {
	t.Parallel()

	codes := map[error]ReasonCode{
		ErrMalformed:      0x81,
		ErrProtocol:       0x82,
		ErrTooLarge:       0x95,
		ErrTopicAlias:     0x94,
		ErrReceiveMaximum: 0x93,
		ErrVersion:        0x84,
		ErrUnsupported:    0x80,
		assert.AnError:    0x80,
	}

	for err, code := range codes {
		assert.Equal(t, code, CodeOf(err), "%+v", err)
		assert.Equal(t, code, CodeOf(fmt.Errorf("reading: %w", err)), "%+v", err)
	}
}
