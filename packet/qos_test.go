// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package packet

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestQoSNames checks the name of a level.
func TestQoSNames(t *testing.T) {
	t.Parallel()

	assert.Equal(t, "QoS 0", AtMostOnce.String())
	assert.Equal(t, "QoS 2", ExactlyOnce.String())
}
