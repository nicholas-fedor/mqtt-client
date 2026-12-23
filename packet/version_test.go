// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package packet

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestVersion checks the names of the versions and which ones the package knows.
func TestVersion(t *testing.T) {
	t.Parallel()

	tests := map[Version]struct {
		name      string
		supported bool
	}{
		0: {"protocol level 0", false}, 3: {"protocol level 3", false}, V311: {"3.1.1", true}, V5: {"5.0", true},
	}

	for version, want := range tests {
		assert.Equal(t, want.name, version.String())
		assert.Equal(t, want.supported, version.supported())
	}
}
