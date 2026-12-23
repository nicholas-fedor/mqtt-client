// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package session

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestChanges proves that a record without content is one to delete.
func TestChanges(t *testing.T) {
	t.Parallel()

	save, remove := Changes{"a": []byte("1"), "b": nil}.Split()
	assert.Equal(t, map[string][]byte{"a": []byte("1")}, save)
	assert.Equal(t, []string{"b"}, remove)

	save, remove = Changes(nil).Split()
	assert.Empty(t, save)
	assert.Empty(t, remove)
}
