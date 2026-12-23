// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package session

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestAliases proves that a new topic takes the oldest alias when all are taken.
func TestAliases(t *testing.T) {
	t.Parallel()

	aliases := newAliases(2)

	steps := []struct {
		topic string
		want  uint16
		known bool
	}{
		{"topic/1", 1, false},
		{"topic/1", 1, true},
		{"topic/2", 2, false},
		{"topic/1", 1, true},
		{"topic/3", 1, false},
		{"topic/2", 2, true},
		{"topic/1", 2, false},
		{"topic/3", 1, true},
	}

	for _, step := range steps {
		alias, known := aliases.find(step.topic)
		assert.Equal(t, step.want, alias, step.topic)
		assert.Equal(t, step.known, known, step.topic)

		if !known {
			aliases.assign(step.topic, alias)
		}
	}
}

// TestAliasesWithout proves that a topic gets no alias when the broker accepts none, or when the topic is
// shorter than the property.
func TestAliasesWithout(t *testing.T) {
	t.Parallel()

	none, one := newAliases(0), newAliases(1)

	alias, known := none.find("topic")
	assert.Zero(t, alias)
	assert.False(t, known)

	alias, known = one.find("abc")
	assert.Zero(t, alias)
	assert.False(t, known)
}
