// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package packet

import (
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestPropertiesValidate checks the rules that concern more than one property.
func TestPropertiesValidate(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		properties Properties
		kind       Type
		valid      bool
	}{
		{"nothing", Properties{}, TypeConnAck, true},
		{"method alone", Properties{AuthenticationMethod: "m"}, TypeConnAck, true},
		{"method and data", Properties{AuthenticationMethod: "m", AuthenticationData: Secret("x")}, TypeConnAck, true},
		{"data alone", Properties{AuthenticationData: Secret{}}, TypeConnAck, false},
		{"one identifier", Properties{SubscriptionIdentifiers: []uint32{1}}, TypeSubscribe, true},
		{"two identifiers", Properties{SubscriptionIdentifiers: []uint32{1, 2}}, TypeSubscribe, false},
		{"two identifiers of a message", Properties{SubscriptionIdentifiers: []uint32{1, 2}}, TypePublish, true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			err := test.properties.validate(test.kind)
			if test.valid {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, ErrProtocol)
			}
		})
	}
}

// TestSeconds proves that a time is rounded up, so that nothing ends early.
func TestSeconds(t *testing.T) {
	t.Parallel()

	assert.Equal(t, uint32(0), Seconds(0))
	assert.Equal(t, uint32(1), Seconds(1))
	assert.Equal(t, uint32(1), Seconds(time.Second))
	assert.Equal(t, uint32(2), Seconds(time.Second+1))
	assert.Equal(t, uint32(math.MaxUint32), Seconds(math.MaxUint32*time.Second))
	assert.Equal(t, uint32(math.MaxUint32), Seconds(math.MaxInt64))
}
