// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package packet

import (
	"testing"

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
