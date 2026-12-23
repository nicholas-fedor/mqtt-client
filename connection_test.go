// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/nicholas-fedor/mqtt-client/packet"
)

// TestNewConnection proves that the description has the limits of the broker, and that a limit that the
// broker does not name has the value that 5.0 gives it.
func TestNewConnection(t *testing.T) {
	t.Parallel()

	unlimited := Connection{
		ClientID: "c", KeepAlive: time.Minute, ReceiveMaximum: math.MaxUint16, MaximumQoS: ExactlyOnce, Version: V5,
		RetainAvailable: true, WildcardSubscriptions: true, SubscriptionIdentifiers: true, SharedSubscriptions: true,
	}
	unlimited311 := unlimited
	unlimited311.Version = V311
	unlimited311.SubscriptionIdentifiers = false
	unlimited311.SessionPresent = true

	user := []UserProperty{{Key: "k", Value: "v"}}

	tests := []struct {
		name   string
		answer *packet.ConnAck
		want   Connection
	}{
		{"5.0 without properties", &packet.ConnAck{}, unlimited},
		{"3.1.1", &packet.ConnAck{SessionPresent: true}, unlimited311},
		{
			"5.0 with every property", &packet.ConnAck{Properties: &packet.Properties{
				AssignedClientIdentifier: "chosen", ReasonString: "hello", ResponseInformation: "base", ServerReference: "other",
				UserProperties: user, ServerKeepAlive: new(uint16(0)), MaximumPacketSize: 1, ReceiveMaximum: 2,
				TopicAliasMaximum: 3, MaximumQoS: new(AtMostOnce), RetainAvailable: new(false),
				WildcardSubscriptionAvailable: new(false), SubscriptionIdentifiersAvailable: new(false),
				SharedSubscriptionAvailable: new(false),
			}}, Connection{
				ClientID: "chosen", Reason: "hello", ResponseInformation: "base", ServerReference: "other",
				UserProperties: user, MaximumPacketSize: 1, ReceiveMaximum: 2, TopicAliasMaximum: 3, Version: V5,
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			connect := &packet.Connect{ClientID: "c", KeepAlive: 60, Version: test.want.Version}
			assert.Equal(t, test.want, newConnection(connect, test.answer))
		})
	}
}
