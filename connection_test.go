// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/nicholas-fedor/mqtt-client/internal/session"
	"github.com/nicholas-fedor/mqtt-client/internal/supervisor"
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
	unlimited311.SessionExpiry = Forever

	asked := unlimited
	asked.SessionExpiry = 5 * time.Second

	user := []UserProperty{{Key: "k", Value: "v"}}

	tests := []struct {
		name   string
		answer *packet.ConnAck
		want   Connection
	}{
		{"5.0 without properties", &packet.ConnAck{}, asked},
		{"3.1.1", &packet.ConnAck{SessionPresent: true}, unlimited311},
		{
			"5.0 with every property", &packet.ConnAck{Properties: &packet.Properties{
				ReasonString: "hello", ResponseInformation: "base", ServerReference: "other",
				UserProperties: user, ServerKeepAlive: new(uint16(0)), MaximumPacketSize: 1, ReceiveMaximum: 2,
				TopicAliasMaximum: 3, MaximumQoS: new(AtMostOnce), RetainAvailable: new(false),
				WildcardSubscriptionAvailable: new(false), SubscriptionIdentifiersAvailable: new(false),
				SharedSubscriptionAvailable: new(false), SessionExpiryInterval: new(uint32(0)),
			}}, Connection{
				ClientID: "c", Reason: "hello", ResponseInformation: "base", ServerReference: "other",
				UserProperties: user, MaximumPacketSize: 1, ReceiveMaximum: 2, TopicAliasMaximum: 3, Version: V5,
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			connect := &packet.Connect{
				ClientID: "c", KeepAlive: 60, Version: test.want.Version, Properties: new(packet.Properties),
			}
			if connect.Version == V5 {
				connect.Properties.SessionExpiryInterval = new(uint32(5))
			}
			assert.Equal(t, test.want, newConnection(&supervisor.Admission{
				Connect: connect, Answer: test.answer, ClientID: "c",
			}))
		})
	}
}

// TestConnectionTerms proves what the session learns about a connection.
func TestConnectionTerms(t *testing.T) {
	t.Parallel()

	limited := Connection{
		ClientID: "c", MaximumPacketSize: 1, ReceiveMaximum: 2, TopicAliasMaximum: 3, MaximumQoS: AtLeastOnce, Version: V5,
		SessionPresent: true, SessionExpiry: time.Second,
	}

	connect := &packet.Connect{Properties: &packet.Properties{ReceiveMaximum: 5, TopicAliasMaximum: 6}}

	assert.Equal(t, session.Terms{
		ClientID: "c", MaximumPacketSize: 1, SendMaximum: 2, SendAliases: 3, ReceiveMaximum: 5, ReceiveAliases: 6,
		MaximumQoS: AtLeastOnce, Version: V5, Lasting: true, Present: true,
	}, limited.terms(connect, &Config{OutboundTopicAliases: 4}))
	assert.Equal(t, uint16(2), limited.terms(connect, &Config{OutboundTopicAliases: 2}).SendAliases)

	open := Connection{
		RetainAvailable: true, WildcardSubscriptions: true, SubscriptionIdentifiers: true, SharedSubscriptions: true,
	}

	assert.Equal(t, session.Terms{
		Retain: true, Wildcards: true, Identifiers: true, Shared: true,
	}, open.terms(&packet.Connect{CleanStart: true, Properties: new(packet.Properties)}, &Config{OutboundTopicAliases: 1}))
}

// TestConnectionSendMaximum proves how many messages can be under way, for what the broker tells and what the
// application sets.
func TestConnectionSendMaximum(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		// version is the version of the connection.
		version Version
		// broker is the limit of the broker, and config that of the application.
		broker, config uint16
		// want is the limit that counts.
		want uint16
	}{
		{V5, 100, 0, 100},
		{V5, 100, 50, 50},
		{V5, 100, 200, 100},
		{V5, math.MaxUint16, 0, math.MaxUint16},
		{V311, math.MaxUint16, 0, 20},
		{V311, math.MaxUint16, 200, 200},
	} {
		connection := Connection{Version: test.version, ReceiveMaximum: test.broker}
		connect := &packet.Connect{Properties: new(packet.Properties)}
		assert.Equal(t, test.want, connection.terms(connect, &Config{SendMaximum: test.config}).SendMaximum, "%+v", test)
	}
}
