// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nicholas-fedor/mqtt-client/internal/supervisor"
	"github.com/nicholas-fedor/mqtt-client/internal/wire"
	"github.com/nicholas-fedor/mqtt-client/packet"
)

// TestConfigConnect proves that each option reaches the CONNECT packet.
func TestConfigConnect(t *testing.T) {
	t.Parallel()

	message := Message{Topic: "gone", Payload: []byte("w"), QoS: AtLeastOnce, Retain: true}
	name := func(version, flags byte, keepAlive int) []byte {
		return append(append(wire.Data("MQTT"), version, flags), wire.U16(keepAlive)...)
	}

	limits := Config{
		KeepAlive: 1001 * time.Millisecond, MaximumPacketSize: 1000, OmitProblemInformation: true, ReceiveMaximum: 5,
		InboundTopicAliases: 6,
	}

	tests := []struct {
		name    string
		want    []byte
		config  Config
		version Version
	}{
		{
			"limits", wire.Packet(
				0x10, name(5, 2, 2), wire.Properties(
					[]byte{0x17, 0}, wire.Property(0x21, wire.U16(5)), wire.Property(0x22, wire.U16(6)),
					wire.Property(0x27, wire.U32(1000)),
				), wire.Data("c"),
			), limits, V5,
		},
		{
			"limits in 3.1.1", wire.Packet(0x10, name(4, 2, 2), wire.Data("c")), limits, V311,
		},
		{
			"session expiry", wire.Packet(
				0x10, name(5, 0, 60), wire.Properties(sessionExpiry(2), receiveMaximum), wire.Data("c"),
			), Config{SessionExpiry: 1001 * time.Millisecond}, V5,
		},
		{
			"session without an expiry", wire.Packet(
				0x10, name(5, 0, 60), wire.Properties(sessionExpiry(math.MaxUint32), receiveMaximum), wire.Data("c"),
			), Config{SessionExpiry: Forever}, V5,
		},
		{
			"session expiry in 3.1.1", wire.Packet(0x10, name(4, 0, 60), wire.Data("c")),
			Config{SessionExpiry: time.Second},
			V311,
		},
		{
			"requests", wire.Packet(
				0x10, name(5, 2, 0), wire.Properties(
					wire.Property(0x15, wire.Data("STUB")), []byte{0x19, 1}, receiveMaximum, wire.Pair("k", "v"),
				), wire.Data("c"),
			), Config{
				KeepAlive: NoKeepAlive, RequestResponseInformation: true, Authenticator: new(stubAuthenticator),
				UserProperties: []UserProperty{{Key: "k", Value: "v"}},
			}, V5,
		},
		{
			"will", wire.Packet(
				0x10, name(5, 0xEE, 60), wire.Properties(receiveMaximum), wire.Data("c"), wire.Properties(),
				wire.Data("gone"), wire.Data("w"), wire.Data("u"), wire.Data("p"),
			), Config{Will: &Will{Message: message}, Username: "u", Password: []byte("p")}, V5,
		},
		{
			"will with a delay", wire.Packet(
				0x10, name(5, 0x2E, 60), wire.Properties(receiveMaximum), wire.Data("c"),
				wire.Properties(wire.Property(0x18, wire.U32(2))), wire.Data("gone"), wire.Data("w"),
			), Config{Will: &Will{Message: message, Delay: 1500 * time.Millisecond}}, V5,
		},
		{
			"will in 3.1.1", wire.Packet(
				0x10, name(4, 0xAE, 60), wire.Data("c"), wire.Data("gone"), wire.Data("w"), wire.Data("u"),
			), Config{Will: &Will{Message: message}, Username: "u"}, V311,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			test.config.Address = "broker"
			test.config.ClientID = "c"

			client, err := New(test.config)
			require.NoError(t, err)

			credentials, err := client.config.Credentials(t.Context())
			require.NoError(t, err)

			request := supervisor.Request{ClientID: "c", Version: test.version}
			encoded, err := packet.Append(nil, test.version, client.config.connect(request, credentials))
			require.NoError(t, err)
			assert.Equal(t, test.want, encoded)
		})
	}
}

// TestWillPacket proves that the will carries its properties and a delay of any length.
func TestWillPacket(t *testing.T) {
	t.Parallel()

	will := Will{Topic: "t", ContentType: "text/plain", Delay: math.MaxInt64}
	assert.Equal(
		t,
		&packet.Properties{ContentType: "text/plain", WillDelayInterval: math.MaxUint32},
		will.packet().Properties,
	)
}

// TestConfigDiscard proves that a connection that discards the session makes a clean start and has no will.
func TestConfigDiscard(t *testing.T) {
	t.Parallel()

	config := Config{SessionExpiry: time.Minute, Will: &Will{Topic: "w"}}
	request := supervisor.Request{ClientID: "c", Version: V5, Discard: true}

	assert.Equal(t, &packet.Connect{
		Properties: new(packet.Properties), ClientID: "c", Version: V5, CleanStart: true,
	}, config.connect(request, Credentials{}))
}

// TestConfigVersions proves that the client prefers 5.0, and that it keeps to the version of the configuration.
func TestConfigVersions(t *testing.T) {
	t.Parallel()

	assert.Equal(t, []Version{V5, V311}, new(Config).versions())
	assert.Equal(t, []Version{V311}, (&Config{Version: V311}).versions())
}
