// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtttest

import (
	"errors"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nicholas-fedor/mqtt-client/packet"
)

// TestCheckDirection proves which side can send each type of packet. Section 2.1.2 of MQTT 5.0 and section 2.2.1 of
// 3.1.1 list it.
func TestCheckDirection(t *testing.T) {
	t.Parallel()

	// Each case has a packet and the sides that can send it. AUTH does not exist in 3.1.1, but there the packet package
	// refuses it already.
	for _, test := range []struct {
		// sent is the packet.
		sent packet.Packet
		// client is true when a client can send it, and broker when a broker can.
		client, broker bool
	}{
		{&packet.Connect{}, true, false},
		{&packet.ConnAck{}, false, true},
		{&packet.Publish{}, true, true},
		{&packet.PubAck{}, true, true},
		{&packet.PubRec{}, true, true},
		{&packet.PubRel{}, true, true},
		{&packet.PubComp{}, true, true},
		{&packet.Subscribe{}, true, false},
		{&packet.SubAck{}, false, true},
		{&packet.Unsubscribe{}, true, false},
		{&packet.UnsubAck{}, false, true},
		{&packet.PingReq{}, true, false},
		{&packet.PingResp{}, false, true},
		{&packet.Disconnect{}, true, true},
		{&packet.Auth{ReasonCode: packet.ContinueAuthentication}, true, true},
	} {
		t.Run(test.sent.Type().String(), func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, test.client, checkClient(test.sent) == nil)
			assert.Equal(t, test.broker, checkBroker(test.sent, packet.V5) == nil)

			// Only this packet has another direction on 3.1.1.
			ends := test.sent.Type() == packet.TypeDisconnect
			assert.Equal(t, test.broker && !ends, checkBroker(test.sent, packet.V311) == nil)

			// Nobody can send a packet to a client before its CONNECT packet.
			require.ErrorIs(t, checkBroker(test.sent, 0), packet.ErrProtocol)
		})
	}
}

// TestCheckContent proves that each side reports what only the other one can send in a packet of both.
func TestCheckContent(t *testing.T) {
	t.Parallel()

	matched := &packet.Publish{Properties: &packet.Properties{SubscriptionIdentifiers: []uint32{1}}}
	moved := &packet.Disconnect{Properties: &packet.Properties{ServerReference: "other.example.com"}}
	lasting := &packet.Disconnect{Properties: &packet.Properties{SessionExpiryInterval: new(uint32(60))}}

	// Each case has the error of the side that cannot send the packet, and that of the other side.
	for name, test := range map[string]struct{ wrong, right error }{
		"subscription identifier [MQTT-3.3.4-6]":  {checkClient(matched), checkBroker(matched, packet.V5)},
		"server reference in section 3.14.2.2.5":  {checkClient(moved), checkBroker(moved, packet.V5)},
		"session expiry interval [MQTT-3.14.2-2]": {checkBroker(lasting, packet.V5), checkClient(lasting)},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			require.ErrorIs(t, test.wrong, packet.ErrProtocol)
			require.NoError(t, test.right)
		})
	}
}

// TestCheckCode proves which side can send each reason code in a packet of both sides.
func TestCheckCode(t *testing.T) {
	t.Parallel()

	// Each case has a packet with a reason code, and the reason codes by the side that can send them.
	for name, test := range map[string]struct {
		// with returns the packet with a reason code.
		with func(code packet.ReasonCode) packet.Packet
		// client, broker and both hold the reason codes of only a client, of only a broker and of both.
		client, broker, both []packet.ReasonCode
	}{
		"DISCONNECT in table 3-10": {
			with:   func(code packet.ReasonCode) packet.Packet { return &packet.Disconnect{ReasonCode: code} },
			client: []packet.ReasonCode{0x04},
			broker: []packet.ReasonCode{
				0x87, 0x89, 0x8B, 0x8D, 0x8E, 0x8F, 0x9A, 0x9B, 0x9C, 0x9D, 0x9E, 0x9F, 0xA0, 0xA1, 0xA2,
			},
			both: []packet.ReasonCode{
				0x00, 0x80, 0x81, 0x82, 0x83, 0x90, 0x93, 0x94, 0x95, 0x96, 0x97, 0x98, 0x99,
			},
		},
		"AUTH in table 3-11": {
			with:   func(code packet.ReasonCode) packet.Packet { return &packet.Auth{ReasonCode: code} },
			client: []packet.ReasonCode{0x19},
			broker: []packet.ReasonCode{0x00},
			both:   []packet.ReasonCode{0x18},
		},
		"PUBACK in table 3-4": {
			with:   func(code packet.ReasonCode) packet.Packet { return &packet.PubAck{ReasonCode: code} },
			client: nil,
			broker: []packet.ReasonCode{0x10},
			both:   []packet.ReasonCode{0x00, 0x80, 0x83, 0x87, 0x90, 0x91, 0x97, 0x99},
		},
		"PUBREC in table 3-5": {
			with:   func(code packet.ReasonCode) packet.Packet { return &packet.PubRec{ReasonCode: code} },
			client: nil,
			broker: []packet.ReasonCode{0x10},
			both:   []packet.ReasonCode{0x00, 0x80, 0x83, 0x87, 0x90, 0x91, 0x97, 0x99},
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			for _, code := range slices.Concat(test.client, test.broker, test.both) {
				message := test.with(code)
				notClient := errors.Is(checkClient(message), packet.ErrProtocol)
				notBroker := errors.Is(checkBroker(message, packet.V5), packet.ErrProtocol)

				assert.Equal(t, slices.Contains(test.broker, code), notClient, "client: %s", code)
				assert.Equal(t, slices.Contains(test.client, code), notBroker, "broker: %s", code)
			}
		})
	}
}
