// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package packet

import (
	"testing"

	wire "github.com/nicholas-fedor/mqtt-client/internal/mqtttest"
)

// subscribeExchanges returns SUBSCRIBE and SUBACK packets and their bytes.
func subscribeExchanges() []exchange {
	reason, reasonBytes := reasonProperties()

	return []exchange{
		{
			name: "SUBSCRIBE 5.0", version: V5,
			packet: &Subscribe{
				PacketID: 10, Properties: &Properties{SubscriptionIdentifiers: []uint32{128}},
				Subscriptions: []Subscription{
					{Filter: "a/+/#", QoS: ExactlyOnce, NoLocal: true, RetainHandling: DoNotSendRetained},
					{Filter: "$share/g/b", QoS: AtLeastOnce, RetainAsPublished: true},
				},
			},
			bytes: wire.Packet(0x82, wire.U16(10), wire.Properties([]byte{0x0B, 0x80, 0x01}),
				wire.Data("a/+/#"), []byte{0b0010_0110}, wire.Data("$share/g/b"), []byte{0b0000_1001}),
		},
		{
			name: "SUBSCRIBE 3.1.1", version: V311,
			packet: &Subscribe{PacketID: 10, Subscriptions: []Subscription{
				{Filter: "a/b", QoS: AtLeastOnce}, {Filter: "c/d", QoS: ExactlyOnce},
			}},
			bytes: wire.Packet(0x82, wire.U16(10), wire.Data("a/b"), []byte{1}, wire.Data("c/d"), []byte{2}),
		},
		{
			name: "SUBACK 5.0", version: V5,
			packet: &SubAck{PacketID: 10, Properties: reason, ReasonCodes: []ReasonCode{
				GrantedQoS0, GrantedQoS1, GrantedQoS2, WildcardSubscriptionsNotSupported,
			}},
			bytes: wire.Packet(0x90, wire.U16(10), reasonBytes, []byte{0, 1, 2, 0xA2}),
		},
		{
			name: "SUBACK 3.1.1", version: V311,
			packet: &SubAck{PacketID: 10, ReasonCodes: []ReasonCode{2, 0x80}},
			bytes:  []byte{0x90, 4, 0, 10, 2, 0x80},
		},
	}
}

// TestSubscribe writes and reads each form of a SUBSCRIBE and a SUBACK packet.
func TestSubscribe(t *testing.T) {
	t.Parallel()

	testExchanges(t, subscribeExchanges())
}

// TestSubscribeRefusedOnRead proves that a SUBSCRIBE or a SUBACK packet that breaks a rule is refused.
func TestSubscribeRefusedOnRead(t *testing.T) {
	t.Parallel()

	testRefusedBytes(t, []refusedBytes{
		{"SUBSCRIBE without a filter [MQTT-3.8.3-2]", ErrProtocol, wire.Packet(0x82, wire.U16(1), []byte{0}), V5},
		{"SUBSCRIBE without options", ErrMalformed, wire.Packet(0x82, wire.U16(1), wire.Data("a")), V311},
		{"SUBSCRIBE at QoS 3", ErrProtocol, wire.Packet(0x82, wire.U16(1), []byte{0}, wire.Data("a"), []byte{3}), V5},
		{"retain handling 3", ErrProtocol, wire.Packet(0x82, wire.U16(1), []byte{0}, wire.Data("a"), []byte{0x30}), V5},
		{
			"reserved options [MQTT-3.8.3-5]", ErrMalformed,
			wire.Packet(0x82, wire.U16(1), []byte{0}, wire.Data("a"), []byte{0x40}), V5,
		},
		{
			"options of 5.0 in 3.1.1 [MQTT-3-8.3-4]",
			ErrMalformed,
			wire.Packet(0x82, wire.U16(1), wire.Data("a"), []byte{4}),
			V311,
		},
		{
			"no local on a shared subscription [MQTT-3.8.3-4]", ErrProtocol,
			wire.Packet(0x82, wire.U16(1), []byte{0}, wire.Data("$share/g/a"), []byte{4}), V5,
		},
		{"topic filter empty [MQTT-4.7.3-1]", ErrMalformed, wire.Packet(0x82, wire.U16(1), wire.Data(""), []byte{0}), V311},
		{
			"SUBSCRIBE with packet identifier 0 [MQTT-2.3.1-1]", ErrProtocol,
			wire.Packet(0x82, wire.U16(0), wire.Data("a"), []byte{0}), V311,
		},
		{"SUBACK with an unknown success", ErrProtocol, []byte{0x90, 3, 0, 1, 3}, V311},
		{"SUBACK without a reason code [MQTT-3.8.4-6]", ErrProtocol, []byte{0x90, 3, 0, 1, 0}, V5},
		{"SUBACK without a reason code in 3.1.1 [MQTT-3.8.4-5]", ErrProtocol, []byte{0x90, 2, 0, 1}, V311},
	})
}

// TestSubscribeRefusedOnWrite proves that a SUBSCRIBE or a SUBACK packet that breaks a rule is not written.
func TestSubscribeRefusedOnWrite(t *testing.T) {
	t.Parallel()

	testRefusedPackets(t, []refusedPacket{
		{"SUBSCRIBE without a filter [MQTT-3.8.3-2]", ErrProtocol, &Subscribe{PacketID: 1}, V5},
		{
			"subscription at QoS 3", ErrProtocol,
			&Subscribe{PacketID: 1, Subscriptions: []Subscription{{Filter: "a", QoS: 3}}}, V5,
		},
		{
			"retain handling 3", ErrProtocol,
			&Subscribe{PacketID: 1, Subscriptions: []Subscription{{Filter: "a", RetainHandling: 3}}}, V5,
		},
		{
			"no local on a shared subscription [MQTT-3.8.3-4]", ErrProtocol,
			&Subscribe{PacketID: 1, Subscriptions: []Subscription{{Filter: "$share/g/a", NoLocal: true}}}, V5,
		},
		{
			"subscription options in 3.1.1", ErrUnsupported,
			&Subscribe{PacketID: 1, Subscriptions: []Subscription{{Filter: "a", NoLocal: true}}}, V311,
		},
		{
			"topic filter with a bad wildcard [MQTT-4.7.1-1]", ErrMalformed,
			&Subscribe{PacketID: 1, Subscriptions: []Subscription{{Filter: "#/a"}}}, V5,
		},
		{
			"topic filter not UTF-8 [MQTT-3.8.3-1]", ErrMalformed,
			&Subscribe{PacketID: 1, Subscriptions: []Subscription{{Filter: "\xff"}}}, V5,
		},
		{
			"SUBSCRIBE without a packet identifier [MQTT-2.3.1-1]", ErrProtocol,
			&Subscribe{Subscriptions: []Subscription{{Filter: "a"}}}, V311,
		},
		{"SUBACK without a reason code [MQTT-3.8.4-6]", ErrProtocol, &SubAck{PacketID: 1}, V5},
		{"SUBACK without a reason code in 3.1.1 [MQTT-3.8.4-5]", ErrProtocol, &SubAck{PacketID: 1}, V311},
		{
			"refused subscription in 3.1.1", ErrUnsupported,
			&SubAck{PacketID: 1, ReasonCodes: []ReasonCode{NotAuthorized}}, V311,
		},
	})
}
