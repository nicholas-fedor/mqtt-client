// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtttest

import (
	"testing"
	"testing/synctest"

	"github.com/nicholas-fedor/mqtt-client/packet"
)

// TestConnAccept proves the usual answer to each packet of a client.
func TestConnAccept(t *testing.T) {
	t.Parallel()

	// publish returns a message of the client at a QoS.
	publish := func(qos packet.QoS) *packet.Publish { return &packet.Publish{Topic: "a", QoS: qos, PacketID: 7} }
	subscribe := &packet.Subscribe{PacketID: 7, Subscriptions: []packet.Subscription{
		{Filter: "a", QoS: packet.ExactlyOnce}, {Filter: "b", QoS: packet.AtMostOnce},
	}}
	granted := &packet.SubAck{PacketID: 7, ReasonCodes: []packet.ReasonCode{packet.GrantedQoS2, packet.GrantedQoS0}}
	unsubscribe := &packet.Unsubscribe{PacketID: 7, Filters: []string{"a", "b"}}
	done := []packet.ReasonCode{packet.Success, packet.Success}

	// Each case has a packet of the client and the answer. Without one, the answer to the next packet comes first.
	for name, test := range map[string]struct {
		// sent is the packet, and want the answer or nil.
		sent, want packet.Packet
		// version is the version of the connection.
		version packet.Version
	}{
		"QoS 0":               {&packet.Publish{Topic: "a"}, nil, packet.V5},
		"QoS 1":               {publish(1), &packet.PubAck{PacketID: 7}, packet.V5},
		"QoS 2":               {publish(2), &packet.PubRec{PacketID: 7}, packet.V5},
		"PUBREL":              {&packet.PubRel{PacketID: 7}, &packet.PubComp{PacketID: 7}, packet.V311},
		"PUBREC":              {&packet.PubRec{PacketID: 7}, &packet.PubRel{PacketID: 7}, packet.V311},
		"PUBREC with a fault": {&packet.PubRec{PacketID: 7, ReasonCode: packet.NotAuthorized}, nil, packet.V5},
		"PUBACK":              {&packet.PubAck{PacketID: 7}, nil, packet.V5},
		"PUBCOMP":             {&packet.PubComp{PacketID: 7}, nil, packet.V5},
		"SUBSCRIBE":           {subscribe, granted, packet.V5},
		"UNSUBSCRIBE":         {unsubscribe, &packet.UnsubAck{PacketID: 7, ReasonCodes: done}, packet.V5},
		"UNSUBSCRIBE, 3.1.1":  {unsubscribe, &packet.UnsubAck{PacketID: 7}, packet.V311},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				client := join(t, NewBroker(t), test.version).login()
				client.send(test.sent)

				if test.want != nil {
					client.expect(test.want)
				}

				client.send(&packet.PingReq{})
				client.expect(&packet.PingResp{})
			})
		})
	}
}

// TestConnAcceptConnect proves that a client without a client identifier gets one of its own, unless the version cannot
// tell it.
func TestConnAcceptConnect(t *testing.T) {
	t.Parallel()

	// assigned returns the answer that gives the client an identifier.
	assigned := func(id string) *packet.ConnAck {
		return &packet.ConnAck{Properties: &packet.Properties{AssignedClientIdentifier: id}}
	}

	// Each case has a client and the answer to it.
	for name, test := range map[string]struct {
		// want is the answer.
		want *packet.ConnAck
		// id is the client identifier.
		id string
		// earlier is the number of connections before this one.
		earlier int
		// version is the version of the connection.
		version packet.Version
	}{
		"first without an identifier":  {assigned("client-1"), "", 0, packet.V5},
		"fourth without an identifier": {assigned("client-4"), "", 3, packet.V5},
		"with an identifier":           {&packet.ConnAck{}, "own", 0, packet.V5},
		"3.1.1 without an identifier":  {&packet.ConnAck{}, "", 0, packet.V311},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				broker := NewBroker(t)

				for range test.earlier {
					join(t, broker, packet.V5).login()
				}

				client := join(t, broker, test.version)
				clean := test.version == packet.V311 // Only 3.1.1 demands it.
				client.send(&packet.Connect{Version: test.version, ClientID: test.id, CleanStart: clean})
				client.expect(test.want)
			})
		})
	}
}

// TestConnAcceptMethod proves that the usual answer names the authentication method of the client [MQTT-4.12.0-5].
func TestConnAcceptMethod(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		client := join(t, NewBroker(t), packet.V5)
		method := &packet.Properties{AuthenticationMethod: "SCRAM-SHA-256"}

		client.send(&packet.Connect{Version: packet.V5, ClientID: "id", Properties: method})
		client.expect(&packet.ConnAck{Properties: method})
	})
}
