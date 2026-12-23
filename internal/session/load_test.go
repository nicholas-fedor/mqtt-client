// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package session

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/nicholas-fedor/mqtt-client/packet"
)

// TestLoad proves that a stored message keeps everything through a restart, and that its failure is
// reported because no call waits for it.
func TestLoad(t *testing.T) {
	t.Parallel()

	rig := connected(t, func(*Terms) {})
	publish := &packet.Publish{
		Topic: "a", Payload: []byte("payload"), QoS: packet.AtLeastOnce, Retain: true, Properties: &packet.Properties{
			MessageExpiryInterval: new(uint32(10)), ContentType: "text", CorrelationData: []byte{1},
			UserProperties: []packet.UserProperty{{Key: "k", Value: "v"}}, PayloadFormat: packet.FormatUTF8,
		},
	}

	rig.Publish(publish, rig.now)
	rig.next()

	next := rig.restart()
	assert.Equal(t, "c", next.ClientID())

	next.now = next.now.Add(4 * time.Second)
	next.begin()

	want := *publish
	want.Duplicate = true
	want.PacketID = 1
	want.Properties.MessageExpiryInterval = new(uint32(6))
	next.expect(&want)

	next.publish("b", packet.AtLeastOnce)
	next.expect(message("b", packet.AtLeastOnce, 2))

	next.handle(&packet.PubAck{PacketID: 1, ReasonCode: packet.QuotaExceeded})
	require.Len(t, next.reports, 1)
	require.ErrorIs(t, next.reports[0], errRefused)
}

// TestLoadRefusesDamage proves that a record of another origin is an error and not a smaller session.
func TestLoadRefusesDamage(t *testing.T) {
	t.Parallel()

	rig := connected(t, func(*Terms) {})
	rig.publish("a", packet.AtLeastOnce)
	rig.publish("a", packet.ExactlyOnce)
	rig.Subscribe(subscribeTo(0, "a"))
	rig.next()
	rig.handle(&packet.SubAck{PacketID: 1, ReasonCodes: []packet.ReasonCode{0}})
	rig.next()

	atLeastOnce, subscribed := rig.records["message/2"], rig.records["subscription/a"]
	released := append([]byte{recordVersion, byte(stageReleased)}, atLeastOnce[2:]...)

	for name, record := range map[string]struct {
		key     string
		content []byte
	}{
		"empty":                     {"client", nil},
		"unknown version":           {"client", []byte{9}},
		"unknown kind":              {"other/1", []byte{recordVersion}},
		"identifier 0":              {"message/0", atLeastOnce},
		"identifier out of range":   {"message/65536", atLeastOnce},
		"no identifier":             {"delivery/", []byte{recordVersion}},
		"short message":             {"message/1", atLeastOnce[:10]},
		"message without a packet":  {"message/1", atLeastOnce[:18]},
		"message with a SUBSCRIBE":  {"message/1", append(atLeastOnce[:18:18], subscribed[2:]...)},
		"released at QoS 1":         {"message/1", released},
		"short subscription":        {"subscription/a", []byte{recordVersion}},
		"truncated subscription":    {"subscription/a", subscribed[:5]},
		"other subscription filter": {"subscription/b", subscribed},
	} {
		session := New(rig.hooks(), queueLimit, true)
		require.ErrorIs(t, session.Load(map[string][]byte{record.key: record.content}), ErrRecord, name)
	}
}
