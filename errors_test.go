// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/nicholas-fedor/mqtt-client/packet"
)

// TestReasonErrorText proves that the text names what the broker refused and why.
func TestReasonErrorText(t *testing.T) {
	t.Parallel()

	tests := []struct {
		want string
		err  ReasonError
	}{
		{
			"broker refused the connection: Banned (0x8A)",
			ReasonError{Packet: packet.TypeConnAck, Code: packet.Banned},
		},
		{
			`broker ended the connection: Server moved (0x9D): "bye\nnow", use "other\x1b"`,
			ReasonError{
				Packet: packet.TypeDisconnect, Code: packet.ServerMoved, Reason: "bye\nnow", ServerReference: "other\x1b",
			},
		},
		{
			`broker refused the subscription to "a/#": Not authorized (0x87)`,
			ReasonError{Packet: packet.TypeSubAck, Code: packet.NotAuthorized, Subject: "a/#"},
		},
		{
			`broker refused to end the subscription to "a/#": Not authorized (0x87)`,
			ReasonError{Packet: packet.TypeUnsubAck, Code: packet.NotAuthorized, Subject: "a/#"},
		},
		{
			`broker refused the message for "a\nb": Quota exceeded (0x97): "later"`,
			ReasonError{Packet: packet.TypePubRec, Code: packet.QuotaExceeded, Subject: "a\nb", Reason: "later"},
		},
	}

	for _, test := range tests {
		t.Run(test.want, func(t *testing.T) {
			t.Parallel()
			assert.EqualError(t, &test.err, test.want)
		})
	}
}
