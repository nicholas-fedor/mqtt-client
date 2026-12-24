// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package packet

import (
	"fmt"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// reasonTable is the table of reason codes in section 2.4 of the 5.0 specification.
var reasonTable = map[ReasonCode]struct {
	name    string
	packets []string
}{
	0x00: {
		"Success",
		[]string{"CONNACK", "PUBACK", "PUBREC", "PUBREL", "PUBCOMP", "SUBACK", "UNSUBACK", "DISCONNECT", "AUTH"},
	},
	0x01: {"Granted QoS 1", []string{"SUBACK"}},
	0x02: {"Granted QoS 2", []string{"SUBACK"}},
	0x04: {"Disconnect with Will Message", []string{"DISCONNECT"}},
	0x10: {"No matching subscribers", []string{"PUBACK", "PUBREC"}},
	0x11: {"No subscription existed", []string{"UNSUBACK"}},
	0x18: {"Continue authentication", []string{"AUTH"}},
	0x19: {"Re-authenticate", []string{"AUTH"}},
	0x80: {"Unspecified error", []string{"CONNACK", "PUBACK", "PUBREC", "SUBACK", "UNSUBACK", "DISCONNECT"}},
	0x81: {"Malformed Packet", []string{"CONNACK", "DISCONNECT"}},
	0x82: {"Protocol Error", []string{"CONNACK", "DISCONNECT"}},
	0x83: {"Implementation specific error", []string{"CONNACK", "PUBACK", "PUBREC", "SUBACK", "UNSUBACK", "DISCONNECT"}},
	0x84: {"Unsupported Protocol Version", []string{"CONNACK"}},
	0x85: {"Client Identifier not valid", []string{"CONNACK"}},
	0x86: {"Bad User Name or Password", []string{"CONNACK"}},
	0x87: {"Not authorized", []string{"CONNACK", "PUBACK", "PUBREC", "SUBACK", "UNSUBACK", "DISCONNECT"}},
	0x88: {"Server unavailable", []string{"CONNACK"}},
	0x89: {"Server busy", []string{"CONNACK", "DISCONNECT"}},
	0x8A: {"Banned", []string{"CONNACK"}},
	0x8B: {"Server shutting down", []string{"DISCONNECT"}},
	0x8C: {"Bad authentication method", []string{"CONNACK", "DISCONNECT"}},
	0x8D: {"Keep Alive timeout", []string{"DISCONNECT"}},
	0x8E: {"Session taken over", []string{"DISCONNECT"}},
	0x8F: {"Topic Filter invalid", []string{"SUBACK", "UNSUBACK", "DISCONNECT"}},
	0x90: {"Topic Name invalid", []string{"CONNACK", "PUBACK", "PUBREC", "DISCONNECT"}},
	0x91: {"Packet Identifier in use", []string{"PUBACK", "PUBREC", "SUBACK", "UNSUBACK"}},
	0x92: {"Packet Identifier not found", []string{"PUBREL", "PUBCOMP"}},
	0x93: {"Receive Maximum exceeded", []string{"DISCONNECT"}},
	0x94: {"Topic Alias invalid", []string{"DISCONNECT"}},
	0x95: {"Packet too large", []string{"CONNACK", "DISCONNECT"}},
	0x96: {"Message rate too high", []string{"DISCONNECT"}},
	0x97: {"Quota exceeded", []string{"CONNACK", "PUBACK", "PUBREC", "SUBACK", "DISCONNECT"}},
	0x98: {"Administrative action", []string{"DISCONNECT"}},
	0x99: {"Payload format invalid", []string{"CONNACK", "PUBACK", "PUBREC", "DISCONNECT"}},
	0x9A: {"Retain not supported", []string{"CONNACK", "DISCONNECT"}},
	0x9B: {"QoS not supported", []string{"CONNACK", "DISCONNECT"}},
	0x9C: {"Use another server", []string{"CONNACK", "DISCONNECT"}},
	0x9D: {"Server moved", []string{"CONNACK", "DISCONNECT"}},
	0x9E: {"Shared Subscriptions not supported", []string{"SUBACK", "DISCONNECT"}},
	0x9F: {"Connection rate exceeded", []string{"CONNACK", "DISCONNECT"}},
	0xA0: {"Maximum connect time", []string{"DISCONNECT"}},
	0xA1: {"Subscription Identifiers not supported", []string{"SUBACK", "DISCONNECT"}},
	0xA2: {"Wildcard Subscriptions not supported", []string{"SUBACK", "DISCONNECT"}},
}

// withReason returns a packet that holds a reason code.
func withReason(kind string, code ReasonCode) Packet {
	switch kind {
	case "CONNACK":
		return &ConnAck{ReasonCode: code}
	case "PUBACK":
		return &PubAck{PacketID: 1, ReasonCode: code}
	case "PUBREC":
		return &PubRec{PacketID: 1, ReasonCode: code}
	case "PUBREL":
		return &PubRel{PacketID: 1, ReasonCode: code}
	case "PUBCOMP":
		return &PubComp{PacketID: 1, ReasonCode: code}
	case "SUBACK":
		return &SubAck{PacketID: 1, ReasonCodes: []ReasonCode{code}}
	case "UNSUBACK":
		return &UnsubAck{PacketID: 1, ReasonCodes: []ReasonCode{code}}
	case "DISCONNECT":
		return &Disconnect{ReasonCode: code}
	case "AUTH":
		return &Auth{ReasonCode: code, Properties: &Properties{AuthenticationMethod: "m"}}
	default:
		return nil
	}
}

// TestReasonCodePackets writes and reads every value in every packet that has a reason code. Writing
// takes the codes of the table only, MQTT-3.4.2-1, MQTT-3.5.2-1, MQTT-3.6.2-1, MQTT-3.7.2-1,
// MQTT-3.14.2-1 and MQTT-3.15.2-1. Reading also takes every failure.
func TestReasonCodePackets(t *testing.T) {
	t.Parallel()

	for value := range 256 {
		code := ReasonCode(value)

		for _, kind := range reasonTable[Success].packets {
			want := withReason(kind, code)
			listed := slices.Contains(reasonTable[code].packets, kind)

			encoded, err := Append(nil, V5, want)
			if listed {
				require.NoError(t, err, "%s in %s", code, kind)
			} else {
				require.ErrorIs(t, err, ErrProtocol, "%s in %s", code, kind)

				// The code is put in the place of one that can be written.
				encoded, err = Append(nil, V5, withReason(kind, kindFailure(kind)))
				require.NoError(t, err)

				encoded[slices.Index(encoded, byte(kindFailure(kind)))] = byte(code)
			}

			got, err := readOne(encoded, V5)
			if listed || code.IsError() {
				require.NoError(t, err, "%s in %s", code, kind)
				assert.Equal(t, want, got)
			} else {
				require.ErrorIs(t, err, ErrProtocol, "%s in %s", code, kind)
			}
		}
	}
}

// kindFailure returns a code that a packet can hold and that appears nowhere else in its bytes.
func kindFailure(kind string) ReasonCode {
	switch kind {
	case "PUBREL", "PUBCOMP":
		return PacketIdentifierNotFound
	case "AUTH":
		return ContinueAuthentication
	default:
		return NotAuthorized
	}
}

// TestReasonCodesOf311 proves that 3.1.1 packets hold only the codes that 3.1.1 has.
func TestReasonCodesOf311(t *testing.T) {
	t.Parallel()

	allowed := map[string][]ReasonCode{
		"CONNACK": {
			Success, UnsupportedProtocolVersion, ClientIdentifierNotValid, BadUserNameOrPassword, NotAuthorized,
			ServerUnavailable,
		},
		"PUBACK": {Success}, "PUBREC": {Success}, "PUBREL": {Success}, "PUBCOMP": {Success},
		"SUBACK": {GrantedQoS0, GrantedQoS1, GrantedQoS2, UnspecifiedError}, "UNSUBACK": {}, "DISCONNECT": {Success},
	}

	for kind, codes := range allowed {
		for code, reason := range reasonTable {
			if !slices.Contains(reason.packets, kind) {
				continue
			}

			_, err := Append(nil, V311, withReason(kind, code))
			if slices.Contains(codes, code) {
				require.NoError(t, err, "%s in %s", code, kind)
			} else {
				require.ErrorIs(t, err, ErrUnsupported, "%s in %s", code, kind)
			}
		}
	}
}

// TestReasonCodeNames checks the name and the kind of every value.
func TestReasonCodeNames(t *testing.T) {
	t.Parallel()

	for value := range 256 {
		code := ReasonCode(value)
		assert.Equal(t, value >= 0x80, code.IsError())

		if reason, known := reasonTable[code]; known {
			assert.Equal(t, fmt.Sprintf("%s (0x%02X)", reason.name, value), code.String())
		} else {
			assert.Equal(t, fmt.Sprintf("reason code 0x%02X", value), code.String())
		}
	}
}
