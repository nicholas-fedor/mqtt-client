// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import "github.com/nicholas-fedor/mqtt-client/packet"

// QoS is a level of Quality of Service.
type QoS = packet.QoS

// Version is a version of MQTT.
type Version = packet.Version

// ReasonCode is the result of an operation. The packet package has a constant for each.
type ReasonCode = packet.ReasonCode

// UserProperty is a name and a value whose meaning is up to the application. Only 5.0 has them.
type UserProperty = packet.UserProperty

// Secret is a password. Printing, logging or marshaling it shows a placeholder.
type Secret = packet.Secret

// The levels of Quality of Service.
const (
	// AtMostOnce is QoS 0. The message can be lost.
	AtMostOnce = packet.AtMostOnce
	// AtLeastOnce is QoS 1. The message arrives, and can arrive more than once.
	AtLeastOnce = packet.AtLeastOnce
	// ExactlyOnce is QoS 2. The message arrives once.
	ExactlyOnce = packet.ExactlyOnce
)

// The versions of MQTT.
const (
	// V311 is MQTT 3.1.1.
	V311 = packet.V311
	// V5 is MQTT 5.0.
	V5 = packet.V5
)
