// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package packet

import "strconv"

// QoS is a level of Quality of Service, which says how hard both sides try to deliver a message.
type QoS byte

// The levels of Quality of Service.
const (
	// AtMostOnce is QoS 0. The message can be lost.
	AtMostOnce QoS = 0
	// AtLeastOnce is QoS 1. The message arrives, and can arrive more than once.
	AtLeastOnce QoS = 1
	// ExactlyOnce is QoS 2. The message arrives once.
	ExactlyOnce QoS = 2
)

// qosMask selects a QoS at the low end of a byte.
const qosMask = 0x03

// String returns the level as the specification writes it.
//
// Returns:
//   - string: the level, such as "QoS 1".
func (q QoS) String() string {
	return "QoS " + strconv.Itoa(int(q))
}
