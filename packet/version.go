// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package packet

import "strconv"

// Version is a version of MQTT, as the protocol level that a CONNECT packet names.
type Version byte

// The versions of MQTT that this package reads and writes.
const (
	// V311 is MQTT 3.1.1.
	V311 Version = 4
	// V5 is MQTT 5.0.
	V5 Version = 5
)

// String returns the version as its specification writes it.
//
// Returns:
//   - string: the version, such as "5.0".
func (v Version) String() string {
	switch v {
	case V311:
		return "3.1.1"
	case V5:
		return "5.0"
	default:
		return "protocol level " + strconv.Itoa(int(v))
	}
}

// supported reports whether the package reads and writes the version.
//
// Returns:
//   - bool: true for [V311] and [V5].
func (v Version) supported() bool {
	return v == V311 || v == V5
}
