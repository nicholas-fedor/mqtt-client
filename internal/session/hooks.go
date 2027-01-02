// Copyright (c) Nicholas Fedor 2027 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package session

import "github.com/nicholas-fedor/mqtt-client/packet"

// Refusal returns the error for a refusal by the broker.
//
// It gets the type of the packet with the refusal, the reason code, the topic or the topic filter, and the properties.
// The topic is empty when the refusal concerns the connection. The properties can be nil.
type Refusal func(kind packet.Type, code packet.ReasonCode, subject string, properties *packet.Properties) error

// Hooks holds the functions of the caller. They must not call the session or wait, because they run while it is locked.
type Hooks struct {
	// Refusal returns the error for a refusal by the broker.
	Refusal Refusal
	// Report takes an error that no call waits for.
	Report func(failure error)
}
