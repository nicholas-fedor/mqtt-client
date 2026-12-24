// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package session

import (
	"fmt"

	"github.com/nicholas-fedor/mqtt-client/packet"
)

// Terms holds what the client and the broker agreed on for a connection.
type Terms struct {
	// ClientID is the client identifier.
	ClientID string
	// MaximumPacketSize is the largest packet that the broker accepts, or 0 for any size.
	MaximumPacketSize uint32
	// SendMaximum is how many messages can be sent without an acknowledgement.
	SendMaximum uint16
	// SendAliases is the highest topic alias to send, or 0 for none.
	SendAliases uint16
	// ReceiveMaximum is how many unacknowledged messages the client accepts, or 0 for any number.
	ReceiveMaximum uint16
	// ReceiveAliases is the highest topic alias that the client accepts, or 0 for none.
	ReceiveAliases uint16
	// MaximumQoS is the highest QoS that the broker accepts.
	MaximumQoS packet.QoS
	// Version is the version of the connection.
	Version packet.Version
	// Lasting reports that the session outlives the connection.
	Lasting bool
	// Present reports that the broker resumed the session.
	Present bool
	// Retain reports that the broker retains messages.
	Retain bool
	// Wildcards reports that the broker accepts filters with wildcards.
	Wildcards bool
	// Identifiers reports that the broker accepts subscription identifiers.
	Identifiers bool
	// Shared reports that the broker accepts shared subscriptions.
	Shared bool
}

// typeShift is the position of the packet type in the first byte of a packet.
const typeShift = 4

// Append writes a packet to the end of a slice, unless the version or the broker does not allow it.
//
// Parameters:
//   - dst: the slice to append to. It can be nil.
//   - outgoing: the packet.
//
// Returns:
//   - []byte: the extended slice, or dst as it was after an error.
//   - error: an error that says what is wrong with the packet, or nil.
func (t *Terms) Append(dst []byte, outgoing packet.Packet) ([]byte, error) {
	extended, err := packet.Append(dst, t.Version, outgoing)
	if err != nil {
		return dst, err //nolint:wrapcheck // The error names the packet.
	}

	err = t.check(outgoing)
	if err != nil {
		return dst, err
	}

	size := int64(len(extended) - len(dst))
	if limit := t.MaximumPacketSize; limit != 0 && size > int64(limit) {
		// The type comes from the first byte, because a call of a method would move every packet to the heap.
		kind := packet.Type(extended[len(dst)] >> typeShift)

		return dst, fmt.Errorf(
			"%w: %s of %d bytes for a broker that accepts %d", packet.ErrTooLarge, kind, size, limit,
		)
	}

	return extended, nil
}

// check checks a packet against what the broker supports.
//
// Parameters:
//   - outgoing: the packet.
//
// Returns:
//   - error: a [packet.ErrUnsupported], or nil.
func (t *Terms) check(outgoing packet.Packet) error {
	switch outgoing := outgoing.(type) {
	case *packet.Publish:
		return t.checkPublish(outgoing)
	case *packet.Subscribe:
		return t.checkSubscribe(outgoing)
	default:
		return nil
	}
}

// checkFilter checks a topic filter against what the broker supports.
//
// Parameters:
//   - filter: the topic filter.
//
// Returns:
//   - error: a [packet.ErrUnsupported], or nil.
func (t *Terms) checkFilter(filter string) error {
	share, rest := packet.SplitShare(filter)

	switch {
	case share != "" && !t.Shared:
		return fmt.Errorf("%w by the broker: shared subscriptions", packet.ErrUnsupported)
	case !t.Wildcards && packet.HasWildcard(rest):
		return fmt.Errorf("%w by the broker: wildcards", packet.ErrUnsupported)
	default:
		return nil
	}
}

// checkPublish checks a message against what the broker supports.
//
// Parameters:
//   - publish: the message.
//
// Returns:
//   - error: a [packet.ErrUnsupported], or nil.
func (t *Terms) checkPublish(publish *packet.Publish) error {
	switch {
	case publish.QoS > t.MaximumQoS:
		return fmt.Errorf("%w by the broker: %s", packet.ErrUnsupported, publish.QoS)
	case publish.Retain && !t.Retain:
		return fmt.Errorf("%w by the broker: retained messages", packet.ErrUnsupported)
	default:
		return nil
	}
}

// checkSubscribe checks subscriptions against what the broker supports.
//
// Parameters:
//   - subscribe: the subscriptions.
//
// Returns:
//   - error: a [packet.ErrUnsupported], or nil.
func (t *Terms) checkSubscribe(subscribe *packet.Subscribe) error {
	identified := subscribe.Properties != nil && len(subscribe.Properties.SubscriptionIdentifiers) > 0
	if identified && !t.Identifiers {
		return fmt.Errorf("%w by the broker: subscription identifiers", packet.ErrUnsupported)
	}

	for _, subscription := range subscribe.Subscriptions {
		err := t.checkFilter(subscription.Filter)
		if err != nil {
			return err
		}
	}

	return nil
}

// code returns a reason code in the form that the acknowledgements of the version have.
//
// Parameters:
//   - code: the reason code.
//
// Returns:
//   - packet.ReasonCode: the code. In 3.1.1 it is always a success, because its acknowledgements have none.
func (t *Terms) code(code packet.ReasonCode) packet.ReasonCode {
	if t.Version == packet.V311 {
		return packet.Success
	}

	return code
}
