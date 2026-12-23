// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package packet

// Subscribe asks for subscriptions.
type Subscribe struct {
	// Properties holds the properties, or nil.
	Properties *Properties
	// Subscriptions holds the subscriptions. There is at least one.
	Subscriptions []Subscription
	// PacketID is the packet identifier that the [SubAck] repeats.
	PacketID uint16
}

// Subscription is a topic filter and its options.
type Subscription struct {
	// Filter is the topic filter.
	Filter string
	// QoS is the highest QoS at which the server may send the messages.
	QoS QoS
	// RetainHandling says when the server sends retained messages. Only 5.0 has it.
	RetainHandling RetainHandling
	// NoLocal leaves out the messages of the same client. Only 5.0 has it.
	NoLocal bool
	// RetainAsPublished keeps the retain flag of each message as it was published. Only 5.0 has it.
	RetainAsPublished bool
}

// SubAck answers a [Subscribe].
type SubAck struct {
	// Properties holds the properties, or nil.
	Properties *Properties
	// ReasonCodes holds the granted QoS of each subscription, or the reason why it was refused, in the
	// order of the subscriptions. There is at least one.
	ReasonCodes []ReasonCode
	// PacketID is the packet identifier of the [Subscribe].
	PacketID uint16
}

// RetainHandling says when a server sends the retained messages of a new subscription.
type RetainHandling byte

// The values of retain handling.
const (
	// SendRetained sends them with every subscription.
	SendRetained RetainHandling = 0
	// SendRetainedIfNew sends them only when the subscription did not exist.
	SendRetainedIfNew RetainHandling = 1
	// DoNotSendRetained never sends them.
	DoNotSendRetained RetainHandling = 2
)

// The subscription options.
const (
	// noLocalOption stands for [Subscription.NoLocal].
	noLocalOption = 1 << 2
	// retainAsPublishedOption stands for [Subscription.RetainAsPublished].
	retainAsPublishedOption = 1 << 3
	// retainHandlingShift is the position of the retain handling.
	retainHandlingShift = 4
	// retainHandlingMask selects the retain handling after the shift.
	retainHandlingMask = 0x03
	// reservedOptions holds the options that 5.0 reserves.
	reservedOptions = 0xC0
)

// Type returns the type of the packet.
//
// Returns:
//   - Type: [TypeSubscribe].
func (s *Subscribe) Type() Type {
	return TypeSubscribe
}

// decode takes the fields that follow the length of the packet.
func (s *Subscribe) decode(in *decoder) {
	s.PacketID = in.packetID()
	s.Properties = in.properties(TypeSubscribe)

	for len(in.data) > 0 {
		var subscription Subscription

		subscription.decode(in)

		s.Subscriptions = append(s.Subscriptions, subscription)
	}

	in.fail(checkFilters(len(s.Subscriptions)))
}

// encode writes the fields that follow the length of the packet.
func (s *Subscribe) encode(out *encoder) {
	out.fail(checkFilters(len(s.Subscriptions)))
	out.packetID(s.PacketID)
	out.properties(TypeSubscribe, s.Properties)

	for index := range s.Subscriptions {
		s.Subscriptions[index].encode(out)
	}
}

// decode takes one subscription.
//
// Parameters:
//   - in: the packet.
func (s *Subscription) decode(in *decoder) {
	s.Filter = in.topicFilter()

	options := in.byte("subscription options")

	s.QoS = QoS(options & qosMask)
	s.NoLocal = options&noLocalOption != 0
	s.RetainAsPublished = options&retainAsPublishedOption != 0
	s.RetainHandling = RetainHandling(options >> retainHandlingShift & retainHandlingMask)

	if options&reservedOptions != 0 || in.version == V311 && options&^qosMask != 0 {
		in.fail(malformedf("reserved subscription options are set"))
	}

	in.fail(s.validate())
}

// encode writes the subscription.
//
// Parameters:
//   - out: the packet.
func (s *Subscription) encode(out *encoder) {
	if out.version == V311 && (s.NoLocal || s.RetainAsPublished || s.RetainHandling != SendRetained) {
		out.fail(needsV5("subscription options other than the QoS"))
	}

	out.fail(s.validate())
	out.topicFilter(s.Filter)

	options := byte(s.QoS) | byte(s.RetainHandling)<<retainHandlingShift
	if s.NoLocal {
		options |= noLocalOption
	}

	if s.RetainAsPublished {
		options |= retainAsPublishedOption
	}

	out.byte(options)
}

// validate checks the values of the options.
//
// Returns:
//   - error: an [ErrProtocol] that says what is wrong, or nil.
func (s *Subscription) validate() error {
	share, _ := SplitShare(s.Filter)

	switch {
	case s.QoS > ExactlyOnce:
		return protocolf("subscription at %s", s.QoS)
	case s.RetainHandling > DoNotSendRetained:
		return protocolf("retain handling %d", s.RetainHandling)
	case s.NoLocal && share != "":
		return protocolf("no local on a shared subscription")
	default:
		return nil
	}
}

// Type returns the type of the packet.
//
// Returns:
//   - Type: [TypeSubAck].
func (s *SubAck) Type() Type {
	return TypeSubAck
}

// decode takes the fields that follow the length of the packet.
func (s *SubAck) decode(in *decoder) {
	s.PacketID = in.packetID()
	s.Properties = in.properties(TypeSubAck)
	s.ReasonCodes = in.reasonCodes(TypeSubAck)
}

// encode writes the fields that follow the length of the packet.
func (s *SubAck) encode(out *encoder) {
	out.packetID(s.PacketID)
	out.properties(TypeSubAck, s.Properties)
	out.reasonCodes(TypeSubAck, s.ReasonCodes)
}

// checkFilters checks the number of topic filters in a SUBSCRIBE or an UNSUBSCRIBE packet.
//
// Parameters:
//   - count: the number of topic filters.
//
// Returns:
//   - error: an [ErrProtocol] when there is none, or nil.
func checkFilters(count int) error {
	if count == 0 {
		return protocolf("no topic filter")
	}

	return nil
}
