// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package packet

// property holds the rules of one property.
type property struct {
	// present reports whether the property is set.
	present func(properties *Properties) bool
	// read takes the value of the property.
	read func(in *decoder, properties *Properties)
	// write writes the property, once for each of its values.
	write func(out *encoder, id byte, properties *Properties)
	// name is the name that the specification gives the property.
	name string
	// packets holds the packets that can hold the property.
	packets typeSet
	// repeats says that the property can appear more than once.
	repeats bool
}

// propertyRules holds the rules of each property at its identifier.
var propertyRules = [...]property{
	0x01: plain("Payload Format Indicator", inMessages, payloadFormat,
		func(p *Properties) *PayloadFormat { return &p.PayloadFormat }),
	0x02: optional("Message Expiry Interval", inMessages, fourBytes,
		func(p *Properties) **uint32 { return &p.MessageExpiryInterval }),
	0x03: plain("Content Type", inMessages, text,
		func(p *Properties) *string { return &p.ContentType }),
	0x08: plain("Response Topic", inMessages, responseTopic,
		func(p *Properties) *string { return &p.ResponseTopic }),
	0x09: binaryData("Correlation Data", inMessages,
		func(p *Properties) *[]byte { return &p.CorrelationData }),
	0x0B: repeated("Subscription Identifier", 1<<TypePublish|1<<TypeSubscribe, nonzero(variableBytes, ErrProtocol),
		func(p *Properties) *[]uint32 { return &p.SubscriptionIdentifiers }),
	0x11: optional("Session Expiry Interval", inSession, fourBytes,
		func(p *Properties) **uint32 { return &p.SessionExpiryInterval }),
	0x12: plain("Assigned Client Identifier", inConnAck, text,
		func(p *Properties) *string { return &p.AssignedClientIdentifier }),
	0x13: optional("Server Keep Alive", inConnAck, twoBytes,
		func(p *Properties) **uint16 { return &p.ServerKeepAlive }),
	0x15: plain("Authentication Method", inAuthentication, text,
		func(p *Properties) *string { return &p.AuthenticationMethod }),
	0x16: binaryData("Authentication Data", inAuthentication,
		func(p *Properties) *Secret { return &p.AuthenticationData }),
	0x17: optional("Request Problem Information", 1<<TypeConnect, flag,
		func(p *Properties) **bool { return &p.RequestProblemInformation }),
	0x18: plain("Will Delay Interval", 1<<willProperties, fourBytes,
		func(p *Properties) *uint32 { return &p.WillDelayInterval }),
	0x19: plain("Request Response Information", 1<<TypeConnect, flag,
		func(p *Properties) *bool { return &p.RequestResponseInformation }),
	0x1A: plain("Response Information", inConnAck, text,
		func(p *Properties) *string { return &p.ResponseInformation }),
	0x1C: plain("Server Reference", inEnds, text,
		func(p *Properties) *string { return &p.ServerReference }),
	0x1F: plain("Reason String", inOutcomes, text,
		func(p *Properties) *string { return &p.ReasonString }),
	0x21: plain("Receive Maximum", inOpening, nonzero(twoBytes, ErrProtocol),
		func(p *Properties) *uint16 { return &p.ReceiveMaximum }),
	0x22: plain("Topic Alias Maximum", inOpening, twoBytes,
		func(p *Properties) *uint16 { return &p.TopicAliasMaximum }),
	0x23: plain("Topic Alias", 1<<TypePublish, nonzero(twoBytes, ErrTopicAlias),
		func(p *Properties) *uint16 { return &p.TopicAlias }),
	0x24: optional("Maximum QoS", inConnAck, maximumQoS,
		func(p *Properties) **QoS { return &p.MaximumQoS }),
	0x25: optional("Retain Available", inConnAck, flag,
		func(p *Properties) **bool { return &p.RetainAvailable }),
	0x26: repeated("User Property", inAll, pair,
		func(p *Properties) *[]UserProperty { return &p.UserProperties }),
	0x27: plain("Maximum Packet Size", inOpening, nonzero(fourBytes, ErrProtocol),
		func(p *Properties) *uint32 { return &p.MaximumPacketSize }),
	0x28: optional("Wildcard Subscription Available", inConnAck, flag,
		func(p *Properties) **bool { return &p.WildcardSubscriptionAvailable }),
	0x29: optional("Subscription Identifier Available", inConnAck, flag,
		func(p *Properties) **bool { return &p.SubscriptionIdentifiersAvailable }),
	0x2A: optional("Shared Subscription Available", inConnAck, flag,
		func(p *Properties) **bool { return &p.SharedSubscriptionAvailable }),
}

// binaryData returns the rules of a property that holds binary data. It is absent when it is nil.
//
// Parameters:
//   - name: the name of the property.
//   - packets: the packets that can hold it.
//   - field: returns the field of the property.
//
// Returns:
//   - property: the rules.
func binaryData[Data ~[]byte](name string, packets typeSet, field func(p *Properties) *Data) property {
	return property{
		name:    name,
		packets: packets,
		repeats: false,
		present: func(p *Properties) bool { return *field(p) != nil },
		read:    func(in *decoder, p *Properties) { *field(p) = Data(in.binary(name)) },
		write: func(out *encoder, id byte, p *Properties) {
			out.byte(id)
			out.binary(name, *field(p))
		},
	}
}

// optional returns the rules of a property whose absence differs from its zero value.
//
// Parameters:
//   - name: the name of the property.
//   - packets: the packets that can hold it.
//   - as: the form of its value.
//   - field: returns the field of the property.
//
// Returns:
//   - property: the rules.
func optional[T any](name string, packets typeSet, as form[T], field func(p *Properties) **T) property {
	return property{
		name:    name,
		packets: packets,
		repeats: false,
		present: func(p *Properties) bool { return *field(p) != nil },
		read:    func(in *decoder, p *Properties) { *field(p) = new(as.read(in, name)) },
		write: func(out *encoder, id byte, p *Properties) {
			out.byte(id)
			as.write(out, name, **field(p))
		},
	}
}

// plain returns the rules of a property that is absent at its zero value.
//
// Parameters:
//   - name: the name of the property.
//   - packets: the packets that can hold it.
//   - as: the form of its value.
//   - field: returns the field of the property.
//
// Returns:
//   - property: the rules.
func plain[T comparable](name string, packets typeSet, as form[T], field func(p *Properties) *T) property {
	return property{
		name:    name,
		packets: packets,
		repeats: false,
		present: func(p *Properties) bool { return *field(p) != *new(T) },
		read:    func(in *decoder, p *Properties) { *field(p) = as.read(in, name) },
		write: func(out *encoder, id byte, p *Properties) {
			out.byte(id)
			as.write(out, name, *field(p))
		},
	}
}

// repeated returns the rules of a property that can appear more than once.
//
// Parameters:
//   - name: the name of the property.
//   - packets: the packets that can hold it.
//   - as: the form of each value.
//   - field: returns the field of the property.
//
// Returns:
//   - property: the rules.
func repeated[T any](name string, packets typeSet, as form[T], field func(p *Properties) *[]T) property {
	return property{
		name:    name,
		packets: packets,
		repeats: true,
		present: func(p *Properties) bool { return len(*field(p)) > 0 },
		read:    func(in *decoder, p *Properties) { *field(p) = append(*field(p), as.read(in, name)) },
		write: func(out *encoder, id byte, p *Properties) {
			for _, value := range *field(p) {
				out.byte(id)
				as.write(out, name, value)
			}
		},
	}
}

// properties takes the properties of a packet or a will. A packet of 3.1.1 has none.
//
// Parameters:
//   - kind: the type of the packet, or willProperties.
//
// Returns:
//   - *Properties: the properties, or nil when there are none.
func (d *decoder) properties(kind Type) *Properties {
	if d.version != V5 {
		return nil
	}

	section := d.take("properties", int(d.varint("property length")))
	if len(section) == 0 {
		return nil
	}

	// The rules read from the decoder, so it covers only the properties until they are done.
	rest := d.data

	d.data = section

	properties := new(Properties)

	var seen uint64

	for rule := d.rule(kind, &seen); rule != nil; rule = d.rule(kind, &seen) {
		rule.read(d, properties)
	}

	d.fail(properties.validate(kind))

	if d.err == nil {
		d.data = rest
	}

	return properties
}

// rule takes the identifier of the next property.
//
// Parameters:
//   - kind: the type of the packet, or willProperties.
//   - seen: has a bit set for each identifier that was taken before. The method adds this one.
//
// Returns:
//   - *property: the rules of the property, or nil at the end and after an error.
func (d *decoder) rule(kind Type, seen *uint64) *property {
	if len(d.data) == 0 {
		return nil
	}

	id := d.varint("property identifier")
	if d.err != nil {
		return nil
	}

	if id >= uint32(len(propertyRules)) || !propertyRules[id].packets.has(kind) {
		d.fail(malformedf("property 0x%02X does not belong in %s", id, place(kind)))

		return nil
	}

	rule := &propertyRules[id]
	if *seen&(1<<id) != 0 && !rule.repeats {
		d.fail(protocolf("more than one %s", rule.name))

		return nil
	}

	*seen |= 1 << id

	return rule
}

// properties writes the properties of a packet or a will after their length.
//
// A packet of 3.1.1 has none, so there a property that is set is an error.
//
// Parameters:
//   - kind: the type of the packet, or willProperties.
//   - properties: the properties, or nil.
func (e *encoder) properties(kind Type, properties *Properties) {
	if properties == nil {
		if e.version == V5 {
			e.byte(0)
		}

		return
	}

	start := len(e.data)

	for id := range propertyRules {
		rule := &propertyRules[id]
		if rule.name == "" || !rule.present(properties) {
			continue
		}

		if e.version != V5 {
			e.fail(needsV5(rule.name))
		}

		if !rule.packets.has(kind) {
			e.fail(protocolf("%s does not belong in %s", rule.name, place(kind)))
		}

		rule.write(e, byte(id), properties)
	}

	if e.version == V5 {
		e.fail(properties.validate(kind))
		e.prefix(start, len(e.data)-start)
	}
}

// place names the place of properties for an error.
//
// Parameters:
//   - kind: the type of the packet, or willProperties.
//
// Returns:
//   - string: the name, such as "CONNECT".
func place(kind Type) string {
	if kind == willProperties {
		return "a will"
	}

	return kind.String()
}
