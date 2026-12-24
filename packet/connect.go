// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package packet

import "fmt"

// Connect opens a connection. It is the first packet of a client.
type Connect struct {
	// Will is the message that the server publishes when the connection fails, or nil.
	Will *Will
	// Properties holds the properties, or nil.
	Properties *Properties
	// ClientID identifies the session. With an empty one the server chooses it, which 3.1.1 allows only
	// for a clean start.
	ClientID string
	// Username is the user name, or nil for none.
	Username *string
	// Password is the password, or nil for none. In 3.1.1 it needs a user name, which can be empty.
	Password Secret
	// KeepAlive is the longest time between two packets of the client in seconds, or 0 for no limit.
	KeepAlive uint16
	// Version is the version of the connection.
	Version Version
	// CleanStart ends an earlier session. In 3.1.1 it is called Clean Session, and it also ends the
	// session with the connection.
	CleanStart bool
}

// Will is the message that the server publishes when a connection ends without a DISCONNECT packet.
type Will struct {
	// Properties holds the properties of the message and the delay of the will, or nil.
	Properties *Properties
	// Topic is the topic name.
	Topic string
	// Payload is the content.
	Payload []byte
	// QoS is the Quality of Service of the message.
	QoS QoS
	// Retain asks the server to retain the message.
	Retain bool
}

// protocolName opens every CONNECT packet.
const protocolName = "MQTT"

// The connect flags.
const (
	// reservedFlag is always 0.
	reservedFlag = 1 << 0
	// cleanStartFlag stands for [Connect.CleanStart].
	cleanStartFlag = 1 << 1
	// willFlag says that there is a will.
	willFlag = 1 << 2
	// willQoSShift is the position of the QoS of the will.
	willQoSShift = 3
	// willRetainFlag stands for [Will.Retain].
	willRetainFlag = 1 << 5
	// passwordFlag says that there is a password.
	passwordFlag = 1 << 6
	// usernameFlag says that there is a user name.
	usernameFlag = 1 << 7
	// willFlags holds the flags that need a will.
	willFlags = qosMask<<willQoSShift | willRetainFlag
)

// Type returns the type of the packet.
//
// Returns:
//   - Type: [TypeConnect].
func (c *Connect) Type() Type {
	return TypeConnect
}

// decode takes the fields that follow the length of the packet.
func (c *Connect) decode(in *decoder) {
	name := in.string("protocol name")

	c.Version = Version(in.byte("protocol version"))

	if name != protocolName || !c.Version.supported() {
		in.fail(fmt.Errorf("%w: %.20q %s", ErrVersion, name, c.Version))
	}

	in.version = c.Version

	flags := in.byte("connect flags")
	in.fail(checkConnectFlags(c.Version, flags))

	c.CleanStart = flags&cleanStartFlag != 0
	c.KeepAlive = in.uint16("keep alive")
	c.Properties = in.properties(TypeConnect)
	c.ClientID = in.string("client identifier")

	if flags&willFlag != 0 {
		c.Will = new(Will)
		c.Will.decode(in, flags)
	}

	if flags&usernameFlag != 0 {
		c.Username = new(in.string("user name"))
	}

	if flags&passwordFlag != 0 {
		c.Password = in.binary("password")
	}

	in.finish()
}

// encode writes the fields that follow the length of the packet.
func (c *Connect) encode(out *encoder) {
	if out.version == V311 {
		if c.ClientID == "" && !c.CleanStart {
			out.fail(protocolf("no client identifier for a session that lasts"))
		}

		if c.Password != nil && c.Username == nil {
			out.fail(needsV5("a password without a user name"))
		}
	}

	out.string("protocol name", protocolName)
	out.byte(byte(out.version))
	out.byte(c.flags())
	out.uint16(c.KeepAlive)
	out.properties(TypeConnect, c.Properties)
	out.string("client identifier", c.ClientID)

	if c.Will != nil {
		c.Will.encode(out)
	}

	if c.Username != nil {
		out.string("user name", *c.Username)
	}

	if c.Password != nil {
		out.binary("password", c.Password)
	}
}

// flags returns the connect flags.
//
// Returns:
//   - byte: the flags.
func (c *Connect) flags() byte {
	var flags byte

	if c.CleanStart {
		flags |= cleanStartFlag
	}

	if c.Will != nil {
		flags |= willFlag | byte(c.Will.QoS)<<willQoSShift
		if c.Will.Retain {
			flags |= willRetainFlag
		}
	}

	if c.Username != nil {
		flags |= usernameFlag
	}

	if c.Password != nil {
		flags |= passwordFlag
	}

	return flags
}

// decode takes the fields of the will.
//
// Parameters:
//   - in: the packet.
//   - flags: the connect flags.
func (w *Will) decode(in *decoder, flags byte) {
	w.QoS = QoS(flags >> willQoSShift & qosMask)
	w.Retain = flags&willRetainFlag != 0
	w.Properties = in.properties(willProperties)
	w.Topic = in.string("will topic")
	w.Payload = in.binary("will payload")
	in.fail(w.validate())
}

// encode writes the fields of the will.
//
// Parameters:
//   - out: the packet.
func (w *Will) encode(out *encoder) {
	out.fail(w.validate())
	out.properties(willProperties, w.Properties)
	out.string("will topic", w.Topic)
	out.binary("will payload", w.Payload)
}

// validate checks the rules that concern the topic and the QoS.
//
// Returns:
//   - error: an [ErrMalformed] that says what is wrong, or nil.
func (w *Will) validate() error {
	if w.QoS > ExactlyOnce {
		return malformedf("will at %s", w.QoS)
	}

	err := checkTopicName(w.Topic)
	if err != nil {
		return fmt.Errorf("will: %w", err)
	}

	return nil
}

// checkConnectFlags checks the connect flags.
//
// Parameters:
//   - version: the version that the packet names.
//   - flags: the flags.
//
// Returns:
//   - error: an [ErrMalformed] that says what is wrong, or nil.
func checkConnectFlags(version Version, flags byte) error {
	switch {
	case flags&reservedFlag != 0:
		return malformedf("reserved connect flag is set")
	case flags&willFlag == 0 && flags&willFlags != 0:
		return malformedf("will flags without a will")
	case version == V311 && flags&passwordFlag != 0 && flags&usernameFlag == 0:
		return malformedf("password without a user name")
	default:
		return nil
	}
}
