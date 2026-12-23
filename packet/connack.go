// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package packet

import "slices"

// ConnAck answers a [Connect]. It is the first packet of a server, apart from an [Auth].
type ConnAck struct {
	// Properties holds the properties, or nil.
	Properties *Properties
	// ReasonCode is [Success], or the reason why the server refuses the connection.
	ReasonCode ReasonCode
	// SessionPresent reports that the server has the state of an earlier session.
	SessionPresent bool
}

// sessionPresentFlag stands for [ConnAck.SessionPresent] in the acknowledge flags.
const sessionPresentFlag = 1

// returnCodes holds the reason code that means the same as each return code of 3.1.1.
var returnCodes = [...]ReasonCode{
	Success,
	UnsupportedProtocolVersion,
	ClientIdentifierNotValid,
	ServerUnavailable,
	BadUserNameOrPassword,
	NotAuthorized,
}

// Type returns the type of the packet.
//
// Returns:
//   - Type: [TypeConnAck].
func (c *ConnAck) Type() Type {
	return TypeConnAck
}

// decode takes the fields that follow the length of the packet.
func (c *ConnAck) decode(in *decoder) {
	flags := in.byte("acknowledge flags")
	if flags > sessionPresentFlag {
		in.fail(malformedf("reserved acknowledge flags are set"))
	}

	c.SessionPresent = flags&sessionPresentFlag != 0

	// A server without 5.0 refuses the connection in the format of 3.1.1.
	if in.version == V311 || len(in.data) == 1 && in.data[0] != 0 && int(in.data[0]) < len(returnCodes) {
		code := in.byte("return code")
		if int(code) >= len(returnCodes) {
			in.fail(protocolf("return code %d", code))
		} else {
			c.ReasonCode = returnCodes[code]
		}
	} else {
		c.ReasonCode = in.reasonCode(TypeConnAck)
		c.Properties = in.properties(TypeConnAck)
	}

	in.fail(c.validate())
	in.finish()
}

// encode writes the fields that follow the length of the packet.
func (c *ConnAck) encode(out *encoder) {
	out.fail(c.validate())
	flag.write(out, "", c.SessionPresent)

	if out.version == V5 {
		out.reasonCode(TypeConnAck, c.ReasonCode)
	} else {
		out.fail(c.ReasonCode.checkIn(TypeConnAck, V311))
		out.byte(byte(slices.Index(returnCodes[:], c.ReasonCode))) //nolint:gosec // The check covers a missing code.
	}

	out.properties(TypeConnAck, c.Properties)
}

// validate checks the rule that concerns both fields.
//
// Returns:
//   - error: an [ErrProtocol] that says what is wrong, or nil.
func (c *ConnAck) validate() error {
	if c.SessionPresent && c.ReasonCode != Success {
		return protocolf("session present with %s", c.ReasonCode)
	}

	return nil
}
