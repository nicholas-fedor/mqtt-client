// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package packet

// PingReq shows that a client is alive and asks for a [PingResp].
type PingReq struct{}

// PingResp answers a [PingReq].
type PingResp struct{}

// Disconnect is the last packet of a connection. In 3.1.1 only a client sends it.
type Disconnect struct {
	// Properties holds the properties, or nil.
	Properties *Properties
	// ReasonCode is the reason for the end of the connection. 3.1.1 has only [NormalDisconnection].
	ReasonCode ReasonCode
}

// Auth carries a step of an enhanced authentication. Only 5.0 has it.
type Auth struct {
	// Properties holds the properties. The authentication method is required, but a server can answer a
	// success with an empty packet, and then this is nil.
	Properties *Properties
	// ReasonCode is [Success], [ContinueAuthentication] or [ReAuthenticate].
	ReasonCode ReasonCode
}

// Type returns the type of the packet.
//
// Returns:
//   - Type: [TypePingReq].
func (p *PingReq) Type() Type {
	return TypePingReq
}

// decode checks that the packet is empty.
func (p *PingReq) decode(in *decoder) {
	in.finish()
}

// encode writes nothing.
func (p *PingReq) encode(*encoder) {}

// Type returns the type of the packet.
//
// Returns:
//   - Type: [TypePingResp].
func (p *PingResp) Type() Type {
	return TypePingResp
}

// decode checks that the packet is empty.
func (p *PingResp) decode(in *decoder) {
	in.finish()
}

// encode writes nothing.
func (p *PingResp) encode(*encoder) {}

// Type returns the type of the packet.
//
// Returns:
//   - Type: [TypeDisconnect].
func (d *Disconnect) Type() Type {
	return TypeDisconnect
}

// decode takes the fields that follow the length of the packet.
func (d *Disconnect) decode(in *decoder) {
	d.ReasonCode, d.Properties = in.outcome(TypeDisconnect)
	in.finish()
}

// encode writes the fields that follow the length of the packet.
func (d *Disconnect) encode(out *encoder) {
	out.outcome(TypeDisconnect, d.ReasonCode, d.Properties)
}

// Type returns the type of the packet.
//
// Returns:
//   - Type: [TypeAuth].
func (a *Auth) Type() Type {
	return TypeAuth
}

// decode takes the fields that follow the length of the packet.
func (a *Auth) decode(in *decoder) {
	if in.version != V5 {
		in.fail(malformedf("%s is not a packet of MQTT %s", TypeAuth, in.version))
	}

	// Without a body the packet stands for a success.
	if len(in.data) == 0 {
		return
	}

	a.ReasonCode, a.Properties = in.outcome(TypeAuth)
	in.fail(a.validate())
	in.finish()
}

// encode writes the fields that follow the length of the packet.
func (a *Auth) encode(out *encoder) {
	if out.version != V5 {
		out.fail(needsV5(TypeAuth.String()))
	}

	out.fail(a.validate())
	out.outcome(TypeAuth, a.ReasonCode, a.Properties)
}

// validate checks that the packet names its authentication method.
//
// Returns:
//   - error: an [ErrProtocol] when it does not, or nil.
func (a *Auth) validate() error {
	if a.Properties == nil || a.Properties.AuthenticationMethod == "" {
		return protocolf("no Authentication Method")
	}

	return nil
}
