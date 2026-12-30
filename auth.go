// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"cmp"
	"context"
	"fmt"

	"github.com/nicholas-fedor/mqtt-client/internal/errtext"
	"github.com/nicholas-fedor/mqtt-client/internal/order"
	"github.com/nicholas-fedor/mqtt-client/packet"
)

// Authenticator carries out an enhanced authentication, such as SCRAM or Kerberos.
//
// One exchange calls Start, then Continue for each challenge, then Finish. The client runs one exchange
// for each connection and for each [Client.Reauthenticate], and never two at a time. An error from a
// method ends the connection.
type Authenticator interface {
	// Method returns the name of the authentication method. It is always the same.
	Method() string
	// Start begins an exchange and returns the first data for the broker, or nil for none.
	Start(ctx context.Context) ([]byte, error)
	// Continue answers a challenge of the broker.
	Continue(ctx context.Context, challenge []byte) ([]byte, error)
	// Finish gets the data that comes with the success, or nil. It can check the identity of the broker.
	Finish(ctx context.Context, data []byte) error
}

// exchanger runs the exchanges of an authenticator, one at a time. Its errors are ready for the caller
// and for the broker.
type exchanger struct {
	// authenticator is the authenticator of the application.
	authenticator Authenticator
	// turn is taken during an exchange.
	turn order.Turn
}

// Reauthenticate authenticates the client again on the open connection, for example before a ticket
// expires.
//
// Parameters:
//   - ctx: bounds the exchange.
//
// Returns:
//   - error: the reason why the authentication failed, or nil. The connection then ends too. Without a
//     connection it is an [ErrConnectionLost], since the next one authenticates anyway.
func (c *Client) Reauthenticate(ctx context.Context) error {
	if c.opener.exchanger == nil {
		return fmt.Errorf("%w: no Authenticator", ErrConfig)
	}

	transport, err := c.current()
	if err != nil {
		return err
	}

	ctx, release := within(ctx, transport.life)
	defer release()

	err = c.opener.exchanger.begin(ctx)
	if err != nil {
		return err
	}
	defer c.opener.exchanger.end()

	err = transport.authenticate(ctx, c.opener.exchanger)
	if err != nil {
		return transport.forfeit(err)
	}

	return nil
}

// answer answers a challenge of the broker.
//
// Parameters:
//   - ctx: ends the exchange.
//   - challenge: the AUTH packet of the broker.
//
// Returns:
//   - *packet.Auth: the answer.
//   - error: the reason why there is no answer, or nil.
func (e *exchanger) answer(ctx context.Context, challenge *packet.Auth) (*packet.Auth, error) {
	if challenge.ReasonCode != packet.ContinueAuthentication {
		return nil, unexpectedf("AUTH packet with the reason %s", challenge.ReasonCode)
	}

	err := e.check(challenge.Properties)
	if err != nil {
		return nil, err
	}

	data, err := e.authenticator.Continue(ctx, challenge.Properties.AuthenticationData)
	if err != nil {
		return nil, e.failure(errtext.Wrap(err))
	}

	return e.packet(packet.ContinueAuthentication, data), nil
}

// begin waits until no other exchange is under way.
//
// Parameters:
//   - ctx: bounds the wait.
//
// Returns:
//   - error: the cause of the end of the context, or nil. The caller then has to end the exchange.
func (e *exchanger) begin(ctx context.Context) error {
	err := e.turn.Take(ctx)
	if err != nil {
		return fmt.Errorf("waiting for another authentication: %w", err)
	}

	return nil
}

// check checks that a packet of the broker names the authentication method of the client.
//
// Parameters:
//   - properties: the properties of the packet, or nil.
//
// Returns:
//   - error: a [packet.ErrProtocol], or nil.
func (e *exchanger) check(properties *packet.Properties) error {
	method := cmp.Or(properties, new(packet.Properties)).AuthenticationMethod
	if method != e.authenticator.Method() {
		return unexpectedf("authentication method %s", errtext.Quote(method))
	}

	return nil
}

// end lets another exchange begin.
func (e *exchanger) end() {
	e.turn.Pass()
}

// failure describes an error of the authenticator, or one that keeps its data from the broker.
//
// Parameters:
//   - err: the error.
//
// Returns:
//   - error: the description.
func (e *exchanger) failure(err error) error {
	return &reportedError{err: fmt.Errorf("authentication: %w", err), code: packet.UnspecifiedError}
}

// finish passes the success to the authenticator.
//
// Parameters:
//   - ctx: ends the exchange.
//   - properties: the properties of the packet that reported the success, or nil.
//
// Returns:
//   - error: the error of the authenticator, or nil.
func (e *exchanger) finish(ctx context.Context, properties *packet.Properties) error {
	err := e.authenticator.Finish(ctx, cmp.Or(properties, new(packet.Properties)).AuthenticationData)
	if err != nil {
		return e.failure(errtext.Wrap(err))
	}

	return nil
}

// packet returns an AUTH packet.
//
// Parameters:
//   - code: the reason code.
//   - data: the data for the broker, or nil.
//
// Returns:
//   - *packet.Auth: the packet.
func (e *exchanger) packet(code ReasonCode, data []byte) *packet.Auth {
	properties := new(packet.Properties)

	properties.AuthenticationMethod = e.authenticator.Method()
	properties.AuthenticationData = data

	return &packet.Auth{Properties: properties, ReasonCode: code}
}

// start gets the first data from the authenticator.
//
// Parameters:
//   - ctx: ends the exchange.
//
// Returns:
//   - []byte: the data, or nil.
//   - error: the error of the authenticator, or nil.
func (e *exchanger) start(ctx context.Context) ([]byte, error) {
	data, err := e.authenticator.Start(ctx)
	if err != nil {
		return nil, e.failure(err)
	}

	return data, nil
}

// succeed acts on the AUTH packet with which the broker ends a re-authentication.
//
// Parameters:
//   - ctx: ends the exchange.
//   - success: the packet. Without properties it stands for a success of the method in use.
//
// Returns:
//   - error: a [packet.ErrProtocol] when it names another method, the error of the authenticator, or nil.
func (e *exchanger) succeed(ctx context.Context, success *packet.Auth) error {
	if success.Properties != nil {
		err := e.check(success.Properties)
		if err != nil {
			return err
		}
	}

	return e.finish(ctx, success.Properties)
}

// authenticate authenticates the client again.
//
// Parameters:
//   - ctx: ends the exchange.
//   - exchanger: runs the exchange, which has begun.
//
// Returns:
//   - error: the reason why the authentication failed, or nil.
func (t *transport) authenticate(ctx context.Context, exchanger *exchanger) error {
	if t.open.Err() != nil {
		// The connection has begun to end while the call waited for its turn.
		return t.reason()
	}

	data, err := exchanger.start(ctx)
	if err != nil {
		return err
	}

	challenges := make(chan *packet.Auth, 1)

	t.expectChallenges(challenges)
	defer t.expectChallenges(nil)

	next := exchanger.packet(packet.ReAuthenticate, data)

	for {
		err = t.send(next)
		if err != nil {
			return exchanger.failure(err)
		}

		select {
		case <-ctx.Done():
			return exchanger.failure(context.Cause(ctx))
		case challenge := <-challenges:
			if challenge.ReasonCode == packet.Success {
				return exchanger.succeed(ctx, challenge)
			}

			next, err = exchanger.answer(ctx, challenge)
			if err != nil {
				return err
			}
		}
	}
}

// expectChallenges says where the AUTH packets of the broker go.
//
// Parameters:
//   - challenges: takes the packets, or nil when none can come.
func (t *transport) expectChallenges(challenges chan<- *packet.Auth) {
	t.mu.Lock()
	defer t.mu.Unlock()

	t.challenges = challenges
}

// forfeit ends the connection after a failed re-authentication. After a failed write it leaves the end to the reader,
// which can still get to the reason of the broker.
//
// Parameters:
//   - failure: why the authentication failed.
//
// Returns:
//   - error: the reason for the end of the connection, or the failed write as long as that is not decided.
func (t *transport) forfeit(failure error) error {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.open.Err() == nil {
		// Only 5.0 has an authentication, so there is always a DISCONNECT packet.
		t.decide(lost(failure), t.stream.lastWords(failure))
	}

	return t.reason()
}

// passChallenge passes an AUTH packet to the re-authentication that waits for it. It ignores the packet when the client
// cannot answer anymore.
//
// Parameters:
//   - challenge: the packet.
//
// Returns:
//   - error: a [packet.ErrProtocol] when nothing waits for it, or nil.
func (t *transport) passChallenge(challenge *packet.Auth) error {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.open.Err() != nil {
		return nil
	}

	select {
	case t.challenges <- challenge:
		return nil
	default:
		return unexpectedf("AUTH packet")
	}
}

// send passes a packet that does not belong to the session to the writer.
//
// Parameters:
//   - next: the packet.
//
// Returns:
//   - error: the reason why the packet cannot be sent, or nil.
func (t *transport) send(next packet.Packet) error {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.open.Err() != nil {
		return t.reason()
	}

	outgoing, err := t.terms.Append(t.outgoing, next)
	if err != nil {
		return err //nolint:wrapcheck // The error names the packet.
	}

	t.outgoing = outgoing
	notify(t.session.wake)

	return nil
}
