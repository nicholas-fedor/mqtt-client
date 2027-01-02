// Copyright (c) Nicholas Fedor 2027 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package supervisor

import (
	"context"
	"fmt"

	"github.com/nicholas-fedor/mqtt-client/internal/link"
	"github.com/nicholas-fedor/mqtt-client/packet"
)

// Disconnect closes the client and ends the connection.
//
// Parameters:
//   - ctx: when it ends, the connection is closed at once.
//   - code: the reason code for the broker.
//
// Returns:
//   - error: the reason why the broker did not get the DISCONNECT packet, or nil. It is also nil when there is no
//     connection.
func (s *Supervisor[T]) Disconnect(ctx context.Context, code packet.ReasonCode) error {
	_, err := s.end(ctx, s.stop(link.ErrClosed), code, nil)

	return err
}

// EndSession closes the client and has the broker and the client forget the session.
//
// Without a connection it takes a new one to end the session, and so it does on 3.1.1. The call can be repeated after
// an error.
//
// Parameters:
//   - ctx: bounds the call.
//
// Returns:
//   - error: the reason why the session is still there, or nil.
func (s *Supervisor[T]) EndSession(ctx context.Context) error {
	s.mu.Lock()

	s.ending++
	s.mu.Unlock()

	// The client has not stopped until then. The application can close the store after that.
	defer func() {
		s.mu.Lock()
		defer s.mu.Unlock()

		s.ending--

		s.conclude()
	}()

	var ended bool

	line := s.stop(link.ErrClosed)
	if line != nil {
		var properties *packet.Properties

		// In 5.0 the end of the connection can end the session.
		if line.transport.Version() == packet.V5 {
			properties = new(packet.Properties)
			properties.SessionExpiryInterval = new(uint32(0))
		}

		told, err := s.end(ctx, line, packet.NormalDisconnection, properties)
		if err != nil && ctx.Err() != nil {
			return fmt.Errorf("ending the session: %w", err)
		}

		// Another call can have ended the connection before, with a packet that leaves the session.
		ended = told && properties != nil
	}

	err := s.await(ctx, s.occupy)
	if err != nil {
		return fmt.Errorf("ending the session: %w", err)
	}
	defer s.rest()

	if !ended {
		err = s.opener.discard(ctx)
		if err != nil {
			return fmt.Errorf("ending the session: %w", err)
		}
	}

	return s.session.Clear() //nolint:wrapcheck // The error says what failed.
}

// end ends the connection and waits until nobody is busy with the client, which is closed. It does not wait for a
// call of EndSession that is busy after the connection.
//
// Parameters:
//   - ctx: when it ends, the connection is closed at once.
//   - line: the connection, or nil.
//   - code: the reason code for the broker.
//   - properties: the properties of the DISCONNECT packet, or nil.
//
// Returns:
//   - bool: true when the connection ended with this reason code and these properties.
//   - error: the reason why the broker did not get the DISCONNECT packet, the cause of the end of the context,
//     or nil.
func (s *Supervisor[T]) end(
	ctx context.Context, line *line[T], code packet.ReasonCode, properties *packet.Properties,
) (bool, error) {
	first := line != nil && line.transport.Leave(code, properties)
	isOver := func() bool { return s.isOver(line) }

	err := s.await(ctx, isOver)
	if err != nil {
		err = fmt.Errorf("waiting for the end of the connection: %w", err)
	}

	if line == nil {
		return false, err
	}

	if err != nil {
		line.transport.Close()

		_ = s.await(context.WithoutCancel(ctx), isOver) //nolint:errcheck // Its context does not end.
	}

	failure := line.transport.Outcome()
	if err != nil && failure != nil {
		return false, fmt.Errorf("%w: %w", err, failure)
	}

	return first && failure == nil, failure //nolint:wrapcheck // The error says what failed.
}

// isOver reports whether a connection has ended and nobody is busy with it. The caller holds mu.
//
// Parameters:
//   - line: the connection, or nil.
//
// Returns:
//   - bool: true when it has. A call of EndSession can then be busy with another connection.
func (s *Supervisor[T]) isOver(line *line[T]) bool {
	return !s.busy || line != nil && s.line != line && s.ending > 0
}

// stop closes the client, which ends every call that waits. Only the first call has an effect.
//
// Parameters:
//   - reason: a [link.ErrClosed], which wraps the reason if there is one.
//
// Returns:
//   - *line[T]: the connection to end, or nil.
func (s *Supervisor[T]) stop(reason error) *line[T] {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.life.Err() == nil {
		s.finish(reason)
		s.session.Close(reason)
		s.conclude()
	}

	return s.line
}
