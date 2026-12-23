// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package session

import (
	"fmt"
	"strings"

	"github.com/nicholas-fedor/mqtt-client/packet"
)

// Load takes over a stored session.
//
// Parameters:
//   - records: the content of each record by its key.
//
// Returns:
//   - error: an [ErrRecord] when there is one that this package did not write, or nil.
func (s *Session) Load(records map[string][]byte) error {
	for key, record := range records {
		if len(record) == 0 || record[0] != recordVersion {
			return fmt.Errorf("%w %q: unknown version", ErrRecord, key)
		}

		err := s.loadRecord(key, record[1:])
		if err != nil {
			return fmt.Errorf("record %q: %w", key, err)
		}

		s.link.keys[key] = struct{}{}
	}

	return nil
}

// loadRecord takes over a record.
//
// Parameters:
//   - key: the key of the record.
//   - content: the record without its version.
//
// Returns:
//   - error: an [ErrRecord], or nil.
func (s *Session) loadRecord(key string, content []byte) error {
	kind, name, _ := strings.Cut(key, separator)

	switch kind {
	case clientKind:
		s.clientID = string(content)

		return nil
	case messageKind:
		return s.outbox.load(name, content)
	case deliveryKind:
		return s.inbox.load(name)
	case subscriptionKind:
		return s.requests.load(name, content)
	default:
		return fmt.Errorf("%w: unknown kind", ErrRecord)
	}
}

// load takes over the record of a message to the broker.
//
// Parameters:
//   - name: the packet identifier as text.
//   - content: the record without its version.
//
// Returns:
//   - error: an [ErrRecord], or nil.
func (o *outbox) load(name string, content []byte) error {
	id, err := parseID(name)
	if err != nil {
		return err
	}

	message, err := parseMessage(id, content)
	if err != nil {
		return err
	}

	o.messages[id] = message
	o.order = max(o.order, message.order)
	o.identifiers.reserve(id)

	return nil
}

// load takes over the record of a message from the broker.
//
// Parameters:
//   - name: the packet identifier as text.
//
// Returns:
//   - error: an [ErrRecord], or nil.
func (i *inbox) load(name string) error {
	id, err := parseID(name)
	if err != nil {
		return err
	}

	i.deliveries[id] = &Delivery{
		reason: "", id: id, qos: packet.ExactlyOnce, code: packet.Success, acknowledged: true, received: true,
		counted: false,
	}

	return nil
}

// load takes over the record of a subscription.
//
// Parameters:
//   - filter: the topic filter.
//   - content: the record without its version.
//
// Returns:
//   - error: an [ErrRecord], or nil.
func (r *requests) load(filter string, content []byte) error {
	kept, err := parseSubscription(filter, content)
	if err != nil {
		return err
	}

	r.subscriptions[filter] = kept

	return nil
}
