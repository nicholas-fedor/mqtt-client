// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"fmt"
	"maps"
	"slices"

	"github.com/nicholas-fedor/mqtt-client/internal/errtext"
	"github.com/nicholas-fedor/mqtt-client/internal/session"
)

// Store keeps a session when the program ends. The records in it hold messages in plain form.
//
// The client never makes two calls at a time.
type Store interface {
	// Load returns every record by its key. The caller can change the map and the records.
	Load() (map[string][]byte, error)
	// Apply writes some records and deletes others. It returns once the change is safe, and an interruption
	// leaves all of the change or none of it. There need not be a record for each key to delete.
	Apply(save map[string][]byte, remove []string) error
}

// clear forgets the session, also in the store.
//
// Returns:
//   - error: an error of the store, or nil.
func (s *sharedSession) clear() error {
	s.mu.Lock()
	s.session.Clear()
	s.mu.Unlock()

	return s.flush()
}

// flush stores what has changed since the last batch. There must not be a connection.
//
// Returns:
//   - error: an error of the store, or nil. The changes then wait for the next time.
func (s *sharedSession) flush() error {
	_, err := s.next(nil)

	return err
}

// load takes over the session in the store, or discards it for a clean start.
//
// Parameters:
//   - config: the configuration of the client.
//
// Returns:
//   - string: the client identifier of the session in the store, also of one that is discarded. It is empty when there
//     is none.
//   - error: an error of the store, an [ErrConfig] when the session is that of another client, or nil.
func (s *sharedSession) load(config *Config) (string, error) {
	if s.store == nil {
		return "", nil
	}

	records, err := s.store.Load()
	if err != nil {
		return "", fmt.Errorf("loading the session: %w", err)
	}

	if config.CleanStart {
		// The broker can still have its part of the session, and discards it only for the same client identifier.
		discarded := session.New(session.Hooks{Refusal: nil, Report: nil}, 0, true)

		_ = discarded.Load(records) //nolint:errcheck // A session that cannot be read is discarded as well.

		err = s.store.Apply(nil, slices.Collect(maps.Keys(records)))
		if err != nil {
			return "", fmt.Errorf("discarding the stored session: %w", err)
		}

		return discarded.ClientID(), nil
	}

	err = s.session.Load(records)
	if err != nil {
		return "", fmt.Errorf("loading the session: %w", err)
	}

	stored := s.session.ClientID()
	if stored != "" && config.ClientID != "" && stored != config.ClientID {
		return "", fmt.Errorf("%w: the store has the session of the client %s", ErrConfig, errtext.Quote(stored))
	}

	return stored, nil
}

// save stores changes.
//
// Parameters:
//   - changes: the changes, or nil.
//
// Returns:
//   - error: an error of the store, or nil. The session then has the changes back.
func (s *sharedSession) save(changes session.Changes) error {
	if len(changes) == 0 {
		return nil
	}

	err := s.store.Apply(changes.Split())
	if err != nil {
		s.mu.Lock()
		defer s.mu.Unlock()

		s.session.Restore(changes)

		return fmt.Errorf("storing the session: %w", err)
	}

	return nil
}
