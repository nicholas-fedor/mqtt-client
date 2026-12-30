// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package session

import (
	"fmt"
	"maps"
	"slices"
)

// Store keeps the records of a session when the program ends. The session never makes two calls at a time.
type Store interface {
	// Load returns every record by its key. The session can change the map and the records.
	Load() (map[string][]byte, error)
	// Apply writes some records and deletes others, all of them or none.
	Apply(save map[string][]byte, remove []string) error
}

// Clear forgets the session, also in the store.
//
// Returns:
//   - error: an error of the store, or nil.
func (s *Session) Clear() error {
	s.mu.Lock()
	s.state.clear()
	s.mu.Unlock()

	return s.Flush()
}

// Discard empties the store for a clean start.
//
// Nothing else may use the session yet. The broker can still have its part, and discards that only for the same client
// identifier.
//
// Returns:
//   - string: the client identifier of the discarded session, or empty when there is none that can be read.
//   - error: an error of the store, or nil.
func (s *Session) Discard() (string, error) {
	if s.store == nil {
		return "", nil
	}

	records, err := s.records()
	if err != nil {
		return "", err
	}

	discarded := newState(Hooks{Refusal: nil, Report: nil}, 0, true)

	_ = discarded.load(records) //nolint:errcheck // A session that cannot be read is discarded as well.

	err = s.store.Apply(nil, slices.Collect(maps.Keys(records)))
	if err != nil {
		return "", fmt.Errorf("discarding the stored session: %w", err)
	}

	return discarded.clientID, nil
}

// Flush stores what has changed since the last batch. There must not be a connection.
//
// Returns:
//   - error: an error of the store, or nil. The changes then wait for the next time.
func (s *Session) Flush() error {
	_, err := s.Next(nil)

	return err
}

// Load takes over the session in the store.
//
// Nothing else may use the session yet.
//
// Returns:
//   - string: the client identifier of the session, or empty when there is none.
//   - error: an error of the store, an [ErrRecord] or nil.
func (s *Session) Load() (string, error) {
	if s.store == nil {
		return "", nil
	}

	records, err := s.records()
	if err != nil {
		return "", err
	}

	err = s.state.load(records)
	if err != nil {
		return "", fmt.Errorf("loading the session: %w", err)
	}

	return s.state.clientID, nil
}

// records returns the records in the store.
//
// Returns:
//   - map[string][]byte: the records by their keys.
//   - error: an error of the store, or nil.
func (s *Session) records() (map[string][]byte, error) {
	records, err := s.store.Load()
	if err != nil {
		return nil, fmt.Errorf("loading the session: %w", err)
	}

	return records, nil
}

// save stores changes.
//
// Parameters:
//   - unsaved: the changes, or nil.
//
// Returns:
//   - error: an error of the store, or nil. The session then has the changes back.
func (s *Session) save(unsaved changes) error {
	if len(unsaved) == 0 {
		return nil
	}

	err := s.store.Apply(unsaved.split())
	if err != nil {
		s.mu.Lock()
		defer s.mu.Unlock()

		s.state.restore(unsaved)

		return fmt.Errorf("storing the session: %w", err)
	}

	return nil
}
