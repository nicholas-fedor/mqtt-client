// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"fmt"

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

// load takes over the session in the store, or discards it for a clean start.
//
// Parameters:
//   - target: the session of the client.
//
// Returns:
//   - string: the client identifier of the session in the store, also of one that is discarded. It is empty when there
//     is none.
//   - error: an error of the store, an [ErrConfig] when the session is that of another client, or nil.
func (c *Config) load(target *session.Session) (string, error) {
	if c.CleanStart {
		return target.Discard() //nolint:wrapcheck // The error says what failed.
	}

	stored, err := target.Load()
	if err != nil {
		return "", err //nolint:wrapcheck // The error says what failed.
	}

	if stored != "" && c.ClientID != "" && stored != c.ClientID {
		return "", fmt.Errorf("%w: the store has the session of the client %s", ErrConfig, errtext.Quote(stored))
	}

	return stored, nil
}
