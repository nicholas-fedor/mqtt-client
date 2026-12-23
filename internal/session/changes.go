// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package session

// Changes holds the records that have to be stored, by key. A record that has to be deleted is nil.
type Changes map[string][]byte

// Split returns the changes in the form that a store takes.
//
// Returns:
//   - map[string][]byte: the records to write, by key.
//   - []string: the keys of the records to delete, in no order.
func (c Changes) Split() (map[string][]byte, []string) {
	var remove []string

	save := make(map[string][]byte, len(c))

	for key, record := range c {
		if record == nil {
			remove = append(remove, key)
		} else {
			save[key] = record
		}
	}

	return save, remove
}
