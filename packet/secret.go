// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package packet

import (
	"fmt"
	"io"
)

// Secret is a password or another credential.
//
// Printing, logging or marshaling it as text shows a placeholder instead of its bytes. The bytes still
// show in two places:
//   - In an unexported field of a struct that is printed or logged. The fmt package cannot call the
//     methods of such a field.
//   - In a binary encoding, such as that of encoding/gob.
type Secret []byte

// redacted stands in for the bytes of a [Secret].
const redacted = "[redacted]"

// Format writes the placeholder for every verb.
//
// Parameters:
//   - state: where to write.
func (s Secret) Format(state fmt.State, _ rune) {
	_, _ = io.WriteString(state, redacted) //nolint:errcheck // A formatter has no way to report an error.
}

// MarshalText returns the placeholder.
//
// Returns:
//   - []byte: the placeholder.
//   - error: always nil.
func (s Secret) MarshalText() ([]byte, error) {
	return []byte(redacted), nil
}

// String returns the placeholder.
//
// Returns:
//   - string: the placeholder.
func (s Secret) String() string {
	return redacted
}
