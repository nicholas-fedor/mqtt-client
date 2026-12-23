// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package packet

import (
	"math"
	"strings"
	"unicode/utf8"
)

// validateString checks that a text can be a string of the protocol.
//
// The error names the text and does not quote it, since it can be a credential.
//
// Parameters:
//   - what: what the text is, for the error.
//   - text: the text.
//
// Returns:
//   - error: an [ErrMalformed] that says what is wrong, or nil.
func validateString(what, text string) error {
	switch {
	case len(text) > math.MaxUint16:
		return malformedf("%s is longer than %d bytes", what, math.MaxUint16)
	case !utf8.ValidString(text):
		return malformedf("%s is not valid UTF-8", what)
	case strings.ContainsRune(text, 0):
		return malformedf("%s has a null character", what)
	default:
		return nil
	}
}
