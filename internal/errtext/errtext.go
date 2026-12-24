// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package errtext

import (
	"fmt"
	"strconv"
	"strings"
	"unicode/utf8"
)

// foreignError is an error whose text others can have chosen in part.
type foreignError struct {
	// err is the error.
	err error
}

const (
	// maxLength is how many characters of a text a message holds at most.
	maxLength = 500
	// ellipsis stands for the rest of a longer text.
	ellipsis = "..."
)

// Quote quotes a text.
//
// Parameters:
//   - text: the text.
//
// Returns:
//   - string: up to 500 characters of the text in double quotes, with line breaks and control characters escaped. Three
//     dots after the quotes stand for the rest.
func Quote(text string) string {
	quote := fmt.Sprintf("%.*q", maxLength, text)

	if utf8.RuneCountInString(text) > maxLength {
		quote += ellipsis
	}

	return quote
}

// Wrap wraps an error of another package, such as one with the names in a certificate.
//
// Parameters:
//   - err: the error.
//
// Returns:
//   - error: an error that wraps it. Its text has up to 500 characters of the original, with line breaks and control
//     characters escaped. Three dots stand for the rest.
func Wrap(err error) error {
	return &foreignError{err: err}
}

// Error describes the error.
//
// Returns:
//   - string: the text of the error that it holds, short and on one line.
func (f *foreignError) Error() string {
	var text []byte

	length := 0

	for _, char := range f.err.Error() {
		if length == maxLength {
			return string(text) + ellipsis
		}

		length++

		if strconv.IsPrint(char) {
			text = utf8.AppendRune(text, char)
		} else {
			text = append(text, strings.Trim(strconv.QuoteRune(char), "'")...)
		}
	}

	return string(text)
}

// Unwrap returns the error that it holds.
//
// Returns:
//   - error: the error.
func (f *foreignError) Unwrap() error {
	return f.err
}
