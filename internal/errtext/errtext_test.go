// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package errtext

import (
	"errors"
	"io/fs"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestText proves that a text of others is short, stays on one line and controls no terminal, whether a message quotes it
// or it is an error.
func TestText(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		text  string
		quote string
		err   string
	}{
		{"plain", "no more than 5 clients", `"no more than 5 clients"`, "no more than 5 clients"},
		{"empty", "", `""`, ""},
		{"other scripts", "zu viele Geräte 装置", `"zu viele Geräte 装置"`, "zu viele Geräte 装置"},
		{"line break", "bad\r\nlevel=INFO", `"bad\r\nlevel=INFO"`, `bad\r\nlevel=INFO`},
		{"terminal control", "bad\x1b[2J", `"bad\x1b[2J"`, `bad\x1b[2J`},
		{"control character above ASCII", "bad\u009b2J", `"bad\u009b2J"`, `bad\u009b2J`},
		{"line separator", "bad\u2028next", `"bad\u2028next"`, `bad\u2028next`},
		{"change of the writing direction", "bad\u202egnp", `"bad\u202egnp"`, `bad\u202egnp`},
		{"quotes", `lookup "a": it's 'b'`, `"lookup \"a\": it's 'b'"`, `lookup "a": it's 'b'`},
		{"longest", strings.Repeat("é", 500), `"` + strings.Repeat("é", 500) + `"`, strings.Repeat("é", 500)},
		{"too long", strings.Repeat("é", 501), `"` + strings.Repeat("é", 500) + `"...`, strings.Repeat("é", 500) + "..."},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, test.quote, Quote(test.text))
			require.EqualError(t, Wrap(errors.New(test.text)), test.err)
		})
	}
}

// TestWrapKeepsTheError proves that the error can still be found.
func TestWrapKeepsTheError(t *testing.T) {
	t.Parallel()

	err := Wrap(&fs.PathError{Op: "open", Path: "a\nb", Err: fs.ErrNotExist})

	require.ErrorIs(t, err, fs.ErrNotExist)

	found, ok := errors.AsType[*fs.PathError](err)
	require.True(t, ok)
	assert.Equal(t, "a\nb", found.Path)
	assert.EqualError(t, err, `open a\nb: file does not exist`)
}
