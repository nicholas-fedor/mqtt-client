// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package packet

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// FuzzRead checks that no bytes can stop a reader, and that a packet stays the same when it is written
// and read again.
func FuzzRead(f *testing.F) {
	for _, seed := range allExchanges() {
		f.Add(seed.bytes, byte(seed.version))
	}

	f.Fuzz(func(t *testing.T, encoded []byte, version byte) {
		first, err := readOne(encoded, Version(version))
		if err != nil {
			return
		}

		again, err := Append(nil, Version(version), first)
		if err != nil {
			// Reading is more tolerant than writing.
			return
		}

		second, err := readOne(again, Version(version))
		require.NoError(t, err)

		third, err := Append(nil, Version(version), second)
		require.NoError(t, err)
		require.Equal(t, again, third)
	})
}

// matchLevels is a second implementation of the matching rules that compares slices of levels.
func matchLevels(filter, name []string) bool {
	switch {
	case len(filter) == 0:
		return len(name) == 0
	case filter[0] == "#":
		return true
	case len(name) == 0:
		return false
	default:
		return (filter[0] == "+" || filter[0] == name[0]) && matchLevels(filter[1:], name[1:])
	}
}

// FuzzMatch checks Match against the second implementation.
func FuzzMatch(f *testing.F) {
	f.Add("a/+/#", "a/b/c")
	f.Add("#", "$SYS")
	f.Add("+/", "a/")
	f.Add("a/#", "a")

	f.Fuzz(func(t *testing.T, filter, name string) {
		if ValidateTopicFilter(filter) != nil || ValidateTopicName(name) != nil {
			return
		}

		_, rest := SplitShare(filter)
		want := matchLevels(strings.Split(rest, "/"), strings.Split(name, "/"))

		if name[0] == '$' && (rest[0] == '+' || rest[0] == '#') {
			want = false
		}

		require.Equal(t, want, Match(filter, name), "%q with %q", filter, name)
	})
}
