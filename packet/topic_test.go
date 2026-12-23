// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package packet

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestMatch checks the examples of sections 4.7.1 to 4.7.3 and 4.8.2 of the specification and more.
func TestMatch(t *testing.T) {
	t.Parallel()

	tests := []struct {
		filter string
		name   string
		want   bool
	}{
		// The examples of section 4.7.1 of the specification.
		{"sport/tennis/player1/#", "sport/tennis/player1", true},
		{"sport/tennis/player1/#", "sport/tennis/player1/ranking", true},
		{"sport/tennis/player1/#", "sport/tennis/player1/score/wimbledon", true},
		{"sport/#", "sport", true},
		{"#", "sport/tennis", true},
		{"sport/tennis/+", "sport/tennis/player1", true},
		{"sport/tennis/+", "sport/tennis/player1/ranking", false},
		{"sport/+", "sport", false},
		{"sport/+", "sport/", true},
		{"+/+", "/finance", true},
		{"/+", "/finance", true},
		{"+", "/finance", false},

		// The examples of section 4.7.2.
		{"#", "$SYS/broker", false},
		{"+/monitor/Clients", "$SYS/monitor/Clients", false},
		{"$SYS/#", "$SYS/broker", true},
		{"$SYS/monitor/+", "$SYS/monitor/Clients", true},

		// Section 4.7.3 compares names as they are.
		{"ACCOUNTS", "Accounts", false},
		{"/finance", "finance", false},
		{"Accounts payable", "Accounts payable", true},

		// Shared subscriptions match by the filter after the share name.
		{"$share/consumer/sport/tennis/+", "sport/tennis/player1", true},
		{"$share/consumer//finance", "/finance", true},
		{"$share/consumer/#", "$SYS/broker", false},
		{"$share/consumer/$SYS/#", "$SYS/broker", true},
		{"$share/consumer/a", "$share/consumer/a", false},

		{"a/b", "a/b/c", false},
		{"a/b/c", "a/b", false},
		{"a/+/c", "a/b/c", true},
		{"a/+/c", "a//c", true},
		{"a/+/#", "a", false},
		{"a/", "a", false},
	}

	for _, test := range tests {
		assert.Equal(t, test.want, Match(test.filter, test.name), "%s with %s", test.filter, test.name)
	}
}

// TestValidateTopicFilter checks the places of wildcards, MQTT-4.7.1-1 and MQTT-4.7.1-2, the rules for
// every topic, MQTT-4.7.3-1 to 3, and those for a share name, MQTT-4.8.2-1 and MQTT-4.8.2-2. 3.1.1
// numbers the first two MQTT-4.7.1-2 and MQTT-4.7.1-3.
func TestValidateTopicFilter(t *testing.T) {
	t.Parallel()

	for _, filter := range []string{
		"a", "/", "#", "+", "a/#", "+/a/+", "a//b", "$SYS/#", "$share", "$sharing/a", "$share/g/a", "$share/g//", "$share/g/#",
		strings.Repeat("x", 65_535),
	} {
		require.NoError(t, ValidateTopicFilter(filter), filter)
	}

	for _, filter := range []string{
		"", "a#", "a/b#", "#/a", "a/#/b", "a+", "+a", "a/+b/c", "##", "\xff", "a\x00", strings.Repeat("x", 65_536),
		"$share/", "$share/g", "$share/g/", "$share//a", "$share/g+/a", "$share/#/a", "$share/g/a#",
	} {
		require.ErrorIs(t, ValidateTopicFilter(filter), ErrMalformed, filter)
	}
}

// TestValidateTopicName checks that a name has no wildcards, MQTT-4.7.0-1 of 5.0 and MQTT-4.7.1-1 of
// 3.1.1, and the rules for every topic, MQTT-4.7.3-1 to 3.
func TestValidateTopicName(t *testing.T) {
	t.Parallel()

	for _, name := range []string{"a", "/", "a//b", "$SYS/x", "é", strings.Repeat("x", 65_535)} {
		require.NoError(t, ValidateTopicName(name), name)
	}

	for _, name := range []string{"", "a/#", "a+", "\xff", "a\x00b", strings.Repeat("x", 65_536)} {
		require.ErrorIs(t, ValidateTopicName(name), ErrMalformed, name)
	}
}

// TestSplitShare splits filters with and without a share name.
func TestSplitShare(t *testing.T) {
	t.Parallel()

	for filter, want := range map[string][2]string{
		"$share/g/a/b": {"g", "a/b"},
		"$share/g//a":  {"g", "/a"},
		"$share/g":     {"", "$share/g"},
		"a/b":          {"", "a/b"},
	} {
		share, rest := SplitShare(filter)
		assert.Equal(t, want, [2]string{share, rest}, filter)
	}
}
