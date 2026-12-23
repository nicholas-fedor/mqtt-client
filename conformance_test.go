// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt_test

import (
	"fmt"
	"io/fs"
	"os"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestConformanceNamesTests checks that every test that the conformance page names is there.
func TestConformanceNamesTests(t *testing.T) {
	t.Parallel()

	page, err := os.ReadFile("docs/conformance.md")
	require.NoError(t, err)

	tests := map[string]bool{}
	declaration := regexp.MustCompile(`(?m)^func (Test\w+)\(`)

	err = fs.WalkDir(os.DirFS("."), ".", func(path string, _ fs.DirEntry, err error) error {
		if err != nil || !strings.HasSuffix(path, "_test.go") {
			return err
		}

		source, err := os.ReadFile(path)
		for _, match := range declaration.FindAllSubmatch(source, -1) {
			tests[string(match[1])] = true
		}

		return err
	})
	require.NoError(t, err)

	named := regexp.MustCompile("`(Test\\w+)`").FindAllSubmatch(page, -1)
	require.NotEmpty(t, named)

	for _, name := range named {
		assert.True(t, tests[string(name[1])], "%s is not a test", name[1])
	}
}

// TestConformanceListsEachRequirement checks that the conformance page has each requirement of both versions once,
// either as one for a client or as one for servers only.
func TestConformanceListsEachRequirement(t *testing.T) {
	t.Parallel()

	page, err := os.ReadFile("docs/conformance.md")
	require.NoError(t, err)

	// The numbers are those of the lists in the appendices of the specifications.
	for _, test := range []struct {
		version         string
		client, servers int
	}{
		{version: "5.0", client: 134, servers: 117},
		{version: "3.1.1", client: 73, servers: 68},
	} {
		t.Run(test.version, func(t *testing.T) {
			t.Parallel()

			client := requirements(t, string(page), "### MQTT "+test.version+" for a Client\n")
			servers := requirements(t, string(page), "### MQTT "+test.version+" for Servers\n")

			assert.Len(t, client, test.client)
			assert.Len(t, servers, test.servers)

			for requirement := range client {
				assert.NotContains(t, servers, requirement)
			}

			assert.Contains(t, string(page), fmt.Sprintf(
				"| %s | %d | %d | %d |", test.version, test.client+test.servers, test.client, test.servers,
			))
		})
	}
}

// requirements returns the requirements in the table under a heading, such as 3.1.2-20. It checks that the table has
// none of them twice.
func requirements(t *testing.T, page, heading string) map[string]bool {
	t.Helper()

	_, table, found := strings.Cut(page, heading)
	require.True(t, found, heading)

	table, _, _ = strings.Cut(table, "\n#")
	listed := map[string]bool{}

	for _, row := range regexp.MustCompile(`(?m)^\| (\d[\d.]*) \| ([^|]+) \|`).FindAllStringSubmatch(table, -1) {
		for numbers := range strings.SplitSeq(row[2], ", ") {
			first, last, isRange := strings.Cut(numbers, " to ")
			if !isRange {
				last = first
			}

			from, err := strconv.Atoi(first)
			require.NoError(t, err)

			to, err := strconv.Atoi(last)
			require.NoError(t, err)

			for number := from; number <= to; number++ {
				requirement := row[1] + "-" + strconv.Itoa(number)
				assert.False(t, listed[requirement], "%s is there twice", requirement)
				listed[requirement] = true
			}
		}
	}

	return listed
}
