// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

package mqtt_test

import (
	"io/fs"
	"os"
	"regexp"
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
