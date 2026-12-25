// Copyright (c) Nicholas Fedor 2026 <nick@nickfedor.com>
// SPDX-License-Identifier: Apache-2.0

//go:build !js

package websocket

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestCheckHost proves that a Host field that is not a host is an error, which does not show the value.
func TestCheckHost(t *testing.T) {
	t.Parallel()

	// Each case has the header of an application and the error.
	for name, test := range map[string]struct {
		// header is the header.
		header http.Header
		// want is the error. A valid header gets as far as the transport, which fails.
		want error
	}{
		"no field":        {nil, errStub},
		"empty":           {http.Header{"Host": {""}}, errStub},
		"name with port":  {http.Header{"Host": {"broker.example.com:8083"}}, errStub},
		"IPv6 with port":  {http.Header{"Host": {"[2001:db8::1]:8083"}}, errStub},
		"not in ASCII":    {http.Header{"Host": {"bücher.example:8083"}}, errStub},
		"unused spelling": {http.Header{"Host": {"broker.example.com"}, "host": {"hidden/mqtt"}}, errStub},
		"scheme":          {http.Header{"Host": {"https://hidden.example.com"}}, errHeader},
		"space":           {http.Header{"Host": {" hidden.example.com"}}, errHeader},
		"not in Unicode":  {http.Header{"Host": {"hidden\xFF"}}, errHeader},
		"small letters":   {http.Header{"host": {"hidden.example.com/mqtt"}}, errHeader},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			options := Options{Header: test.header, HTTPClient: &http.Client{Transport: failing{}}}
			_, err := Dialer("ws://b", options)(t.Context(), "", "")
			require.ErrorIs(t, err, test.want)
			assert.NotContains(t, err.Error(), "hidden")
		})
	}
}

// TestRespell proves which fields get their usual spelling, and that the header of the application stays as it is.
func TestRespell(t *testing.T) {
	t.Parallel()

	// Each case has the header of an application and the copy that goes out.
	for name, test := range map[string]struct {
		// header is the header, and want the copy.
		header, want http.Header
	}{
		"no header":     {nil, nil},
		"usual":         {http.Header{"Host": {"a"}}, http.Header{"Host": {"a"}}},
		"small letters": {http.Header{"user-agent": {"a"}}, http.Header{"User-Agent": {"a"}}},
		"capitals":      {http.Header{"PROXY-AUTHORIZATION": {"a"}}, http.Header{"Proxy-Authorization": {"a"}}},
		"two spellings": {http.Header{"HOST": {"b"}, "Host": {"a"}}, http.Header{"Host": {"a"}}},
		"no usual one":  {http.Header{"host": {"b"}, "HOST": {"a"}}, http.Header{"Host": {"a"}}},
		"empty value":   {http.Header{"user-agent": {""}}, http.Header{"User-Agent": {""}}},
		"empty values":  {http.Header{"Host": {""}, "HOST": {""}, "host": {"a"}}, http.Header{"Host": {"a"}}},
		"other field":   {http.Header{"X-API-KEY": {"a"}}, http.Header{"X-API-KEY": {"a"}}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			before := test.header.Clone()

			assert.Equal(t, test.want, respell(test.header))
			assert.Equal(t, before, test.header)
		})
	}
}

// TestDialerSpelling proves that a field in small letters takes the place of the one that the HTTP client would send.
// This also holds for a field that the application sets when it checks a redirect, where it finds its own spelling. The
// fields for a body do not go out, because the request has none.
func TestDialerSpelling(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var hosts, agents []string

		handler := func(writer http.ResponseWriter, request *http.Request) {
			hosts = append(hosts, request.Host)
			agents = append(agents, request.Header["User-Agent"]...)

			assert.Equal(t, []string{"identity"}, request.Header["Accept-Encoding"])
			assert.Zero(t, request.ContentLength)
			assert.Empty(t, request.TransferEncoding)
			assert.NotContains(t, request.Header, "Trailer")

			if request.URL.Path == "/" {
				http.Redirect(writer, request, "/end", http.StatusFound)
			}
		}
		client := httptest.NewTestServer(t, http.HandlerFunc(handler)).Client()
		client.CheckRedirect = func(request *http.Request, via []*http.Request) error {
			assert.Contains(t, request.Header, "user-agent")
			assert.Contains(t, via[0].Header, "user-agent")
			request.Header["user-agent"] = []string{"changed"}

			return nil
		}

		header := http.Header{
			"host": {"broker.example.com"}, "user-agent": {"own"}, "accept-encoding": {"identity"},
			"content-length": {"5"}, "transfer-encoding": {"chunked"}, "trailer": {"X-End"},
		}
		_, err := Dialer("ws://example.com/", Options{Header: header, HTTPClient: client})(t.Context(), "", "")
		require.ErrorContains(t, err, "200")
		assert.Equal(t, []string{"broker.example.com", "broker.example.com"}, hosts)
		assert.Equal(t, []string{"own", "changed"}, agents)
	})
}
