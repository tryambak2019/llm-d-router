/*
Copyright 2026 The llm-d Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package actorsubstrate

import (
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func newLoopbackServer(t *testing.T, handler http.Handler) *httptest.Server {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := httptest.NewUnstartedServer(handler)
	server.Listener = listener
	server.Start()
	t.Cleanup(server.Close)
	return server
}

func TestHTTPKVControllerRequiresTLSUnlessExplicitlyAllowed(t *testing.T) {
	_, err := newHTTPKVController("http://controller.test", time.Second, false)
	require.ErrorContains(t, err, "must use HTTPS")
	_, err = newHTTPKVController("controller.test", time.Second, true)
	require.ErrorContains(t, err, "absolute HTTP URL")
	_, err = newHTTPKVController("https://controller.test", time.Second, false)
	require.ErrorContains(t, err, "requires an mTLS configuration")
}

func TestHTTPKVControllerSendsBoundedSessionOperation(t *testing.T) {
	var got kvRequest
	var gotPath string
	var decodeErr error
	server := newLoopbackServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		decodeErr = json.NewDecoder(r.Body).Decode(&got)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"applied","session_id":"session-a"}`))
	}))
	controller, err := newHTTPKVController(server.URL, time.Second, true)
	require.NoError(t, err)

	require.NoError(t, controller.Demote(t.Context(), "session-a"))
	require.Equal(t, "/v1/session-kv/demote", gotPath)
	require.NoError(t, decodeErr)
	require.Equal(t, kvRequest{SchemaVersion: 1, Operation: "demote", SessionID: "session-a"}, got)
}

func TestHTTPKVControllerRejectsUnacknowledgedOperation(t *testing.T) {
	server := newLoopbackServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	controller, err := newHTTPKVController(server.URL, time.Second, true)
	require.NoError(t, err)

	require.ErrorContains(t, controller.Prefetch(t.Context(), "session-a"), "HTTP 503")
}
