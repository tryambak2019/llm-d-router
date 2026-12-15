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
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const maxKVControllerResponseBytes = 4096

type httpKVController struct {
	address string
	client  *http.Client
}

type kvRequest struct {
	SchemaVersion int    `json:"schema_version"`
	Operation     string `json:"operation"`
	SessionID     string `json:"session_id"`
}

type kvResponse struct {
	Status    string `json:"status"`
	SessionID string `json:"session_id"`
}

func newHTTPKVController(address string, timeout time.Duration, allowInsecure bool) (*httpKVController, error) {
	return newHTTPKVControllerWithTLS(address, timeout, allowInsecure, nil)
}

func newHTTPKVControllerWithTLS(address string, timeout time.Duration, allowInsecure bool, tlsConfig *tls.Config) (*httpKVController, error) {
	parsed, err := url.Parse(address)
	if err != nil {
		return nil, fmt.Errorf("parse KV controller address: %w", err)
	}
	if parsed.Host == "" || (parsed.Scheme != "https" && parsed.Scheme != "http") {
		return nil, errors.New("KV controller address must be an absolute HTTP URL")
	}
	if parsed.Scheme != "https" && !allowInsecure {
		return nil, errors.New("KV controller address must use HTTPS")
	}
	if parsed.Scheme == "https" && tlsConfig == nil {
		return nil, errors.New("KV controller HTTPS requires an mTLS configuration")
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.TLSClientConfig = tlsConfig
	return &httpKVController{
		address: strings.TrimRight(address, "/"),
		client:  &http.Client{Timeout: timeout, Transport: transport},
	}, nil
}

func (c *httpKVController) Demote(ctx context.Context, sessionID string) error {
	return c.apply(ctx, "demote", sessionID)
}

func (c *httpKVController) Prefetch(ctx context.Context, sessionID string) error {
	return c.apply(ctx, "prefetch", sessionID)
}

func (c *httpKVController) Release(ctx context.Context, sessionID string) error {
	return c.apply(ctx, "release", sessionID)
}

func (c *httpKVController) apply(ctx context.Context, operation, sessionID string) error {
	payload, err := json.Marshal(kvRequest{SchemaVersion: 1, Operation: operation, SessionID: sessionID})
	if err != nil {
		return fmt.Errorf("encode KV %s request: %w", operation, err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.address+"/v1/session-kv/"+operation, bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("create KV %s request: %w", operation, err)
	}
	req.Header.Set("Content-Type", "application/json")
	response, err := c.client.Do(req)
	if err != nil {
		return fmt.Errorf("send KV %s request: %w", operation, err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(io.LimitReader(response.Body, maxKVControllerResponseBytes+1))
	if err != nil {
		return fmt.Errorf("read KV %s response: %w", operation, err)
	}
	if len(body) > maxKVControllerResponseBytes {
		return fmt.Errorf("KV %s response exceeds %d bytes", operation, maxKVControllerResponseBytes)
	}
	if response.StatusCode < http.StatusOK || response.StatusCode >= http.StatusMultipleChoices {
		return fmt.Errorf("KV %s controller returned HTTP %d", operation, response.StatusCode)
	}
	var result kvResponse
	if err := json.Unmarshal(body, &result); err != nil {
		return fmt.Errorf("decode KV %s response: %w", operation, err)
	}
	if result.SessionID != sessionID || (result.Status != "applied" && result.Status != "unchanged") {
		return fmt.Errorf("KV %s controller returned an invalid acknowledgement", operation)
	}
	return nil
}
