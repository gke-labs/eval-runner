// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package modelcache

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr/funcr"
)

func TestHTTPHandler_RecordAndReplayWithPlaceholderRestoration(t *testing.T) {
	store := NewMemoryStore()

	recordUUID := "550e8400-e29b-41d4-a716-446655440000"
	recordHex := "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6"
	replayUUID := "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
	replayHex := "0123456789abcdef0123456789abcdef"

	var upstreamCalls atomic.Int32
	var receivedAuthHeader atomic.Value
	upstream := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		upstreamCalls.Add(1)
		receivedAuthHeader.Store(request.Header.Get("x-goog-api-key"))
		writer.Header().Set("Content-Type", "application/json")
		writer.Header().Set("X-Upstream-Provider", "gemini")
		writer.Header().Set("X-Request-Id", "99999999-1111-2222-3333-444444444444")
		writer.WriteHeader(http.StatusOK)
		_, _ = writer.Write([]byte(`{"candidates":[{"finishReason":"STOP","content":{"parts":[{"text":"Fixed pod ` + recordUUID + ` cluster ` + recordHex + `"}]}}]}`))
	}))
	defer upstream.Close()

	upstreamURL, err := url.Parse(upstream.URL)
	if err != nil {
		t.Fatalf("parse upstream URL: %v", err)
	}

	handler := NewHTTPHandler(HTTPOptions{
		Mode:        ModeRecord,
		Store:       store,
		UpstreamURL: upstreamURL,
	})
	proxy := httptest.NewServer(handler)
	defer proxy.Close()

	// 1. Record request (with injected credential header and API key query param).
	recordBody := `{"contents":[{"role":"user","parts":[{"text":"Debug pod ` + recordUUID + ` in cluster ` + recordHex + `"}]}]}`
	recordHTTPReq, err := http.NewRequest(http.MethodPost, proxy.URL+"/v1beta/models/gemini-2.5-flash:generateContent?key=secret-1", strings.NewReader(recordBody))
	if err != nil {
		t.Fatalf("build record request: %v", err)
	}
	recordHTTPReq.Header.Set("Content-Type", "application/json")
	recordHTTPReq.Header.Set("x-goog-api-key", "injected-key")

	recordHTTPResp, err := http.DefaultClient.Do(recordHTTPReq)
	if err != nil {
		t.Fatalf("record request failed: %v", err)
	}
	recordRespBytes, _ := io.ReadAll(recordHTTPResp.Body)
	_ = recordHTTPResp.Body.Close()

	if recordHTTPResp.StatusCode != http.StatusOK {
		t.Fatalf("record status = %d, want 200", recordHTTPResp.StatusCode)
	}
	if got := receivedAuthHeader.Load(); got != "injected-key" {
		t.Errorf("upstream x-goog-api-key = %v, want injected-key", got)
	}
	if !strings.Contains(string(recordRespBytes), recordUUID) {
		t.Errorf("record response body = %s, want %s", string(recordRespBytes), recordUUID)
	}
	if upstreamCalls.Load() != 1 {
		t.Fatalf("upstream calls after record = %d, want 1", upstreamCalls.Load())
	}
	if store.Len() != 1 {
		t.Fatalf("store.Len() = %d, want 1", store.Len())
	}

	// Verify stored entry contains normalized placeholders and excludes X-Request-Id.
	for key, raw := range store.entries {
		if !strings.HasPrefix(key, "gemini-2.5-flash/") {
			t.Errorf("cache key = %q, want gemini-2.5-flash/ prefix", key)
		}
		if strings.Contains(string(raw), recordUUID) || strings.Contains(string(raw), recordHex) {
			t.Errorf("stored entry leaked raw volatile IDs: %s", string(raw))
		}
		if strings.Contains(string(raw), "99999999-1111-2222-3333-444444444444") {
			t.Errorf("stored entry should not include transient X-Request-Id header: %s", string(raw))
		}
	}

	// 2. Switch to replay mode and send request with fresh UUID, fresh hex ID, and different ?key=.
	handler.SetMode(ModeReplay)
	replayBody := `{"contents":[{"role":"user","parts":[{"text":"Debug pod ` + replayUUID + ` in cluster ` + replayHex + `"}]}]}`
	replayHTTPReq, err := http.NewRequest(http.MethodPost, proxy.URL+"/v1beta/models/gemini-2.5-flash:generateContent?key=secret-2", strings.NewReader(replayBody))
	if err != nil {
		t.Fatalf("build replay request: %v", err)
	}
	replayHTTPReq.Header.Set("Content-Type", "application/json")

	replayHTTPResp, err := http.DefaultClient.Do(replayHTTPReq)
	if err != nil {
		t.Fatalf("replay request failed: %v", err)
	}
	replayRespBytes, _ := io.ReadAll(replayHTTPResp.Body)
	_ = replayHTTPResp.Body.Close()

	if replayHTTPResp.StatusCode != http.StatusOK {
		t.Fatalf("replay status = %d, want 200", replayHTTPResp.StatusCode)
	}
	if upstreamCalls.Load() != 1 {
		t.Fatalf("upstream calls after replay hit = %d, want 1 (should not hit upstream)", upstreamCalls.Load())
	}
	if got := replayHTTPResp.Header.Get("X-Upstream-Provider"); got != "gemini" {
		t.Errorf("replay header X-Upstream-Provider = %q, want gemini", got)
	}
	if got := replayHTTPResp.Header.Get("Content-Type"); !strings.Contains(got, "application/json") {
		t.Errorf("replay Content-Type = %q, want application/json", got)
	}

	var parsed struct {
		Candidates []struct {
			Content struct {
				Parts []struct {
					Text string `json:"text"`
				} `json:"parts"`
			} `json:"content"`
		} `json:"candidates"`
	}
	if err := json.Unmarshal(replayRespBytes, &parsed); err != nil {
		t.Fatalf("unmarshal replay response: %v (body=%s)", err, string(replayRespBytes))
	}
	wantText := "Fixed pod " + replayUUID + " cluster " + replayHex
	if len(parsed.Candidates) != 1 || len(parsed.Candidates[0].Content.Parts) != 1 || parsed.Candidates[0].Content.Parts[0].Text != wantText {
		t.Errorf("replayed response text = %+v, want %q", parsed, wantText)
	}
}

func TestHTTPHandler_ReplayMissFallthroughWithoutWriteBack(t *testing.T) {
	store := NewMemoryStore()
	var upstreamCalls atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		upstreamCalls.Add(1)
		writer.Header().Set("Content-Type", "application/json")
		writer.WriteHeader(http.StatusOK)
		_, _ = writer.Write([]byte(`{"choices":[{"finish_reason":"stop","message":{"content":"live-miss"}}]}`))
	}))
	defer upstream.Close()

	upstreamURL, _ := url.Parse(upstream.URL)
	proxy := httptest.NewServer(NewHTTPHandler(HTTPOptions{
		Mode:        ModeReplay,
		Store:       store,
		UpstreamURL: upstreamURL,
	}))
	defer proxy.Close()

	body := `{"model":"gpt-4o","messages":[{"role":"user","content":"never recorded"}]}`
	for i := 1; i <= 2; i++ {
		resp, err := http.Post(proxy.URL+"/v1/chat/completions", "application/json", strings.NewReader(body))
		if err != nil {
			t.Fatalf("call %d failed: %v", i, err)
		}
		respBytes, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()

		if resp.StatusCode != http.StatusOK {
			t.Fatalf("call %d status = %d, want 200", i, resp.StatusCode)
		}
		if !strings.Contains(string(respBytes), "live-miss") {
			t.Fatalf("call %d body = %s, want live-miss", i, string(respBytes))
		}
		if store.Len() != 0 {
			t.Fatalf("call %d store.Len() = %d, want 0", i, store.Len())
		}
	}
	if upstreamCalls.Load() != 2 {
		t.Fatalf("upstream calls = %d, want 2", upstreamCalls.Load())
	}
}

func TestHTTPHandler_OffAndNonRecordableResponses(t *testing.T) {
	t.Run("ModeOff passthrough", func(t *testing.T) {
		store := NewMemoryStore()
		var upstreamCalls atomic.Int32
		upstream := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
			upstreamCalls.Add(1)
			writer.WriteHeader(http.StatusOK)
			_, _ = writer.Write([]byte(`{"choices":[{"finish_reason":"stop","message":{"content":"ok"}}]}`))
		}))
		defer upstream.Close()

		upstreamURL, _ := url.Parse(upstream.URL)
		proxy := httptest.NewServer(NewHTTPHandler(HTTPOptions{
			Mode:        ModeOff,
			Store:       store,
			UpstreamURL: upstreamURL,
		}))
		defer proxy.Close()

		resp, err := http.Post(proxy.URL+"/v1/chat/completions", "application/json", strings.NewReader(`{"model":"gpt-4o"}`))
		if err != nil {
			t.Fatalf("post failed: %v", err)
		}
		_ = resp.Body.Close()
		if upstreamCalls.Load() != 1 || store.Len() != 0 {
			t.Fatalf("calls=%d store=%d, want calls=1 store=0", upstreamCalls.Load(), store.Len())
		}
	})

	t.Run("Record skips non-200 and streaming", func(t *testing.T) {
		store := NewMemoryStore()
		upstream := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
			if request.URL.Path == "/error" {
				writer.Header().Set("Content-Type", "application/json")
				writer.WriteHeader(http.StatusTooManyRequests)
				_, _ = writer.Write([]byte(`{"error":{"message":"rate limited"}}`))
				return
			}
			writer.Header().Set("Content-Type", "text/event-stream")
			writer.WriteHeader(http.StatusOK)
			_, _ = writer.Write([]byte("data: hello\n\n"))
		}))
		defer upstream.Close()

		upstreamURL, _ := url.Parse(upstream.URL)
		handler := NewHTTPHandler(HTTPOptions{
			Mode:        ModeRecord,
			Store:       store,
			UpstreamURL: upstreamURL,
		})
		handler.retryBaseBackoff = time.Millisecond
		proxy := httptest.NewServer(handler)
		defer proxy.Close()

		errResp, err := http.Post(proxy.URL+"/error", "application/json", strings.NewReader(`{"model":"gpt-4o"}`))
		if err != nil {
			t.Fatalf("error post failed: %v", err)
		}
		errBody, _ := io.ReadAll(errResp.Body)
		_ = errResp.Body.Close()
		if errResp.StatusCode != http.StatusTooManyRequests || !strings.Contains(string(errBody), "rate limited") {
			t.Fatalf("got (%d, %s), want (429, rate limited)", errResp.StatusCode, string(errBody))
		}

		streamResp, err := http.Post(proxy.URL+"/stream", "application/json", strings.NewReader(`{"model":"gpt-4o","stream":true}`))
		if err != nil {
			t.Fatalf("stream post failed: %v", err)
		}
		streamBody, _ := io.ReadAll(streamResp.Body)
		_ = streamResp.Body.Close()
		if streamResp.StatusCode != http.StatusOK || !bytes.Contains(streamBody, []byte("data: hello")) {
			t.Fatalf("got (%d, %s), want (200, data: hello)", streamResp.StatusCode, string(streamBody))
		}

		if store.Len() != 0 {
			t.Fatalf("store.Len() = %d, want 0 for non-200 and streaming responses", store.Len())
		}
	})
}

func TestHTTPHandler_HostDerivedUpstreamForServicePortals(t *testing.T) {
	store := NewMemoryStore()
	var upstreamCalls atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		upstreamCalls.Add(1)
		writer.Header().Set("Content-Type", "application/json")
		writer.WriteHeader(http.StatusOK)
		_, _ = writer.Write([]byte(`{"choices":[{"finish_reason":"stop","message":{"content":"via-host"}}]}`))
	}))
	defer upstream.Close()

	upstreamURL, _ := url.Parse(upstream.URL)
	// No fixed UpstreamURL: simulates service-portals BackendUrl forwarding where Host is the upstream authority.
	handler := NewHTTPHandler(HTTPOptions{
		Mode:  ModeRecord,
		Store: store,
	})

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"gpt-4o","messages":[{"role":"user","content":"hi"}]}`))
	req.Host = upstreamURL.Host
	req.Header.Set("X-Forwarded-Proto", "http")
	req.Header.Set("Content-Type", "application/json")

	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, req)
	if recorder.Code != http.StatusOK || !strings.Contains(recorder.Body.String(), "via-host") {
		t.Fatalf("record response = (%d, %s), want (200, via-host)", recorder.Code, recorder.Body.String())
	}
	if upstreamCalls.Load() != 1 || store.Len() != 1 {
		t.Fatalf("after record: calls=%d store=%d, want 1/1", upstreamCalls.Load(), store.Len())
	}

	handler.SetMode(ModeReplay)
	replayReq := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"gpt-4o","messages":[{"role":"user","content":"hi"}]}`))
	replayReq.Host = upstreamURL.Host
	replayReq.Header.Set("X-Forwarded-Proto", "http")
	replayReq.Header.Set("Content-Type", "application/json")

	replayRecorder := httptest.NewRecorder()
	handler.ServeHTTP(replayRecorder, replayReq)
	if replayRecorder.Code != http.StatusOK || !strings.Contains(replayRecorder.Body.String(), "via-host") {
		t.Fatalf("replay response = (%d, %s), want (200, via-host)", replayRecorder.Code, replayRecorder.Body.String())
	}
	if upstreamCalls.Load() != 1 {
		t.Fatalf("upstream calls after replay = %d, want 1", upstreamCalls.Load())
	}
}

func TestHTTPHandler_InjectCredentials(t *testing.T) {
	store := NewMemoryStore()

	recordUUID := "550e8400-e29b-41d4-a716-446655440000"
	replayUUID := "11111111-2222-3333-4444-555555555555"

	var upstreamCalls atomic.Int32
	var lastUpstreamAuth atomic.Value
	var lastUpstreamRunHeader atomic.Value
	upstream := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		upstreamCalls.Add(1)
		lastUpstreamAuth.Store(request.Header.Get("Authorization"))
		lastUpstreamRunHeader.Store(request.Header.Get(HeaderRunName))
		writer.Header().Set("Content-Type", "application/json")
		writer.WriteHeader(http.StatusOK)
		_, _ = writer.Write([]byte(`{"choices":[{"finish_reason":"stop","message":{"content":"answer for ` + recordUUID + `"}}]}`))
	}))
	defer upstream.Close()

	upstreamURL, err := url.Parse(upstream.URL)
	if err != nil {
		t.Fatalf("parse upstream URL: %v", err)
	}

	var injectCalls atomic.Int32
	var lastInjectRunName atomic.Value
	var injectErr atomic.Value
	handler := NewHTTPHandler(HTTPOptions{
		Mode:        ModeRecord,
		Store:       store,
		UpstreamURL: upstreamURL,
		InjectCredentials: func(_ context.Context, runName string, req *http.Request) error {
			injectCalls.Add(1)
			lastInjectRunName.Store(runName)
			if errVal, ok := injectErr.Load().(error); ok && errVal != nil {
				return errVal
			}
			req.Header.Set("Authorization", "Bearer token-for-"+runName)
			return nil
		},
	})
	proxy := httptest.NewServer(handler)
	defer proxy.Close()

	send := func(t *testing.T, runName string, prompt string) *http.Response {
		t.Helper()
		body := `{"model":"gpt-4o","messages":[{"role":"user","content":"` + prompt + `"}]}`
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, proxy.URL+"/v1/chat/completions", strings.NewReader(body))
		if err != nil {
			t.Fatalf("build request: %v", err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(HeaderRunName, runName)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("do request: %v", err)
		}
		return resp
	}

	// 1. Record mode: InjectCredentials runs with runName, internal header is stripped upstream, response is cached.
	recResp := send(t, "run-record-1", "debug pod "+recordUUID)
	_, _ = io.ReadAll(recResp.Body)
	_ = recResp.Body.Close()
	if recResp.StatusCode != http.StatusOK {
		t.Fatalf("record status = %d, want 200", recResp.StatusCode)
	}
	if injectCalls.Load() != 1 || lastInjectRunName.Load() != "run-record-1" {
		t.Fatalf("record injectCalls=%d runName=%v, want 1 / run-record-1", injectCalls.Load(), lastInjectRunName.Load())
	}
	if lastUpstreamAuth.Load() != "Bearer token-for-run-record-1" {
		t.Errorf("upstream Authorization = %v, want Bearer token-for-run-record-1", lastUpstreamAuth.Load())
	}
	if lastUpstreamRunHeader.Load() != "" {
		t.Errorf("upstream %s header was not stripped: got %q", HeaderRunName, lastUpstreamRunHeader.Load())
	}

	// 2. Replay hit: InjectCredentials must NOT be invoked and upstream must NOT be called.
	handler.SetMode(ModeReplay)
	hitResp := send(t, "run-replay-hit", "debug pod "+replayUUID)
	hitBody, _ := io.ReadAll(hitResp.Body)
	_ = hitResp.Body.Close()
	if hitResp.StatusCode != http.StatusOK {
		t.Fatalf("replay hit status = %d, want 200", hitResp.StatusCode)
	}
	if !strings.Contains(string(hitBody), "answer for "+replayUUID) {
		t.Errorf("replay hit body = %s, want restored UUID %s", string(hitBody), replayUUID)
	}
	if injectCalls.Load() != 1 {
		t.Errorf("InjectCredentials was invoked on cache hit: calls=%d, want 1", injectCalls.Load())
	}
	if upstreamCalls.Load() != 1 {
		t.Errorf("upstreamCalls on cache hit = %d, want 1", upstreamCalls.Load())
	}

	// 3. Replay miss: InjectCredentials IS invoked and internal header is stripped upstream.
	missResp := send(t, "run-replay-miss", "uncached prompt")
	_, _ = io.ReadAll(missResp.Body)
	_ = missResp.Body.Close()
	if missResp.StatusCode != http.StatusOK {
		t.Fatalf("replay miss status = %d, want 200", missResp.StatusCode)
	}
	if injectCalls.Load() != 2 || lastInjectRunName.Load() != "run-replay-miss" {
		t.Fatalf("replay miss injectCalls=%d runName=%v, want 2 / run-replay-miss", injectCalls.Load(), lastInjectRunName.Load())
	}
	if lastUpstreamAuth.Load() != "Bearer token-for-run-replay-miss" {
		t.Errorf("upstream Authorization on miss = %v, want Bearer token-for-run-replay-miss", lastUpstreamAuth.Load())
	}
	if lastUpstreamRunHeader.Load() != "" {
		t.Errorf("upstream %s header on miss was not stripped: got %q", HeaderRunName, lastUpstreamRunHeader.Load())
	}
	if upstreamCalls.Load() != 2 {
		t.Errorf("upstreamCalls on miss = %d, want 2", upstreamCalls.Load())
	}

	// 4. InjectCredentials error: returns 502 Bad Gateway without calling upstream.
	injectErr.Store(errors.New("secret lookup failed"))
	errResp := send(t, "run-inject-error", "another uncached prompt")
	_, _ = io.ReadAll(errResp.Body)
	_ = errResp.Body.Close()
	if errResp.StatusCode != http.StatusBadGateway {
		t.Fatalf("inject error status = %d, want 502", errResp.StatusCode)
	}
	if injectCalls.Load() != 3 {
		t.Errorf("injectCalls after error = %d, want 3", injectCalls.Load())
	}
	if upstreamCalls.Load() != 2 {
		t.Errorf("upstream should not be called when InjectCredentials fails: calls=%d, want 2", upstreamCalls.Load())
	}
}

func TestExtractRunNameAndStripInternalHeaders(t *testing.T) {
	testCases := []struct {
		name    string
		headers http.Header
		want    string
	}{
		{
			name:    "X-Eval-Runner-Run takes precedence",
			headers: http.Header{HeaderRunName: {"run-explicit"}, "X-Goog-Api-Key": {FormatRunToken("run-token")}},
			want:    "run-explicit",
		},
		{
			name:    "x-goog-api-key per-run token",
			headers: http.Header{"X-Goog-Api-Key": {FormatRunToken("run-gemini")}},
			want:    "run-gemini",
		},
		{
			name:    "Authorization Bearer per-run token",
			headers: http.Header{"Authorization": {"Bearer " + FormatRunToken("run-openai")}},
			want:    "run-openai",
		},
		{
			name:    "x-api-key per-run token",
			headers: http.Header{"X-Api-Key": {FormatRunToken("run-anthropic")}},
			want:    "run-anthropic",
		},
		{
			name:    "non-token real key is ignored",
			headers: http.Header{"Authorization": {"Bearer sk-real-key"}, "X-Goog-Api-Key": {"AIza-real"}},
			want:    "",
		},
		{
			name:    "empty token suffix is ignored",
			headers: http.Header{"X-Goog-Api-Key": {RunTokenPrefix}},
			want:    "",
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			if got := ExtractRunName(testCase.headers); got != testCase.want {
				t.Errorf("ExtractRunName() = %q, want %q", got, testCase.want)
			}
			copied := testCase.headers.Clone()
			StripInternalHeaders(copied)
			if got := copied.Get(HeaderRunName); got != "" {
				t.Errorf("StripInternalHeaders left %s=%q", HeaderRunName, got)
			}
			if got := ExtractRunName(copied); got != "" {
				t.Errorf("StripInternalHeaders left extractable run name %q in headers %v", got, copied)
			}
		})
	}
}

func TestHTTPHandler_ResolveModeStatsLogsAndTokenStripping(t *testing.T) {
	store := NewMemoryStore()
	recordUUID := "550e8400-e29b-41d4-a716-446655440000"
	replayUUID := "11111111-2222-3333-4444-555555555555"

	var logMu sync.Mutex
	var logLines []string
	logger := funcr.New(func(prefix, args string) {
		logMu.Lock()
		logLines = append(logLines, prefix+" "+args)
		logMu.Unlock()
	}, funcr.Options{})

	var upstreamCalls atomic.Int32
	var lastUpstreamGoogleKey atomic.Value
	upstream := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		upstreamCalls.Add(1)
		lastUpstreamGoogleKey.Store(request.Header.Get("x-goog-api-key"))
		writer.Header().Set("Content-Type", "application/json")
		writer.WriteHeader(http.StatusOK)
		_, _ = writer.Write([]byte(`{"candidates":[{"content":{"parts":[{"text":"answer for ` + recordUUID + `"}]}}]}`))
	}))
	defer upstream.Close()

	upstreamURL, err := url.Parse(upstream.URL)
	if err != nil {
		t.Fatalf("parse upstream URL: %v", err)
	}

	runModes := map[string]Mode{
		"run-record": ModeRecord,
		"run-replay": ModeReplay,
	}

	handler := NewHTTPHandler(HTTPOptions{
		Mode:        ModeOff,
		Store:       store,
		UpstreamURL: upstreamURL,
		Logger:      logger,
		ResolveMode: func(_ context.Context, runName string) Mode {
			if mode, ok := runModes[runName]; ok {
				return mode
			}
			return ModeOff
		},
	})
	proxy := httptest.NewServer(handler)
	defer proxy.Close()

	send := func(t *testing.T, runName string, prompt string) (int, string) {
		t.Helper()
		body := `{"contents":[{"role":"user","parts":[{"text":"` + prompt + `"}]}]}`
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, proxy.URL+"/v1beta/models/gemini-2.5-flash:generateContent", strings.NewReader(body))
		if err != nil {
			t.Fatalf("build request: %v", err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("x-goog-api-key", FormatRunToken(runName))
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("do request: %v", err)
		}
		raw, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		return resp.StatusCode, string(raw)
	}

	// 1. Run with mode=record records while cluster mode stays off; internal run token is stripped upstream.
	status, _ := send(t, "run-record", "debug "+recordUUID)
	if status != http.StatusOK {
		t.Fatalf("record status = %d, want 200", status)
	}
	if upstreamKey, _ := lastUpstreamGoogleKey.Load().(string); upstreamKey != "" {
		t.Errorf("internal per-run token leaked upstream in x-goog-api-key: %q", upstreamKey)
	}
	if stats := handler.Stats(); stats != (Stats{Hits: 0, Misses: 0, Records: 1}) {
		t.Errorf("stats after record = %+v, want {Hits:0 Misses:0 Records:1}", stats)
	}

	// 2. Run with mode=replay hits cache with restored UUID and 0 upstream calls.
	status, body := send(t, "run-replay", "debug "+replayUUID)
	if status != http.StatusOK || !strings.Contains(body, "answer for "+replayUUID) {
		t.Fatalf("replay hit = (%d, %s), want (200, contains %s)", status, body, replayUUID)
	}
	if upstreamCalls.Load() != 1 {
		t.Errorf("upstream calls after replay hit = %d, want 1", upstreamCalls.Load())
	}
	if stats := handler.Stats(); stats != (Stats{Hits: 1, Misses: 0, Records: 1}) {
		t.Errorf("stats after replay hit = %+v, want {Hits:1 Misses:0 Records:1}", stats)
	}

	// 3. Run with mode=replay misses on different prompt and falls through to upstream.
	status, _ = send(t, "run-replay", "brand new prompt")
	if status != http.StatusOK {
		t.Fatalf("replay miss status = %d, want 200", status)
	}
	if upstreamCalls.Load() != 2 {
		t.Errorf("upstream calls after replay miss = %d, want 2", upstreamCalls.Load())
	}
	if stats := handler.Stats(); stats != (Stats{Hits: 1, Misses: 1, Records: 1}) {
		t.Errorf("stats after replay miss = %+v, want {Hits:1 Misses:1 Records:1}", stats)
	}

	// 4. Run without override inherits cluster mode (off) and does not change cache stats.
	status, _ = send(t, "run-default-off", "debug "+replayUUID)
	if status != http.StatusOK {
		t.Fatalf("default off status = %d, want 200", status)
	}
	if upstreamCalls.Load() != 3 {
		t.Errorf("upstream calls after default off = %d, want 3", upstreamCalls.Load())
	}
	if stats := handler.Stats(); stats != (Stats{Hits: 1, Misses: 1, Records: 1}) {
		t.Errorf("stats after default off = %+v, want unchanged {Hits:1 Misses:1 Records:1}", stats)
	}

	logMu.Lock()
	allLogs := strings.Join(logLines, "\n")
	logMu.Unlock()
	for _, want := range []string{
		`"msg"="modelcache: record"`,
		`"msg"="modelcache: hit"`,
		`"msg"="modelcache: miss"`,
		`"source"="http"`,
		`"model"="gemini-2.5-flash"`,
		`"runName"="run-record"`,
		`"runName"="run-replay"`,
	} {
		if !strings.Contains(allLogs, want) {
			t.Errorf("expected log substring %q in:\n%s", want, allLogs)
		}
	}
}
