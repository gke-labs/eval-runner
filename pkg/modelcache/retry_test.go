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
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (fn roundTripFunc) RoundTrip(request *http.Request) (*http.Response, error) {
	return fn(request)
}

func newJSONResponse(statusCode int, body string, retryAfter string) *http.Response {
	header := http.Header{"Content-Type": {"application/json"}}
	if retryAfter != "" {
		header.Set("Retry-After", retryAfter)
	}
	return &http.Response{
		StatusCode: statusCode,
		Status:     http.StatusText(statusCode),
		Header:     header,
		Body:       io.NopCloser(strings.NewReader(body)),
	}
}

func TestHTTPHandler_RetryTransientStatusesAndRetryAfter(t *testing.T) {
	for _, testCase := range []struct {
		name       string
		mode       Mode
		statusCode int
		retryAfter string
		wantWait   time.Duration
		wantCached int
	}{
		{name: "429 with Retry-After in ModeOff", mode: ModeOff, statusCode: http.StatusTooManyRequests, retryAfter: "5", wantWait: 5 * time.Second},
		{name: "429 with capped Retry-After", mode: ModeOff, statusCode: http.StatusTooManyRequests, retryAfter: "120", wantWait: defaultRetryMaxBackoff},
		{name: "503 exponential backoff caches in ModeRecord", mode: ModeRecord, statusCode: http.StatusServiceUnavailable, wantCached: 1},
		{name: "529 exponential backoff in ModeReplay miss", mode: ModeReplay, statusCode: statusOverloaded},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				store := NewMemoryStore()
				requestBody := `{"contents":[{"role":"user","parts":[{"text":"hello"}]}]}`
				var attemptTimes []time.Time
				transport := roundTripFunc(func(request *http.Request) (*http.Response, error) {
					attemptTimes = append(attemptTimes, time.Now())
					received, _ := io.ReadAll(request.Body)
					if string(received) != requestBody {
						t.Errorf("attempt %d body = %q, want %q", len(attemptTimes), string(received), requestBody)
					}
					if len(attemptTimes) == 1 {
						return newJSONResponse(testCase.statusCode, `{"error":"overloaded"}`, testCase.retryAfter), nil
					}
					return newJSONResponse(http.StatusOK, `{"candidates":[{"finishReason":"STOP","content":{"parts":[{"text":"ok"}]}}]}`, ""), nil
				})

				upstreamURL, _ := url.Parse("https://generativelanguage.googleapis.com")
				handler := NewHTTPHandler(HTTPOptions{
					Mode:        testCase.mode,
					Store:       store,
					UpstreamURL: upstreamURL,
					Transport:   transport,
				})

				request := httptest.NewRequest(http.MethodPost, "/v1beta/models/gemini-2.5-flash:generateContent", strings.NewReader(requestBody))
				recorder := httptest.NewRecorder()
				handler.ServeHTTP(recorder, request)

				if recorder.Code != http.StatusOK || !strings.Contains(recorder.Body.String(), `"ok"`) {
					t.Fatalf("got (%d, %q), want 200 ok", recorder.Code, recorder.Body.String())
				}
				if len(attemptTimes) != 2 {
					t.Fatalf("attempts = %d, want 2", len(attemptTimes))
				}
				wait := attemptTimes[1].Sub(attemptTimes[0])
				if testCase.retryAfter != "" {
					if wait != testCase.wantWait {
						t.Errorf("retry wait = %v, want %v", wait, testCase.wantWait)
					}
				} else if wait < 0 || wait > defaultRetryBaseBackoff {
					t.Errorf("backoff wait = %v, want within [0, %v]", wait, defaultRetryBaseBackoff)
				}
				if store.Len() != testCase.wantCached {
					t.Errorf("store.Len() = %d, want %d", store.Len(), testCase.wantCached)
				}
				if stats := handler.Stats(); stats.Retries != 1 {
					t.Errorf("stats.Retries = %d, want 1", stats.Retries)
				}
			})
		})
	}
}

func TestHTTPHandler_RetryExhaustionReturnsVerbatimAndNeverCaches(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := NewMemoryStore()
		finalBody := `{"error":{"message":"still rate limited"}}`
		var attempts int
		transport := roundTripFunc(func(*http.Request) (*http.Response, error) {
			attempts++
			return newJSONResponse(http.StatusTooManyRequests, finalBody, "1"), nil
		})

		upstreamURL, _ := url.Parse("https://api.example.com")
		handler := NewHTTPHandler(HTTPOptions{
			Mode:        ModeRecord,
			Store:       store,
			UpstreamURL: upstreamURL,
			Transport:   transport,
		})

		request := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"gpt-4o"}`))
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, request)

		if recorder.Code != http.StatusTooManyRequests || recorder.Body.String() != finalBody {
			t.Fatalf("got (%d, %q), want (429, %q)", recorder.Code, recorder.Body.String(), finalBody)
		}
		if attempts != defaultMaxUpstreamRetries+1 {
			t.Fatalf("attempts = %d, want %d", attempts, defaultMaxUpstreamRetries+1)
		}
		if store.Len() != 0 {
			t.Errorf("store.Len() = %d, want 0 (429 must not be cached)", store.Len())
		}
		if stats := handler.Stats(); stats.Retries != defaultMaxUpstreamRetries {
			t.Errorf("stats.Retries = %d, want %d", stats.Retries, defaultMaxUpstreamRetries)
		}
	})
}

func TestHTTPHandler_NonRetryable4xxPassthrough(t *testing.T) {
	for _, statusCode := range []int{http.StatusBadRequest, http.StatusUnauthorized, http.StatusNotFound} {
		t.Run(fmt.Sprintf("%d", statusCode), func(t *testing.T) {
			var attempts int
			body := `{"error":"client error"}`
			transport := roundTripFunc(func(*http.Request) (*http.Response, error) {
				attempts++
				return newJSONResponse(statusCode, body, "5"), nil
			})

			upstreamURL, _ := url.Parse("https://api.example.com")
			handler := NewHTTPHandler(HTTPOptions{
				Mode:        ModeRecord,
				Store:       NewMemoryStore(),
				UpstreamURL: upstreamURL,
				Transport:   transport,
			})

			request := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"gpt-4o"}`))
			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, request)

			if recorder.Code != statusCode || recorder.Body.String() != body || attempts != 1 {
				t.Fatalf("got (%d, %q, attempts=%d), want (%d, %q, attempts=1)", recorder.Code, recorder.Body.String(), attempts, statusCode, body)
			}
		})
	}
}

func TestHTTPHandler_StreamingAndOversizedRetryBehavior(t *testing.T) {
	t.Run("alt=sse POST retries before headers start streaming", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			store := NewMemoryStore()
			var attempts int
			streamBody := "data: {\"chunk\":1}\n\n"
			transport := roundTripFunc(func(request *http.Request) (*http.Response, error) {
				attempts++
				if attempts == 1 {
					return newJSONResponse(http.StatusTooManyRequests, `{"error":"quota"}`, "1"), nil
				}
				return &http.Response{
					StatusCode: http.StatusOK,
					Status:     http.StatusText(http.StatusOK),
					Header:     http.Header{"Content-Type": {"text/event-stream"}},
					Body:       io.NopCloser(strings.NewReader(streamBody)),
				}, nil
			})

			upstreamURL, _ := url.Parse("https://generativelanguage.googleapis.com")
			handler := NewHTTPHandler(HTTPOptions{
				Mode:        ModeRecord,
				Store:       store,
				UpstreamURL: upstreamURL,
				Transport:   transport,
			})

			request := httptest.NewRequest(http.MethodPost, "/v1beta/models/gemini-2.5-flash:streamGenerateContent?alt=sse", strings.NewReader(`{"contents":[]}`))
			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, request)

			if recorder.Code != http.StatusOK || recorder.Body.String() != streamBody || attempts != 2 || store.Len() != 0 {
				t.Fatalf("got (%d, %q, attempts=%d, cached=%d), want (200, streamBody, 2, 0)", recorder.Code, recorder.Body.String(), attempts, store.Len())
			}
		})
	})

	t.Run("never retries after streaming response headers are written", func(t *testing.T) {
		var attempts atomic.Int32
		transport := roundTripFunc(func(*http.Request) (*http.Response, error) {
			attempts.Add(1)
			reader, writer := io.Pipe()
			go func() {
				_, _ = writer.Write([]byte("data: first\n\n"))
				_ = writer.CloseWithError(errors.New("stream reset"))
			}()
			return &http.Response{
				StatusCode: http.StatusOK,
				Status:     http.StatusText(http.StatusOK),
				Header:     http.Header{"Content-Type": {"text/event-stream"}},
				Body:       reader,
			}, nil
		})

		upstreamURL, _ := url.Parse("https://api.example.com")
		handler := NewHTTPHandler(HTTPOptions{Mode: ModeRecord, Store: NewMemoryStore(), UpstreamURL: upstreamURL, Transport: transport})
		request := httptest.NewRequest(http.MethodPost, "/v1/stream?alt=sse", strings.NewReader(`{"stream":true}`))
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, request)

		if recorder.Code != http.StatusOK || !strings.Contains(recorder.Body.String(), "first") || attempts.Load() != 1 {
			t.Fatalf("got (%d, %q, attempts=%d), want (200, first, 1)", recorder.Code, recorder.Body.String(), attempts.Load())
		}
	})

	t.Run("oversized body exceeding MaxBodyBytes does not retry", func(t *testing.T) {
		var attempts int
		transport := roundTripFunc(func(request *http.Request) (*http.Response, error) {
			attempts++
			_, _ = io.ReadAll(request.Body)
			return newJSONResponse(http.StatusTooManyRequests, `{"error":"too big"}`, "1"), nil
		})

		upstreamURL, _ := url.Parse("https://api.example.com")
		handler := NewHTTPHandler(HTTPOptions{Mode: ModeOff, UpstreamURL: upstreamURL, Transport: transport, MaxBodyBytes: 16})
		request := httptest.NewRequest(http.MethodPost, "/v1/generate", strings.NewReader(strings.Repeat("a", 64)))
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, request)

		if recorder.Code != http.StatusTooManyRequests || attempts != 1 {
			t.Fatalf("got (%d, attempts=%d), want (429, 1)", recorder.Code, attempts)
		}
	})
}

func TestHTTPHandler_ContextCancellationStopsRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var attempts atomic.Int32
		transport := roundTripFunc(func(*http.Request) (*http.Response, error) {
			attempts.Add(1)
			return newJSONResponse(http.StatusTooManyRequests, `{"error":"quota"}`, "10"), nil
		})

		upstreamURL, _ := url.Parse("https://api.example.com")
		handler := NewHTTPHandler(HTTPOptions{Mode: ModeOff, UpstreamURL: upstreamURL, Transport: transport})

		ctx, cancel := context.WithCancel(t.Context())
		go func() {
			time.Sleep(100 * time.Millisecond)
			cancel()
		}()

		start := time.Now()
		request := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/generate", strings.NewReader(`{}`))
		handler.ServeHTTP(httptest.NewRecorder(), request)

		if elapsed := time.Since(start); elapsed != 100*time.Millisecond || attempts.Load() != 1 {
			t.Fatalf("got elapsed=%v attempts=%d, want 100ms and 1 attempt", elapsed, attempts.Load())
		}
	})
}
