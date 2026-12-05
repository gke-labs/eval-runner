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
	"io"
	"math/rand/v2"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const (
	defaultMaxUpstreamRetries = 4
	defaultRetryBaseBackoff   = 1 * time.Second
	defaultRetryMaxBackoff    = 30 * time.Second
	maxRetryDrainBytes        = 64 * 1024
	statusOverloaded          = 529
)

func isRetryableMethod(method string) bool {
	return method == http.MethodPost || method == http.MethodGet || method == http.MethodHead
}

func isRetryableStatus(statusCode int) bool {
	return statusCode == http.StatusTooManyRequests ||
		statusCode == http.StatusServiceUnavailable ||
		statusCode == statusOverloaded
}

func retryDelay(response *http.Response, baseBackoff time.Duration, attempt int) time.Duration {
	if seconds, err := strconv.Atoi(strings.TrimSpace(response.Header.Get("Retry-After"))); err == nil && seconds >= 0 {
		if int64(seconds) >= int64(defaultRetryMaxBackoff/time.Second) {
			return defaultRetryMaxBackoff
		}
		return time.Duration(seconds) * time.Second
	}
	capped := min(baseBackoff, defaultRetryMaxBackoff)
	for range attempt {
		capped = min(capped*2, defaultRetryMaxBackoff)
	}
	if capped <= 0 {
		return 0
	}
	return time.Duration(rand.Int64N(int64(capped) + 1))
}

func sleepContext(ctx context.Context, duration time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if duration <= 0 {
		return nil
	}
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (handler *HTTPHandler) doUpstreamWithRetry(
	incoming *http.Request,
	targetURL *url.URL,
	body upstreamBody,
	stripAcceptEncoding bool,
) (*http.Response, error) {
	ctx := incoming.Context()
	runName := ExtractRunName(incoming.Header)
	baseBackoff := handler.retryBaseBackoff
	if baseBackoff <= 0 {
		baseBackoff = defaultRetryBaseBackoff
	}

	for attempt := 0; ; attempt++ {
		response, err := handler.doUpstream(incoming, targetURL, body.reader(incoming.Method), stripAcceptEncoding)
		if err != nil {
			return nil, err
		}
		if !body.replayable || !isRetryableStatus(response.StatusCode) || attempt >= defaultMaxUpstreamRetries {
			return response, nil
		}

		wait := retryDelay(response, baseBackoff, attempt)
		if deadline, hasDeadline := ctx.Deadline(); hasDeadline && time.Until(deadline) < wait {
			return response, nil
		}

		handler.retries.Add(1)
		fields := []any{
			"host", targetURL.Host,
			"statusCode", response.StatusCode,
			"attempt", attempt + 1,
			"backoff", wait.String(),
		}
		if runName != "" {
			fields = append(fields, "runName", runName)
		}
		handler.logger.Info("modelcache: retrying upstream request", fields...)

		if _, copyErr := io.Copy(io.Discard, io.LimitReader(response.Body, maxRetryDrainBytes)); copyErr != nil {
			handler.logger.V(1).Info("modelcache: drain retryable response body failed", "error", copyErr.Error())
		}
		if closeErr := response.Body.Close(); closeErr != nil {
			handler.logger.Error(closeErr, "modelcache: close retryable response body failed")
		}

		if err := sleepContext(ctx, wait); err != nil {
			return nil, err
		}
	}
}
