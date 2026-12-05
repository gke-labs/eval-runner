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
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gke-labs/eval-runner/pkg/replay"
	"github.com/go-logr/logr"
)

const (
	defaultMaxHTTPBodyBytes = 16 * 1024 * 1024

	// HeaderRunName is the optional internal request header carrying the Run name
	// passed to InjectCredentials and stripped before forwarding upstream.
	HeaderRunName = "X-Eval-Runner-Run"

	// RunTokenPrefix prefixes the internal per-run credential token bound via
	// service-portals ReplaceHeaders when ModelCacheBackendURL is configured.
	RunTokenPrefix = "eval-runner-run:"
)

var (
	providerCredentialHeaders = []string{
		"X-Goog-Api-Key",
		"Authorization",
		"X-Api-Key",
	}
	hopByHopHeaders = map[string]struct{}{
		"connection": {}, "keep-alive": {}, "proxy-authenticate": {}, "proxy-authorization": {},
		"te": {}, "trailer": {}, "transfer-encoding": {}, "upgrade": {},
	}
	uncachedResponseHeaders = map[string]struct{}{
		"content-length": {}, "content-encoding": {}, "date": {}, "set-cookie": {},
		"x-request-id": {}, "request-id": {}, "x-cloud-trace-context": {}, "traceparent": {}, "cf-ray": {},
	}
	sensitiveQueryParams = map[string]struct{}{
		"key": {}, "api_key": {}, "apikey": {},
	}
)

// FormatRunToken encodes runName into the internal per-run credential token.
func FormatRunToken(runName string) string {
	return RunTokenPrefix + strings.TrimSpace(runName)
}

// ExtractRunName resolves the Run name from X-Eval-Runner-Run when set, or from
// an internal per-run token carried in a provider credential header
// (x-goog-api-key, Authorization after stripping "Bearer ", or x-api-key).
func ExtractRunName(headers http.Header) string {
	if headers == nil {
		return ""
	}
	if runName := strings.TrimSpace(headers.Get(HeaderRunName)); runName != "" {
		return runName
	}
	for _, headerName := range providerCredentialHeaders {
		for _, value := range headers.Values(headerName) {
			if runName, ok := parseProviderRunToken(headerName, value); ok {
				return runName
			}
		}
	}
	return ""
}

// StripInternalHeaders removes X-Eval-Runner-Run and any internal per-run token
// values from provider credential headers so they are never forwarded upstream.
func StripInternalHeaders(headers http.Header) {
	if headers == nil {
		return
	}
	for name, values := range headers {
		if strings.EqualFold(name, HeaderRunName) {
			delete(headers, name)
			continue
		}
		if !isProviderCredentialHeader(name) {
			continue
		}
		kept := make([]string, 0, len(values))
		changed := false
		for _, value := range values {
			if _, isToken := parseProviderRunToken(name, value); isToken {
				changed = true
				continue
			}
			kept = append(kept, value)
		}
		if !changed {
			continue
		}
		if len(kept) == 0 {
			delete(headers, name)
		} else {
			headers[name] = kept
		}
	}
}

func isProviderCredentialHeader(name string) bool {
	return strings.EqualFold(name, "x-goog-api-key") ||
		strings.EqualFold(name, "Authorization") ||
		strings.EqualFold(name, "x-api-key")
}

func parseProviderRunToken(headerName string, value string) (string, bool) {
	trimmed := strings.TrimSpace(value)
	if strings.EqualFold(headerName, "Authorization") {
		const bearerPrefix = "Bearer "
		if len(trimmed) >= len(bearerPrefix) && strings.EqualFold(trimmed[:len(bearerPrefix)], bearerPrefix) {
			trimmed = strings.TrimSpace(trimmed[len(bearerPrefix):])
		}
	}
	if !strings.HasPrefix(trimmed, RunTokenPrefix) {
		return "", false
	}
	runName := strings.TrimSpace(strings.TrimPrefix(trimmed, RunTokenPrefix))
	if runName == "" {
		return "", false
	}
	return runName, true
}

// Stats holds atomic cache and retry counters observed by HTTPHandler.
type Stats struct {
	Hits    int64
	Misses  int64
	Records int64
	Retries int64
}

// HTTPOptions configures HTTPHandler.
type HTTPOptions struct {
	Mode              Mode
	Store             Store
	Normalizer        *replay.Normalizer
	UpstreamURL       *url.URL
	Transport         http.RoundTripper
	MaxBodyBytes      int64
	Logger            logr.Logger
	InjectCredentials func(ctx context.Context, runName string, req *http.Request) error
	ResolveMode       func(ctx context.Context, runName string) Mode
}

// HTTPHandler is a minimal caching reverse proxy for LLM JSON APIs, designed to
// sit behind service-portals BackendUrl where portal-node-agent preserves the
// target upstream Host header and credentials are injected either by the portal
// or centrally on cache misses via InjectCredentials.
type HTTPHandler struct {
	mu                sync.RWMutex
	mode              Mode
	store             Store
	normalizer        *replay.Normalizer
	upstreamURL       *url.URL
	transport         http.RoundTripper
	maxBodyBytes      int64
	logger            logr.Logger
	injectCredentials func(ctx context.Context, runName string, req *http.Request) error
	resolveMode       func(ctx context.Context, runName string) Mode
	retryBaseBackoff  time.Duration

	hits    atomic.Int64
	misses  atomic.Int64
	records atomic.Int64
	retries atomic.Int64
}

// NewHTTPHandler constructs an HTTPHandler from the provided options.
func NewHTTPHandler(options HTTPOptions) *HTTPHandler {
	mode := options.Mode
	if mode == "" {
		mode = ModeOff
	}
	normalizer := options.Normalizer
	if normalizer == nil {
		normalizer = defaultNormalizer()
	}
	transport := options.Transport
	if transport == nil {
		transport = http.DefaultTransport
	}
	maxBodyBytes := options.MaxBodyBytes
	if maxBodyBytes <= 0 {
		maxBodyBytes = defaultMaxHTTPBodyBytes
	}
	logger := options.Logger
	if logger.GetSink() == nil {
		logger = logr.Discard()
	}
	var upstreamCopy *url.URL
	if options.UpstreamURL != nil {
		copied := *options.UpstreamURL
		upstreamCopy = &copied
	}
	return &HTTPHandler{
		mode: mode, store: options.Store, normalizer: normalizer,
		upstreamURL: upstreamCopy, transport: transport, maxBodyBytes: maxBodyBytes,
		logger: logger, injectCredentials: options.InjectCredentials, resolveMode: options.ResolveMode,
	}
}

// Mode returns the current active cache mode.
func (handler *HTTPHandler) Mode() Mode {
	handler.mu.RLock()
	defer handler.mu.RUnlock()
	return handler.mode
}

// SetMode updates the active cache mode safely at runtime.
func (handler *HTTPHandler) SetMode(mode Mode) {
	if mode == "" {
		mode = ModeOff
	}
	handler.mu.Lock()
	handler.mode = mode
	handler.mu.Unlock()
}

// Stats returns a snapshot of the handler's cache and retry counters.
func (handler *HTTPHandler) Stats() Stats {
	return Stats{
		Hits:    handler.hits.Load(),
		Misses:  handler.misses.Load(),
		Records: handler.records.Load(),
		Retries: handler.retries.Load(),
	}
}

func (handler *HTTPHandler) effectiveMode(ctx context.Context, runName string) Mode {
	if handler.resolveMode != nil {
		if resolved := handler.resolveMode(ctx, runName); resolved != "" {
			return resolved
		}
	}
	return handler.Mode()
}

type upstreamBody struct {
	buffered   []byte
	stream     io.Reader
	replayable bool
}

func (body upstreamBody) reader(method string) io.Reader {
	if body.replayable {
		if len(body.buffered) == 0 && (method == http.MethodGet || method == http.MethodHead) {
			return nil
		}
		return bytes.NewReader(body.buffered)
	}
	return body.stream
}

// ServeHTTP handles an incoming LLM API request with optional cache lookup/recording.
func (handler *HTTPHandler) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	runName := ExtractRunName(request.Header)
	mode := handler.effectiveMode(request.Context(), runName)

	if !isRetryableMethod(request.Method) {
		handler.proxyDirect(writer, request, upstreamBody{stream: request.Body})
		return
	}

	rawRequestBody, truncated, err := readBounded(request.Body, handler.maxBodyBytes)
	if err != nil {
		http.Error(writer, "failed to read request body", http.StatusBadRequest)
		return
	}
	if truncated {
		handler.proxyDirect(writer, request, upstreamBody{
			stream: io.MultiReader(bytes.NewReader(rawRequestBody), request.Body),
		})
		return
	}

	bufferedBody := upstreamBody{buffered: rawRequestBody, replayable: true}
	if mode == ModeOff || handler.store == nil || request.Method != http.MethodPost {
		handler.proxyDirect(writer, request, bufferedBody)
		return
	}

	requestMap, ok := decodeJSONObject(rawRequestBody)
	if !ok || isStreamingRequest(request, requestMap) {
		handler.proxyDirect(writer, request, bufferedBody)
		return
	}

	targetURL, err := handler.resolveUpstreamURL(request)
	if err != nil {
		http.Error(writer, err.Error(), http.StatusBadGateway)
		return
	}

	modelName := extractHTTPModelName(request, requestMap, targetURL.Host)
	replayRequest := replay.Request{
		Model: modelName,
		ModelConfig: map[string]any{
			"method": request.Method,
			"host":   targetURL.Host,
			"path":   request.URL.Path,
			"query":  canonicalQueryForKey(request.URL.RawQuery),
		},
		Extra: requestMap,
	}

	_, requestKey, bindings, err := handler.normalizer.NormalizeRequest(replayRequest)
	if err != nil {
		handler.logger.Error(err, "modelcache: normalize HTTP request failed; proxying directly")
		handler.proxyDirect(writer, request, bufferedBody)
		return
	}
	key := cacheKey(modelName, requestKey)

	if mode == ModeReplay {
		if restored, found := lookupEntry(request.Context(), handler.store, key, bindings, handler.logger); found {
			handler.hits.Add(1)
			logCacheEvent(handler.logger, "hit", "http", mode, modelName, key, runName)
			handler.writeCachedResponse(writer, key, restored)
			return
		}
		handler.misses.Add(1)
		logCacheEvent(handler.logger, "miss", "http", mode, modelName, key, runName)
		handler.proxyDirect(writer, request, bufferedBody)
		return
	}

	handler.proxyAndRecord(writer, request, targetURL, rawRequestBody, key, bindings, mode, modelName, runName)
}

func (handler *HTTPHandler) writeCachedResponse(writer http.ResponseWriter, key string, restored replay.Response) {
	headerKeys := make([]string, 0, len(restored.Headers))
	for name := range restored.Headers {
		headerKeys = append(headerKeys, name)
	}
	slices.Sort(headerKeys)
	for _, name := range headerKeys {
		writer.Header().Set(name, restored.Headers[name])
	}
	if writer.Header().Get("Content-Type") == "" {
		writer.Header().Set("Content-Type", "application/json")
	}
	statusCode := restored.StatusCode
	if statusCode == 0 {
		statusCode = http.StatusOK
	}
	writer.WriteHeader(statusCode)
	if _, err := writer.Write(restored.RawBody); err != nil {
		handler.logger.Error(err, "modelcache: write cached HTTP response body failed", "key", key)
	}
}

func (handler *HTTPHandler) proxyAndRecord(
	writer http.ResponseWriter, incoming *http.Request, targetURL *url.URL,
	rawRequestBody []byte, key string, bindings *replay.Bindings,
	mode Mode, modelName string, runName string,
) {
	upstreamResponse, err := handler.doUpstreamWithRetry(
		incoming,
		targetURL,
		upstreamBody{buffered: rawRequestBody, replayable: true},
		true,
	)
	if err != nil {
		http.Error(writer, "upstream request failed", http.StatusBadGateway)
		return
	}
	defer func() {
		if closeErr := upstreamResponse.Body.Close(); closeErr != nil {
			handler.logger.Error(closeErr, "modelcache: close upstream response body failed")
		}
	}()

	copyResponseHeaders(writer.Header(), upstreamResponse.Header)
	writer.WriteHeader(upstreamResponse.StatusCode)

	contentType := strings.ToLower(upstreamResponse.Header.Get("Content-Type"))
	if upstreamResponse.StatusCode != http.StatusOK || strings.Contains(contentType, "text/event-stream") {
		if _, copyErr := io.Copy(writer, upstreamResponse.Body); copyErr != nil {
			handler.logger.Error(copyErr, "modelcache: stream upstream response body failed")
		}
		return
	}

	rawResponseBody, truncated, readErr := readBounded(upstreamResponse.Body, handler.maxBodyBytes)
	if len(rawResponseBody) > 0 {
		if _, writeErr := writer.Write(rawResponseBody); writeErr != nil {
			handler.logger.Error(writeErr, "modelcache: write upstream response body failed")
			return
		}
	}
	if truncated {
		if _, copyErr := io.Copy(writer, upstreamResponse.Body); copyErr != nil {
			handler.logger.Error(copyErr, "modelcache: stream remaining upstream response body failed")
		}
		return
	}
	if readErr != nil {
		return
	}

	replayResponse := replay.Response{
		StatusCode: upstreamResponse.StatusCode,
		Headers:    captureCacheableHeaders(upstreamResponse.Header),
		RawBody:    json.RawMessage(rawResponseBody),
	}
	if recordEntry(incoming.Context(), handler.store, handler.normalizer, key, replayResponse, bindings, handler.logger) {
		handler.records.Add(1)
		logCacheEvent(handler.logger, "record", "http", mode, modelName, key, runName)
	}
}

func (handler *HTTPHandler) proxyDirect(writer http.ResponseWriter, incoming *http.Request, body upstreamBody) {
	targetURL, err := handler.resolveUpstreamURL(incoming)
	if err != nil {
		http.Error(writer, err.Error(), http.StatusBadGateway)
		return
	}
	upstreamResponse, err := handler.doUpstreamWithRetry(incoming, targetURL, body, false)
	if err != nil {
		http.Error(writer, "upstream request failed", http.StatusBadGateway)
		return
	}
	defer func() {
		if closeErr := upstreamResponse.Body.Close(); closeErr != nil {
			handler.logger.Error(closeErr, "modelcache: close upstream response body failed")
		}
	}()

	copyResponseHeaders(writer.Header(), upstreamResponse.Header)
	writer.WriteHeader(upstreamResponse.StatusCode)
	if _, copyErr := io.Copy(writer, upstreamResponse.Body); copyErr != nil {
		handler.logger.Error(copyErr, "modelcache: copy upstream response body failed")
	}
}

func (handler *HTTPHandler) resolveUpstreamURL(incoming *http.Request) (*url.URL, error) {
	if handler.upstreamURL != nil {
		target := *handler.upstreamURL
		target.Path = singleJoiningSlash(handler.upstreamURL.Path, incoming.URL.Path)
		target.RawQuery = incoming.URL.RawQuery
		return &target, nil
	}
	host := strings.TrimSpace(incoming.Host)
	if host == "" {
		return nil, errors.New("missing upstream host")
	}
	scheme := "https"
	if proto := strings.ToLower(strings.TrimSpace(incoming.Header.Get("X-Forwarded-Proto"))); proto == "http" || proto == "https" {
		scheme = proto
	}
	return &url.URL{Scheme: scheme, Host: host, Path: incoming.URL.Path, RawQuery: incoming.URL.RawQuery}, nil
}

func (handler *HTTPHandler) doUpstream(incoming *http.Request, targetURL *url.URL, body io.Reader, stripAcceptEncoding bool) (*http.Response, error) {
	outbound, err := http.NewRequestWithContext(incoming.Context(), incoming.Method, targetURL.String(), body)
	if err != nil {
		return nil, err
	}
	outbound.Host = targetURL.Host
	runName := ExtractRunName(incoming.Header)
	for name, values := range incoming.Header {
		if _, hop := hopByHopHeaders[strings.ToLower(name)]; hop ||
			strings.EqualFold(name, HeaderRunName) ||
			(stripAcceptEncoding && strings.EqualFold(name, "Accept-Encoding")) {
			continue
		}
		isProviderHeader := isProviderCredentialHeader(name)
		for _, value := range values {
			if isProviderHeader {
				if _, isToken := parseProviderRunToken(name, value); isToken {
					continue
				}
			}
			outbound.Header.Add(name, value)
		}
	}
	if handler.injectCredentials != nil {
		if err := handler.injectCredentials(incoming.Context(), runName, outbound); err != nil {
			handler.logger.Error(err, "modelcache: inject credentials failed", "runName", runName)
			return nil, err
		}
	}
	return handler.transport.RoundTrip(outbound)
}

func readBounded(reader io.Reader, limit int64) ([]byte, bool, error) {
	if reader == nil {
		return nil, false, nil
	}
	data, err := io.ReadAll(io.LimitReader(reader, limit+1))
	if err != nil {
		return nil, false, err
	}
	if int64(len(data)) > limit {
		return data[:limit], true, nil
	}
	return data, false, nil
}

func decodeJSONObject(raw []byte) (map[string]any, bool) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return nil, false
	}
	decoder := json.NewDecoder(bytes.NewReader(trimmed))
	decoder.UseNumber()
	var parsed map[string]any
	if err := decoder.Decode(&parsed); err != nil || parsed == nil {
		return nil, false
	}
	return parsed, true
}

func isStreamingRequest(request *http.Request, payload map[string]any) bool {
	if streamValue, ok := payload["stream"].(bool); ok && streamValue {
		return true
	}
	return strings.EqualFold(request.URL.Query().Get("alt"), "sse")
}

func extractHTTPModelName(request *http.Request, payload map[string]any, fallbackHost string) string {
	if modelValue, ok := payload["model"].(string); ok && strings.TrimSpace(modelValue) != "" {
		return strings.TrimSpace(modelValue)
	}
	if _, after, found := strings.Cut(request.URL.Path, "/models/"); found {
		if modelPart, _, hasAction := strings.Cut(after, ":"); hasAction && modelPart != "" {
			return modelPart
		}
		if beforeSlash, _, _ := strings.Cut(after, "/"); beforeSlash != "" {
			return beforeSlash
		}
	}
	return fallbackHost
}

func canonicalQueryForKey(rawQuery string) string {
	if rawQuery == "" {
		return ""
	}
	values, err := url.ParseQuery(rawQuery)
	if err != nil {
		return rawQuery
	}
	for key := range values {
		if _, sensitive := sensitiveQueryParams[strings.ToLower(key)]; sensitive {
			values.Del(key)
		}
	}
	return values.Encode()
}

func copyResponseHeaders(destination http.Header, source http.Header) {
	for name, values := range source {
		if _, hop := hopByHopHeaders[strings.ToLower(name)]; hop {
			continue
		}
		for _, value := range values {
			destination.Add(name, value)
		}
	}
}

func captureCacheableHeaders(source http.Header) map[string]string {
	captured := make(map[string]string)
	for name, values := range source {
		lower := strings.ToLower(name)
		if _, hop := hopByHopHeaders[lower]; hop {
			continue
		}
		if _, skip := uncachedResponseHeaders[lower]; skip {
			continue
		}
		if len(values) > 0 {
			captured[http.CanonicalHeaderKey(name)] = strings.Join(values, ", ")
		}
	}
	return captured
}

func singleJoiningSlash(prefix string, suffix string) string {
	if prefix == "" || prefix == "/" {
		return suffix
	}
	prefixSlash := strings.HasSuffix(prefix, "/")
	suffixSlash := strings.HasPrefix(suffix, "/")
	if prefixSlash && suffixSlash {
		return prefix + suffix[1:]
	}
	if !prefixSlash && !suffixSlash {
		return prefix + "/" + suffix
	}
	return prefix + suffix
}
