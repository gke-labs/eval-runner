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

package sandboxclient

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"os"
	"path"
	"strings"
	"time"

	"github.com/gke-labs/eval-runner/pkg/discovery"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	processv1 "sigs.k8s.io/agent-sandbox/packages/sandboxd/spec/process/v1"
)

const (
	// DefaultGRPCPort is the default port for sandboxd gRPC ProcessService.
	DefaultGRPCPort = 9090

	// DefaultRESTPort is the default port for sandboxd REST FilesystemService.
	DefaultRESTPort = 8080

	// DefaultHTTPTimeout is the default timeout for REST HTTP operations.
	DefaultHTTPTimeout = 30 * time.Second

	// DefaultReadFileLimit is the default maximum size for files read via REST (10 MiB).
	DefaultReadFileLimit = 10 * 1024 * 1024

	// DefaultGRPCHeadroom is the additional buffer allocated for gRPC message overhead and
	// small excess output before gRPC's MaxCallRecvMsgSize triggers ResourceExhausted (4 MiB).
	DefaultGRPCHeadroom = 4 * 1024 * 1024

	// DefaultKeepaliveTime is the default duration after which a keepalive ping is sent if no activity is seen.
	// Defaults to 5 minutes to satisfy grpc-go's default server EnforcementPolicy.MinTime (5m) and avoid
	// GOAWAY too_many_pings on quiet unary RPCs.
	DefaultKeepaliveTime = 5 * time.Minute

	// DefaultKeepaliveTimeout is the default duration to wait for keepalive ping ack before closing the transport.
	DefaultKeepaliveTimeout = 20 * time.Second
)

// DefaultKeepaliveParams defines the default client keepalive configuration
// for detecting dead transport to sandboxd pods.
var DefaultKeepaliveParams = keepalive.ClientParameters{
	Time:                DefaultKeepaliveTime,
	Timeout:             DefaultKeepaliveTimeout,
	PermitWithoutStream: false,
}

// ProcessConfig configures a process execution in the sandbox.
type ProcessConfig struct {
	Command []string
	Cwd     string
	Env     map[string]string
}

// ExecuteResult holds the outcome of a process execution.
type ExecuteResult struct {
	ExitCode int
	Stdout   string
	Stderr   string
}

// Client interacts with a sandbox pod running sandboxd.
type Client interface {
	// Execute synchronously runs a command in the sandbox.
	Execute(ctx context.Context, cfg ProcessConfig) (*ExecuteResult, error)

	// StartAsync launches a detached command in the sandbox under executionID and returns immediately.
	StartAsync(ctx context.Context, executionID string, cfg ProcessConfig) error

	// PollAsync inspects the state and captured output of a previously started async task.
	PollAsync(ctx context.Context, executionID string) (*AsyncTaskStatus, error)

	// ReadFile retrieves a file from the sandbox filesystem via REST.
	ReadFile(ctx context.Context, path string) ([]byte, error)

	// WriteFile writes content to a file in the sandbox filesystem via REST,
	// creating parent directories automatically and setting the given Unix file mode.
	WriteFile(ctx context.Context, filePath string, data []byte, mode os.FileMode) error

	// Close releases any underlying network connections.
	Close() error
}

// Factory creates Client instances for sandbox pod IPs.
type Factory interface {
	NewClient(podIP string, opts ...Option) (Client, error)
}

// FactoryFunc adapts a function into a Factory.
type FactoryFunc func(podIP string, opts ...Option) (Client, error)

// NewClient implements Factory.
func (f FactoryFunc) NewClient(podIP string, opts ...Option) (Client, error) {
	return f(podIP, opts...)
}

// ClientOptions configures a Client instance.
type ClientOptions struct {
	GRPCPort           int
	RESTPort           int
	WorkspaceRoot      string
	StdoutLimit        int64
	StderrLimit        int64
	ReadFileLimit      int64
	MaxCallRecvMsgSize int
	AuthToken          string
	TLSConfig          *tls.Config
	HTTPClient         *http.Client
	KeepaliveParams    *keepalive.ClientParameters
}

// Option configures ClientOptions.
type Option func(*ClientOptions)

// WithWorkspaceRoot overrides the sandboxd --root-dir path used for async task state
// and working directory translation.
func WithWorkspaceRoot(workspaceRoot string) Option {
	return func(o *ClientOptions) {
		o.WorkspaceRoot = workspaceRoot
	}
}

// WithKeepaliveParams overrides the gRPC keepalive parameters.
func WithKeepaliveParams(kp keepalive.ClientParameters) Option {
	return func(o *ClientOptions) {
		o.KeepaliveParams = &kp
	}
}

// WithTLSConfig sets the TLS configuration for connecting to sandboxd over mTLS.
func WithTLSConfig(tlsConfig *tls.Config) Option {
	return func(o *ClientOptions) {
		o.TLSConfig = tlsConfig
	}
}

// WithGRPCPort overrides the gRPC port.
func WithGRPCPort(port int) Option {
	return func(o *ClientOptions) {
		o.GRPCPort = port
	}
}

// WithRESTPort overrides the REST port.
func WithRESTPort(port int) Option {
	return func(o *ClientOptions) {
		o.RESTPort = port
	}
}

// WithStdoutLimit overrides the stdout limit.
func WithStdoutLimit(limit int64) Option {
	return func(o *ClientOptions) {
		o.StdoutLimit = limit
	}
}

// WithStderrLimit overrides the stderr limit.
func WithStderrLimit(limit int64) Option {
	return func(o *ClientOptions) {
		o.StderrLimit = limit
	}
}

// WithReadFileLimit overrides the file read limit.
func WithReadFileLimit(limit int64) Option {
	return func(o *ClientOptions) {
		o.ReadFileLimit = limit
	}
}

// WithMaxCallRecvMsgSize overrides the maximum message size the gRPC client can receive.
func WithMaxCallRecvMsgSize(size int) Option {
	return func(o *ClientOptions) {
		o.MaxCallRecvMsgSize = size
	}
}

// WithAuthToken sets the bearer token for authenticating with sandboxd.
func WithAuthToken(token string) Option {
	return func(o *ClientOptions) {
		o.AuthToken = token
	}
}

// WithHTTPClient overrides the HTTP client.
func WithHTTPClient(client *http.Client) Option {
	return func(o *ClientOptions) {
		o.HTTPClient = client
	}
}

type sandboxdClient struct {
	grpcConn      *grpc.ClientConn
	processClient processv1.ProcessServiceClient
	httpClient    *http.Client
	restBaseURL   string
	workspaceRoot string
	stdoutLimit   int64
	stderrLimit   int64
	readFileLimit int64
	authToken     string
}

// DefaultFactory returns a Factory that constructs sandboxd clients with the provided default options.
func DefaultFactory(defaultOpts ...Option) Factory {
	return FactoryFunc(func(podIP string, opts ...Option) (Client, error) {
		combined := make([]Option, 0, len(defaultOpts)+len(opts))
		combined = append(combined, defaultOpts...)
		combined = append(combined, opts...)
		return New(podIP, combined...)
	})
}

// New creates a new Client connected to sandboxd on the given pod IP.
func New(podIP string, opts ...Option) (Client, error) {
	if podIP == "" {
		return nil, fmt.Errorf("pod IP is required")
	}

	options := ClientOptions{
		GRPCPort:      DefaultGRPCPort,
		RESTPort:      DefaultRESTPort,
		StdoutLimit:   discovery.MaxStdoutBytes,
		StderrLimit:   discovery.MaxStderrBytes,
		ReadFileLimit: DefaultReadFileLimit,
	}
	for _, opt := range opts {
		opt(&options)
	}

	var dialOpts []grpc.DialOption
	if options.TLSConfig != nil {
		dialOpts = append(dialOpts, grpc.WithTransportCredentials(credentials.NewTLS(options.TLSConfig)))
	} else {
		dialOpts = append(dialOpts, grpc.WithTransportCredentials(insecure.NewCredentials()))
	}
	maxRecvMsgSize := options.MaxCallRecvMsgSize
	if maxRecvMsgSize <= 0 {
		maxRecvMsgSize = int(options.StdoutLimit + options.StderrLimit + DefaultGRPCHeadroom)
	}
	dialOpts = append(dialOpts, grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(maxRecvMsgSize)))

	kp := DefaultKeepaliveParams
	if options.KeepaliveParams != nil {
		kp = *options.KeepaliveParams
	}
	dialOpts = append(dialOpts, grpc.WithKeepaliveParams(kp))

	if options.AuthToken != "" {
		token := options.AuthToken
		dialOpts = append(dialOpts,
			grpc.WithUnaryInterceptor(func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, callOpts ...grpc.CallOption) error {
				ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+token)
				return invoker(ctx, method, req, reply, cc, callOpts...)
			}),
			grpc.WithStreamInterceptor(func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, callOpts ...grpc.CallOption) (grpc.ClientStream, error) {
				ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+token)
				return streamer(ctx, desc, cc, method, callOpts...)
			}),
		)
	}

	grpcTarget := net.JoinHostPort(podIP, fmt.Sprintf("%d", options.GRPCPort))
	conn, err := grpc.NewClient(
		grpcTarget,
		dialOpts...,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to create gRPC client for %s: %w", grpcTarget, err)
	}

	httpClient := options.HTTPClient
	if httpClient == nil {
		var transport http.RoundTripper
		if options.TLSConfig != nil {
			t := http.DefaultTransport.(*http.Transport).Clone()
			t.TLSClientConfig = options.TLSConfig
			transport = t
		}
		httpClient = &http.Client{
			Transport: transport,
			Timeout:   DefaultHTTPTimeout,
		}
	}

	scheme := "http"
	if options.TLSConfig != nil {
		scheme = "https"
	}
	restBaseURL := fmt.Sprintf("%s://%s", scheme, net.JoinHostPort(podIP, fmt.Sprintf("%d", options.RESTPort)))

	workspaceRoot := strings.TrimSpace(options.WorkspaceRoot)
	if workspaceRoot == "" {
		workspaceRoot = defaultWorkspaceRoot
	}

	return &sandboxdClient{
		grpcConn:      conn,
		processClient: processv1.NewProcessServiceClient(conn),
		httpClient:    httpClient,
		restBaseURL:   restBaseURL,
		workspaceRoot: workspaceRoot,
		stdoutLimit:   options.StdoutLimit,
		stderrLimit:   options.StderrLimit,
		readFileLimit: options.ReadFileLimit,
		authToken:     options.AuthToken,
	}, nil
}

func (c *sandboxdClient) effectiveStdoutLimit() int64 {
	if c.stdoutLimit > 0 {
		return c.stdoutLimit
	}
	return discovery.MaxStdoutBytes
}

func (c *sandboxdClient) effectiveStderrLimit() int64 {
	if c.stderrLimit > 0 {
		return c.stderrLimit
	}
	return discovery.MaxStderrBytes
}

func isAbsolutePathOutsideRoot(cwd, workspaceRoot string) bool {
	if !path.IsAbs(cwd) {
		return false
	}
	cleanRoot := path.Clean(workspaceRoot)
	if cleanRoot == "" || cleanRoot == "." {
		cleanRoot = defaultWorkspaceRoot
	}
	if cleanRoot == "/" {
		return false
	}
	cleanCwd := path.Clean(cwd)
	return cleanCwd != cleanRoot && !strings.HasPrefix(cleanCwd, cleanRoot+"/")
}

func (c *sandboxdClient) Execute(ctx context.Context, cfg ProcessConfig) (*ExecuteResult, error) {
	command := cfg.Command
	cwd := cfg.Cwd
	if len(command) > 0 && isAbsolutePathOutsideRoot(cwd, c.workspaceRoot) {
		// sandboxd confines ProcessConfig.Cwd under its --root-dir (/var/lib/eval-runner),
		// turning "/app" or "/workspace" into "<root-dir>/app". Change directory via POSIX sh
		// so container paths outside workspaceRoot execute in the requested working directory.
		wrapped := make([]string, 0, 5+len(command))
		wrapped = append(wrapped, "/bin/sh", "-c", `cd -- "$1" && shift && exec "$@"`, "_", path.Clean(cwd))
		wrapped = append(wrapped, command...)
		command = wrapped
		cwd = ""
	}

	req := &processv1.ExecuteRequest{
		Config: &processv1.ProcessConfig{
			Command: command,
			EnvVars: cfg.Env,
		},
	}
	if cwd != "" {
		req.Config.Cwd = &cwd
	}

	stdoutLimit := c.effectiveStdoutLimit()
	stderrLimit := c.effectiveStderrLimit()

	resp, err := c.processClient.Execute(ctx, req)
	if err != nil {
		if isResourceExhausted(err) {
			return nil, &discovery.LimitError{
				Stream: "stdout",
				Limit:  stdoutLimit,
			}
		}
		return nil, err
	}

	stdoutWriter := discovery.NewLimitWriter(stdoutLimit, "stdout")
	stderrWriter := discovery.NewLimitWriter(stderrLimit, "stderr")

	_, stdoutErr := stdoutWriter.Write(resp.GetStdout())
	_, stderrErr := stderrWriter.Write(resp.GetStderr())

	result := &ExecuteResult{
		ExitCode: int(resp.GetExitCode()),
		Stdout:   stdoutWriter.String(),
		Stderr:   stderrWriter.String(),
	}

	if stdoutErr != nil {
		return result, stdoutErr
	}
	if stderrErr != nil {
		return result, stderrErr
	}

	return result, nil
}

func isResourceExhausted(err error) bool {
	if status.Code(err) == codes.ResourceExhausted {
		return true
	}
	var s interface{ GRPCStatus() *status.Status }
	if errors.As(err, &s) {
		return s.GRPCStatus().Code() == codes.ResourceExhausted
	}
	return false
}

func (c *sandboxdClient) ReadFile(ctx context.Context, path string) ([]byte, error) {
	limit := c.readFileLimit
	if limit <= 0 {
		limit = DefaultReadFileLimit
	}
	return c.readFile(ctx, path, limit)
}

const (
	maxHTTPErrorBodyBytes = 4096
	tailReadChunkSize     = 32 * 1024
)

func (c *sandboxdClient) fileURL(filePath string) string {
	cleanPath := strings.TrimPrefix(filePath, "/")
	if cleanPath == "" {
		return fmt.Sprintf("%s/v1/files/", c.restBaseURL)
	}
	segments := strings.Split(cleanPath, "/")
	for i, segment := range segments {
		segments[i] = url.PathEscape(segment)
	}
	return fmt.Sprintf("%s/v1/files/%s", c.restBaseURL, strings.Join(segments, "/"))
}

func (c *sandboxdClient) readFileWithReader(ctx context.Context, filePath string, readBody func(io.Reader) ([]byte, error)) (_ []byte, returnErr error) {
	requestURL := c.fileURL(filePath)

	httpRequest, err := http.NewRequestWithContext(ctx, http.MethodGet, requestURL, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to create HTTP request: %w", err)
	}
	if c.authToken != "" {
		httpRequest.Header.Set("Authorization", "Bearer "+c.authToken)
	}

	resp, err := c.httpClient.Do(httpRequest)
	if err != nil {
		return nil, fmt.Errorf("failed to execute HTTP GET for %s: %w", filePath, err)
	}
	defer func() {
		if closeErr := resp.Body.Close(); closeErr != nil {
			if returnErr == nil {
				returnErr = fmt.Errorf("close response body: %w", closeErr)
			}
		}
	}()

	if resp.StatusCode == http.StatusNotFound {
		return nil, fmt.Errorf("file %q not found (HTTP 404): %w", filePath, os.ErrNotExist)
	}

	if resp.StatusCode != http.StatusOK {
		body, readErr := io.ReadAll(io.LimitReader(resp.Body, maxHTTPErrorBodyBytes))
		if readErr != nil {
			return nil, fmt.Errorf("failed to read response body for %s: %w", filePath, readErr)
		}
		return nil, fmt.Errorf("HTTP GET %s failed with status %d: %s", filePath, resp.StatusCode, strings.TrimSpace(string(body)))
	}

	return readBody(resp.Body)
}

func (c *sandboxdClient) WriteFile(ctx context.Context, filePath string, data []byte, mode os.FileMode) (returnErr error) {
	permissions := mode.Perm()
	if permissions == 0 {
		permissions = 0o644
	}
	requestURL := fmt.Sprintf("%s?mode=0%03o", c.fileURL(filePath), permissions)

	httpRequest, err := http.NewRequestWithContext(ctx, http.MethodPut, requestURL, bytes.NewReader(data))
	if err != nil {
		return fmt.Errorf("failed to create HTTP PUT request: %w", err)
	}
	if c.authToken != "" {
		httpRequest.Header.Set("Authorization", "Bearer "+c.authToken)
	}

	resp, err := c.httpClient.Do(httpRequest)
	if err != nil {
		return fmt.Errorf("failed to execute HTTP PUT for %s: %w", filePath, err)
	}
	defer func() {
		if closeErr := resp.Body.Close(); closeErr != nil && returnErr == nil {
			returnErr = fmt.Errorf("close response body: %w", closeErr)
		}
	}()

	if resp.StatusCode != http.StatusNoContent && resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated {
		body, readErr := io.ReadAll(io.LimitReader(resp.Body, maxHTTPErrorBodyBytes))
		if readErr != nil {
			return fmt.Errorf("failed to read response body for %s: %w", filePath, readErr)
		}
		return fmt.Errorf("HTTP PUT %s failed with status %d: %s", filePath, resp.StatusCode, strings.TrimSpace(string(body)))
	}

	return nil
}

func (c *sandboxdClient) readFile(ctx context.Context, filePath string, limit int64) ([]byte, error) {
	return c.readFileWithReader(ctx, filePath, func(bodyReader io.Reader) ([]byte, error) {
		limitedReader := io.LimitReader(bodyReader, limit+1)
		body, err := io.ReadAll(limitedReader)
		if err != nil {
			return nil, fmt.Errorf("failed to read response body for %s: %w", filePath, err)
		}
		if int64(len(body)) > limit {
			return nil, &discovery.LimitError{
				Stream: "file",
				Limit:  limit,
			}
		}
		return body, nil
	})
}

func (c *sandboxdClient) readFileTail(ctx context.Context, filePath string, limit int64) ([]byte, error) {
	return c.readFileWithReader(ctx, filePath, func(bodyReader io.Reader) ([]byte, error) {
		body, err := readTail(bodyReader, limit)
		if err != nil {
			return nil, fmt.Errorf("failed to read response body for %s: %w", filePath, err)
		}
		return body, nil
	})
}

func readTail(reader io.Reader, limit int64) ([]byte, error) {
	if limit <= 0 {
		return nil, nil
	}
	if limit > int64(math.MaxInt) {
		return nil, fmt.Errorf("tail limit %d exceeds maximum supported size", limit)
	}

	buffer := newTailBuffer(int(limit))
	chunk := make([]byte, tailReadChunkSize)
	for {
		bytesRead, err := reader.Read(chunk)
		if bytesRead > 0 {
			buffer.write(chunk[:bytesRead])
		}
		if err == io.EOF {
			return buffer.bytes(), nil
		}
		if err != nil {
			return nil, err
		}
	}
}

type tailBuffer struct {
	capacity    int
	data        []byte
	writeOffset int
	wrapped     bool
}

func newTailBuffer(capacity int) *tailBuffer {
	return &tailBuffer{capacity: capacity}
}

func (b *tailBuffer) write(chunk []byte) {
	if b.capacity <= 0 || len(chunk) == 0 {
		return
	}

	if len(chunk) >= b.capacity {
		if cap(b.data) < b.capacity {
			b.data = make([]byte, b.capacity)
		} else {
			b.data = b.data[:b.capacity]
		}
		copy(b.data, chunk[len(chunk)-b.capacity:])
		b.writeOffset = 0
		b.wrapped = true
		return
	}

	if !b.wrapped {
		if len(b.data)+len(chunk) <= b.capacity {
			b.appendBeforeWrap(chunk)
			if len(b.data) == b.capacity {
				b.writeOffset = 0
				b.wrapped = true
			}
			return
		}
		existingLength := len(b.data)
		if cap(b.data) < b.capacity {
			full := make([]byte, b.capacity)
			copy(full, b.data)
			b.data = full
		} else {
			b.data = b.data[:b.capacity]
		}
		b.writeOffset = existingLength
		b.wrapped = true
	}

	firstPart := copy(b.data[b.writeOffset:], chunk)
	if firstPart < len(chunk) {
		b.writeOffset = copy(b.data, chunk[firstPart:])
	} else {
		b.writeOffset = (b.writeOffset + firstPart) % b.capacity
	}
}

func (b *tailBuffer) appendBeforeWrap(chunk []byte) {
	needed := len(b.data) + len(chunk)
	if needed > cap(b.data) {
		newCapacity := cap(b.data) * 2
		if newCapacity < needed {
			newCapacity = needed
		}
		if newCapacity > b.capacity {
			newCapacity = b.capacity
		}
		grown := make([]byte, len(b.data), newCapacity)
		copy(grown, b.data)
		b.data = grown
	}
	b.data = append(b.data, chunk...)
}

func (b *tailBuffer) bytes() []byte {
	if !b.wrapped || b.writeOffset == 0 {
		return b.data
	}
	result := make([]byte, b.capacity)
	firstPart := copy(result, b.data[b.writeOffset:])
	copy(result[firstPart:], b.data[:b.writeOffset])
	return result
}

func (c *sandboxdClient) Close() error {
	if c.grpcConn != nil {
		return c.grpcConn.Close()
	}
	return nil
}
