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
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gke-labs/eval-runner/pkg/discovery"
	"github.com/gke-labs/eval-runner/pkg/pki"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	processv1 "sigs.k8s.io/agent-sandbox/packages/sandboxd/spec/process/v1"
)

type mockProcessServer struct {
	processv1.UnimplementedProcessServiceServer
	execResp *processv1.ExecuteResponse
	execErr  error
	lastReq  *processv1.ExecuteRequest
}

func (m *mockProcessServer) Execute(ctx context.Context, req *processv1.ExecuteRequest) (*processv1.ExecuteResponse, error) {
	m.lastReq = req
	if m.execErr != nil {
		return nil, m.execErr
	}
	return m.execResp, nil
}

func TestSandboxClient_ExecuteAndLimits(t *testing.T) {
	grpcLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen: %v", err)
	}
	defer grpcLis.Close()

	mockSrv := &mockProcessServer{
		execResp: &processv1.ExecuteResponse{
			ExitCode: 0,
			Stdout:   []byte("hello world"),
			Stderr:   []byte("some warning"),
		},
	}
	grpcServer := grpc.NewServer()
	processv1.RegisterProcessServiceServer(grpcServer, mockSrv)
	go func() {
		_ = grpcServer.Serve(grpcLis)
	}()
	defer grpcServer.Stop()

	_, portStr, err := net.SplitHostPort(grpcLis.Addr().String())
	if err != nil {
		t.Fatalf("failed to split host port: %v", err)
	}
	grpcPort, _ := strconv.Atoi(portStr)

	client, err := New("127.0.0.1", WithGRPCPort(grpcPort))
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	defer client.Close()

	res, err := client.Execute(t.Context(), ProcessConfig{
		Command: []string{"echo", "hi"},
		Cwd:     "repo",
	})
	if err != nil {
		t.Fatalf("Execute unexpected error: %v", err)
	}
	if res.ExitCode != 0 {
		t.Errorf("expected exit code 0, got %d", res.ExitCode)
	}
	if res.Stdout != "hello world" {
		t.Errorf("expected stdout 'hello world', got %q", res.Stdout)
	}
	if res.Stderr != "some warning" {
		t.Errorf("expected stderr 'some warning', got %q", res.Stderr)
	}
	if mockSrv.lastReq == nil || mockSrv.lastReq.Config.GetCwd() != "repo" {
		t.Errorf("expected Cwd 'repo', got: %+v", mockSrv.lastReq)
	}

	// Test stdout limit
	clientWithStdoutLimit, err := New("127.0.0.1", WithGRPCPort(grpcPort), WithStdoutLimit(5))
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	defer clientWithStdoutLimit.Close()

	res, err = clientWithStdoutLimit.Execute(t.Context(), ProcessConfig{Command: []string{"test"}})
	if err == nil {
		t.Fatalf("expected stdout limit error, got nil")
	}
	var limitErr *discovery.LimitError
	if !errors.As(err, &limitErr) || limitErr.Stream != "stdout" {
		t.Fatalf("expected stdout LimitError, got: %v", err)
	}
	if res.Stdout != "hello" {
		t.Errorf("expected truncated stdout 'hello', got %q", res.Stdout)
	}

	// Test stderr limit
	clientWithStderrLimit, err := New("127.0.0.1", WithGRPCPort(grpcPort), WithStderrLimit(4))
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	defer clientWithStderrLimit.Close()

	res, err = clientWithStderrLimit.Execute(t.Context(), ProcessConfig{Command: []string{"test"}})
	if err == nil {
		t.Fatalf("expected stderr limit error, got nil")
	}
	if !errors.As(err, &limitErr) || limitErr.Stream != "stderr" {
		t.Fatalf("expected stderr LimitError, got: %v", err)
	}
	if res.Stderr != "some" {
		t.Errorf("expected truncated stderr 'some', got %q", res.Stderr)
	}
}

func TestSandboxClient_ReadFile(t *testing.T) {
	httpServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/files/repo/output.json" {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"result": "ok"}`))
			return
		}
		if r.URL.Path == "/v1/files/missing.txt" {
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"code": "NOT_FOUND"}`))
			return
		}
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`server error`))
	}))
	defer httpServer.Close()

	_, portStr, err := net.SplitHostPort(httpServer.Listener.Addr().String())
	if err != nil {
		t.Fatalf("failed to split host port: %v", err)
	}
	httpPort, _ := strconv.Atoi(portStr)

	client, err := New("127.0.0.1", WithRESTPort(httpPort), WithHTTPClient(httpServer.Client()))
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	defer client.Close()

	// Read existing file
	data, err := client.ReadFile(t.Context(), "repo/output.json")
	if err != nil {
		t.Fatalf("unexpected error reading file: %v", err)
	}
	if string(data) != `{"result": "ok"}` {
		t.Errorf("expected file content '{\"result\": \"ok\"}', got %q", string(data))
	}

	// Read missing file
	_, err = client.ReadFile(t.Context(), "missing.txt")
	if err == nil || !strings.Contains(err.Error(), "404") {
		t.Errorf("expected 404 error, got: %v", err)
	}

	// Read failing file
	_, err = client.ReadFile(t.Context(), "server-error.txt")
	if err == nil || !strings.Contains(err.Error(), "500") {
		t.Errorf("expected 500 error, got: %v", err)
	}

	// Test read file limit
	clientWithFileLimit, err := New("127.0.0.1", WithRESTPort(httpPort), WithHTTPClient(httpServer.Client()), WithReadFileLimit(5))
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	defer clientWithFileLimit.Close()

	_, err = clientWithFileLimit.ReadFile(t.Context(), "repo/output.json")
	if err == nil {
		t.Fatalf("expected LimitError for file read over limit, got nil")
	}
	var limitErr *discovery.LimitError
	if !errors.As(err, &limitErr) || limitErr.Stream != "file" {
		t.Errorf("expected LimitError for file stream, got: %v", err)
	}
}

func TestSandboxClient_Validation(t *testing.T) {
	_, err := New("")
	if err == nil {
		t.Errorf("expected error when podIP is empty")
	}
}

func TestSandboxClient_BearerAuth(t *testing.T) {
	expectedToken := "correct-secret-bearer-token-12345"

	// Mock gRPC server that requires Bearer auth
	grpcLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen: %v", err)
	}
	defer grpcLis.Close()

	authUnaryInterceptor := func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		md, ok := metadata.FromIncomingContext(ctx)
		if !ok {
			return nil, status.Error(codes.Unauthenticated, "missing metadata")
		}
		auths := md.Get("authorization")
		if len(auths) == 0 {
			return nil, status.Error(codes.Unauthenticated, "missing authorization header")
		}
		if auths[0] != "Bearer "+expectedToken {
			return nil, status.Error(codes.Unauthenticated, "invalid bearer token")
		}
		return handler(ctx, req)
	}

	mockSrv := &mockProcessServer{
		execResp: &processv1.ExecuteResponse{
			ExitCode: 0,
			Stdout:   []byte("authenticated exec"),
		},
	}
	grpcServer := grpc.NewServer(grpc.UnaryInterceptor(authUnaryInterceptor))
	processv1.RegisterProcessServiceServer(grpcServer, mockSrv)
	go func() {
		_ = grpcServer.Serve(grpcLis)
	}()
	defer grpcServer.Stop()

	_, portStr, err := net.SplitHostPort(grpcLis.Addr().String())
	if err != nil {
		t.Fatalf("failed to split host port: %v", err)
	}
	grpcPort, _ := strconv.Atoi(portStr)

	// Mock HTTP server that requires Bearer auth except for /v1/health
	httpServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/health" {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"status": "ok"}`))
			return
		}
		auth := r.Header.Get("Authorization")
		if auth != "Bearer "+expectedToken {
			w.Header().Set("WWW-Authenticate", `Bearer realm="sandboxd"`)
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"code":"UNAUTHENTICATED","message":"missing or invalid bearer token"}`))
			return
		}
		if r.URL.Path == "/v1/files/repo/protected.txt" {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`secret data`))
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer httpServer.Close()

	_, httpPortStr, err := net.SplitHostPort(httpServer.Listener.Addr().String())
	if err != nil {
		t.Fatalf("failed to split host port: %v", err)
	}
	httpPort, _ := strconv.Atoi(httpPortStr)

	// 1. Unauthenticated client: call without token should be rejected
	unauthClient, err := New("127.0.0.1",
		WithGRPCPort(grpcPort),
		WithRESTPort(httpPort),
		WithHTTPClient(httpServer.Client()),
	)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	defer unauthClient.Close()

	_, execErr := unauthClient.Execute(t.Context(), ProcessConfig{Command: []string{"echo"}})
	if execErr == nil {
		t.Fatalf("expected gRPC Execute to fail without auth token, but succeeded")
	}
	if st, ok := status.FromError(execErr); !ok || st.Code() != codes.Unauthenticated {
		t.Errorf("expected gRPC code Unauthenticated, got: %v", execErr)
	}

	_, readErr := unauthClient.ReadFile(t.Context(), "repo/protected.txt")
	if readErr == nil {
		t.Fatalf("expected REST ReadFile to fail without auth token, but succeeded")
	}
	if !strings.Contains(readErr.Error(), "401") && !strings.Contains(readErr.Error(), "UNAUTHENTICATED") {
		t.Errorf("expected 401/UNAUTHENTICATED error, got: %v", readErr)
	}

	// 2. Client with wrong token: should be rejected
	wrongTokenClient, err := New("127.0.0.1",
		WithGRPCPort(grpcPort),
		WithRESTPort(httpPort),
		WithHTTPClient(httpServer.Client()),
		WithAuthToken("bogus-token"),
	)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	defer wrongTokenClient.Close()

	_, execErr = wrongTokenClient.Execute(t.Context(), ProcessConfig{Command: []string{"echo"}})
	if execErr == nil {
		t.Fatalf("expected gRPC Execute to fail with invalid auth token, but succeeded")
	}
	if st, ok := status.FromError(execErr); !ok || st.Code() != codes.Unauthenticated {
		t.Errorf("expected gRPC code Unauthenticated for wrong token, got: %v", execErr)
	}

	_, readErr = wrongTokenClient.ReadFile(t.Context(), "repo/protected.txt")
	if readErr == nil {
		t.Fatalf("expected REST ReadFile to fail with invalid auth token, but succeeded")
	}
	if !strings.Contains(readErr.Error(), "401") && !strings.Contains(readErr.Error(), "UNAUTHENTICATED") {
		t.Errorf("expected 401/UNAUTHENTICATED error for wrong token, got: %v", readErr)
	}

	// 3. Authenticated client: calls should succeed
	authClient, err := New("127.0.0.1",
		WithGRPCPort(grpcPort),
		WithRESTPort(httpPort),
		WithHTTPClient(httpServer.Client()),
		WithAuthToken(expectedToken),
	)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	defer authClient.Close()

	execRes, err := authClient.Execute(t.Context(), ProcessConfig{Command: []string{"echo"}})
	if err != nil {
		t.Fatalf("expected gRPC Execute to succeed with valid token, got: %v", err)
	}
	if execRes.ExitCode != 0 || execRes.Stdout != "authenticated exec" {
		t.Errorf("unexpected execute result: %+v", execRes)
	}

	fileContent, err := authClient.ReadFile(t.Context(), "repo/protected.txt")
	if err != nil {
		t.Fatalf("expected REST ReadFile to succeed with valid token, got: %v", err)
	}
	if string(fileContent) != "secret data" {
		t.Errorf("expected file content 'secret data', got: %q", string(fileContent))
	}

	// 4. Factory creates authenticated client properly
	factory := DefaultFactory(
		WithGRPCPort(grpcPort),
		WithRESTPort(httpPort),
		WithHTTPClient(httpServer.Client()),
	)
	factoryClient, err := factory.NewClient("127.0.0.1", WithAuthToken(expectedToken))
	if err != nil {
		t.Fatalf("factory NewClient failed: %v", err)
	}
	defer factoryClient.Close()

	execRes, err = factoryClient.Execute(t.Context(), ProcessConfig{Command: []string{"echo"}})
	if err != nil {
		t.Fatalf("expected factory client Execute to succeed, got: %v", err)
	}
	if execRes.Stdout != "authenticated exec" {
		t.Errorf("unexpected execute result from factory client: %+v", execRes)
	}
}

func TestSandboxClient_TLSAndSANVerification(t *testing.T) {
	ca, err := pki.NewInMemoryCA()
	if err != nil {
		t.Fatalf("failed to create CA: %v", err)
	}

	sandboxName := "sandbox-a"
	sandboxNamespace := "eval-runner-sandbox"
	serverCertPEM, serverKeyPEM, err := ca.MintServerCert(sandboxName, sandboxNamespace, 1*time.Hour, net.ParseIP("127.0.0.1"))
	if err != nil {
		t.Fatalf("failed to mint server cert: %v", err)
	}
	serverTLS, err := tls.X509KeyPair(serverCertPEM, serverKeyPEM)
	if err != nil {
		t.Fatalf("failed to load server TLS: %v", err)
	}

	serverTLSConfig := &tls.Config{
		Certificates: []tls.Certificate{serverTLS},
		ClientCAs:    ca.CertPool(),
		ClientAuth:   tls.RequireAndVerifyClientCert,
	}

	// 1. Start gRPC server with TLS
	grpcLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen gRPC: %v", err)
	}
	defer grpcLis.Close()

	mockSrv := &mockProcessServer{
		execResp: &processv1.ExecuteResponse{
			ExitCode: 0,
			Stdout:   []byte("tls exec ok"),
		},
	}
	grpcServer := grpc.NewServer(grpc.Creds(credentials.NewTLS(serverTLSConfig)))
	processv1.RegisterProcessServiceServer(grpcServer, mockSrv)
	go func() {
		_ = grpcServer.Serve(grpcLis)
	}()
	defer grpcServer.Stop()

	_, grpcPortStr, _ := net.SplitHostPort(grpcLis.Addr().String())
	grpcPort, _ := strconv.Atoi(grpcPortStr)

	// 2. Start REST server with TLS
	restLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen REST: %v", err)
	}
	defer restLis.Close()

	restMux := http.NewServeMux()
	restMux.HandleFunc("GET /v1/files/hello.txt", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("tls file ok"))
	})
	httpServer := &http.Server{
		Handler:   restMux,
		TLSConfig: serverTLSConfig,
	}
	go func() {
		_ = httpServer.ServeTLS(restLis, "", "")
	}()
	defer httpServer.Close()

	_, restPortStr, _ := net.SplitHostPort(restLis.Addr().String())
	restPort, _ := strconv.Atoi(restPortStr)

	// Case A: Correct client TLS config (chains to CA, matches sandbox-a SAN, presents valid client cert)
	validTLSConfig := ca.ClientTLSConfig(sandboxName, sandboxNamespace)
	client, err := New("127.0.0.1",
		WithGRPCPort(grpcPort),
		WithRESTPort(restPort),
		WithTLSConfig(validTLSConfig),
	)
	if err != nil {
		t.Fatalf("failed to create client: %v", err)
	}
	defer client.Close()

	execRes, err := client.Execute(t.Context(), ProcessConfig{Command: []string{"echo"}})
	if err != nil {
		t.Fatalf("expected Execute to succeed over mTLS, got: %v", err)
	}
	if execRes.Stdout != "tls exec ok" {
		t.Errorf("unexpected stdout: %q", execRes.Stdout)
	}

	content, err := client.ReadFile(t.Context(), "hello.txt")
	if err != nil {
		t.Fatalf("expected ReadFile to succeed over mTLS, got: %v", err)
	}
	if string(content) != "tls file ok" {
		t.Errorf("unexpected content: %q", string(content))
	}

	// Case B: Client expects sandbox-b (SAN mismatch: server presents cert for sandbox-a)
	mismatchedTLSConfig := ca.ClientTLSConfig("sandbox-b", sandboxNamespace)
	mismatchedClient, err := New("127.0.0.1",
		WithGRPCPort(grpcPort),
		WithRESTPort(restPort),
		WithTLSConfig(mismatchedTLSConfig),
	)
	if err != nil {
		t.Fatalf("failed to create mismatched client: %v", err)
	}
	defer mismatchedClient.Close()

	_, err = mismatchedClient.Execute(t.Context(), ProcessConfig{Command: []string{"echo"}})
	if err == nil {
		t.Errorf("expected Execute to fail due to SAN mismatch, but it succeeded")
	}

	_, err = mismatchedClient.ReadFile(t.Context(), "hello.txt")
	if err == nil {
		t.Errorf("expected ReadFile to fail due to SAN mismatch, but it succeeded")
	}

	// Case C: Client without client cert (sandboxd requires client cert)
	noClientCertTLS := &tls.Config{
		RootCAs:    ca.CertPool(),
		ServerName: pki.ServerSAN(sandboxName, sandboxNamespace),
	}
	noCertClient, err := New("127.0.0.1",
		WithGRPCPort(grpcPort),
		WithRESTPort(restPort),
		WithTLSConfig(noClientCertTLS),
	)
	if err != nil {
		t.Fatalf("failed to create noCertClient: %v", err)
	}
	defer noCertClient.Close()

	_, err = noCertClient.Execute(t.Context(), ProcessConfig{Command: []string{"echo"}})
	if err == nil {
		t.Errorf("expected Execute without client cert to fail, but it succeeded")
	}

	_, err = noCertClient.ReadFile(t.Context(), "hello.txt")
	if err == nil {
		t.Errorf("expected ReadFile without client cert to fail, but it succeeded")
	}
}

func TestSandboxClient_ResourceExhaustedMapsToLimitError(t *testing.T) {
	grpcLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen: %v", err)
	}
	defer grpcLis.Close()

	mockSrv := &mockProcessServer{}
	grpcServer := grpc.NewServer()
	processv1.RegisterProcessServiceServer(grpcServer, mockSrv)
	go func() {
		_ = grpcServer.Serve(grpcLis)
	}()
	defer grpcServer.Stop()

	_, portStr, err := net.SplitHostPort(grpcLis.Addr().String())
	if err != nil {
		t.Fatalf("failed to split host port: %v", err)
	}
	grpcPort, _ := strconv.Atoi(portStr)

	// Case 1: Server explicitly returns ResourceExhausted status code
	mockSrv.execErr = status.Error(codes.ResourceExhausted, "grpc: received message larger than max (5000000 vs 4194304)")
	client, err := New("127.0.0.1", WithGRPCPort(grpcPort), WithStdoutLimit(100))
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	defer client.Close()

	_, err = client.Execute(t.Context(), ProcessConfig{Command: []string{"echo"}})
	if err == nil {
		t.Fatalf("expected Execute to fail with LimitError, got nil")
	}
	var limitErr *discovery.LimitError
	if !errors.As(err, &limitErr) {
		t.Fatalf("expected discovery.LimitError, got: %T (%v)", err, err)
	}
	if limitErr.Stream != "stdout" {
		t.Errorf("expected Stream 'stdout', got: %q", limitErr.Stream)
	}
	if limitErr.Limit != 100 {
		t.Errorf("expected Limit 100, got: %d", limitErr.Limit)
	}

	// Case 2: Response exceeds MaxCallRecvMsgSize at gRPC transport layer
	mockSrv.execErr = nil
	mockSrv.execResp = &processv1.ExecuteResponse{
		ExitCode: 0,
		Stdout:   []byte(strings.Repeat("a", 300)),
	}

	clientBounded, err := New("127.0.0.1",
		WithGRPCPort(grpcPort),
		WithStdoutLimit(50),
		WithMaxCallRecvMsgSize(150),
	)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	defer clientBounded.Close()

	_, err = clientBounded.Execute(t.Context(), ProcessConfig{Command: []string{"echo"}})
	if err == nil {
		t.Fatalf("expected Execute to fail with LimitError when gRPC message exceeds MaxCallRecvMsgSize")
	}
	if !errors.As(err, &limitErr) {
		t.Fatalf("expected discovery.LimitError, got: %T (%v)", err, err)
	}
	if limitErr.Stream != "stdout" {
		t.Errorf("expected Stream 'stdout', got: %q", limitErr.Stream)
	}
	if limitErr.Limit != 50 {
		t.Errorf("expected Limit 50, got: %d", limitErr.Limit)
	}
}

func TestFakeClient_LimitsAndResourceExhausted(t *testing.T) {
	fakeClient := NewFakeClient()
	fakeClient.StdoutLimit = 200
	fakeClient.ReadFileLimit = 10

	// 1. ResourceExhausted on ListErr maps to LimitError
	fakeClient.ListErr = status.Error(codes.ResourceExhausted, "message larger than max")
	_, err := fakeClient.Execute(t.Context(), ProcessConfig{Command: []string{"./.evals/list"}})
	if err == nil {
		t.Fatalf("expected LimitError from ListErr, got nil")
	}
	var limitErr *discovery.LimitError
	if !errors.As(err, &limitErr) || limitErr.Stream != "stdout" || limitErr.Limit != 200 {
		t.Errorf("unexpected LimitError: %+v", err)
	}

	// 2. ResourceExhausted on InspectErr maps to LimitError
	fakeClient.InspectErr = status.Error(codes.ResourceExhausted, "message larger than max")
	_, err = fakeClient.Execute(t.Context(), ProcessConfig{Command: []string{"inspect", "eval"}})
	if err == nil {
		t.Fatalf("expected LimitError from InspectErr, got nil")
	}
	if !errors.As(err, &limitErr) || limitErr.Stream != "stdout" || limitErr.Limit != 200 {
		t.Errorf("unexpected LimitError: %+v", err)
	}

	// 3. ResourceExhausted on ExecFn maps to LimitError
	fakeClient.ExecFn = func(call int, ctx context.Context, cfg ProcessConfig) (*ExecuteResult, error) {
		return nil, status.Error(codes.ResourceExhausted, "exhausted in custom fn")
	}
	_, err = fakeClient.Execute(t.Context(), ProcessConfig{Command: []string{"custom"}})
	if err == nil {
		t.Fatalf("expected LimitError from ExecFn, got nil")
	}
	if !errors.As(err, &limitErr) || limitErr.Stream != "stdout" || limitErr.Limit != 200 {
		t.Errorf("unexpected LimitError: %+v", err)
	}
	fakeClient.ExecFn = nil

	// 4. ReadFile over cap fails with LimitError
	fakeClient.InspectLog = []byte("12345678901") // 11 bytes > 10 byte limit
	_, err = fakeClient.ReadFile(t.Context(), "out.json")
	if err == nil {
		t.Fatalf("expected LimitError from ReadFile, got nil")
	}
	if !errors.As(err, &limitErr) || limitErr.Stream != "file" || limitErr.Limit != 10 {
		t.Errorf("expected file LimitError, got: %+v", err)
	}

	// 5. ReadFile within cap succeeds
	fakeClient.InspectLog = []byte("12345") // 5 bytes <= 10 byte limit
	data, err := fakeClient.ReadFile(t.Context(), "out.json")
	if err != nil {
		t.Fatalf("unexpected error from ReadFile within limit: %v", err)
	}
	if string(data) != "12345" {
		t.Errorf("expected '12345', got %q", string(data))
	}

	// 6. Factory preserves options
	factoryClient, err := fakeClient.NewClient("10.0.0.1", WithStdoutLimit(500), WithReadFileLimit(50))
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	if fakeClient.StdoutLimit != 500 {
		t.Errorf("expected StdoutLimit 500, got %d", fakeClient.StdoutLimit)
	}
	if fakeClient.ReadFileLimit != 50 {
		t.Errorf("expected ReadFileLimit 50, got %d", fakeClient.ReadFileLimit)
	}
	if fakeClient.LastPodIP != "10.0.0.1" {
		t.Errorf("expected LastPodIP '10.0.0.1', got %q", fakeClient.LastPodIP)
	}
	_ = factoryClient
}

func TestSandboxClient_KeepaliveParams(t *testing.T) {
	if DefaultKeepaliveParams.Time < 5*time.Minute {
		t.Errorf("expected DefaultKeepaliveParams.Time >= 5m, got %v", DefaultKeepaliveParams.Time)
	}
	if DefaultKeepaliveParams.PermitWithoutStream {
		t.Errorf("expected DefaultKeepaliveParams.PermitWithoutStream to be false, got true")
	}

	customKP := keepalive.ClientParameters{
		Time:                10 * time.Minute,
		Timeout:             30 * time.Second,
		PermitWithoutStream: false,
	}

	fakeClient := NewFakeClient()
	_, err := fakeClient.NewClient("10.0.0.1", WithKeepaliveParams(customKP))
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	if fakeClient.KeepaliveParams == nil {
		t.Fatalf("expected KeepaliveParams to be recorded, got nil")
	}
	if *fakeClient.KeepaliveParams != customKP {
		t.Errorf("expected KeepaliveParams %+v, got %+v", customKP, *fakeClient.KeepaliveParams)
	}
}

func TestSandboxdClient_WriteFile(t *testing.T) {
	var putMode, putPath, putBody, putAuth string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPut {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		putPath = r.URL.Path
		putMode = r.URL.Query().Get("mode")
		putAuth = r.Header.Get("Authorization")
		bodyBytes, _ := io.ReadAll(r.Body)
		putBody = string(bodyBytes)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	client := &sandboxdClient{
		httpClient:  server.Client(),
		restBaseURL: server.URL,
		authToken:   "secret-token",
	}

	if err := client.WriteFile(t.Context(), ".eval-runner-verify.tar.gz", []byte("tar-bytes"), 0o600); err != nil {
		t.Fatalf("WriteFile failed: %v", err)
	}
	if putPath != "/v1/files/.eval-runner-verify.tar.gz" || putMode != "0600" || putBody != "tar-bytes" || putAuth != "Bearer secret-token" {
		t.Errorf("unexpected PUT request: path=%q mode=%q body=%q auth=%q", putPath, putMode, putBody, putAuth)
	}
}

func TestSandboxdClient_ExecuteAbsoluteCwdOutsideWorkspaceRoot(t *testing.T) {
	mockServer := &mockProcessServer{
		execResp: &processv1.ExecuteResponse{ExitCode: 0},
	}

	grpcServer := grpc.NewServer()
	processv1.RegisterProcessServiceServer(grpcServer, mockServer)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen failed: %v", err)
	}
	defer func() { _ = listener.Close() }()
	go func() { _ = grpcServer.Serve(listener) }()
	defer grpcServer.Stop()

	conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc dial failed: %v", err)
	}
	defer func() { _ = conn.Close() }()

	client := &sandboxdClient{
		grpcConn:      conn,
		processClient: processv1.NewProcessServiceClient(conn),
	}

	// 1. Paths outside SandboxWorkspaceRoot (/app and container /workspace) are translated via POSIX sh cd+exec with nil gRPC Cwd.
	for _, externalCwd := range []string{"/app", "/workspace"} {
		if _, err := client.Execute(t.Context(), ProcessConfig{
			Command: []string{"bash", "-c", "pwd"},
			Cwd:     externalCwd,
		}); err != nil {
			t.Fatalf("Execute(%s) failed: %v", externalCwd, err)
		}
		if mockServer.lastReq.GetConfig().Cwd != nil {
			t.Errorf("expected nil gRPC Cwd for %s outside %s, got %q", externalCwd, discovery.SandboxWorkspaceRoot, mockServer.lastReq.GetConfig().GetCwd())
		}
		wantCmd := []string{"/bin/sh", "-c", `cd -- "$1" && shift && exec "$@"`, "_", externalCwd, "bash", "-c", "pwd"}
		if len(mockServer.lastReq.GetConfig().GetCommand()) != len(wantCmd) {
			t.Fatalf("unexpected wrapped command for %s: got %v, want %v", externalCwd, mockServer.lastReq.GetConfig().GetCommand(), wantCmd)
		}
		for i := range wantCmd {
			if mockServer.lastReq.GetConfig().GetCommand()[i] != wantCmd[i] {
				t.Errorf("wrapped command[%d] for %s = %q, want %q", i, externalCwd, mockServer.lastReq.GetConfig().GetCommand()[i], wantCmd[i])
			}
		}
	}

	// 2. Relative path ("repo") and paths inside SandboxWorkspaceRoot pass Cwd directly.
	for _, inRootCwd := range []string{"repo", discovery.SandboxWorkspaceRoot, discovery.SandboxRepoDirectory} {
		if _, err := client.Execute(t.Context(), ProcessConfig{
			Command: []string{"pwd"},
			Cwd:     inRootCwd,
		}); err != nil {
			t.Fatalf("Execute(%s) failed: %v", inRootCwd, err)
		}
		if mockServer.lastReq.GetConfig().GetCwd() != inRootCwd {
			t.Errorf("expected direct gRPC Cwd %q, got %q", inRootCwd, mockServer.lastReq.GetConfig().GetCwd())
		}
		if len(mockServer.lastReq.GetConfig().GetCommand()) != 1 || mockServer.lastReq.GetConfig().GetCommand()[0] != "pwd" {
			t.Errorf("expected unwrapped command [pwd] for %q, got %v", inRootCwd, mockServer.lastReq.GetConfig().GetCommand())
		}
	}

	// 3. WithWorkspaceRoot("/workspace") preserves pre-rollout --root-dir=/workspace semantics.
	var legacyOptions ClientOptions
	WithWorkspaceRoot("/workspace")(&legacyOptions)
	if legacyOptions.WorkspaceRoot != "/workspace" {
		t.Fatalf("WithWorkspaceRoot set %q, want /workspace", legacyOptions.WorkspaceRoot)
	}
	legacyClient := &sandboxdClient{
		grpcConn:      conn,
		processClient: processv1.NewProcessServiceClient(conn),
		workspaceRoot: legacyOptions.WorkspaceRoot,
	}
	if got := legacyClient.asyncTaskDirectory("exec-1"); got != "/workspace/out/.sandbox-tasks/exec-1" {
		t.Errorf("legacy asyncTaskDirectory = %q, want /workspace/out/.sandbox-tasks/exec-1", got)
	}
}
