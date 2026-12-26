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

package main

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"flag"
	"fmt"
	"io"
	"math/big"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/controller"
	"github.com/gke-labs/eval-runner/pkg/discovery"
	"github.com/gke-labs/eval-runner/pkg/options"
	"github.com/gke-labs/eval-runner/pkg/sessionserver"
	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/klog/v2/textlogger"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func newTestLogger(buffer *bytes.Buffer) logr.Logger {
	return textlogger.NewLogger(textlogger.NewConfig(textlogger.Output(buffer)))
}

func TestNewManagerOptions(t *testing.T) {
	tests := []struct {
		name        string
		leaderElect bool
	}{
		{
			name:        "leader election enabled",
			leaderElect: true,
		},
		{
			name:        "leader election disabled",
			leaderElect: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			opts := newManagerOptions(scheme, cache.Options{}, tc.leaderElect, "eval-runner", ":8081")

			if opts.LeaderElection != tc.leaderElect {
				t.Errorf("LeaderElection = %v, want %v", opts.LeaderElection, tc.leaderElect)
			}
			if opts.LeaderElectionID != defaultLeaderElectionID {
				t.Errorf("LeaderElectionID = %q, want %q", opts.LeaderElectionID, defaultLeaderElectionID)
			}
			if opts.LeaderElectionNamespace != "eval-runner" {
				t.Errorf("LeaderElectionNamespace = %q, want %q", opts.LeaderElectionNamespace, "eval-runner")
			}
			if !opts.LeaderElectionReleaseOnCancel {
				t.Errorf("LeaderElectionReleaseOnCancel = false, want true")
			}
			if opts.LeaseDuration == nil || *opts.LeaseDuration != 60*time.Second {
				t.Errorf("LeaseDuration = %v, want %v", opts.LeaseDuration, 60*time.Second)
			}
			if opts.RenewDeadline == nil || *opts.RenewDeadline != 40*time.Second {
				t.Errorf("RenewDeadline = %v, want %v", opts.RenewDeadline, 40*time.Second)
			}
			if opts.RetryPeriod == nil || *opts.RetryPeriod != 8*time.Second {
				t.Errorf("RetryPeriod = %v, want %v", opts.RetryPeriod, 8*time.Second)
			}
			if opts.HealthProbeBindAddress != ":8081" {
				t.Errorf("HealthProbeBindAddress = %q, want %q", opts.HealthProbeBindAddress, ":8081")
			}
		})
	}
}

func TestRetryStartup_SuccessFirstAttempt(t *testing.T) {
	var logBuf bytes.Buffer
	logger := newTestLogger(&logBuf)

	testBackoff := wait.Backoff{
		Duration: time.Millisecond,
		Factor:   1.0,
		Steps:    5,
	}

	calls := 0
	err := retryStartup(t.Context(), testBackoff, logger, "test operation", func(attemptCtx context.Context) error {
		calls++
		return nil
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if calls != 1 {
		t.Errorf("calls = %d, want 1", calls)
	}
	if logBuf.Len() > 0 {
		t.Errorf("expected no logs on immediate success, got: %s", logBuf.String())
	}
}

func TestRetryStartup_PodLookupRetryThenSuccess(t *testing.T) {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "eval-runner-controller-abc",
			Namespace: "eval-runner",
		},
	}
	fakeClient := k8sfake.NewSimpleClientset(pod)

	attempts := 0
	fakeClient.PrependReactor("get", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
		attempts++
		if attempts <= 3 {
			return true, nil, fmt.Errorf("dial tcp 10.1.0.1:443: connect: connection refused")
		}
		return false, nil, nil
	})

	var logBuf bytes.Buffer
	logger := newTestLogger(&logBuf)

	testBackoff := wait.Backoff{
		Duration: time.Millisecond,
		Factor:   1.0,
		Steps:    5,
	}

	var gotPod *corev1.Pod
	err := retryStartup(t.Context(), testBackoff, logger, "get controller pod", func(attemptCtx context.Context) error {
		var getErr error
		gotPod, getErr = fakeClient.CoreV1().Pods("eval-runner").Get(attemptCtx, "eval-runner-controller-abc", metav1.GetOptions{})
		return getErr
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if gotPod == nil || gotPod.Name != "eval-runner-controller-abc" {
		t.Fatalf("gotPod = %v, want pod with name eval-runner-controller-abc", gotPod)
	}
	if attempts != 4 {
		t.Errorf("attempts = %d, want 4", attempts)
	}

	logOutput := logBuf.String()
	if !strings.Contains(logOutput, "unable to get controller pod; retrying") {
		t.Errorf("expected retry log in output, got: %s", logOutput)
	}
	if !strings.Contains(logOutput, "connection refused") {
		t.Errorf("expected connection refused in log output, got: %s", logOutput)
	}
	if !strings.Contains(logOutput, "attempt=1") || !strings.Contains(logOutput, "attempt=2") || !strings.Contains(logOutput, "attempt=3") {
		t.Errorf("expected attempt numbers in log output, got: %s", logOutput)
	}
	retryCount := strings.Count(logOutput, "unable to get controller pod; retrying")
	if retryCount != 3 {
		t.Errorf("expected 3 retry logs, got %d in: %s", retryCount, logOutput)
	}
}

type failingConfigReader struct {
	failCount int
	calls     int
	configMap *corev1.ConfigMap
}

func (r *failingConfigReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	r.calls++
	if r.calls <= r.failCount {
		return fmt.Errorf("dial tcp 10.1.0.1:443: connect: connection refused")
	}
	if r.configMap != nil && key.Name == r.configMap.Name && key.Namespace == r.configMap.Namespace {
		if cm, ok := obj.(*corev1.ConfigMap); ok {
			*cm = *r.configMap
			return nil
		}
	}
	return apierrors.NewNotFound(corev1.Resource("configmaps"), key.Name)
}

func (r *failingConfigReader) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	return nil
}

func TestRetryStartup_ConfigLoadRetryThenSuccess(t *testing.T) {
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      controller.DefaultConfigMapName,
			Namespace: "eval-runner",
		},
		Data: map[string]string{
			"discoveryDeadline": "5m",
		},
	}
	reader := &failingConfigReader{
		failCount: 3,
		configMap: cm,
	}

	var logBuf bytes.Buffer
	logger := newTestLogger(&logBuf)

	testBackoff := wait.Backoff{
		Duration: time.Millisecond,
		Factor:   1.0,
		Steps:    5,
	}

	var clusterConfig controller.ClusterConfig
	err := retryStartup(t.Context(), testBackoff, logger, "load cluster configuration", func(attemptCtx context.Context) error {
		var loadErr error
		clusterConfig, loadErr = controller.LoadAndResolve(
			attemptCtx,
			reader,
			"eval-runner",
			controller.DefaultConfigMapName,
			logger,
		)
		return loadErr
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if clusterConfig.DiscoveryDeadline != 5*time.Minute {
		t.Errorf("clusterConfig.DiscoveryDeadline = %v, want 5m", clusterConfig.DiscoveryDeadline)
	}
	if reader.calls != 4 {
		t.Errorf("reader.calls = %d, want 4", reader.calls)
	}

	logOutput := logBuf.String()
	if !strings.Contains(logOutput, "unable to load cluster configuration; retrying") {
		t.Errorf("expected retry log in output, got: %s", logOutput)
	}
	if !strings.Contains(logOutput, "connection refused") {
		t.Errorf("expected connection refused in log output, got: %s", logOutput)
	}
	if !strings.Contains(logOutput, "attempt=1") || !strings.Contains(logOutput, "attempt=2") || !strings.Contains(logOutput, "attempt=3") {
		t.Errorf("expected attempt numbers in log output, got: %s", logOutput)
	}
	retryCount := strings.Count(logOutput, "unable to load cluster configuration; retrying")
	if retryCount != 3 {
		t.Errorf("expected 3 retry logs, got %d in: %s", retryCount, logOutput)
	}
}

func TestRetryStartup_ExhaustedRetries(t *testing.T) {
	attempts := 0
	expectedErr := fmt.Errorf("dial tcp 10.1.0.1:443: connect: connection refused")

	var logBuf bytes.Buffer
	logger := newTestLogger(&logBuf)

	testBackoff := wait.Backoff{
		Duration: time.Millisecond,
		Factor:   1.0,
		Steps:    3,
	}

	err := retryStartup(t.Context(), testBackoff, logger, "test operation", func(attemptCtx context.Context) error {
		attempts++
		return expectedErr
	})
	if err == nil {
		t.Fatalf("expected error after exhausted retries, got nil")
	}
	if !strings.Contains(err.Error(), "connection refused") {
		t.Errorf("expected connection refused error, got: %v", err)
	}
	if attempts != 3 {
		t.Errorf("attempts = %d, want 3", attempts)
	}

	logOutput := logBuf.String()
	retryCount := strings.Count(logOutput, "unable to test operation; retrying")
	if retryCount != 3 {
		t.Errorf("expected 3 retry logs, got %d in: %s", retryCount, logOutput)
	}
	if !strings.Contains(logOutput, "attempt=1") || !strings.Contains(logOutput, "attempt=2") || !strings.Contains(logOutput, "attempt=3") {
		t.Errorf("expected attempt numbers in log output, got: %s", logOutput)
	}
}

func TestRetryStartup_ContextCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel() // canceled before execution

	testBackoff := wait.Backoff{
		Duration: time.Millisecond,
		Factor:   1.0,
		Steps:    3,
	}

	calls := 0
	err := retryStartup(ctx, testBackoff, logr.Discard(), "test operation", func(attemptCtx context.Context) error {
		calls++
		return fmt.Errorf("should not run")
	})
	if err == nil {
		t.Fatalf("expected error on canceled context, got nil")
	}
	if !errors.Is(err, context.Canceled) {
		t.Errorf("expected context.Canceled error, got: %v", err)
	}
	if calls != 0 {
		t.Errorf("calls = %d, want 0", calls)
	}
}

func TestRetryStartup_AttemptTimeout(t *testing.T) {
	testBackoff := wait.Backoff{
		Duration: time.Millisecond,
		Steps:    1,
	}

	var deadlineSet bool
	var timeoutRemaining time.Duration
	err := retryStartup(t.Context(), testBackoff, logr.Discard(), "test operation", func(attemptCtx context.Context) error {
		deadline, ok := attemptCtx.Deadline()
		if ok {
			deadlineSet = true
			timeoutRemaining = time.Until(deadline)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !deadlineSet {
		t.Errorf("expected deadline to be set on attemptCtx")
	}
	if timeoutRemaining < 5*time.Second || timeoutRemaining > defaultStartupAttemptTimeout+time.Second {
		t.Errorf("timeoutRemaining = %v, want approx %v", timeoutRemaining, defaultStartupAttemptTimeout)
	}
}

func TestRetryStartup_NilFn(t *testing.T) {
	testBackoff := wait.Backoff{Steps: 1}

	err := retryStartup(t.Context(), testBackoff, logr.Discard(), "test operation", nil)
	if err == nil {
		t.Fatalf("expected error for nil fn, got nil")
	}
}

func TestDefaultStartupBackoff(t *testing.T) {
	if defaultStartupBackoff.Steps != 8 {
		t.Errorf("defaultStartupBackoff.Steps = %d, want 8", defaultStartupBackoff.Steps)
	}
	if defaultStartupBackoff.Duration != 1*time.Second {
		t.Errorf("defaultStartupBackoff.Duration = %v, want 1s", defaultStartupBackoff.Duration)
	}
	if defaultStartupBackoff.Factor != 2.0 {
		t.Errorf("defaultStartupBackoff.Factor = %v, want 2.0", defaultStartupBackoff.Factor)
	}
	if defaultStartupBackoff.Jitter != 0.1 {
		t.Errorf("defaultStartupBackoff.Jitter = %v, want 0.1", defaultStartupBackoff.Jitter)
	}
	if defaultStartupRetryTimeout != 2*time.Minute {
		t.Errorf("defaultStartupRetryTimeout = %v, want 2m", defaultStartupRetryTimeout)
	}
	if defaultStartupAttemptTimeout != 10*time.Second {
		t.Errorf("defaultStartupAttemptTimeout = %v, want 10s", defaultStartupAttemptTimeout)
	}
}

func writeTestCACertificateFile(t *testing.T, directory string) string {
	t.Helper()

	privateKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("failed to generate test key: %v", err)
	}

	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		IsCA:         true,
	}
	certificateDER, err := x509.CreateCertificate(rand.Reader, template, template, &privateKey.PublicKey, privateKey)
	if err != nil {
		t.Fatalf("failed to create test certificate: %v", err)
	}

	caFilePath := filepath.Join(directory, "ca.crt")
	certificatePEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certificateDER})
	if err := os.WriteFile(caFilePath, certificatePEM, 0o600); err != nil {
		t.Fatalf("failed to write test CA file: %v", err)
	}
	return caFilePath
}

func TestNewServicePortalClient_Disabled(t *testing.T) {
	var logBuffer bytes.Buffer
	logger := newTestLogger(&logBuffer)

	servicePortalClient, closeServicePortalClient, err := newServicePortalClient(controller.ServicePortalOptions{}, logger)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if servicePortalClient != nil {
		t.Errorf("servicePortalClient = %#v, want untyped nil", servicePortalClient)
	}
	reconciler := &controller.RunReconciler{
		ServicePortalClient: servicePortalClient,
	}
	if reconciler.ServicePortalClient != nil {
		t.Errorf("reconciler.ServicePortalClient = %#v, want untyped nil", reconciler.ServicePortalClient)
	}
	if closeServicePortalClient == nil {
		t.Fatalf("closeServicePortalClient = nil, want non-nil no-op function")
	}
	closeServicePortalClient()

	if !strings.Contains(logBuffer.String(), "Service Portal disabled") {
		t.Errorf("expected disabled log message, got: %s", logBuffer.String())
	}
}

func TestNewServicePortalClient_Enabled(t *testing.T) {
	directory := t.TempDir()
	caFilePath := writeTestCACertificateFile(t, directory)
	tokenFilePath := filepath.Join(directory, "token")
	if err := os.WriteFile(tokenFilePath, []byte("test-token"), 0o600); err != nil {
		t.Fatalf("failed to write test token file: %v", err)
	}

	var logBuffer bytes.Buffer
	logger := newTestLogger(&logBuffer)

	servicePortalClient, closeServicePortalClient, err := newServicePortalClient(controller.ServicePortalOptions{
		ControllerAddress: "127.0.0.1:8443",
		ControllerCAFile:  caFilePath,
		TokenFile:         tokenFilePath,
	}, logger)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if servicePortalClient == nil {
		t.Fatalf("servicePortalClient = nil, want non-nil client")
	}
	if closeServicePortalClient == nil {
		t.Fatalf("closeServicePortalClient = nil, want non-nil cleanup function")
	}

	closeServicePortalClient()

	logOutput := logBuffer.String()
	if !strings.Contains(logOutput, "Service Portal enabled") {
		t.Errorf("expected enabled log message, got: %s", logOutput)
	}
	if strings.Contains(logOutput, "error closing service portal client on shutdown") {
		t.Errorf("unexpected close error in logs: %s", logOutput)
	}
}

func TestNewServicePortalClient_InvalidOptions(t *testing.T) {
	servicePortalClient, closeServicePortalClient, err := newServicePortalClient(controller.ServicePortalOptions{
		ControllerAddress: "127.0.0.1:8443",
		ControllerCAFile:  "/nonexistent/ca.crt",
		TokenFile:         "/nonexistent/token",
	}, logr.Discard())
	if err == nil {
		t.Fatalf("expected error for nonexistent CA file, got nil")
	}
	if servicePortalClient != nil {
		t.Errorf("servicePortalClient = %#v, want nil", servicePortalClient)
	}
	if closeServicePortalClient != nil {
		t.Errorf("closeServicePortalClient = non-nil, want nil on error")
	}
}

func TestBindRunnerFlags(t *testing.T) {
	flagSet := flag.NewFlagSet("eval-runner", flag.ContinueOnError)
	flagSet.SetOutput(io.Discard)

	var boundStartup startupOptions
	var boundControllerOptions controller.Options
	if err := bindRunnerFlags(flagSet, &boundStartup, &boundControllerOptions); err != nil {
		t.Fatalf("bindRunnerFlags failed: %v", err)
	}

	// Verify startupOptions normalization restores defaults for blank required fields and trims optional ones.
	if err := flagSet.Parse([]string{
		"--namespace=   ",
		"--sandbox-namespace= ",
		"--health-probe-bind-address= ",
		"--forge-db= ",
		"--controller-image=  example.com/eval-runner:v1  ",
		"--sample-runner-image=  example.com/runner:v1  ",
	}); err != nil {
		t.Fatalf("flagSet.Parse failed: %v", err)
	}

	resolvedStartup, err := resolveStartupOptions(options.WithFlagSet(flagSet), options.WithoutEnv())
	if err != nil {
		t.Fatalf("resolveStartupOptions failed: %v", err)
	}
	if resolvedStartup.Namespace != discovery.DefaultControllerNamespace {
		t.Errorf("Namespace = %q, want %q", resolvedStartup.Namespace, discovery.DefaultControllerNamespace)
	}
	if resolvedStartup.SandboxNamespace != discovery.DefaultSandboxNamespace {
		t.Errorf("SandboxNamespace = %q, want %q", resolvedStartup.SandboxNamespace, discovery.DefaultSandboxNamespace)
	}
	if resolvedStartup.HealthProbeBindAddress != ":8081" {
		t.Errorf("HealthProbeBindAddress = %q, want :8081", resolvedStartup.HealthProbeBindAddress)
	}
	if resolvedStartup.ForgeDB != "/tmp/forge.db" {
		t.Errorf("ForgeDB = %q, want /tmp/forge.db", resolvedStartup.ForgeDB)
	}
	if resolvedStartup.ControllerImage != "example.com/eval-runner:v1" {
		t.Errorf("ControllerImage = %q, want example.com/eval-runner:v1", resolvedStartup.ControllerImage)
	}
	if resolvedStartup.SampleRunnerImage != "example.com/runner:v1" {
		t.Errorf("SampleRunnerImage = %q, want example.com/runner:v1", resolvedStartup.SampleRunnerImage)
	}
}

func TestResolveControllerImages(t *testing.T) {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "eval-runner-controller-0", Namespace: "eval-runner"},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "controller", Image: "gcr.io/example/eval-runner:v2"}}},
	}
	fakeClient := k8sfake.NewSimpleClientset(pod)
	backoff := wait.Backoff{Duration: time.Millisecond, Factor: 1.0, Steps: 1}

	testCases := []struct {
		name, controllerImage, sampleRunnerImage, podName, podNamespace string
		wantController, wantSampleRunner, wantErrorSubstring            string
	}{
		{"from-pod", "", "", pod.Name, pod.Namespace, "gcr.io/example/eval-runner:v2", "gcr.io/example/sample-runner:v2", ""},
		{"from-pod-with-sample-override", "", "custom/sample-runner:dev", pod.Name, pod.Namespace, "gcr.io/example/eval-runner:v2", "custom/sample-runner:dev", ""},
		{"explicit-controller-image", "gcr.io/example/eval-runner:v3", "", "", "", "gcr.io/example/eval-runner:v3", "gcr.io/example/sample-runner:v3", ""},
		{"sample-override-no-pod", "", "custom/sample-runner:dev", "", "", "", "custom/sample-runner:dev", ""},
		{"missing-pod-env", "", "", "", "", "", "", "POD_NAME and POD_NAMESPACE"},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			gotController, gotSampleRunner, err := resolveControllerImages(t.Context(), fakeClient, backoff, logr.Discard(), testCase.controllerImage, testCase.sampleRunnerImage, testCase.podName, testCase.podNamespace)
			if testCase.wantErrorSubstring != "" {
				if err == nil || !strings.Contains(err.Error(), testCase.wantErrorSubstring) {
					t.Fatalf("err = %v, want substring %q", err, testCase.wantErrorSubstring)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if gotController != testCase.wantController || gotSampleRunner != testCase.wantSampleRunner {
				t.Errorf("got (%q, %q), want (%q, %q)", gotController, gotSampleRunner, testCase.wantController, testCase.wantSampleRunner)
			}
		})
	}
}

func TestInClusterConfigDefaults(t *testing.T) {
	inClusterRESTConfig := &rest.Config{
		Host:            "https://10.96.0.1:443",
		BearerTokenFile: inClusterServiceAccountTokenFile,
	}

	defaults := inClusterConfigDefaults(inClusterRESTConfig, "eval-runner")
	if got := defaults["sessionServerURL"]; got != "http://eval-runner-sessionserver.eval-runner.svc" {
		t.Fatalf("inClusterConfigDefaults(eval-runner) = %q, want http://eval-runner-sessionserver.eval-runner.svc", got)
	}
	if _, hasRunServerURL := defaults["runServerURL"]; hasRunServerURL {
		t.Errorf("inClusterConfigDefaults unexpectedly set runServerURL = %q; want unset by default", defaults["runServerURL"])
	}

	customDefaults := inClusterConfigDefaults(inClusterRESTConfig, "custom-ns")
	if got := customDefaults["sessionServerURL"]; got != "http://eval-runner-sessionserver.custom-ns.svc" {
		t.Fatalf("inClusterConfigDefaults(custom-ns) = %q, want http://eval-runner-sessionserver.custom-ns.svc", got)
	}

	if got := inClusterConfigDefaults(nil, "eval-runner"); got != nil {
		t.Errorf("inClusterConfigDefaults(nil) = %v, want nil", got)
	}
	if got := inClusterConfigDefaults(&rest.Config{Host: "https://127.0.0.1:6443"}, "eval-runner"); got != nil {
		t.Errorf("inClusterConfigDefaults(out-of-cluster) = %v, want nil", got)
	}
}

func TestNewRunClient(t *testing.T) {
	testScheme := runtime.NewScheme()
	if err := v1alpha1.AddToScheme(testScheme); err != nil {
		t.Fatalf("AddToScheme failed: %v", err)
	}

	runClient, runAPIReader, runCache, err := newRunClient("", "eval-runner", testScheme, logr.Discard())
	if err != nil {
		t.Fatalf("newRunClient(empty) failed: %v", err)
	}
	if runClient != nil || runAPIReader != nil || runCache != nil {
		t.Fatalf("newRunClient(empty) = (%v, %v, %v), want all nil", runClient, runAPIReader, runCache)
	}

	store, err := sessionserver.OpenStore(sessionserver.StoreOptions{
		Path: filepath.Join(t.TempDir(), "sessionserver.db"),
	})
	if err != nil {
		t.Fatalf("OpenStore failed: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	server := httptest.NewServer(sessionserver.NewServer(store))
	t.Cleanup(server.Close)

	runClient, runAPIReader, runCache, err = newRunClient(server.URL, "eval-runner", testScheme, logr.Discard())
	if err != nil {
		t.Fatalf("newRunClient(%q) failed: %v", server.URL, err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)

	cacheDone := make(chan error, 1)
	go func() {
		cacheDone <- runCache.Start(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-cacheDone
	})

	if _, err := runCache.GetInformer(ctx, &v1alpha1.Run{}); err != nil {
		t.Fatalf("GetInformer(Run) failed: %v", err)
	}
	if !runCache.WaitForCacheSync(ctx) {
		t.Fatal("WaitForCacheSync(runCache) returned false")
	}

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "eval-runner",
			Name:      "smoke-run",
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{URL: "https://github.com/org/repo.git", Commit: "abc1234"},
		},
	}
	if err := runClient.Create(ctx, run); err != nil {
		t.Fatalf("runClient.Create(Run) failed: %v", err)
	}

	var direct v1alpha1.Run
	key := types.NamespacedName{Namespace: "eval-runner", Name: "smoke-run"}
	if err := runAPIReader.Get(ctx, key, &direct); err != nil {
		t.Fatalf("runAPIReader.Get(Run) failed: %v", err)
	}
	if direct.Spec.Repo.Commit != "abc1234" {
		t.Errorf("direct Run commit = %q, want abc1234", direct.Spec.Repo.Commit)
	}

	if err := wait.PollUntilContextTimeout(ctx, 20*time.Millisecond, 5*time.Second, true, func(pollCtx context.Context) (bool, error) {
		var cached v1alpha1.Run
		if getErr := runClient.Get(pollCtx, key, &cached); getErr != nil {
			if apierrors.IsNotFound(getErr) {
				return false, nil
			}
			return false, getErr
		}
		return cached.Spec.Repo.Commit == "abc1234", nil
	}); err != nil {
		t.Fatalf("timed out waiting for runCache watch to observe created Run: %v", err)
	}
}
