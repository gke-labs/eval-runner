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

package controller

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/internal/fakes"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	"github.com/gke-labs/eval-runner/pkg/artifacts/gcs"
	"github.com/gke-labs/eval-runner/pkg/artifacts/sinkconfig"
	"github.com/gke-labs/eval-runner/pkg/configkeys"
	"github.com/gke-labs/eval-runner/pkg/forge"
	"github.com/gke-labs/eval-runner/pkg/forge/consumer"
	"github.com/gke-labs/eval-runner/pkg/forge/store"
	"github.com/gke-labs/eval-runner/pkg/forge/syncer"
	"github.com/gke-labs/eval-runner/pkg/modelcache"
	"github.com/gke-labs/eval-runner/pkg/options"
	"github.com/gke-labs/eval-runner/pkg/registryportal"
	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func resolveWithFlags(t *testing.T, configMap *corev1.ConfigMap, arguments ...string) (ClusterConfig, error) {
	t.Helper()
	flagSet := flag.NewFlagSet("controller-test", flag.ContinueOnError)
	flagSet.SetOutput(io.Discard)
	return Parse(flagSet, arguments, configMap, options.WithoutEnv())
}

func mustFlagSet(t *testing.T, arguments ...string) *flag.FlagSet {
	t.Helper()
	flagSet := flag.NewFlagSet("controller-test", flag.ContinueOnError)
	flagSet.SetOutput(io.Discard)
	var boundOptions Options
	if err := BindFlags(flagSet, &boundOptions); err != nil {
		t.Fatalf("BindFlags failed: %v", err)
	}
	if err := flagSet.Parse(arguments); err != nil {
		t.Fatalf("flagSet.Parse(%v) failed: %v", arguments, err)
	}
	return flagSet
}

func TestResolveConfig_ValidationAndNormalization(t *testing.T) {
	t.Run("invalid values rejected", func(t *testing.T) {
		cases := []struct {
			name        string
			key         string
			value       string
			errContains string
		}{
			{name: "zero discoveryDeadline", key: ConfigMapKeyDiscoveryDeadline, value: "0s", errContains: ConfigMapKeyDiscoveryDeadline},
			{name: "negative executionDeadline", key: ConfigMapKeyExecutionDeadline, value: "-5m", errContains: ConfigMapKeyExecutionDeadline},
			{name: "zero evalGracePeriod", key: ConfigMapKeyEvalGracePeriod, value: "0s", errContains: ConfigMapKeyEvalGracePeriod},
			{name: "sub-second pollProgressInterval", key: ConfigMapKeyPollProgressInterval, value: "500ms", errContains: ConfigMapKeyPollProgressInterval},
			{name: "zero maxParallelEvals", key: ConfigMapKeyMaxParallelEvals, value: "0", errContains: ConfigMapKeyMaxParallelEvals},
			{name: "zero maxParallelKindSandboxes", key: ConfigMapKeyMaxParallelKindSandboxes, value: "0", errContains: ConfigMapKeyMaxParallelKindSandboxes},
			{name: "invalid artifactBucket subpath", key: ConfigMapKeyArtifactBucket, value: "gs://my-bucket/subpath", errContains: ConfigMapKeyArtifactBucket},
			{name: "disabled sandboxdImage", key: ConfigMapKeySandboxdImage, value: "NONE", errContains: ConfigMapKeySandboxdImage},
			{name: "invalid githubTokenSecret", key: ConfigMapKeyGitHubTokenSecret, value: "INVALID_SECRET!", errContains: ConfigMapKeyGitHubTokenSecret},
			{name: "invalid githubAppSecret", key: ConfigMapKeyGitHubAppSecret, value: "INVALID_APP!", errContains: ConfigMapKeyGitHubAppSecret},
			{name: "non-http uiBaseURL", key: ConfigMapKeyUIBaseURL, value: "ftp://eval.example.com", errContains: ConfigMapKeyUIBaseURL},
			{name: "invalid inconclusivePolicy", key: ConfigMapKeyInconclusivePolicy, value: "bogus", errContains: ConfigMapKeyInconclusivePolicy},
			{name: "invalid affinityMode", key: ConfigMapKeyAffinityMode, value: "bogus", errContains: ConfigMapKeyAffinityMode},
			{name: "zero defaultBatchSize", key: ConfigMapKeyDefaultBatchSize, value: "0", errContains: ConfigMapKeyDefaultBatchSize},
			{name: "zero defaultMaxSamplesPerEval", key: ConfigMapKeyDefaultMaxSamplesPerEval, value: "0", errContains: ConfigMapKeyDefaultMaxSamplesPerEval},
			{name: "zero lsRemoteInterval", key: configkeys.ConfigMapKeyLsRemoteInterval, value: "0s", errContains: configkeys.ConfigMapKeyLsRemoteInterval},
			{name: "zero fullReconcileInterval", key: configkeys.ConfigMapKeyFullReconcileInterval, value: "0s", errContains: configkeys.ConfigMapKeyFullReconcileInterval},
			{name: "zero rateLimitFloorPercent", key: configkeys.ConfigMapKeyRateLimitFloorPercent, value: "0", errContains: configkeys.ConfigMapKeyRateLimitFloorPercent},
			{name: "zero headTargetCIHalfWidth", key: configkeys.ConfigMapKeyHeadTargetCIHalfWidth, value: "0", errContains: configkeys.ConfigMapKeyHeadTargetCIHalfWidth},
			{name: "one headTargetCIHalfWidth", key: configkeys.ConfigMapKeyHeadTargetCIHalfWidth, value: "1.0", errContains: configkeys.ConfigMapKeyHeadTargetCIHalfWidth},
			{name: "zero headMaxSamplesPerEval", key: configkeys.ConfigMapKeyHeadMaxSamplesPerEval, value: "0", errContains: configkeys.ConfigMapKeyHeadMaxSamplesPerEval},
			{name: "negative headTopUpTimeBudget", key: configkeys.ConfigMapKeyHeadTopUpTimeBudget, value: "-10m", errContains: configkeys.ConfigMapKeyHeadTopUpTimeBudget},
			{name: "negative headTopUpMaxEvals", key: configkeys.ConfigMapKeyHeadTopUpMaxEvals, value: "-1", errContains: configkeys.ConfigMapKeyHeadTopUpMaxEvals},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				cm := &corev1.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
					Data:       map[string]string{tc.key: tc.value},
				}
				_, err := Resolve(cm, options.WithoutEnv())
				if err == nil {
					t.Fatalf("expected error for %s=%q, got nil", tc.key, tc.value)
				}
				if !strings.Contains(err.Error(), tc.errContains) {
					t.Errorf("expected error containing %q, got %q", tc.errContains, err.Error())
				}
			})
		}
	})

	t.Run("headMaxSamplesPerEval inherits defaultMaxSamplesPerEval when unset", func(t *testing.T) {
		cm := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
			Data:       map[string]string{ConfigMapKeyDefaultMaxSamplesPerEval: "128"},
		}
		cfg, err := Resolve(cm, options.WithoutEnv())
		if err != nil {
			t.Fatalf("Resolve failed: %v", err)
		}
		if cfg.HeadMaxSamplesPerEval != 128 {
			t.Errorf("HeadMaxSamplesPerEval = %d, want 128", cfg.HeadMaxSamplesPerEval)
		}
	})

	t.Run("headTopUpTimeBudget and headTopUpMaxEvals resolve and disable with none", func(t *testing.T) {
		cm := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
			Data: map[string]string{
				configkeys.ConfigMapKeyHeadTopUpTimeBudget: "15m",
				configkeys.ConfigMapKeyHeadTopUpMaxEvals:   "12",
			},
		}
		cfg, err := Resolve(cm, options.WithoutEnv())
		if err != nil {
			t.Fatalf("Resolve failed: %v", err)
		}
		if cfg.HeadTopUpTimeBudget != 15*time.Minute {
			t.Errorf("HeadTopUpTimeBudget = %v, want 15m", cfg.HeadTopUpTimeBudget)
		}
		if cfg.HeadTopUpMaxEvals != 12 {
			t.Errorf("HeadTopUpMaxEvals = %d, want 12", cfg.HeadTopUpMaxEvals)
		}

		cmDisabled := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
			Data: map[string]string{
				configkeys.ConfigMapKeyHeadTopUpTimeBudget: "none",
				configkeys.ConfigMapKeyHeadTopUpMaxEvals:   "none",
			},
		}
		cfgDisabled, err := Resolve(cmDisabled, options.WithoutEnv())
		if err != nil {
			t.Fatalf("Resolve disabled failed: %v", err)
		}
		if cfgDisabled.HeadTopUpTimeBudget != 0 || cfgDisabled.HeadTopUpMaxEvals != 0 {
			t.Errorf("expected disabled subset budgets (0, 0), got (%v, %d)", cfgDisabled.HeadTopUpTimeBudget, cfgDisabled.HeadTopUpMaxEvals)
		}
	})

	t.Run("deduplicates host, pool, and role lists", func(t *testing.T) {
		cm := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
			Data: map[string]string{
				ConfigMapKeySandboxEgressHosts:  "github.com, *.googleapis.com, github.com",
				ConfigMapKeyGCPProjectPool:      "proj-a, proj-b, proj-a",
				ConfigMapKeyGCPProjectEvalRoles: "roles/viewer, roles/storage.admin, roles/viewer",
			},
		}
		cfg, err := Resolve(cm, options.WithoutEnv())
		if err != nil {
			t.Fatalf("Resolve failed: %v", err)
		}
		if !reflect.DeepEqual(cfg.SandboxEgressHosts, []string{"github.com", "*.googleapis.com"}) {
			t.Errorf("SandboxEgressHosts = %v, want [github.com *.googleapis.com]", cfg.SandboxEgressHosts)
		}
		if !reflect.DeepEqual(cfg.GCPProjectPool, []string{"proj-a", "proj-b"}) {
			t.Errorf("GCPProjectPool = %v, want [proj-a proj-b]", cfg.GCPProjectPool)
		}
		if !reflect.DeepEqual(cfg.GCPProjectEvalRoles, []string{"roles/viewer", "roles/storage.admin"}) {
			t.Errorf("GCPProjectEvalRoles = %v, want [roles/viewer roles/storage.admin]", cfg.GCPProjectEvalRoles)
		}
	})
}

func TestResolveConfig_ModelSecretIgnored(t *testing.T) {
	// A ConfigMap with modelSecret (even with arbitrary or previously invalid values)
	// must be tolerated and must not prevent startup, even under strict-config mode.
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "eval-runner",
			Name:      DefaultConfigMapName,
		},
		Data: map[string]string{
			"modelSecret": "some-secret-name",
		},
	}

	t.Run("ignored in standard resolution", func(t *testing.T) {
		_, err := Resolve(cm, options.WithoutEnv())
		if err != nil {
			t.Fatalf("unexpected error resolving config with modelSecret: %v", err)
		}
	})

	t.Run("tolerated under strict config mode", func(t *testing.T) {
		_, err := resolveWithFlags(t, cm, "--strict-config")
		if err != nil {
			t.Fatalf("unexpected error under strict-config with legacy modelSecret: %v", err)
		}
	})
}

func TestLoadAndResolve_MissingConfigMap(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatalf("failed to add corev1 to scheme: %v", err)
	}

	// Empty client - no ConfigMap exists
	fakeClient := fake.NewClientBuilder().WithScheme(scheme).Build()

	cfg, err := LoadAndResolve(
		t.Context(),
		fakeClient,
		"eval-runner",
		DefaultConfigMapName,
		logr.Discard(),
		options.WithoutEnv(),
	)
	if err != nil {
		t.Fatalf("missing ConfigMap should not produce error: %v", err)
	}

	expected := DefaultClusterConfig()
	if !reflect.DeepEqual(cfg, expected) {
		t.Errorf("expected default config %+v, got %+v", expected, cfg)
	}
}

func TestLoadAndResolve_PresentConfigMap(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatalf("failed to add corev1 to scheme: %v", err)
	}

	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "eval-runner",
			Name:      DefaultConfigMapName,
		},
		Data: map[string]string{
			"artifactBucket":    "gs://my-cluster-bucket",
			"discoveryDeadline": "15m",
		},
	}

	fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(cm).Build()

	cfg, err := LoadAndResolve(
		t.Context(),
		fakeClient,
		"eval-runner",
		DefaultConfigMapName,
		logr.Discard(),
		options.WithoutEnv(),
	)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if cfg.ArtifactBucket != "gs://my-cluster-bucket" {
		t.Errorf("expected ArtifactBucket gs://my-cluster-bucket, got %q", cfg.ArtifactBucket)
	}
	if cfg.DiscoveryDeadline != 15*time.Minute {
		t.Errorf("expected DiscoveryDeadline 15m, got %v", cfg.DiscoveryDeadline)
	}
	if cfg.ExecutionDeadline != DefaultExecutionDeadline {
		t.Errorf("expected default ExecutionDeadline, got %v", cfg.ExecutionDeadline)
	}
}

type errorReader struct {
	err error
}

func (e *errorReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	return e.err
}

func (e *errorReader) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	return e.err
}

func TestLoadClusterConfig_ReaderError(t *testing.T) {
	injectedErr := errors.New("connection refused")
	errReader := &errorReader{err: injectedErr}

	_, err := LoadClusterConfig(t.Context(), errReader, "eval-runner", DefaultConfigMapName)
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	if !strings.Contains(err.Error(), "connection refused") {
		t.Errorf("expected error containing connection refused, got %v", err)
	}
}

type testLogSink struct {
	entries []string
}

func (s *testLogSink) Init(info logr.RuntimeInfo) {}
func (s *testLogSink) Enabled(level int) bool     { return true }
func (s *testLogSink) Info(level int, msg string, keysAndValues ...any) {
	s.entries = append(s.entries, fmt.Sprintf("%s: %v", msg, keysAndValues))
}
func (s *testLogSink) Error(err error, msg string, keysAndValues ...any) {
	s.entries = append(s.entries, fmt.Sprintf("ERROR: %s: %v (%v)", msg, keysAndValues, err))
}
func (s *testLogSink) WithValues(keysAndValues ...any) logr.LogSink { return s }
func (s *testLogSink) WithName(name string) logr.LogSink            { return s }

func TestUnknownConfigMapKeys(t *testing.T) {
	// 1. nil ConfigMap
	if unknown := UnknownConfigMapKeys(nil); unknown != nil {
		t.Errorf("expected nil for nil ConfigMap, got %v", unknown)
	}

	// 2. nil Data
	cmEmpty := &corev1.ConfigMap{}
	if unknown := UnknownConfigMapKeys(cmEmpty); unknown != nil {
		t.Errorf("expected nil for nil Data, got %v", unknown)
	}

	// 3. all recognized keys
	cmRecognized := &corev1.ConfigMap{
		Data: map[string]string{
			ConfigMapKeyArtifactBucket:                      "gs://b",
			ConfigMapKeyArtifactDir:                         "/tmp",
			ConfigMapKeyArtifactMaxUploadBytes:              "10485760",
			ConfigMapKeyDiscoveryDeadline:                   "10m",
			ConfigMapKeyExecutionDeadline:                   "30m",
			ConfigMapKeyMaxParallelEvals:                    "4",
			ConfigMapKeyMaxParallelKindSandboxes:            "6",
			ConfigMapKeyModelSecret:                         "sec",
			ConfigMapKeySandboxdImage:                       "img:tag",
			ConfigMapKeyEvalGracePeriod:                     "30s",
			ConfigMapKeyGitHubTokenSecret:                   "gh-token",
			ConfigMapKeyGitHubAppSecret:                     "gh-app",
			ConfigMapKeyUIBaseURL:                           "https://ui",
			ConfigMapKeyInconclusivePolicy:                  "neutral",
			configkeys.ConfigMapKeyGitHubWebhookSecret:      "gh-wh",
			configkeys.ConfigMapKeyWebhookRepositories:      "org/repo",
			configkeys.ConfigMapKeyAllowedCloneHosts:        "github.com",
			configkeys.ConfigMapKeyDefaultModel:             "model",
			configkeys.ConfigMapKeyDefaultLimit:             "5",
			configkeys.ConfigMapKeyDefaultBatchSize:         "8",
			configkeys.ConfigMapKeyDefaultMaxSamplesPerEval: "64",
			configkeys.ConfigMapKeyDefaultBudgetUSD:         "0.50",
			configkeys.ConfigMapKeyCommandUsers:             "user1,user2",
			ConfigMapKeySandboxEgressHosts:                  "*.googleapis.com,github.com",
			configkeys.ConfigMapKeyHeadTopUpInterval:        "6h",
			configkeys.ConfigMapKeyHeadTargetCIHalfWidth:    "0.05",
			configkeys.ConfigMapKeyHeadMaxSamplesPerEval:    "64",
			configkeys.ConfigMapKeyHeadTopUpTimeBudget:      "15m",
			configkeys.ConfigMapKeyHeadTopUpMaxEvals:        "12",
			ConfigMapKeyGoProxyServicePortalEnabled:         "true",
			ConfigMapKeyRegistryServicePortalEnabled:        "true",
			ConfigMapKeyHTTPCacheServicePortalEnabled:       "true",
			ConfigMapKeyOCICacheServicePortalEnabled:        "true",
			ConfigMapKeyServicePortalsNamespace:             "eval-runner-service-portals",
		},
	}
	if unknown := UnknownConfigMapKeys(cmRecognized); unknown != nil {
		t.Errorf("expected nil for recognized keys, got %v", unknown)
	}

	// 4. unrecognized keys are returned sorted
	cmWithUnknown := &corev1.ConfigMap{
		Data: map[string]string{
			"artifactBuckets": "gs://typo",
			"unknownKey2":     "val2",
			"anotherUnknown":  "val1",
			"artifactBucket":  "gs://good",
		},
	}
	expected := []string{"anotherUnknown", "artifactBuckets", "unknownKey2"}
	unknown := UnknownConfigMapKeys(cmWithUnknown)
	if !reflect.DeepEqual(unknown, expected) {
		t.Errorf("expected %v, got %v", expected, unknown)
	}
}

func TestResolveConfig_StrictMode(t *testing.T) {
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "eval-runner",
			Name:      DefaultConfigMapName,
		},
		Data: map[string]string{
			"artifactBuckets": "gs://typo",
			"artifactBucket":  "gs://valid-bucket",
		},
	}

	// When strict-config is disabled (default), unknown keys are ignored by Resolve
	cfg, err := Resolve(cm, options.WithoutEnv())
	if err != nil {
		t.Fatalf("unexpected error when strict-config is false: %v", err)
	}
	if cfg.ArtifactBucket != "gs://valid-bucket" {
		t.Errorf("expected ArtifactBucket gs://valid-bucket, got %q", cfg.ArtifactBucket)
	}

	// When strict-config is enabled, Resolve fails fast with descriptive error
	_, err = resolveWithFlags(t, cm, "--strict-config")
	if err == nil {
		t.Fatal("expected error when strict-config is true, got nil")
	}
	if !strings.Contains(err.Error(), "unrecognised keys in ConfigMap") {
		t.Errorf("expected error mentioning unrecognised keys, got %q", err.Error())
	}
	if !strings.Contains(err.Error(), "artifactBuckets") {
		t.Errorf("expected error mentioning artifactBuckets, got %q", err.Error())
	}

	// When strict-config is enabled but all keys are valid, Resolve succeeds
	cmValid := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "eval-runner",
			Name:      DefaultConfigMapName,
		},
		Data: map[string]string{
			"artifactBucket": "gs://valid-bucket",
		},
	}
	cfgValid, err := resolveWithFlags(t, cmValid, "--strict-config")
	if err != nil {
		t.Fatalf("unexpected error when strict-config is true with valid keys: %v", err)
	}
	if cfgValid.ArtifactBucket != "gs://valid-bucket" {
		t.Errorf("expected ArtifactBucket gs://valid-bucket, got %q", cfgValid.ArtifactBucket)
	}
}

func TestLoadAndResolve_UnknownKeyWarning(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatalf("failed to add corev1 to scheme: %v", err)
	}

	cmUnknown := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "eval-runner",
			Name:      DefaultConfigMapName,
		},
		Data: map[string]string{
			"artifactBuckets": "gs://typo",
			"extraField":      "value",
		},
	}
	fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(cmUnknown).Build()

	sink := &testLogSink{}
	logger := logr.New(sink)

	cfg, err := LoadAndResolve(
		t.Context(),
		fakeClient,
		"eval-runner",
		DefaultConfigMapName,
		logger,
		options.WithoutEnv(),
	)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	// Verify built-in defaults applied
	if !reflect.DeepEqual(cfg, DefaultClusterConfig()) {
		t.Errorf("expected default cluster config, got %+v", cfg)
	}

	// Verify warning logged
	warningFound := false
	for _, entry := range sink.entries {
		if strings.Contains(entry, "warning: unrecognised keys in ConfigMap") &&
			strings.Contains(entry, "artifactBuckets") &&
			strings.Contains(entry, "extraField") {
			warningFound = true
			break
		}
	}
	if !warningFound {
		t.Errorf("expected warning logged for unrecognised keys, got entries: %v", sink.entries)
	}

	// Verify fail-fast when StrictConfig is enabled
	sinkStrict := &testLogSink{}
	loggerStrict := logr.New(sinkStrict)
	_, err = LoadAndResolve(
		t.Context(),
		fakeClient,
		"eval-runner",
		DefaultConfigMapName,
		loggerStrict,
		options.WithFlagSet(mustFlagSet(t, "--strict-config")),
		options.WithoutEnv(),
	)
	if err == nil {
		t.Fatal("expected error under strict config, got nil")
	}
	if !strings.Contains(err.Error(), "unrecognised keys in ConfigMap") {
		t.Errorf("expected unrecognised keys error, got %v", err)
	}

	// Verify no warning logged when only recognized keys are present
	cmKnown := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "eval-runner",
			Name:      DefaultConfigMapName,
		},
		Data: map[string]string{
			"artifactBucket": "gs://valid-bucket",
		},
	}
	fakeClientKnown := fake.NewClientBuilder().WithScheme(scheme).WithObjects(cmKnown).Build()
	sinkKnown := &testLogSink{}
	loggerKnown := logr.New(sinkKnown)
	_, err = LoadAndResolve(
		t.Context(),
		fakeClientKnown,
		"eval-runner",
		DefaultConfigMapName,
		loggerKnown,
		options.WithoutEnv(),
	)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	for _, entry := range sinkKnown.entries {
		if strings.Contains(entry, "unrecognised keys") {
			t.Errorf("unexpected warning logged for recognized keys: %s", entry)
		}
	}
}

// TestKnownConfigMapKeys_AllConstantsRegistered ensures that every constant whose identifier
// starts with "ConfigMapKey" in any package in the repository appears in KnownConfigMapKeys.
// This prevents adding a new ConfigMapKey constant without registering it in KnownConfigMapKeys.
// It resolves both string literals and identifier / selector RHS values (e.g. ConfigMapKeyX = otherConst or pkg.Const).
func TestKnownConfigMapKeys_AllConstantsRegistered(t *testing.T) {
	// Find repository root
	repoRoot := ""
	dir := "."
	for i := 0; i < 5; i++ {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			repoRoot = dir
			break
		}
		dir = filepath.Join("..", dir)
	}
	if repoRoot == "" {
		t.Fatal("could not find repository root containing go.mod")
	}

	fset := token.NewFileSet()

	type constDecl struct {
		pkgName string
		name    string
		expr    ast.Expr
		path    string
	}
	var allDecls []constDecl
	resolved := make(map[string]string) // "pkgName.Name" -> value AND "Name" -> value

	err := filepath.Walk(repoRoot, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if info.IsDir() {
			if path == repoRoot {
				return nil
			}
			name := info.Name()
			if strings.HasPrefix(name, ".") || name == "vendor" {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}

		node, err := parser.ParseFile(fset, path, nil, 0)
		if err != nil {
			return fmt.Errorf("failed to parse %s: %w", path, err)
		}

		pkgName := node.Name.Name
		for _, decl := range node.Decls {
			genDecl, ok := decl.(*ast.GenDecl)
			if !ok || genDecl.Tok != token.CONST {
				continue
			}
			var lastExpr ast.Expr
			for _, spec := range genDecl.Specs {
				valSpec, ok := spec.(*ast.ValueSpec)
				if !ok {
					continue
				}
				for i, name := range valSpec.Names {
					if i < len(valSpec.Values) {
						lastExpr = valSpec.Values[i]
					}
					expr := lastExpr
					if expr == nil {
						continue
					}
					allDecls = append(allDecls, constDecl{
						pkgName: pkgName,
						name:    name.Name,
						expr:    expr,
						path:    path,
					})
					if lit, ok := expr.(*ast.BasicLit); ok && lit.Kind == token.STRING {
						val, err := strconv.Unquote(lit.Value)
						if err == nil {
							resolved[pkgName+"."+name.Name] = val
							if _, exists := resolved[name.Name]; !exists {
								resolved[name.Name] = val
							}
						}
					}
				}
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("failed walking repository files: %v", err)
	}

	// Iteratively resolve identifier and selector RHS expressions (e.g. ConfigMapKeyX = otherConst or pkg.Const)
	for pass := 0; pass < 10; pass++ {
		progress := false
		for _, d := range allDecls {
			if _, ok := resolved[d.pkgName+"."+d.name]; ok {
				continue
			}
			var val string
			var found bool
			switch e := d.expr.(type) {
			case *ast.Ident:
				if v, ok := resolved[d.pkgName+"."+e.Name]; ok {
					val, found = v, true
				} else if v, ok := resolved[e.Name]; ok {
					val, found = v, true
				}
			case *ast.SelectorExpr:
				if xIdent, ok := e.X.(*ast.Ident); ok {
					if v, ok := resolved[xIdent.Name+"."+e.Sel.Name]; ok {
						val, found = v, true
					}
				}
			}
			if found {
				resolved[d.pkgName+"."+d.name] = val
				if _, ok := resolved[d.name]; !ok {
					resolved[d.name] = val
				}
				progress = true
			}
		}
		if !progress {
			break
		}
	}

	foundConstants := make(map[string]string) // constName -> constValue
	for _, d := range allDecls {
		if strings.HasPrefix(d.name, "ConfigMapKey") {
			val, ok := resolved[d.pkgName+"."+d.name]
			if !ok {
				t.Errorf("could not resolve string value for constant %s in %s", d.name, d.path)
				continue
			}
			if existing, exists := foundConstants[d.name]; exists && existing != val {
				t.Errorf("conflicting values for constant %s: %q in %s vs %q", d.name, val, d.path, existing)
			}
			foundConstants[d.name] = val
		}
	}

	if len(foundConstants) == 0 {
		t.Fatal("expected to find ConfigMapKey constants, found none")
	}
	if len(foundConstants) != len(KnownConfigMapKeys) {
		t.Errorf("expected %d ConfigMapKey constants matching KnownConfigMapKeys, found %d", len(KnownConfigMapKeys), len(foundConstants))
	}
	t.Logf("verified %d ConfigMapKey constants across packages", len(foundConstants))

	// Verify that every found constant value is present in KnownConfigMapKeys
	for constName, val := range foundConstants {
		if _, ok := KnownConfigMapKeys[val]; !ok {
			t.Errorf("constant %s with value %q is not registered in KnownConfigMapKeys", constName, val)
		}
	}

	// Verify that KnownConfigMapKeys does not have extra untracked keys
	knownValues := make(map[string]bool)
	for _, val := range foundConstants {
		knownValues[val] = true
	}
	for key := range KnownConfigMapKeys {
		if !knownValues[key] {
			t.Errorf("KnownConfigMapKeys contains key %q which has no corresponding ConfigMapKey* constant", key)
		}
	}
}

func TestResolveConfig_ModelPrices(t *testing.T) {
	t.Run("defaults present when key is absent", func(t *testing.T) {
		// When cm is nil
		cfgNil, err := Resolve(nil, options.WithoutEnv())
		if err != nil {
			t.Fatalf("unexpected error with nil ConfigMap: %v", err)
		}
		if len(cfgNil.Model.Prices) != 4 {
			t.Fatalf("expected 4 default model prices, got %d", len(cfgNil.Model.Prices))
		}
		defaults := DefaultModelPrices()
		for m, wantPrice := range defaults {
			gotPrice, ok := cfgNil.Model.Prices[m]
			if !ok {
				t.Errorf("missing default model %q", m)
			} else if gotPrice != wantPrice {
				t.Errorf("model %q: got price %+v, want %+v", m, gotPrice, wantPrice)
			}
			if cfgNil.Model.PriceSources[m] != v1alpha1.CostSourceDefault {
				t.Errorf("model %q: got source %q, want %q", m, cfgNil.Model.PriceSources[m], v1alpha1.CostSourceDefault)
			}
		}

		// When ConfigMap exists but modelPrices key is absent
		cmEmpty := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: "eval-runner-config"},
			Data:       map[string]string{},
		}
		cfgEmpty, err := Resolve(cmEmpty, options.WithoutEnv())
		if err != nil {
			t.Fatalf("unexpected error with empty ConfigMap: %v", err)
		}
		if len(cfgEmpty.Model.Prices) != 4 {
			t.Fatalf("expected 4 default model prices, got %d", len(cfgEmpty.Model.Prices))
		}
	})

	t.Run("merge and override with configmap", func(t *testing.T) {
		cm := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: "eval-runner-config"},
			Data: map[string]string{
				ConfigMapKeyModelPrices: `{"google/gemini-3.5-flash-lite":{"inputPer1M":0.20,"outputPer1M":0.80},"mockllm/model":{"inputPer1M":1.0,"outputPer1M":2.0},"custom/model":{"inputPer1M":5.0,"outputPer1M":10.0}}`,
			},
		}
		cfg, err := Resolve(cm, options.WithoutEnv())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		// 4 defaults - 2 overridden + 1 new = 5 total
		if len(cfg.Model.Prices) != 5 {
			t.Fatalf("expected 5 model prices after merge, got %d", len(cfg.Model.Prices))
		}

		// Overridden gemini
		p1, ok := cfg.Model.Prices["google/gemini-3.5-flash-lite"]
		if !ok || p1.InputPer1M != 0.20 || p1.OutputPer1M != 0.80 {
			t.Errorf("unexpected price for overridden gemini: %+v", p1)
		}
		if cfg.Model.PriceSources["google/gemini-3.5-flash-lite"] != v1alpha1.CostSourceConfigMap {
			t.Errorf("expected source configmap for overridden gemini, got %q", cfg.Model.PriceSources["google/gemini-3.5-flash-lite"])
		}

		// Overridden mockllm
		p2, ok := cfg.Model.Prices["mockllm/model"]
		if !ok || p2.InputPer1M != 1.0 || p2.OutputPer1M != 2.0 {
			t.Errorf("unexpected price for mockllm: %+v", p2)
		}
		if cfg.Model.PriceSources["mockllm/model"] != v1alpha1.CostSourceConfigMap {
			t.Errorf("expected source configmap for overridden mockllm, got %q", cfg.Model.PriceSources["mockllm/model"])
		}

		// New custom model
		p3, ok := cfg.Model.Prices["custom/model"]
		if !ok || p3.InputPer1M != 5.0 || p3.OutputPer1M != 10.0 {
			t.Errorf("unexpected price for custom/model: %+v", p3)
		}
		if cfg.Model.PriceSources["custom/model"] != v1alpha1.CostSourceConfigMap {
			t.Errorf("expected source configmap for custom/model, got %q", cfg.Model.PriceSources["custom/model"])
		}

		// Non-overridden default retained
		pFlash, ok := cfg.Model.Prices["google/gemini-2.5-flash"]
		if !ok || pFlash.InputPer1M != 0.30 || pFlash.OutputPer1M != 2.50 {
			t.Errorf("unexpected price for non-overridden gemini-2.5-flash: %+v", pFlash)
		}
		if cfg.Model.PriceSources["google/gemini-2.5-flash"] != v1alpha1.CostSourceDefault {
			t.Errorf("expected source default for non-overridden gemini-2.5-flash, got %q", cfg.Model.PriceSources["google/gemini-2.5-flash"])
		}
	})

	t.Run("prefix keys and lookup resolution", func(t *testing.T) {
		cm := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: "eval-runner-config"},
			Data: map[string]string{
				ConfigMapKeyModelPrices: `{"prefix:google/gemini-2.5-":{"inputPer1M":0.25,"outputPer1M":1.50},"prefix:openrouter/":{"inputPer1M":2.00,"outputPer1M":4.00},"openrouter/special":{"inputPer1M":1.00,"outputPer1M":2.00}}`,
			},
		}
		cfg, err := Resolve(cm, options.WithoutEnv())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		// Prefix match overrides defaults for gemini-2.5 models
		p, src, ok := LookupModelPrice("google/gemini-2.5-flash", cfg.Model.Prices, cfg.Model.PriceSources)
		if !ok || p.InputPer1M != 0.25 || p.OutputPer1M != 1.50 || src != v1alpha1.CostSourceConfigMap {
			t.Errorf("expected prefix match for gemini-2.5-flash, got price=%+v, src=%q, ok=%v", p, src, ok)
		}

		// Default exact match for gemini-3.5-flash-lite untouched by gemini-2.5- prefix
		p35, src35, ok35 := LookupModelPrice("google/gemini-3.5-flash-lite", cfg.Model.Prices, cfg.Model.PriceSources)
		if !ok35 || p35.InputPer1M != 0.30 || p35.OutputPer1M != 2.50 || src35 != v1alpha1.CostSourceDefault {
			t.Errorf("expected default price for gemini-3.5-flash-lite, got price=%+v, src=%q, ok=%v", p35, src35, ok35)
		}

		// Exact match in configmap takes precedence over prefix match in configmap
		pSpecial, srcSpecial, okSpecial := LookupModelPrice("openrouter/special", cfg.Model.Prices, cfg.Model.PriceSources)
		if !okSpecial || pSpecial.InputPer1M != 1.00 || pSpecial.OutputPer1M != 2.00 || srcSpecial != v1alpha1.CostSourceConfigMap {
			t.Errorf("expected exact match for openrouter/special, got price=%+v, src=%q, ok=%v", pSpecial, srcSpecial, okSpecial)
		}

		// Other openrouter models match prefix
		pOther, srcOther, okOther := LookupModelPrice("openrouter/meta-llama/llama-3", cfg.Model.Prices, cfg.Model.PriceSources)
		if !okOther || pOther.InputPer1M != 2.00 || pOther.OutputPer1M != 4.00 || srcOther != v1alpha1.CostSourceConfigMap {
			t.Errorf("expected prefix match for openrouter model, got price=%+v, src=%q, ok=%v", pOther, srcOther, okOther)
		}

		// Unknown model has no price
		_, _, okUnknown := LookupModelPrice("anthropic/claude-3-opus", cfg.Model.Prices, cfg.Model.PriceSources)
		if okUnknown {
			t.Errorf("expected false for unknown model price")
		}
	})

	t.Run("empty prefix returns error", func(t *testing.T) {
		cm := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: "eval-runner-config"},
			Data: map[string]string{
				ConfigMapKeyModelPrices: `{"prefix:":{"inputPer1M":0.15,"outputPer1M":0.60}}`,
			},
		}
		_, err := Resolve(cm, options.WithoutEnv())
		if err == nil {
			t.Fatalf("expected error for empty prefix:, got nil")
		}
	})

	t.Run("malformed json returns error", func(t *testing.T) {
		cm := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: "eval-runner-config"},
			Data: map[string]string{
				ConfigMapKeyModelPrices: `not-valid-json`,
			},
		}
		_, err := Resolve(cm, options.WithoutEnv())
		if err == nil {
			t.Fatalf("expected error for malformed json, got nil")
		}
	})

	t.Run("negative price returns error", func(t *testing.T) {
		cm := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: "eval-runner-config"},
			Data: map[string]string{
				ConfigMapKeyModelPrices: `{"model":{"inputPer1M":-0.5,"outputPer1M":1.0}}`,
			},
		}
		_, err := Resolve(cm, options.WithoutEnv())
		if err == nil {
			t.Fatalf("expected error for negative price, got nil")
		}
	})

	t.Run("unknown field returns error", func(t *testing.T) {
		cm := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: "eval-runner-config"},
			Data: map[string]string{
				ConfigMapKeyModelPrices: `{"model":{"inputPerM":0.15,"outputPer1M":0.60}}`,
			},
		}
		_, err := Resolve(cm, options.WithoutEnv())
		if err == nil {
			t.Fatalf("expected error for unknown field in modelPrices, got nil")
		}
	})

	t.Run("disabled sentinel clears prices", func(t *testing.T) {
		cm := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: "eval-runner-config"},
			Data: map[string]string{
				ConfigMapKeyModelPrices: "none",
			},
		}
		cfg, err := Resolve(cm, options.WithoutEnv())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.Model.Prices != nil {
			t.Errorf("expected nil ModelPrices with sentinel none, got %+v", cfg.Model.Prices)
		}
		if !cfg.Model.PricesDisabled {
			t.Errorf("expected ModelPricesDisabled to be true")
		}
	})
}

func TestIsUserAllowed(t *testing.T) {
	allowed := []string{"alice", "bob", "CHARLIE"}
	if !IsUserAllowed("Alice", allowed) {
		t.Errorf("expected Alice to be allowed (case-insensitive)")
	}
	if !IsUserAllowed("charlie", allowed) {
		t.Errorf("expected charlie to be allowed (case-insensitive)")
	}
	if IsUserAllowed("eve", allowed) {
		t.Errorf("expected eve not to be allowed")
	}
	if IsUserAllowed("eve", []string{"*"}) {
		t.Errorf("expected '*' not to act as a wildcard")
	}
}

type trackingTestSink struct {
	artifacts.ArtifactSink
	bucket        string
	dir           string
	closed        atomic.Bool
	blockUpload   chan struct{}
	uploadStarted chan struct{}
}

func (s *trackingTestSink) Close() error {
	s.closed.Store(true)
	return nil
}

func (s *trackingTestSink) Bucket() string {
	return s.bucket
}

func (s *trackingTestSink) StoreArtifact(ctx context.Context, meta artifacts.RunMetadata, filename string, data []byte) (artifacts.StoredArtifact, error) {
	if s.uploadStarted != nil {
		close(s.uploadStarted)
	}
	if s.blockUpload != nil {
		<-s.blockUpload
	}
	return artifacts.StoredArtifact{Location: "stored", Hash: "sha256:mock"}, nil
}

func (s *trackingTestSink) Load(ctx context.Context, path string) ([]byte, error) {
	return []byte("data"), nil
}

func (s *trackingTestSink) ArtifactPrefix(commit string) string {
	if s.bucket != "" {
		return "gs://" + s.bucket + "/" + commit
	}
	return ""
}

func TestConfigReloader_UpdatesConfigMap_SinkFactoryCalledAndOldSinkClosed(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	const ns = "eval-runner"
	const cmName = DefaultConfigMapName

	initialCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:       ns,
			Name:            cmName,
			ResourceVersion: "100",
		},
		Data: map[string]string{
			configkeys.ConfigMapKeyArtifactBucket:    "initial-bucket",
			configkeys.ConfigMapKeyDiscoveryDeadline: "5m",
			configkeys.ConfigMapKeyMaxParallelEvals:  "6",
		},
	}

	clientset := k8sfake.NewSimpleClientset(initialCM)

	watchReady := make(chan struct{})
	var watchOnce sync.Once
	clientset.PrependWatchReactor("configmaps", func(action k8stesting.Action) (bool, watch.Interface, error) {
		w, err := clientset.Tracker().Watch(action.GetResource(), action.GetNamespace())
		watchOnce.Do(func() { close(watchReady) })
		return true, w, err
	})

	var factoryCalls []string
	var createdSinks []*trackingTestSink

	mockFactory := func(ctx context.Context, config sinkconfig.Config) (artifacts.ArtifactSink, error) {
		factoryCalls = append(factoryCalls, config.ArtifactBucket)
		sink := &trackingTestSink{bucket: config.ArtifactBucket, dir: config.ArtifactDir}
		createdSinks = append(createdSinks, sink)
		return sink, nil
	}

	resolveOpts := []options.ResolveOption{options.WithoutEnv()}
	initialCfg, err := Resolve(initialCM, resolveOpts...)
	if err != nil {
		t.Fatalf("failed to resolve initial config: %v", err)
	}

	initialSink, err := mockFactory(ctx, initialCfg.ArtifactConfig())
	if err != nil {
		t.Fatalf("failed to construct initial sink: %v", err)
	}
	reloadableSink := artifacts.NewReloadableSink(initialSink)
	defer reloadableSink.Close()

	runReconciler := &RunReconciler{
		ArtifactSink: reloadableSink,
		Config:       initialCfg,
	}
	compReconciler := &ComparisonReconciler{
		ArtifactSink: reloadableSink,
	}

	reloader := NewConfigReloader(ConfigReloaderOptions{
		ResolveOptions: resolveOpts,
		Logger:         logr.Discard(),
		SinkFactory:    mockFactory,
		ReloadableSink: reloadableSink,
		RunReconciler:  runReconciler,
		CompReconciler: compReconciler,
		InitialConfig:  &initialCfg,
	})

	reloadDone := make(chan struct{}, 10)
	go func() {
		_ = sinkconfig.WatchConfigMap(ctx, clientset, ns, cmName, func(cm *corev1.ConfigMap) {
			_ = reloader.Reload(ctx, cm)
			reloadDone <- struct{}{}
		})
	}()

	// Wait for initial watch event
	select {
	case <-reloadDone:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for initial watch callback")
	}

	select {
	case <-watchReady:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for watch registration")
	}

	if len(factoryCalls) != 1 || factoryCalls[0] != "initial-bucket" {
		t.Fatalf("expected 1 factory call for initial-bucket, got %v", factoryCalls)
	}
	if createdSinks[0].closed.Load() {
		t.Fatal("initial sink should not be closed")
	}

	// Update ConfigMap to new bucket and new discoveryDeadline
	updatedCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:       ns,
			Name:            cmName,
			ResourceVersion: "101",
		},
		Data: map[string]string{
			configkeys.ConfigMapKeyArtifactBucket:    "new-bucket",
			configkeys.ConfigMapKeyDiscoveryDeadline: "15m",
			configkeys.ConfigMapKeyMaxParallelEvals:  "8",
		},
	}
	_, err = clientset.CoreV1().ConfigMaps(ns).Update(ctx, updatedCM, metav1.UpdateOptions{})
	if err != nil {
		t.Fatalf("failed to update ConfigMap: %v", err)
	}

	select {
	case <-reloadDone:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for update reload callback")
	}

	// Assert factory was called with the new bucket
	if len(factoryCalls) != 2 || factoryCalls[1] != "new-bucket" {
		t.Fatalf("expected sink factory called with new-bucket, got %v", factoryCalls)
	}

	// Assert the old sink is closed
	deadline := time.Now().Add(2 * time.Second)
	for !createdSinks[0].closed.Load() && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if !createdSinks[0].closed.Load() {
		t.Fatal("expected old sink (createdSinks[0]) to be closed after ConfigMap update")
	}

	// Assert new sink is not closed
	if createdSinks[1].closed.Load() {
		t.Fatal("new sink (createdSinks[1]) should not be closed")
	}

	// Assert reloadable keys updated on reconcilers
	if runReconciler.discoveryDeadline() != 15*time.Minute {
		t.Errorf("expected discoveryDeadline 15m, got %v", runReconciler.discoveryDeadline())
	}
	if runReconciler.maxParallelEvals() != 8 {
		t.Errorf("expected maxParallelEvals 8, got %d", runReconciler.maxParallelEvals())
	}

	// Verify in-flight safety on next swap:
	// Start an in-flight upload on createdSinks[1]
	createdSinks[1].blockUpload = make(chan struct{})
	createdSinks[1].uploadStarted = make(chan struct{})

	uploadDone := make(chan struct{})
	go func() {
		_, _ = reloadableSink.StoreArtifact(ctx, artifacts.RunMetadata{}, "test.json", []byte("in-flight"))
		close(uploadDone)
	}()

	<-createdSinks[1].uploadStarted
	time.Sleep(20 * time.Millisecond)

	// Update ConfigMap again to third-bucket
	thirdCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:       ns,
			Name:            cmName,
			ResourceVersion: "102",
		},
		Data: map[string]string{
			configkeys.ConfigMapKeyArtifactBucket: "third-bucket",
		},
	}
	_, err = clientset.CoreV1().ConfigMaps(ns).Update(ctx, thirdCM, metav1.UpdateOptions{})
	if err != nil {
		t.Fatalf("failed to update ConfigMap to third-bucket: %v", err)
	}

	select {
	case <-reloadDone:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for third reload callback")
	}

	// Assert createdSinks[1] is NOT closed yet while upload is in-flight
	if createdSinks[1].closed.Load() {
		t.Fatal("expected createdSinks[1] to NOT be closed while in-flight upload is active")
	}

	// Unblock in-flight upload
	close(createdSinks[1].blockUpload)
	<-uploadDone

	deadline = time.Now().Add(2 * time.Second)
	for !createdSinks[1].closed.Load() && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if !createdSinks[1].closed.Load() {
		t.Fatal("expected createdSinks[1] to be closed after in-flight upload completes")
	}
}

func TestConfigReloader_UpdatesWorkloadIdentityProvider_SinkReloaded(t *testing.T) {
	ctx := t.Context()

	initialCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "eval-runner",
			Name:      DefaultConfigMapName,
		},
		Data: map[string]string{
			configkeys.ConfigMapKeyArtifactBucket: "my-bucket",
		},
	}

	var factoryCalls int
	var capturedProvider string
	mockFactory := func(ctx context.Context, config sinkconfig.Config) (artifacts.ArtifactSink, error) {
		factoryCalls++
		capturedProvider = config.GCPWorkloadIdentityProvider
		return &trackingTestSink{bucket: config.ArtifactBucket, dir: config.ArtifactDir}, nil
	}

	resolveOpts := []options.ResolveOption{options.WithoutEnv()}
	initialCfg, err := Resolve(initialCM, resolveOpts...)
	if err != nil {
		t.Fatalf("failed to resolve initial config: %v", err)
	}

	initialSink, err := mockFactory(ctx, initialCfg.ArtifactConfig())
	if err != nil {
		t.Fatalf("failed to construct initial sink: %v", err)
	}
	reloadableSink := artifacts.NewReloadableSink(initialSink)
	defer reloadableSink.Close()

	reloader := NewConfigReloader(ConfigReloaderOptions{
		ResolveOptions: resolveOpts,
		Logger:         logr.Discard(),
		SinkFactory:    mockFactory,
		ReloadableSink: reloadableSink,
		InitialConfig:  &initialCfg,
	})

	// Reload with same config: no reload
	if err := reloader.Reload(ctx, initialCM); err != nil {
		t.Fatalf("Reload failed: %v", err)
	}
	if factoryCalls != 1 {
		t.Fatalf("expected factoryCalls=1, got %d", factoryCalls)
	}

	// Reload with gcpWorkloadIdentityProvider added: sink should be reloaded
	const provider = "//iam.googleapis.com/projects/123/locations/global/workloadIdentityPools/p/providers/pr"
	updatedCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "eval-runner",
			Name:      DefaultConfigMapName,
		},
		Data: map[string]string{
			configkeys.ConfigMapKeyArtifactBucket:              "my-bucket",
			configkeys.ConfigMapKeyGCPWorkloadIdentityProvider: provider,
		},
	}

	if err := reloader.Reload(ctx, updatedCM); err != nil {
		t.Fatalf("Reload with provider failed: %v", err)
	}
	if factoryCalls != 2 {
		t.Fatalf("expected factoryCalls=2 after adding provider, got %d", factoryCalls)
	}
	if capturedProvider != provider {
		t.Fatalf("expected provider %q passed on reload, got %q", provider, capturedProvider)
	}
}

func TestConfigReloader_UpdatesModelPrices_LookupAndDisabledFlipsDynamically(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	const ns = "eval-runner"
	const cmName = DefaultConfigMapName

	// Initial ConfigMap without modelPrices (defaults apply)
	initialCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:       ns,
			Name:            cmName,
			ResourceVersion: "100",
		},
		Data: map[string]string{},
	}

	clientset := k8sfake.NewSimpleClientset(initialCM)

	watchReady := make(chan struct{})
	var watchOnce sync.Once
	clientset.PrependWatchReactor("configmaps", func(action k8stesting.Action) (bool, watch.Interface, error) {
		w, err := clientset.Tracker().Watch(action.GetResource(), action.GetNamespace())
		watchOnce.Do(func() { close(watchReady) })
		return true, w, err
	})

	resolveOpts := []options.ResolveOption{options.WithoutEnv()}
	initialCfg, err := Resolve(initialCM, resolveOpts...)
	if err != nil {
		t.Fatalf("failed to resolve initial config: %v", err)
	}

	runReconciler := &RunReconciler{
		Config: initialCfg,
	}
	compReconciler := &ComparisonReconciler{
		Model: initialCfg.Model,
	}

	reloader := NewConfigReloader(ConfigReloaderOptions{
		ResolveOptions: resolveOpts,
		Logger:         logr.Discard(),
		RunReconciler:  runReconciler,
		CompReconciler: compReconciler,
		InitialConfig:  &initialCfg,
	})

	reloadDone := make(chan struct{}, 10)
	go func() {
		_ = sinkconfig.WatchConfigMap(ctx, clientset, ns, cmName, func(cm *corev1.ConfigMap) {
			_ = reloader.Reload(ctx, cm)
			reloadDone <- struct{}{}
		})
	}()

	select {
	case <-reloadDone:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for initial watch callback")
	}

	select {
	case <-watchReady:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for watch registration")
	}

	// Initial lookup returns default pricing
	p, src, ok := runReconciler.lookupModelPrice("google/gemini-3.5-flash-lite")
	if !ok || p.InputPer1M != 0.30 || p.OutputPer1M != 2.50 || src != v1alpha1.CostSourceDefault {
		t.Fatalf("expected initial default price for gemini-3.5-flash-lite, got price=%+v, src=%q, ok=%v", p, src, ok)
	}
	cp, csrc, cok := compReconciler.lookupModelPrice("google/gemini-3.5-flash-lite")
	if !cok || cp.InputPer1M != 0.30 || cp.OutputPer1M != 2.50 || csrc != v1alpha1.CostSourceDefault {
		t.Fatalf("expected compReconciler initial default price, got price=%+v, src=%q, ok=%v", cp, csrc, cok)
	}

	// 1. Update ConfigMap to override gemini-3.5-flash-lite and add prefix:custom/
	updatedCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:       ns,
			Name:            cmName,
			ResourceVersion: "101",
		},
		Data: map[string]string{
			configkeys.ConfigMapKeyModelPrices: `{"google/gemini-3.5-flash-lite":{"inputPer1M":0.50,"outputPer1M":3.00},"prefix:custom/":{"inputPer1M":1.0,"outputPer1M":2.0}}`,
		},
	}
	if _, err := clientset.CoreV1().ConfigMaps(ns).Update(ctx, updatedCM, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("failed to update ConfigMap: %v", err)
	}

	select {
	case <-reloadDone:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for update reload callback")
	}

	pOverridden, srcOverridden, okOverridden := runReconciler.lookupModelPrice("google/gemini-3.5-flash-lite")
	if !okOverridden || pOverridden.InputPer1M != 0.50 || pOverridden.OutputPer1M != 3.00 || srcOverridden != v1alpha1.CostSourceConfigMap {
		t.Fatalf("expected overridden price from configmap, got price=%+v, src=%q, ok=%v", pOverridden, srcOverridden, okOverridden)
	}

	pPrefix, srcPrefix, okPrefix := compReconciler.lookupModelPrice("custom/model-x")
	if !okPrefix || pPrefix.InputPer1M != 1.0 || pPrefix.OutputPer1M != 2.0 || srcPrefix != v1alpha1.CostSourceConfigMap {
		t.Fatalf("expected prefix price from configmap, got price=%+v, src=%q, ok=%v", pPrefix, srcPrefix, okPrefix)
	}

	// Non-overridden default remains active
	pDef, srcDef, okDef := runReconciler.lookupModelPrice("google/gemini-2.5-pro")
	if !okDef || pDef.InputPer1M != 1.25 || pDef.OutputPer1M != 10.00 || srcDef != v1alpha1.CostSourceDefault {
		t.Fatalf("expected non-overridden default price, got price=%+v, src=%q, ok=%v", pDef, srcDef, okDef)
	}

	// 2. Update ConfigMap to sentinel "none" (disables model prices entirely)
	disabledCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:       ns,
			Name:            cmName,
			ResourceVersion: "102",
		},
		Data: map[string]string{
			configkeys.ConfigMapKeyModelPrices: "none",
		},
	}
	if _, err := clientset.CoreV1().ConfigMaps(ns).Update(ctx, disabledCM, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("failed to update ConfigMap to none: %v", err)
	}

	select {
	case <-reloadDone:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for disable reload callback")
	}

	_, _, okDisabled := runReconciler.lookupModelPrice("google/gemini-3.5-flash-lite")
	if okDisabled {
		t.Fatalf("expected lookup to return false when pricing disabled via none")
	}

	// 3. Invalid JSON update: reload fails and retains previous configuration
	invalidCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:       ns,
			Name:            cmName,
			ResourceVersion: "103",
		},
		Data: map[string]string{
			configkeys.ConfigMapKeyModelPrices: "not-valid-json",
		},
	}
	if _, err := clientset.CoreV1().ConfigMaps(ns).Update(ctx, invalidCM, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("failed to update ConfigMap with invalid json: %v", err)
	}

	select {
	case <-reloadDone:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for invalid reload callback")
	}

	// Should still be disabled (previous state retained)
	_, _, okStillDisabled := runReconciler.lookupModelPrice("google/gemini-3.5-flash-lite")
	if okStillDisabled {
		t.Fatalf("expected lookup to still return false after invalid json reload failure")
	}
}

// TestResolveConfig_Repositories_InvalidEntryRejected verifies that invalid entries in the
// repositories ConfigMap key are rejected with a clear error, and ReloadWait retains active settings.
func TestResolveConfig_Repositories_InvalidEntryRejected(t *testing.T) {
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "eval-runner",
			Name:      "eval-runner-config",
		},
		Data: map[string]string{
			ConfigMapKeyRepositories: "- name: nonsense\n",
		},
	}

	_, err := Resolve(cm, options.WithoutEnv())
	if err == nil {
		t.Fatalf("expected ResolveConfig to reject invalid repository nonsense, got nil")
	}

	expectedSubstr := `invalid repository "nonsense": invalid host, owner, or repo name`
	if !strings.Contains(err.Error(), expectedSubstr) {
		t.Errorf("expected error message to contain %q, got %q", expectedSubstr, err.Error())
	}

	// Test with ReloadWait: ensures reload fails and retains previous configuration
	reloader := NewConfigReloader(ConfigReloaderOptions{
		Logger: logr.Discard(),
	})
	reloadErr := reloader.ReloadWait(t.Context(), cm)
	if reloadErr == nil {
		t.Fatalf("expected ReloadWait to return error on invalid repository configuration")
	}
}

// TestConfigReloader_Repositories_ReloadTriggersImmediateSync verifies that adding a repository
// on runtime reload triggers an immediate sync of it.
func TestConfigReloader_Repositories_ReloadTriggersImmediateSync(t *testing.T) {
	ctx := t.Context()
	ref := forge.RepoRef{Host: "github.com", Owner: "gke-labs", Name: "eval-runner"}

	ff := forge.NewFakeForge("fake")
	ff.SetRepository(ref, &forge.Repository{Ref: ref, DefaultBranch: "main", CloneURL: "https://github.com/gke-labs/eval-runner.git"})
	ff.SetBranches(ref, []forge.Branch{{Name: "main", SHA: "0000000000000000000000000000000000000001"}})
	ff.SetChangeRequests(ref, []forge.ChangeRequest{})
	reg := forge.NewRegistry(ff)

	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "controller-syncer-test.db")
	st, err := store.Open(dbPath)
	if err != nil {
		t.Fatalf("failed to open store: %v", err)
	}
	defer st.Close()

	scheme := runtime.NewScheme()
	_ = v1alpha1.AddToScheme(scheme)
	cl := fake.NewClientBuilder().WithScheme(scheme).Build()

	cons := consumer.New(cl, consumer.Config{
		Namespace:    "eval-runner",
		DefaultModel: "mockllm/model",
		Store:        st,
	})

	syncInst := syncer.New(syncer.SyncerOptions{
		Store:    st,
		Registry: reg,
		Consumer: cons,
	})
	go func() {
		_ = syncInst.Start(ctx)
	}()

	initialCfg := DefaultClusterConfig()
	testSink := &testLogSink{}
	reloader := NewConfigReloader(ConfigReloaderOptions{
		Logger:        logr.New(testSink),
		Syncer:        syncInst,
		Consumer:      cons,
		InitialConfig: &initialCfg,
	})

	// Initial state: store does not have main branch for ref
	branchesBefore, _ := st.ListBranches(ref)
	if len(branchesBefore) != 0 {
		t.Fatalf("expected 0 branches before reload")
	}

	// ConfigMap update adding the repository
	updatedCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "eval-runner",
			Name:      "eval-runner-config",
		},
		Data: map[string]string{
			ConfigMapKeyRepositories:            "- name: gke-labs/eval-runner\n  branches: [main]\n",
			configkeys.ConfigMapKeyDefaultModel: "mockllm/model",
		},
	}

	if err := reloader.ReloadWait(ctx, updatedCM); err != nil {
		t.Fatalf("ReloadWait failed: %v", err)
	}

	// Verify that 'syncing newly added repository' was logged
	var logFound bool
	for _, entry := range testSink.entries {
		if strings.Contains(entry, "syncing newly added repository") && strings.Contains(entry, ref.String()) {
			logFound = true
			break
		}
	}
	if !logFound {
		t.Errorf("expected 'syncing newly added repository' log line for %s, got log entries: %v", ref.String(), testSink.entries)
	}

	// Verify immediate sync of newly added repository: store now contains main branch!
	var branchesAfter []forge.Branch
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		branchesAfter, _ = st.ListBranches(ref)
		if len(branchesAfter) > 0 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if len(branchesAfter) != 1 || branchesAfter[0].Name != "main" {
		t.Fatalf("expected immediate sync to commit main branch to store, got %v", branchesAfter)
	}

	// Verify consumer created the baseline run
	var runs v1alpha1.RunList
	if err := cl.List(ctx, &runs, client.InNamespace("eval-runner")); err != nil {
		t.Fatalf("failed to list runs: %v", err)
	}
	if len(runs.Items) != 1 {
		t.Fatalf("expected consumer to create 1 baseline run immediately upon reload sync, got %d", len(runs.Items))
	}
}

func TestConfigReloader_ProbeCredentials_UnavailableOnFailure(t *testing.T) {
	ctx := t.Context()
	const ns = "eval-runner"
	const cmName = DefaultConfigMapName

	initialSink := artifacts.NewInMemorySink()
	reloadableSink := artifacts.NewReloadableSink(initialSink)

	probeErr := errors.New("dial tcp 169.254.169.254:80: connect: connection refused")
	fakeStorage := fakes.NewFakeStorageClient()
	fakeStorage.BucketAccessError = probeErr

	mockFactory := func(ctx context.Context, config sinkconfig.Config) (artifacts.ArtifactSink, error) {
		if config.ArtifactBucket == "failing-bucket" {
			return gcs.New(ctx, config.ArtifactBucket, gcs.WithStorageClient(fakeStorage))
		}
		if config.ArtifactBucket == "working-bucket" {
			workingStorage := fakes.NewFakeStorageClient()
			return gcs.New(ctx, config.ArtifactBucket, gcs.WithStorageClient(workingStorage))
		}
		return artifacts.NewInMemorySink(), nil
	}

	reloader := NewConfigReloader(ConfigReloaderOptions{
		ReloadableSink: reloadableSink,
		SinkFactory:    mockFactory,
		Logger:         logr.Discard(),
	})

	// 1. Reload with failing-bucket: probe fails, sink marked unavailable
	failingCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: cmName, ResourceVersion: "1"},
		Data: map[string]string{
			configkeys.ConfigMapKeyArtifactBucket: "failing-bucket",
		},
	}
	if err := reloader.ReloadWait(ctx, failingCM); err != nil {
		t.Fatalf("ReloadWait failed: %v", err)
	}

	err, isUnavail := artifacts.IsUnavailable(reloadableSink)
	if !isUnavail {
		t.Fatalf("expected sink to be marked unavailable after failed probe")
	}
	if !errors.Is(err, probeErr) {
		t.Errorf("expected probe error %v, got %v", probeErr, err)
	}

	// 2. Subsequent reload with working-bucket: probe succeeds, sink becomes available
	workingCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: cmName, ResourceVersion: "2"},
		Data: map[string]string{
			configkeys.ConfigMapKeyArtifactBucket: "working-bucket",
		},
	}
	if err := reloader.ReloadWait(ctx, workingCM); err != nil {
		t.Fatalf("ReloadWait failed: %v", err)
	}

	_, isUnavail = artifacts.IsUnavailable(reloadableSink)
	if isUnavail {
		t.Fatalf("expected sink to be available after working probe")
	}
}

func TestResolveConfig_ServicePortalValidation(t *testing.T) {
	t.Run("address requires both CA file and token file", func(t *testing.T) {
		invalidCases := []struct {
			name string
			data map[string]string
		}{
			{
				name: "missing CA and token",
				data: map[string]string{
					configkeys.ConfigMapKeyServicePortalControllerAddress: "127.0.0.1:8443",
				},
			},
			{
				name: "missing token",
				data: map[string]string{
					configkeys.ConfigMapKeyServicePortalControllerAddress: "127.0.0.1:8443",
					configkeys.ConfigMapKeyServicePortalControllerCAFile:  "/etc/service-portal/tls.crt",
				},
			},
			{
				name: "missing CA",
				data: map[string]string{
					configkeys.ConfigMapKeyServicePortalControllerAddress: "127.0.0.1:8443",
					configkeys.ConfigMapKeyServicePortalTokenFile:         "/var/run/secrets/service-portal/token",
				},
			},
			{
				name: "invalid namespace",
				data: map[string]string{
					configkeys.ConfigMapKeyServicePortalsNamespace: "INVALID_NAMESPACE!",
				},
			},
		}
		for _, tc := range invalidCases {
			t.Run(tc.name, func(t *testing.T) {
				cm := &corev1.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
					Data:       tc.data,
				}
				if _, err := Resolve(cm, options.WithoutEnv()); err == nil {
					t.Fatalf("expected validation error for %s, got nil", tc.name)
				}
			})
		}
	})

	t.Run("valid portal options, client options, registry host, and none sentinels", func(t *testing.T) {
		cm := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
			Data: map[string]string{
				configkeys.ConfigMapKeyServicePortalControllerAddress: "127.0.0.1:8443",
				configkeys.ConfigMapKeyServicePortalControllerCAFile:  "/etc/service-portal/tls.crt",
				configkeys.ConfigMapKeyServicePortalTokenFile:         "/var/run/secrets/service-portal/token",
				configkeys.ConfigMapKeyServicePortalAllowedHosts:      "none",
				configkeys.ConfigMapKeyServicePortalAllowedHTTPHosts:  "none",
				configkeys.ConfigMapKeyServicePortalModelBaseURL:      "none",
				configkeys.ConfigMapKeyRegistryServicePortalEnabled:   "true",
				configkeys.ConfigMapKeyServicePortalsNamespace:        "custom-service-portals",
			},
		}
		cfg, err := Resolve(cm, options.WithoutEnv())
		if err != nil {
			t.Fatalf("Resolve failed: %v", err)
		}
		clientOpts := cfg.ServicePortal.ClientOptions()
		if clientOpts.ControllerAddr != "127.0.0.1:8443" || clientOpts.CAFile != "/etc/service-portal/tls.crt" || clientOpts.TokenFile != "/var/run/secrets/service-portal/token" {
			t.Errorf("ClientOptions = %+v, want addr/ca/token populated", clientOpts)
		}
		if cfg.ServicePortal.AllowedHosts != nil || cfg.ServicePortal.AllowedHTTPHosts != nil || cfg.ServicePortal.ModelBaseURL != "" {
			t.Errorf("expected none sentinels to clear portal lists/URL, got %+v", cfg.ServicePortal)
		}
		wantHost := registryportal.ServiceHost("gke-labs_eval-runner", "custom-service-portals")
		if got := cfg.ServicePortal.RegistryServicePortalHostForRepoKey("gke-labs_eval-runner"); got != wantHost {
			t.Errorf("RegistryServicePortalHostForRepoKey() = %q, want %q", got, wantHost)
		}
	})

	t.Run("named ServicePortal struct binds flags, env vars, and ConfigMap keys with servicePortal prefix", func(t *testing.T) {
		want := ServicePortalControllerOptions{
			ControllerAddress:    "127.0.0.1:8443",
			ControllerCAFile:     "/etc/service-portal/ca.crt",
			TokenFile:            "/var/run/secrets/service-portal/token",
			AllowedHosts:         []string{"github.com", "api.openai.com"},
			AllowedHTTPHosts:     []string{"deb.debian.org"},
			ModelBaseURL:         "https://models.example.com/v1",
			ModelCacheBackendURL: "http://model-cache.eval-runner.svc:8090",
		}

		fromFlags, err := resolveWithFlags(t, nil,
			"--service-portal-controller-address="+want.ControllerAddress,
			"--service-portal-controller-ca-file="+want.ControllerCAFile,
			"--service-portal-token-file="+want.TokenFile,
			"--service-portal-allowed-hosts=github.com,api.openai.com",
			"--service-portal-allowed-http-hosts=deb.debian.org",
			"--service-portal-model-base-url="+want.ModelBaseURL,
			"--service-portal-model-cache-backend-url="+want.ModelCacheBackendURL,
		)
		if err != nil {
			t.Fatalf("resolveWithFlags failed: %v", err)
		}
		if !reflect.DeepEqual(fromFlags.ServicePortal.ServicePortalControllerOptions, want) {
			t.Errorf("fromFlags ServicePortalControllerOptions = %+v, want %+v", fromFlags.ServicePortal.ServicePortalControllerOptions, want)
		}

		envValues := map[string]string{
			"EVALRUNNER_SERVICE_PORTAL_CONTROLLER_ADDRESS":      want.ControllerAddress,
			"EVALRUNNER_SERVICE_PORTAL_CONTROLLER_CA_FILE":      want.ControllerCAFile,
			"EVALRUNNER_SERVICE_PORTAL_TOKEN_FILE":              want.TokenFile,
			"EVALRUNNER_SERVICE_PORTAL_ALLOWED_HOSTS":           "github.com,api.openai.com",
			"EVALRUNNER_SERVICE_PORTAL_ALLOWED_HTTP_HOSTS":      "deb.debian.org",
			"EVALRUNNER_SERVICE_PORTAL_MODEL_BASE_URL":          want.ModelBaseURL,
			"EVALRUNNER_SERVICE_PORTAL_MODEL_CACHE_BACKEND_URL": want.ModelCacheBackendURL,
		}
		fromEnv, err := Resolve(nil, options.WithLookupEnv(func(key string) (string, bool) {
			value, ok := envValues[key]
			return value, ok
		}))
		if err != nil {
			t.Fatalf("Resolve(env) failed: %v", err)
		}
		if !reflect.DeepEqual(fromEnv.ServicePortal.ServicePortalControllerOptions, want) {
			t.Errorf("fromEnv ServicePortalControllerOptions = %+v, want %+v", fromEnv.ServicePortal.ServicePortalControllerOptions, want)
		}

		cm := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
			Data: map[string]string{
				configkeys.ConfigMapKeyServicePortalControllerAddress:    want.ControllerAddress,
				configkeys.ConfigMapKeyServicePortalControllerCAFile:     want.ControllerCAFile,
				configkeys.ConfigMapKeyServicePortalTokenFile:            want.TokenFile,
				configkeys.ConfigMapKeyServicePortalAllowedHosts:         "github.com,api.openai.com",
				configkeys.ConfigMapKeyServicePortalAllowedHTTPHosts:     "deb.debian.org",
				configkeys.ConfigMapKeyServicePortalModelBaseURL:         want.ModelBaseURL,
				configkeys.ConfigMapKeyServicePortalModelCacheBackendURL: want.ModelCacheBackendURL,
			},
		}
		fromMap, err := Resolve(cm, options.WithoutEnv())
		if err != nil {
			t.Fatalf("Resolve(ConfigMap) failed: %v", err)
		}
		if !reflect.DeepEqual(fromMap.ServicePortal.ServicePortalControllerOptions, want) {
			t.Errorf("fromMap ServicePortalControllerOptions = %+v, want %+v", fromMap.ServicePortal.ServicePortalControllerOptions, want)
		}
	})
}

func TestDefaultModelConfig(t *testing.T) {
	cfg := DefaultModelConfig()
	if cfg.Prices == nil {
		t.Fatal("expected non-nil default Prices")
	}
	if cfg.PriceSources == nil {
		t.Fatal("expected non-nil default PriceSources")
	}
	if cfg.PricesDisabled {
		t.Errorf("expected PricesDisabled to be false by default")
	}
	if cfg.DefaultModel != "" {
		t.Errorf("expected empty DefaultModel by default, got %q", cfg.DefaultModel)
	}

	price, source, ok := cfg.LookupPrice("google/gemini-2.5-flash")
	if !ok || source != v1alpha1.CostSourceDefault {
		t.Errorf("LookupPrice for default model failed: got price=%+v, source=%v, ok=%v", price, source, ok)
	}

	disabledCfg := ModelConfig{PricesDisabled: true}
	_, _, okDisabled := disabledCfg.LookupPrice("google/gemini-2.5-flash")
	if okDisabled {
		t.Errorf("expected ok=false when PricesDisabled is true")
	}
}

func TestDefaultGitHubConfig(t *testing.T) {
	cfg := DefaultGitHubConfig()
	if cfg.GithubTokenSecret != DefaultGitHubTokenSecret {
		t.Errorf("GithubTokenSecret = %q, want %q", cfg.GithubTokenSecret, DefaultGitHubTokenSecret)
	}
	if cfg.GithubAppSecret != "" {
		t.Errorf("GithubAppSecret = %q, want empty", cfg.GithubAppSecret)
	}
	if cfg.InconclusivePolicy != DefaultInconclusivePolicy {
		t.Errorf("InconclusivePolicy = %q, want %q", cfg.InconclusivePolicy, DefaultInconclusivePolicy)
	}
	if cfg.UIBaseURL != "" {
		t.Errorf("UIBaseURL = %q, want empty", cfg.UIBaseURL)
	}
	if cfg.CommandUsers != nil {
		t.Errorf("CommandUsers = %v, want nil", cfg.CommandUsers)
	}
	if cfg.RateLimitFloorPercent != syncer.DefaultRateFloorPercent {
		t.Errorf("RateLimitFloorPercent = %d, want %d", cfg.RateLimitFloorPercent, syncer.DefaultRateFloorPercent)
	}
}

func TestConfigReloader_GCSRebuiltOnReloadRetainsCacheDirectory(t *testing.T) {
	emulator := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/o") {
			w.Header().Set("Content-Type", "application/json")
			if _, err := w.Write([]byte(`{"items": []}`)); err != nil {
				t.Errorf("failed to write emulator response: %v", err)
			}
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer emulator.Close()
	t.Setenv("STORAGE_EMULATOR_HOST", strings.TrimPrefix(emulator.URL, "http://"))

	ctx := t.Context()
	resolveOpts := []options.ResolveOption{
		options.WithFlagSet(mustFlagSet(t, "--artifact-cache-directory=/tmp/custom-artifact-cache")),
		options.WithoutEnv(),
	}
	initialCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
	}
	initialConfig, err := Resolve(initialCM, resolveOpts...)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}

	initialSink, err := sinkconfig.NewArtifactSink(ctx, initialConfig.ArtifactConfig())
	if err != nil {
		t.Fatalf("NewArtifactSink: %v", err)
	}
	reloadableSink := artifacts.NewReloadableSink(initialSink)
	defer func() {
		if closeError := reloadableSink.Close(); closeError != nil {
			t.Errorf("error closing reloadableSink: %v", closeError)
		}
	}()

	reloader := NewConfigReloader(ConfigReloaderOptions{
		ResolveOptions: resolveOpts,
		Logger:         logr.Discard(),
		ReloadableSink: reloadableSink,
		InitialConfig:  &initialConfig,
	})

	updatedCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName, ResourceVersion: "2"},
		Data: map[string]string{
			configkeys.ConfigMapKeyArtifactBucket: "reloaded-eval-bucket",
		},
	}
	if err := reloader.ReloadWait(ctx, updatedCM); err != nil {
		t.Fatalf("ReloadWait: %v", err)
	}

	currentSink := reloadableSink.Current()
	gcsSink, ok := currentSink.(*gcs.GCSSink)
	if !ok {
		t.Fatalf("expected *gcs.GCSSink, got %T", currentSink)
	}
	if gcsSink.CacheDirectory() != "/tmp/custom-artifact-cache" {
		t.Errorf("expected CacheDirectory %q, got %q", "/tmp/custom-artifact-cache", gcsSink.CacheDirectory())
	}
}

func mapEnvLookup(values map[string]string) func(string) (string, bool) {
	return func(key string) (string, bool) {
		value, found := values[key]
		return value, found
	}
}

func TestOptions_InitDefaults(t *testing.T) {
	var controllerOptions Options
	if err := options.InitDefaults(&controllerOptions); err != nil {
		t.Fatalf("options.InitDefaults(Options) failed: %v", err)
	}

	var clusterConfig ClusterConfig
	if err := options.InitDefaults(&clusterConfig); err != nil {
		t.Fatalf("options.InitDefaults(ClusterConfig) failed: %v", err)
	}

	var servicePortalOptions ServicePortalOptions
	if err := options.InitDefaults(&servicePortalOptions); err != nil {
		t.Fatalf("options.InitDefaults(ServicePortalOptions) failed: %v", err)
	}

	defaultConfig := DefaultClusterConfig()
	if !reflect.DeepEqual(clusterConfig, defaultConfig) {
		t.Errorf("options.InitDefaults(ClusterConfig) = %+v, want %+v", clusterConfig, defaultConfig)
	}

	resolvedFromOptions := controllerOptions.ToClusterConfig()
	if !reflect.DeepEqual(resolvedFromOptions, defaultConfig) {
		t.Errorf("Options.InitDefaults().ToClusterConfig() = %+v, want %+v", resolvedFromOptions, defaultConfig)
	}

	if !reflect.DeepEqual(servicePortalOptions, defaultConfig.ServicePortal) {
		t.Errorf("options.InitDefaults(ServicePortalOptions) = %+v, want %+v", servicePortalOptions, defaultConfig.ServicePortal)
	}

	if clusterConfig.ArtifactCacheDirectory != configkeys.DefaultArtifactCacheDirectory {
		t.Errorf("ArtifactCacheDirectory = %q, want %q", clusterConfig.ArtifactCacheDirectory, configkeys.DefaultArtifactCacheDirectory)
	}
	if clusterConfig.ArtifactMaxUploadBytes != gcs.DefaultMaxUploadBytes {
		t.Errorf("ArtifactMaxUploadBytes = %d, want %d", clusterConfig.ArtifactMaxUploadBytes, gcs.DefaultMaxUploadBytes)
	}
}

func TestOptions_NormalizeAndValidate(t *testing.T) {
	t.Run("normalizes embedded sinkconfig and controller sentinels", func(t *testing.T) {
		var controllerOptions Options
		if err := options.InitDefaults(&controllerOptions); err != nil {
			t.Fatalf("options.InitDefaults failed: %v", err)
		}
		controllerOptions.ArtifactBucket = "  NONE  "
		controllerOptions.ArtifactDir = " none "
		controllerOptions.UIBaseURL = "  https://ui.example.com/// "
		controllerOptions.InconclusivePolicy = "  FAILURE  "
		controllerOptions.AffinityMode = "  PRUNE  "
		controllerOptions.DefaultCohort = "   "
		controllerOptions.ServicePortalsNamespace = "   "

		if err := controllerOptions.NormalizeAndValidate(); err != nil {
			t.Fatalf("NormalizeAndValidate failed: %v", err)
		}
		if controllerOptions.ArtifactBucket != "" {
			t.Errorf("ArtifactBucket = %q, want empty", controllerOptions.ArtifactBucket)
		}
		if controllerOptions.ArtifactDir != "" {
			t.Errorf("ArtifactDir = %q, want empty", controllerOptions.ArtifactDir)
		}
		if controllerOptions.UIBaseURL != "https://ui.example.com" {
			t.Errorf("UIBaseURL = %q, want https://ui.example.com", controllerOptions.UIBaseURL)
		}
		if controllerOptions.InconclusivePolicy != configkeys.InconclusivePolicyFailure {
			t.Errorf("InconclusivePolicy = %q, want failure", controllerOptions.InconclusivePolicy)
		}
		if controllerOptions.AffinityMode != configkeys.AffinityModePrune {
			t.Errorf("AffinityMode = %q, want prune", controllerOptions.AffinityMode)
		}
		if controllerOptions.DefaultCohort != DefaultCohort {
			t.Errorf("DefaultCohort = %q, want %q", controllerOptions.DefaultCohort, DefaultCohort)
		}
		if controllerOptions.ServicePortalsNamespace != DefaultServicePortalsNamespace {
			t.Errorf("ServicePortalsNamespace = %q, want %q", controllerOptions.ServicePortalsNamespace, DefaultServicePortalsNamespace)
		}
	})

	t.Run("propagates embedded sinkconfig validation errors", func(t *testing.T) {
		var controllerOptions Options
		if err := options.InitDefaults(&controllerOptions); err != nil {
			t.Fatalf("options.InitDefaults failed: %v", err)
		}
		controllerOptions.ArtifactMaxUploadBytes = 0

		err := controllerOptions.NormalizeAndValidate()
		if err == nil {
			t.Fatal("expected error for ArtifactMaxUploadBytes=0, got nil")
		}
		if !strings.Contains(err.Error(), "artifactMaxUploadBytes") {
			t.Errorf("expected error mentioning artifactMaxUploadBytes, got %q", err.Error())
		}
	})
}

func TestOptions_ProjectionAndEmbeddedBindings(t *testing.T) {
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
		Data: map[string]string{
			ConfigMapKeyMaxParallelEvals:                     "9",
			ConfigMapKeyMaxParallelKindSandboxes:             "3",
			ConfigMapKeyComparisonTTL:                        "24h",
			configkeys.ConfigMapKeyDefaultBudgetUSD:          "12.5",
			configkeys.ConfigMapKeyHeadTopUpInterval:         "6h",
			configkeys.ConfigMapKeyHeadMaxSamplesPerEval:     "32",
			ConfigMapKeyModelCacheMode:                       "record",
			ConfigMapKeyGitHubTokenSecret:                    "gh-token",
			configkeys.ConfigMapKeyDefaultModel:              "google/gemini-2.5-pro",
			configkeys.ConfigMapKeyServicePortalAllowedHosts: "github.com",
			ConfigMapKeyGoProxyServicePortalEnabled:          "true",
		},
	}

	resolved, err := resolveWithFlags(t, cm, "--strict-config", "--max-parallel-evals=10")
	if err != nil {
		t.Fatalf("resolveWithFlags failed: %v", err)
	}
	if resolved.MaxParallelEvals != 10 {
		t.Errorf("MaxParallelEvals = %d, want 10", resolved.MaxParallelEvals)
	}
	if resolved.MaxParallelKindSandboxes != 3 {
		t.Errorf("MaxParallelKindSandboxes = %d, want 3", resolved.MaxParallelKindSandboxes)
	}
	if resolved.ComparisonTTL != 24*time.Hour {
		t.Errorf("ComparisonTTL = %v, want 24h", resolved.ComparisonTTL)
	}
	if resolved.DefaultBudgetUSD == nil || *resolved.DefaultBudgetUSD != 12.5 {
		t.Errorf("DefaultBudgetUSD = %v, want 12.5", resolved.DefaultBudgetUSD)
	}
	if resolved.HeadTopUpInterval != 6*time.Hour {
		t.Errorf("HeadTopUpInterval = %v, want 6h", resolved.HeadTopUpInterval)
	}
	if resolved.HeadMaxSamplesPerEval != 32 {
		t.Errorf("HeadMaxSamplesPerEval = %d, want 32", resolved.HeadMaxSamplesPerEval)
	}
	if resolved.ModelCacheMode != modelcache.ModeRecord {
		t.Errorf("ModelCacheMode = %q, want record", resolved.ModelCacheMode)
	}
	if resolved.GitHub.GithubTokenSecret != "gh-token" {
		t.Errorf("GitHub.GithubTokenSecret = %q, want gh-token", resolved.GitHub.GithubTokenSecret)
	}
	if resolved.Model.DefaultModel != "google/gemini-2.5-pro" {
		t.Errorf("Model.DefaultModel = %q, want google/gemini-2.5-pro", resolved.Model.DefaultModel)
	}
	if !reflect.DeepEqual(resolved.ServicePortal.AllowedHosts, []string{"github.com"}) {
		t.Errorf("ServicePortal.AllowedHosts = %v, want [github.com]", resolved.ServicePortal.AllowedHosts)
	}
	if !resolved.ServicePortal.GoproxyServicePortalEnabled {
		t.Errorf("ServicePortal.GoproxyServicePortalEnabled = false, want true")
	}
}

func TestOptions_FourLayerPrecedence(t *testing.T) {
	configMap := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
		Data: map[string]string{
			ConfigMapKeyArtifactBucket:    "gs://configmap-bucket",
			ConfigMapKeyDiscoveryDeadline: "15m",
			ConfigMapKeyExecutionDeadline: "40m",
			ConfigMapKeyMaxParallelEvals:  "12",
		},
	}
	environment := map[string]string{
		"EVALRUNNER_ARTIFACT_BUCKET":    "gs://env-bucket",
		"EVALRUNNER_DISCOVERY_DEADLINE": "20m",
		"EVALRUNNER_MAX_PARALLEL_EVALS": "8",
	}

	flagSet := flag.NewFlagSet("precedence", flag.ContinueOnError)
	flagSet.SetOutput(io.Discard)
	resolved, err := Parse(
		flagSet,
		[]string{
			"--artifact-bucket=gs://flag-bucket",
			"--max-parallel-evals=4", // explicitly set to built-in default; must still win over env and ConfigMap
		},
		configMap,
		options.WithLookupEnv(mapEnvLookup(environment)),
	)
	if err != nil {
		t.Fatalf("Parse failed: %v", err)
	}

	// Layer 1: explicit CLI flags beat env, ConfigMap, and defaults.
	if resolved.ArtifactBucket != "gs://flag-bucket" {
		t.Errorf("ArtifactBucket = %q, want gs://flag-bucket", resolved.ArtifactBucket)
	}
	if resolved.MaxParallelEvals != DefaultMaxParallelEvals {
		t.Errorf("MaxParallelEvals = %d, want %d (explicit CLI default overrides env/ConfigMap)", resolved.MaxParallelEvals, DefaultMaxParallelEvals)
	}
	// Layer 2: env var beats ConfigMap and defaults.
	if resolved.DiscoveryDeadline != 20*time.Minute {
		t.Errorf("DiscoveryDeadline = %v, want 20m (env overrides ConfigMap)", resolved.DiscoveryDeadline)
	}
	// Layer 3: ConfigMap beats InitDefaults().
	if resolved.ExecutionDeadline != 40*time.Minute {
		t.Errorf("ExecutionDeadline = %v, want 40m (ConfigMap overrides default)", resolved.ExecutionDeadline)
	}
	// Layer 4: unset fields stay at InitDefaults().
	if resolved.EvalGracePeriod != DefaultEvalGracePeriod {
		t.Errorf("EvalGracePeriod = %v, want %v (built-in default)", resolved.EvalGracePeriod, DefaultEvalGracePeriod)
	}
}

func TestConfigReloader_WithOptions_AtomicReloadRollbackAndDeletion(t *testing.T) {
	ctx := t.Context()

	flagSet := flag.NewFlagSet("reloader", flag.ContinueOnError)
	flagSet.SetOutput(io.Discard)
	var boundOptions Options
	if err := BindFlags(flagSet, &boundOptions); err != nil {
		t.Fatalf("BindFlags failed: %v", err)
	}
	// Pin discovery-deadline via explicit CLI flag so reloads cannot override it.
	if err := flagSet.Parse([]string{"--discovery-deadline=7m"}); err != nil {
		t.Fatalf("flagSet.Parse failed: %v", err)
	}

	environment := map[string]string{
		"EVALRUNNER_POLL_PROGRESS_INTERVAL": "15s",
	}
	resolveOpts := []options.ResolveOption{
		options.WithFlagSet(flagSet),
		options.WithLookupEnv(mapEnvLookup(environment)),
	}

	initialConfigMap := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
		Data: map[string]string{
			ConfigMapKeyDiscoveryDeadline:    "25m", // overridden by CLI flag
			ConfigMapKeyPollProgressInterval: "30s", // overridden by env var
			ConfigMapKeyMaxParallelEvals:     "10",
			ConfigMapKeyArtifactDir:          t.TempDir(),
			ConfigMapKeyModelPrices:          `{"custom-model":{"inputPer1M":1.25,"outputPer1M":2.5}}`,
			ConfigMapKeyRepositories:         "- name: github.com/org/repo\n  branches: [main]\n",
		},
	}

	initialConfig, err := Resolve(initialConfigMap, resolveOpts...)
	if err != nil {
		t.Fatalf("initial Resolve failed: %v", err)
	}

	runReconciler := &RunReconciler{Config: initialConfig}
	compReconciler := &ComparisonReconciler{
		GitHub:        initialConfig.GitHub,
		Model:         initialConfig.Model,
		ComparisonTTL: initialConfig.ComparisonTTL,
		AffinityMode:  initialConfig.AffinityMode,
	}
	reloadableSink := artifacts.NewReloadableSink(artifacts.NewInMemorySink())
	defer func() { _ = reloadableSink.Close() }()

	reloader := NewConfigReloader(ConfigReloaderOptions{
		ResolveOptions: resolveOpts,
		Logger:         logr.Discard(),
		ReloadableSink: reloadableSink,
		RunReconciler:  runReconciler,
		CompReconciler: compReconciler,
		InitialConfig:  &initialConfig,
	})

	// 1. Update ConfigMap: change maxParallelEvals, remove modelPrices, disable artifactDir via "none".
	updatedConfigMap := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
		Data: map[string]string{
			ConfigMapKeyMaxParallelEvals: "6",
			ConfigMapKeyArtifactDir:      ConfigSentinelDisabled,
			ConfigMapKeyComparisonTTL:    "12h",
		},
	}
	if err := reloader.ReloadWait(ctx, updatedConfigMap); err != nil {
		t.Fatalf("ReloadWait (valid update) failed: %v", err)
	}

	runConfig := runReconciler.Config
	if runConfig.DiscoveryDeadline != 7*time.Minute {
		t.Errorf("DiscoveryDeadline = %v, want 7m (explicit CLI flag preserved)", runConfig.DiscoveryDeadline)
	}
	if runConfig.PollProgressInterval != 15*time.Second {
		t.Errorf("PollProgressInterval = %v, want 15s (env var preserved)", runConfig.PollProgressInterval)
	}
	if runConfig.MaxParallelEvals != 6 {
		t.Errorf("MaxParallelEvals = %d, want 6", runConfig.MaxParallelEvals)
	}
	if runConfig.ArtifactDir != "" {
		t.Errorf("ArtifactDir = %q, want empty after 'none' sentinel", runConfig.ArtifactDir)
	}
	if runConfig.ComparisonTTL != 12*time.Hour {
		t.Errorf("ComparisonTTL = %v, want 12h", runConfig.ComparisonTTL)
	}
	if compReconciler.ComparisonTTL != 12*time.Hour {
		t.Errorf("ComparisonReconciler.ComparisonTTL = %v, want 12h", compReconciler.ComparisonTTL)
	}
	if _, hasCustomModel := runConfig.Model.Prices["custom-model"]; hasCustomModel {
		t.Errorf("removed modelPrices key did not revert to defaults")
	}
	if len(runConfig.Repositories) != 0 {
		t.Errorf("removed repositories key did not revert to empty, got %v", runConfig.Repositories)
	}

	// 2. Malformed ConfigMap update: must return error and leave active state untouched.
	malformedConfigMap := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
		Data: map[string]string{
			ConfigMapKeyMaxParallelEvals: "not-a-number",
			ConfigMapKeyComparisonTTL:    "24h",
		},
	}
	if err := reloader.ReloadWait(ctx, malformedConfigMap); err == nil {
		t.Fatalf("expected error on malformed ConfigMap update, got nil")
	}
	afterMalformed := runReconciler.Config
	if afterMalformed.MaxParallelEvals != 6 || afterMalformed.ComparisonTTL != 12*time.Hour {
		t.Errorf("malformed update corrupted active config: MaxParallelEvals=%d ComparisonTTL=%v",
			afterMalformed.MaxParallelEvals, afterMalformed.ComparisonTTL)
	}

	// 3. ConfigMap deletion (nil): ConfigMap-only keys revert to defaults while CLI flag and env var stay active.
	if err := reloader.ReloadWait(ctx, nil); err != nil {
		t.Fatalf("ReloadWait (ConfigMap deletion) failed: %v", err)
	}
	afterDelete := runReconciler.Config
	if afterDelete.MaxParallelEvals != DefaultMaxParallelEvals {
		t.Errorf("after deletion MaxParallelEvals = %d, want default %d", afterDelete.MaxParallelEvals, DefaultMaxParallelEvals)
	}
	if afterDelete.ComparisonTTL != 0 {
		t.Errorf("after deletion ComparisonTTL = %v, want default 0", afterDelete.ComparisonTTL)
	}
	if afterDelete.DiscoveryDeadline != 7*time.Minute {
		t.Errorf("after deletion DiscoveryDeadline = %v, want 7m (CLI flag preserved)", afterDelete.DiscoveryDeadline)
	}
	if afterDelete.PollProgressInterval != 15*time.Second {
		t.Errorf("after deletion PollProgressInterval = %v, want 15s (env var preserved)", afterDelete.PollProgressInterval)
	}
}

func TestResolveAndReload_ModelCacheOptions(t *testing.T) {
	ctx := t.Context()

	defaults, err := Resolve(nil)
	if err != nil {
		t.Fatalf("Resolve(nil) failed: %v", err)
	}
	if defaults.ModelCacheMode != modelcache.ModeOff {
		t.Fatalf("default ModelCacheMode = %q, want %q", defaults.ModelCacheMode, modelcache.ModeOff)
	}
	if defaults.ServicePortal.ModelCacheBackendURL != "" {
		t.Fatalf("default ServicePortal.ModelCacheBackendURL = %q, want empty", defaults.ServicePortal.ModelCacheBackendURL)
	}

	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
		Data: map[string]string{
			ConfigMapKeyModelCacheMode:                    "record",
			ConfigMapKeyServicePortalModelCacheBackendURL: "http://model-cache.eval-runner.svc:8090",
		},
	}
	resolved, err := Resolve(cm)
	if err != nil {
		t.Fatalf("Resolve(record) failed: %v", err)
	}
	if resolved.ModelCacheMode != modelcache.ModeRecord {
		t.Errorf("ModelCacheMode = %q, want %q", resolved.ModelCacheMode, modelcache.ModeRecord)
	}
	if resolved.ServicePortal.ModelCacheBackendURL != "http://model-cache.eval-runner.svc:8090" {
		t.Errorf("ModelCacheBackendURL = %q, want http://model-cache.eval-runner.svc:8090", resolved.ServicePortal.ModelCacheBackendURL)
	}

	if _, err := Resolve(&corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
		Data:       map[string]string{ConfigMapKeyModelCacheMode: "bogus"},
	}); err == nil {
		t.Fatalf("expected error for invalid modelCacheMode")
	}

	sessionMessageReconciler := &SessionMessageReconciler{ModelCacheMode: modelcache.ModeOff}
	httpHandler := modelcache.NewHTTPHandler(modelcache.HTTPOptions{Mode: modelcache.ModeOff})
	reloader := NewConfigReloader(ConfigReloaderOptions{
		Logger:                   logr.Discard(),
		SessionMessageReconciler: sessionMessageReconciler,
		ModelCacheHTTPHandler:    httpHandler,
		InitialConfig:            &defaults,
	})

	if err := reloader.ReloadWait(ctx, &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
		Data:       map[string]string{ConfigMapKeyModelCacheMode: "replay"},
	}); err != nil {
		t.Fatalf("ReloadWait failed: %v", err)
	}
	if sessionMessageReconciler.modelCacheMode() != modelcache.ModeReplay {
		t.Errorf("SessionMessageReconciler mode = %q, want replay", sessionMessageReconciler.modelCacheMode())
	}
	if httpHandler.Mode() != modelcache.ModeReplay {
		t.Errorf("HTTPHandler mode = %q, want replay", httpHandler.Mode())
	}
}

func TestResolve_ImageRegistry(t *testing.T) {
	resolved, err := Resolve(&corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
		Data:       map[string]string{ConfigMapKeyImageRegistry: " us-central1-docker.pkg.dev/my-proj/eval-images/ "},
	}, options.WithoutEnv())
	if err != nil {
		t.Fatalf("Resolve failed: %v", err)
	}
	if resolved.ImageRegistry != "us-central1-docker.pkg.dev/my-proj/eval-images" {
		t.Errorf("ImageRegistry = %q, want trimmed value", resolved.ImageRegistry)
	}

	disabled, err := Resolve(&corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
		Data:       map[string]string{ConfigMapKeyImageRegistry: "none"},
	}, options.WithoutEnv())
	if err != nil {
		t.Fatalf("Resolve(none) failed: %v", err)
	}
	if disabled.ImageRegistry != "" {
		t.Errorf("ImageRegistry = %q, want empty for sentinel", disabled.ImageRegistry)
	}

	for _, bad := range []string{
		"https://registry.example.com",
		"registry.example.com/bad path",
		`registry.example.com/"quoted"`,
		`registry.example.com/back\slash`,
		"registry.example.com/ctrl\x00char",
	} {
		if _, err := Resolve(&corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
			Data:       map[string]string{ConfigMapKeyImageRegistry: bad},
		}, options.WithoutEnv()); err == nil {
			t.Errorf("expected error for invalid imageRegistry %q", bad)
		}
	}
}

func TestResolve_ImageRegistryPushSecret(t *testing.T) {
	resolved, err := Resolve(&corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
		Data:       map[string]string{ConfigMapKeyImageRegistryPushSecret: " registry-push-creds "},
	}, options.WithoutEnv())
	if err != nil {
		t.Fatalf("Resolve failed: %v", err)
	}
	if resolved.ImageRegistryPushSecret != "registry-push-creds" {
		t.Errorf("ImageRegistryPushSecret = %q, want %q", resolved.ImageRegistryPushSecret, "registry-push-creds")
	}

	disabled, err := Resolve(&corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
		Data:       map[string]string{ConfigMapKeyImageRegistryPushSecret: "none"},
	}, options.WithoutEnv())
	if err != nil {
		t.Fatalf("Resolve(none) failed: %v", err)
	}
	if disabled.ImageRegistryPushSecret != "" {
		t.Errorf("ImageRegistryPushSecret = %q, want empty for sentinel", disabled.ImageRegistryPushSecret)
	}

	for _, bad := range []string{"Invalid_Secret", "has space", "-leading-dash"} {
		if _, err := Resolve(&corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
			Data:       map[string]string{ConfigMapKeyImageRegistryPushSecret: bad},
		}, options.WithoutEnv()); err == nil {
			t.Errorf("expected error for invalid imageRegistryPushSecret %q", bad)
		}
	}
}
