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
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/affinity"
	"github.com/gke-labs/eval-runner/pkg/agent"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	"github.com/gke-labs/eval-runner/pkg/discovery"
	"github.com/gke-labs/eval-runner/pkg/forge/consumer"
	"github.com/gke-labs/eval-runner/pkg/github"
	"github.com/gke-labs/eval-runner/pkg/kindbootstrap"
	"github.com/gke-labs/eval-runner/pkg/pki"
	"github.com/gke-labs/eval-runner/pkg/readwrites"
	"github.com/gke-labs/eval-runner/pkg/sandboxclient"
	"github.com/gke-labs/eval-runner/pkg/stats"
	"github.com/gke-labs/eval-runner/pkg/version"
	"github.com/go-logr/logr"
	"golang.org/x/oauth2"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlcontroller "sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	sandboxv1beta1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
)

const (
	// DefaultMaxDiscoveryAttempts is the default maximum number of discovery attempts for clone retries.
	DefaultMaxDiscoveryAttempts = 5

	// DefaultEvalCloneMaxAttempts is the maximum number of attempts for transient git clone failures in eval sandboxes.
	DefaultEvalCloneMaxAttempts = 3

	// DefaultMaxUncountedRequeuesPerAttempt is the default maximum number of uncounted requeues
	// for an unchanged endpoint before counting one attempt against MaxDiscoveryAttempts.
	DefaultMaxUncountedRequeuesPerAttempt = 6

	// DefaultDiscoveryDeadline is the default overall deadline for discovery to complete.
	DefaultDiscoveryDeadline = 10 * time.Minute

	// DefaultDiscoveryStepTimeout is the maximum duration for a single discovery Execute call.
	DefaultDiscoveryStepTimeout = 60 * time.Second

	// DefaultExecutionDeadline is the default overall deadline for sample execution.
	DefaultExecutionDeadline = 30 * time.Minute

	// DefaultExecutionStepTimeout is the maximum duration for non-inspect execution Execute calls.
	DefaultExecutionStepTimeout = 2 * time.Minute

	// DefaultWatchdogInterval is the interval between watchdog checks for expired discovery deadlines.
	DefaultWatchdogInterval = 5 * time.Second

	// DefaultArtifactSinkTimeout is the default maximum duration for an artifact sink operation (uploads/loads of small JSON: 60s).
	DefaultArtifactSinkTimeout = 60 * time.Second

	// DefaultMaxParallelEvals is the default maximum number of concurrent eval sandboxes.
	DefaultMaxParallelEvals = 4

	// maxTaskAttempts is the maximum number of attempts allowed for an infrastructure failure before marking a task failed.
	// Three attempts (the initial run plus up to two retries) tolerates transient disruptions such as
	// pod evictions, node preemptions, or network partitions without consuming unbounded cluster resources.
	maxTaskAttempts = 3

	// DefaultEvalGracePeriod is the default grace period before treating absence of a running eval's sandbox as a failure.
	DefaultEvalGracePeriod = 30 * time.Second

	// DefaultPollProgressInterval is the default interval between task progress polling attempts (10s).
	DefaultPollProgressInterval = 10 * time.Second

	// DefaultMinProgressWriteInterval is the minimum duration between live progress status writes for a task (10s).
	DefaultMinProgressWriteInterval = 10 * time.Second

	// evalsListNotFoundOrNotExecutableMessage is the failure message reported when .evals/list is absent or not executable.
	evalsListNotFoundOrNotExecutableMessage = ".evals/list not found or not executable; see docs/concept/functionality.md §2.3"

	// logMsgRecreatingSandbox is the log message recorded when discovery sandbox is missing and recreated.
	logMsgRecreatingSandbox = "Discovery sandbox does not exist; recreating sandbox and restarting discovery"
)

var (
	// ErrHashDrift indicates the loaded manifest hash does not match status.discovery.manifestHash.
	ErrHashDrift = errors.New("manifest hash drift detected")

	// ErrTransient indicates a transient failure loading manifest (timeout, 5xx).
	ErrTransient = errors.New("transient error loading manifest")

	// ErrNeedsRediscovery indicates the manifest is missing from storage or non-durable sink lost it.
	ErrNeedsRediscovery = errors.New("manifest missing or non-durable sink; needs rediscovery")

	// logFileRegex matches valid Inspect JSON log filenames.
	logFileRegex = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]*\.json$`)
)

// DefaultDiscoveryRetryBackoff defines the default backoff intervals between clone retry attempts.
var DefaultDiscoveryRetryBackoff = []time.Duration{
	5 * time.Second,
	10 * time.Second,
	20 * time.Second,
	40 * time.Second,
}

// DefaultEvalCloneRetryBackoff defines the default exponential backoff intervals between transient eval clone retry attempts.
var DefaultEvalCloneRetryBackoff = []time.Duration{
	2 * time.Second,
	4 * time.Second,
}

func backoffForAttempt(backoffs []time.Duration, attempt int) time.Duration {
	if len(backoffs) == 0 {
		return 5 * time.Second
	}
	idx := attempt - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(backoffs) {
		idx = len(backoffs) - 1
	}
	return backoffs[idx]
}

func formatAttemptCount(n int) string {
	if n == 1 {
		return "1 attempt"
	}
	return fmt.Sprintf("%d attempts", n)
}

func isNotFoundError(err error) bool {
	return status.Code(err) == codes.NotFound
}

func isPermissionError(err error) bool {
	return status.Code(err) == codes.PermissionDenied
}

func isUnavailableOrDialTimeout(err error) bool {
	if err == nil {
		return false
	}
	return status.Code(err) == codes.Unavailable
}

func defaultSleep(ctx context.Context, d time.Duration) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(d):
		return nil
	}
}

// RunReconciler reconciles a Run object
type RunReconciler struct {
	client.Client
	APIReader client.Reader
	// RunClient optionally directs Run operations to a dedicated sessionserver.
	// When nil, Run operations fall back to Client (kube-apiserver).
	RunClient client.Client
	// RunAPIReader optionally provides uncached Run reads against a dedicated sessionserver.
	// When nil, uncached Run reads fall back to RunClient (when set) or APIReader / Client.
	RunAPIReader client.Reader
	// RunCache optionally provides an informer cache watching Runs on a dedicated sessionserver.
	// When nil, SetupWithManager watches Runs through the manager's default kube-apiserver cache.
	RunCache cache.Cache
	// SessionClient optionally directs Session and SessionMessage operations to a dedicated sessionserver.
	// When nil, Session and SessionMessage operations fall back to Client / APIReader (kube-apiserver).
	SessionClient client.Client
	Scheme        *runtime.Scheme
	ClientFactory sandboxclient.Factory

	// GitMirror optionally populates discovery, eval, evalSet, and prebuild sandboxes from the controller-managed PVC-backed git-mirror sandbox.
	GitMirror *GitMirror

	// RunEvents wakes RunReconciler when a Session transitions to a terminal phase without a Session informer cache.
	RunEvents *RequestSource
	// SessionEvents wakes SessionReconciler when a Run creates or observes a non-terminal Session.
	SessionEvents *RequestSource

	// SandboxClient can be set directly to override ClientFactory (e.g. for unit testing).
	SandboxClient    sandboxclient.Client
	SandboxNamespace string
	MaxMessageBytes  int

	// Config holds the cluster configuration for this reconciler.
	Config ClusterConfig

	// NewAgentModel constructs an agent.Model for a Run.
	NewAgentModel func(run *v1alpha1.Run) (agent.Model, error)

	// AgentModel is an optional fixed model client used directly instead of NewAgentModel (for testing).
	AgentModel agent.Model

	// DiscoveryStepTimeout is the maximum duration for a single discovery Execute call.
	// Defaults to DefaultDiscoveryStepTimeout (60s) if <= 0.
	DiscoveryStepTimeout time.Duration

	// ExecutionStepTimeout is the maximum duration for non-inspect execution Execute calls (e.g. git clone, checkout).
	// Defaults to DefaultExecutionStepTimeout (2m) if <= 0.
	ExecutionStepTimeout time.Duration

	// WatchdogInterval is the interval between watchdog checks for expired discovery deadlines.
	// Defaults to DefaultWatchdogInterval (5s) if <= 0.
	WatchdogInterval time.Duration

	// MinProgressWriteInterval overrides the minimum interval between progress status writes (default: 10s).
	MinProgressWriteInterval time.Duration

	// ControllerImage is the eval-runner controller image used for sandbox helper init containers such as dind-runc.
	ControllerImage string

	// SampleRunnerImage is the image used for sample execution and discovery sandboxes.
	SampleRunnerImage string

	// ArtifactSink stores raw Inspect logs and returns their storage path.
	ArtifactSink artifacts.Store

	// ArtifactSinkTimeout is the maximum duration for a single artifact sink operation (uploads/loads of small JSON: 60s).
	// Defaults to DefaultArtifactSinkTimeout (60s) if <= 0.
	ArtifactSinkTimeout time.Duration

	// Now returns the current time. In tests, this can be overridden.
	Now func() time.Time

	// MaxDiscoveryAttempts is the maximum number of attempts for the git clone step.
	// Defaults to DefaultMaxDiscoveryAttempts (5) if <= 0.
	MaxDiscoveryAttempts int

	// MaxUncountedRequeuesPerAttempt is the cap on uncounted requeues for an unchanged endpoint
	// before counting one attempt against MaxDiscoveryAttempts.
	// Defaults to DefaultMaxUncountedRequeuesPerAttempt (6) if <= 0.
	MaxUncountedRequeuesPerAttempt int

	// DiscoveryRetryBackoff defines the backoff schedule between clone retry attempts.
	// Defaults to DefaultDiscoveryRetryBackoff if empty.
	DiscoveryRetryBackoff []time.Duration

	// Sleep pauses execution between retries. In tests, this can be overridden to return immediately.
	Sleep func(ctx context.Context, d time.Duration) error

	// ControllerNamespace is the namespace where the controller runs (defaults to eval-runner).
	ControllerNamespace string

	// PKIManager coordinates controller CA and per-sandbox server cert Secrets.
	PKIManager *pki.Manager

	// ControllerVersion is the version or revision of the eval-runner controller.
	// If empty, falls back to version.String().
	ControllerVersion string

	// GitHubBaseURL is an optional base URL override for the GitHub API (used in tests).
	GitHubBaseURL string

	// GitHubClientFactory creates a github.Client from credentials. If nil, uses default HTTP client.
	GitHubClientFactory func(creds GitHubCredentials) github.Client

	// GitHubClient overrides GitHub client creation (useful for testing).
	GitHubClient github.Client

	// ServicePortalClient binds egress policies to sandbox pods via the Service Portal Controller.
	ServicePortalClient ServicePortalClient

	// ServicePortalBindTimeout overrides the per-reconcile timeout for a single ServicePortalClient.Bind or Get RPC.
	// Defaults to DefaultServicePortalBindTimeout (10s) if <= 0.
	ServicePortalBindTimeout time.Duration

	// ServicePortalTokenRefreshLeadTime overrides how far before a short-lived GCP/GKE OAuth2
	// secret's ExpiresAt timestamp the controller proactively re-mints and re-binds it.
	// Defaults to defaultServicePortalTokenRefreshLeadTime (15m) if <= 0.
	ServicePortalTokenRefreshLeadTime time.Duration

	// GCPProjectProvisioner provisions and deletes ephemeral per-task GCP projects.
	// If nil, defaults to RESTGCPProjectProvisioner using GCPTokenSource or controller ADC/WIF credentials.
	GCPProjectProvisioner GCPProjectProvisioner

	// GCPAccessTokenMinter mints short-lived project-scoped OAuth2 access tokens by impersonating
	// each project's eval-task service account. If nil, defaults to RESTGCPProjectProvisioner
	// using GCPTokenSource or controller ADC/WIF credentials.
	GCPAccessTokenMinter GCPAccessTokenMinter

	// GCPProjectResolver resolves the immutable numeric GCP project ID for a leased gcp-project.
	// If nil, defaults to RESTGCPProjectProvisioner using GCPTokenSource or controller ADC/WIF credentials.
	GCPProjectResolver GCPProjectResolver

	// GKEClusterResolver resolves the HTTPS DNS control plane endpoint for pooled GKE clusters.
	// If nil, defaults to RESTGKEClusterResolver using GCPTokenSource or controller ADC/WIF credentials.
	GKEClusterResolver GKEClusterResolver

	// GCPTokenSource supplies OAuth2 tokens for GCP project provisioning and service account impersonation.
	// If nil, defaults to NewGCPTokenSource using Config.GCPWorkloadIdentityProvider or ADC.
	GCPTokenSource oauth2.TokenSource

	// InstanceID uniquely identifies this controller process/instance.
	InstanceID string

	// MaxEvalSetSetupFailures is the maximum number of consecutive warm sandbox boot/setup
	// failures allowed per taskSet before failing remaining pending tasks in that set.
	// Defaults to DefaultMaxEvalSetSetupFailures (3) if <= 0.
	MaxEvalSetSetupFailures int

	// ReadWrites guards against reconciling stale cached Run objects after writes.
	// If nil, a default tracker using r.now is lazily initialized.
	ReadWrites *readwrites.Tracker

	readWritesMutex sync.Mutex

	readyRepoRegistriesMu sync.Mutex
	readyRepoRegistries   map[repoRegistryCacheKey]struct{}

	gcpTokenSourceMu     sync.Mutex
	cachedGCPTokenSource oauth2.TokenSource
	cachedGCPWIFProvider string

	// PooledResourceAcquireGracePeriod overrides the grace period before an unpersisted
	// in-flight PooledResource lease (Pending task or unpersisted warm sandbox) can be reclaimed.
	PooledResourceAcquireGracePeriod time.Duration

	pooledResourceSyncMu           sync.Mutex
	pooledResourcesSynced          bool
	pooledResourcesSyncedSignature string

	noCredsLoggedMu sync.Mutex
	noCredsLogged   bool

	cachedAppMu   sync.Mutex
	cachedAppKey  string
	cachedAppAuth *github.AppTokenProvider

	pkiMu sync.Mutex

	manifestCacheLock sync.RWMutex
	manifestCache     map[string]*v1alpha1.Manifest

	sessionNudgeLock sync.Mutex
	sessionNudges    map[types.NamespacedName]sessionNudgeRecord

	suiteHistoryCacheLock sync.RWMutex
	suiteHistoryCache     map[string]cachedSuiteHistory

	discoveryTrackerMu sync.Mutex
	discoveryTrackers  map[types.NamespacedName]*discoveryAttemptTracker

	branchReportMu    sync.Mutex
	branchReportLocks map[string]*sync.Mutex

	// VerifyStagingDir overrides the temporary directory used to stage verify-only repository
	// archives during agent Sessions. Defaults to <os.TempDir()>/eval-runner-verify.
	VerifyStagingDir string

	mu     sync.RWMutex
	tokens map[string]string // key: namespace/sandboxName -> bearer token

	evalSlotsMu       sync.Mutex
	reservedEvalSlots int
	reservedKindSlots int

	cfgMu sync.RWMutex
}

// NewProcessInstanceID generates a unique identifier for the current controller process instance.
func NewProcessInstanceID() string {
	randomBytes := make([]byte, 8)
	if _, err := rand.Read(randomBytes); err != nil {
		return fmt.Sprintf("instance-%d", time.Now().UnixNano())
	}
	podName := os.Getenv("POD_NAME")
	if podName != "" {
		return fmt.Sprintf("%s-%s", podName, hex.EncodeToString(randomBytes))
	}
	return hex.EncodeToString(randomBytes)
}

func (r *RunReconciler) controllerVersion() string {
	if r.ControllerVersion != "" {
		return r.ControllerVersion
	}
	return version.String()
}

func (r *RunReconciler) controllerNamespace() string {
	if r.ControllerNamespace != "" {
		return r.ControllerNamespace
	}
	return discovery.DefaultControllerNamespace
}

func (r *RunReconciler) sandboxdImage() string {
	r.cfgMu.RLock()
	defer r.cfgMu.RUnlock()
	if r.Config.SandboxdImage != "" {
		return r.Config.SandboxdImage
	}
	return discovery.SandboxdImage
}

func (r *RunReconciler) dindStorageConfig() (string, string) {
	r.cfgMu.RLock()
	defer r.cfgMu.RUnlock()
	return r.Config.DindStorageClass, r.Config.DindStorageSize
}

func (r *RunReconciler) sandboxRuntimeClassNames() (standard, dind string) {
	r.cfgMu.RLock()
	defer r.cfgMu.RUnlock()
	return r.Config.SandboxRuntimeClassName, r.Config.DindSandboxRuntimeClassName
}

func (r *RunReconciler) pki() *pki.Manager {
	r.pkiMu.Lock()
	defer r.pkiMu.Unlock()
	if r.PKIManager == nil {
		r.PKIManager = pki.NewManager(r.Client, r.controllerNamespace(), r.sandboxNamespace())
	}
	return r.PKIManager
}

func (r *RunReconciler) readWriteTracker() *readwrites.Tracker {
	r.readWritesMutex.Lock()
	defer r.readWritesMutex.Unlock()
	if r.ReadWrites == nil {
		r.ReadWrites = readwrites.NewTracker(readwrites.Options{
			Now: r.now,
		})
	}
	return r.ReadWrites
}

func (r *RunReconciler) getAuthToken(key string) (string, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.tokens == nil {
		return "", false
	}
	t, ok := r.tokens[key]
	return t, ok
}

func (r *RunReconciler) setAuthToken(key, token string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.tokens == nil {
		r.tokens = make(map[string]string)
	}
	r.tokens[key] = token
}

func (r *RunReconciler) deleteAuthToken(key string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.tokens != nil {
		delete(r.tokens, key)
	}
}

func generateAuthToken() (string, error) {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("failed to generate auth token: %w", err)
	}
	return hex.EncodeToString(b), nil
}

func (r *RunReconciler) ensureAuthToken(ctx context.Context, run *v1alpha1.Run, sandboxKey types.NamespacedName) (string, error) {
	if token, ok := r.getAuthToken(sandboxKey.String()); ok && token != "" {
		return token, nil
	}

	secretNamespace := run.Namespace
	if secretNamespace == "" {
		secretNamespace = discovery.DefaultControllerNamespace
	}
	secretName := discovery.AuthSecretNameForRun(run.Name)
	secretKey := types.NamespacedName{Namespace: secretNamespace, Name: secretName}

	var setOwner func(*corev1.Secret) error
	if r.Scheme != nil && r.RunClient == nil {
		setOwner = func(secret *corev1.Secret) error {
			if err := controllerutil.SetControllerReference(run, secret, r.Scheme); err != nil {
				return fmt.Errorf("failed to set controller reference on auth secret: %w", err)
			}
			return nil
		}
	}

	token, err := ensureAuthTokenSecret(ctx, r.Client, r.APIReader, secretKey, setOwner)
	if err != nil {
		return "", err
	}
	r.setAuthToken(sandboxKey.String(), token)
	return token, nil
}

func ensureAuthTokenSecret(ctx context.Context, kubeClient client.Client, apiReader client.Reader, secretKey types.NamespacedName, setOwner func(*corev1.Secret) error) (string, error) {
	reader := client.Reader(kubeClient)
	if apiReader != nil {
		reader = apiReader
	}

	var secret corev1.Secret
	if err := reader.Get(ctx, secretKey, &secret); err == nil {
		if tokenBytes, ok := secret.Data["token"]; ok && len(tokenBytes) > 0 {
			return string(tokenBytes), nil
		}
	} else if !apierrors.IsNotFound(err) {
		return "", fmt.Errorf("failed to get auth secret: %w", err)
	}

	token, err := generateAuthToken()
	if err != nil {
		return "", err
	}

	secret = corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      secretKey.Name,
			Namespace: secretKey.Namespace,
		},
		Type: corev1.SecretTypeOpaque,
		Data: map[string][]byte{
			"token": []byte(token),
		},
	}
	if setOwner != nil {
		if err := setOwner(&secret); err != nil {
			return "", err
		}
	}

	if err := kubeClient.Create(ctx, &secret); err != nil {
		if !apierrors.IsAlreadyExists(err) {
			return "", fmt.Errorf("failed to create auth secret: %w", err)
		}
		if getErr := reader.Get(ctx, secretKey, &secret); getErr != nil {
			return "", fmt.Errorf("failed to get existing auth secret: %w", getErr)
		}
		tokenBytes, ok := secret.Data["token"]
		if !ok || len(tokenBytes) == 0 {
			return "", fmt.Errorf("existing auth secret %s lacks a token", secretKey)
		}
		token = string(tokenBytes)
	}

	return token, nil
}

func (r *RunReconciler) cleanupAuthToken(ctx context.Context, runNamespace, runName string, sandboxKey types.NamespacedName) {
	r.deleteAuthToken(sandboxKey.String())
	if err := r.pki().DeleteServerCertSecret(ctx, sandboxKey.Name); err != nil {
		logger := log.FromContext(ctx)
		logger.V(1).Info("Failed to delete server cert secret", "sandbox", sandboxKey.Name, "error", err)
	}
	if runNamespace == "" {
		runNamespace = discovery.DefaultControllerNamespace
	}
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      discovery.AuthSecretNameForRun(runName),
			Namespace: runNamespace,
		},
	}
	if err := r.Delete(ctx, secret); err != nil && !apierrors.IsNotFound(err) {
		logger := log.FromContext(ctx)
		logger.V(1).Info("Failed to delete auth secret", "secret", secret.Name, "error", err)
	}
}

func (r *RunReconciler) ensureTaskAuthToken(ctx context.Context, run *v1alpha1.Run, taskID string, sandboxKey types.NamespacedName) (string, error) {
	if token, ok := r.getAuthToken(sandboxKey.String()); ok && token != "" {
		return token, nil
	}

	secretNamespace := run.Namespace
	if secretNamespace == "" {
		secretNamespace = discovery.DefaultControllerNamespace
	}
	secretName := discovery.EvalAuthSecretNameForRun(run.Name, taskID)
	secretKey := types.NamespacedName{Namespace: secretNamespace, Name: secretName}

	reader := client.Reader(r.Client)
	if r.APIReader != nil {
		reader = r.APIReader
	}

	var secret corev1.Secret
	if err := reader.Get(ctx, secretKey, &secret); err == nil {
		if tokenBytes, ok := secret.Data["token"]; ok && len(tokenBytes) > 0 {
			token := string(tokenBytes)
			r.setAuthToken(sandboxKey.String(), token)
			return token, nil
		}
	} else if !apierrors.IsNotFound(err) {
		return "", fmt.Errorf("failed to get task auth secret: %w", err)
	}

	token, err := generateAuthToken()
	if err != nil {
		return "", err
	}

	secret = corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      secretName,
			Namespace: secretNamespace,
		},
		Type: corev1.SecretTypeOpaque,
		Data: map[string][]byte{
			"token": []byte(token),
		},
	}
	if r.Scheme != nil && r.RunClient == nil {
		if err := controllerutil.SetControllerReference(run, &secret, r.Scheme); err != nil {
			return "", fmt.Errorf("failed to set controller reference on task auth secret: %w", err)
		}
	}

	if err := r.Create(ctx, &secret); err != nil {
		if !apierrors.IsAlreadyExists(err) {
			return "", fmt.Errorf("failed to create task auth secret: %w", err)
		}
		if getErr := reader.Get(ctx, secretKey, &secret); getErr != nil {
			return "", fmt.Errorf("failed to get existing task auth secret: %w", getErr)
		}
		tokenBytes, ok := secret.Data["token"]
		if !ok || len(tokenBytes) == 0 {
			return "", fmt.Errorf("existing task auth secret %s lacks a token", secretKey)
		}
		token = string(tokenBytes)
	}

	r.setAuthToken(sandboxKey.String(), token)
	return token, nil
}

func (r *RunReconciler) cleanupTaskAuthToken(ctx context.Context, runNamespace, runName, taskID string, sandboxKey types.NamespacedName) {
	r.deleteAuthToken(sandboxKey.String())
	if err := r.pki().DeleteServerCertSecret(ctx, sandboxKey.Name); err != nil {
		logger := log.FromContext(ctx)
		logger.V(1).Info("Failed to delete task server cert secret", "sandbox", sandboxKey.Name, "error", err)
	}
	if runNamespace == "" {
		runNamespace = discovery.DefaultControllerNamespace
	}
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      discovery.EvalAuthSecretNameForRun(runName, taskID),
			Namespace: runNamespace,
		},
	}
	if err := r.Delete(ctx, secret); err != nil && !apierrors.IsNotFound(err) {
		logger := log.FromContext(ctx)
		logger.V(1).Info("Failed to delete task auth secret", "secret", secret.Name, "error", err)
	}
}

func (r *RunReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

func (r *RunReconciler) discoveryDeadline() time.Duration {
	r.cfgMu.RLock()
	defer r.cfgMu.RUnlock()
	if r.Config.DiscoveryDeadline > 0 {
		return r.Config.DiscoveryDeadline
	}
	return DefaultDiscoveryDeadline
}

func (r *RunReconciler) discoveryStepTimeout() time.Duration {
	r.cfgMu.RLock()
	defer r.cfgMu.RUnlock()
	if r.DiscoveryStepTimeout > 0 {
		return r.DiscoveryStepTimeout
	}
	return DefaultDiscoveryStepTimeout
}

func (r *RunReconciler) executionDeadline() time.Duration {
	r.cfgMu.RLock()
	defer r.cfgMu.RUnlock()
	if r.Config.ExecutionDeadline > 0 {
		return r.Config.ExecutionDeadline
	}
	return DefaultExecutionDeadline
}

func (r *RunReconciler) executionStepTimeout() time.Duration {
	r.cfgMu.RLock()
	defer r.cfgMu.RUnlock()
	if r.ExecutionStepTimeout > 0 {
		return r.ExecutionStepTimeout
	}
	return DefaultExecutionStepTimeout
}

func (r *RunReconciler) effectiveTaskCommandTimeoutSeconds(task v1alpha1.ManifestEval, executionDeadline *metav1.Time) int {
	stepTimeout := r.executionStepTimeout()
	if task.TimeoutSeconds != nil {
		stepTimeout = time.Duration(*task.TimeoutSeconds) * time.Second
	}
	if executionDeadline != nil {
		remaining := executionDeadline.Sub(r.now())
		if remaining < stepTimeout {
			if remaining <= 0 {
				return 0
			}
			return int(remaining.Round(time.Second).Seconds())
		}
	}
	return int(stepTimeout.Round(time.Second).Seconds())
}

func (r *RunReconciler) watchdogInterval() time.Duration {
	r.cfgMu.RLock()
	defer r.cfgMu.RUnlock()
	if r.WatchdogInterval > 0 {
		return r.WatchdogInterval
	}
	return DefaultWatchdogInterval
}

func (r *RunReconciler) artifactSinkTimeout() time.Duration {
	r.cfgMu.RLock()
	defer r.cfgMu.RUnlock()
	if r.ArtifactSinkTimeout > 0 {
		return r.ArtifactSinkTimeout
	}
	return DefaultArtifactSinkTimeout
}

func (r *RunReconciler) stepContext(parent context.Context, deadline *metav1.Time, maxStepTimeout time.Duration) (context.Context, context.CancelFunc) {
	if deadline != nil {
		remaining := deadline.Sub(r.now())
		if remaining <= 0 {
			return context.WithDeadline(parent, r.now().Add(-1*time.Millisecond))
		}
		if maxStepTimeout > 0 && maxStepTimeout < remaining {
			return context.WithTimeout(parent, maxStepTimeout)
		}
		return context.WithTimeout(parent, remaining)
	}
	if maxStepTimeout > 0 {
		return context.WithTimeout(parent, maxStepTimeout)
	}
	return context.WithCancel(parent)
}

func isStepTimeout(stepCtx context.Context, err error) bool {
	if stepCtx != nil && errors.Is(stepCtx.Err(), context.DeadlineExceeded) {
		return true
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	if status.Code(err) == codes.DeadlineExceeded {
		return true
	}
	return false
}

func executeSandboxWithTimeout(ctx context.Context, client sandboxclient.Client, cfg sandboxclient.ProcessConfig) (*sandboxclient.ExecuteResult, error) {
	type result struct {
		res *sandboxclient.ExecuteResult
		err error
	}
	ch := make(chan result, 1)
	go func() {
		res, err := client.Execute(ctx, cfg)
		ch <- result{res: res, err: err}
	}()

	select {
	case r := <-ch:
		return r.res, r.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func checkoutRepositoryProcessConfig(commit string, shallowFetched bool) sandboxclient.ProcessConfig {
	if shallowFetched {
		return sandboxclient.ProcessConfig{
			Command: []string{"git", "-C", "repo", "checkout", "--detach", "FETCH_HEAD"},
		}
	}
	return sandboxclient.ProcessConfig{
		Command: []string{"git", "checkout", commit},
		Cwd:     "repo",
	}
}

type repositoryFetchResult struct {
	shallowFetched bool
	executeResult  *sandboxclient.ExecuteResult
	timedOut       bool
}

func (r *RunReconciler) executeSandboxStep(
	ctx context.Context,
	sandboxClient sandboxclient.Client,
	deadline *metav1.Time,
	stepTimeout time.Duration,
	processConfig sandboxclient.ProcessConfig,
) (*sandboxclient.ExecuteResult, bool, error) {
	stepContext, stepCancel := r.stepContext(ctx, deadline, stepTimeout)
	stepResult, stepErr := executeSandboxWithTimeout(stepContext, sandboxClient, processConfig)
	stepCancel()
	return stepResult, isStepTimeout(stepContext, stepErr), stepErr
}

func (r *RunReconciler) cleanRepositoryDirectory(
	ctx context.Context,
	sandboxClient sandboxclient.Client,
	deadline *metav1.Time,
	stepTimeout time.Duration,
) (bool, error) {
	_, timedOut, cleanErr := r.executeSandboxStep(ctx, sandboxClient, deadline, stepTimeout, sandboxclient.ProcessConfig{
		Command: []string{"rm", "-rf", "repo"},
	})
	if cleanErr != nil {
		log.FromContext(ctx).V(1).Info("Failed to clean repo directory before git operation", "error", cleanErr)
		if timedOut || isUnavailableOrDialTimeout(cleanErr) || status.Code(cleanErr) == codes.Unauthenticated {
			return timedOut, cleanErr
		}
	}
	return false, nil
}

// fetchOrCloneRepository populates the "repo" directory inside the sandbox.
// When commit is non-empty, it prefers a shallow single-commit fetch
// (git init repo + git -C repo fetch --depth 1 -- <url> <commit>). If the git
// server rejects fetching by commit SHA (non-zero git exit), it cleans up
// "repo" and falls back to a full git clone -- <url> repo.
func (r *RunReconciler) fetchOrCloneRepository(
	ctx context.Context,
	sandboxClient sandboxclient.Client,
	deadline *metav1.Time,
	stepTimeout time.Duration,
	repositoryURL string,
	commit string,
) (repositoryFetchResult, error) {
	logger := log.FromContext(ctx)

	if commit != "" {
		if timedOut, cleanErr := r.cleanRepositoryDirectory(ctx, sandboxClient, deadline, stepTimeout); cleanErr != nil {
			return repositoryFetchResult{timedOut: timedOut}, cleanErr
		}

		gitInitResult, gitInitTimedOut, gitInitErr := r.executeSandboxStep(ctx, sandboxClient, deadline, stepTimeout, sandboxclient.ProcessConfig{
			Command: []string{"git", "init", "repo"},
		})
		if gitInitErr != nil {
			return repositoryFetchResult{executeResult: gitInitResult, timedOut: gitInitTimedOut}, gitInitErr
		}

		if gitInitResult != nil && gitInitResult.ExitCode == 0 {
			fetchResult, fetchTimedOut, fetchErr := r.executeSandboxStep(ctx, sandboxClient, deadline, stepTimeout, sandboxclient.ProcessConfig{
				Command: []string{"git", "-C", "repo", "fetch", "--depth", "1", "--", repositoryURL, commit},
			})
			if fetchErr != nil {
				return repositoryFetchResult{executeResult: fetchResult, timedOut: fetchTimedOut}, fetchErr
			}
			if fetchResult != nil && fetchResult.ExitCode == 0 {
				return repositoryFetchResult{shallowFetched: true, executeResult: fetchResult}, nil
			}
			if fetchResult != nil && (discovery.IsTransientGitCloneError(fetchResult.Stderr) || discovery.IsPermanentGitCloneError(fetchResult.Stderr)) {
				return repositoryFetchResult{executeResult: fetchResult}, nil
			}
			if deadline != nil && !r.now().Before(deadline.Time) {
				return repositoryFetchResult{executeResult: fetchResult}, nil
			}
			var fetchExitCode int32
			if fetchResult != nil {
				fetchExitCode = fetchResult.ExitCode
			}
			logger.Info("Shallow git fetch failed; falling back to full git clone", "exitCode", fetchExitCode)
		} else {
			if deadline != nil && !r.now().Before(deadline.Time) {
				return repositoryFetchResult{executeResult: gitInitResult}, nil
			}
			logger.Info("git init failed before shallow fetch; falling back to full git clone")
		}
	}

	if timedOut, cleanErr := r.cleanRepositoryDirectory(ctx, sandboxClient, deadline, stepTimeout); cleanErr != nil {
		return repositoryFetchResult{timedOut: timedOut}, cleanErr
	}

	cloneResult, cloneTimedOut, cloneErr := r.executeSandboxStep(ctx, sandboxClient, deadline, stepTimeout, sandboxclient.ProcessConfig{
		Command: []string{"git", "clone", "--", repositoryURL, "repo"},
	})
	return repositoryFetchResult{executeResult: cloneResult, timedOut: cloneTimedOut}, cloneErr
}

// fetchOrCloneRepositoryWithRetry retries transient git clone/fetch failures (such as DNS,
// network, or 5xx/429 errors) up to DefaultEvalCloneMaxAttempts with short exponential backoff,
// while failing immediately on permanent errors, timeouts, or RPC errors.
func (r *RunReconciler) fetchOrCloneRepositoryWithRetry(
	ctx context.Context,
	sandboxClient sandboxclient.Client,
	deadline *metav1.Time,
	stepTimeout time.Duration,
	repositoryURL string,
	commit string,
) (repositoryFetchResult, error) {
	logger := log.FromContext(ctx)
	sleepFunction := r.Sleep
	if sleepFunction == nil {
		sleepFunction = defaultSleep
	}

	var fetchResult repositoryFetchResult
	var cloneErr error
	for attempt := 1; attempt <= DefaultEvalCloneMaxAttempts; attempt++ {
		fetchResult, cloneErr = r.fetchOrCloneRepository(ctx, sandboxClient, deadline, stepTimeout, repositoryURL, commit)
		if cloneErr != nil || fetchResult.timedOut {
			return fetchResult, cloneErr
		}
		if fetchResult.executeResult != nil && fetchResult.executeResult.ExitCode == 0 {
			return fetchResult, nil
		}
		if fetchResult.executeResult == nil || !discovery.IsTransientGitCloneError(fetchResult.executeResult.Stderr) {
			return fetchResult, nil
		}
		if attempt >= DefaultEvalCloneMaxAttempts {
			return fetchResult, nil
		}
		if deadline != nil && !r.now().Before(deadline.Time) {
			return fetchResult, nil
		}

		backoffDuration := backoffForAttempt(DefaultEvalCloneRetryBackoff, attempt)
		if deadline != nil {
			remaining := deadline.Sub(r.now())
			if remaining <= 0 {
				return fetchResult, nil
			}
			if remaining < backoffDuration {
				backoffDuration = remaining
			}
		}

		logger.Info("Eval git clone failed with transient error; retrying with backoff",
			"attempt", attempt,
			"maxAttempts", DefaultEvalCloneMaxAttempts,
			"backoff", backoffDuration,
		)

		sleepContext, sleepCancel := r.stepContext(ctx, deadline, backoffDuration)
		sleepErr := sleepFunction(sleepContext, backoffDuration)
		sleepCancel()
		if sleepErr != nil {
			return fetchResult, nil
		}
	}
	return fetchResult, cloneErr
}

func readFileWithTimeout(ctx context.Context, client sandboxclient.Client, path string) ([]byte, error) {
	type result struct {
		data []byte
		err  error
	}
	ch := make(chan result, 1)
	go func() {
		data, err := sandboxclient.ReadFile(ctx, client, path)
		ch <- result{data: data, err: err}
	}()

	select {
	case r := <-ch:
		return r.data, r.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (r *RunReconciler) evalGracePeriod() time.Duration {
	r.cfgMu.RLock()
	defer r.cfgMu.RUnlock()
	if r.Config.EvalGracePeriod > 0 {
		return r.Config.EvalGracePeriod
	}
	return DefaultEvalGracePeriod
}

func (r *RunReconciler) maxParallelEvals() int {
	r.cfgMu.RLock()
	defer r.cfgMu.RUnlock()
	if r.Config.MaxParallelEvals > 0 {
		return r.Config.MaxParallelEvals
	}
	return DefaultMaxParallelEvals
}

func (r *RunReconciler) globalMaxParallelEvals() int {
	r.cfgMu.RLock()
	defer r.cfgMu.RUnlock()
	if r.Config.GlobalMaxParallelEvals > 0 {
		return r.Config.GlobalMaxParallelEvals
	}
	return 0
}

func (r *RunReconciler) maxParallelKindSandboxes() int {
	r.cfgMu.RLock()
	defer r.cfgMu.RUnlock()
	if r.Config.MaxParallelKindSandboxes > 0 {
		return r.Config.MaxParallelKindSandboxes
	}
	return 0
}

func (r *RunReconciler) pollProgressInterval() time.Duration {
	r.cfgMu.RLock()
	defer r.cfgMu.RUnlock()
	if r.Config.PollProgressInterval > 0 {
		return r.Config.PollProgressInterval
	}
	return DefaultPollProgressInterval
}

func (r *RunReconciler) minProgressWriteInterval() time.Duration {
	if r.MinProgressWriteInterval > 0 {
		return r.MinProgressWriteInterval
	}
	return r.pollProgressInterval()
}

func (r *RunReconciler) lookupModelPrice(model string) (ModelPrice, v1alpha1.CostSource, bool) {
	r.cfgMu.RLock()
	defer r.cfgMu.RUnlock()
	return r.Config.Model.LookupPrice(model)
}

// UpdateConfig updates the configuration on RunReconciler in a thread-safe manner.
func (r *RunReconciler) UpdateConfig(cfg ClusterConfig) {
	r.cfgMu.Lock()
	registryConfigChanged := r.Config.ServicePortal.RegistryServicePortalEnabled != cfg.ServicePortal.RegistryServicePortalEnabled ||
		r.Config.ServicePortal.EffectiveServicePortalsNamespace() != cfg.ServicePortal.EffectiveServicePortalsNamespace()
	poolConfigChanged := !slices.Equal(r.Config.GCPProjectPool, cfg.GCPProjectPool) ||
		!slices.Equal(r.Config.GKEClusterPool, cfg.GKEClusterPool)
	r.Config = cfg
	r.cfgMu.Unlock()
	if registryConfigChanged {
		r.resetReadyRepoRegistries()
	}
	if poolConfigChanged {
		r.resetPooledResourcesSynced()
	}
}

func (r *RunReconciler) sampleRunnerImage() string {
	if r.SampleRunnerImage != "" {
		return r.SampleRunnerImage
	}
	return discovery.DefaultSampleRunnerImage
}

func (r *RunReconciler) artifactSink() artifacts.Store {
	return r.ArtifactSink
}

func (r *RunReconciler) artifactPrefix(commit string) string {
	if r.ArtifactSink == nil {
		return ""
	}
	return r.ArtifactSink.ArtifactPrefix(commit)
}

func (r *RunReconciler) getCachedManifest(key string) *v1alpha1.Manifest {
	r.manifestCacheLock.RLock()
	defer r.manifestCacheLock.RUnlock()
	if r.manifestCache == nil {
		return nil
	}
	return r.manifestCache[key]
}

func (r *RunReconciler) setCachedManifest(key string, m *v1alpha1.Manifest) {
	r.manifestCacheLock.Lock()
	defer r.manifestCacheLock.Unlock()
	if r.manifestCache == nil {
		r.manifestCache = make(map[string]*v1alpha1.Manifest)
	}
	r.manifestCache[key] = m
}

const defaultSessionRecoveryNudgeInterval = 30 * time.Second

type sessionNudgeRecord struct {
	runKey   string
	nudgedAt time.Time
}

func (r *RunReconciler) nudgeSessionNow(runNamespace, runName, sessionNamespace, sessionName string) {
	sessionKey := types.NamespacedName{Namespace: sessionNamespace, Name: sessionName}
	runKey := runNamespace + "/" + runName
	now := r.now()
	r.sessionNudgeLock.Lock()
	if r.sessionNudges == nil {
		r.sessionNudges = make(map[types.NamespacedName]sessionNudgeRecord)
	}
	r.sessionNudges[sessionKey] = sessionNudgeRecord{runKey: runKey, nudgedAt: now}
	r.sessionNudgeLock.Unlock()
	r.SessionEvents.Enqueue(sessionKey)
}

func (r *RunReconciler) nudgeSessionIfDue(runNamespace, runName, sessionNamespace, sessionName string) {
	sessionKey := types.NamespacedName{Namespace: sessionNamespace, Name: sessionName}
	runKey := runNamespace + "/" + runName
	now := r.now()
	r.sessionNudgeLock.Lock()
	if r.sessionNudges == nil {
		r.sessionNudges = make(map[types.NamespacedName]sessionNudgeRecord)
	}
	if record, exists := r.sessionNudges[sessionKey]; exists && now.Sub(record.nudgedAt) < defaultSessionRecoveryNudgeInterval {
		r.sessionNudgeLock.Unlock()
		return
	}
	r.sessionNudges[sessionKey] = sessionNudgeRecord{runKey: runKey, nudgedAt: now}
	r.sessionNudgeLock.Unlock()
	r.SessionEvents.Enqueue(sessionKey)
}

func (r *RunReconciler) forgetSessionNudge(sessionKey types.NamespacedName) {
	r.sessionNudgeLock.Lock()
	delete(r.sessionNudges, sessionKey)
	r.sessionNudgeLock.Unlock()
}

func (r *RunReconciler) forgetSessionNudgesForRun(runKey string) {
	r.sessionNudgeLock.Lock()
	for sessionKey, record := range r.sessionNudges {
		if record.runKey == runKey {
			delete(r.sessionNudges, sessionKey)
		}
	}
	r.sessionNudgeLock.Unlock()
}

func (r *RunReconciler) evictCachedManifest(key string) {
	r.manifestCacheLock.Lock()
	if r.manifestCache != nil {
		delete(r.manifestCache, key)
	}
	r.manifestCacheLock.Unlock()
	r.cleanupRunVerifyStaging(key)
	r.evictCachedSuiteHistory(key)
	r.forgetSessionNudgesForRun(key)
}

// SetCachedManifest pre-seeds the in-memory manifest cache for a Run (e.g. in tests).
func (r *RunReconciler) SetCachedManifest(namespace, name string, m *v1alpha1.Manifest) {
	r.setCachedManifest(namespace+"/"+name, m)
}

func isTransientError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var netErr net.Error
	if errors.As(err, &netErr) && (netErr.Timeout() || netErr.Temporary()) {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "timeout") ||
		strings.Contains(msg, "connection reset") ||
		strings.Contains(msg, "eof") ||
		strings.Contains(msg, "500") ||
		strings.Contains(msg, "502") ||
		strings.Contains(msg, "503") ||
		strings.Contains(msg, "504") ||
		strings.Contains(msg, "internal server error") ||
		strings.Contains(msg, "bad gateway") ||
		strings.Contains(msg, "service unavailable") ||
		strings.Contains(msg, "gateway timeout")
}

// getOrLoadManifest retrieves the Run's manifest from the per-Run in-memory cache,
// or loads it from the artifact sink by URI, verifying prefix confinement and hash.
func (r *RunReconciler) getOrLoadManifest(ctx context.Context, run *v1alpha1.Run) (*v1alpha1.Manifest, error) {
	key := run.Namespace + "/" + run.Name
	if cached := r.getCachedManifest(key); cached != nil {
		return cached, nil
	}

	if run.Status.Discovery == nil || run.Status.Discovery.ManifestPath == "" {
		return nil, fmt.Errorf("discovery status or manifest path missing: %w", ErrNeedsRediscovery)
	}

	manifestPath := run.Status.Discovery.ManifestPath
	sink := r.artifactSink()
	if sink == nil {
		return nil, fmt.Errorf("artifact sink not configured: %w", artifacts.ErrNoSinkConfigured)
	}
	prefix := sink.ArtifactPrefix(run.Spec.Repo.Commit)
	if prefix != "" && !strings.HasPrefix(manifestPath, prefix) {
		if !sink.IsDurable() {
			return nil, fmt.Errorf("non-durable sink prefix changed (%q not under %q): %w", manifestPath, prefix, ErrNeedsRediscovery)
		}
		return nil, fmt.Errorf("security violation: manifest path %q is not confined to commit prefix %q", manifestPath, prefix)
	}

	var deadline *metav1.Time
	if run.Status.ExecutionDeadline != nil {
		deadline = run.Status.ExecutionDeadline
	} else if run.Status.DiscoveryDeadline != nil {
		deadline = run.Status.DiscoveryDeadline
	}
	loadCtx, loadCancel := r.stepContext(ctx, deadline, r.artifactSinkTimeout())
	data, err := artifacts.LoadWithTimeout(loadCtx, sink, manifestPath)
	loadCancel()
	if err != nil {
		if !sink.IsDurable() {
			return nil, fmt.Errorf("non-durable sink lost manifest (%v): %w", err, ErrNeedsRediscovery)
		}
		if artifacts.IsNotFound(err) {
			return nil, fmt.Errorf("manifest not found at %s: %v: %w", manifestPath, err, ErrNeedsRediscovery)
		}
		if isStepTimeout(loadCtx, err) {
			return nil, fmt.Errorf("load manifest from %s timed out: %v: %w", manifestPath, err, ErrTransient)
		}
		if isTransientError(err) {
			return nil, fmt.Errorf("%v: %w", err, ErrTransient)
		}
		// Treat unclassified storage read failures on durable sink as transient to avoid deleting task sandboxes prematurely
		return nil, fmt.Errorf("%v: %w", err, ErrTransient)
	}

	h := sha256.Sum256(data)
	actualHash := "sha256:" + hex.EncodeToString(h[:])
	if run.Status.Discovery.ManifestHash != "" && actualHash != run.Status.Discovery.ManifestHash {
		return nil, fmt.Errorf("expected %s, got %s: %w", run.Status.Discovery.ManifestHash, actualHash, ErrHashDrift)
	}

	if int64(len(data)) > discovery.MaxManifestBytes {
		return nil, fmt.Errorf("manifest size %d exceeds 1 MiB limit", len(data))
	}

	manifest, parseErr := discovery.ParseManifest(data)
	if parseErr != nil {
		return nil, fmt.Errorf("invalid manifest JSON: %w", parseErr)
	}
	if valErr := discovery.ValidateManifest(manifest); valErr != nil {
		return nil, fmt.Errorf("manifest validation failed: %w", valErr)
	}

	r.setCachedManifest(key, manifest)
	return manifest, nil
}

type discoveryAttemptTracker struct {
	uncountedRequeues int
	countedAttempts   int
}

func (r *RunReconciler) maxDiscoveryAttempts() int {
	if r.MaxDiscoveryAttempts > 0 {
		return r.MaxDiscoveryAttempts
	}
	return DefaultMaxDiscoveryAttempts
}

func (r *RunReconciler) maxUncountedRequeuesPerAttempt() int {
	if r.MaxUncountedRequeuesPerAttempt > 0 {
		return r.MaxUncountedRequeuesPerAttempt
	}
	return DefaultMaxUncountedRequeuesPerAttempt
}

func (r *RunReconciler) getDiscoveryTracker(key types.NamespacedName) *discoveryAttemptTracker {
	r.discoveryTrackerMu.Lock()
	defer r.discoveryTrackerMu.Unlock()
	if r.discoveryTrackers == nil {
		r.discoveryTrackers = make(map[types.NamespacedName]*discoveryAttemptTracker)
	}
	t, ok := r.discoveryTrackers[key]
	if !ok {
		t = &discoveryAttemptTracker{}
		r.discoveryTrackers[key] = t
	}
	return t
}

func (r *RunReconciler) clearDiscoveryTracker(key types.NamespacedName) {
	r.discoveryTrackerMu.Lock()
	defer r.discoveryTrackerMu.Unlock()
	if r.discoveryTrackers != nil {
		delete(r.discoveryTrackers, key)
	}
}

func (r *RunReconciler) requeueDelay(deadline *metav1.Time) time.Duration {
	defaultDelay := 2 * time.Second
	if deadline == nil {
		return defaultDelay
	}
	remaining := deadline.Sub(r.now())
	if remaining <= 0 {
		return 0
	}
	if remaining < defaultDelay {
		return remaining
	}
	return defaultDelay
}

func (r *RunReconciler) maxMessageBytes() int {
	if r.MaxMessageBytes > 0 {
		return r.MaxMessageBytes
	}
	return discovery.MaxMessageBytes
}

func (r *RunReconciler) maxStderrLines() int {
	return discovery.MaxStderrLines
}

// Reconcile handles the Run state machine:
//  1. Pending -> ensure finalizer, create Sandbox in eval-runner-sandbox, set Discovering.
//  2. Wait for sandbox pod Ready, drive step-based discovery via sandboxd (gRPC ProcessService).
//     - Step 1: git clone -- <url> repo (retries up to N times on failure)
//     - Step 2: git checkout <commit> (fails immediately on error)
//     - Step 3: ./.evals/list (fails immediately on error, typed outcomes)
//  3. Parse and validate manifest, write status.manifest, set Discovered.
//     On failure, set Failed with message naming the failed step.
//  4. Delete sandbox when done, idempotent across restarts.
//  5. On Run deletion, GC discovery sandbox and remove finalizer.
func (r *RunReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)

	sandboxNamespace := r.SandboxNamespace
	if sandboxNamespace == "" {
		sandboxNamespace = discovery.DefaultSandboxNamespace
	}

	sandboxName := discovery.SandboxNameForRun(req.Name)
	sandboxKey := types.NamespacedName{Namespace: sandboxNamespace, Name: sandboxName}

	var run v1alpha1.Run
	if err := r.runClient().Get(ctx, req.NamespacedName, &run); err != nil {
		if apierrors.IsNotFound(err) {
			r.readWriteTracker().Forget(req.NamespacedName)
			// Run was deleted. Clean up any leftover sandbox matching this Run.
			if err := r.deleteSandboxIfMatching(ctx, sandboxKey, req.Namespace, req.Name); err != nil {
				return ctrl.Result{}, err
			}
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}

	// Deletion lifecycle: Run is marked for deletion. Clean up all sandboxes and remove finalizer.
	if !run.DeletionTimestamp.IsZero() {
		r.readWriteTracker().Forget(req.NamespacedName)
		r.clearDiscoveryTracker(req.NamespacedName)
		r.evictCachedManifest(run.Namespace + "/" + run.Name)
		if controllerutil.ContainsFinalizer(&run, v1alpha1.FinalizerDiscoverySandbox) {
			logger.Info("Run is being deleted; cleaning up sandboxes", "run", run.Name)
			if err := r.deleteAllSandboxesForRun(ctx, run.Namespace, run.Name); err != nil {
				return ctrl.Result{}, err
			}
			if err := r.deleteAllGCPProjectsForRun(ctx, &run); err != nil {
				return ctrl.Result{}, err
			}
			if r.SessionClient != nil || r.RunClient != nil {
				if err := r.deleteAllSessionsForRun(ctx, run.Namespace, run.Name); err != nil {
					return ctrl.Result{}, err
				}
			}
			controllerutil.RemoveFinalizer(&run, v1alpha1.FinalizerDiscoverySandbox)
			if err := r.runClient().Update(ctx, &run); err != nil {
				return ctrl.Result{}, err
			}
		}
		return ctrl.Result{}, nil
	}

	if requeueAfter, wait := r.readWriteTracker().Check(req.NamespacedName, run.ResourceVersion); wait {
		logger.V(1).Info("Cached Run lags behind last written ResourceVersion; requeuing",
			"run", run.Name, "cachedResourceVersion", run.ResourceVersion, "requeueAfter", requeueAfter)
		return ctrl.Result{RequeueAfter: requeueAfter}, nil
	}

	// Terminal states: already finished, do nothing (clean up any leftover sandboxes).
	isTerminal := run.Status.Phase == v1alpha1.RunPhaseCompleted ||
		run.Status.Phase == v1alpha1.RunPhaseFailed ||
		(run.Status.Phase == v1alpha1.RunPhaseDiscovered && run.Spec.Model == "")

	if isTerminal {
		r.evictCachedManifest(run.Namespace + "/" + run.Name)
		teardownStartedAt := r.now()
		deleteErr := r.deleteAllSandboxesForRun(ctx, run.Namespace, run.Name)
		if deleteErr != nil {
			logger.Error(deleteErr, "failed to delete leftover sandboxes for terminal run", "sandbox", sandboxName)
		}
		gcpDeleteErr := r.deleteAllGCPProjectsForRun(ctx, &run)
		if gcpDeleteErr != nil {
			logger.Error(gcpDeleteErr, "failed to delete leftover gcp projects for terminal run", "run", run.Name)
		}
		teardownFinishedAt := r.now()
		if hasActiveEvalSetPoolSandboxes(run.Status.EvalSetPools) {
			teardown := bulkTeardownResult{
				startedAt:  teardownStartedAt,
				finishedAt: teardownFinishedAt,
				failed:     deleteErr != nil || gcpDeleteErr != nil,
			}
			if err := r.updateRunStatus(ctx, req.NamespacedName, func(status *v1alpha1.RunStatus, generation int64) {
				recordBulkEvalSetPoolTeardowns(status, teardown)
				clearEvalSetPoolSandboxes(status)
			}); err != nil {
				logger.Error(err, "failed to clear taskSet pool sandboxes for terminal run", "run", run.Name)
			}
		}
		if err := r.reportBranchHeadTerminal(ctx, &run); err != nil {
			logger.Error(err, "failed to report branch-head check run for terminal run", "run", run.Name)
		}
		return ctrl.Result{}, nil
	}

	if err := r.reportBranchHeadInProgress(ctx, &run); err != nil {
		logger.Error(err, "failed to report branch head in-progress check run", "run", run.Name)
	}

	// Validate RunSpec constraints (mutual exclusivity of limit and sampleRange, valid range bounds).
	if err := ValidateRunSpec(run.Spec); err != nil {
		logger.Error(err, "invalid run spec", "run", run.Name)
		return r.failRun(ctx, &run, nil, fmt.Sprintf("invalid spec: %v", err))
	}

	// Ensure finalizer is attached before creating or processing sandbox.
	if !controllerutil.ContainsFinalizer(&run, v1alpha1.FinalizerDiscoverySandbox) {
		controllerutil.AddFinalizer(&run, v1alpha1.FinalizerDiscoverySandbox)
		if err := r.runClient().Update(ctx, &run); err != nil {
			return ctrl.Result{}, err
		}
		r.readWriteTracker().Record(req.NamespacedName, run.ResourceVersion)
	}

	// If Run is already in Running phase, proceed to task sample execution
	if run.Status.Phase == v1alpha1.RunPhaseRunning {
		return r.reconcileRunning(ctx, req, &run)
	}

	// Short-circuit pre-Running baseline Runs once a newer commit's Run is
	// already ready so they do not waste discovery or prebuild capacity.
	supersede, supersedeErr := r.evaluateRunSupersession(ctx, &run)
	if supersedeErr != nil {
		return ctrl.Result{}, supersedeErr
	}
	if supersede.state == supersedeDrain {
		logger.Info("Draining pre-running branch baseline Run superseded by newer commit",
			"run", run.Name, "supersedingRun", supersede.supersedingRun)
		r.evictCachedManifest(run.Namespace + "/" + run.Name)
		if deleteErr := r.deleteAllSandboxesForRun(ctx, run.Namespace, run.Name); deleteErr != nil {
			logger.Error(deleteErr, "failed to delete sandboxes for superseded run", "run", run.Name)
		}
		statusNow := metav1.NewTime(r.now())
		err := r.updateRunStatus(ctx, req.NamespacedName, func(status *v1alpha1.RunStatus, generation int64) {
			status.Phase = v1alpha1.RunPhaseCompleted
			applySupersededToRunStatus(status, generation, supersede.supersedingRun, statusNow)
		})
		return ctrl.Result{}, err
	}

	// If Run is in Discovered phase and Spec.Model is set, transition to Running
	if run.Status.Phase == v1alpha1.RunPhaseDiscovered && run.Spec.Model != "" {
		manifest, loadErr := r.getOrLoadManifest(ctx, &run)
		if loadErr != nil {
			if errors.Is(loadErr, ErrTransient) {
				return ctrl.Result{RequeueAfter: 2 * time.Second}, nil
			}
			if errors.Is(loadErr, ErrNeedsRediscovery) {
				updateErr := r.updateRunStatus(ctx, req.NamespacedName, func(status *v1alpha1.RunStatus, gen int64) {
					status.Phase = v1alpha1.RunPhasePending
					status.DiscoveryDeadline = nil
					status.Discovery = nil
					status.EvalSetPools = nil
					status.Evals = nil
					status.Summary = nil
					status.Message = "Manifest missing; re-discovering"
					meta.SetStatusCondition(&status.Conditions, metav1.Condition{
						Type:               v1alpha1.ConditionTypeDiscovered,
						Status:             metav1.ConditionFalse,
						Reason:             "Rediscovering",
						Message:            "Manifest missing; re-discovering",
						ObservedGeneration: gen,
					})
				})
				return ctrl.Result{Requeue: true}, updateErr
			}
			if errors.Is(loadErr, ErrHashDrift) {
				if updateErr := r.updateRunStatus(ctx, req.NamespacedName, func(status *v1alpha1.RunStatus, gen int64) {
					status.Message = loadErr.Error()
				}); updateErr != nil {
					return ctrl.Result{}, updateErr
				}
				return ctrl.Result{}, nil
			}
			return r.failRun(ctx, &run, nil, fmt.Sprintf("failed to load manifest: %v", loadErr))
		}

		initialTasks := r.initializeTasksForRun(ctx, &run, manifest)
		dl := metav1.NewTime(r.now().Add(r.executionDeadline()))
		err := r.updateRunStatus(ctx, req.NamespacedName, func(status *v1alpha1.RunStatus, gen int64) {
			status.Phase = v1alpha1.RunPhaseRunning
			status.Evals = initialTasks
			status.ExecutionDeadline = &dl
			if prefix := r.artifactPrefix(run.Spec.Repo.Commit); prefix != "" {
				status.Artifacts = prefix
			}
			status.Summary = ComputeRunSummary(status.Evals)
		})
		if err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{Requeue: true}, nil
	}

	var sandbox sandboxv1beta1.Sandbox
	err := r.Get(ctx, sandboxKey, &sandbox)
	if err != nil && !apierrors.IsNotFound(err) {
		return ctrl.Result{}, err
	}

	sandboxExists := (err == nil)
	if !sandboxExists && run.Status.Phase == v1alpha1.RunPhaseDiscovering {
		if foundSB, findErr := r.findDiscoverySandbox(ctx, &run); findErr == nil && foundSB != nil {
			sandbox = *foundSB
			sandboxExists = true
		}
	}

	// Step 1: Create sandbox if it does not exist
	if !sandboxExists {
		if run.Status.Phase == v1alpha1.RunPhaseDiscovering {
			logger.Info(logMsgRecreatingSandbox, "run", run.Name, "sandbox", sandboxName)
		}
		if err := r.recreateDiscoverySandbox(ctx, &run); err != nil {
			return ctrl.Result{}, err
		}

		deadline := metav1.NewTime(r.now().Add(r.discoveryDeadline()))
		err := r.updateRunStatus(ctx, req.NamespacedName, func(status *v1alpha1.RunStatus, gen int64) {
			status.Phase = v1alpha1.RunPhaseDiscovering
			status.Message = ""
			if status.DiscoveryDeadline == nil {
				status.DiscoveryDeadline = &deadline
			}
			meta.SetStatusCondition(&status.Conditions, metav1.Condition{
				Type:               v1alpha1.ConditionTypeDiscovered,
				Status:             metav1.ConditionFalse,
				Reason:             "Discovering",
				Message:            "Running discovery in sandbox",
				ObservedGeneration: gen,
			})
		})
		if err != nil {
			return ctrl.Result{}, err
		}
		run.Status.Phase = v1alpha1.RunPhaseDiscovering
		run.Status.DiscoveryDeadline = &deadline

		return ctrl.Result{RequeueAfter: r.requeueDelay(run.Status.DiscoveryDeadline)}, nil
	}

	// Sandbox exists. Ensure phase reflects Discovering and deadline is recorded (back-filled for in-flight Runs)
	if run.Status.Phase != v1alpha1.RunPhaseDiscovering || run.Status.DiscoveryDeadline == nil {
		var setDeadline *metav1.Time
		err := r.updateRunStatus(ctx, req.NamespacedName, func(status *v1alpha1.RunStatus, gen int64) {
			status.Phase = v1alpha1.RunPhaseDiscovering
			if status.DiscoveryDeadline == nil {
				dl := metav1.NewTime(r.now().Add(r.discoveryDeadline()))
				status.DiscoveryDeadline = &dl
			}
			setDeadline = status.DiscoveryDeadline
			meta.SetStatusCondition(&status.Conditions, metav1.Condition{
				Type:               v1alpha1.ConditionTypeDiscovered,
				Status:             metav1.ConditionFalse,
				Reason:             "Discovering",
				Message:            "Running discovery in sandbox",
				ObservedGeneration: gen,
			})
		})
		if err != nil {
			return ctrl.Result{}, err
		}
		run.Status.Phase = v1alpha1.RunPhaseDiscovering
		run.Status.DiscoveryDeadline = setDeadline
	}

	// Step 2: Check backing pod and conditions
	podName := sandbox.Name
	if name, ok := sandbox.Annotations[sandboxv1beta1.SandboxPodNameAnnotation]; ok && name != "" {
		podName = name
	}

	var pod corev1.Pod
	podKey := types.NamespacedName{Namespace: sandboxNamespace, Name: podName}
	podErr := r.Get(ctx, podKey, &pod)
	if podErr != nil && !apierrors.IsNotFound(podErr) {
		return ctrl.Result{}, podErr
	}
	podExists := (podErr == nil)

	// Check if overall discovery deadline has been exceeded.
	if run.Status.DiscoveryDeadline != nil && !r.now().Before(run.Status.DiscoveryDeadline.Time) {
		var podPtr *corev1.Pod
		if podExists && isUsableSandboxPod(&pod, sandbox.UID) {
			podPtr = &pod
		}
		msg := formatPodDeadlineMessage(podPtr)
		logger.Info("Discovery deadline exceeded; failing Run", "run", run.Name, "message", msg)
		return r.failRun(ctx, &run, &sandbox, msg)
	}

	if !podExists || !isUsableSandboxPod(&pod, sandbox.UID) {
		logger.Info("Backing pod not yet created or not controlled by current sandbox", "pod", podKey, "sandboxUID", sandbox.UID)
		return ctrl.Result{RequeueAfter: r.requeueDelay(run.Status.DiscoveryDeadline)}, nil
	}

	if pod.Status.Phase == corev1.PodFailed {
		msg := "Sandbox pod failed"
		if pod.Status.Message != "" {
			msg = fmt.Sprintf("%s: %s", msg, pod.Status.Message)
		}
		return r.failRun(ctx, &run, &sandbox, msg)
	}

	if pod.Status.Phase == corev1.PodSucceeded {
		msg := "Sandbox pod succeeded unexpectedly before discovery completed"
		if pod.Status.Message != "" {
			msg = fmt.Sprintf("%s: %s", msg, pod.Status.Message)
		}
		return r.failRun(ctx, &run, &sandbox, msg)
	}

	finishedCond := meta.FindStatusCondition(sandbox.Status.Conditions, string(sandboxv1beta1.SandboxConditionFinished))
	if finishedCond != nil && finishedCond.Status == metav1.ConditionTrue {
		if finishedCond.Reason == sandboxv1beta1.SandboxReasonPodFailed {
			msg := "Sandbox pod failed"
			if finishedCond.Message != "" {
				msg = fmt.Sprintf("%s: %s", msg, finishedCond.Message)
			}
			return r.failRun(ctx, &run, &sandbox, msg)
		}
		if finishedCond.Reason == sandboxv1beta1.SandboxReasonPodSucceeded {
			msg := "Sandbox pod succeeded unexpectedly before discovery completed"
			if finishedCond.Message != "" {
				msg = fmt.Sprintf("%s: %s", msg, finishedCond.Message)
			}
			return r.failRun(ctx, &run, &sandbox, msg)
		}
	}

	sandboxReady := meta.IsStatusConditionTrue(sandbox.Status.Conditions, string(sandboxv1beta1.SandboxConditionReady))
	if !sandboxReady && !isPodReady(&pod) {
		logger.Info("Backing pod not yet ready", "pod", podKey, "phase", pod.Status.Phase)
		return ctrl.Result{RequeueAfter: r.requeueDelay(run.Status.DiscoveryDeadline)}, nil
	}

	// Obtain sandbox client (via direct instance or factory from pod IP)
	var sbClient sandboxclient.Client
	currentEndpoint := pod.Status.PodIP
	currentPod := &pod
	if currentEndpoint == "" {
		var resolvedPod *corev1.Pod
		currentEndpoint, resolvedPod = r.resolveSandboxEndpoint(ctx, &sandbox)
		if resolvedPod != nil {
			currentPod = resolvedPod
		}
	}
	if currentEndpoint == "" && r.SandboxClient == nil {
		logger.Info("Pod IP not yet assigned", "pod", podKey)
		return ctrl.Result{RequeueAfter: r.requeueDelay(run.Status.DiscoveryDeadline)}, nil
	}

	var clientErr error
	sbClient, clientErr = r.createSandboxClient(ctx, &run, sandbox.Name, sandbox.Namespace, currentEndpoint, currentPod)
	if clientErr != nil {
		return ctrl.Result{}, fmt.Errorf("failed to create sandbox client for %s: %w", currentEndpoint, clientErr)
	}
	defer func() {
		if sbClient != nil && sbClient != r.SandboxClient {
			if closeErr := sbClient.Close(); closeErr != nil {
				logger.Error(closeErr, "failed to close sandbox client")
			}
		}
	}()

	// Set execution deadline context
	if run.Status.DiscoveryDeadline != nil {
		remaining := run.Status.DiscoveryDeadline.Sub(r.now())
		if remaining <= 0 {
			return r.failRun(ctx, &run, &sandbox, formatPodDeadlineMessage(&pod))
		}
	}

	var cloneAttempts int
	if r.GitMirror != nil {
		handled, mirrorResult, mirrorErr := r.populateDiscoveryRepoFromGitMirror(ctx, req, &run, &sandbox, currentPod, sbClient)
		if handled {
			return mirrorResult, mirrorErr
		}
		cloneAttempts = 1
	} else {
		maxAttempts := r.maxDiscoveryAttempts()
		backoffs := r.DiscoveryRetryBackoff
		if len(backoffs) == 0 {
			backoffs = DefaultDiscoveryRetryBackoff
		}

		sleepFn := r.Sleep
		if sleepFn == nil {
			sleepFn = defaultSleep
		}

		// -------------------------------------------------------------------------
		// Step 1: git clone -- <url> repo (retry up to N times on failure)
		// -------------------------------------------------------------------------
		logger.Info("Sandbox pod is ready; starting step 1: git clone", "pod", podKey)
		var fetchResult repositoryFetchResult
		var cloneErr error
		var uncountedRetried bool

		handleUnavailable := func(dialErr error) (retried bool, handled bool, res ctrl.Result, err error) {
			logger.Info("Discovery step failed with Unavailable; checking sandbox status", "error", dialErr, "run", run.Name, "endpoint", currentEndpoint)

			foundSB, sbErr := r.findDiscoverySandbox(ctx, &run)
			if sbErr != nil {
				return false, true, ctrl.Result{}, sbErr
			}
			if foundSB == nil {
				logger.Info(logMsgRecreatingSandbox, "run", run.Name, "sandbox", sandboxName)
				if err := r.recreateDiscoverySandbox(ctx, &run); err != nil {
					return false, true, ctrl.Result{}, err
				}
				if updateErr := r.updateRunStatus(ctx, req.NamespacedName, func(status *v1alpha1.RunStatus, gen int64) {
					status.Phase = v1alpha1.RunPhaseDiscovering
					status.Message = ""
					meta.SetStatusCondition(&status.Conditions, metav1.Condition{
						Type:               v1alpha1.ConditionTypeDiscovered,
						Status:             metav1.ConditionFalse,
						Reason:             "Discovering",
						Message:            "Running discovery in sandbox",
						ObservedGeneration: gen,
					})
				}); updateErr != nil {
					logger.Error(updateErr, "failed to update run status after recreating sandbox")
				}
				return false, true, ctrl.Result{RequeueAfter: r.requeueDelay(run.Status.DiscoveryDeadline)}, nil
			}

			newEndpoint, newPod := r.resolveFreshSandboxEndpoint(ctx, foundSB)
			if newEndpoint == "" || newEndpoint == currentEndpoint {
				tracker := r.getDiscoveryTracker(req.NamespacedName)
				tracker.uncountedRequeues++

				// Carry the last dial error into status.message on each requeue
				boundedErr := truncateMessage(dialErr.Error(), r.maxMessageBytes())
				if updateErr := r.updateRunStatus(ctx, req.NamespacedName, func(status *v1alpha1.RunStatus, gen int64) {
					status.Message = boundedErr
				}); updateErr != nil {
					logger.Error(updateErr, "failed to update run status message on unavailable requeue")
				}

				if tracker.uncountedRequeues >= r.maxUncountedRequeuesPerAttempt() {
					tracker.uncountedRequeues = 0
					tracker.countedAttempts++
					maxAttempts := r.maxDiscoveryAttempts()
					logger.Info("Uncounted requeue cap reached; counting attempt",
						"run", run.Name, "countedAttempts", tracker.countedAttempts, "maxAttempts", maxAttempts)

					if tracker.countedAttempts >= maxAttempts {
						r.clearDiscoveryTracker(req.NamespacedName)
						msg := fmt.Sprintf("step git clone failed after %s: %v", formatAttemptCount(maxAttempts), dialErr)
						failRes, failErr := r.failRun(ctx, &run, foundSB, msg)
						return false, true, failRes, failErr
					}
				}

				logger.Info("Sandbox endpoint unchanged or not yet ready after Unavailable failure; requeuing without counting attempt",
					"run", run.Name, "endpoint", currentEndpoint, "resolved", newEndpoint,
					"uncountedRequeues", tracker.uncountedRequeues, "countedAttempts", tracker.countedAttempts)
				return false, true, ctrl.Result{RequeueAfter: r.requeueDelay(run.Status.DiscoveryDeadline)}, nil
			}

			// Reset uncounted requeues on endpoint change
			tracker := r.getDiscoveryTracker(req.NamespacedName)
			tracker.uncountedRequeues = 0

			newClient, clientErr := r.createSandboxClient(ctx, &run, foundSB.Name, foundSB.Namespace, newEndpoint, newPod)
			if clientErr != nil {
				return false, true, ctrl.Result{}, fmt.Errorf("failed to create sandbox client for recovered endpoint %s: %w", newEndpoint, clientErr)
			}
			if sbClient != nil && sbClient != r.SandboxClient {
				if closeErr := sbClient.Close(); closeErr != nil {
					logger.Error(closeErr, "failed to close sandbox client during endpoint recovery")
				}
			}
			sbClient = newClient
			currentEndpoint = newEndpoint
			return true, false, ctrl.Result{}, nil
		}

		executeCleanAndClone := func() (repositoryFetchResult, error) {
			return r.fetchOrCloneRepository(
				ctx,
				sbClient,
				run.Status.DiscoveryDeadline,
				r.discoveryStepTimeout(),
				run.Spec.Repo.URL,
				run.Spec.Repo.Commit,
			)
		}

		for cloneAttempts = 1; cloneAttempts <= maxAttempts; cloneAttempts++ {
			if run.Status.DiscoveryDeadline != nil && !r.now().Before(run.Status.DiscoveryDeadline.Time) {
				break
			}

			// Re-resolve the sandbox pod IP (informer Get, falling back to Sandbox.status) before every attempt
			latestEndpoint, latestPod := r.resolveSandboxEndpoint(ctx, &sandbox)
			if latestEndpoint != "" && latestEndpoint != currentEndpoint {
				newClient, clientErr := r.createSandboxClient(ctx, &run, sandbox.Name, sandbox.Namespace, latestEndpoint, latestPod)
				if clientErr != nil {
					logger.Error(clientErr, "failed to recreate sandbox client on endpoint change", "endpoint", latestEndpoint)
				} else {
					if sbClient != nil && sbClient != r.SandboxClient {
						if closeErr := sbClient.Close(); closeErr != nil {
							logger.Error(closeErr, "failed to close old sandbox client on endpoint change")
						}
					}
					sbClient = newClient
					currentEndpoint = latestEndpoint
				}
			}

			fetchResult, cloneErr = executeCleanAndClone()

			if fetchResult.timedOut {
				return r.failRun(ctx, &run, &sandbox, "step git clone failed: sandbox did not report completion")
			}

			if isUnavailableOrDialTimeout(cloneErr) && !uncountedRetried {
				uncountedRetried = true
				recovered, handled, res, err := handleUnavailable(cloneErr)
				if handled {
					return res, err
				}
				if recovered {
					fetchResult, cloneErr = executeCleanAndClone()
					if fetchResult.timedOut {
						return r.failRun(ctx, &run, &sandbox, "step git clone failed: sandbox did not report completion")
					}
				}
			} else if isUnavailableOrDialTimeout(cloneErr) {
				_, handled, res, err := handleUnavailable(cloneErr)
				if handled {
					return res, err
				}
			}

			if cloneErr == nil && fetchResult.executeResult != nil && fetchResult.executeResult.ExitCode == 0 {
				break
			}

			if status.Code(cloneErr) == codes.Unauthenticated {
				break
			}

			if cloneAttempts >= maxAttempts {
				break
			}

			if run.Status.DiscoveryDeadline != nil && !r.now().Before(run.Status.DiscoveryDeadline.Time) {
				break
			}

			backoffDuration := backoffForAttempt(backoffs, cloneAttempts)
			if run.Status.DiscoveryDeadline != nil {
				rem := run.Status.DiscoveryDeadline.Sub(r.now())
				if rem <= 0 {
					break
				}
				if rem < backoffDuration {
					backoffDuration = rem
				}
			}

			logger.Info("Clone step failed; retrying with backoff",
				"attempt", cloneAttempts,
				"maxAttempts", maxAttempts,
				"error", cloneErr,
				"backoff", backoffDuration,
			)

			attemptMsg := fmt.Sprintf("Running discovery in sandbox (step git clone attempt %d of %d failed; retrying)", cloneAttempts, maxAttempts)
			retryMsg := fmt.Sprintf("step git clone attempt %d of %d failed; retrying", cloneAttempts, maxAttempts)
			if updateErr := r.updateRunStatus(ctx, req.NamespacedName, func(status *v1alpha1.RunStatus, gen int64) {
				meta.SetStatusCondition(&status.Conditions, metav1.Condition{
					Type:               v1alpha1.ConditionTypeDiscovered,
					Status:             metav1.ConditionFalse,
					Reason:             "Discovering",
					Message:            attemptMsg,
					ObservedGeneration: gen,
				})
				status.Message = retryMsg
			}); updateErr != nil {
				logger.Error(updateErr, "failed to update run status during retry", "attempt", cloneAttempts)
			}

			sleepCtx, sleepCancel := r.stepContext(ctx, run.Status.DiscoveryDeadline, backoffDuration)
			sleepErr := sleepFn(sleepCtx, backoffDuration)
			sleepCancel()
			if sleepErr != nil {
				logger.Info("Context done while waiting to retry clone", "error", sleepErr)
				break
			}
		}

		// Evaluate git clone outcome
		if cloneErr != nil || fetchResult.executeResult == nil || fetchResult.executeResult.ExitCode != 0 {
			if fetchResult.timedOut {
				return r.failRun(ctx, &run, &sandbox, "step git clone failed: sandbox did not report completion")
			}
			var cloneStderr string
			var exitCode int32
			if fetchResult.executeResult != nil {
				cloneStderr = fetchResult.executeResult.Stderr
				exitCode = fetchResult.executeResult.ExitCode
			}
			tail := extractStderrTail(cloneStderr, r.maxStderrLines(), discovery.MaxStderrTailBytes)
			isDeadlineExceeded := (run.Status.DiscoveryDeadline != nil && !r.now().Before(run.Status.DiscoveryDeadline.Time))
			if isDeadlineExceeded {
				msg := formatPodDeadlineMessage(&pod)
				if tail != "" {
					msg += "\n" + tail
				}
				return r.failRun(ctx, &run, &sandbox, msg)
			}

			var msg string
			if status.Code(cloneErr) == codes.Unauthenticated {
				msg = fmt.Sprintf("step git clone failed: unauthenticated: %v", cloneErr)
			} else if tail != "" {
				msg = fmt.Sprintf("step git clone failed after %s: exit code %d: %s", formatAttemptCount(cloneAttempts), exitCode, tail)
			} else if cloneErr != nil {
				msg = fmt.Sprintf("step git clone failed after %s: %v", formatAttemptCount(cloneAttempts), cloneErr)
			} else {
				msg = fmt.Sprintf("step git clone failed after %s: exit code %d", formatAttemptCount(cloneAttempts), exitCode)
			}
			return r.failRun(ctx, &run, &sandbox, msg)
		}

		// -------------------------------------------------------------------------
		// Step 2: git checkout <commit> (or FETCH_HEAD after shallow fetch; no retry)
		// -------------------------------------------------------------------------
		logger.Info("Step 1 succeeded; starting step 2: git checkout", "commit", run.Spec.Repo.Commit, "shallowFetched", fetchResult.shallowFetched)
		checkoutCtx, checkoutCancel := r.stepContext(ctx, run.Status.DiscoveryDeadline, r.discoveryStepTimeout())
		checkoutRes, checkoutErr := executeSandboxWithTimeout(checkoutCtx, sbClient, checkoutRepositoryProcessConfig(run.Spec.Repo.Commit, fetchResult.shallowFetched))
		checkoutCancel()
		if checkoutErr != nil || checkoutRes == nil || checkoutRes.ExitCode != 0 {
			if isStepTimeout(checkoutCtx, checkoutErr) {
				return r.failRun(ctx, &run, &sandbox, "step git checkout failed: sandbox did not report completion")
			}
			if status.Code(checkoutErr) == codes.Unauthenticated {
				return r.failRun(ctx, &run, &sandbox, fmt.Sprintf("step git checkout failed: unauthenticated: %v", checkoutErr))
			}
			var checkoutStderr string
			var exitCode int32
			if checkoutRes != nil {
				checkoutStderr = checkoutRes.Stderr
				exitCode = checkoutRes.ExitCode
			}
			tail := extractStderrTail(checkoutStderr, r.maxStderrLines(), discovery.MaxStderrTailBytes)
			isDeadlineExceeded := (run.Status.DiscoveryDeadline != nil && !r.now().Before(run.Status.DiscoveryDeadline.Time))
			if isDeadlineExceeded {
				msg := formatPodDeadlineMessage(&pod)
				if tail != "" {
					msg += "\n" + tail
				}
				return r.failRun(ctx, &run, &sandbox, msg)
			}

			var msg string
			if tail != "" {
				msg = fmt.Sprintf("step git checkout failed: exit code %d: %s", exitCode, tail)
			} else if checkoutErr != nil {
				msg = fmt.Sprintf("step git checkout failed: %v", checkoutErr)
			} else {
				msg = fmt.Sprintf("step git checkout failed: exit code %d", exitCode)
			}
			return r.failRun(ctx, &run, &sandbox, msg)
		}
	}

	// -------------------------------------------------------------------------
	// Step 3: ./.evals/list (writes /var/lib/eval-runner/out/manifest.json)
	// -------------------------------------------------------------------------
	logger.Info("Step 2 succeeded; starting step 3: discover evals to file", "command", discovery.DiscoveryCommand)
	listCtx, listCancel := r.stepContext(ctx, run.Status.DiscoveryDeadline, 0)
	listRes, listErr := executeSandboxWithTimeout(listCtx, sbClient, sandboxclient.ProcessConfig{
		Command: []string{"sh", "-c", discovery.DiscoveryCommand},
		Cwd:     "repo",
	})
	listCancel()

	var manifest *v1alpha1.Manifest
	var manifestBytes []byte

	listMissing := (listErr != nil && isNotFoundError(listErr)) ||
		(listErr == nil && listRes != nil && listRes.ExitCode == 127)
	if listMissing {
		harborManifest, harborManifestBytes, found, harborErr := r.discoverHarborManifest(ctx, run.Status.DiscoveryDeadline, sbClient)
		if harborErr != nil {
			return r.failRun(ctx, &run, &sandbox, harborErr.Error())
		}
		if found {
			logger.Info("Discovered native Harbor tasks without .evals/list", "evalCount", len(harborManifest.Evals))
			manifest = harborManifest
			manifestBytes = harborManifestBytes
		}
	}

	if manifest == nil && listErr != nil {
		if isStepTimeout(listCtx, listErr) {
			return r.failRun(ctx, &run, &sandbox, "step ./.evals/list failed: sandbox did not report completion")
		}
		var limitErr *discovery.LimitError
		if errors.As(listErr, &limitErr) {
			var tail string
			if listRes != nil {
				tail = extractStderrTail(listRes.Stderr, r.maxStderrLines(), discovery.MaxStderrTailBytes)
			}
			msg := fmt.Sprintf("step ./.evals/list failed: %v", limitErr)
			if tail != "" {
				msg += "\n" + tail
			}
			return r.failRun(ctx, &run, &sandbox, msg)
		}

		if status.Code(listErr) == codes.Unauthenticated {
			return r.failRun(ctx, &run, &sandbox, fmt.Sprintf("step ./.evals/list failed: unauthenticated: %v", listErr))
		}
		if isNotFoundError(listErr) || isPermissionError(listErr) {
			var tail string
			if listRes != nil {
				tail = extractStderrTail(listRes.Stderr, r.maxStderrLines(), discovery.MaxStderrTailBytes)
			}
			msg := evalsListNotFoundOrNotExecutableMessage
			if tail != "" {
				msg += "\n" + tail
			}
			return r.failRun(ctx, &run, &sandbox, msg)
		}
		var tail string
		if listRes != nil {
			tail = extractStderrTail(listRes.Stderr, r.maxStderrLines(), discovery.MaxStderrTailBytes)
		}
		msg := fmt.Sprintf("step ./.evals/list failed: %v", listErr)
		if tail != "" {
			msg += "\n" + tail
		}
		return r.failRun(ctx, &run, &sandbox, msg)
	}

	if manifest == nil && listRes == nil {
		return r.failRun(ctx, &run, &sandbox, "step ./.evals/list failed: nil response")
	}

	if manifest == nil && listRes.ExitCode != 0 {
		tail := extractStderrTail(listRes.Stderr, r.maxStderrLines(), discovery.MaxStderrTailBytes)
		if listRes.ExitCode == 126 || listRes.ExitCode == 127 {
			msg := evalsListNotFoundOrNotExecutableMessage
			if tail != "" {
				msg += "\n" + tail
			}
			return r.failRun(ctx, &run, &sandbox, msg)
		}
		var msg string
		if tail != "" {
			msg = fmt.Sprintf("step ./.evals/list failed with exit code %d: %s", listRes.ExitCode, tail)
		} else {
			msg = fmt.Sprintf("step ./.evals/list failed with exit code %d", listRes.ExitCode)
		}
		return r.failRun(ctx, &run, &sandbox, msg)
	}

	if manifest == nil {
		// Step 4: Pull manifest via bounded sandboxd ReadFile (resolves under SandboxWorkspaceRoot)
		manifestCtx, manifestCancel := r.stepContext(ctx, run.Status.DiscoveryDeadline, r.discoveryStepTimeout())
		var readErr error
		manifestBytes, readErr = readFileWithTimeout(manifestCtx, sbClient, discovery.DiscoveryManifestReadPath)
		manifestCancel()
		if readErr != nil {
			if isStepTimeout(manifestCtx, readErr) {
				return r.failRun(ctx, &run, &sandbox, "step ./.evals/list failed: sandbox did not report completion")
			}
			var limitErr *discovery.LimitError
			if errors.As(readErr, &limitErr) {
				return r.failRun(ctx, &run, &sandbox, fmt.Sprintf("step ./.evals/list failed: %v", limitErr))
			}
			if status.Code(readErr) == codes.Unauthenticated {
				return r.failRun(ctx, &run, &sandbox, fmt.Sprintf("step ./.evals/list failed: unauthenticated: %v", readErr))
			}
			return r.failRun(ctx, &run, &sandbox, fmt.Sprintf("step ./.evals/list failed: %v", readErr))
		}

		// Controller-side 1 MiB check before parse
		if int64(len(manifestBytes)) > discovery.MaxManifestBytes {
			return r.failRun(ctx, &run, &sandbox, fmt.Sprintf("step ./.evals/list failed: manifest size %d exceeds 1 MiB limit", len(manifestBytes)))
		}

		var parseErr error
		manifest, parseErr = discovery.ParseManifest(manifestBytes)
		if parseErr != nil {
			tail := extractStderrTail(listRes.Stderr, r.maxStderrLines(), discovery.MaxStderrTailBytes)
			msg := fmt.Sprintf("step ./.evals/list failed: invalid JSON: %v", parseErr)
			if tail != "" {
				msg += "\n" + tail
			}
			return r.failRun(ctx, &run, &sandbox, msg)
		}
	}

	if err := discovery.ValidateManifest(manifest); err != nil {
		return r.failRun(ctx, &run, &sandbox, fmt.Sprintf("Manifest validation failed: %v", err))
	}

	normalizedManifestBytes, marshalErr := json.Marshal(manifest)
	if marshalErr != nil {
		return r.failRun(ctx, &run, &sandbox, fmt.Sprintf("step ./.evals/list failed: marshal manifest: %v", marshalErr))
	}
	if int64(len(normalizedManifestBytes)) > discovery.MaxManifestBytes {
		return r.failRun(ctx, &run, &sandbox, fmt.Sprintf("step ./.evals/list failed: manifest size %d exceeds 1 MiB limit", len(normalizedManifestBytes)))
	}
	manifestBytes = normalizedManifestBytes

	prebuildInputHashes, hashErr := r.computeDiscoveryPrebuildInputHashes(ctx, &run, manifest, sbClient)
	if hashErr != nil {
		if errors.Is(hashErr, ErrGitMirrorNotReady) {
			logger.Info("Git-mirror sandbox not ready yet; waiting to compute prebuild input hashes")
			return ctrl.Result{RequeueAfter: r.requeueDelay(run.Status.DiscoveryDeadline)}, nil
		}
		if ctx.Err() != nil && errors.Is(hashErr, context.Canceled) {
			return ctrl.Result{}, ctx.Err()
		}
		return r.failRun(ctx, &run, &sandbox, fmt.Sprintf("step compute prebuild input hashes failed: %v", hashErr))
	}

	// Store manifest in artifact store
	sinkCtx, sinkCancel := r.stepContext(ctx, run.Status.DiscoveryDeadline, r.artifactSinkTimeout())
	manifestURI, storeErr := artifacts.StoreManifestWithTimeout(sinkCtx, r.artifactSink(), artifacts.RunMetadata{
		RunName:      run.Name,
		RunNamespace: run.Namespace,
		Commit:       run.Spec.Repo.Commit,
		EvalCount:    len(manifest.Evals),
	}, manifestBytes)
	sinkCancel()
	if storeErr != nil {
		msg := fmt.Sprintf("step store manifest failed: %v", storeErr)
		if isStepTimeout(sinkCtx, storeErr) {
			logger.Error(storeErr, "Step store manifest timed out", "run", run.Name)
		} else {
			logger.Error(storeErr, "Step store manifest failed", "run", run.Name)
		}
		return r.failRun(ctx, &run, &sandbox, msg)
	}

	// Compute checksum, counts, and capped task IDs (up to 50)
	h := sha256.Sum256(manifestBytes)
	manifestHash := "sha256:" + hex.EncodeToString(h[:])

	taskCount := len(manifest.Evals)
	eligibleCount := 0
	for _, t := range manifest.Evals {
		if len(t.Resources) == 0 {
			eligibleCount++
		}
	}

	const maxCappedIDs = 50
	cappedCount := len(manifest.Evals)
	if cappedCount > maxCappedIDs {
		cappedCount = maxCappedIDs
	}
	taskIDs := make([]string, 0, cappedCount)
	for i := 0; i < cappedCount; i++ {
		taskIDs = append(taskIDs, manifest.Evals[i].ID)
	}

	discoveryStatus := &v1alpha1.RunDiscoveryStatus{
		ManifestPath:        manifestURI,
		ManifestHash:        manifestHash,
		EvalCount:           taskCount,
		EligibleEvalCount:   eligibleCount,
		EvalIDs:             taskIDs,
		PrebuildInputHashes: prebuildInputHashes,
	}

	// Populate in-memory cache
	r.setCachedManifest(run.Namespace+"/"+run.Name, manifest)

	// Step 5: Success -> update Run to Discovered (or Running if spec.model is set), then cleanup sandbox
	totalCloneAttempts := cloneAttempts
	if tracker := r.getDiscoveryTracker(req.NamespacedName); tracker.countedAttempts > 0 {
		totalCloneAttempts += tracker.countedAttempts
	}
	r.clearDiscoveryTracker(req.NamespacedName)

	successMsg := ""
	condMsg := fmt.Sprintf("Discovered %d tasks", len(manifest.Evals))
	if totalCloneAttempts > 1 {
		successMsg = fmt.Sprintf("Discovered after %s", formatAttemptCount(totalCloneAttempts))
		condMsg = fmt.Sprintf("%s after %s", condMsg, formatAttemptCount(totalCloneAttempts))
	}

	logger.Info("Discovery successful; recording discovery status and cleaning up sandbox",
		"tasks", len(manifest.Evals),
		"cloneAttempts", totalCloneAttempts,
		"manifestURI", manifestURI,
	)

	if run.Spec.Model == "" {
		err = r.updateRunStatus(ctx, req.NamespacedName, func(status *v1alpha1.RunStatus, gen int64) {
			status.Phase = v1alpha1.RunPhaseDiscovered
			status.Message = successMsg
			status.Discovery = discoveryStatus
			if prefix := r.artifactPrefix(run.Spec.Repo.Commit); prefix != "" {
				status.Artifacts = prefix
			}
			meta.SetStatusCondition(&status.Conditions, metav1.Condition{
				Type:               v1alpha1.ConditionTypeDiscovered,
				Status:             metav1.ConditionTrue,
				Reason:             "Discovered",
				Message:            condMsg,
				ObservedGeneration: gen,
			})
		})
		if err != nil {
			return ctrl.Result{}, err
		}

		if err := r.Delete(ctx, &sandbox); err != nil && !apierrors.IsNotFound(err) {
			logger.Error(err, "failed to delete discovery sandbox", "sandbox", sandbox.Name)
		}
		r.cleanupAuthToken(ctx, run.Namespace, run.Name, sandboxKey)

		return ctrl.Result{}, nil
	}

	initialTasks := r.initializeTasksForRun(ctx, &run, manifest)
	if stageErr := r.stageVerifyOnlyInputsFromDiscovery(ctx, &run, initialTasks, manifest, sbClient); stageErr != nil {
		return r.failRun(ctx, &run, &sandbox, fmt.Sprintf("step stage verification files failed: %v", stageErr))
	}
	initialPrebuilds := initializePrebuilds(initialTasks, manifest)
	dl := metav1.NewTime(r.now().Add(r.executionDeadline()))
	err = r.updateRunStatus(ctx, req.NamespacedName, func(status *v1alpha1.RunStatus, gen int64) {
		status.Phase = v1alpha1.RunPhaseRunning
		status.Message = successMsg
		status.Discovery = discoveryStatus
		status.Prebuilds = initialPrebuilds
		status.Evals = initialTasks
		status.ExecutionDeadline = &dl
		if prefix := r.artifactPrefix(run.Spec.Repo.Commit); prefix != "" {
			status.Artifacts = prefix
		}
		status.Summary = ComputeRunSummary(status.Evals)
		meta.SetStatusCondition(&status.Conditions, metav1.Condition{
			Type:               v1alpha1.ConditionTypeDiscovered,
			Status:             metav1.ConditionTrue,
			Reason:             "Discovered",
			Message:            condMsg,
			ObservedGeneration: gen,
		})
	})
	if err != nil {
		return ctrl.Result{}, err
	}

	if err := r.Delete(ctx, &sandbox); err != nil && !apierrors.IsNotFound(err) {
		logger.Error(err, "failed to delete discovery sandbox", "sandbox", sandbox.Name)
	}
	r.cleanupAuthToken(ctx, run.Namespace, run.Name, sandboxKey)

	return ctrl.Result{Requeue: true}, nil
}

func (r *RunReconciler) shouldCloneRepoInInitContainer(run *v1alpha1.Run, mode v1alpha1.ManifestRepoCheckoutMode) bool {
	return r.GitMirror == nil && shouldCloneRepo(run, mode)
}

func (r *RunReconciler) shouldPopulateRepoFromGitMirror(run *v1alpha1.Run, mode v1alpha1.ManifestRepoCheckoutMode, pod *corev1.Pod) bool {
	return r.GitMirror != nil && shouldCloneRepo(run, mode) && !podHasInitContainer(pod, discovery.RepoCheckoutInitContainerName)
}

func podHasInitContainer(pod *corev1.Pod, containerName string) bool {
	if pod == nil {
		return false
	}
	for _, initContainer := range pod.Spec.InitContainers {
		if initContainer.Name == containerName {
			return true
		}
	}
	return false
}

func (r *RunReconciler) populateSandboxRepoFromGitMirror(
	ctx context.Context,
	run *v1alpha1.Run,
	pod *corev1.Pod,
	sandboxClient sandboxclient.Client,
) error {
	ensureContext, ensureCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.executionStepTimeout())
	ensureErr := r.GitMirror.EnsureCommit(ensureContext, run.Spec.Repo.URL, run.Spec.Repo.Commit)
	ensureCancel()
	if ensureErr != nil {
		if isStepTimeout(ensureContext, ensureErr) && !isStepTimeout(nil, ensureErr) {
			return fmt.Errorf("git-mirror ensure: %w", context.DeadlineExceeded)
		}
		return fmt.Errorf("git-mirror ensure: %w", ensureErr)
	}

	targetDirectory := path.Join(discovery.SandboxWorkspaceRootForPod(pod), "repo")
	extractContext, extractCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.executionStepTimeout())
	extractErr := r.GitMirror.ExtractArchiveToSandbox(extractContext, sandboxClient, run.Spec.Repo.URL, run.Spec.Repo.Commit, nil, targetDirectory)
	extractCancel()
	if extractErr != nil {
		if isStepTimeout(extractContext, extractErr) && !isStepTimeout(nil, extractErr) {
			return fmt.Errorf("git-mirror archive: %w", context.DeadlineExceeded)
		}
		return fmt.Errorf("git-mirror archive: %w", extractErr)
	}
	return nil
}

func (r *RunReconciler) populateDiscoveryRepoFromGitMirror(ctx context.Context, req ctrl.Request, run *v1alpha1.Run, sandbox *sandboxv1beta1.Sandbox, pod *corev1.Pod, sandboxClient sandboxclient.Client) (bool, ctrl.Result, error) {
	log.FromContext(ctx).Info("Sandbox pod is ready; populating repository from git-mirror", "run", run.Name, "commit", run.Spec.Repo.Commit)

	ensureCtx, ensureCancel := r.stepContext(ctx, run.Status.DiscoveryDeadline, r.discoveryStepTimeout())
	ensureErr := r.GitMirror.EnsureCommit(ensureCtx, run.Spec.Repo.URL, run.Spec.Repo.Commit)
	ensureCancel()
	if ensureErr != nil {
		return r.handleGitMirrorDiscoveryError(ctx, req, run, sandbox, pod, "git-mirror ensure", ensureCtx, ensureErr)
	}

	targetDirectory := path.Join(discovery.SandboxWorkspaceRootForPod(pod), "repo")
	extractCtx, extractCancel := r.stepContext(ctx, run.Status.DiscoveryDeadline, r.discoveryStepTimeout())
	extractErr := r.GitMirror.ExtractArchiveToSandbox(extractCtx, sandboxClient, run.Spec.Repo.URL, run.Spec.Repo.Commit, nil, targetDirectory)
	extractCancel()
	if extractErr != nil {
		return r.handleGitMirrorDiscoveryError(ctx, req, run, sandbox, pod, "git-mirror archive", extractCtx, extractErr)
	}
	return false, ctrl.Result{}, nil
}

func (r *RunReconciler) handleGitMirrorDiscoveryError(ctx context.Context, req ctrl.Request, run *v1alpha1.Run, sandbox *sandboxv1beta1.Sandbox, pod *corev1.Pod, stepName string, stepCtx context.Context, stepErr error) (bool, ctrl.Result, error) {
	logger := log.FromContext(ctx)
	if ctx.Err() != nil && errors.Is(stepErr, context.Canceled) {
		return true, ctrl.Result{}, ctx.Err()
	}
	if errors.Is(stepErr, ErrGitMirrorNotReady) {
		logger.Info("Git-mirror sandbox not ready yet; requeuing discovery", "run", run.Name, "step", stepName)
		return true, ctrl.Result{RequeueAfter: r.requeueDelay(run.Status.DiscoveryDeadline)}, nil
	}
	if run.Status.DiscoveryDeadline != nil && !r.now().Before(run.Status.DiscoveryDeadline.Time) {
		result, err := r.failRun(ctx, run, sandbox, formatPodDeadlineMessage(pod))
		return true, result, err
	}
	if status.Code(stepErr) == codes.Unauthenticated {
		result, err := r.failRun(ctx, run, sandbox, fmt.Sprintf("step %s failed: unauthenticated: %v", stepName, stepErr))
		return true, result, err
	}
	if isStepTimeout(stepCtx, stepErr) {
		result, err := r.failRun(ctx, run, sandbox, fmt.Sprintf("step %s failed: sandbox did not report completion", stepName))
		return true, result, err
	}
	if isUnavailableOrDialTimeout(stepErr) || discovery.IsTransientGitCloneError(stepErr.Error()) {
		tracker := r.getDiscoveryTracker(req.NamespacedName)
		tracker.countedAttempts++
		maxAttempts := r.maxDiscoveryAttempts()
		if tracker.countedAttempts < maxAttempts {
			backoffs := r.DiscoveryRetryBackoff
			if len(backoffs) == 0 {
				backoffs = DefaultDiscoveryRetryBackoff
			}
			requeueAfter := backoffForAttempt(backoffs, tracker.countedAttempts)
			if run.Status.DiscoveryDeadline != nil {
				if remaining := run.Status.DiscoveryDeadline.Sub(r.now()); remaining < requeueAfter {
					requeueAfter = remaining
				}
			}
			retryMessage := fmt.Sprintf("step %s attempt %d of %d failed; retrying", stepName, tracker.countedAttempts, maxAttempts)
			logger.Info("Git-mirror discovery step failed transiently; requeuing", "run", run.Name, "step", stepName, "attempt", tracker.countedAttempts, "maxAttempts", maxAttempts, "error", stepErr, "requeueAfter", requeueAfter)
			if updateErr := r.updateRunStatus(ctx, req.NamespacedName, func(status *v1alpha1.RunStatus, gen int64) {
				meta.SetStatusCondition(&status.Conditions, metav1.Condition{
					Type: v1alpha1.ConditionTypeDiscovered, Status: metav1.ConditionFalse, Reason: "Discovering",
					Message: fmt.Sprintf("Running discovery in sandbox (%s)", retryMessage), ObservedGeneration: gen,
				})
				status.Message = retryMessage
			}); updateErr != nil {
				logger.Error(updateErr, "failed to update run status during git-mirror retry", "attempt", tracker.countedAttempts)
			}
			return true, ctrl.Result{RequeueAfter: requeueAfter}, nil
		}
		r.clearDiscoveryTracker(req.NamespacedName)
		result, err := r.failRun(ctx, run, sandbox, fmt.Sprintf("step %s failed after %s: %v", stepName, formatAttemptCount(tracker.countedAttempts), stepErr))
		return true, result, err
	}
	result, err := r.failRun(ctx, run, sandbox, fmt.Sprintf("step %s failed: %v", stepName, stepErr))
	return true, result, err
}

func (r *RunReconciler) discoverHarborManifest(
	ctx context.Context,
	deadline *metav1.Time,
	sandboxClient sandboxclient.Client,
) (*v1alpha1.Manifest, []byte, bool, error) {
	probeContext, probeCancel := r.stepContext(ctx, deadline, r.discoveryStepTimeout())
	probeResult, probeErr := executeSandboxWithTimeout(probeContext, sandboxClient, sandboxclient.ProcessConfig{
		Command: []string{"sh", "-c", discovery.HarborDiscoveryCommand},
		Cwd:     "repo",
	})
	probeCancel()
	if probeErr != nil {
		if isStepTimeout(probeContext, probeErr) {
			return nil, nil, false, fmt.Errorf("step harbor discovery failed: sandbox did not report completion")
		}
		return nil, nil, false, fmt.Errorf("step harbor discovery failed: %w", probeErr)
	}
	if probeResult == nil || probeResult.ExitCode == discovery.HarborDiscoveryExitListExists || probeResult.ExitCode == discovery.HarborDiscoveryExitNoTasks {
		return nil, nil, false, nil
	}
	if probeResult.ExitCode != 0 {
		tail := extractStderrTail(probeResult.Stderr, r.maxStderrLines(), discovery.MaxStderrTailBytes)
		if tail != "" {
			return nil, nil, false, fmt.Errorf("step harbor discovery failed with exit code %d: %s", probeResult.ExitCode, tail)
		}
		return nil, nil, false, fmt.Errorf("step harbor discovery failed with exit code %d", probeResult.ExitCode)
	}
	tasks, err := discovery.ParseHarborDiscoveryOutput(probeResult.Stdout)
	if err != nil {
		return nil, nil, false, fmt.Errorf("step harbor discovery failed: %w", err)
	}
	if len(tasks) == 0 {
		return nil, nil, false, nil
	}
	manifest, err := discovery.SynthesizeHarborManifest(tasks)
	if err != nil {
		return nil, nil, false, fmt.Errorf("step harbor discovery failed: %w", err)
	}
	manifestBytes, err := json.Marshal(manifest)
	if err != nil {
		return nil, nil, false, fmt.Errorf("step harbor discovery failed: marshal manifest: %w", err)
	}
	if int64(len(manifestBytes)) > discovery.MaxManifestBytes {
		return nil, nil, false, fmt.Errorf("step harbor discovery failed: synthesized manifest size %d exceeds 1 MiB limit", len(manifestBytes))
	}
	return manifest, manifestBytes, true, nil
}

func (r *RunReconciler) sandboxNamespace() string {
	if r.SandboxNamespace != "" {
		return r.SandboxNamespace
	}
	return discovery.DefaultSandboxNamespace
}

func (r *RunReconciler) recreateDiscoverySandbox(ctx context.Context, run *v1alpha1.Run) error {
	logger := log.FromContext(ctx)
	sandboxNamespace := r.sandboxNamespace()
	sandboxName := discovery.SandboxNameForRun(run.Name)
	sandboxKey := types.NamespacedName{Namespace: sandboxNamespace, Name: sandboxName}

	authToken, tokenErr := r.ensureAuthToken(ctx, run, sandboxKey)
	if tokenErr != nil {
		return fmt.Errorf("failed to ensure auth token: %w", tokenErr)
	}
	tokenDigest := discovery.AuthTokenDigest(authToken)

	// Create server cert Secret before Sandbox so it exists when pod starts
	if _, err := r.pki().EnsureServerCertSecret(ctx, sandboxName, r.discoveryDeadline()+time.Hour); err != nil {
		return fmt.Errorf("failed to ensure server cert secret: %w", err)
	}

	logger.Info("Creating discovery sandbox", "sandbox", sandboxName, "namespace", sandboxNamespace)
	sandboxRuntimeClassName, _ := r.sandboxRuntimeClassNames()
	desiredSandbox := discovery.BuildSandbox(run, sandboxNamespace, tokenDigest, discovery.SandboxOptions{
		ServerCertSecret: pki.ServerSecretName(sandboxName),
		CAConfigMap:      pki.DefaultCAConfigMapName,
		SandboxdImage:    r.sandboxdImage(),
		RuntimeClassName: sandboxRuntimeClassName,
		Image:            strings.TrimSpace(r.SampleRunnerImage),
	})

	if err := r.Create(ctx, desiredSandbox); err != nil {
		if !apierrors.IsAlreadyExists(err) {
			return fmt.Errorf("failed to create sandbox: %w", err)
		}
	}
	return nil
}

func (r *RunReconciler) findDiscoverySandbox(ctx context.Context, run *v1alpha1.Run) (*sandboxv1beta1.Sandbox, error) {
	reader := client.Reader(r.Client)
	if r.APIReader != nil {
		reader = r.APIReader
	}

	runNamespace := run.Namespace
	if runNamespace == "" {
		runNamespace = discovery.DefaultControllerNamespace
	}

	matchingLabels := client.MatchingLabels{
		discovery.LabelRunName:      run.Name,
		discovery.LabelRunNamespace: runNamespace,
		discovery.LabelRole:         discovery.RoleDiscovery,
	}
	var sbList sandboxv1beta1.SandboxList
	if err := reader.List(ctx, &sbList, client.InNamespace(r.sandboxNamespace()), matchingLabels); err != nil {
		return nil, err
	}
	for i := range sbList.Items {
		sb := &sbList.Items[i]
		if sb.DeletionTimestamp.IsZero() {
			return sb, nil
		}
	}

	// Fallback to direct name lookup if labels were not matched
	sbName := discovery.SandboxNameForRun(run.Name)
	var directSB sandboxv1beta1.Sandbox
	if err := reader.Get(ctx, types.NamespacedName{Namespace: r.sandboxNamespace(), Name: sbName}, &directSB); err == nil {
		if directSB.DeletionTimestamp.IsZero() {
			return &directSB, nil
		}
	} else if !apierrors.IsNotFound(err) {
		return nil, err
	}

	return nil, nil
}

func (r *RunReconciler) resolveSandboxEndpoint(ctx context.Context, sb *sandboxv1beta1.Sandbox) (string, *corev1.Pod) {
	return r.resolveEndpointWithReader(ctx, r.Client, sb)
}

func (r *RunReconciler) resolveFreshSandboxEndpoint(ctx context.Context, sb *sandboxv1beta1.Sandbox) (string, *corev1.Pod) {
	reader := client.Reader(r.Client)
	if r.APIReader != nil {
		reader = r.APIReader
	}
	return r.resolveEndpointWithReader(ctx, reader, sb)
}

func (r *RunReconciler) resolveEndpointWithReader(ctx context.Context, reader client.Reader, sb *sandboxv1beta1.Sandbox) (string, *corev1.Pod) {
	podName := sb.Name
	if name, ok := sb.Annotations[sandboxv1beta1.SandboxPodNameAnnotation]; ok && name != "" {
		podName = name
	}
	var pod corev1.Pod
	podKey := types.NamespacedName{Namespace: sb.Namespace, Name: podName}
	err := reader.Get(ctx, podKey, &pod)
	if err == nil {
		if isUsableSandboxPod(&pod, sb.UID) {
			return pod.Status.PodIP, &pod
		}
		return "", nil
	}
	if !apierrors.IsNotFound(err) {
		log.FromContext(ctx).V(1).Info("failed to get pod for endpoint resolution", "pod", podKey, "error", err)
	}
	if len(sb.Status.PodIPs) > 0 {
		return sb.Status.PodIPs[0], nil
	}
	return "", nil
}

func (r *RunReconciler) createSandboxClient(ctx context.Context, run *v1alpha1.Run, sbName, sbNamespace, endpoint string, pod *corev1.Pod) (sandboxclient.Client, error) {
	if r.SandboxClient != nil {
		return r.SandboxClient, nil
	}

	factory := r.ClientFactory
	if factory == nil {
		factory = sandboxclient.DefaultFactory()
	}
	authToken, tokenErr := r.ensureAuthToken(ctx, run, types.NamespacedName{Namespace: sbNamespace, Name: sbName})
	if tokenErr != nil {
		return nil, fmt.Errorf("failed to retrieve auth token for sandbox: %w", tokenErr)
	}
	var opts []sandboxclient.Option
	if authToken != "" {
		opts = append(opts, sandboxclient.WithAuthToken(authToken))
	}
	if tlsConfig := r.pki().ClientTLSConfig(sbName, sbNamespace); tlsConfig != nil {
		opts = append(opts, sandboxclient.WithTLSConfig(tlsConfig))
	}
	opts = append(opts,
		sandboxclient.WithRESTPort(discovery.SandboxRESTPort(pod)),
		sandboxclient.WithWorkspaceRoot(discovery.SandboxWorkspaceRootForPod(pod)),
	)
	return factory.NewClient(endpoint, opts...)
}

func (r *RunReconciler) deleteAllSandboxesForRun(ctx context.Context, runNamespace, runName string) error {
	logger := log.FromContext(ctx)
	if runNamespace == "" {
		runNamespace = discovery.DefaultControllerNamespace
	}

	discoverySBKey := types.NamespacedName{
		Namespace: r.sandboxNamespace(),
		Name:      discovery.SandboxNameForRun(runName),
	}
	r.cleanupAuthToken(ctx, runNamespace, runName, discoverySBKey)

	var sandboxList sandboxv1beta1.SandboxList
	if err := r.List(ctx, &sandboxList, client.InNamespace(r.sandboxNamespace()), client.MatchingLabels{
		discovery.LabelRunName:      runName,
		discovery.LabelRunNamespace: runNamespace,
	}); err != nil {
		return err
	}
	var deleteErrs []error
	for i := range sandboxList.Items {
		sb := &sandboxList.Items[i]
		sbKey := types.NamespacedName{Namespace: sb.Namespace, Name: sb.Name}
		taskID := sb.Annotations[discovery.AnnotationEvalID]
		if taskID != "" {
			r.cleanupTaskAuthToken(ctx, runNamespace, runName, taskID, sbKey)
		}
		prebuildName := sb.Annotations[discovery.AnnotationPrebuildName]
		if prebuildName != "" {
			r.cleanupPrebuildAuthToken(ctx, runNamespace, runName, prebuildName, sbKey)
		}
		taskSetName := sb.Annotations[discovery.AnnotationEvalSetName]
		taskSetSandboxID := sb.Annotations[discovery.AnnotationEvalSetSandboxID]
		if taskSetName != "" && taskSetSandboxID != "" {
			r.cleanupEvalSetAuthToken(ctx, runNamespace, runName, taskSetName, taskSetSandboxID, sbKey)
		}
		if err := r.Delete(ctx, sb); err != nil && !apierrors.IsNotFound(err) {
			logger.Error(err, "failed to delete sandbox for run", "sandbox", sb.Name, "run", runName)
			deleteErrs = append(deleteErrs, fmt.Errorf("delete sandbox %s: %w", sb.Name, err))
		}
	}
	return errors.Join(deleteErrs...)
}

// isSandboxTask returns true if the task declares sandbox and optionally docker,
// gcp-project, gke-cluster, and/or kind-cluster (and no other resource types).
func isSandboxTask(task v1alpha1.ManifestEval) bool {
	hasSandbox := false
	for _, resource := range task.Resources {
		switch resource.Type {
		case v1alpha1.ResourceTypeSandbox:
			hasSandbox = true
		case v1alpha1.ResourceTypeDocker, v1alpha1.ResourceTypeGCPProject, v1alpha1.ResourceTypeGKECluster, v1alpha1.ResourceTypeKindCluster:
		default:
			return false
		}
	}
	return hasSandbox
}

func taskRequiresGCPProject(task v1alpha1.ManifestEval) bool {
	for _, resource := range task.Resources {
		if resource.Type == v1alpha1.ResourceTypeGCPProject {
			return true
		}
	}
	return false
}

func taskRequiresGKECluster(task v1alpha1.ManifestEval) bool {
	for _, manifestResource := range task.Resources {
		if manifestResource.Type == v1alpha1.ResourceTypeGKECluster {
			return true
		}
	}
	return false
}

func taskRequiresKindCluster(task v1alpha1.ManifestEval) bool {
	for _, manifestResource := range task.Resources {
		if manifestResource.Type == v1alpha1.ResourceTypeKindCluster {
			return true
		}
	}
	return false
}

func taskRequiresDinD(task v1alpha1.ManifestEval) bool {
	return resourcesRequire(task.Resources, v1alpha1.ResourceTypeDocker) || taskRequiresKindCluster(task)
}

func countPendingKindEvals(evals []v1alpha1.EvalStatus, manifestEvalsByID map[string]v1alpha1.ManifestEval) int {
	count := 0
	for _, eval := range evals {
		if eval.Phase == v1alpha1.EvalPhasePending && taskRequiresDinD(manifestEvalsByID[eval.ID]) {
			count++
		}
	}
	return count
}

func capPendingKindTasks(
	tasks []v1alpha1.EvalStatus,
	manifestTasksByID map[string]v1alpha1.ManifestEval,
	prebuildsByEval map[string][]string,
	prebuildPhases map[string]v1alpha1.PrebuildPhase,
	maxKindTasks int,
) []v1alpha1.EvalStatus {
	filtered := make([]v1alpha1.EvalStatus, 0, len(tasks))
	keptKind := 0
	for _, task := range tasks {
		manifestTask := manifestTasksByID[task.ID]
		if task.Phase == v1alpha1.EvalPhasePending && taskRequiresDinD(manifestTask) {
			if requiredPrebuilds := prebuildsByEval[task.ID]; len(requiredPrebuilds) > 0 && !arePrebuildsReady(requiredPrebuilds, prebuildPhases) {
				continue
			}
			if keptKind >= maxKindTasks {
				continue
			}
			keptKind++
		}
		filtered = append(filtered, task)
	}
	return filtered
}

func countPendingEvals(evals []v1alpha1.EvalStatus) int {
	count := 0
	for _, eval := range evals {
		if eval.Phase == v1alpha1.EvalPhasePending {
			count++
		}
	}
	return count
}

func isActiveEvalSandbox(sandbox *sandboxv1beta1.Sandbox) bool {
	if sandbox.DeletionTimestamp != nil {
		return false
	}
	role := sandbox.Labels[discovery.LabelRole]
	return role == discovery.RoleSample || role == discovery.RoleEvalSet
}

func isActiveKindSandbox(sandbox *sandboxv1beta1.Sandbox) bool {
	return sandbox.DeletionTimestamp == nil &&
		sandbox.Spec.PodTemplate.Spec.NodeSelector[discovery.KindNodeSelectorLabel] == "true"
}

func (r *RunReconciler) countActiveSandboxes(ctx context.Context, match func(*sandboxv1beta1.Sandbox) bool) (int, error) {
	var allSandboxes sandboxv1beta1.SandboxList
	if err := r.uncachedReader().List(ctx, &allSandboxes, client.InNamespace(r.sandboxNamespace())); err != nil {
		return 0, err
	}
	count := 0
	for i := range allSandboxes.Items {
		if match(&allSandboxes.Items[i]) {
			count++
		}
	}
	return count, nil
}

func (r *RunReconciler) countActiveEvalSandboxes(ctx context.Context) (int, error) {
	return r.countActiveSandboxes(ctx, isActiveEvalSandbox)
}

func (r *RunReconciler) countActiveKindSandboxes(ctx context.Context) (int, error) {
	return r.countActiveSandboxes(ctx, isActiveKindSandbox)
}

func (r *RunReconciler) reserveGlobalSlots(
	ctx context.Context,
	reservedCounter *int,
	countActive func(context.Context) (int, error),
	desiredSlots int,
	maxSlots int,
	budget func(remaining int) int,
) (int, int, func(), error) {
	r.evalSlotsMu.Lock()
	defer r.evalSlotsMu.Unlock()

	activeSandboxes, err := countActive(ctx)
	if err != nil {
		return 0, 0, nil, err
	}
	remaining := max(maxSlots-activeSandboxes-*reservedCounter, 0)
	if budget != nil && desiredSlots > 0 {
		desiredSlots = min(desiredSlots, budget(remaining))
	}
	if remaining <= 0 || desiredSlots <= 0 {
		return 0, activeSandboxes, func() {}, nil
	}
	granted := min(desiredSlots, remaining)
	*reservedCounter += granted
	release := func() {
		r.evalSlotsMu.Lock()
		if granted > 0 {
			*reservedCounter -= granted
			granted = 0
		}
		r.evalSlotsMu.Unlock()
	}
	return granted, activeSandboxes, release, nil
}

func (r *RunReconciler) reserveGlobalEvalSlots(ctx context.Context, desiredSlots, globalMax int) (int, int, func(), error) {
	return r.reserveGlobalSlots(ctx, &r.reservedEvalSlots, r.countActiveEvalSandboxes, desiredSlots, globalMax, nil)
}

func (r *RunReconciler) reserveGlobalKindSlots(ctx context.Context, desiredSlots, maxKindSandboxes int) (int, int, func(), error) {
	return r.reserveGlobalSlots(ctx, &r.reservedKindSlots, r.countActiveKindSandboxes, desiredSlots, maxKindSandboxes, nil)
}

type gcpProjectConfig struct {
	usePool          bool
	parentFolderID   string
	billingAccountID string
	taskRoles        []string
}

func (r *RunReconciler) validateGCPProjectConfig(ctx context.Context) (gcpProjectConfig, error) {
	if r.ServicePortalClient == nil {
		return gcpProjectConfig{}, errors.New("gcp-project resource requires service portal to be configured")
	}
	r.cfgMu.RLock()
	pool := append([]string(nil), r.Config.GCPProjectPool...)
	parentFolderID := strings.TrimSpace(r.Config.GCPProjectParentFolderID)
	billingAccountID := strings.TrimSpace(r.Config.GCPProjectBillingAccountID)
	taskRoles := append([]string(nil), r.Config.GCPProjectEvalRoles...)
	r.cfgMu.RUnlock()
	if len(pool) > 0 {
		return gcpProjectConfig{usePool: true}, nil
	}
	hasCRs, err := r.hasPooledResources(ctx, v1alpha1.ResourceTypeGCPProject)
	if err != nil {
		return gcpProjectConfig{}, fmt.Errorf("failed to check PooledResources for gcp-project: %w", err)
	}
	if hasCRs {
		return gcpProjectConfig{usePool: true}, nil
	}
	if parentFolderID == "" || billingAccountID == "" {
		return gcpProjectConfig{}, errors.New("gcp-project resource requires gcpProjectPool, PooledResource CRs, or both gcpProjectParentFolderID and gcpProjectBillingAccountID to be configured")
	}
	return gcpProjectConfig{
		parentFolderID:   parentFolderID,
		billingAccountID: billingAccountID,
		taskRoles:        taskRoles,
	}, nil
}

func (r *RunReconciler) isPooledGCPProject(ctx context.Context, projectID string) (bool, error) {
	projectID = strings.TrimSpace(projectID)
	if projectID == "" {
		return false, nil
	}
	r.cfgMu.RLock()
	for _, pooledProject := range r.Config.GCPProjectPool {
		if strings.TrimSpace(pooledProject) == projectID {
			r.cfgMu.RUnlock()
			return true, nil
		}
	}
	r.cfgMu.RUnlock()
	reader := r.cachedReader()
	if reader == nil {
		return false, nil
	}
	var list v1alpha1.PooledResourceList
	if err := reader.List(ctx, &list, client.InNamespace(r.controllerNamespace())); err != nil {
		return false, fmt.Errorf("failed to check PooledResources for gcp project %q: %w", projectID, err)
	}
	for i := range list.Items {
		item := &list.Items[i]
		if item.Spec.Type == v1alpha1.ResourceTypeGCPProject && strings.TrimSpace(item.Spec.ResourceName) == projectID {
			return true, nil
		}
	}
	return false, nil
}

func (r *RunReconciler) leaseGCPProject(ctx context.Context, owner pooledResourceLeaseOwner) (gcpProjectLease, bool, error) {
	claimed, leased, err := r.acquirePooledResource(ctx, v1alpha1.ResourceTypeGCPProject, owner)
	if err != nil || !leased {
		return gcpProjectLease{}, leased, err
	}
	lease, parseErr := parsePooledGCPProjectResource(claimed)
	if parseErr != nil {
		if releaseErr := r.releasePooledResource(ctx, v1alpha1.ResourceTypeGCPProject, claimed.Spec.ResourceName, owner); releaseErr != nil {
			log.FromContext(ctx).Error(releaseErr, "failed to release malformed pooled GCP project", "resourceName", claimed.Spec.ResourceName)
		}
		return gcpProjectLease{}, false, parseErr
	}
	return lease, true, nil
}

func (r *RunReconciler) gcpTokenSource(ctx context.Context) (oauth2.TokenSource, error) {
	if r.GCPTokenSource != nil {
		return r.GCPTokenSource, nil
	}
	r.cfgMu.RLock()
	provider := strings.TrimSpace(r.Config.GCPWorkloadIdentityProvider)
	r.cfgMu.RUnlock()

	r.gcpTokenSourceMu.Lock()
	defer r.gcpTokenSourceMu.Unlock()
	if r.cachedGCPTokenSource != nil && r.cachedGCPWIFProvider == provider {
		return r.cachedGCPTokenSource, nil
	}
	tokenSource, err := NewGCPTokenSource(ctx, provider)
	if err != nil {
		return nil, err
	}
	r.cachedGCPTokenSource = tokenSource
	r.cachedGCPWIFProvider = provider
	return tokenSource, nil
}

func (r *RunReconciler) gcpProjectProvisioner(ctx context.Context) (GCPProjectProvisioner, error) {
	if r.GCPProjectProvisioner != nil {
		return r.GCPProjectProvisioner, nil
	}
	tokenSource, err := r.gcpTokenSource(ctx)
	if err != nil {
		return nil, err
	}
	return &RESTGCPProjectProvisioner{TokenSource: tokenSource}, nil
}

func (r *RunReconciler) gcpAccessTokenMinter(ctx context.Context) (GCPAccessTokenMinter, error) {
	if r.GCPAccessTokenMinter != nil {
		return r.GCPAccessTokenMinter, nil
	}
	tokenSource, err := r.gcpTokenSource(ctx)
	if err != nil {
		return nil, err
	}
	return &RESTGCPProjectProvisioner{TokenSource: tokenSource}, nil
}

func (r *RunReconciler) gcpProjectResolver(ctx context.Context) (GCPProjectResolver, error) {
	if r.GCPProjectResolver != nil {
		return r.GCPProjectResolver, nil
	}
	tokenSource, err := r.gcpTokenSource(ctx)
	if err != nil {
		return nil, err
	}
	return &RESTGCPProjectProvisioner{TokenSource: tokenSource}, nil
}

func (r *RunReconciler) resolveGCPProjectNumberWithDeadline(ctx context.Context, deadline *metav1.Time, projectID, knownProjectNumber string) (string, error) {
	if projectNumber := strings.TrimSpace(knownProjectNumber); projectNumber != "" {
		return r.resolveGCPProjectNumber(ctx, projectID, projectNumber)
	}
	resolveContext, resolveCancel := r.stepContext(ctx, deadline, r.executionStepTimeout())
	defer resolveCancel()
	return r.resolveGCPProjectNumber(resolveContext, projectID, "")
}

func (r *RunReconciler) cleanupTaskGCPProject(ctx context.Context, runName, taskID, projectID string) {
	if err := r.deleteTaskGCPProject(ctx, runName, taskID, projectID); err != nil {
		log.FromContext(ctx).V(1).Info("best-effort gcp project cleanup failed", "run", runName, "task", taskID, "gcpProject", projectID, "error", err)
	}
}

func (r *RunReconciler) cleanupWarmSandboxGCPProject(ctx context.Context, runName, taskSetName, sandboxName, projectID string) {
	if err := r.deleteWarmSandboxGCPProject(ctx, runName, taskSetName, sandboxName, projectID); err != nil {
		log.FromContext(ctx).V(1).Info("best-effort warm sandbox gcp project cleanup failed", "run", runName, "taskSet", taskSetName, "sandbox", sandboxName, "gcpProject", projectID, "error", err)
	}
}

func (r *RunReconciler) cleanupTaskGKECluster(ctx context.Context, runName, taskID, clusterResourceName string) {
	if clusterResourceName == "" {
		return
	}
	if err := r.releasePooledResource(ctx, v1alpha1.ResourceTypeGKECluster, clusterResourceName, pooledResourceLeaseOwner{
		runName: runName,
		taskID:  taskID,
	}); err != nil {
		log.FromContext(ctx).V(1).Info("best-effort gke cluster lease release failed", "run", runName, "task", taskID, "gkeCluster", clusterResourceName, "error", err)
	}
}

func (r *RunReconciler) cleanupWarmSandboxGKECluster(ctx context.Context, runName, taskSetName, sandboxName, clusterResourceName string) {
	if clusterResourceName == "" {
		return
	}
	if err := r.releasePooledResource(ctx, v1alpha1.ResourceTypeGKECluster, clusterResourceName, pooledResourceLeaseOwner{
		runName:     runName,
		taskSetName: taskSetName,
		sandboxName: sandboxName,
	}); err != nil {
		log.FromContext(ctx).V(1).Info("best-effort warm sandbox gke cluster lease release failed", "run", runName, "taskSet", taskSetName, "sandbox", sandboxName, "gkeCluster", clusterResourceName, "error", err)
	}
}

func (r *RunReconciler) deleteTaskGCPProject(ctx context.Context, runName, taskID, projectID string) error {
	if projectID == "" {
		return nil
	}
	pooled, err := r.isPooledGCPProject(ctx, projectID)
	if err != nil {
		return err
	}
	if pooled {
		return r.releasePooledResource(ctx, v1alpha1.ResourceTypeGCPProject, projectID, pooledResourceLeaseOwner{
			runName: runName,
			taskID:  taskID,
		})
	}
	provisioner, err := r.gcpProjectProvisioner(ctx)
	if err != nil {
		log.FromContext(ctx).Error(err, "failed to create gcp project provisioner for cleanup", "run", runName, "task", taskID, "gcpProject", projectID)
		return err
	}
	if err := provisioner.DeleteProject(ctx, projectID); err != nil {
		log.FromContext(ctx).Error(err, "failed to delete ephemeral gcp project", "run", runName, "task", taskID, "gcpProject", projectID)
		return err
	}
	return nil
}

func (r *RunReconciler) deleteWarmSandboxGCPProject(ctx context.Context, runName, taskSetName, sandboxName, projectID string) error {
	if projectID == "" {
		return nil
	}
	pooled, err := r.isPooledGCPProject(ctx, projectID)
	if err != nil {
		return err
	}
	if pooled {
		return r.releasePooledResource(ctx, v1alpha1.ResourceTypeGCPProject, projectID, pooledResourceLeaseOwner{
			runName:     runName,
			taskSetName: taskSetName,
			sandboxName: sandboxName,
		})
	}
	provisioner, err := r.gcpProjectProvisioner(ctx)
	if err != nil {
		log.FromContext(ctx).Error(err, "failed to create gcp project provisioner for warm sandbox cleanup", "run", runName, "taskSet", taskSetName, "sandbox", sandboxName, "gcpProject", projectID)
		return err
	}
	if err := provisioner.DeleteProject(ctx, projectID); err != nil {
		log.FromContext(ctx).Error(err, "failed to delete ephemeral gcp project for warm sandbox", "run", runName, "taskSet", taskSetName, "sandbox", sandboxName, "gcpProject", projectID)
		return err
	}
	return nil
}

func (r *RunReconciler) deleteEphemeralGCPProject(ctx context.Context, runName, ownerLabel, projectID string) error {
	provisioner, err := r.gcpProjectProvisioner(ctx)
	if err != nil {
		log.FromContext(ctx).Error(err, "failed to create gcp project provisioner for cleanup", "run", runName, "owner", ownerLabel, "gcpProject", projectID)
		return err
	}
	if err := provisioner.DeleteProject(ctx, projectID); err != nil {
		log.FromContext(ctx).Error(err, "failed to delete ephemeral gcp project", "run", runName, "owner", ownerLabel, "gcpProject", projectID)
		return err
	}
	return nil
}

func (r *RunReconciler) deleteAllGCPProjectsForRun(ctx context.Context, run *v1alpha1.Run) error {
	pooledGCPProjects, releaseErr := r.releaseAllPooledResourcesForRun(ctx, run.Name)

	type projectTarget struct {
		ownerLabel string
		projectID  string
	}
	var targets []projectTarget
	seen := make(map[string]struct{})
	for _, task := range run.Status.Evals {
		projectID := strings.TrimSpace(task.GCPProject)
		if projectID == "" {
			continue
		}
		if _, alreadySeen := seen[projectID]; alreadySeen {
			continue
		}
		seen[projectID] = struct{}{}
		targets = append(targets, projectTarget{ownerLabel: task.ID, projectID: projectID})
	}
	for _, pool := range run.Status.EvalSetPools {
		for _, warmSandbox := range pool.Sandboxes {
			projectID := strings.TrimSpace(warmSandbox.GCPProject)
			if projectID == "" {
				continue
			}
			if _, alreadySeen := seen[projectID]; alreadySeen {
				continue
			}
			seen[projectID] = struct{}{}
			targets = append(targets, projectTarget{ownerLabel: warmSandbox.SandboxName, projectID: projectID})
		}
	}
	if len(targets) == 0 {
		return releaseErr
	}
	// Fail closed if PooledResource listing failed so we never delete a pooled GCP project.
	if pooledGCPProjects == nil && (r.Client != nil || r.APIReader != nil) {
		return releaseErr
	}

	configuredPool := make(map[string]struct{})
	r.cfgMu.RLock()
	for _, pooledProject := range r.Config.GCPProjectPool {
		if trimmed := strings.TrimSpace(pooledProject); trimmed != "" {
			configuredPool[trimmed] = struct{}{}
		}
	}
	r.cfgMu.RUnlock()

	var errs []error
	if releaseErr != nil {
		errs = append(errs, releaseErr)
	}
	for _, target := range targets {
		if _, inConfigPool := configuredPool[target.projectID]; inConfigPool {
			continue
		}
		if _, inPooledResources := pooledGCPProjects[target.projectID]; inPooledResources {
			continue
		}
		if err := r.deleteEphemeralGCPProject(ctx, run.Name, target.ownerLabel, target.projectID); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

type gkeClusterConfig struct{}

func (r *RunReconciler) validateGKEClusterConfig(ctx context.Context) (gkeClusterConfig, error) {
	if r.ServicePortalClient == nil {
		return gkeClusterConfig{}, errors.New("gke-cluster resource requires service portal to be configured")
	}
	r.cfgMu.RLock()
	rawPool := append([]string(nil), r.Config.GKEClusterPool...)
	r.cfgMu.RUnlock()
	if len(rawPool) > 0 {
		if _, err := ParseGKEClusterPool(rawPool); err != nil {
			return gkeClusterConfig{}, fmt.Errorf("invalid gkeClusterPool: %w", err)
		}
		return gkeClusterConfig{}, nil
	}
	hasCRs, err := r.hasPooledResources(ctx, v1alpha1.ResourceTypeGKECluster)
	if err != nil {
		return gkeClusterConfig{}, fmt.Errorf("failed to check PooledResources for gke-cluster: %w", err)
	}
	if !hasCRs {
		return gkeClusterConfig{}, errors.New("gke-cluster resource requires gkeClusterPool or PooledResource CRs to be configured")
	}
	return gkeClusterConfig{}, nil
}

func (r *RunReconciler) leaseGKECluster(ctx context.Context, owner pooledResourceLeaseOwner) (GKEClusterPoolEntry, bool, error) {
	claimed, leased, err := r.acquirePooledResource(ctx, v1alpha1.ResourceTypeGKECluster, owner)
	if err != nil || !leased {
		return GKEClusterPoolEntry{}, false, err
	}
	entry, parseErr := parsePooledGKEClusterResource(claimed)
	if parseErr != nil {
		if releaseErr := r.releasePooledResource(ctx, v1alpha1.ResourceTypeGKECluster, claimed.Spec.ResourceName, owner); releaseErr != nil {
			log.FromContext(ctx).Error(releaseErr, "failed to release malformed gke-cluster PooledResource", "name", claimed.Name)
		}
		return GKEClusterPoolEntry{}, false, fmt.Errorf("invalid PooledResource %s/%s: %w", claimed.Namespace, claimed.Name, parseErr)
	}
	return entry, true, nil
}

func (r *RunReconciler) gkeClusterResolver(ctx context.Context) (GKEClusterResolver, error) {
	if r.GKEClusterResolver != nil {
		return r.GKEClusterResolver, nil
	}
	tokenSource, err := r.gcpTokenSource(ctx)
	if err != nil {
		return nil, err
	}
	return &RESTGKEClusterResolver{TokenSource: tokenSource}, nil
}

func (r *RunReconciler) resolveGKEClusterEndpoint(ctx context.Context, deadline *metav1.Time, entry GKEClusterPoolEntry) (string, error) {
	if entry.Endpoint != "" {
		normalizedURL, _, _, err := parseGKEClusterEndpoint(entry.Endpoint)
		return normalizedURL, err
	}
	resolver, err := r.gkeClusterResolver(ctx)
	if err != nil {
		return "", fmt.Errorf("failed to initialize gke cluster resolver: %w", err)
	}
	resolveContext, resolveCancel := r.stepContext(ctx, deadline, r.executionStepTimeout())
	endpoint, err := resolver.ResolveClusterEndpoint(resolveContext, entry)
	resolveCancel()
	if err != nil {
		return "", err
	}
	normalizedURL, _, _, err := parseGKEClusterEndpoint(endpoint)
	return normalizedURL, err
}

func gkeClusterConfigFromResourceName(clusterResourceName, endpoint string) *discovery.GKEClusterConfig {
	clusterResourceName = strings.TrimSpace(clusterResourceName)
	endpoint = strings.TrimSpace(endpoint)
	if clusterResourceName == "" || endpoint == "" {
		return nil
	}
	entry, err := ParseGKEClusterPoolEntry(clusterResourceName)
	if err != nil {
		return nil
	}
	return &discovery.GKEClusterConfig{
		Project:  entry.Project,
		Location: entry.Location,
		Name:     entry.Cluster,
		Endpoint: endpoint,
	}
}

func taskGKECluster(run *v1alpha1.Run, taskID string) (clusterResourceName string, endpoint string) {
	if run == nil {
		return "", ""
	}
	for _, task := range run.Status.Evals {
		if task.ID == taskID {
			return task.GKECluster, task.GKEClusterEndpoint
		}
	}
	return "", ""
}

func evalOutDirectoryEnv() map[string]string {
	return map[string]string{
		discovery.EvalOutDirectoryEnvironmentVariable: discovery.SandboxOutMountPath,
	}
}

func evalModelEnv(model string) map[string]string {
	model = strings.TrimSpace(model)
	if model == "" {
		return nil
	}
	return map[string]string{
		discovery.EvalModelEnvironmentVariable: model,
	}
}

type evalProcessEnvOptions struct {
	model              string
	gcpProject         string
	gkeCluster         string
	gkeClusterEndpoint string
	prebuildInputHash  string
}

func evalProcessEnv(options evalProcessEnvOptions) map[string]string {
	return mergeTaskEnv(
		evalOutDirectoryEnv(),
		evalModelEnv(options.model),
		gcpProjectTaskEnv(options.gcpProject),
		gkeClusterTaskEnv(options.gkeCluster, options.gkeClusterEndpoint),
		prebuildInputHashEnv(options.prebuildInputHash),
	)
}

func collectTaskGCPProjects(tasks []v1alpha1.EvalStatus) map[string]string {
	var projects map[string]string
	for _, task := range tasks {
		if task.GCPProject == "" {
			continue
		}
		if projects == nil {
			projects = make(map[string]string)
		}
		projects[task.ID] = task.GCPProject
	}
	return projects
}

func collectTaskGKEClusters(tasks []v1alpha1.EvalStatus) map[string]string {
	var clusters map[string]string
	for _, task := range tasks {
		if task.GKECluster == "" {
			continue
		}
		if clusters == nil {
			clusters = make(map[string]string)
		}
		clusters[task.ID] = task.GKECluster
	}
	return clusters
}

func taskGCPProject(run *v1alpha1.Run, taskID string) string {
	if run == nil {
		return ""
	}
	for _, task := range run.Status.Evals {
		if task.ID == taskID {
			return task.GCPProject
		}
	}
	return ""
}

// validateTaskTimeoutSeconds validates that the task's timeoutSeconds is within the allowed range [1, 7200].
func validateTaskTimeoutSeconds(task v1alpha1.ManifestEval) error {
	if task.TimeoutSeconds != nil {
		if *task.TimeoutSeconds < v1alpha1.MinEvalTimeoutSeconds || *task.TimeoutSeconds > v1alpha1.MaxEvalTimeoutSeconds {
			return fmt.Errorf("invalid timeoutSeconds %d: must be between %d and %d", *task.TimeoutSeconds, v1alpha1.MinEvalTimeoutSeconds, v1alpha1.MaxEvalTimeoutSeconds)
		}
	}
	return nil
}

func (r *RunReconciler) initializeTaskStatus(ctx context.Context, task v1alpha1.ManifestEval, effRange *v1alpha1.SampleRange, planned int) v1alpha1.EvalStatus {
	cohort := task.Cohort
	if cohort == "" {
		cohort = v1alpha1.DefaultCohort
	}
	failTask := func(message string) v1alpha1.EvalStatus {
		return v1alpha1.EvalStatus{
			ID:             task.ID,
			Cohort:         cohort,
			EvalSet:        task.EvalSet,
			Phase:          v1alpha1.EvalPhaseFailed,
			Message:        message,
			SampleRange:    effRange,
			SamplesPlanned: planned,
		}
	}
	if err := discovery.ValidateEvalAgent(task); err != nil {
		return failTask(err.Error())
	}
	if len(task.Resources) > 0 && !isSandboxTask(task) {
		return failTask("resources not supported yet")
	}
	var taskResources *v1alpha1.EvalResources
	if isSandboxTask(task) {
		if err := validateTaskTimeoutSeconds(task); err != nil {
			return failTask(err.Error())
		}
		if err := discovery.ValidateEvalResources(task); err != nil {
			return failTask(err.Error())
		}
		if taskRequiresGCPProject(task) {
			if _, err := r.validateGCPProjectConfig(ctx); err != nil {
				return failTask(err.Error())
			}
		}
		if taskRequiresGKECluster(task) {
			if _, err := r.validateGKEClusterConfig(ctx); err != nil {
				return failTask(err.Error())
			}
		}
		taskResources = &v1alpha1.EvalResources{
			Limits: discovery.EvalResourceLimits(task),
		}
	}
	return v1alpha1.EvalStatus{
		ID:             task.ID,
		Cohort:         cohort,
		EvalSet:        task.EvalSet,
		Phase:          v1alpha1.EvalPhasePending,
		SampleRange:    effRange,
		SamplesPlanned: planned,
		Resources:      taskResources,
	}
}

func (r *RunReconciler) initializeTasksForRun(ctx context.Context, run *v1alpha1.Run, manifest *v1alpha1.Manifest) []v1alpha1.EvalStatus {
	spec := run.Spec
	explicitEvals := len(spec.Evals) > 0
	if !explicitEvals && spec.EvalSubset != nil && manifest != nil {
		if selectedIDs := r.selectStratifiedSubset(ctx, run, manifest); len(selectedIDs) > 0 {
			spec.Evals = selectedIDs
		}
	}
	statuses := r.initializeTasks(ctx, spec, manifest)
	if !explicitEvals {
		statuses = r.orderSeedPREvalsByAffinity(ctx, run, manifest, statuses)
	}
	return statuses
}

func indexManifestEvals(manifest *v1alpha1.Manifest) map[string]v1alpha1.ManifestEval {
	manifestMap := make(map[string]v1alpha1.ManifestEval)
	if manifest == nil {
		return manifestMap
	}
	for _, eval := range manifest.Evals {
		manifestMap[eval.ID] = eval
	}
	for _, set := range manifest.EvalSets {
		for _, eval := range set.Evals {
			if _, exists := manifestMap[eval.ID]; !exists {
				if eval.EvalSet == "" {
					eval.EvalSet = set.Name
				}
				manifestMap[eval.ID] = eval
			}
		}
	}
	return manifestMap
}

func (r *RunReconciler) orderSeedPREvalsByAffinity(
	ctx context.Context,
	run *v1alpha1.Run,
	manifest *v1alpha1.Manifest,
	evals []v1alpha1.EvalStatus,
) []v1alpha1.EvalStatus {
	if run == nil || manifest == nil || len(evals) <= 1 {
		return evals
	}
	rawPullRequestNumber := strings.TrimSpace(run.Labels[consumer.LabelPR])
	if rawPullRequestNumber == "" {
		return evals
	}

	manifestEvalsByID := indexManifestEvals(manifest)
	hasAffinitySignals := false
	for _, evalStatus := range evals {
		manifestEval, exists := manifestEvalsByID[evalStatus.ID]
		if !exists {
			continue
		}
		if len(manifestEval.Paths) > 0 || len(affinity.SpecPatterns(manifestEval.Spec)) > 0 {
			hasAffinitySignals = true
			break
		}
	}
	if !hasAffinitySignals {
		return evals
	}

	logger := log.FromContext(ctx)
	pullRequestNumber, err := strconv.Atoi(rawPullRequestNumber)
	if err != nil || pullRequestNumber <= 0 {
		logger.Info("unable to parse PR number for seed affinity ordering; keeping manifest order", "run", run.Name, "pr", rawPullRequestNumber)
		return evals
	}

	repoRef := resolveRunRepoRef(run)
	if repoRef.Owner == "" || repoRef.Name == "" || strings.ContainsAny(repoRef.Owner, ":/") || strings.ContainsAny(repoRef.Name, ":/") {
		logger.Info("unable to resolve repository for seed PR affinity ordering; keeping manifest order", "run", run.Name, "pr", pullRequestNumber)
		return evals
	}

	gitHubClient, err := r.getGitHubClient(ctx)
	if err != nil || gitHubClient == nil {
		logger.Info("GitHub client unavailable for seed PR affinity ordering; keeping manifest order",
			"run", run.Name, "repo", repoRef.Owner+"/"+repoRef.Name, "pr", pullRequestNumber, "error", err)
		return evals
	}

	prFiles, truncated, err := gitHubClient.ListPullRequestFiles(ctx, repoRef.Owner, repoRef.Name, pullRequestNumber)
	if err != nil {
		logger.Info("failed to list pull request files for seed PR affinity ordering; keeping manifest order",
			"run", run.Name, "repo", repoRef.Owner+"/"+repoRef.Name, "pr", pullRequestNumber, "error", err)
		return evals
	}
	changedFiles, _ := splitPullRequestFiles(prFiles)

	affinityByEvalID := make(map[string]string, len(evals))
	matchedCount := 0
	for _, evalStatus := range evals {
		manifestEval, exists := manifestEvalsByID[evalStatus.ID]
		if !exists {
			affinityByEvalID[evalStatus.ID] = v1alpha1.ComparisonEvalAffinityAlways
			continue
		}
		evalAffinity := affinity.DetermineAffinity(manifestEval.Paths, manifestEval.Spec, changedFiles, truncated, false)
		affinityByEvalID[evalStatus.ID] = evalAffinity
		if evalAffinity == v1alpha1.ComparisonEvalAffinityMatched {
			matchedCount++
		}
	}

	ordered := sortByAffinity(evals, func(evalStatus v1alpha1.EvalStatus) string {
		return affinityByEvalID[evalStatus.ID]
	})
	logger.Info("ordered seed PR run evals by affinity",
		"run", run.Name,
		"repo", repoRef.Owner+"/"+repoRef.Name,
		"pr", pullRequestNumber,
		"changedFiles", len(changedFiles),
		"truncated", truncated,
		"matchedEvals", matchedCount,
		"totalEvals", len(ordered))
	return ordered
}

func (r *RunReconciler) initializeTasks(ctx context.Context, spec v1alpha1.RunSpec, manifest *v1alpha1.Manifest) []v1alpha1.EvalStatus {
	var statuses []v1alpha1.EvalStatus
	manifestMap := indexManifestEvals(manifest)
	effRange := EffectiveSampleRange(spec)
	planned := computeSamplesPlanned(effRange, spec.Limit, 0)

	if len(spec.Evals) > 0 {
		for _, taskID := range spec.Evals {
			task, exists := manifestMap[taskID]
			if !exists {
				statuses = append(statuses, v1alpha1.EvalStatus{
					ID:             taskID,
					Cohort:         v1alpha1.DefaultCohort,
					Phase:          v1alpha1.EvalPhaseFailed,
					Message:        "task not found in manifest",
					SampleRange:    effRange,
					SamplesPlanned: planned,
				})
				continue
			}
			statuses = append(statuses, r.initializeTaskStatus(ctx, task, effRange, planned))
		}
	} else if manifest != nil {
		for _, task := range manifest.Evals {
			statuses = append(statuses, r.initializeTaskStatus(ctx, task, effRange, planned))
		}
	}
	return statuses
}

func (r *RunReconciler) reconcileRunning(ctx context.Context, req reconcile.Request, run *v1alpha1.Run) (ctrl.Result, error) {
	logger := log.FromContext(ctx)

	// 1. Check execution deadline
	if r.isExecutionDeadlineExceeded(run.Status.ExecutionDeadline) {
		teardown := r.cleanupExecutionDeadlineExceeded(ctx, run)
		err := r.updateRunStatus(ctx, req.NamespacedName, func(status *v1alpha1.RunStatus, generation int64) {
			recordBulkEvalSetPoolTeardowns(status, teardown)
			r.markDeadlineCutOff(status, generation, nil)
		})
		return ctrl.Result{}, err
	}

	// 2. Check if all tasks have reached a terminal phase
	allFinished := len(run.Status.Evals) > 0
	completedCount := 0
	skippedCount := 0
	for _, t := range run.Status.Evals {
		switch t.Phase {
		case v1alpha1.EvalPhaseCompleted:
			completedCount++
		case v1alpha1.EvalPhaseSkipped:
			skippedCount++
		case v1alpha1.EvalPhaseFailed:
			// failed
		default:
			allFinished = false
		}
		if !allFinished {
			break
		}
	}
	if allFinished {
		var suiteEstimate *v1alpha1.SuiteEstimateStatus
		if completedCount > 0 {
			var completionManifest *v1alpha1.Manifest
			if run.Spec.EvalSubset != nil || len(run.Spec.Evals) > 0 || (run.Status.Discovery != nil && run.Status.Discovery.EvalCount > len(run.Status.Evals)) {
				manifest, manifestLoadErr := r.getOrLoadManifest(ctx, run)
				if manifestLoadErr != nil {
					logger.V(1).Info("manifest unavailable on run completion; falling back to history/discovery for suite estimate", "run", run.Name, "error", manifestLoadErr)
				} else {
					completionManifest = manifest
				}
			}
			suiteEstimate = r.computeRunSuiteEstimateStatus(ctx, run, completionManifest, run.Status.Evals)
		}
		r.evictCachedManifest(run.Namespace + "/" + run.Name)
		teardownStartedAt := r.now()
		deleteErr := r.deleteAllSandboxesForRun(ctx, run.Namespace, run.Name)
		if deleteErr != nil {
			logger.Error(deleteErr, "failed to delete sandboxes on run completion", "run", run.Name)
		}
		gcpDeleteErr := r.deleteAllGCPProjectsForRun(ctx, run)
		if gcpDeleteErr != nil {
			logger.Error(gcpDeleteErr, "failed to delete gcp projects on run completion", "run", run.Name)
		}
		teardown := bulkTeardownResult{
			startedAt:  teardownStartedAt,
			finishedAt: r.now(),
			failed:     deleteErr != nil || gcpDeleteErr != nil,
		}
		if completedCount > 0 {
			logger.Info("Tasks finished with at least one completed; marking Run as Completed", "run", run.Name, "completed", completedCount)
			err := r.updateRunStatus(ctx, req.NamespacedName, func(status *v1alpha1.RunStatus, gen int64) {
				status.Phase = v1alpha1.RunPhaseCompleted
				recordBulkEvalSetPoolTeardowns(status, teardown)
				clearEvalSetPoolSandboxes(status)
				if status.Artifacts == "" {
					if prefix := r.artifactPrefix(run.Spec.Repo.Commit); prefix != "" {
						status.Artifacts = prefix
					}
				}
				status.Summary = ComputeRunSummary(status.Evals)
				if status.Summary != nil {
					status.Summary.SuiteEstimate = suiteEstimate
				}
			})
			return ctrl.Result{}, err
		}
		// Superseded Runs complete cleanly rather than Failing even if an
		// in-flight eval failed while remaining evals were skipped.
		if skippedCount == len(run.Status.Evals) || isRunSuperseded(run) {
			msg := fmt.Sprintf("all %d tasks skipped", len(run.Status.Evals))
			if isRunSuperseded(run) && run.Status.Message != "" {
				msg = run.Status.Message
			}
			logger.Info("All tasks skipped or run superseded; marking Run as Completed", "run", run.Name, "message", msg)
			err := r.updateRunStatus(ctx, req.NamespacedName, func(status *v1alpha1.RunStatus, gen int64) {
				status.Phase = v1alpha1.RunPhaseCompleted
				recordBulkEvalSetPoolTeardowns(status, teardown)
				clearEvalSetPoolSandboxes(status)
				status.Message = msg
				if status.Artifacts == "" {
					if prefix := r.artifactPrefix(run.Spec.Repo.Commit); prefix != "" {
						status.Artifacts = prefix
					}
				}
				status.Summary = ComputeRunSummary(status.Evals)
			})
			return ctrl.Result{}, err
		}
		msg := fmt.Sprintf("all %d tasks failed", len(run.Status.Evals))
		logger.Info("All tasks failed; marking Run as Failed", "run", run.Name, "message", msg)
		err := r.updateRunStatus(ctx, req.NamespacedName, func(status *v1alpha1.RunStatus, gen int64) {
			status.Phase = v1alpha1.RunPhaseFailed
			recordBulkEvalSetPoolTeardowns(status, teardown)
			clearEvalSetPoolSandboxes(status)
			status.Message = msg
			status.Summary = ComputeRunSummary(status.Evals)
		})
		return ctrl.Result{}, err
	}

	// Load manifest via in-memory cache or sink URI
	manifest, manifestErr := r.getOrLoadManifest(ctx, run)
	if manifestErr != nil {
		if errors.Is(manifestErr, ErrTransient) {
			logger.Info("Transient error loading manifest; requeuing and keeping task sandboxes", "run", run.Name, "error", manifestErr)
			if updateErr := r.updateRunStatus(ctx, req.NamespacedName, func(status *v1alpha1.RunStatus, gen int64) {
				status.Message = fmt.Sprintf("reloading manifest: %v", manifestErr)
			}); updateErr != nil {
				return ctrl.Result{}, updateErr
			}
			return ctrl.Result{RequeueAfter: 2 * time.Second}, nil
		}
		if errors.Is(manifestErr, ErrNeedsRediscovery) {
			logger.Info("Manifest missing or non-durable sink; resetting to Pending to re-discover", "run", run.Name, "error", manifestErr)
			r.evictCachedManifest(run.Namespace + "/" + run.Name)
			if err := r.deleteAllSandboxesForRun(ctx, run.Namespace, run.Name); err != nil {
				logger.Error(err, "failed to delete sandboxes on rediscovery reset", "run", run.Name)
			}
			// Reset deadline and phase to Pending
			updateErr := r.updateRunStatus(ctx, req.NamespacedName, func(status *v1alpha1.RunStatus, gen int64) {
				status.Phase = v1alpha1.RunPhasePending
				status.DiscoveryDeadline = nil
				status.Discovery = nil
				status.Prebuilds = nil
				status.EvalSetPools = nil
				status.Evals = nil
				status.Summary = nil
				status.Message = "Manifest missing; re-discovering"
				meta.SetStatusCondition(&status.Conditions, metav1.Condition{
					Type:               v1alpha1.ConditionTypeDiscovered,
					Status:             metav1.ConditionFalse,
					Reason:             "Rediscovering",
					Message:            "Manifest missing; re-discovering",
					ObservedGeneration: gen,
				})
			})
			if updateErr != nil {
				return ctrl.Result{}, updateErr
			}
			return ctrl.Result{Requeue: true}, nil
		}
		if errors.Is(manifestErr, ErrHashDrift) {
			logger.Error(manifestErr, "Manifest hash drift detected; keeping phase", "run", run.Name)
			if updateErr := r.updateRunStatus(ctx, req.NamespacedName, func(status *v1alpha1.RunStatus, gen int64) {
				status.Message = manifestErr.Error()
			}); updateErr != nil {
				return ctrl.Result{}, updateErr
			}
			return ctrl.Result{}, nil
		}
		return r.failRun(ctx, run, nil, fmt.Sprintf("failed to load manifest: %v", manifestErr))
	}

	if len(run.Status.Evals) == 0 && manifest != nil {
		initialTasks := r.initializeTasksForRun(ctx, run, manifest)
		initialPrebuilds := initializePrebuilds(initialTasks, manifest)
		err := r.updateRunStatus(ctx, req.NamespacedName, func(status *v1alpha1.RunStatus, gen int64) {
			status.Prebuilds = initialPrebuilds
			status.Evals = initialTasks
			status.Summary = ComputeRunSummary(status.Evals)
		})
		if err != nil {
			return ctrl.Result{}, err
		}
		run.Status.Prebuilds = initialPrebuilds
		run.Status.Evals = initialTasks
		run.Status.Summary = ComputeRunSummary(initialTasks)
	} else if len(run.Status.Prebuilds) == 0 && manifest != nil {
		if initialPrebuilds := initializePrebuilds(run.Status.Evals, manifest); len(initialPrebuilds) > 0 {
			err := r.updateRunStatus(ctx, req.NamespacedName, func(status *v1alpha1.RunStatus, gen int64) {
				status.Prebuilds = initialPrebuilds
			})
			if err != nil {
				return ctrl.Result{}, err
			}
			run.Status.Prebuilds = initialPrebuilds
		}
	}

	// Once Superseded=True is persisted, evaluateRunSupersession stays in drain
	// mode without re-listing branch Runs or Comparisons unless an active
	// prebuild with an input hash still needs cancellation checking.
	supersede, supersedeErr := r.evaluateRunSupersession(ctx, run)
	if supersedeErr != nil {
		return ctrl.Result{}, supersedeErr
	}
	if supersede.state == supersedeDrain {
		hasPending := slices.ContainsFunc(run.Status.Evals, func(eval v1alpha1.EvalStatus) bool {
			return eval.Phase == v1alpha1.EvalPhasePending
		})
		if !isRunSuperseded(run) || hasPending {
			statusNow := metav1.NewTime(r.now())
			logger.Info("Draining branch baseline Run superseded by newer commit",
				"run", run.Name, "supersedingRun", supersede.supersedingRun)
			if updateErr := r.updateRunStatus(ctx, req.NamespacedName, func(status *v1alpha1.RunStatus, generation int64) {
				applySupersededToRunStatus(status, generation, supersede.supersedingRun, statusNow)
			}); updateErr != nil {
				return ctrl.Result{}, updateErr
			}
			applySupersededToRunStatus(&run.Status, run.Generation, supersede.supersedingRun, statusNow)
		}
		if !slices.ContainsFunc(run.Status.Evals, func(eval v1alpha1.EvalStatus) bool {
			return eval.Phase == v1alpha1.EvalPhasePending || eval.Phase == v1alpha1.EvalPhaseRunning
		}) {
			return ctrl.Result{Requeue: true}, nil
		}
	}

	// Draining Runs have no remaining Pending evals, so skip staging verify
	// inputs and starting new prebuilds while in-flight evals finish.
	if supersede.state != supersedeDrain && !r.isExecutionDeadlineExceeded(run.Status.ExecutionDeadline) {
		stagingReady, stagingResult, stagingErr := r.ensureRunVerifyStaging(ctx, run, manifest)
		if stagingErr != nil {
			return ctrl.Result{}, stagingErr
		}
		if !stagingReady {
			return stagingResult, nil
		}
	}

	var reconcileErrs []error

	prebuildResult, err := r.reconcilePrebuilds(ctx, req, run, manifest, supersede.supersededPrebuilds, supersede.state == supersedeDrain)
	if err != nil {
		return ctrl.Result{}, err
	}
	if prebuildResult.err != nil {
		reconcileErrs = append(reconcileErrs, prebuildResult.err)
	}

	evalSetPlan := buildEvalSetPlan(manifest)
	drainPools := supersede.state != supersedeNone || isRunSuperseded(run)
	taskSetResult, err := r.reconcileExistingEvalSetPools(ctx, req, run, evalSetPlan, drainPools)
	if err != nil {
		return ctrl.Result{}, err
	}
	if taskSetResult.err != nil {
		reconcileErrs = append(reconcileErrs, taskSetResult.err)
	}
	if taskSetResult.deadlineExceeded {
		teardown := r.cleanupExecutionDeadlineExceeded(ctx, run)
		if !taskSetResult.hasStatusUpdates {
			if updateErr := r.updateRunStatus(ctx, req.NamespacedName, func(status *v1alpha1.RunStatus, generation int64) {
				recordBulkEvalSetPoolTeardowns(status, teardown)
				r.markDeadlineCutOff(status, generation, nil)
			}); updateErr != nil {
				return ctrl.Result{}, updateErr
			}
		}
		return ctrl.Result{}, nil
	}

	// List current task sandboxes in sandbox namespace
	var sandboxList sandboxv1beta1.SandboxList
	if err := r.List(ctx, &sandboxList, client.InNamespace(r.sandboxNamespace()), client.MatchingLabels{
		discovery.LabelRunName:      run.Name,
		discovery.LabelRunNamespace: run.Namespace,
		discovery.LabelRole:         discovery.RoleSample,
	}); err != nil {
		return ctrl.Result{}, err
	}

	sandboxesByTask := make(map[string]sandboxv1beta1.Sandbox)
	for _, sb := range sandboxList.Items {
		taskID := sb.Annotations[discovery.AnnotationEvalID]
		if taskID != "" {
			sandboxesByTask[taskID] = sb
		}
	}

	// Clean up lingering sandboxes for tasks already in a terminal phase (e.g. from a crash before sandbox deletion)
	for _, t := range run.Status.Evals {
		if t.Phase == v1alpha1.EvalPhaseCompleted || t.Phase == v1alpha1.EvalPhaseFailed || t.Phase == v1alpha1.EvalPhaseSkipped {
			if sb, ok := sandboxesByTask[t.ID]; ok {
				sbKey := types.NamespacedName{Namespace: sb.Namespace, Name: sb.Name}
				if err := r.Delete(ctx, &sb); err != nil && !apierrors.IsNotFound(err) {
					logger.Error(err, "failed to delete lingering task sandbox", "task", t.ID)
				}
				r.cleanupTaskAuthToken(ctx, run.Namespace, run.Name, t.ID, sbKey)
				delete(sandboxesByTask, t.ID)
			}
		}
	}

	// Count active running standalone tasks (pooled taskSet tasks are accounted for by activeWarmSandboxCount).
	runningStandaloneCount := 0
	standaloneTasks := run.Status.Evals
	if evalSetPlan.hasPooledTasks() {
		standaloneTasks = make([]v1alpha1.EvalStatus, 0, len(run.Status.Evals))
		for _, t := range run.Status.Evals {
			if evalSetPlan.isPooledTask(t.ID) {
				continue
			}
			standaloneTasks = append(standaloneTasks, t)
			if t.Phase == v1alpha1.EvalPhaseRunning {
				runningStandaloneCount++
			}
		}
	} else {
		for _, t := range run.Status.Evals {
			if t.Phase == v1alpha1.EvalPhaseRunning {
				runningStandaloneCount++
			}
		}
	}

	// Start pending standalone evals and boot warm evalSet sandboxes up to MaxParallelEvals
	// (capped cluster-wide by GlobalMaxParallelEvals, and by MaxParallelKindSandboxes for
	// kind-cluster sandboxes).
	availableSlots := r.maxParallelEvals() - runningStandaloneCount - taskSetResult.activeWarmSandboxCount
	if supersede.state != supersedeNone || isRunSuperseded(run) {
		availableSlots = 0
	}
	waitingForOldSandbox := prebuildResult.waitingForOldSandbox
	releaseGlobalEvalSlots := func() {}
	if availableSlots > 0 {
		if globalMax := r.globalMaxParallelEvals(); globalMax > 0 {
			if pendingCount := countPendingEvals(run.Status.Evals); pendingCount == 0 {
				availableSlots = 0
			} else {
				grantedSlots, activeEvalSandboxes, release, reserveErr := r.reserveGlobalEvalSlots(ctx, min(availableSlots, pendingCount), globalMax)
				if reserveErr != nil {
					return ctrl.Result{}, reserveErr
				}
				releaseGlobalEvalSlots = release
				defer releaseGlobalEvalSlots()
				availableSlots = grantedSlots
				if availableSlots == 0 {
					logger.V(1).Info("Deferring eval sandbox launch; globalMaxParallelEvals limit reached",
						"run", run.Name, "activeEvalSandboxes", activeEvalSandboxes, "globalMaxParallelEvals", globalMax)
				}
			}
		}
	}
	releaseGlobalKindSlots := func() {}
	if availableSlots > 0 {
		availableKindSlots := availableSlots
		if maxKindSandboxes := r.maxParallelKindSandboxes(); maxKindSandboxes > 0 {
			grantedKindSlots, release, reserveErr := r.reserveRankedKindEvalSlots(ctx, run, evalSetPlan, availableSlots, maxKindSandboxes)
			if reserveErr != nil {
				return ctrl.Result{}, reserveErr
			}
			releaseGlobalKindSlots = release
			defer releaseGlobalKindSlots()
			availableKindSlots = grantedKindSlots
		}

		allocations := r.planSlotAllocations(run, evalSetPlan, availableSlots, availableKindSlots)
		if len(allocations.taskSetBootOrder) > 0 {
			if bootErr := r.bootEvalSetSandboxes(ctx, req, run, evalSetPlan, allocations.taskSetBootOrder, &taskSetResult); bootErr != nil {
				return ctrl.Result{}, bootErr
			}
		}
		if allocations.standaloneSlots > 0 {
			pendingObservations, err := r.observePendingTasks(ctx, run, standaloneTasks, sandboxesByTask)
			if err != nil {
				return ctrl.Result{}, err
			}
			prebuildPhases := prebuildPhaseByName(run.Status.Prebuilds)
			requiredPrebuildsByEval := evalSetPlan.requiredPrebuildsByEvalID
			candidateStandaloneTasks := standaloneTasks
			if allocations.standaloneKindSlots < allocations.standaloneSlots {
				candidateStandaloneTasks = capPendingKindTasks(standaloneTasks, evalSetPlan.manifestTasksByID, requiredPrebuildsByEval, prebuildPhases, allocations.standaloneKindSlots)
			}
			pendingDecisions := decidePendingTasks(
				candidateStandaloneTasks,
				pendingObservations,
				allocations.standaloneSlots,
				r.InstanceID,
				requiredPrebuildsByEval,
				prebuildPhases,
			)

			var startOutcomes map[string]pendingTaskStartOutcome
			waitingForOldTaskSandbox := false
			waitingForOldTaskSandbox, startOutcomes = r.executePendingTaskDecisions(ctx, run, manifest, evalSetPlan.imageCatalog, pendingDecisions, sandboxesByTask)
			waitingForOldSandbox = waitingForOldSandbox || waitingForOldTaskSandbox
			if len(startOutcomes) > 0 {
				statusNow := metav1.NewTime(r.now())
				err := r.updateRunStatus(ctx, req.NamespacedName, func(status *v1alpha1.RunStatus, generation int64) {
					applyPendingTaskStartOutcomes(status, startOutcomes, statusNow)
				})
				if err != nil {
					for taskID, outcome := range startOutcomes {
						if outcome.createdGCPProject || outcome.leasedGCPProject {
							r.cleanupTaskGCPProject(ctx, run.Name, taskID, outcome.gcpProject)
						}
						if outcome.leasedGKECluster {
							r.cleanupTaskGKECluster(ctx, run.Name, taskID, outcome.gkeCluster)
						}
						if (outcome.leasedGCPProject || outcome.leasedGKECluster) && outcome.createdSandbox != nil {
							if deleteErr := r.Delete(ctx, outcome.createdSandbox); deleteErr != nil && !apierrors.IsNotFound(deleteErr) {
								logger.Error(deleteErr, "failed to clean up pooled-resource sandbox after status update failure", "task", taskID, "sandbox", outcome.createdSandbox.Name)
							}
							sandboxKey := types.NamespacedName{Namespace: outcome.createdSandbox.Namespace, Name: outcome.createdSandbox.Name}
							r.cleanupAuthToken(ctx, run.Namespace, run.Name, sandboxKey)
						}
					}
					return ctrl.Result{}, err
				}
				applyPendingTaskStartOutcomes(&run.Status, startOutcomes, statusNow)
				if !hasStartedPendingTask(startOutcomes) {
					return ctrl.Result{Requeue: true}, nil
				}
			}
		}
	}
	releaseGlobalKindSlots()
	releaseGlobalEvalSlots()

	// Check running standalone tasks concurrently: observe, bind service portal, decide, and advance async tasks.
	now := r.now()
	gracePeriod := r.evalGracePeriod()
	maxMessageBytes := r.maxMessageBytes()

	type standaloneTaskOutcome struct {
		task                        v1alpha1.EvalStatus
		observedSandbox             *sandboxv1beta1.Sandbox
		decision                    *runningTaskDecision
		asyncResult                 *taskExecutionResult
		pollingAsync                bool
		servicePortalTokenExpiresAt time.Time
		reconcileErr                error
	}

	var runningStandaloneTasks []v1alpha1.EvalStatus
	for _, task := range run.Status.Evals {
		if task.Phase != v1alpha1.EvalPhaseRunning || evalSetPlan.isPooledTask(task.ID) {
			continue
		}
		runningStandaloneTasks = append(runningStandaloneTasks, task)
	}

	standaloneOutcomes := make([]standaloneTaskOutcome, len(runningStandaloneTasks))
	var standaloneWaitGroup sync.WaitGroup
	for i, task := range runningStandaloneTasks {
		standaloneWaitGroup.Add(1)
		go func(index int, targetTask v1alpha1.EvalStatus) {
			defer standaloneWaitGroup.Done()
			outcome := standaloneTaskOutcome{task: targetTask}
			requiredOAuthSecretNames := taskRequiredServicePortalOAuthSecretNames(findManifestTask(manifest, targetTask.ID))
			observation, observeErr := r.observeRunningTask(ctx, run, targetTask, requiredOAuthSecretNames, sandboxesByTask, now, gracePeriod)
			if observeErr != nil {
				outcome.reconcileErr = fmt.Errorf("observe task %q: %w", targetTask.ID, observeErr)
				standaloneOutcomes[index] = outcome
				return
			}
			outcome.observedSandbox = observation.sandbox
			outcome.servicePortalTokenExpiresAt = observation.servicePortalTokenExpiresAt

			decision := decideRunningTask(targetTask, observation, now, gracePeriod, maxMessageBytes)
			if decision.action == runningTaskActionBindServicePortal {
				var bindErr error
				decision, bindErr = r.bindAndDecideRunningTask(ctx, run, manifest, targetTask, observation, now, gracePeriod, maxMessageBytes)
				if bindErr != nil {
					outcome.reconcileErr = bindErr
					outcome.decision = &decision
					standaloneOutcomes[index] = outcome
					return
				}
			}
			if !decision.servicePortalTokenExpiresAt.IsZero() {
				outcome.servicePortalTokenExpiresAt = decision.servicePortalTokenExpiresAt
			}
			if decision.cleansUpSandbox() {
				outcome.servicePortalTokenExpiresAt = time.Time{}
			}
			newlyBoundPodUID := decision.servicePortalBoundPodUID

			if decision.action == runningTaskActionExecute {
				manifestTask := findManifestTask(manifest, targetTask.ID)
				var asyncDecision *runningTaskDecision
				var asyncResult *taskExecutionResult
				handledAsync := false
				if isCommandOnlySandboxTask(manifestTask) {
					handledAsync = true
					asyncDecision, asyncResult = r.reconcileAsyncSandboxTask(ctx, run, targetTask, *manifestTask, decision.sandbox, decision.pod, maxMessageBytes)
				} else if isInspectEvalTask(manifestTask) {
					handledAsync = true
					asyncDecision, asyncResult = r.reconcileAsyncInspectTask(ctx, run, targetTask, *manifestTask, decision.sandbox, decision.pod, maxMessageBytes)
				} else if isAgentSandboxTask(manifestTask) {
					handledAsync = true
					asyncDecision, asyncResult = r.reconcileAgentSessionTask(ctx, run, targetTask, *manifestTask, decision.sandbox, decision.pod, maxMessageBytes)
				}
				if handledAsync {
					if asyncResult != nil {
						outcome.asyncResult = asyncResult
						outcome.servicePortalTokenExpiresAt = time.Time{}
						standaloneOutcomes[index] = outcome
						return
					}
					if asyncDecision == nil {
						outcome.pollingAsync = true
						if newlyBoundPodUID != "" {
							outcome.decision = &runningTaskDecision{
								action:                   runningTaskActionWait,
								servicePortalBoundPodUID: newlyBoundPodUID,
							}
						}
						standaloneOutcomes[index] = outcome
						return
					}
					if !asyncDecision.cleansUpSandbox() {
						if newlyBoundPodUID != "" {
							asyncDecision.servicePortalBoundPodUID = newlyBoundPodUID
						}
					} else {
						outcome.servicePortalTokenExpiresAt = time.Time{}
					}
					outcome.decision = asyncDecision
					standaloneOutcomes[index] = outcome
					return
				}
			}

			outcome.decision = &decision
			standaloneOutcomes[index] = outcome
		}(i, task)
	}
	standaloneWaitGroup.Wait()

	decisions := make(map[string]runningTaskDecision, len(standaloneOutcomes))
	var readyTasks []readyTaskItem
	var asyncTaskResults map[string]taskExecutionResult
	hasStatusUpdates, needsImmediateRequeue, waitingInGracePeriod, waitingForPod, pollingAsync := false, false, false, false, false
	var minGraceRemaining time.Duration
	earliestTokenExpiresAt := taskSetResult.earliestTokenExpiresAt
	for _, outcome := range standaloneOutcomes {
		if outcome.observedSandbox != nil {
			if _, exists := sandboxesByTask[outcome.task.ID]; !exists {
				sandboxesByTask[outcome.task.ID] = *outcome.observedSandbox
			}
		}
		if outcome.reconcileErr != nil {
			reconcileErrs = append(reconcileErrs, outcome.reconcileErr)
		}
		if outcome.pollingAsync {
			pollingAsync = true
		}
		if !outcome.servicePortalTokenExpiresAt.IsZero() &&
			(earliestTokenExpiresAt.IsZero() || outcome.servicePortalTokenExpiresAt.Before(earliestTokenExpiresAt)) {
			earliestTokenExpiresAt = outcome.servicePortalTokenExpiresAt
		}
		if outcome.asyncResult != nil {
			if asyncTaskResults == nil {
				asyncTaskResults = make(map[string]taskExecutionResult)
			}
			asyncTaskResults[outcome.task.ID] = *outcome.asyncResult
			continue
		}
		if outcome.decision == nil {
			continue
		}
		decision := *outcome.decision
		decisions[outcome.task.ID] = decision
		switch decision.action {
		case runningTaskActionWait:
			if decision.servicePortalBoundPodUID != "" {
				hasStatusUpdates = true
			}
			if decision.graceRemaining > 0 {
				logger.V(1).Info("Task sandbox not yet visible in cache; waiting within grace period", "task", outcome.task.ID)
				waitingInGracePeriod = true
				if minGraceRemaining == 0 || decision.graceRemaining < minGraceRemaining {
					minGraceRemaining = decision.graceRemaining
				}
			} else if !outcome.pollingAsync {
				waitingForPod = true
			}
		case runningTaskActionExecute:
			if decision.servicePortalBoundPodUID != "" {
				hasStatusUpdates = true
			}
			readyTasks = append(readyTasks, readyTaskItem{
				task:    outcome.task,
				sandbox: *decision.sandbox,
				pod:     *decision.pod,
			})
		case runningTaskActionRecordExecution:
			hasStatusUpdates = true
			needsImmediateRequeue = true
		case runningTaskActionRecordSession:
			hasStatusUpdates = true
			pollingAsync = true
		case runningTaskActionUpdateProgress:
			hasStatusUpdates = true
			pollingAsync = true
		case runningTaskActionRescue:
			logger.Info("restart rescue", "task", outcome.task.ID, "run", run.Name, "samples", rescuedSampleCount(outcome.task, decision.rescued))
			hasStatusUpdates = true
			needsImmediateRequeue = true
		case runningTaskActionRestart:
			oldSandbox := ""
			if decision.sandbox != nil {
				oldSandbox = decision.sandbox.Name
			}
			logger.Info("restarting task in fresh sandbox", "task", outcome.task.ID, "run", run.Name, "oldSandbox", oldSandbox, "reason", decision.restartReason)
			hasStatusUpdates = true
			needsImmediateRequeue = true
		case runningTaskActionFail:
			hasStatusUpdates = true
			needsImmediateRequeue = true
		}
	}

	if hasStatusUpdates {
		gcpProjectsByTask := collectTaskGCPProjects(run.Status.Evals)
		gkeClustersByTask := collectTaskGKEClusters(run.Status.Evals)
		statusNow := metav1.NewTime(r.now())
		err := r.updateRunStatus(ctx, req.NamespacedName, func(status *v1alpha1.RunStatus, generation int64) {
			applyRunningTaskDecisions(status, decisions, statusNow)
		})
		if err != nil {
			return ctrl.Result{}, err
		}
		applyRunningTaskDecisions(&run.Status, decisions, statusNow)
		r.cleanupDecidedTaskSandboxes(ctx, run, decisions, sandboxesByTask, gcpProjectsByTask, gkeClustersByTask)
	}

	if len(readyTasks) == 0 && len(asyncTaskResults) == 0 {
		if len(reconcileErrs) > 0 {
			return ctrl.Result{}, errors.Join(reconcileErrs...)
		}
		if needsImmediateRequeue || prebuildResult.hasStatusUpdates || taskSetResult.hasStatusUpdates || taskSetResult.stateChanged {
			return ctrl.Result{Requeue: true}, nil
		}
		if waitingForOldSandbox {
			return ctrl.Result{RequeueAfter: 500 * time.Millisecond}, nil
		}
		combinedWaitingInGracePeriod := waitingInGracePeriod || prebuildResult.waitingInGracePeriod || taskSetResult.waitingInGracePeriod
		combinedWaitingForPod := waitingForPod || prebuildResult.waitingForPod || taskSetResult.waitingForPod
		combinedPollingAsync := pollingAsync || prebuildResult.pollingAsync || taskSetResult.pollingAsync
		combinedMinGraceRemaining := minGraceRemaining
		if prebuildResult.minGraceRemaining > 0 && (combinedMinGraceRemaining == 0 || prebuildResult.minGraceRemaining < combinedMinGraceRemaining) {
			combinedMinGraceRemaining = prebuildResult.minGraceRemaining
		}
		if taskSetResult.minGraceRemaining > 0 && (combinedMinGraceRemaining == 0 || taskSetResult.minGraceRemaining < combinedMinGraceRemaining) {
			combinedMinGraceRemaining = taskSetResult.minGraceRemaining
		}
		var requeueAfter time.Duration
		if combinedPollingAsync && !combinedWaitingInGracePeriod && !combinedWaitingForPod {
			requeueAfter = r.pollProgressInterval()
		} else {
			requeueAfter = 1 * time.Second
			if combinedWaitingInGracePeriod && combinedMinGraceRemaining > 0 && combinedMinGraceRemaining < requeueAfter {
				requeueAfter = combinedMinGraceRemaining
			}
			if combinedPollingAsync && r.pollProgressInterval() < requeueAfter {
				requeueAfter = r.pollProgressInterval()
			}
		}
		if r.ServicePortalClient != nil {
			if refreshDelay, ok := servicePortalTokenRefreshDelay(earliestTokenExpiresAt, r.now(), r.servicePortalTokenRefreshLeadTime()); ok && refreshDelay < requeueAfter {
				requeueAfter = refreshDelay
			}
		}
		return ctrl.Result{RequeueAfter: requeueAfter}, nil
	}

	// Execute ready tasks, decide outcomes, and apply status updates before cleanup.
	taskResults := asyncTaskResults
	if len(readyTasks) > 0 {
		syncResults := r.executeReadyTasks(ctx, run, readyTasks)
		for taskID, result := range taskResults {
			syncResults[taskID] = result
		}
		taskResults = syncResults
	}
	executionDecisions := decideExecutionResults(run.Status.Evals, taskResults)
	deadlineExceeded := r.isExecutionDeadlineExceeded(run.Status.ExecutionDeadline)

	if err := r.applyExecutionResultStatus(ctx, req.NamespacedName, run, manifest, executionDecisions, taskResults, deadlineExceeded); err != nil {
		return ctrl.Result{}, err
	}
	if deadlineExceeded {
		r.cleanupExecutionDeadlineExceeded(ctx, run)
		return ctrl.Result{}, nil
	}
	r.cleanupExecutedTaskSandboxes(ctx, run, executionDecisions, sandboxesByTask)

	if len(reconcileErrs) > 0 {
		return ctrl.Result{}, errors.Join(reconcileErrs...)
	}

	return ctrl.Result{Requeue: true}, nil
}

type pendingTaskAction string

const (
	pendingTaskActionWait             pendingTaskAction = "wait"
	pendingTaskActionDeleteOldSandbox pendingTaskAction = "delete-old-sandbox"
	pendingTaskActionStart            pendingTaskAction = "start"
)

type pendingTaskObservation struct {
	sandbox     *sandboxv1beta1.Sandbox
	existingPod bool
}

type pendingTaskDecision struct {
	task    v1alpha1.EvalStatus
	action  pendingTaskAction
	sandbox *sandboxv1beta1.Sandbox
}

type pendingTaskStartOutcome struct {
	started            bool
	waiting            bool
	expectedRestarts   int
	failureMessage     string
	sandboxOnly        bool
	timeoutSeconds     int
	resources          *v1alpha1.EvalResources
	gcpProject         string
	gcpProjectNumber   string
	createdGCPProject  bool
	leasedGCPProject   bool
	gkeCluster         string
	gkeClusterEndpoint string
	leasedGKECluster   bool
	createdSandbox     *sandboxv1beta1.Sandbox
}

func (r *RunReconciler) observePendingTasks(
	ctx context.Context,
	run *v1alpha1.Run,
	tasks []v1alpha1.EvalStatus,
	sandboxesByTask map[string]sandboxv1beta1.Sandbox,
) (map[string]pendingTaskObservation, error) {
	observations := make(map[string]pendingTaskObservation)
	for _, task := range tasks {
		if task.Phase != v1alpha1.EvalPhasePending {
			continue
		}
		observation, err := r.observePendingTask(ctx, run, task, sandboxesByTask)
		if err != nil {
			return nil, err
		}
		observations[task.ID] = observation
	}
	return observations, nil
}

func (r *RunReconciler) observePendingTask(
	ctx context.Context,
	run *v1alpha1.Run,
	task v1alpha1.EvalStatus,
	sandboxesByTask map[string]sandboxv1beta1.Sandbox,
) (pendingTaskObservation, error) {
	if existingSandbox, exists := sandboxesByTask[task.ID]; exists {
		sandboxCopy := existingSandbox
		return pendingTaskObservation{sandbox: &sandboxCopy}, nil
	}
	// Check if a terminating pod with the same name still exists from an earlier attempt.
	sandboxName := discovery.EvalSandboxNameForRun(run.Name, task.ID)
	podKey := types.NamespacedName{Namespace: r.sandboxNamespace(), Name: sandboxName}
	var existingPod corev1.Pod
	if err := r.Get(ctx, podKey, &existingPod); err != nil {
		if apierrors.IsNotFound(err) {
			return pendingTaskObservation{}, nil
		}
		return pendingTaskObservation{}, err
	}
	return pendingTaskObservation{existingPod: true}, nil
}

func decidePendingTasks(
	tasks []v1alpha1.EvalStatus,
	observations map[string]pendingTaskObservation,
	availableSlots int,
	controllerInstance string,
	prebuildsByEval map[string][]string,
	prebuildPhases map[string]v1alpha1.PrebuildPhase,
) []pendingTaskDecision {
	if availableSlots <= 0 {
		return nil
	}
	remainingSlots := availableSlots
	var decisions []pendingTaskDecision
	for _, task := range tasks {
		if task.Phase != v1alpha1.EvalPhasePending {
			continue
		}
		if requiredPrebuilds := prebuildsByEval[task.ID]; len(requiredPrebuilds) > 0 {
			if !arePrebuildsReady(requiredPrebuilds, prebuildPhases) {
				continue
			}
		}
		if remainingSlots <= 0 {
			break
		}
		observation := observations[task.ID]
		if observation.sandbox != nil {
			if isOldTaskSandbox(observation.sandbox, controllerInstance, task.Restarts) {
				decisions = append(decisions, pendingTaskDecision{
					task:    task,
					action:  pendingTaskActionDeleteOldSandbox,
					sandbox: observation.sandbox,
				})
				continue
			}
			// Sandbox belongs to this process instance for the current attempt (e.g. status write after Create failed on previous reconcile).
			// Allow start to proceed; Create will tolerate AlreadyExists and status write will record Running.
		} else if observation.existingPod {
			decisions = append(decisions, pendingTaskDecision{
				task:   task,
				action: pendingTaskActionWait,
			})
			continue
		}
		decisions = append(decisions, pendingTaskDecision{
			task:   task,
			action: pendingTaskActionStart,
		})
		remainingSlots--
	}
	return decisions
}

func (r *RunReconciler) executePendingTaskDecisions(
	ctx context.Context,
	run *v1alpha1.Run,
	manifest *v1alpha1.Manifest,
	imageCatalog *manifestImageCatalog,
	decisions []pendingTaskDecision,
	sandboxesByTask map[string]sandboxv1beta1.Sandbox,
) (bool, map[string]pendingTaskStartOutcome) {
	logger := log.FromContext(ctx)
	waitingForOldSandbox := false

	for _, decision := range decisions {
		switch decision.action {
		case pendingTaskActionDeleteOldSandbox:
			existingSandbox := decision.sandbox
			sandboxKey := types.NamespacedName{Namespace: existingSandbox.Namespace, Name: existingSandbox.Name}
			if err := r.Delete(ctx, existingSandbox); err != nil && !apierrors.IsNotFound(err) {
				logger.Error(err, "failed to delete old task sandbox for pending task", "task", decision.task.ID)
			}
			r.cleanupTaskAuthToken(ctx, run.Namespace, run.Name, decision.task.ID, sandboxKey)
			delete(sandboxesByTask, decision.task.ID)
			waitingForOldSandbox = true
		case pendingTaskActionWait:
			waitingForOldSandbox = true
		}
	}

	_, isInClusterImageRegistry := r.resolveImageRegistry(run)
	outcomes := make(map[string]pendingTaskStartOutcome)
	for _, decision := range decisions {
		if decision.action != pendingTaskActionStart {
			continue
		}
		hasManifestImages := imageCatalog != nil && len(imageCatalog.evals[decision.task.ID].requiredPrebuilds) > 0
		outcome := r.startPendingTask(ctx, run, manifest, imageCatalog, decision.task, hasManifestImages, isInClusterImageRegistry, sandboxesByTask)
		if outcome.waiting {
			continue
		}
		outcomes[decision.task.ID] = outcome
	}
	return waitingForOldSandbox, outcomes
}

func findManifestTask(manifest *v1alpha1.Manifest, taskID string) *v1alpha1.ManifestEval {
	if manifest == nil {
		return nil
	}
	for i := range manifest.Evals {
		if manifest.Evals[i].ID == taskID {
			return &manifest.Evals[i]
		}
	}
	return nil
}

func (r *RunReconciler) startPendingTask(
	ctx context.Context,
	run *v1alpha1.Run,
	manifest *v1alpha1.Manifest,
	imageCatalog *manifestImageCatalog,
	task v1alpha1.EvalStatus,
	hasManifestImages bool,
	isInClusterImageRegistry bool,
	sandboxesByTask map[string]sandboxv1beta1.Sandbox,
) pendingTaskStartOutcome {
	logger := log.FromContext(ctx)
	taskID := task.ID
	manifestTask := findManifestTask(manifest, taskID)
	if manifestTask != nil && manifestTask.Agent != nil {
		if _, err := r.agentModelForRun(run); err != nil {
			message := err.Error()
			logger.Info("Rejecting agent task launch", "task", taskID, "model", run.Spec.Model, "message", message)
			return pendingTaskStartOutcome{failureMessage: message}
		}
	}

	if evalNeedsInClusterRepoRegistry(manifestTask, hasManifestImages, isInClusterImageRegistry) {
		registryReady, err := r.ensureRepoRegistry(ctx, run)
		if err != nil {
			logger.Error(err, "Failed to ensure per-repository registry service portal", "task", taskID)
			return pendingTaskStartOutcome{failureMessage: fmt.Sprintf("failed to ensure per-repository registry: %v", err)}
		}
		if !registryReady {
			return pendingTaskStartOutcome{waiting: true}
		}
	}

	sandboxName := discovery.EvalSandboxNameForRun(run.Name, taskID)
	leaseOwner := pooledResourceLeaseOwner{
		runName:     run.Name,
		taskID:      taskID,
		sandboxName: sandboxName,
	}

	var gcpProject string
	var gcpProjectNumber string
	createdGCPProject := false
	leasedGCPProject := false
	var gkeCluster string
	var gkeClusterEndpoint string
	leasedGKECluster := false
	cleanupAcquiredResources := func() {
		if (createdGCPProject || leasedGCPProject) && gcpProject != "" {
			r.cleanupTaskGCPProject(ctx, run.Name, taskID, gcpProject)
		}
		if leasedGKECluster && gkeCluster != "" {
			r.cleanupTaskGKECluster(ctx, run.Name, taskID, gkeCluster)
		}
	}

	if manifestTask != nil && taskRequiresGCPProject(*manifestTask) {
		gcpConfig, err := r.validateGCPProjectConfig(ctx)
		if err != nil {
			logger.Info("Rejecting gcp-project task launch", "task", taskID, "message", err.Error())
			return pendingTaskStartOutcome{failureMessage: err.Error()}
		}
		var knownProjectNumber string
		if task.GCPProject != "" {
			gcpProject = task.GCPProject
			knownProjectNumber = task.GCPProjectNumber
		} else if gcpConfig.usePool {
			lease, leased, err := r.leaseGCPProject(ctx, leaseOwner)
			if err != nil {
				logger.Error(err, "Failed to lease pooled gcp project; leaving task pending", "task", taskID)
				return pendingTaskStartOutcome{waiting: true}
			}
			if !leased {
				logger.V(1).Info("All pooled gcp projects are busy; leaving task pending", "task", taskID)
				return pendingTaskStartOutcome{waiting: true}
			}
			gcpProject = lease.projectID
			knownProjectNumber = lease.projectNumber
			leasedGCPProject = true
		} else {
			provisioner, err := r.gcpProjectProvisioner(ctx)
			if err != nil {
				logger.Error(err, "Failed to create gcp project provisioner", "task", taskID)
				return pendingTaskStartOutcome{failureMessage: fmt.Sprintf("failed to initialize gcp project provisioner: %v", err)}
			}
			projectID, err := generateGCPProjectID()
			if err != nil {
				return pendingTaskStartOutcome{failureMessage: fmt.Sprintf("failed to generate gcp project id: %v", err)}
			}
			createContext, createCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.executionStepTimeout())
			err = provisioner.CreateProject(createContext, gcpConfig.parentFolderID, gcpConfig.billingAccountID, projectID, gcpConfig.taskRoles)
			createCancel()
			if err != nil {
				logger.Error(err, "Failed to provision ephemeral gcp project", "task", taskID, "gcpProject", projectID)
				return pendingTaskStartOutcome{failureMessage: fmt.Sprintf("failed to provision gcp project: %v", err)}
			}
			gcpProject = projectID
			createdGCPProject = true
		}
		resolvedNumber, err := r.resolveGCPProjectNumberWithDeadline(ctx, run.Status.ExecutionDeadline, gcpProject, knownProjectNumber)
		if err != nil {
			cleanupAcquiredResources()
			logger.Error(err, "Failed to resolve gcp project number", "task", taskID, "gcpProject", gcpProject)
			return pendingTaskStartOutcome{failureMessage: err.Error()}
		}
		gcpProjectNumber = resolvedNumber
	}

	if manifestTask != nil && taskRequiresGKECluster(*manifestTask) {
		if _, err := r.validateGKEClusterConfig(ctx); err != nil {
			cleanupAcquiredResources()
			logger.Info("Rejecting gke-cluster task launch", "task", taskID, "message", err.Error())
			return pendingTaskStartOutcome{failureMessage: err.Error()}
		}
		if task.GKECluster != "" && task.GKEClusterEndpoint != "" {
			gkeCluster = task.GKECluster
			gkeClusterEndpoint = task.GKEClusterEndpoint
		} else {
			entry, leased, err := r.leaseGKECluster(ctx, leaseOwner)
			if err != nil {
				cleanupAcquiredResources()
				logger.Error(err, "Failed to lease pooled gke cluster; leaving task pending", "task", taskID)
				return pendingTaskStartOutcome{waiting: true}
			}
			if !leased {
				cleanupAcquiredResources()
				logger.V(1).Info("All pooled gke clusters are busy; leaving task pending", "task", taskID)
				return pendingTaskStartOutcome{waiting: true}
			}
			gkeCluster = entry.ResourceName
			leasedGKECluster = true

			endpoint, err := r.resolveGKEClusterEndpoint(ctx, run.Status.ExecutionDeadline, entry)
			if err != nil {
				cleanupAcquiredResources()
				logger.Error(err, "Failed to resolve gke cluster endpoint", "task", taskID, "gkeCluster", entry.ResourceName)
				return pendingTaskStartOutcome{failureMessage: fmt.Sprintf("failed to resolve gke cluster endpoint: %v", err)}
			}
			gkeClusterEndpoint = endpoint
		}
	}

	sandboxKey := types.NamespacedName{Namespace: r.sandboxNamespace(), Name: sandboxName}
	token, err := r.ensureTaskAuthToken(ctx, run, taskID, sandboxKey)
	if err != nil {
		cleanupAcquiredResources()
		logger.Error(err, "Failed to ensure task auth token", "task", taskID)
		return pendingTaskStartOutcome{failureMessage: fmt.Sprintf("failed to ensure task auth token: %v", err)}
	}

	// Create server cert Secret before Sandbox so it exists when pod starts.
	if _, err := r.pki().EnsureServerCertSecret(ctx, sandboxName, r.executionDeadline()+time.Hour); err != nil {
		cleanupAcquiredResources()
		logger.Error(err, "Failed to ensure task server cert secret", "task", taskID)
		return pendingTaskStartOutcome{failureMessage: fmt.Sprintf("failed to ensure server cert secret: %v", err)}
	}

	if manifestTask != nil && isSandboxTask(*manifestTask) && taskRequiresKindCluster(*manifestTask) && r.ServicePortalClient != nil {
		if err := r.ensureKindBootstrapConfigMap(ctx); err != nil {
			cleanupAcquiredResources()
			logger.Error(err, "Failed to ensure kind bootstrap configmap", "task", taskID)
			return pendingTaskStartOutcome{failureMessage: fmt.Sprintf("failed to ensure kind bootstrap configmap: %v", err)}
		}
	}

	sandboxTaskStatus := task
	sandboxTaskStatus.GKECluster = gkeCluster
	sandboxTaskStatus.GKEClusterEndpoint = gkeClusterEndpoint
	desiredSandbox := r.buildPendingTaskSandbox(run, imageCatalog, sandboxTaskStatus, manifestTask, sandboxName, token)
	var createdSandbox *sandboxv1beta1.Sandbox
	createErr := r.Create(ctx, desiredSandbox)
	if createErr != nil && !apierrors.IsAlreadyExists(createErr) {
		cleanupAcquiredResources()
		logger.Error(createErr, "Failed to create task sandbox", "task", taskID)
		return pendingTaskStartOutcome{failureMessage: fmt.Sprintf("failed to create sandbox: %v", createErr)}
	}
	if createErr == nil {
		createdSandbox = desiredSandbox
	}

	sandboxesByTask[taskID] = *desiredSandbox
	outcome := pendingTaskStartOutcome{
		started:            true,
		expectedRestarts:   task.Restarts,
		gcpProject:         gcpProject,
		gcpProjectNumber:   gcpProjectNumber,
		createdGCPProject:  createdGCPProject,
		leasedGCPProject:   leasedGCPProject,
		gkeCluster:         gkeCluster,
		gkeClusterEndpoint: gkeClusterEndpoint,
		leasedGKECluster:   leasedGKECluster,
		createdSandbox:     createdSandbox,
	}
	if manifestTask != nil && isSandboxTask(*manifestTask) {
		outcome.sandboxOnly = true
		outcome.timeoutSeconds = r.effectiveTaskCommandTimeoutSeconds(*manifestTask, run.Status.ExecutionDeadline)
		outcome.resources = &v1alpha1.EvalResources{
			Limits: discovery.EvalResourceLimits(*manifestTask),
		}
	}
	return outcome
}

func (r *RunReconciler) ensureKindBootstrapConfigMap(ctx context.Context) error {
	return kindbootstrap.EnsureConfigMap(ctx, r.Client, r.sandboxNamespace())
}

func (r *RunReconciler) buildPendingTaskSandbox(
	run *v1alpha1.Run,
	imageCatalog *manifestImageCatalog,
	task v1alpha1.EvalStatus,
	manifestTask *v1alpha1.ManifestEval,
	sandboxName string,
	token string,
) *sandboxv1beta1.Sandbox {
	taskImage := ""
	sandboxTask := false
	docker := false
	kindCluster := false
	var taskLimits corev1.ResourceList
	var dockerLimits corev1.ResourceList
	var evalResolvedImages map[string]string
	hasManifestImages := false
	if manifestTask != nil {
		taskImage, evalResolvedImages = r.resolveEvalSandboxImages(run, imageCatalog, manifestTask)
		hasManifestImages = imageCatalog != nil && len(imageCatalog.evals[manifestTask.ID].requiredPrebuilds) > 0
		sandboxTask = isSandboxTask(*manifestTask)
		if sandboxTask {
			taskLimits = discovery.EvalResourceLimits(*manifestTask)
			docker = resourcesRequire(manifestTask.Resources, v1alpha1.ResourceTypeDocker)
			kindCluster = taskRequiresKindCluster(*manifestTask)
			if docker || kindCluster {
				dockerLimits = discovery.DockerResourceLimits(*manifestTask)
			}
		}
	}

	var imageRegistry string
	if hasManifestImages || len(evalResolvedImages) > 0 {
		imageRegistry, _ = r.resolveImageRegistry(run)
	} else if taskNeedsRegistry(manifestTask) {
		r.cfgMu.RLock()
		imageRegistry = r.Config.ServicePortal.RegistryServicePortalHostForRun(run)
		r.cfgMu.RUnlock()
	}

	var repoCheckout v1alpha1.ManifestRepoCheckoutMode
	var evalPrebuildInputHash string
	if manifestTask != nil {
		repoCheckout = manifestTask.RepoCheckout
		evalPrebuildInputHash = prebuildInputHash(run, manifestTask.Prebuild)
	}

	dindStorageClass, dindStorageSize := r.dindStorageConfig()
	sandboxRuntimeClassName, dindSandboxRuntimeClassName := r.sandboxRuntimeClassNames()

	return discovery.BuildEvalSandbox(run, task.ID, discovery.EvalSandboxConfig{
		Namespace:              r.sandboxNamespace(),
		ControllerInstance:     r.InstanceID,
		ControllerImage:        r.ControllerImage,
		EvalAttempt:            task.Restarts,
		SampleRunnerImage:      r.sampleRunnerImage(),
		Image:                  taskImage,
		AuthTokenDigest:        discovery.AuthTokenDigest(token),
		ServerCertSecret:       pki.ServerSecretName(sandboxName),
		CAConfigMap:            pki.DefaultCAConfigMapName,
		SandboxdImage:          r.sandboxdImage(),
		RuntimeClassName:       sandboxRuntimeClassName,
		DindRuntimeClassName:   dindSandboxRuntimeClassName,
		CloneRepo:              sandboxTask && r.shouldCloneRepoInInitContainer(run, repoCheckout),
		StepTimeoutSeconds:     int(r.executionStepTimeout().Seconds()),
		SandboxEval:            sandboxTask,
		Docker:                 docker,
		DockerLimits:           dockerLimits,
		DindStorageClass:       dindStorageClass,
		DindStorageSize:        dindStorageSize,
		KindCluster:            kindCluster,
		GKECluster:             gkeClusterConfigFromResourceName(task.GKECluster, task.GKEClusterEndpoint),
		Limits:                 taskLimits,
		ServicePortalIntercept: r.ServicePortalClient != nil,
		ImageRegistry:          imageRegistry,
		ResolvedImages:         evalResolvedImages,
		PrebuildInputHash:      evalPrebuildInputHash,
	})
}

func applyPendingTaskStartOutcomes(
	status *v1alpha1.RunStatus,
	outcomes map[string]pendingTaskStartOutcome,
	now metav1.Time,
) {
	for i := range status.Evals {
		task := &status.Evals[i]
		outcome, ok := outcomes[task.ID]
		if !ok {
			continue
		}
		if !outcome.started {
			task.Phase = v1alpha1.EvalPhaseFailed
			task.Message = outcome.failureMessage
			task.FinishedAt = &now
			task.GCPProject = ""
			task.GCPProjectNumber = ""
			task.GKECluster = ""
			task.GKEClusterEndpoint = ""
			continue
		}
		if task.Phase == v1alpha1.EvalPhasePending && task.Restarts == outcome.expectedRestarts {
			task.Phase = v1alpha1.EvalPhaseRunning
			task.StartedAt = &now
			if outcome.sandboxOnly {
				task.TimeoutSeconds = outcome.timeoutSeconds
				task.Resources = outcome.resources.DeepCopy()
			}
			if outcome.gcpProject != "" {
				task.GCPProject = outcome.gcpProject
				task.GCPProjectNumber = outcome.gcpProjectNumber
			}
			if outcome.gkeCluster != "" {
				task.GKECluster = outcome.gkeCluster
				task.GKEClusterEndpoint = outcome.gkeClusterEndpoint
			}
		}
	}
	status.Summary = ComputeRunSummary(status.Evals)
}

func hasStartedPendingTask(outcomes map[string]pendingTaskStartOutcome) bool {
	for _, outcome := range outcomes {
		if outcome.started {
			return true
		}
	}
	return false
}

type runningTaskAction string

const (
	runningTaskActionWait              runningTaskAction = "wait"
	runningTaskActionBindServicePortal runningTaskAction = "bind-service-portal"
	runningTaskActionExecute           runningTaskAction = "execute"
	runningTaskActionRecordExecution   runningTaskAction = "record-execution"
	runningTaskActionRecordSession     runningTaskAction = "record-session"
	runningTaskActionUpdateProgress    runningTaskAction = "update-progress"
	runningTaskActionRestart           runningTaskAction = "restart"
	runningTaskActionRescue            runningTaskAction = "rescue"
	runningTaskActionFail              runningTaskAction = "fail"
)

type runningTaskObservation struct {
	sandbox                         *sandboxv1beta1.Sandbox
	sandboxDirty                    bool
	startedAt                       time.Time
	rescued                         *rescuedTaskInfo
	pod                             *corev1.Pod
	podUsable                       bool
	servicePortalEnabled            bool
	servicePortalBound              bool
	servicePortalTokenExpiresAt     time.Time
	servicePortalTokenRefreshNeeded bool
}

type runningTaskDecision struct {
	action                      runningTaskAction
	executionID                 string
	sessionName                 string
	servicePortalBoundPodUID    string
	servicePortalTokenExpiresAt time.Time
	samplesDone                 int
	samplesPlanned              int
	lastProgressAt              *metav1.Time
	message                     string
	restartReason               string
	countsAsFailure             bool
	graceRemaining              time.Duration
	rescued                     *rescuedTaskInfo
	sandbox                     *sandboxv1beta1.Sandbox
	pod                         *corev1.Pod
}

// isOldTaskSandbox reports whether sandbox belongs to an earlier attempt or controller process
// or is terminating, so it cannot be reused for the task's current Pending attempt.
func isOldTaskSandbox(sandbox *sandboxv1beta1.Sandbox, controllerInstance string, taskRestarts int) bool {
	if sandbox.DeletionTimestamp != nil {
		return true
	}
	if sandbox.Annotations[discovery.AnnotationControllerInstance] != controllerInstance {
		return true
	}
	if rawAttempt, ok := sandbox.Annotations[discovery.AnnotationEvalAttempt]; ok {
		if attempt, err := strconv.Atoi(rawAttempt); err == nil && attempt < taskRestarts {
			return true
		}
	}
	return false
}

func (decision runningTaskDecision) updatesStatus() bool {
	return decision.cleansUpSandbox() ||
		decision.action == runningTaskActionRecordExecution ||
		decision.action == runningTaskActionRecordSession ||
		decision.action == runningTaskActionUpdateProgress ||
		decision.servicePortalBoundPodUID != ""
}

func (decision runningTaskDecision) cleansUpSandbox() bool {
	switch decision.action {
	case runningTaskActionFail, runningTaskActionRescue, runningTaskActionRestart:
		return true
	default:
		return false
	}
}

func (r *RunReconciler) uncachedReader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

func (r *RunReconciler) runClient() client.Client {
	if r.RunClient != nil {
		return r.RunClient
	}
	return r.Client
}

func (r *RunReconciler) uncachedRunReader() client.Reader {
	if r.RunAPIReader != nil {
		return r.RunAPIReader
	}
	if r.RunClient != nil {
		return r.RunClient
	}
	return r.uncachedReader()
}

func (r *RunReconciler) sessionClient() client.Client {
	if r.SessionClient != nil {
		return r.SessionClient
	}
	return r.Client
}

func (r *RunReconciler) sessionReader() client.Reader {
	if r.SessionClient != nil {
		return r.SessionClient
	}
	return r.uncachedReader()
}

func (r *RunReconciler) observeRunningTask(
	ctx context.Context,
	run *v1alpha1.Run,
	task v1alpha1.EvalStatus,
	requiredOAuthSecretNames []string,
	sandboxesByTask map[string]sandboxv1beta1.Sandbox,
	now time.Time,
	gracePeriod time.Duration,
) (runningTaskObservation, error) {
	var observation runningTaskObservation

	sandbox, err := r.observeTaskSandbox(ctx, run, task.ID, sandboxesByTask)
	if err != nil {
		return observation, err
	}

	if sandbox == nil {
		startedAt, err := r.observeTaskStartedAt(ctx, run, task)
		if err != nil {
			return observation, err
		}
		observation.startedAt = startedAt
		if !startedAt.IsZero() && now.Sub(startedAt) < gracePeriod {
			return observation, nil
		}
		rescued, probeErr := r.probeTaskRescue(ctx, run, task)
		if probeErr != nil {
			return observation, probeErr
		}
		observation.rescued = rescued
		return observation, nil
	}

	observation.sandbox = sandbox
	if task.ExecutionID == "" && task.SessionName == "" && sandbox.Annotations[discovery.AnnotationControllerInstance] != r.InstanceID {
		observation.sandboxDirty = true
		rescued, probeErr := r.probeTaskRescue(ctx, run, task)
		if probeErr != nil {
			return observation, probeErr
		}
		observation.rescued = rescued
		return observation, nil
	}

	pod, usable := r.observeTaskPod(ctx, task.ID, sandbox)
	observation.pod = pod
	observation.podUsable = usable
	if pod != nil && usable {
		observation.servicePortalEnabled = r.ServicePortalClient != nil
		observation.servicePortalBound = isServicePortalPodBound(task.ServicePortalBoundPodUID, pod)
		if observation.servicePortalEnabled && observation.servicePortalBound {
			if len(requiredOAuthSecretNames) > 0 {
				expiresAt, needsRefresh, inspectErr := r.inspectServicePortalOAuthTokenExpiry(ctx, run, string(pod.UID), requiredOAuthSecretNames)
				if inspectErr != nil {
					return observation, inspectErr
				}
				observation.servicePortalTokenExpiresAt = expiresAt
				observation.servicePortalTokenRefreshNeeded = needsRefresh
			} else if !isPodReady(pod) {
				bound, inspectErr := r.isServicePortalPolicyPresent(ctx, run, string(pod.UID))
				if inspectErr != nil {
					return observation, inspectErr
				}
				if !bound {
					observation.servicePortalBound = false
				}
			}
		}
	}
	return observation, nil
}

func (r *RunReconciler) observeTaskSandbox(
	ctx context.Context,
	run *v1alpha1.Run,
	taskID string,
	sandboxesByTask map[string]sandboxv1beta1.Sandbox,
) (*sandboxv1beta1.Sandbox, error) {
	if sandbox, ok := sandboxesByTask[taskID]; ok {
		return &sandbox, nil
	}
	// Prefer reading back the created object with the API reader (uncached)
	sandboxName := discovery.EvalSandboxNameForRun(run.Name, taskID)
	sandboxKey := types.NamespacedName{Namespace: r.sandboxNamespace(), Name: sandboxName}
	var directSandbox sandboxv1beta1.Sandbox
	if err := r.uncachedReader().Get(ctx, sandboxKey, &directSandbox); err != nil {
		if !apierrors.IsNotFound(err) {
			return nil, err
		}
		return nil, nil
	}
	return &directSandbox, nil
}

func (r *RunReconciler) observeTaskStartedAt(ctx context.Context, run *v1alpha1.Run, task v1alpha1.EvalStatus) (time.Time, error) {
	if task.StartedAt != nil {
		return task.StartedAt.Time, nil
	}
	secretName := discovery.EvalAuthSecretNameForRun(run.Name, task.ID)
	secretNamespace := run.Namespace
	if secretNamespace == "" {
		secretNamespace = discovery.DefaultControllerNamespace
	}
	var secret corev1.Secret
	if err := r.uncachedReader().Get(ctx, types.NamespacedName{Namespace: secretNamespace, Name: secretName}, &secret); err != nil {
		if !apierrors.IsNotFound(err) {
			return time.Time{}, err
		}
		return time.Time{}, nil
	}
	if !secret.CreationTimestamp.IsZero() {
		return secret.CreationTimestamp.Time, nil
	}
	return time.Time{}, nil
}

func (r *RunReconciler) observeTaskPod(ctx context.Context, taskID string, sandbox *sandboxv1beta1.Sandbox) (*corev1.Pod, bool) {
	logger := log.FromContext(ctx)
	podName := sandbox.Name
	if name, ok := sandbox.Annotations[sandboxv1beta1.SandboxPodNameAnnotation]; ok && name != "" {
		podName = name
	}
	podKey := types.NamespacedName{Namespace: r.sandboxNamespace(), Name: podName}
	var pod corev1.Pod
	if err := r.Get(ctx, podKey, &pod); err != nil {
		if apierrors.IsNotFound(err) {
			logger.V(1).Info("Task pod not yet created", "task", taskID)
		}
		return nil, false
	}
	// Only execute in a pod that is controlled by the current Sandbox and is not terminating.
	if !isUsableSandboxPod(&pod, sandbox.UID) {
		logger.V(1).Info("Task pod is terminating or not controlled by current sandbox", "task", taskID, "sandboxUID", sandbox.UID)
		return &pod, false
	}
	return &pod, true
}

// decideInfrastructureFailure decides whether an infrastructure failure retries in a fresh sandbox
// or fails the task terminally once maxTaskAttempts have been exhausted.
func decideInfrastructureFailure(
	task v1alpha1.EvalStatus,
	reason string,
	sandbox *sandboxv1beta1.Sandbox,
	pod *corev1.Pod,
	maxMessageBytes int,
) runningTaskDecision {
	reason = truncateMessage(reason, maxMessageBytes)
	attempts := task.FailureAttempts + 1
	if attempts >= maxTaskAttempts {
		return runningTaskDecision{
			action:          runningTaskActionFail,
			message:         truncateMessage(fmt.Sprintf("failed after %d attempts: %s", attempts, reason), maxMessageBytes),
			countsAsFailure: true,
			sandbox:         sandbox,
			pod:             pod,
		}
	}
	return runningTaskDecision{
		action:          runningTaskActionRestart,
		restartReason:   reason,
		countsAsFailure: true,
		sandbox:         sandbox,
		pod:             pod,
	}
}

func decideRunningTask(
	task v1alpha1.EvalStatus,
	observation runningTaskObservation,
	now time.Time,
	gracePeriod time.Duration,
	maxMessageBytes int,
) runningTaskDecision {
	if observation.sandbox == nil {
		startedAt := observation.startedAt
		if task.StartedAt != nil {
			startedAt = task.StartedAt.Time
		}
		if !startedAt.IsZero() {
			if elapsed := now.Sub(startedAt); elapsed < gracePeriod {
				return runningTaskDecision{action: runningTaskActionWait, graceRemaining: gracePeriod - elapsed}
			}
		}
		if observation.rescued != nil {
			return runningTaskDecision{action: runningTaskActionRescue, rescued: observation.rescued}
		}
		return decideInfrastructureFailure(task, "task sandbox missing while in Running phase", nil, nil, maxMessageBytes)
	}

	if observation.sandboxDirty {
		if observation.rescued != nil {
			return runningTaskDecision{action: runningTaskActionRescue, rescued: observation.rescued}
		}
		return runningTaskDecision{
			action:          runningTaskActionRestart,
			restartReason:   "controller restart",
			countsAsFailure: false,
			sandbox:         observation.sandbox,
		}
	}

	if observation.pod == nil || !observation.podUsable {
		return runningTaskDecision{action: runningTaskActionWait}
	}

	// Setup-step failures (init containers: git clone, git checkout) stay terminal in this slice.
	if failureMessage := taskPodInitFailureMessage(observation.pod); failureMessage != "" {
		return runningTaskDecision{
			action:  runningTaskActionFail,
			message: truncateMessage(failureMessage, maxMessageBytes),
			sandbox: observation.sandbox,
			pod:     observation.pod,
		}
	}

	if observation.pod.Status.Phase == corev1.PodFailed {
		return decideInfrastructureFailure(task, taskPodFailureMessage(observation.pod), observation.sandbox, observation.pod, maxMessageBytes)
	}
	if observation.pod.Status.Phase == corev1.PodSucceeded {
		return decideInfrastructureFailure(task, "task pod succeeded unexpectedly before execution", observation.sandbox, observation.pod, maxMessageBytes)
	}

	finishedCondition := meta.FindStatusCondition(observation.sandbox.Status.Conditions, string(sandboxv1beta1.SandboxConditionFinished))
	if finishedCondition != nil && finishedCondition.Status == metav1.ConditionTrue {
		return decideInfrastructureFailure(task, fmt.Sprintf("task sandbox finished: %s", finishedCondition.Message), observation.sandbox, observation.pod, maxMessageBytes)
	}

	if observation.servicePortalEnabled && (!observation.servicePortalBound || observation.servicePortalTokenRefreshNeeded) {
		if !isPodReadyForServicePortalBind(observation.pod) {
			return runningTaskDecision{action: runningTaskActionWait}
		}
		return runningTaskDecision{action: runningTaskActionBindServicePortal, sandbox: observation.sandbox, pod: observation.pod}
	}

	sandboxReady := meta.IsStatusConditionTrue(observation.sandbox.Status.Conditions, string(sandboxv1beta1.SandboxConditionReady))
	if (sandboxReady || isPodReady(observation.pod)) && observation.pod.Status.PodIP != "" {
		return runningTaskDecision{action: runningTaskActionExecute, sandbox: observation.sandbox, pod: observation.pod}
	}

	return runningTaskDecision{action: runningTaskActionWait}
}

func (r *RunReconciler) bindAndDecideRunningTask(
	ctx context.Context,
	run *v1alpha1.Run,
	manifest *v1alpha1.Manifest,
	task v1alpha1.EvalStatus,
	observation runningTaskObservation,
	now time.Time,
	gracePeriod time.Duration,
	maxMessageBytes int,
) (runningTaskDecision, error) {
	logger := log.FromContext(ctx)
	r.cfgMu.RLock()
	servicePortalOptions := r.Config.ServicePortal
	r.cfgMu.RUnlock()
	bindContext, bindCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.servicePortalBindTimeout())
	defer bindCancel()

	isRefresh := observation.servicePortalBound && observation.servicePortalTokenRefreshNeeded
	manifestTask := findManifestTask(manifest, task.ID)
	var requiredResources []v1alpha1.ManifestResource
	if manifestTask != nil {
		requiredResources = manifestTask.Resources
	}
	policy, secrets, modelCredential, prepareError := r.prepareServicePortalBinding(
		bindContext,
		run,
		fmt.Sprintf("task %q", task.ID),
		servicePortalOptions,
		requiredResources,
		&leasedSandboxResources{
			gcpProject:         task.GCPProject,
			gcpProjectNumber:   task.GCPProjectNumber,
			gkeCluster:         task.GKECluster,
			gkeClusterEndpoint: task.GKEClusterEndpoint,
		},
	)
	if prepareError != nil {
		if isRefresh {
			logger.Error(prepareError, "Failed to refresh service portal binding; will retry", "task", task.ID, "podUID", observation.pod.UID)
			return runningTaskDecision{action: runningTaskActionWait}, fmt.Errorf("task %q: %w", task.ID, prepareError)
		}
		logger.Error(prepareError, "Failed to prepare service portal binding", "task", task.ID, "podUID", observation.pod.UID)
		return decideInfrastructureFailure(task, prepareError.Error(), observation.sandbox, observation.pod, maxMessageBytes), nil
	}
	logFields := []any{
		"task", task.ID,
		"podUID", observation.pod.UID,
		"node", observation.pod.Spec.NodeName,
		"httpsHostsCount", len(servicePortalOptions.AllowedHosts),
		"httpHostsCount", len(servicePortalOptions.AllowedHTTPHosts),
		"httpsHosts", truncateHostList(servicePortalOptions.AllowedHosts, 5),
		"httpHosts", truncateHostList(servicePortalOptions.AllowedHTTPHosts, 5),
		"modelCredentialInjected", modelCredential != nil,
		"tokenRefresh", isRefresh,
	}
	if modelCredential != nil {
		logFields = append(logFields, "modelHost", modelCredential.Host, "modelHeader", modelCredential.Header)
	}
	logger.Info("Binding service portal policy", logFields...)
	if bindError := r.bindServicePortalPolicy(bindContext, string(observation.pod.UID), policy, secrets, modelCredential); bindError != nil {
		logger.Error(bindError, "Failed to bind service portal policy; will retry", "task", task.ID, "podUID", observation.pod.UID, "tokenRefresh", isRefresh)
		return runningTaskDecision{action: runningTaskActionWait}, fmt.Errorf("task %q: %w", task.ID, bindError)
	}
	requiredOAuthSecretNames := taskRequiredServicePortalOAuthSecretNames(manifestTask)
	boundExpiresAt, _ := earliestBoundSecretExpiresAt(secrets, requiredOAuthSecretNames)
	logger.Info("Successfully bound service portal policy", "task", task.ID, "podUID", observation.pod.UID, "modelCredentialInjected", modelCredential != nil, "tokenRefresh", isRefresh, "expiresAt", boundExpiresAt)
	observation.servicePortalBound = true
	observation.servicePortalTokenRefreshNeeded = false
	observation.servicePortalTokenExpiresAt = boundExpiresAt
	decision := decideRunningTask(task, observation, now, gracePeriod, maxMessageBytes)
	if !decision.cleansUpSandbox() {
		if task.ServicePortalBoundPodUID != string(observation.pod.UID) {
			decision.servicePortalBoundPodUID = string(observation.pod.UID)
		}
		decision.servicePortalTokenExpiresAt = boundExpiresAt
	}
	return decision, nil
}

func applyRunningTaskDecisions(status *v1alpha1.RunStatus, decisions map[string]runningTaskDecision, now metav1.Time) {
	for i := range status.Evals {
		task := &status.Evals[i]
		if task.Phase != v1alpha1.EvalPhaseRunning {
			continue
		}
		decision, ok := decisions[task.ID]
		if !ok || !decision.updatesStatus() {
			continue
		}
		applyRunningTaskDecision(task, decision, now)
	}
	status.Summary = ComputeRunSummary(status.Evals)
}

func applyRunningTaskDecision(task *v1alpha1.EvalStatus, decision runningTaskDecision, now metav1.Time) {
	if !decision.cleansUpSandbox() {
		if decision.servicePortalBoundPodUID != "" {
			task.ServicePortalBoundPodUID = decision.servicePortalBoundPodUID
		}
	}
	switch decision.action {
	case runningTaskActionRecordExecution:
		task.ExecutionID = decision.executionID
		stepStartedAt := now
		task.StepStartedAt = &stepStartedAt
	case runningTaskActionRecordSession:
		task.SessionName = decision.sessionName
		task.ExecutionID = ""
		task.StepStartedAt = nil
	case runningTaskActionUpdateProgress:
		if decision.samplesDone > task.SamplesDone {
			task.SamplesDone = decision.samplesDone
		}
		if decision.samplesPlanned > 0 {
			task.SamplesPlanned = decision.samplesPlanned
		}
		if decision.lastProgressAt != nil {
			task.LastProgressAt = decision.lastProgressAt
		}
	case runningTaskActionFail:
		task.Phase = v1alpha1.EvalPhaseFailed
		task.Message = decision.message
		task.FinishedAt = &now
		task.ExecutionID = ""
		task.StepStartedAt = nil
		task.ServicePortalBoundPodUID = ""
		task.GCPProject = ""
		task.GCPProjectNumber = ""
		task.GKECluster = ""
		task.GKEClusterEndpoint = ""
		if decision.countsAsFailure {
			task.FailureAttempts++
		}
	case runningTaskActionRescue:
		applyRescuedTaskStatus(task, decision.rescued)
	case runningTaskActionRestart:
		task.Phase = v1alpha1.EvalPhasePending
		task.Restarts++
		if decision.countsAsFailure {
			task.FailureAttempts++
		}
		task.RestartReason = decision.restartReason
		task.Message = ""
		task.ErrorSamples = 0
		task.ErrorSummary = ""
		task.StartedAt = nil
		task.ExecutionID = ""
		task.StepStartedAt = nil
		task.SessionName = ""
		task.ServicePortalBoundPodUID = ""
		task.SamplesDone = 0
		task.LastProgressAt = nil
		task.GCPProject = ""
		task.GCPProjectNumber = ""
		task.GKECluster = ""
		task.GKEClusterEndpoint = ""
	}
}

func applyRescuedTaskStatus(task *v1alpha1.EvalStatus, rescued *rescuedTaskInfo) {
	task.Phase = v1alpha1.EvalPhaseCompleted
	task.ExecutionID = ""
	task.StepStartedAt = nil
	task.ServicePortalBoundPodUID = ""
	task.GCPProject = ""
	task.GCPProjectNumber = ""
	task.GKECluster = ""
	task.GKEClusterEndpoint = ""
	if rescued.summary != nil && rescued.summary.FinishedAt != nil {
		finishedAt := metav1.NewTime(*rescued.summary.FinishedAt)
		task.FinishedAt = &finishedAt
	}
	if task.Message == "" {
		task.Message = "restart rescue"
	} else if !strings.Contains(task.Message, "restart rescue") {
		task.Message = task.Message + " (restart rescue)"
	}
	if task.LogPath == "" && rescued.logPath != "" {
		task.LogPath = rescued.logPath
	}
	if task.LogHash == "" && rescued.logHash != "" {
		task.LogHash = rescued.logHash
	}
	if rescued.summary != nil {
		task.Samples = rescued.summary.SampleCount
		task.Successes = rescued.summary.Successes
		task.MeanScore = rescued.summary.MeanScore
		task.SuccessRate = rescued.summary.SuccessRate
		task.SuccessRateCI = rescued.summary.SuccessRateCI
		task.SuccessRateSD = rescued.summary.SuccessRateSD
		task.PossibleSamples = rescued.summary.PossibleSamples
		if task.ErrorSamples == 0 {
			for _, sample := range rescued.summary.Samples {
				if sample.Error != "" {
					task.ErrorSamples++
					if task.ErrorSummary == "" {
						task.ErrorSummary = artifacts.FormatErrorSummary(sample.Error, artifacts.MaxErrorSummaryBytes)
					}
				}
			}
		}
		if rescued.summary.SampleRange != nil {
			task.SampleRange = &v1alpha1.SampleRange{
				Start: rescued.summary.SampleRange.Start,
				End:   rescued.summary.SampleRange.End,
			}
		}
	} else if rescued.agg != nil {
		if task.Samples == 0 {
			task.Samples = rescued.agg.Samples
			task.Successes = rescued.agg.Successes
			task.MeanScore = rescued.agg.MeanScore
		}
		if task.ErrorSamples == 0 && rescued.agg.ErrorSamples > 0 {
			task.ErrorSamples = rescued.agg.ErrorSamples
			task.ErrorSummary = artifacts.FormatErrorSummary(rescued.agg.ErrorSummary, artifacts.MaxErrorSummaryBytes)
		}
		if task.SuccessRate == nil && rescued.agg.Samples > 0 {
			successRate, successRateCI, successRateSD := computeTaskAggregateStats(rescued.agg)
			task.SuccessRate = successRate
			task.SuccessRateCI = successRateCI
			task.SuccessRateSD = successRateSD
		}
	}
	fillRescuedTaskDefaults(task)
}

func fillRescuedTaskDefaults(task *v1alpha1.EvalStatus) {
	if task.MeanScore == nil && task.Samples > 0 {
		mean := float64(task.Successes) / float64(task.Samples)
		task.MeanScore = &mean
	}
	if task.SuccessRate == nil && task.Samples > 0 {
		successRate := float64(task.Successes) / float64(task.Samples)
		task.SuccessRate = &successRate
	}
	if task.SuccessRateCI == nil && task.Samples > 0 {
		estimate := stats.Proportion(task.Successes, task.Samples, 0.95)
		task.SuccessRateCI = &v1alpha1.ConfidenceInterval{
			Lower:      estimate.CI.Lower,
			Upper:      estimate.CI.Upper,
			Confidence: 0.95,
			Method:     "wilson",
		}
	}
	if task.SamplesDone < task.Samples {
		task.SamplesDone = task.Samples
	}
}

func rescuedSampleCount(task v1alpha1.EvalStatus, rescued *rescuedTaskInfo) int {
	if task.Samples != 0 {
		return task.Samples
	}
	if rescued.summary != nil {
		return rescued.summary.SampleCount
	}
	if rescued.agg != nil {
		return rescued.agg.Samples
	}
	return 0
}

func (r *RunReconciler) cleanupDecidedTaskSandboxes(
	ctx context.Context,
	run *v1alpha1.Run,
	decisions map[string]runningTaskDecision,
	sandboxesByTask map[string]sandboxv1beta1.Sandbox,
	gcpProjectsByTask map[string]string,
	gkeClustersByTask map[string]string,
) {
	logger := log.FromContext(ctx)
	for _, task := range run.Status.Evals {
		decision, ok := decisions[task.ID]
		if !ok || !decision.cleansUpSandbox() {
			continue
		}
		sandboxName := discovery.EvalSandboxNameForRun(run.Name, task.ID)
		sandboxKey := types.NamespacedName{Namespace: r.sandboxNamespace(), Name: sandboxName}
		if sandbox, ok := sandboxesByTask[task.ID]; ok {
			if err := r.Delete(ctx, &sandbox); err != nil && !apierrors.IsNotFound(err) {
				logger.Error(err, deleteTaskSandboxErrorMessage(decision.action), "task", task.ID)
			}
		}
		r.cleanupTaskAuthToken(ctx, run.Namespace, run.Name, task.ID, sandboxKey)
		if projectID := gcpProjectsByTask[task.ID]; projectID != "" {
			r.cleanupTaskGCPProject(ctx, run.Name, task.ID, projectID)
		}
		if clusterName := gkeClustersByTask[task.ID]; clusterName != "" {
			r.cleanupTaskGKECluster(ctx, run.Name, task.ID, clusterName)
		}
	}
}

func deleteTaskSandboxErrorMessage(action runningTaskAction) string {
	switch action {
	case runningTaskActionFail:
		return "failed to delete task sandbox on terminal failure"
	case runningTaskActionRescue:
		return "failed to delete task sandbox on restart rescue"
	case runningTaskActionRestart:
		return "failed to delete task sandbox on restart"
	default:
		return "failed to delete task sandbox"
	}
}

type readyTaskItem struct {
	task    v1alpha1.EvalStatus
	sandbox sandboxv1beta1.Sandbox
	pod     corev1.Pod
}

type executionResultAction string

const (
	executionResultActionApply executionResultAction = "apply"
)

type executionResultDecision struct {
	action executionResultAction
	result taskExecutionResult
}

func (r *RunReconciler) executeReadyTasks(
	ctx context.Context,
	run *v1alpha1.Run,
	readyTasks []readyTaskItem,
) map[string]taskExecutionResult {
	resultsChannel := make(chan taskExecutionResult, len(readyTasks))
	var waitGroup sync.WaitGroup

	for _, item := range readyTasks {
		waitGroup.Add(1)
		go func(task v1alpha1.EvalStatus, sandbox sandboxv1beta1.Sandbox, pod corev1.Pod) {
			defer waitGroup.Done()
			result := r.executeTask(ctx, run, task.ID, &sandbox, &pod)
			resultsChannel <- result
		}(item.task, item.sandbox, item.pod)
	}

	waitGroup.Wait()
	close(resultsChannel)

	taskResults := make(map[string]taskExecutionResult, len(readyTasks))
	for result := range resultsChannel {
		taskResults[result.taskID] = result
	}
	return taskResults
}

func decideExecutionResults(
	tasks []v1alpha1.EvalStatus,
	taskResults map[string]taskExecutionResult,
) map[string]executionResultDecision {
	decisions := make(map[string]executionResultDecision, len(taskResults))
	for _, task := range tasks {
		result, ok := taskResults[task.ID]
		if !ok {
			continue
		}
		decisions[task.ID] = decideExecutionResult(task, result)
	}
	return decisions
}

func decideExecutionResult(task v1alpha1.EvalStatus, result taskExecutionResult) executionResultDecision {
	return executionResultDecision{
		action: executionResultActionApply,
		result: result,
	}
}

func (r *RunReconciler) applyExecutionResultStatus(
	ctx context.Context,
	runKey types.NamespacedName,
	run *v1alpha1.Run,
	manifest *v1alpha1.Manifest,
	decisions map[string]executionResultDecision,
	taskResults map[string]taskExecutionResult,
	deadlineExceeded bool,
) error {
	now := metav1.NewTime(r.now())
	// Pre-compute updated eval statuses to build SuiteEstimate outside the status update closure.
	previewStatus := run.Status.DeepCopy()
	applyExecutionResultDecisions(previewStatus, run.Spec, decisions, now)
	suiteEstimate := r.computeRunSuiteEstimateStatus(ctx, run, manifest, previewStatus.Evals)

	// Update task statuses FIRST before deleting sandboxes.
	return r.updateRunStatus(ctx, runKey, func(status *v1alpha1.RunStatus, generation int64) {
		applyExecutionResultDecisions(status, run.Spec, decisions, now)
		if status.Summary != nil && suiteEstimate != nil {
			status.Summary.SuiteEstimate = suiteEstimate
		}
		if deadlineExceeded {
			r.markDeadlineCutOff(status, generation, taskResults)
		}
	})
}

func applyExecutionResultDecisions(
	status *v1alpha1.RunStatus,
	runSpec v1alpha1.RunSpec,
	decisions map[string]executionResultDecision,
	now metav1.Time,
) {
	for i := range status.Evals {
		task := &status.Evals[i]
		decision, ok := decisions[task.ID]
		if !ok {
			continue
		}
		applyExecutionResultDecision(task, runSpec, decision, now)
	}
	status.Summary = ComputeRunSummary(status.Evals)
	if totalCost, hasCost := computeRunTotalCost(status.Evals); hasCost {
		status.CostUSD = &totalCost
	}
}

func applyExecutionResultDecision(
	task *v1alpha1.EvalStatus,
	runSpec v1alpha1.RunSpec,
	decision executionResultDecision,
	now metav1.Time,
) {
	switch decision.action {
	case executionResultActionApply:
		applyTaskExecutionResult(task, runSpec, decision.result, now)
	}
}

func applyTaskExecutionResult(
	task *v1alpha1.EvalStatus,
	runSpec v1alpha1.RunSpec,
	result taskExecutionResult,
	now metav1.Time,
) {
	task.Phase = result.phase
	if result.phase == v1alpha1.EvalPhaseCompleted || result.phase == v1alpha1.EvalPhaseFailed || result.phase == v1alpha1.EvalPhaseSkipped {
		task.ExecutionID = ""
		task.StepStartedAt = nil
		task.ServicePortalBoundPodUID = ""
		task.GCPProject = ""
		task.GCPProjectNumber = ""
		task.GKECluster = ""
		task.GKEClusterEndpoint = ""
	}
	if result.cohort != "" {
		task.Cohort = result.cohort
	} else if task.Cohort == "" {
		task.Cohort = v1alpha1.DefaultCohort
	}
	if result.taskSet != "" {
		task.EvalSet = result.taskSet
	}
	task.Samples = result.samples
	task.Successes = result.successes
	task.MeanScore = result.meanScore
	task.SuccessRate = result.successRate
	task.SuccessRateCI = result.successRateCI
	task.SuccessRateSD = result.successRateSD
	task.Message = result.message
	task.ErrorSamples = result.errorSamples
	task.ErrorSummary = result.errorSummary
	task.LogPath = result.logPath
	task.LogHash = result.logHash
	task.Artifacts = result.artifacts
	task.Tokens = result.tokens
	task.Latency = result.latency
	task.CostUSD = result.costUSD
	task.CostSource = result.costSource
	task.PossibleSamples = result.possibleSamples
	task.FinishedAt = result.finishedAt

	finalSamplesDone := result.samples
	if result.phase != v1alpha1.EvalPhaseCompleted && task.SamplesDone > finalSamplesDone {
		finalSamplesDone = task.SamplesDone
	}
	if finalSamplesDone > task.SamplesDone {
		progressTime := now
		task.LastProgressAt = &progressTime
	}
	task.SamplesDone = finalSamplesDone

	if result.samplesPlanned > 0 {
		task.SamplesPlanned = result.samplesPlanned
	} else if task.SamplesPlanned == 0 {
		task.SamplesPlanned = computeSamplesPlanned(result.sampleRange, runSpec.Limit, result.possibleSamples)
	}
	if result.sampleRange != nil {
		task.SampleRange = result.sampleRange
	} else if task.SampleRange == nil {
		task.SampleRange = EffectiveSampleRange(runSpec)
	}
	if result.timeoutSeconds > 0 {
		task.TimeoutSeconds = result.timeoutSeconds
	}
	if result.resources != nil {
		task.Resources = result.resources
	}
}

func computeRunTotalCost(tasks []v1alpha1.EvalStatus) (float64, bool) {
	var totalCost float64
	hasCost := false
	for i := range tasks {
		if tasks[i].CostUSD != nil {
			totalCost += *tasks[i].CostUSD
			hasCost = true
		}
	}
	return totalCost, hasCost
}

func (r *RunReconciler) cleanupExecutionDeadlineExceeded(ctx context.Context, run *v1alpha1.Run) bulkTeardownResult {
	logger := log.FromContext(ctx)
	r.evictCachedManifest(run.Namespace + "/" + run.Name)
	r.cancelSessionsForRun(ctx, run)
	teardownStartedAt := r.now()
	deleteErr := r.deleteAllSandboxesForRun(ctx, run.Namespace, run.Name)
	if deleteErr != nil {
		logger.Error(deleteErr, "failed to delete sandboxes on execution deadline", "run", run.Name)
	}
	gcpDeleteErr := r.deleteAllGCPProjectsForRun(ctx, run)
	if gcpDeleteErr != nil {
		logger.Error(gcpDeleteErr, "failed to delete gcp projects on execution deadline", "run", run.Name)
	}
	teardownFinishedAt := r.now()
	logger.Info("Execution deadline exceeded", "run", run.Name)
	return bulkTeardownResult{
		startedAt:  teardownStartedAt,
		finishedAt: teardownFinishedAt,
		failed:     deleteErr != nil || gcpDeleteErr != nil,
	}
}

func (r *RunReconciler) cancelSessionsForRun(ctx context.Context, run *v1alpha1.Run) {
	logger := log.FromContext(ctx)
	var sessionList v1alpha1.SessionList
	if err := r.sessionReader().List(ctx, &sessionList,
		client.InNamespace(run.Namespace),
		client.MatchingLabels{v1alpha1.LabelSessionRun: run.Name},
	); err != nil {
		logger.Error(err, "failed to list sessions on execution deadline", "run", run.Name)
		return
	}
	now := metav1.NewTime(r.now())
	for i := range sessionList.Items {
		session := &sessionList.Items[i]
		if session.Status.Phase.IsTerminal() {
			continue
		}
		if session.Status.StartedAt == nil {
			session.Status.StartedAt = &now
		}
		session.Status.Phase = v1alpha1.SessionPhaseCanceled
		session.Status.Outcome = v1alpha1.SessionOutcomeCanceled
		session.Status.Message = "cut off by Run execution deadline"
		session.Status.FinishedAt = &now
		session.Status.ObservedAt = &now
		if err := r.sessionClient().Status().Update(ctx, session); err != nil && !apierrors.IsNotFound(err) {
			logger.Error(err, "failed to cancel session on execution deadline", "run", run.Name, "session", session.Name)
		}
	}
}

func (r *RunReconciler) deleteAllSessionsForRun(ctx context.Context, runNamespace, runName string) error {
	var sessionList v1alpha1.SessionList
	if err := r.sessionReader().List(ctx, &sessionList,
		client.InNamespace(runNamespace),
		client.MatchingLabels{v1alpha1.LabelSessionRun: runName},
	); err != nil {
		return fmt.Errorf("list sessions for run %s/%s: %w", runNamespace, runName, err)
	}
	for i := range sessionList.Items {
		session := &sessionList.Items[i]
		if err := r.sessionClient().Delete(ctx, session); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("delete session %s/%s: %w", session.Namespace, session.Name, err)
		}
	}
	return nil
}

func (r *RunReconciler) cleanupExecutedTaskSandboxes(
	ctx context.Context,
	run *v1alpha1.Run,
	decisions map[string]executionResultDecision,
	sandboxesByTask map[string]sandboxv1beta1.Sandbox,
) {
	logger := log.FromContext(ctx)
	for _, task := range run.Status.Evals {
		if _, ok := decisions[task.ID]; !ok {
			continue
		}
		if sandbox, ok := sandboxesByTask[task.ID]; ok {
			sandboxKey := types.NamespacedName{Namespace: sandbox.Namespace, Name: sandbox.Name}
			if err := r.Delete(ctx, &sandbox); err != nil && !apierrors.IsNotFound(err) {
				logger.Error(err, "failed to delete task sandbox after execution", "task", task.ID)
			}
			r.cleanupTaskAuthToken(ctx, run.Namespace, run.Name, task.ID, sandboxKey)
		}
		if task.GCPProject != "" {
			r.cleanupTaskGCPProject(ctx, run.Name, task.ID, task.GCPProject)
		}
		if task.GKECluster != "" {
			r.cleanupTaskGKECluster(ctx, run.Name, task.ID, task.GKECluster)
		}
	}
}

type rescuedTaskInfo struct {
	agg     *artifacts.EvalAggregates
	summary *artifacts.EvalSummary
	logPath string
	logHash string
}

func (r *RunReconciler) probeTaskRescue(ctx context.Context, run *v1alpha1.Run, task v1alpha1.EvalStatus) (*rescuedTaskInfo, error) {
	logger := log.FromContext(ctx)
	requestedWindow := taskRequestedWindowSize(run.Spec, task)
	var rescuedLogPath string
	var rescuedLogHash string

	if task.Samples > 0 && (requestedWindow <= 0 || task.Samples >= requestedWindow) {
		return &rescuedTaskInfo{logPath: task.LogPath, logHash: task.LogHash}, nil
	} else if task.LogPath != "" {
		loadCtx, loadCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.artifactSinkTimeout())
		data, loadErr := artifacts.LoadWithTimeout(loadCtx, r.artifactSink(), task.LogPath)
		loadCancel()
		if loadErr == nil && len(data) > 0 {
			if agg, parseErr := artifacts.ParseInspectLog(data); parseErr == nil && agg.Samples > 0 {
				if requestedWindow <= 0 || agg.Samples >= requestedWindow || (task.PossibleSamples > 0 && agg.Samples >= task.PossibleSamples) {
					return &rescuedTaskInfo{agg: agg, logPath: task.LogPath, logHash: task.LogHash}, nil
				}
			}
		}
	} else if run.Spec.Repo.Commit != "" {
		probeRunNames := []string{""}
		if run.Name != "" {
			probeRunNames = []string{run.Name, ""}
		}
		for _, probeRunName := range probeRunNames {
			summaryPath := artifacts.ArtifactTarget(r.artifactSink(), run.Spec.Repo.Commit, probeRunName, task.ID, "summary.json")
			loadCtx, loadCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.artifactSinkTimeout())
			data, loadErr := artifacts.LoadWithTimeout(loadCtx, r.artifactSink(), summaryPath)
			loadCancel()
			if loadErr != nil {
				if !artifacts.IsNotFound(loadErr) {
					logger.V(1).Info("probed artifact sink for restart rescue", "task", task.ID, "path", summaryPath, "outcome", "error", "error", loadErr)
					return nil, fmt.Errorf("probe artifact sink for task %s summary: %w", task.ID, loadErr)
				}
				logger.V(1).Info("probed artifact sink for restart rescue", "task", task.ID, "path", summaryPath, "outcome", "not_found")
				continue
			}
			if len(data) > 0 {
				var sum artifacts.EvalSummary
				if parseErr := json.Unmarshal(data, &sum); parseErr != nil {
					logger.V(1).Info("probed artifact sink for restart rescue", "task", task.ID, "path", summaryPath, "outcome", "unparseable", "error", parseErr)
				} else if sum.RunName != run.Name || (run.Namespace != "" && sum.RunNamespace != run.Namespace) {
					logger.V(1).Info("probed artifact sink for restart rescue", "task", task.ID, "path", summaryPath, "outcome", "mismatched_run", "summaryRun", sum.RunName, "summaryNamespace", sum.RunNamespace, "run", run.Name, "namespace", run.Namespace)
				} else if requestedWindow <= 0 || sum.SampleCount >= requestedWindow || (sum.PossibleSamples > 0 && sum.SampleCount >= sum.PossibleSamples) {
					if sum.SampleCount > 0 {
						logger.V(1).Info("probed artifact sink for restart rescue", "task", task.ID, "path", summaryPath, "outcome", "complete", "samples", sum.SampleCount)
						if sum.LogFilename != "" {
							rescuedLogPath = artifacts.ArtifactTarget(r.artifactSink(), run.Spec.Repo.Commit, probeRunName, task.ID, sum.LogFilename)
							rescuedLogHash = sum.LogHash
						}
						return &rescuedTaskInfo{summary: &sum, logPath: rescuedLogPath, logHash: rescuedLogHash}, nil
					}
					logger.V(1).Info("probed artifact sink for restart rescue", "task", task.ID, "path", summaryPath, "outcome", "empty", "samples", 0)
				} else {
					logger.V(1).Info("probed artifact sink for restart rescue", "task", task.ID, "path", summaryPath, "outcome", "partial", "samples", sum.SampleCount, "requested", requestedWindow)
				}
			}
			break
		}
	}
	return nil, nil
}

func (r *RunReconciler) isExecutionDeadlineExceeded(deadline *metav1.Time) bool {
	return deadline != nil && !r.now().Before(deadline.Time)
}

func formatTaskDuration(duration time.Duration) string {
	if duration < 0 {
		duration = 0
	}
	return duration.Round(time.Second).String()
}

func (r *RunReconciler) markDeadlineCutOff(status *v1alpha1.RunStatus, generation int64, taskResults map[string]taskExecutionResult) {
	now := metav1.NewTime(r.now())
	runningCutOffCount := 0
	pendingCutOffCount := 0

	for i := range status.Prebuilds {
		prebuild := &status.Prebuilds[i]
		if prebuild.Phase == v1alpha1.PrebuildPhasePending || prebuild.Phase == v1alpha1.PrebuildPhaseRunning {
			prebuild.Phase = v1alpha1.PrebuildPhaseFailed
			prebuild.ExecutionID = ""
			prebuild.ServicePortalBoundPodUID = ""
			if prebuild.FinishedAt == nil {
				prebuild.FinishedAt = &now
			}
			prebuild.Message = "cut off by Run execution deadline"
		}
	}

	for i := range status.Evals {
		task := &status.Evals[i]
		if res, ok := taskResults[task.ID]; ok && res.cutOff {
			task.Phase = v1alpha1.EvalPhaseFailed
			task.ExecutionID = ""
			task.StepStartedAt = nil
			task.ServicePortalBoundPodUID = ""
			task.GCPProject = ""
			task.GCPProjectNumber = ""
			task.GKECluster = ""
			task.GKEClusterEndpoint = ""
			if task.FinishedAt == nil {
				task.FinishedAt = &now
			}
			var elapsed time.Duration
			if task.StartedAt != nil {
				elapsed = task.FinishedAt.Time.Sub(task.StartedAt.Time)
			}
			task.Message = fmt.Sprintf("cut off by Run execution deadline after running for %s", formatTaskDuration(elapsed))
			runningCutOffCount++
		} else if task.Phase == v1alpha1.EvalPhaseRunning {
			task.Phase = v1alpha1.EvalPhaseFailed
			task.ExecutionID = ""
			task.StepStartedAt = nil
			task.ServicePortalBoundPodUID = ""
			task.GCPProject = ""
			task.GCPProjectNumber = ""
			task.GKECluster = ""
			task.GKEClusterEndpoint = ""
			task.FinishedAt = &now
			var elapsed time.Duration
			if task.StartedAt != nil {
				elapsed = now.Time.Sub(task.StartedAt.Time)
			}
			task.Message = fmt.Sprintf("cut off by Run execution deadline after running for %s", formatTaskDuration(elapsed))
			runningCutOffCount++
		} else if task.Phase == v1alpha1.EvalPhasePending {
			task.Phase = v1alpha1.EvalPhaseFailed
			task.ExecutionID = ""
			task.StepStartedAt = nil
			task.ServicePortalBoundPodUID = ""
			task.GCPProject = ""
			task.GCPProjectNumber = ""
			task.GKECluster = ""
			task.GKEClusterEndpoint = ""
			task.FinishedAt = &now
			task.Message = "cut off by Run execution deadline (not started)"
			pendingCutOffCount++
		}
	}

	var parts []string
	if runningCutOffCount > 0 {
		parts = append(parts, fmt.Sprintf("%d running", runningCutOffCount))
	}
	if pendingCutOffCount > 0 {
		parts = append(parts, fmt.Sprintf("%d not started", pendingCutOffCount))
	}
	message := "Execution deadline exceeded"
	if len(parts) > 0 {
		message = fmt.Sprintf("Execution deadline exceeded (%s cut off)", strings.Join(parts, ", "))
	}

	status.Phase = v1alpha1.RunPhaseFailed
	status.Message = message
	clearEvalSetPoolSandboxes(status)
	meta.SetStatusCondition(&status.Conditions, metav1.Condition{
		Type:               "Completed",
		Status:             metav1.ConditionFalse,
		Reason:             "ExecutionDeadlineExceeded",
		Message:            message,
		ObservedGeneration: generation,
	})
	status.Summary = ComputeRunSummary(status.Evals)
}

type taskExecutionResult struct {
	taskID          string
	cohort          string
	taskSet         string
	phase           v1alpha1.EvalPhase
	samples         int
	successes       int
	meanScore       *float64
	successRate     *float64
	successRateCI   *v1alpha1.ConfidenceInterval
	successRateSD   *float64
	tokens          *v1alpha1.EvalTokens
	latency         *v1alpha1.EvalLatency
	costUSD         *float64
	costSource      v1alpha1.CostSource
	possibleSamples int
	samplesDone     int
	samplesPlanned  int
	message         string
	errorSamples    int
	errorSummary    string
	logPath         string
	logHash         string
	artifacts       []v1alpha1.EvalArtifact
	sampleRange     *v1alpha1.SampleRange
	timeoutSeconds  int
	resources       *v1alpha1.EvalResources
	finishedAt      *metav1.Time
	cutOff          bool
}

func (r *RunReconciler) boundErrorSummary(raw string) string {
	maxBytes := artifacts.MaxErrorSummaryBytes
	if limit := r.maxMessageBytes(); limit > 0 && limit < maxBytes {
		maxBytes = limit
	}
	return artifacts.FormatErrorSummary(raw, maxBytes)
}

func (r *RunReconciler) handleStepExecutionFailure(
	ctx context.Context,
	runName string,
	stepName string,
	timedOut bool,
	stepResult *sandboxclient.ExecuteResult,
	stepError error,
	taskID string,
	sampleRange *v1alpha1.SampleRange,
) (taskExecutionResult, bool) {
	if stepError == nil && stepResult != nil && stepResult.ExitCode == 0 {
		return taskExecutionResult{}, false
	}
	logger := log.FromContext(ctx).WithValues("task", taskID, "run", runName)
	if timedOut || isStepTimeout(nil, stepError) {
		message := fmt.Sprintf("step %s failed: sandbox did not report completion", stepName)
		logger.Error(errors.New(message), fmt.Sprintf("Task step %s timed out", stepName), "task", taskID)
		return taskExecutionResult{
			taskID:      taskID,
			phase:       v1alpha1.EvalPhaseFailed,
			message:     message,
			sampleRange: sampleRange,
		}, true
	}
	if status.Code(stepError) == codes.Unauthenticated {
		message := fmt.Sprintf("step %s failed: unauthenticated: %v", stepName, stepError)
		logger.Error(stepError, fmt.Sprintf("Task step %s failed", stepName), "task", taskID)
		return taskExecutionResult{
			taskID:      taskID,
			phase:       v1alpha1.EvalPhaseFailed,
			message:     message,
			sampleRange: sampleRange,
		}, true
	}
	var stderr string
	var exitCode int32
	if stepResult != nil {
		stderr = stepResult.Stderr
		exitCode = stepResult.ExitCode
	}
	tail := extractStderrTail(stderr, r.maxStderrLines(), discovery.MaxStderrTailBytes)
	prefix := fmt.Sprintf("step %s failed", stepName)
	var message string
	if stepResult != nil && stepResult.ExitCode != 0 {
		if tail != "" {
			message = fmt.Sprintf("%s with exit code %d: %s", prefix, stepResult.ExitCode, tail)
		} else {
			message = fmt.Sprintf("%s with exit code %d", prefix, stepResult.ExitCode)
		}
	} else if tail != "" {
		if stepError != nil {
			message = fmt.Sprintf("%s: %v: %s", prefix, stepError, tail)
		} else {
			message = fmt.Sprintf("%s: %s", prefix, tail)
		}
	} else if stepError != nil {
		message = fmt.Sprintf("%s: %v", prefix, stepError)
	} else {
		message = prefix
	}
	logger.Error(errors.New(message), fmt.Sprintf("Task step %s failed", stepName), "task", taskID, "exitCode", exitCode, "stderr", tail)
	return taskExecutionResult{
		taskID:      taskID,
		phase:       v1alpha1.EvalPhaseFailed,
		message:     message,
		sampleRange: sampleRange,
	}, true
}

func (r *RunReconciler) handleStepReadFailure(
	ctx context.Context,
	runName string,
	stepName string,
	readContext context.Context,
	readError error,
	taskID string,
	sampleRange *v1alpha1.SampleRange,
) (taskExecutionResult, bool) {
	if readError == nil {
		return taskExecutionResult{}, false
	}
	logger := log.FromContext(ctx).WithValues("task", taskID, "run", runName)
	if isStepTimeout(readContext, readError) {
		message := fmt.Sprintf("step read %s failed: sandbox did not report completion", stepName)
		logger.Error(errors.New(message), fmt.Sprintf("Task step read %s timed out", stepName), "task", taskID)
		return taskExecutionResult{
			taskID:      taskID,
			phase:       v1alpha1.EvalPhaseFailed,
			message:     message,
			sampleRange: sampleRange,
		}, true
	}
	message := fmt.Sprintf("failed to read %s: %v", stepName, readError)
	logger.Error(readError, fmt.Sprintf("Task step read %s failed", stepName), "task", taskID)
	return taskExecutionResult{
		taskID:      taskID,
		phase:       v1alpha1.EvalPhaseFailed,
		message:     message,
		sampleRange: sampleRange,
	}, true
}

func (r *RunReconciler) executeTask(ctx context.Context, run *v1alpha1.Run, taskID string, sb *sandboxv1beta1.Sandbox, pod *corev1.Pod) (res taskExecutionResult) {
	startTime := r.now()
	logger := log.FromContext(ctx).WithValues("task", taskID, "run", run.Name)
	effRange := EffectiveSampleRange(run.Spec)

	cohort := v1alpha1.DefaultCohort
	// Ensure every return (including early error returns) carries the task cohort and finishedAt.
	defer func() {
		if res.cohort == "" {
			res.cohort = cohort
		}
		if res.finishedAt == nil {
			now := metav1.NewTime(r.now())
			res.finishedAt = &now
		}
		if res.phase == v1alpha1.EvalPhaseFailed && r.isExecutionDeadlineExceeded(run.Status.ExecutionDeadline) {
			res.cutOff = true
		}
	}()

	var targetTask *v1alpha1.ManifestEval
	manifest, manifestErr := r.getOrLoadManifest(ctx, run)
	if manifestErr != nil {
		logger.Error(manifestErr, "Failed to load manifest for task execution", "task", taskID)
	} else if manifest != nil {
		for i := range manifest.Evals {
			if manifest.Evals[i].ID == taskID {
				targetTask = &manifest.Evals[i]
				if targetTask.Cohort != "" {
					cohort = targetTask.Cohort
				}
				break
			}
		}
	}
	if targetTask == nil {
		return taskExecutionResult{
			taskID:      taskID,
			phase:       v1alpha1.EvalPhaseFailed,
			message:     "task definition not found in manifest",
			sampleRange: effRange,
		}
	}

	execCtx := ctx
	if run.Status.ExecutionDeadline != nil {
		var cancel context.CancelFunc
		execCtx, cancel = context.WithDeadline(ctx, run.Status.ExecutionDeadline.Time)
		defer cancel()
	}

	sbClient, err := r.newTaskSandboxClient(execCtx, run, taskID, sb, pod)
	if err != nil {
		return taskExecutionResult{
			taskID:      taskID,
			phase:       v1alpha1.EvalPhaseFailed,
			message:     err.Error(),
			sampleRange: effRange,
		}
	}
	defer func() {
		if closeErr := sbClient.Close(); closeErr != nil {
			logger.Error(closeErr, "failed to close sandbox client")
		}
	}()
	defer func() {
		if (res.phase == v1alpha1.EvalPhaseCompleted || res.phase == v1alpha1.EvalPhaseFailed) && len(res.artifacts) == 0 {
			res.artifacts = r.captureTaskExtraArtifacts(ctx, run, taskID, sbClient)
		}
	}()

	if isSandboxTask(*targetTask) {
		return r.executeSandboxTask(ctx, run, taskID, sbClient, *targetTask, effRange, startTime)
	}

	return taskExecutionResult{
		taskID:      taskID,
		phase:       v1alpha1.EvalPhaseFailed,
		message:     "unexpected non-sandbox task in synchronous execution path",
		sampleRange: effRange,
	}
}

func latestInspectLogFilename(lsStdout string) string {
	var validFiles []string
	for _, raw := range strings.Fields(lsStdout) {
		base := filepath.Base(raw)
		if logFileRegex.MatchString(base) && !strings.Contains(base, "..") && !strings.Contains(base, "/") && !strings.Contains(base, "\\") {
			validFiles = append(validFiles, base)
		}
	}
	if len(validFiles) == 0 {
		return ""
	}
	sort.Sort(sort.Reverse(sort.StringSlice(validFiles)))
	return validFiles[0]
}

func (r *RunReconciler) finalizeInspectTaskResult(
	ctx context.Context,
	run *v1alpha1.Run,
	taskID string,
	sbClient sandboxclient.Client,
	effRange *v1alpha1.SampleRange,
	startTime time.Time,
) taskExecutionResult {
	logger := log.FromContext(ctx).WithValues("task", taskID, "run", run.Name)

	// Step 4: List /out for json log
	lsCtx, lsCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.executionStepTimeout())
	lsRes, lsErr := executeSandboxWithTimeout(lsCtx, sbClient, sandboxclient.ProcessConfig{
		Command: []string{"ls", "/out"},
	})
	lsCancel()
	if lsErr != nil || lsRes == nil {
		if isStepTimeout(lsCtx, lsErr) {
			msg := "step list /out failed: sandbox did not report completion"
			logger.Error(errors.New(msg), "Task step list /out timed out", "task", taskID)
			return taskExecutionResult{
				taskID:      taskID,
				phase:       v1alpha1.EvalPhaseFailed,
				message:     msg,
				sampleRange: effRange,
			}
		}
		msg := fmt.Sprintf("failed to list /out: %v", lsErr)
		logger.Error(lsErr, "Task step list /out failed", "task", taskID)
		return taskExecutionResult{
			taskID:      taskID,
			phase:       v1alpha1.EvalPhaseFailed,
			message:     msg,
			sampleRange: effRange,
		}
	}

	logFilename := latestInspectLogFilename(lsRes.Stdout)
	if logFilename == "" {
		msg := "no valid JSON log found in /out"
		logger.Error(errors.New(msg), "Task step find JSON log failed", "task", taskID)
		return taskExecutionResult{
			taskID:      taskID,
			phase:       v1alpha1.EvalPhaseFailed,
			message:     msg,
			sampleRange: effRange,
		}
	}

	readCtx, readCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.executionStepTimeout())
	logBytes, readErr := readFileWithTimeout(readCtx, sbClient, filepath.Join("/out", logFilename))
	readCancel()
	if failedResult, failed := r.handleStepReadFailure(ctx, run.Name, "inspect log", readCtx, readErr, taskID, effRange); failed {
		return failedResult
	}

	// Step 5: Parse Inspect log
	agg, parseErr := artifacts.ParseInspectLog(logBytes)
	if parseErr != nil {
		msg := fmt.Sprintf("failed to parse inspect log: %v", parseErr)
		logger.Error(parseErr, "Task step parse inspect log failed", "task", taskID)
		return taskExecutionResult{
			taskID:      taskID,
			phase:       v1alpha1.EvalPhaseFailed,
			message:     msg,
			sampleRange: effRange,
		}
	}

	// Step 6: Store artifact
	tokens, err := artifacts.ExtractInspectTokens(logBytes)
	if err != nil {
		logger.V(1).Info("failed to extract tokens from inspect log", "task", taskID, "error", err)
	}
	latency, err := artifacts.ExtractInspectLatency(logBytes)
	if err != nil {
		logger.V(1).Info("failed to extract latency from inspect log", "task", taskID, "error", err)
	}
	datasetSamples, err := artifacts.ExtractInspectDatasetSamples(logBytes)
	if err != nil {
		logger.V(1).Info("failed to extract dataset samples from inspect log", "task", taskID, "error", err)
	}

	var costUSD *float64
	var costSource v1alpha1.CostSource
	if tokens != nil {
		if price, src, ok := r.lookupModelPrice(run.Spec.Model); ok {
			cost := (float64(tokens.Input)*price.InputPer1M + float64(tokens.Output)*price.OutputPer1M) / 1_000_000.0
			costUSD = &cost
			costSource = src
		}
	}

	finishTime := r.now()
	var artifactSampleRange *artifacts.SampleRange
	if effRange != nil {
		artifactSampleRange = &artifacts.SampleRange{Start: effRange.Start, End: effRange.End}
	}

	sampleSummaries, primaryScorer, err := artifacts.ExtractEvalSampleSummaries(logBytes)
	if err != nil {
		logger.V(1).Info("failed to extract task sample summaries from inspect log", "task", taskID, "error", err)
	}

	successRate, successRateCI, successRateSD := computeTaskAggregateStats(agg)

	meta := artifacts.RunMetadata{
		RunName:           run.Name,
		RunNamespace:      run.Namespace,
		ControllerVersion: r.controllerVersion(),
		EvalID:            taskID,
		Model:             run.Spec.Model,
		Commit:            run.Spec.Repo.Commit,
		Scorer:            primaryScorer,
		SampleCount:       agg.Samples,
		Samples:           sampleSummaries,
		Successes:         agg.Successes,
		MeanScore:         agg.MeanScore,
		SuccessRate:       successRate,
		SuccessRateCI:     successRateCI,
		SuccessRateSD:     successRateSD,
		StartedAt:         &startTime,
		FinishedAt:        &finishTime,
		SampleRange:       artifactSampleRange,
		Tokens:            tokens,
		Latency:           latency,
		CostUSD:           costUSD,
		CostSource:        costSource,
		PossibleSamples:   datasetSamples,
	}
	errorSummary := r.boundErrorSummary(agg.ErrorSummary)

	sinkCtx, sinkCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.artifactSinkTimeout())
	storedArtifact, storeErr := artifacts.StoreArtifactWithTimeout(sinkCtx, r.artifactSink(), meta, logFilename, logBytes)
	sinkCancel()
	if storeErr != nil {
		logger.Error(storeErr, "Failed to store artifact", "task", taskID)
		msg := fmt.Sprintf("failed to store artifact: %v", storeErr)
		return taskExecutionResult{
			taskID:          taskID,
			phase:           v1alpha1.EvalPhaseFailed,
			samples:         agg.Samples,
			successes:       agg.Successes,
			meanScore:       agg.MeanScore,
			message:         msg,
			errorSamples:    agg.ErrorSamples,
			errorSummary:    errorSummary,
			sampleRange:     effRange,
			possibleSamples: datasetSamples,
		}
	}
	logPath := storedArtifact.Location
	logHash := storedArtifact.Hash

	if agg.Samples == 0 {
		msg := "no scored samples"
		logger.Error(errors.New(msg), "Task completed without scored samples", "task", taskID)
		return taskExecutionResult{
			taskID:          taskID,
			phase:           v1alpha1.EvalPhaseFailed,
			message:         msg,
			errorSamples:    agg.ErrorSamples,
			errorSummary:    errorSummary,
			logPath:         logPath,
			logHash:         logHash,
			sampleRange:     effRange,
			possibleSamples: datasetSamples,
		}
	}

	var v1Tokens *v1alpha1.EvalTokens
	if tokens != nil {
		v1Tokens = &v1alpha1.EvalTokens{
			Input:      tokens.Input,
			Output:     tokens.Output,
			Total:      tokens.Input + tokens.Output,
			Reasoning:  tokens.Reasoning,
			CacheRead:  tokens.CacheRead,
			CacheWrite: tokens.CacheWrite,
		}
	}

	var v1Latency *v1alpha1.EvalLatency
	if latency != nil {
		v1Latency = &v1alpha1.EvalLatency{
			P50: latency.P50,
			P95: latency.P95,
		}
	}

	planned := computeSamplesPlanned(effRange, run.Spec.Limit, datasetSamples)

	return taskExecutionResult{
		taskID:          taskID,
		phase:           v1alpha1.EvalPhaseCompleted,
		samples:         agg.Samples,
		successes:       agg.Successes,
		meanScore:       agg.MeanScore,
		successRate:     successRate,
		successRateCI:   successRateCI,
		successRateSD:   successRateSD,
		tokens:          v1Tokens,
		latency:         v1Latency,
		costUSD:         costUSD,
		costSource:      costSource,
		possibleSamples: datasetSamples,
		samplesDone:     agg.Samples,
		samplesPlanned:  planned,
		errorSamples:    agg.ErrorSamples,
		errorSummary:    errorSummary,
		logPath:         logPath,
		logHash:         logHash,
		sampleRange:     effRange,
	}
}

func isMockModel(model string) bool {
	return model == "mockllm" || strings.HasPrefix(model, "mockllm/")
}

// MaxInstructionBytes is the maximum allowed size of an agent instruction file (64 KiB).
const MaxInstructionBytes = 64 * 1024

type taskTokensAndCost struct {
	artifactTokens *artifacts.EvalTokens
	v1Tokens       *v1alpha1.EvalTokens
	costUSD        *float64
	costSource     v1alpha1.CostSource
}

func (r *RunReconciler) computeAgentTokensAndCost(model string, agentResult *agent.Result) *taskTokensAndCost {
	if agentResult == nil || (agentResult.InputTokens == 0 && agentResult.OutputTokens == 0 &&
		agentResult.ReasoningTokens == 0 && agentResult.CacheReadTokens == 0) {
		return nil
	}
	totalTokens := agentResult.InputTokens + agentResult.OutputTokens
	tc := &taskTokensAndCost{
		artifactTokens: &artifacts.EvalTokens{
			Input:     agentResult.InputTokens,
			Output:    agentResult.OutputTokens,
			Total:     totalTokens,
			Reasoning: agentResult.ReasoningTokens,
			CacheRead: agentResult.CacheReadTokens,
		},
		v1Tokens: &v1alpha1.EvalTokens{
			Input:     agentResult.InputTokens,
			Output:    agentResult.OutputTokens,
			Total:     totalTokens,
			Reasoning: agentResult.ReasoningTokens,
			CacheRead: agentResult.CacheReadTokens,
		},
	}
	if price, source, ok := r.lookupModelPrice(model); ok {
		cost := (float64(agentResult.InputTokens)*price.InputPer1M + float64(agentResult.OutputTokens)*price.OutputPer1M) / 1_000_000.0
		tc.costUSD = &cost
		tc.costSource = source
	}
	return tc
}

func (r *RunReconciler) computeInspectTokensAndCost(model string, tokens *artifacts.EvalTokens) *taskTokensAndCost {
	if tokens == nil {
		return nil
	}
	tokensAndCost := &taskTokensAndCost{
		artifactTokens: tokens,
		v1Tokens: &v1alpha1.EvalTokens{
			Input:      tokens.Input,
			Output:     tokens.Output,
			Total:      tokens.Input + tokens.Output,
			Reasoning:  tokens.Reasoning,
			CacheRead:  tokens.CacheRead,
			CacheWrite: tokens.CacheWrite,
		},
	}
	if price, source, ok := r.lookupModelPrice(model); ok {
		cost := (float64(tokens.Input)*price.InputPer1M + float64(tokens.Output)*price.OutputPer1M) / 1_000_000.0
		tokensAndCost.costUSD = &cost
		tokensAndCost.costSource = source
	}
	return tokensAndCost
}

func applyTokensAndCost(res *taskExecutionResult, tc *taskTokensAndCost) {
	if tc != nil && res != nil {
		res.tokens = tc.v1Tokens
		res.costUSD = tc.costUSD
		res.costSource = tc.costSource
	}
}

// DefaultAgentModelConstructor returns a constructor that creates a scripted model
// for mock models, a Gemini client for Gemini models using the provided API key,
// and rejects unsupported models or missing credentials.
func DefaultAgentModelConstructor(geminiAPIKey string) func(run *v1alpha1.Run) (agent.Model, error) {
	return func(run *v1alpha1.Run) (agent.Model, error) {
		if run == nil {
			return nil, errors.New("run is required")
		}
		return newAgentModelForName(run.Spec.Model, geminiAPIKey)
	}
}

func (r *RunReconciler) agentModelForRun(run *v1alpha1.Run) (agent.Model, error) {
	if r.AgentModel != nil {
		return r.AgentModel, nil
	}
	if r.NewAgentModel == nil {
		return nil, errors.New("no agent model configured")
	}
	return r.NewAgentModel(run)
}

type agentPhaseOutcome struct {
	loopEndingMessage string
	instruction       string
	duration          time.Duration
	startedAt         *time.Time
	finishedAt        *time.Time
	result            *agent.Result
}

func (r *RunReconciler) readAgentSessionInstruction(
	ctx context.Context,
	run *v1alpha1.Run,
	taskID string,
	sandboxClient sandboxclient.Client,
	targetTask v1alpha1.ManifestEval,
	effectiveTimeoutSeconds int,
	effectiveResources *v1alpha1.EvalResources,
	effectiveRange *v1alpha1.SampleRange,
) (string, *taskExecutionResult) {
	fail := func(message string) *taskExecutionResult {
		return &taskExecutionResult{
			taskID:         taskID,
			phase:          v1alpha1.EvalPhaseFailed,
			message:        message,
			timeoutSeconds: effectiveTimeoutSeconds,
			resources:      effectiveResources,
			sampleRange:    effectiveRange,
		}
	}

	cleanPath, pathErr := resolveInstructionReadPath(run, targetTask.RepoCheckout, targetTask.Agent.InstructionPath)
	if pathErr != nil {
		return "", fail(pathErr.Error())
	}
	readInstructionContext, readInstructionCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.executionStepTimeout())
	instructionBytes, readInstructionError := readFileWithTimeout(readInstructionContext, sandboxClient, cleanPath)
	readInstructionCancel()
	if failedResult, failed := r.handleStepReadFailure(ctx, run.Name, "agent instruction file", readInstructionContext, readInstructionError, taskID, effectiveRange); failed {
		failedResult.timeoutSeconds = effectiveTimeoutSeconds
		failedResult.resources = effectiveResources
		return "", &failedResult
	}
	if len(instructionBytes) > MaxInstructionBytes {
		return "", fail(fmt.Sprintf("agent instruction file %s exceeds %d bytes (%d bytes)", targetTask.Agent.InstructionPath, MaxInstructionBytes, len(instructionBytes)))
	}
	return string(instructionBytes), nil
}

func resolveInstructionReadPath(run *v1alpha1.Run, repoCheckout v1alpha1.ManifestRepoCheckoutMode, instructionPath string) (string, error) {
	if !path.IsAbs(instructionPath) {
		relativePath, ok := discovery.ResolveRepoRelativeInstructionPath(instructionPath)
		if !ok {
			return "", fmt.Errorf("invalid repo-relative instructionPath %q", instructionPath)
		}
		if !shouldCloneRepo(run, repoCheckout) {
			return "", fmt.Errorf("instructionPath %q is repo-relative, which requires a repository checkout", instructionPath)
		}
		return "/" + relativePath, nil
	}
	cleanedPath := path.Clean(instructionPath)
	if strings.HasPrefix(cleanedPath, discovery.SandboxWorkspaceRoot+"/") {
		return strings.TrimPrefix(cleanedPath, discovery.SandboxWorkspaceRoot), nil
	}
	if strings.HasPrefix(cleanedPath, "/out/") {
		return cleanedPath, nil
	}
	// Accept legacy /workspace/out/* paths during rollout while existing manifests
	// (including this repository's root .evals/list) migrate to /out/*.
	if strings.HasPrefix(cleanedPath, "/workspace/out/") {
		return strings.TrimPrefix(cleanedPath, "/workspace"), nil
	}
	return "", fmt.Errorf("instructionPath %q must be an absolute path inside %s or /out", instructionPath, discovery.SandboxWorkspaceRoot)
}

func (r *RunReconciler) storeAgentArtifact(
	ctx context.Context,
	logger logr.Logger,
	run *v1alpha1.Run,
	taskID string,
	agentResult *agent.Result,
) {
	data, err := json.Marshal(agentResult)
	if err != nil {
		logger.Error(err, "failed to marshal agent record")
		return
	}

	meta := artifacts.RunMetadata{
		RunName:      run.Name,
		RunNamespace: run.Namespace,
		EvalID:       taskID,
		Commit:       run.Spec.Repo.Commit,
	}

	sinkContext, sinkCancel := context.WithTimeout(context.WithoutCancel(ctx), r.artifactSinkTimeout())
	defer sinkCancel()
	if _, storeErr := artifacts.StoreEvalFileWithTimeout(sinkContext, r.artifactSink(), meta, "agent.json", data); storeErr != nil {
		logger.Error(storeErr, "failed to store agent artifact in sink")
	}
}

func (r *RunReconciler) executeSandboxTask(
	ctx context.Context,
	run *v1alpha1.Run,
	taskID string,
	sbClient sandboxclient.Client,
	targetTask v1alpha1.ManifestEval,
	effRange *v1alpha1.SampleRange,
	startTime time.Time,
) (result taskExecutionResult) {
	logger := log.FromContext(ctx).WithValues("task", taskID, "run", run.Name)

	var agentOutcome agentPhaseOutcome
	var tokensAndCost *taskTokensAndCost
	defer func() {
		if agentOutcome.loopEndingMessage != "" {
			if result.message == "" {
				result.message = agentOutcome.loopEndingMessage
			} else {
				result.message = fmt.Sprintf("%s; %s", agentOutcome.loopEndingMessage, result.message)
			}
		}
	}()

	if err := validateTaskTimeoutSeconds(targetTask); err != nil {
		logger.Error(err, "Task invalid timeoutSeconds", "task", taskID)
		return taskExecutionResult{
			taskID:      taskID,
			phase:       v1alpha1.EvalPhaseFailed,
			message:     err.Error(),
			sampleRange: effRange,
		}
	}
	if err := discovery.ValidateEvalResources(targetTask); err != nil {
		logger.Error(err, "Task invalid resources", "task", taskID)
		return taskExecutionResult{
			taskID:      taskID,
			phase:       v1alpha1.EvalPhaseFailed,
			message:     err.Error(),
			sampleRange: effRange,
		}
	}
	if err := discovery.ValidateEvalAgent(targetTask); err != nil {
		logger.Error(err, "Task invalid agent", "task", taskID)
		return taskExecutionResult{
			taskID:      taskID,
			phase:       v1alpha1.EvalPhaseFailed,
			message:     err.Error(),
			sampleRange: effRange,
		}
	}
	effectiveResources := &v1alpha1.EvalResources{
		Limits: discovery.EvalResourceLimits(targetTask),
	}

	// Ensure SandboxOutDirectory exists
	mkdirContext, mkdirCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.executionStepTimeout())
	if _, mkdirErr := executeSandboxWithTimeout(mkdirContext, sbClient, sandboxclient.ProcessConfig{
		Command: []string{"mkdir", "-p", discovery.SandboxOutDirectory},
	}); mkdirErr != nil {
		logger.V(1).Info("mkdir sandbox out directory returned error", "path", discovery.SandboxOutDirectory, "error", mkdirErr)
	}
	mkdirCancel()

	// Step 1: Execute task command in sandbox with resolved working directory
	cwdContext, cwdCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.executionStepTimeout())
	cwd := resolveSandboxWorkingDir(cwdContext, run, targetTask.RepoCheckout, targetTask.Workdir, evalPhaseCommand, sbClient)
	cwdCancel()

	taskCommandTimeout := r.executionStepTimeout()
	if targetTask.TimeoutSeconds != nil {
		taskCommandTimeout = time.Duration(*targetTask.TimeoutSeconds) * time.Second
	}
	effectiveTimeoutSeconds := r.effectiveTaskCommandTimeoutSeconds(targetTask, run.Status.ExecutionDeadline)
	logger.Info("Starting task step 1: task command", "command", targetTask.Command, "cwd", cwd, "timeoutSeconds", effectiveTimeoutSeconds)

	gkeClusterResourceName, gkeClusterEndpoint := taskGKECluster(run, taskID)
	commandContext, commandCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, taskCommandTimeout)
	commandResult, commandErr := executeSandboxWithTimeout(commandContext, sbClient, sandboxclient.ProcessConfig{
		Command: targetTask.Command,
		Cwd:     cwd,
		Env: evalProcessEnv(evalProcessEnvOptions{
			model:              run.Spec.Model,
			gcpProject:         taskGCPProject(run, taskID),
			gkeCluster:         gkeClusterResourceName,
			gkeClusterEndpoint: gkeClusterEndpoint,
			prebuildInputHash:  prebuildInputHash(run, targetTask.Prebuild),
		}),
	})
	commandCancel()
	if failedResult, failed := r.handleStepExecutionFailure(ctx, run.Name, "task command", isStepTimeout(commandContext, commandErr), commandResult, commandErr, taskID, effRange); failed {
		failedResult.timeoutSeconds = effectiveTimeoutSeconds
		failedResult.resources = effectiveResources
		applyTokensAndCost(&failedResult, tokensAndCost)
		return failedResult
	}

	return r.finalizeSandboxTaskResult(ctx, run, taskID, sbClient, effRange, startTime, effectiveTimeoutSeconds, effectiveResources, agentOutcome, tokensAndCost)
}

func isAgentSandboxTask(task *v1alpha1.ManifestEval) bool {
	return task != nil && isSandboxTask(*task) && task.Agent != nil
}

type asyncAgentStepRequest struct {
	stepLabel          string
	alreadyStarted     bool
	executionID        string
	allowAlreadyExists bool
	processConfig      sandboxclient.ProcessConfig
	timeout            time.Duration
	stepStartedAt      time.Time
}

type asyncAgentStepOutcome struct {
	decision           *runningTaskDecision
	rpcErrorReason     string
	rpcError           error
	infraFailureReason string
	running            bool
	timedOut           bool
	completed          *sandboxclient.AsyncTaskStatus
}

func (r *RunReconciler) ensureWorkspaceOutDir(
	ctx context.Context,
	logger logr.Logger,
	run *v1alpha1.Run,
	sandboxClient sandboxclient.Client,
) {
	mkdirContext, mkdirCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.executionStepTimeout())
	if _, mkdirErr := executeSandboxWithTimeout(mkdirContext, sandboxClient, sandboxclient.ProcessConfig{Command: []string{"mkdir", "-p", discovery.SandboxOutDirectory}}); mkdirErr != nil {
		logger.V(1).Info("mkdir sandbox out directory returned error", "path", discovery.SandboxOutDirectory, "error", mkdirErr)
	}
	mkdirCancel()
}

func (r *RunReconciler) reconcileAsyncAgentStep(
	ctx context.Context,
	logger logr.Logger,
	run *v1alpha1.Run,
	task v1alpha1.EvalStatus,
	sandbox *sandboxv1beta1.Sandbox,
	pod *corev1.Pod,
	sandboxClient sandboxclient.Client,
	request asyncAgentStepRequest,
) asyncAgentStepOutcome {
	if !request.alreadyStarted {
		startContext, startCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.executionStepTimeout())
		startErr := sandboxClient.StartAsync(startContext, request.executionID, request.processConfig)
		startCancel()
		if startErr != nil && !(request.allowAlreadyExists && errors.Is(startErr, sandboxclient.ErrAsyncTaskAlreadyExists)) {
			return asyncAgentStepOutcome{
				rpcErrorReason: fmt.Sprintf("failed to start async %s %q", request.stepLabel, request.executionID),
				rpcError:       startErr,
			}
		}
		logger.Info("Started async "+request.stepLabel, "executionID", request.executionID, "command", request.processConfig.Command, "cwd", request.processConfig.Cwd)
		return asyncAgentStepOutcome{
			decision: &runningTaskDecision{action: runningTaskActionRecordExecution, executionID: request.executionID, sandbox: sandbox, pod: pod},
		}
	}

	pollContext, pollCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.executionStepTimeout())
	pollStatus, pollErr := sandboxClient.PollAsync(pollContext, task.ExecutionID)
	pollCancel()
	if pollErr != nil {
		return asyncAgentStepOutcome{
			rpcErrorReason: fmt.Sprintf("failed to poll async %s %q", request.stepLabel, task.ExecutionID),
			rpcError:       pollErr,
		}
	}
	if pollStatus == nil {
		return asyncAgentStepOutcome{
			infraFailureReason: fmt.Sprintf("empty poll status for async %s %q", request.stepLabel, task.ExecutionID),
		}
	}

	switch pollStatus.State {
	case sandboxclient.AsyncTaskRunning:
		if !request.stepStartedAt.IsZero() && !r.now().Before(request.stepStartedAt.Add(request.timeout)) {
			return asyncAgentStepOutcome{timedOut: true}
		}
		return asyncAgentStepOutcome{running: true}
	case sandboxclient.AsyncTaskCompleted:
		return asyncAgentStepOutcome{completed: pollStatus}
	case sandboxclient.AsyncTaskNotFound:
		return asyncAgentStepOutcome{
			infraFailureReason: fmt.Sprintf("async %s %q not found in sandbox", request.stepLabel, task.ExecutionID),
		}
	default:
		return asyncAgentStepOutcome{
			infraFailureReason: fmt.Sprintf("unexpected async %s state %q for %q", request.stepLabel, pollStatus.State, task.ExecutionID),
		}
	}
}

func (r *RunReconciler) taskStepTimeout(targetTask v1alpha1.ManifestEval) time.Duration {
	if targetTask.TimeoutSeconds != nil && *targetTask.TimeoutSeconds > 0 {
		return time.Duration(*targetTask.TimeoutSeconds) * time.Second
	}
	return r.executionStepTimeout()
}

func resolveStepStartedAt(candidates ...*metav1.Time) time.Time {
	for _, candidate := range candidates {
		if candidate != nil && !candidate.IsZero() {
			return candidate.Time
		}
	}
	return time.Time{}
}

func (r *RunReconciler) reconcileAgentSessionTask(
	ctx context.Context,
	run *v1alpha1.Run,
	task v1alpha1.EvalStatus,
	targetTask v1alpha1.ManifestEval,
	sandbox *sandboxv1beta1.Sandbox,
	pod *corev1.Pod,
	maxMessageBytes int,
) (*runningTaskDecision, *taskExecutionResult) {
	logger := log.FromContext(ctx).WithValues("task", task.ID, "run", run.Name)
	effectiveRange := EffectiveSampleRange(run.Spec)
	cohort := targetTask.Cohort
	if cohort == "" {
		cohort = v1alpha1.DefaultCohort
	}
	effectiveTimeoutSeconds := r.effectiveTaskCommandTimeoutSeconds(targetTask, run.Status.ExecutionDeadline)
	var effectiveResources *v1alpha1.EvalResources

	finishResult := func(result taskExecutionResult) (*runningTaskDecision, *taskExecutionResult) {
		result.taskID, result.cohort = task.ID, cohort
		if result.timeoutSeconds == 0 {
			result.timeoutSeconds = effectiveTimeoutSeconds
		}
		if result.resources == nil {
			result.resources = effectiveResources
		}
		if result.sampleRange == nil {
			result.sampleRange = effectiveRange
		}
		if result.finishedAt == nil {
			finishedAt := metav1.NewTime(r.now())
			result.finishedAt = &finishedAt
		}
		if result.phase == v1alpha1.EvalPhaseFailed && r.isExecutionDeadlineExceeded(run.Status.ExecutionDeadline) {
			result.cutOff = true
		}
		return nil, &result
	}
	infraFailure := func(reason string) (*runningTaskDecision, *taskExecutionResult) {
		decision := decideInfrastructureFailure(task, reason, sandbox, pod, maxMessageBytes)
		return &decision, nil
	}
	handleRPCError := func(reason string, rpcError error) (*runningTaskDecision, *taskExecutionResult) {
		if r.isExecutionDeadlineExceeded(run.Status.ExecutionDeadline) {
			return finishResult(taskExecutionResult{phase: v1alpha1.EvalPhaseFailed, cutOff: true})
		}
		if status.Code(rpcError) == codes.Unauthenticated {
			return finishResult(taskExecutionResult{phase: v1alpha1.EvalPhaseFailed, message: fmt.Sprintf("step task command failed: unauthenticated: %v", rpcError)})
		}
		logger.Error(rpcError, reason)
		return infraFailure(fmt.Sprintf("%s: %v", reason, rpcError))
	}

	if err := validateTaskTimeoutSeconds(targetTask); err != nil {
		return finishResult(taskExecutionResult{phase: v1alpha1.EvalPhaseFailed, message: err.Error()})
	}
	if err := discovery.ValidateEvalResources(targetTask); err != nil {
		return finishResult(taskExecutionResult{phase: v1alpha1.EvalPhaseFailed, message: err.Error()})
	}
	if err := discovery.ValidateEvalAgent(targetTask); err != nil {
		return finishResult(taskExecutionResult{phase: v1alpha1.EvalPhaseFailed, message: err.Error()})
	}
	effectiveResources = &v1alpha1.EvalResources{Limits: discovery.EvalResourceLimits(targetTask)}

	if r.isExecutionDeadlineExceeded(run.Status.ExecutionDeadline) {
		return finishResult(taskExecutionResult{phase: v1alpha1.EvalPhaseFailed, cutOff: true})
	}

	gkeClusterResourceName, gkeClusterEndpoint := taskGKECluster(run, task.ID)
	taskEnv := evalProcessEnv(evalProcessEnvOptions{
		model:              run.Spec.Model,
		gcpProject:         taskGCPProject(run, task.ID),
		gkeCluster:         gkeClusterResourceName,
		gkeClusterEndpoint: gkeClusterEndpoint,
		prebuildInputHash:  prebuildInputHash(run, targetTask.Prebuild),
	})
	isolateRepo := needsAgentRepoIsolation(run, targetTask)

	sessionName := task.SessionName
	var session v1alpha1.Session
	sessionExists := false
	if sessionName == "" {
		sessionName = discovery.EvalSessionNameForRun(run.Name, task.ID, task.Restarts)
	}
	sessionKey := types.NamespacedName{Namespace: run.Namespace, Name: sessionName}
	if err := r.sessionReader().Get(ctx, sessionKey, &session); err == nil {
		sessionExists = true
	} else if !apierrors.IsNotFound(err) {
		logger.Error(err, "failed to get agent session", "session", sessionName)
		return nil, nil
	} else if task.SessionName != "" {
		return infraFailure(fmt.Sprintf("agent session %q not found", task.SessionName))
	}

	if !sessionExists {
		if r.AgentModel != nil || r.NewAgentModel != nil {
			if _, modelErr := r.agentModelForRun(run); modelErr != nil {
				return finishResult(taskExecutionResult{phase: v1alpha1.EvalPhaseFailed, message: modelErr.Error()})
			}
		}

		clientContext, clientCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.executionStepTimeout())
		sandboxClient, clientErr := r.newTaskSandboxClient(clientContext, run, task.ID, sandbox, pod)
		clientCancel()
		if clientErr != nil {
			return handleRPCError("failed to connect to task sandbox", clientErr)
		}
		defer func() {
			if closeErr := sandboxClient.Close(); closeErr != nil {
				logger.Error(closeErr, "failed to close sandbox client")
			}
		}()

		prepareExecutionID := asyncAgentPrepareExecutionID(run.Name, task)
		if len(targetTask.Agent.PrepareCommand) == 0 || task.ExecutionID != prepareExecutionID {
			r.ensureWorkspaceOutDir(ctx, logger, run, sandboxClient)
			if r.shouldPopulateRepoFromGitMirror(run, targetTask.RepoCheckout, pod) {
				if populateErr := r.populateSandboxRepoFromGitMirror(ctx, run, pod, sandboxClient); populateErr != nil {
					if errors.Is(populateErr, ErrGitMirrorNotReady) {
						logger.Info("Git-mirror sandbox not ready yet; waiting to populate agent eval sandbox")
						return nil, nil
					}
					return handleRPCError("failed to populate repository from git-mirror", populateErr)
				}
			}
		}

		if len(targetTask.Agent.PrepareCommand) > 0 {
			var prepareCwd string
			if task.ExecutionID != prepareExecutionID {
				prepareCwdContext, prepareCwdCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.executionStepTimeout())
				prepareCwd = resolveSandboxWorkingDir(prepareCwdContext, run, targetTask.RepoCheckout, targetTask.Workdir, evalPhasePrepare, sandboxClient)
				prepareCwdCancel()
			}
			stepOutcome := r.reconcileAsyncAgentStep(ctx, logger, run, task, sandbox, pod, sandboxClient, asyncAgentStepRequest{
				stepLabel:          "agent prepare command",
				alreadyStarted:     task.ExecutionID == prepareExecutionID,
				executionID:        prepareExecutionID,
				allowAlreadyExists: true,
				processConfig: sandboxclient.ProcessConfig{
					Command: targetTask.Agent.PrepareCommand,
					Cwd:     prepareCwd,
					Env:     taskEnv,
				},
				timeout:       r.taskStepTimeout(targetTask),
				stepStartedAt: resolveStepStartedAt(task.StepStartedAt, task.StartedAt),
			})
			switch {
			case stepOutcome.decision != nil:
				return stepOutcome.decision, nil
			case stepOutcome.rpcError != nil:
				return handleRPCError(stepOutcome.rpcErrorReason, stepOutcome.rpcError)
			case stepOutcome.infraFailureReason != "":
				return infraFailure(stepOutcome.infraFailureReason)
			case stepOutcome.running:
				return nil, nil
			case stepOutcome.timedOut:
				failedResult, _ := r.handleStepExecutionFailure(ctx, run.Name, "agent prepare command", true, nil, context.DeadlineExceeded, task.ID, effectiveRange)
				failedResult.timeoutSeconds = effectiveTimeoutSeconds
				failedResult.resources = effectiveResources
				return finishResult(failedResult)
			case stepOutcome.completed.ExitCode != 0:
				execResult := &sandboxclient.ExecuteResult{ExitCode: stepOutcome.completed.ExitCode, Stdout: stepOutcome.completed.Stdout, Stderr: stepOutcome.completed.Stderr}
				failedResult, _ := r.handleStepExecutionFailure(ctx, run.Name, "agent prepare command", false, execResult, nil, task.ID, effectiveRange)
				failedResult.timeoutSeconds = effectiveTimeoutSeconds
				failedResult.resources = effectiveResources
				return finishResult(failedResult)
			}
		}

		var instruction string
		if _, isRepoInstruction := discovery.ResolveRepoRelativeInstructionPath(targetTask.Agent.InstructionPath); isolateRepo && isRepoInstruction {
			stagedInstruction, loadErr := r.loadStagedRepoInstruction(run, targetTask.Agent.InstructionPath)
			if loadErr != nil {
				if errors.Is(loadErr, errStagedVerifyInputMissing) {
					return nil, nil
				}
				return finishResult(taskExecutionResult{
					phase:          v1alpha1.EvalPhaseFailed,
					message:        loadErr.Error(),
					timeoutSeconds: effectiveTimeoutSeconds,
					resources:      effectiveResources,
				})
			}
			instruction = stagedInstruction
		} else {
			var failedResult *taskExecutionResult
			instruction, failedResult = r.readAgentSessionInstruction(ctx, run, task.ID, sandboxClient, targetTask, effectiveTimeoutSeconds, effectiveResources, effectiveRange)
			if failedResult != nil {
				return finishResult(*failedResult)
			}
		}

		agentCwdContext, agentCwdCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.executionStepTimeout())
		agentWorkingDir := resolveSandboxWorkingDir(agentCwdContext, run, targetTask.RepoCheckout, targetTask.Workdir, evalPhaseAgent, sandboxClient)
		agentCwdCancel()

		agentTimeout := r.executionStepTimeout()
		if targetTask.Agent.TimeoutSeconds != nil && *targetTask.Agent.TimeoutSeconds > 0 {
			agentTimeout = time.Duration(*targetTask.Agent.TimeoutSeconds) * time.Second
		}
		deadlineTime := r.now().Add(agentTimeout)
		if run.Status.ExecutionDeadline != nil && run.Status.ExecutionDeadline.Time.Before(deadlineTime) {
			deadlineTime = run.Status.ExecutionDeadline.Time
		}
		sessionDeadline := metav1.NewTime(deadlineTime)

		var sessionMaxSteps int32
		if targetTask.Agent.MaxSteps != nil && *targetTask.Agent.MaxSteps > 0 {
			sessionMaxSteps = int32(*targetTask.Agent.MaxSteps)
		}

		sessionSpec := v1alpha1.SessionSpec{
			RunName:     run.Name,
			EvalID:      task.ID,
			EvalAttempt: int32(task.Restarts),
			Model:       run.Spec.Model,
			Instruction: instruction,
			Sandbox: v1alpha1.SessionSandboxReference{
				Name:           sandbox.Name,
				Namespace:      sandbox.Namespace,
				AuthSecretName: discovery.EvalAuthSecretNameForRun(run.Name, task.ID),
			},
			WorkingDir: agentWorkingDir,
			Env:        taskEnv,
			MaxSteps:   sessionMaxSteps,
			Deadline:   &sessionDeadline,
		}
		sessionAnnotations := map[string]string{
			discovery.AnnotationEvalID: task.ID,
		}
		if rawMode := strings.TrimSpace(run.Annotations[discovery.AnnotationModelCacheMode]); rawMode != "" {
			sessionAnnotations[discovery.AnnotationModelCacheMode] = rawMode
		}
		newSession := &v1alpha1.Session{
			ObjectMeta: metav1.ObjectMeta{
				Name:        sessionName,
				Namespace:   run.Namespace,
				Labels:      sessionSpec.Labels(),
				Annotations: sessionAnnotations,
			},
			Spec: sessionSpec,
		}
		if r.Scheme != nil && (r.RunClient == nil || r.SessionClient != nil) {
			if err := controllerutil.SetControllerReference(run, newSession, r.Scheme); err != nil {
				return finishResult(taskExecutionResult{phase: v1alpha1.EvalPhaseFailed, message: fmt.Sprintf("failed to set owner reference on agent session: %v", err)})
			}
		}
		if createErr := r.sessionClient().Create(ctx, newSession); createErr != nil && !apierrors.IsAlreadyExists(createErr) {
			logger.Error(createErr, "failed to create agent session", "session", sessionName)
			return nil, nil
		}
		r.nudgeSessionNow(run.Namespace, run.Name, run.Namespace, sessionName)
		return &runningTaskDecision{action: runningTaskActionRecordSession, sessionName: sessionName}, nil
	}

	if !session.Status.Phase.IsTerminal() {
		r.nudgeSessionIfDue(run.Namespace, run.Name, session.Namespace, session.Name)
		if task.SessionName == "" {
			return &runningTaskDecision{action: runningTaskActionRecordSession, sessionName: session.Name}, nil
		}
		return nil, nil
	}
	r.forgetSessionNudge(sessionKey)

	loadAgentOutcome := func() (agentPhaseOutcome, *taskTokensAndCost, bool) {
		var messageList v1alpha1.SessionMessageList
		if err := r.sessionReader().List(ctx, &messageList,
			client.InNamespace(session.Namespace),
			client.MatchingLabels{v1alpha1.LabelSession: session.Name},
		); err != nil {
			logger.Error(err, "failed to list session messages", "session", session.Name)
			return agentPhaseOutcome{}, nil, false
		}
		outcome := buildAgentOutcomeFromSession(&session, messageList.Items)
		if outcome.result != nil {
			r.storeAgentArtifact(ctx, logger, run, task.ID, outcome.result)
		}
		return outcome, r.computeAgentTokensAndCost(run.Spec.Model, outcome.result), true
	}

	appendLoopMessage := func(result *taskExecutionResult, outcome agentPhaseOutcome) {
		if outcome.loopEndingMessage == "" {
			return
		}
		if result.message == "" {
			result.message = outcome.loopEndingMessage
		} else {
			result.message = fmt.Sprintf("%s; %s", outcome.loopEndingMessage, result.message)
		}
	}

	if session.Status.Outcome == v1alpha1.SessionOutcomeModelError ||
		session.Status.Outcome == v1alpha1.SessionOutcomeFailed ||
		(session.Status.Phase == v1alpha1.SessionPhaseFailed && session.Status.Outcome == "") {
		_, tokensAndCost, ok := loadAgentOutcome()
		if !ok {
			return nil, nil
		}
		errorMessage := session.Status.Message
		if errorMessage == "" {
			errorMessage = "model error"
		}
		failureText := fmt.Sprintf("agent session failed: %s", truncateMessage(errorMessage, r.maxMessageBytes()))
		if session.Status.Outcome == v1alpha1.SessionOutcomeModelError || session.Status.Outcome == "" {
			failureText = fmt.Sprintf("agent model error: %s", truncateMessage(errorMessage, r.maxMessageBytes()))
		}
		failedResult := taskExecutionResult{
			phase:   v1alpha1.EvalPhaseFailed,
			message: failureText,
		}
		applyTokensAndCost(&failedResult, tokensAndCost)
		return finishResult(failedResult)
	}

	clientContext, clientCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.executionStepTimeout())
	sandboxClient, clientErr := r.newTaskSandboxClient(clientContext, run, task.ID, sandbox, pod)
	clientCancel()
	if clientErr != nil {
		return handleRPCError("failed to connect to task sandbox for verify", clientErr)
	}
	defer func() {
		if closeErr := sandboxClient.Close(); closeErr != nil {
			logger.Error(closeErr, "failed to close sandbox client")
		}
	}()

	verifyAlreadyStarted := isAsyncAgentVerifyExecutionID(run.Name, task)
	verifyExecutionID := task.ExecutionID
	if !verifyAlreadyStarted {
		generatedExecutionID, idErr := newAsyncAgentVerifyExecutionID(run.Name, task)
		if idErr != nil {
			return infraFailure(fmt.Sprintf("failed to generate verify execution ID: %v", idErr))
		}
		verifyExecutionID = generatedExecutionID
	}

	var verifyCwd string
	if !verifyAlreadyStarted {
		if isolateRepo {
			if pushErr := r.pushStagedVerifyArchive(ctx, run, targetTask, sandboxClient); pushErr != nil {
				var isolationErr *repoIsolationError
				if errors.As(pushErr, &isolationErr) && isolationErr.transient {
					return handleRPCError("failed to push verification files before verify", pushErr)
				}
				if errors.Is(pushErr, errStagedVerifyInputMissing) {
					return nil, nil
				}
				agentOutcome, tokensAndCost, ok := loadAgentOutcome()
				if !ok {
					return nil, nil
				}
				failedResult := taskExecutionResult{
					phase:          v1alpha1.EvalPhaseFailed,
					message:        pushErr.Error(),
					timeoutSeconds: effectiveTimeoutSeconds,
					resources:      effectiveResources,
				}
				applyTokensAndCost(&failedResult, tokensAndCost)
				appendLoopMessage(&failedResult, agentOutcome)
				return finishResult(failedResult)
			}
		}
		verifyCwdContext, verifyCwdCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.executionStepTimeout())
		verifyCwd = resolveSandboxWorkingDir(verifyCwdContext, run, targetTask.RepoCheckout, targetTask.Workdir, evalPhaseVerify, sandboxClient)
		verifyCwdCancel()
	}

	stepOutcome := r.reconcileAsyncAgentStep(ctx, logger, run, task, sandbox, pod, sandboxClient, asyncAgentStepRequest{
		stepLabel:          "agent verify command",
		alreadyStarted:     verifyAlreadyStarted,
		executionID:        verifyExecutionID,
		allowAlreadyExists: false,
		processConfig: sandboxclient.ProcessConfig{
			Command: targetTask.Command,
			Cwd:     verifyCwd,
			Env:     taskEnv,
		},
		timeout:       r.taskStepTimeout(targetTask),
		stepStartedAt: resolveStepStartedAt(task.StepStartedAt, session.Status.FinishedAt, task.StartedAt),
	})
	switch {
	case stepOutcome.decision != nil:
		return stepOutcome.decision, nil
	case stepOutcome.rpcError != nil:
		return handleRPCError(stepOutcome.rpcErrorReason, stepOutcome.rpcError)
	case stepOutcome.infraFailureReason != "":
		return infraFailure(stepOutcome.infraFailureReason)
	case stepOutcome.running:
		return nil, nil
	}

	agentOutcome, tokensAndCost, ok := loadAgentOutcome()
	if !ok {
		return nil, nil
	}

	if stepOutcome.timedOut || stepOutcome.completed.ExitCode != 0 {
		var execResult *sandboxclient.ExecuteResult
		var execErr error
		if stepOutcome.timedOut {
			execErr = context.DeadlineExceeded
		} else {
			execResult = &sandboxclient.ExecuteResult{
				ExitCode: stepOutcome.completed.ExitCode,
				Stdout:   stepOutcome.completed.Stdout,
				Stderr:   stepOutcome.completed.Stderr,
			}
		}
		failedResult, _ := r.handleStepExecutionFailure(ctx, run.Name, "task command", stepOutcome.timedOut, execResult, execErr, task.ID, effectiveRange)
		failedResult.timeoutSeconds = effectiveTimeoutSeconds
		failedResult.resources = effectiveResources
		applyTokensAndCost(&failedResult, tokensAndCost)
		appendLoopMessage(&failedResult, agentOutcome)
		if !r.isExecutionDeadlineExceeded(run.Status.ExecutionDeadline) {
			failedResult.artifacts = r.captureTaskExtraArtifacts(ctx, run, task.ID, sandboxClient)
		}
		return finishResult(failedResult)
	}

	startTime := r.now()
	if task.StartedAt != nil {
		startTime = task.StartedAt.Time
	}
	completedResult := r.finalizeSandboxTaskResult(ctx, run, task.ID, sandboxClient, effectiveRange, startTime, effectiveTimeoutSeconds, effectiveResources, agentOutcome, tokensAndCost)
	appendLoopMessage(&completedResult, agentOutcome)
	if !r.isExecutionDeadlineExceeded(run.Status.ExecutionDeadline) {
		completedResult.artifacts = r.captureTaskExtraArtifacts(ctx, run, task.ID, sandboxClient)
	}
	return finishResult(completedResult)
}

type sandboxResultFormat int

const (
	sandboxResultFormatStandard sandboxResultFormat = iota
	sandboxResultFormatHarborJSON
	sandboxResultFormatHarborText
)

type sandboxResultCandidate struct {
	path   string
	format sandboxResultFormat
}

var sandboxResultCandidates = []sandboxResultCandidate{
	{path: "/out/results.json", format: sandboxResultFormatStandard},
	{path: "/logs/verifier/reward.json", format: sandboxResultFormatHarborJSON},
	{path: "/logs/verifier/reward.txt", format: sandboxResultFormatHarborText},
	{path: "/out/reward.json", format: sandboxResultFormatHarborJSON},
	{path: "/out/reward.txt", format: sandboxResultFormatHarborText},
}

func readSandboxEvalResults(ctx context.Context, sandboxClient sandboxclient.Client) ([]byte, sandboxResultCandidate, error) {
	for _, candidate := range sandboxResultCandidates {
		data, err := readFileWithTimeout(ctx, sandboxClient, candidate.path)
		if err == nil {
			return data, candidate, nil
		}
		if !errors.Is(err, os.ErrNotExist) {
			return nil, sandboxResultCandidate{}, err
		}
	}
	return nil, sandboxResultCandidate{}, fmt.Errorf("results file not found (checked /out/results.json, /logs/verifier/reward.json, /logs/verifier/reward.txt, /out/reward.json, /out/reward.txt): %w", os.ErrNotExist)
}

func (r *RunReconciler) finalizeSandboxTaskResult(ctx context.Context, run *v1alpha1.Run, taskID string, sbClient sandboxclient.Client, effRange *v1alpha1.SampleRange, startTime time.Time, effectiveTimeoutSeconds int, effectiveResources *v1alpha1.EvalResources, agentOutcome agentPhaseOutcome, tokensAndCost *taskTokensAndCost) taskExecutionResult {
	logger := log.FromContext(ctx).WithValues("task", taskID, "run", run.Name)

	// Step 2: Read /out/results.json (or Harbor reward fallback) via sandboxd ReadFile
	readContext, readCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.executionStepTimeout())
	resultsBytes, resultSource, readErr := readSandboxEvalResults(readContext, sbClient)
	readCancel()
	if failedResult, failed := r.handleStepReadFailure(ctx, run.Name, "results file", readContext, readErr, taskID, effRange); failed {
		failedResult.timeoutSeconds = effectiveTimeoutSeconds
		failedResult.resources = effectiveResources
		applyTokensAndCost(&failedResult, tokensAndCost)
		return failedResult
	}

	// Step 3: Classify, parse, and validate results
	var (
		aggregates             *artifacts.EvalAggregates
		sampleSummaries        []artifacts.EvalSampleSummary
		scorer                 string
		possibleSamples        int
		latency                *artifacts.EvalLatency
		effectiveTokensAndCost = tokensAndCost
		parseErr               error
		artifactKind           artifacts.ArtifactKind
	)

	switch resultSource.format {
	case sandboxResultFormatHarborJSON, sandboxResultFormatHarborText:
		var reward *artifacts.HarborReward
		if resultSource.format == sandboxResultFormatHarborJSON {
			reward, parseErr = artifacts.ParseHarborRewardJSON(resultsBytes)
		} else {
			reward, parseErr = artifacts.ParseHarborRewardText(resultsBytes)
		}
		if parseErr != nil {
			parseErr = fmt.Errorf("parse %s: %w", resultSource.path, parseErr)
		} else {
			resultsBytes, parseErr = artifacts.HarborRewardToInspectLog(reward, taskID, run.Spec.Model)
			if parseErr == nil {
				artifactKind = artifacts.ArtifactKindInspectLog
				aggregates, parseErr = artifacts.ParseInspectLog(resultsBytes)
			}
		}
	default:
		artifactKind = artifacts.ClassifyArtifact(resultsBytes)
		switch artifactKind {
		case artifacts.ArtifactKindInspectLog:
			aggregates, parseErr = artifacts.ParseInspectLog(resultsBytes)
		case artifacts.ArtifactKindResultsFile:
			aggregates, sampleSummaries, parseErr = artifacts.ParseSandboxResults(resultsBytes)
			if parseErr == nil {
				scorer = defaultSandboxScorer
				possibleSamples = aggregates.Samples
			}
		case artifacts.ArtifactKindDevOpsBench:
			resultsBytes, parseErr = artifacts.DevOpsBenchToInspectLog(resultsBytes, taskID, run.Spec.Model)
			if parseErr != nil {
				parseErr = fmt.Errorf("parse %s: %w", resultSource.path, parseErr)
			} else {
				artifactKind = artifacts.ArtifactKindInspectLog
				aggregates, parseErr = artifacts.ParseInspectLog(resultsBytes)
			}
		default:
			parseErr = fmt.Errorf("unrecognized results format: expected Inspect AI JSON (version > 0), results schemaVersion 1, or devops-bench JSON")
		}
	}

	if parseErr != nil {
		message := fmt.Sprintf("failed to parse results file: %v", parseErr)
		logger.Error(parseErr, "Task step parse results failed", "task", taskID)
		failedResult := taskExecutionResult{
			taskID:         taskID,
			phase:          v1alpha1.EvalPhaseFailed,
			message:        message,
			sampleRange:    effRange,
			timeoutSeconds: effectiveTimeoutSeconds,
			resources:      effectiveResources,
		}
		applyTokensAndCost(&failedResult, effectiveTokensAndCost)
		return failedResult
	}

	resultsToStore := resultsBytes
	storedArtifactKind := artifactKind
	if agentOutcome.result != nil {
		enrichedResults, enrichErr := enrichSandboxResultsAsInspectLog(resultsBytes, artifactKind, taskID, run.Spec.Model, agentOutcome)
		if enrichErr != nil {
			logger.Error(enrichErr, "Failed to enrich results with agent trajectory, storing original results", "task", taskID)
		} else {
			resultsToStore = enrichedResults
			storedArtifactKind = artifacts.ArtifactKindInspectLog
		}
	}

	if storedArtifactKind == artifacts.ArtifactKindInspectLog {
		var extractError error
		extractedSummaries, extractedScorer, extractError := artifacts.ExtractEvalSampleSummaries(resultsToStore)
		if extractError != nil {
			logger.V(1).Info("failed to extract task sample summaries from inspect log", "task", taskID, "error", extractError)
		} else {
			sampleSummaries = extractedSummaries
			if extractedScorer != "" {
				scorer = extractedScorer
			}
		}
		if effectiveTokensAndCost == nil {
			inspectTokens, tokenError := artifacts.ExtractInspectTokens(resultsToStore)
			if tokenError != nil {
				logger.V(1).Info("failed to extract tokens from inspect log", "task", taskID, "error", tokenError)
			} else if inspectTokens != nil {
				effectiveTokensAndCost = r.computeInspectTokensAndCost(run.Spec.Model, inspectTokens)
			}
		}
		latency, extractError = artifacts.ExtractInspectLatency(resultsToStore)
		if extractError != nil {
			logger.V(1).Info("failed to extract latency from inspect log", "task", taskID, "error", extractError)
		}
		possibleSamples, extractError = artifacts.ExtractInspectDatasetSamples(resultsToStore)
		if extractError != nil {
			logger.V(1).Info("failed to extract dataset samples from inspect log", "task", taskID, "error", extractError)
		}
	}
	errorSummary := r.boundErrorSummary(aggregates.ErrorSummary)

	// Step 4: Compute statistics
	successRate, successRateCI, successRateSD := computeTaskAggregateStats(aggregates)
	finishTime := r.now()
	planned := computeSamplesPlanned(effRange, run.Spec.Limit, possibleSamples)

	// Step 5: Store artifact
	var artifactSampleRange *artifacts.SampleRange
	if effRange != nil {
		artifactSampleRange = &artifacts.SampleRange{
			Start: effRange.Start,
			End:   effRange.End,
		}
	}
	var metaTokens *artifacts.EvalTokens
	var metaCostUSD *float64
	var metaCostSource v1alpha1.CostSource
	if effectiveTokensAndCost != nil {
		metaTokens = effectiveTokensAndCost.artifactTokens
		metaCostUSD = effectiveTokensAndCost.costUSD
		metaCostSource = effectiveTokensAndCost.costSource
	}
	meta := artifacts.RunMetadata{
		RunName:           run.Name,
		RunNamespace:      run.Namespace,
		ControllerVersion: r.controllerVersion(),
		EvalID:            taskID,
		Model:             run.Spec.Model,
		Commit:            run.Spec.Repo.Commit,
		Scorer:            scorer,
		SampleCount:       aggregates.Samples,
		Samples:           sampleSummaries,
		Successes:         aggregates.Successes,
		MeanScore:         aggregates.MeanScore,
		SuccessRate:       successRate,
		SuccessRateCI:     successRateCI,
		SuccessRateSD:     successRateSD,
		StartedAt:         &startTime,
		FinishedAt:        &finishTime,
		SampleRange:       artifactSampleRange,
		Tokens:            metaTokens,
		Latency:           latency,
		CostUSD:           metaCostUSD,
		CostSource:        metaCostSource,
		PossibleSamples:   possibleSamples,
	}
	sinkContext, sinkCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.artifactSinkTimeout())
	storedArtifact, storeErr := artifacts.StoreArtifactWithTimeout(sinkContext, r.artifactSink(), meta, "results.json", resultsToStore)
	sinkCancel()
	if storeErr != nil {
		message := fmt.Sprintf("failed to store artifact: %v", storeErr)
		logger.Error(storeErr, "Failed to store artifact in sink", "task", taskID)
		failedResult := taskExecutionResult{
			taskID:          taskID,
			phase:           v1alpha1.EvalPhaseFailed,
			samples:         aggregates.Samples,
			successes:       aggregates.Successes,
			meanScore:       aggregates.MeanScore,
			message:         message,
			errorSamples:    aggregates.ErrorSamples,
			errorSummary:    errorSummary,
			sampleRange:     effRange,
			possibleSamples: possibleSamples,
			timeoutSeconds:  effectiveTimeoutSeconds,
			resources:       effectiveResources,
		}
		applyTokensAndCost(&failedResult, effectiveTokensAndCost)
		return failedResult
	}
	logPath := storedArtifact.Location
	logHash := storedArtifact.Hash

	if aggregates.Samples == 0 {
		message := "no scored samples"
		logger.Error(errors.New(message), "Task completed without scored samples", "task", taskID)
		failedResult := taskExecutionResult{
			taskID:          taskID,
			phase:           v1alpha1.EvalPhaseFailed,
			message:         message,
			errorSamples:    aggregates.ErrorSamples,
			errorSummary:    errorSummary,
			logPath:         logPath,
			logHash:         logHash,
			sampleRange:     effRange,
			possibleSamples: possibleSamples,
			timeoutSeconds:  effectiveTimeoutSeconds,
			resources:       effectiveResources,
		}
		applyTokensAndCost(&failedResult, effectiveTokensAndCost)
		return failedResult
	}

	var v1Latency *v1alpha1.EvalLatency
	if latency != nil {
		v1Latency = &v1alpha1.EvalLatency{
			P50: latency.P50,
			P95: latency.P95,
		}
	}

	completedResult := taskExecutionResult{
		taskID:          taskID,
		phase:           v1alpha1.EvalPhaseCompleted,
		timeoutSeconds:  effectiveTimeoutSeconds,
		resources:       effectiveResources,
		samples:         aggregates.Samples,
		successes:       aggregates.Successes,
		meanScore:       aggregates.MeanScore,
		successRate:     successRate,
		successRateCI:   successRateCI,
		successRateSD:   successRateSD,
		latency:         v1Latency,
		possibleSamples: possibleSamples,
		samplesDone:     aggregates.Samples,
		samplesPlanned:  planned,
		errorSamples:    aggregates.ErrorSamples,
		errorSummary:    errorSummary,
		logPath:         logPath,
		logHash:         logHash,
		sampleRange:     effRange,
	}
	applyTokensAndCost(&completedResult, effectiveTokensAndCost)
	return completedResult
}

func isCommandOnlySandboxTask(task *v1alpha1.ManifestEval) bool {
	return task != nil && isSandboxTask(*task) && len(task.Command) > 0 && task.Agent == nil
}

func isInspectEvalTask(task *v1alpha1.ManifestEval) bool {
	return task != nil && !isSandboxTask(*task)
}

func asyncTaskExecutionID(runName string, task v1alpha1.EvalStatus) string {
	return fmt.Sprintf("%s-attempt-%d", discovery.EvalSandboxNameForRun(runName, task.ID), task.Restarts)
}

func asyncAgentPrepareExecutionID(runName string, task v1alpha1.EvalStatus) string {
	return fmt.Sprintf("%s-prepare", asyncTaskExecutionID(runName, task))
}

func asyncAgentVerifyExecutionIDPrefix(runName string, task v1alpha1.EvalStatus) string {
	return fmt.Sprintf("%s-verify-", asyncTaskExecutionID(runName, task))
}

func isAsyncAgentVerifyExecutionID(runName string, task v1alpha1.EvalStatus) bool {
	return strings.HasPrefix(task.ExecutionID, asyncAgentVerifyExecutionIDPrefix(runName, task))
}

func newAsyncAgentVerifyExecutionID(runName string, task v1alpha1.EvalStatus) (string, error) {
	var nonce [8]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return "", err
	}
	return asyncAgentVerifyExecutionIDPrefix(runName, task) + hex.EncodeToString(nonce[:]), nil
}

func (r *RunReconciler) newTaskSandboxClient(ctx context.Context, run *v1alpha1.Run, taskID string, sandbox *sandboxv1beta1.Sandbox, pod *corev1.Pod) (sandboxclient.Client, error) {
	authToken, err := r.ensureTaskAuthToken(ctx, run, taskID, types.NamespacedName{Namespace: sandbox.Namespace, Name: sandbox.Name})
	if err != nil {
		return nil, fmt.Errorf("failed to get task auth token: %w", err)
	}
	if r.SandboxClient != nil {
		return r.SandboxClient, nil
	}
	var options []sandboxclient.Option
	if authToken != "" {
		options = append(options, sandboxclient.WithAuthToken(authToken))
	}
	if tlsConfig := r.pki().ClientTLSConfig(sandbox.Name, sandbox.Namespace); tlsConfig != nil {
		options = append(options, sandboxclient.WithTLSConfig(tlsConfig))
	}
	options = append(options,
		sandboxclient.WithRESTPort(discovery.SandboxRESTPort(pod)),
		sandboxclient.WithWorkspaceRoot(discovery.SandboxWorkspaceRootForPod(pod)),
	)
	factory := r.ClientFactory
	if factory == nil {
		factory = sandboxclient.DefaultFactory()
	}
	sandboxClient, err := factory.NewClient(pod.Status.PodIP, options...)
	if err != nil {
		return nil, fmt.Errorf("failed to create sandbox client: %w", err)
	}
	return sandboxClient, nil
}

func (r *RunReconciler) reconcileAsyncSandboxTask(ctx context.Context, run *v1alpha1.Run, task v1alpha1.EvalStatus, targetTask v1alpha1.ManifestEval, sandbox *sandboxv1beta1.Sandbox, pod *corev1.Pod, maxMessageBytes int) (*runningTaskDecision, *taskExecutionResult) {
	logger := log.FromContext(ctx).WithValues("task", task.ID, "run", run.Name)
	effectiveRange := EffectiveSampleRange(run.Spec)
	cohort := targetTask.Cohort
	if cohort == "" {
		cohort = v1alpha1.DefaultCohort
	}
	effectiveTimeoutSeconds := task.TimeoutSeconds
	if effectiveTimeoutSeconds <= 0 {
		effectiveTimeoutSeconds = r.effectiveTaskCommandTimeoutSeconds(targetTask, run.Status.ExecutionDeadline)
	}
	var effectiveResources *v1alpha1.EvalResources

	finishResult := func(result taskExecutionResult) (*runningTaskDecision, *taskExecutionResult) {
		result.taskID, result.cohort = task.ID, cohort
		if result.timeoutSeconds == 0 {
			result.timeoutSeconds = effectiveTimeoutSeconds
		}
		if result.resources == nil {
			result.resources = effectiveResources
		}
		if result.sampleRange == nil {
			result.sampleRange = effectiveRange
		}
		if result.finishedAt == nil {
			finishedAt := metav1.NewTime(r.now())
			result.finishedAt = &finishedAt
		}
		if result.phase == v1alpha1.EvalPhaseFailed && r.isExecutionDeadlineExceeded(run.Status.ExecutionDeadline) {
			result.cutOff = true
		}
		return nil, &result
	}
	infraFailure := func(reason string) (*runningTaskDecision, *taskExecutionResult) {
		decision := decideInfrastructureFailure(task, reason, sandbox, pod, maxMessageBytes)
		return &decision, nil
	}
	handleRPCError := func(reason string, rpcError error) (*runningTaskDecision, *taskExecutionResult) {
		if r.isExecutionDeadlineExceeded(run.Status.ExecutionDeadline) {
			return finishResult(taskExecutionResult{phase: v1alpha1.EvalPhaseFailed, cutOff: true})
		}
		if status.Code(rpcError) == codes.Unauthenticated {
			return finishResult(taskExecutionResult{phase: v1alpha1.EvalPhaseFailed, message: fmt.Sprintf("step task command failed: unauthenticated: %v", rpcError)})
		}
		logger.Error(rpcError, reason)
		return infraFailure(fmt.Sprintf("%s: %v", reason, rpcError))
	}

	if task.ExecutionID == "" {
		if err := validateTaskTimeoutSeconds(targetTask); err != nil {
			return finishResult(taskExecutionResult{phase: v1alpha1.EvalPhaseFailed, message: err.Error()})
		}
		if err := discovery.ValidateEvalResources(targetTask); err != nil {
			return finishResult(taskExecutionResult{phase: v1alpha1.EvalPhaseFailed, message: err.Error()})
		}
	}
	effectiveResources = &v1alpha1.EvalResources{Limits: discovery.EvalResourceLimits(targetTask)}

	if task.ExecutionID != "" {
		if r.isExecutionDeadlineExceeded(run.Status.ExecutionDeadline) {
			return finishResult(taskExecutionResult{phase: v1alpha1.EvalPhaseFailed, cutOff: true})
		}
		taskTimeout := r.executionStepTimeout()
		if task.TimeoutSeconds > 0 {
			taskTimeout = time.Duration(task.TimeoutSeconds) * time.Second
		} else if targetTask.TimeoutSeconds != nil {
			taskTimeout = time.Duration(*targetTask.TimeoutSeconds) * time.Second
		}
		if task.StartedAt != nil && !r.now().Before(task.StartedAt.Time.Add(taskTimeout)) {
			timedOutResult := taskExecutionResult{phase: v1alpha1.EvalPhaseFailed, message: "step task command failed: sandbox did not report completion"}
			timedOutResult.artifacts = r.captureTaskExtraArtifactsFromSandbox(ctx, run, task.ID, sandbox, pod)
			return finishResult(timedOutResult)
		}
	}

	clientContext, clientCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.executionStepTimeout())
	sandboxClient, err := r.newTaskSandboxClient(clientContext, run, task.ID, sandbox, pod)
	clientCancel()
	if err != nil {
		return handleRPCError("failed to connect to task sandbox", err)
	}
	defer func() {
		if closeErr := sandboxClient.Close(); closeErr != nil {
			logger.Error(closeErr, "failed to close sandbox client")
		}
	}()

	if task.ExecutionID == "" {
		mkdirContext, mkdirCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.executionStepTimeout())
		if _, mkdirErr := executeSandboxWithTimeout(mkdirContext, sandboxClient, sandboxclient.ProcessConfig{Command: []string{"mkdir", "-p", discovery.SandboxOutDirectory}}); mkdirErr != nil {
			logger.V(1).Info("mkdir sandbox out directory returned error", "path", discovery.SandboxOutDirectory, "error", mkdirErr)
		}
		mkdirCancel()

		if r.shouldPopulateRepoFromGitMirror(run, targetTask.RepoCheckout, pod) {
			if populateErr := r.populateSandboxRepoFromGitMirror(ctx, run, pod, sandboxClient); populateErr != nil {
				if errors.Is(populateErr, ErrGitMirrorNotReady) {
					logger.Info("Git-mirror sandbox not ready yet; waiting to populate eval sandbox")
					return nil, nil
				}
				return handleRPCError("failed to populate repository from git-mirror", populateErr)
			}
		}

		cwdContext, cwdCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.executionStepTimeout())
		cwd := resolveSandboxWorkingDir(cwdContext, run, targetTask.RepoCheckout, targetTask.Workdir, evalPhaseCommand, sandboxClient)
		cwdCancel()
		executionID := asyncTaskExecutionID(run.Name, task)
		startContext, startCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.executionStepTimeout())
		startErr := sandboxClient.StartAsync(startContext, executionID, sandboxclient.ProcessConfig{
			Command: targetTask.Command,
			Cwd:     cwd,
			Env: evalProcessEnv(evalProcessEnvOptions{
				model:              run.Spec.Model,
				gcpProject:         task.GCPProject,
				gkeCluster:         task.GKECluster,
				gkeClusterEndpoint: task.GKEClusterEndpoint,
				prebuildInputHash:  prebuildInputHash(run, targetTask.Prebuild),
			}),
		})
		startCancel()
		if startErr != nil && !errors.Is(startErr, sandboxclient.ErrAsyncTaskAlreadyExists) {
			return handleRPCError(fmt.Sprintf("failed to start async task %q", executionID), startErr)
		}
		logger.Info("Started async task command", "executionID", executionID, "command", targetTask.Command, "cwd", cwd, "timeoutSeconds", effectiveTimeoutSeconds)
		return &runningTaskDecision{action: runningTaskActionRecordExecution, executionID: executionID, sandbox: sandbox, pod: pod}, nil
	}

	pollContext, pollCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.executionStepTimeout())
	pollStatus, pollErr := sandboxClient.PollAsync(pollContext, task.ExecutionID)
	pollCancel()
	if pollErr != nil {
		return handleRPCError(fmt.Sprintf("failed to poll async task %q", task.ExecutionID), pollErr)
	}
	if pollStatus == nil {
		return infraFailure(fmt.Sprintf("empty poll status for async task %q", task.ExecutionID))
	}

	switch pollStatus.State {
	case sandboxclient.AsyncTaskRunning:
		return nil, nil
	case sandboxclient.AsyncTaskCompleted:
		if pollStatus.ExitCode != 0 {
			execResult := &sandboxclient.ExecuteResult{ExitCode: pollStatus.ExitCode, Stdout: pollStatus.Stdout, Stderr: pollStatus.Stderr}
			failedResult, _ := r.handleStepExecutionFailure(ctx, run.Name, "task command", false, execResult, nil, task.ID, effectiveRange)
			failedResult.artifacts = r.captureTaskExtraArtifacts(ctx, run, task.ID, sandboxClient)
			return finishResult(failedResult)
		}
		startTime := r.now()
		if task.StartedAt != nil {
			startTime = task.StartedAt.Time
		}
		result := r.finalizeSandboxTaskResult(ctx, run, task.ID, sandboxClient, effectiveRange, startTime, effectiveTimeoutSeconds, effectiveResources, agentPhaseOutcome{}, nil)
		result.artifacts = r.captureTaskExtraArtifacts(ctx, run, task.ID, sandboxClient)
		return finishResult(result)
	case sandboxclient.AsyncTaskNotFound:
		return infraFailure(fmt.Sprintf("async task %q not found in sandbox", task.ExecutionID))
	default:
		return infraFailure(fmt.Sprintf("unexpected async task state %q for %q", pollStatus.State, task.ExecutionID))
	}
}

func (r *RunReconciler) reconcileAsyncInspectTask(ctx context.Context, run *v1alpha1.Run, task v1alpha1.EvalStatus, targetTask v1alpha1.ManifestEval, sandbox *sandboxv1beta1.Sandbox, pod *corev1.Pod, maxMessageBytes int) (*runningTaskDecision, *taskExecutionResult) {
	logger := log.FromContext(ctx).WithValues("task", task.ID, "run", run.Name)
	effectiveRange := EffectiveSampleRange(run.Spec)
	cohort := targetTask.Cohort
	if cohort == "" {
		cohort = v1alpha1.DefaultCohort
	}

	finishResult := func(result taskExecutionResult) (*runningTaskDecision, *taskExecutionResult) {
		result.taskID, result.cohort = task.ID, cohort
		if result.sampleRange == nil {
			result.sampleRange = effectiveRange
		}
		if result.finishedAt == nil {
			finishedAt := metav1.NewTime(r.now())
			result.finishedAt = &finishedAt
		}
		if result.phase == v1alpha1.EvalPhaseFailed && r.isExecutionDeadlineExceeded(run.Status.ExecutionDeadline) {
			result.cutOff = true
		}
		return nil, &result
	}
	infraFailure := func(reason string) (*runningTaskDecision, *taskExecutionResult) {
		decision := decideInfrastructureFailure(task, reason, sandbox, pod, maxMessageBytes)
		return &decision, nil
	}
	handleRPCError := func(reason string, rpcError error) (*runningTaskDecision, *taskExecutionResult) {
		if r.isExecutionDeadlineExceeded(run.Status.ExecutionDeadline) {
			return finishResult(taskExecutionResult{phase: v1alpha1.EvalPhaseFailed, cutOff: true})
		}
		if status.Code(rpcError) == codes.Unauthenticated {
			return finishResult(taskExecutionResult{phase: v1alpha1.EvalPhaseFailed, message: fmt.Sprintf("step inspect eval failed: unauthenticated: %v", rpcError)})
		}
		logger.Error(rpcError, reason)
		return infraFailure(fmt.Sprintf("%s: %v", reason, rpcError))
	}

	if r.isExecutionDeadlineExceeded(run.Status.ExecutionDeadline) {
		return finishResult(taskExecutionResult{phase: v1alpha1.EvalPhaseFailed, cutOff: true})
	}

	clientContext, clientCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.executionStepTimeout())
	sandboxClient, err := r.newTaskSandboxClient(clientContext, run, task.ID, sandbox, pod)
	clientCancel()
	if err != nil {
		return handleRPCError("failed to connect to task sandbox", err)
	}
	defer func() {
		if closeErr := sandboxClient.Close(); closeErr != nil {
			logger.Error(closeErr, "failed to close sandbox client")
		}
	}()

	if task.ExecutionID == "" {
		mkdirContext, mkdirCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.executionStepTimeout())
		if _, mkdirErr := executeSandboxWithTimeout(mkdirContext, sandboxClient, sandboxclient.ProcessConfig{Command: []string{"mkdir", "-p", discovery.SandboxOutDirectory}}); mkdirErr != nil {
			logger.V(1).Info("mkdir sandbox out directory returned error", "path", discovery.SandboxOutDirectory, "error", mkdirErr)
		}
		mkdirCancel()

		if r.shouldPopulateRepoFromGitMirror(run, targetTask.RepoCheckout, pod) {
			logger.Info("Starting eval step 1: populate repository from git-mirror", "commit", run.Spec.Repo.Commit)
			if populateErr := r.populateSandboxRepoFromGitMirror(ctx, run, pod, sandboxClient); populateErr != nil {
				if errors.Is(populateErr, ErrGitMirrorNotReady) {
					logger.Info("Git-mirror sandbox not ready yet; waiting to populate inspect eval sandbox")
					return nil, nil
				}
				return handleRPCError("failed to populate repository from git-mirror", populateErr)
			}
		} else {
			logger.Info("Starting task step 1: git clone", "url", run.Spec.Repo.URL)
			fetchResult, cloneErr := r.fetchOrCloneRepositoryWithRetry(
				ctx,
				sandboxClient,
				run.Status.ExecutionDeadline,
				r.executionStepTimeout(),
				run.Spec.Repo.URL,
				run.Spec.Repo.Commit,
			)
			if failedResult, failed := r.handleStepExecutionFailure(ctx, run.Name, "git clone", fetchResult.timedOut, fetchResult.executeResult, cloneErr, task.ID, effectiveRange); failed {
				if !r.isExecutionDeadlineExceeded(run.Status.ExecutionDeadline) {
					failedResult.artifacts = r.captureTaskExtraArtifacts(ctx, run, task.ID, sandboxClient)
				}
				return finishResult(failedResult)
			}

			logger.Info("Starting task step 2: git checkout", "commit", run.Spec.Repo.Commit, "shallowFetched", fetchResult.shallowFetched)
			checkoutContext, checkoutCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.executionStepTimeout())
			checkoutResult, checkoutErr := executeSandboxWithTimeout(checkoutContext, sandboxClient, checkoutRepositoryProcessConfig(run.Spec.Repo.Commit, fetchResult.shallowFetched))
			checkoutCancel()
			if failedResult, failed := r.handleStepExecutionFailure(ctx, run.Name, "git checkout", isStepTimeout(checkoutContext, checkoutErr), checkoutResult, checkoutErr, task.ID, effectiveRange); failed {
				if !r.isExecutionDeadlineExceeded(run.Status.ExecutionDeadline) {
					failedResult.artifacts = r.captureTaskExtraArtifacts(ctx, run, task.ID, sandboxClient)
				}
				return finishResult(failedResult)
			}
		}

		cwd := "repo"
		if targetTask.Workdir != "" {
			cwd = filepath.Join("repo", targetTask.Workdir)
		}
		inspectCmd := InspectEvalArgs(targetTask, run.Spec)
		if modelBaseURL := r.servicePortalModelBaseURL(); modelBaseURL != "" && !isMockModel(run.Spec.Model) {
			inspectCmd = append(inspectCmd, "--model-base-url", modelBaseURL)
		}

		executionID := asyncTaskExecutionID(run.Name, task)
		startContext, startCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.executionStepTimeout())
		startErr := sandboxClient.StartAsync(startContext, executionID, sandboxclient.ProcessConfig{
			Command: inspectCmd,
			Cwd:     cwd,
			Env: evalProcessEnv(evalProcessEnvOptions{
				model:              run.Spec.Model,
				gcpProject:         task.GCPProject,
				gkeCluster:         task.GKECluster,
				gkeClusterEndpoint: task.GKEClusterEndpoint,
				prebuildInputHash:  prebuildInputHash(run, targetTask.Prebuild),
			}),
		})
		startCancel()
		if startErr != nil && !errors.Is(startErr, sandboxclient.ErrAsyncTaskAlreadyExists) {
			return handleRPCError(fmt.Sprintf("failed to start async inspect eval %q", executionID), startErr)
		}
		logger.Info("Started async inspect eval", "executionID", executionID, "command", inspectCmd, "cwd", cwd)
		return &runningTaskDecision{action: runningTaskActionRecordExecution, executionID: executionID, sandbox: sandbox, pod: pod}, nil
	}

	pollContext, pollCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.executionStepTimeout())
	pollStatus, pollErr := sandboxClient.PollAsync(pollContext, task.ExecutionID)
	pollCancel()
	if pollErr != nil {
		return handleRPCError(fmt.Sprintf("failed to poll async inspect eval %q", task.ExecutionID), pollErr)
	}
	if pollStatus == nil {
		return infraFailure(fmt.Sprintf("empty poll status for async inspect eval %q", task.ExecutionID))
	}

	switch pollStatus.State {
	case sandboxclient.AsyncTaskRunning:
		return r.pollInspectTaskProgress(ctx, sandboxClient, run, task, effectiveRange, sandbox, pod), nil
	case sandboxclient.AsyncTaskCompleted:
		if pollStatus.ExitCode != 0 {
			execResult := &sandboxclient.ExecuteResult{ExitCode: pollStatus.ExitCode, Stdout: pollStatus.Stdout, Stderr: pollStatus.Stderr}
			failedResult, _ := r.handleStepExecutionFailure(ctx, run.Name, "inspect eval", false, execResult, nil, task.ID, effectiveRange)
			if !r.isExecutionDeadlineExceeded(run.Status.ExecutionDeadline) {
				failedResult.artifacts = r.captureTaskExtraArtifacts(ctx, run, task.ID, sandboxClient)
			}
			return finishResult(failedResult)
		}
		startTime := r.now()
		if task.StartedAt != nil {
			startTime = task.StartedAt.Time
		}
		result := r.finalizeInspectTaskResult(ctx, run, task.ID, sandboxClient, effectiveRange, startTime)
		if !r.isExecutionDeadlineExceeded(run.Status.ExecutionDeadline) {
			result.artifacts = r.captureTaskExtraArtifacts(ctx, run, task.ID, sandboxClient)
		}
		return finishResult(result)
	case sandboxclient.AsyncTaskNotFound:
		return infraFailure(fmt.Sprintf("async task %q not found in sandbox", task.ExecutionID))
	default:
		return infraFailure(fmt.Sprintf("unexpected async task state %q for %q", pollStatus.State, task.ExecutionID))
	}
}

func (r *RunReconciler) pollInspectTaskProgress(
	ctx context.Context,
	sandboxClient sandboxclient.Client,
	run *v1alpha1.Run,
	task v1alpha1.EvalStatus,
	effectiveRange *v1alpha1.SampleRange,
	sandbox *sandboxv1beta1.Sandbox,
	pod *corev1.Pod,
) *runningTaskDecision {
	logger := log.FromContext(ctx).WithValues("task", task.ID, "run", run.Name)

	now := r.now()
	var lastWriteTime time.Time
	if task.LastProgressAt != nil {
		lastWriteTime = task.LastProgressAt.Time
	} else if task.StartedAt != nil {
		lastWriteTime = task.StartedAt.Time
	}
	if !lastWriteTime.IsZero() && now.Sub(lastWriteTime) < r.minProgressWriteInterval() {
		return nil
	}

	pollStepContext, pollCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, 5*time.Second)
	lsResult, lsErr := executeSandboxWithTimeout(pollStepContext, sandboxClient, sandboxclient.ProcessConfig{
		Command: []string{"ls", "/out"},
	})
	pollCancel()
	if lsErr != nil || lsResult == nil || lsResult.ExitCode != 0 {
		logger.V(1).Info("poller ls /out returned error or non-zero", "error", lsErr)
		return nil
	}

	logFilename := latestInspectLogFilename(lsResult.Stdout)
	if logFilename == "" {
		return nil
	}

	readStepContext, readCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, 5*time.Second)
	logBytes, readErr := readFileWithTimeout(readStepContext, sandboxClient, filepath.Join("/out", logFilename))
	readCancel()
	if readErr != nil {
		var limitErr *discovery.LimitError
		if errors.As(readErr, &limitErr) {
			logger.V(1).Info("poller log exceeded ReadFile limit; skipping progress update", "limit", limitErr.Limit)
			return nil
		}
		logger.V(1).Info("poller ReadFile failed", "error", readErr)
		return nil
	}

	samplesCount, datasetSamples, parseErr := artifacts.ExtractInspectProgress(logBytes)
	if parseErr != nil {
		logger.V(1).Info("poller failed to parse log progress", "error", parseErr)
		return nil
	}

	if samplesCount <= task.SamplesDone {
		return nil
	}

	samplesPlanned := computeSamplesPlanned(effectiveRange, run.Spec.Limit, datasetSamples)
	nowMeta := metav1.NewTime(now)
	return &runningTaskDecision{
		action:         runningTaskActionUpdateProgress,
		samplesDone:    samplesCount,
		samplesPlanned: samplesPlanned,
		lastProgressAt: &nowMeta,
		sandbox:        sandbox,
		pod:            pod,
	}
}

func (r *RunReconciler) deleteSandboxIfMatching(ctx context.Context, sandboxKey types.NamespacedName, runNamespace, runName string) error {
	logger := log.FromContext(ctx)
	var sb sandboxv1beta1.Sandbox
	if err := r.Get(ctx, sandboxKey, &sb); err != nil {
		if apierrors.IsNotFound(err) {
			if _, ok := r.getAuthToken(sandboxKey.String()); ok {
				r.cleanupAuthToken(ctx, runNamespace, runName, sandboxKey)
			}
			return nil
		}
		return client.IgnoreNotFound(err)
	}
	if sb.Labels[discovery.LabelRunName] == runName && sb.Labels[discovery.LabelRunNamespace] == runNamespace {
		r.cleanupAuthToken(ctx, runNamespace, runName, sandboxKey)
		if err := r.Delete(ctx, &sb); err != nil && !apierrors.IsNotFound(err) {
			logger.Error(err, "failed to delete sandbox", "sandbox", sandboxKey.Name)
			return err
		}
		logger.Info("Deleted sandbox for run", "sandbox", sandboxKey.Name, "run", runName)
	}
	return nil
}

func (r *RunReconciler) archiveTerminalRun(ctx context.Context, run *v1alpha1.Run) {
	sink := r.artifactSink()
	if sink == nil || run == nil {
		return
	}
	sinkContext, sinkCancel := context.WithTimeout(ctx, r.artifactSinkTimeout())
	defer sinkCancel()
	if _, err := artifacts.StoreRunWithTimeout(sinkContext, sink, run); err != nil {
		log.FromContext(ctx).Error(err, "failed to persist terminal Run snapshot",
			"run", run.Name,
			"namespace", run.Namespace,
			"commit", run.Spec.Repo.Commit,
			"phase", run.Status.Phase,
		)
	}
}

func (r *RunReconciler) updateRunStatus(ctx context.Context, key types.NamespacedName, mutate func(*v1alpha1.RunStatus, int64)) error {
	var (
		wasTerminal bool
		updated     v1alpha1.Run
	)
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var latest v1alpha1.Run
		reader := client.Reader(r.runClient())
		if r.RunAPIReader != nil {
			reader = r.RunAPIReader
		}
		if err := reader.Get(ctx, key, &latest); err != nil {
			return err
		}
		wasTerminal = isTerminalRunPhase(latest.Status.Phase)
		mutate(&latest.Status, latest.Generation)
		if err := r.runClient().Status().Update(ctx, &latest); err != nil {
			return err
		}
		r.readWriteTracker().Record(key, latest.ResourceVersion)
		updated = latest
		return nil
	})
	if err != nil {
		return err
	}
	if !wasTerminal && isTerminalRunPhase(updated.Status.Phase) {
		r.archiveTerminalRun(ctx, &updated)
	}
	return nil
}

func (r *RunReconciler) failRun(ctx context.Context, run *v1alpha1.Run, sandbox *sandboxv1beta1.Sandbox, message string) (ctrl.Result, error) {
	key := types.NamespacedName{Namespace: run.Namespace, Name: run.Name}
	r.clearDiscoveryTracker(key)
	r.evictCachedManifest(run.Namespace + "/" + run.Name)
	if cleanupErr := r.deleteAllGCPProjectsForRun(ctx, run); cleanupErr != nil {
		log.FromContext(ctx).Error(cleanupErr, "failed to delete ephemeral gcp projects on run failure", "run", run.Name)
	}
	boundedMessage := truncateMessage(message, r.maxMessageBytes())
	err := r.updateRunStatus(ctx, key, func(status *v1alpha1.RunStatus, gen int64) {
		status.Phase = v1alpha1.RunPhaseFailed
		status.Message = boundedMessage
		clearEvalSetPoolSandboxes(status)
		meta.SetStatusCondition(&status.Conditions, metav1.Condition{
			Type:               v1alpha1.ConditionTypeDiscovered,
			Status:             metav1.ConditionFalse,
			Reason:             "DiscoveryFailed",
			Message:            boundedMessage,
			ObservedGeneration: gen,
		})
	})
	if err != nil {
		return ctrl.Result{}, err
	}

	if sandbox != nil {
		if err := r.Delete(ctx, sandbox); err != nil && !apierrors.IsNotFound(err) {
			logger := log.FromContext(ctx)
			logger.Error(err, "failed to delete sandbox on failure", "sandbox", sandbox.Name)
		}
		sandboxKey := types.NamespacedName{Namespace: sandbox.Namespace, Name: sandbox.Name}
		r.cleanupAuthToken(ctx, run.Namespace, run.Name, sandboxKey)
	} else {
		sbNamespace := r.SandboxNamespace
		if sbNamespace == "" {
			sbNamespace = discovery.DefaultSandboxNamespace
		}
		sandboxKey := types.NamespacedName{Namespace: sbNamespace, Name: discovery.SandboxNameForRun(run.Name)}
		r.cleanupAuthToken(ctx, run.Namespace, run.Name, sandboxKey)
	}

	return ctrl.Result{}, nil
}

// isUsableSandboxPod checks that a pod is not terminating and is controlled by the given sandbox UID.
func isUsableSandboxPod(pod *corev1.Pod, sandboxUID types.UID) bool {
	if pod == nil || pod.DeletionTimestamp != nil {
		return false
	}
	controllerRef := metav1.GetControllerOf(pod)
	if sandboxUID != "" {
		return controllerRef != nil && controllerRef.UID == sandboxUID
	}
	return controllerRef == nil
}

func isPodReady(pod *corev1.Pod) bool {
	if pod == nil || pod.Status.Phase != corev1.PodRunning {
		return false
	}
	for _, cond := range pod.Status.Conditions {
		if cond.Type == corev1.PodReady && cond.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}

func taskPodFailureMessage(pod *corev1.Pod) string {
	if pod == nil {
		return "task pod failed"
	}
	if initFailureMessage := taskPodInitFailureMessage(pod); initFailureMessage != "" {
		return initFailureMessage
	}
	for _, containerStatus := range pod.Status.ContainerStatuses {
		if containerStatus.State.Terminated != nil && containerStatus.State.Terminated.ExitCode != 0 {
			if message := strings.TrimSpace(containerStatus.State.Terminated.Message); message != "" {
				return message
			}
			return fmt.Sprintf("container %s failed with exit code %d", containerStatus.Name, containerStatus.State.Terminated.ExitCode)
		}
	}
	return "task pod failed"
}

func taskPodInitFailureMessage(pod *corev1.Pod) string {
	if pod == nil {
		return ""
	}
	for _, containerStatus := range pod.Status.InitContainerStatuses {
		if containerStatus.State.Terminated != nil && containerStatus.State.Terminated.ExitCode != 0 {
			if message := strings.TrimSpace(containerStatus.State.Terminated.Message); message != "" {
				return message
			}
			return fmt.Sprintf("container %s failed with exit code %d", containerStatus.Name, containerStatus.State.Terminated.ExitCode)
		}
	}
	return ""
}

func formatPodDeadlineMessage(pod *corev1.Pod) string {
	if pod == nil {
		return "Discovery deadline exceeded: sandbox pod not found"
	}

	var details []string
	allStatuses := append(append([]corev1.ContainerStatus{}, pod.Status.InitContainerStatuses...), pod.Status.ContainerStatuses...)
	for _, cs := range allStatuses {
		if cs.State.Waiting != nil {
			reason := cs.State.Waiting.Reason
			msg := cs.State.Waiting.Message
			if reason != "" && msg != "" {
				details = append(details, fmt.Sprintf("container %s waiting: %s: %s", cs.Name, reason, msg))
			} else if reason != "" {
				details = append(details, fmt.Sprintf("container %s waiting: %s", cs.Name, reason))
			} else if msg != "" {
				details = append(details, fmt.Sprintf("container %s waiting: %s", cs.Name, msg))
			}
		}
	}

	for _, cond := range pod.Status.Conditions {
		if cond.Type == corev1.PodScheduled && cond.Status == corev1.ConditionFalse {
			if cond.Reason != "" && cond.Message != "" {
				details = append(details, fmt.Sprintf("PodScheduled=%s: %s", cond.Reason, cond.Message))
			} else if cond.Reason != "" {
				details = append(details, fmt.Sprintf("PodScheduled=%s", cond.Reason))
			} else if cond.Message != "" {
				details = append(details, fmt.Sprintf("PodScheduled: %s", cond.Message))
			}
		}
	}

	if len(details) == 0 {
		for _, cond := range pod.Status.Conditions {
			if cond.Status == corev1.ConditionFalse && cond.Type != corev1.PodScheduled && cond.Message != "" {
				details = append(details, fmt.Sprintf("%s=%s: %s", cond.Type, cond.Reason, cond.Message))
			}
		}
	}

	msg := fmt.Sprintf("Discovery deadline exceeded (pod phase: %s)", pod.Status.Phase)
	if len(details) > 0 {
		msg = fmt.Sprintf("%s: %s", msg, strings.Join(details, "; "))
	}
	return msg
}

func extractStderrTail(stderr string, maxLines int, maxBytes int) string {
	trimmed := strings.TrimSpace(stderr)
	if trimmed == "" {
		return ""
	}
	lines := strings.Split(trimmed, "\n")
	if len(lines) > maxLines {
		lines = lines[len(lines)-maxLines:]
	}
	res := strings.Join(lines, "\n")
	if maxBytes > 0 && len(res) > maxBytes {
		res = res[len(res)-maxBytes:]
		if idx := strings.Index(res, "\n"); idx != -1 && idx < len(res)-1 {
			res = res[idx+1:]
		}
		for len(res) > 0 && !utf8.RuneStart(res[0]) {
			res = res[1:]
		}
	}
	return strings.TrimSpace(res)
}

func extractFailureOutputTail(stderr string, stdout string, maxLines int, maxBytes int) string {
	if tail := extractStderrTail(stderr, maxLines, maxBytes); tail != "" {
		return tail
	}
	return extractStderrTail(stdout, maxLines, maxBytes)
}

func truncateMessage(msg string, maxBytes int) string {
	if maxBytes <= 0 || len(msg) <= maxBytes {
		return msg
	}
	const suffix = "\n... [truncated]"
	if maxBytes <= len(suffix) {
		return msg[:maxBytes]
	}
	cutoff := maxBytes - len(suffix)
	for cutoff > 0 && !utf8.RuneStart(msg[cutoff]) {
		cutoff--
	}
	return msg[:cutoff] + suffix
}

// ValidateRunSpec validates mutual exclusivity of limit and sampleRange, and range constraints.
func ValidateRunSpec(spec v1alpha1.RunSpec) error {
	if spec.Limit != nil && spec.SampleRange != nil {
		return errors.New("limit and sampleRange are mutually exclusive")
	}
	if spec.Limit != nil && *spec.Limit < 1 {
		return fmt.Errorf("limit must be >= 1, got %d", *spec.Limit)
	}
	if spec.SampleRange != nil {
		if spec.SampleRange.Start < 1 {
			return fmt.Errorf("sampleRange.start must be >= 1, got %d", spec.SampleRange.Start)
		}
		if spec.SampleRange.End < spec.SampleRange.Start {
			return fmt.Errorf("sampleRange.end (%d) must be >= start (%d)", spec.SampleRange.End, spec.SampleRange.Start)
		}
	}
	return nil
}

// EffectiveSampleRange returns the effective sample window for a RunSpec.
// If SampleRange is set, it is returned.
// If Limit is set, a 1-based range {1, Limit} is returned.
// If neither is set, nil is returned.
func EffectiveSampleRange(spec v1alpha1.RunSpec) *v1alpha1.SampleRange {
	if spec.SampleRange != nil {
		return &v1alpha1.SampleRange{
			Start: spec.SampleRange.Start,
			End:   spec.SampleRange.End,
		}
	}
	if spec.Limit != nil {
		return &v1alpha1.SampleRange{
			Start: 1,
			End:   *spec.Limit,
		}
	}
	return nil
}

// computeSamplesPlanned calculates the expected number of samples to be evaluated for a task,
// taking into account sampleRange width, limit, and clamping to datasetSamples when known.
func computeSamplesPlanned(sampleRange *v1alpha1.SampleRange, limit *int, datasetSamples int) int {
	planned := 0
	if sampleRange != nil {
		planned = sampleRange.End - sampleRange.Start + 1
		if datasetSamples > 0 && datasetSamples < planned {
			planned = datasetSamples
		}
	} else if limit != nil {
		planned = *limit
		if datasetSamples > 0 && datasetSamples < planned {
			planned = datasetSamples
		}
	} else if datasetSamples > 0 {
		planned = datasetSamples
	}
	return planned
}

// taskRequestedWindowSize returns the number of samples requested for a task based on
// task or run SampleRange, spec Limit, task SamplesPlanned, or task PossibleSamples.
func taskRequestedWindowSize(spec v1alpha1.RunSpec, t v1alpha1.EvalStatus) int {
	effRange := t.SampleRange
	if effRange == nil {
		effRange = EffectiveSampleRange(spec)
	}
	if effRange != nil {
		planned := effRange.End - effRange.Start + 1
		if t.PossibleSamples > 0 && t.PossibleSamples < planned {
			planned = t.PossibleSamples
		}
		return planned
	}
	if spec.Limit != nil && *spec.Limit > 0 {
		planned := *spec.Limit
		if t.PossibleSamples > 0 && t.PossibleSamples < planned {
			planned = t.PossibleSamples
		}
		return planned
	}
	if t.SamplesPlanned > 0 {
		return t.SamplesPlanned
	}
	if t.PossibleSamples > 0 {
		return t.PossibleSamples
	}
	return 0
}

// computeTaskAggregateStats computes success rate point estimate, confidence interval, and SD from task aggregates.
func computeTaskAggregateStats(agg *artifacts.EvalAggregates) (*float64, *v1alpha1.ConfidenceInterval, *float64) {
	if agg == nil || agg.Samples <= 0 {
		return nil, nil, nil
	}
	if agg.IsBinary() {
		est := stats.Proportion(agg.Successes, agg.Samples, 0.95)
		rate := est.Point
		return &rate, &v1alpha1.ConfidenceInterval{
			Lower:      est.CI.Lower,
			Upper:      est.CI.Upper,
			Confidence: 0.95,
			Method:     "wilson",
		}, nil
	}
	est := stats.Mean(agg.Scores, 0.95)
	rate := est.Point
	return &rate, &v1alpha1.ConfidenceInterval{
		Lower:      est.CI.Lower,
		Upper:      est.CI.Upper,
		Confidence: 0.95,
		Method:     "t",
	}, est.SD
}

// InspectEvalArgs builds the CLI arguments for inspect eval.
func InspectEvalArgs(targetTask v1alpha1.ManifestEval, spec v1alpha1.RunSpec) []string {
	cmd := []string{"inspect", "eval", targetTask.Spec, "--model", spec.Model, "--log-dir", "/out", "--log-format", "json", "--log-buffer", "1"}
	if spec.SampleRange != nil {
		cmd = append(cmd, "--limit", fmt.Sprintf("%d-%d", spec.SampleRange.Start, spec.SampleRange.End))
	} else if spec.Limit != nil {
		cmd = append(cmd, "--limit", strconv.Itoa(*spec.Limit))
	}
	return cmd
}

// DefaultMaxRatesSummaryLength is the maximum length of the compact rates printer column string before truncation.
const DefaultMaxRatesSummaryLength = 120

// ComputeRunSummary calculates aggregate statistics across tasks for status.summary.
func ComputeRunSummary(tasks []v1alpha1.EvalStatus) *v1alpha1.RunSummary {
	if len(tasks) == 0 {
		return nil
	}

	completed := 0
	failed := 0
	totalSamples := 0
	var rates []float64

	for _, t := range tasks {
		totalSamples += t.Samples
		switch t.Phase {
		case v1alpha1.EvalPhaseCompleted:
			completed++
			if t.SuccessRate != nil {
				rates = append(rates, *t.SuccessRate)
			}
		case v1alpha1.EvalPhaseFailed:
			failed++
		}
	}

	summary := &v1alpha1.RunSummary{
		Evals:          fmt.Sprintf("%d/%d", completed, len(tasks)),
		EvalsCompleted: completed,
		EvalsFailed:    failed,
		EvalsTotal:     len(tasks),
		TotalSamples:   totalSamples,
		Rates:          FormatRatesSummary(tasks, DefaultMaxRatesSummaryLength),
	}

	if len(rates) > 0 {
		var sum float64
		minRate := rates[0]
		maxRate := rates[0]
		for _, r := range rates {
			sum += r
			if r < minRate {
				minRate = r
			}
			if r > maxRate {
				maxRate = r
			}
		}
		mean := sum / float64(len(rates))
		summary.MeanSuccessRate = &mean
		summary.SuccessRateRange = &v1alpha1.ScoreRange{
			Min: minRate,
			Max: maxRate,
		}
	}

	return summary
}

// FormatRatesSummary produces a compact string of per-task rates and confidence intervals
// in the format "task1=rate [lo,hi], task2=..." capped at maxLen characters.
func FormatRatesSummary(tasks []v1alpha1.EvalStatus, maxLen int) string {
	var parts []string
	for _, t := range tasks {
		if t.Phase == v1alpha1.EvalPhaseCompleted && t.SuccessRate != nil {
			if t.SuccessRateCI != nil {
				parts = append(parts, fmt.Sprintf("%s=%.2f [%.2f, %.2f]", t.ID, *t.SuccessRate, t.SuccessRateCI.Lower, t.SuccessRateCI.Upper))
			} else {
				parts = append(parts, fmt.Sprintf("%s=%.2f", t.ID, *t.SuccessRate))
			}
		} else if t.Phase == v1alpha1.EvalPhaseFailed {
			parts = append(parts, fmt.Sprintf("%s=failed", t.ID))
		} else if t.Phase == v1alpha1.EvalPhaseRunning {
			parts = append(parts, fmt.Sprintf("%s=running", t.ID))
		} else if t.Phase == v1alpha1.EvalPhasePending {
			parts = append(parts, fmt.Sprintf("%s=pending", t.ID))
		} else if t.Phase == v1alpha1.EvalPhaseSkipped {
			parts = append(parts, fmt.Sprintf("%s=skipped", t.ID))
		}
	}
	res := strings.Join(parts, ", ")
	if maxLen > 0 && len(res) > maxLen {
		if maxLen <= 3 {
			return res[:maxLen]
		}
		cutoff := maxLen - 3
		for cutoff > 0 && !utf8.RuneStart(res[cutoff]) {
			cutoff--
		}
		return res[:cutoff] + "..."
	}
	return res
}

// CheckDiscoveryDeadlines inspects all Runs in the Discovering phase and fails any that have exceeded their DiscoveryDeadline.
// It returns the number of expired runs that were failed.
func (r *RunReconciler) CheckDiscoveryDeadlines(ctx context.Context) (int, error) {
	var runList v1alpha1.RunList
	if err := r.runClient().List(ctx, &runList, client.InNamespace(r.controllerNamespace())); err != nil {
		return 0, fmt.Errorf("failed to list runs for watchdog: %w", err)
	}

	logger := log.FromContext(ctx)
	failedCount := 0

	for i := range runList.Items {
		run := &runList.Items[i]
		if run.Status.Phase != v1alpha1.RunPhaseDiscovering {
			continue
		}
		if run.Status.DiscoveryDeadline == nil {
			continue
		}
		if r.now().Before(run.Status.DiscoveryDeadline.Time) {
			continue
		}

		logger.Info("Watchdog: discovery deadline exceeded; failing Run", "run", run.Name, "namespace", run.Namespace)

		sbName := discovery.SandboxNameForRun(run.Name)
		sbNamespace := r.sandboxNamespace()
		var pod corev1.Pod
		var podPtr *corev1.Pod
		if err := r.Get(ctx, types.NamespacedName{Namespace: sbNamespace, Name: sbName}, &pod); err != nil {
			if !apierrors.IsNotFound(err) {
				logger.V(1).Info("Watchdog: failed to get backing pod", "pod", sbName, "error", err)
			}
		} else {
			podPtr = &pod
		}

		msg := formatPodDeadlineMessage(podPtr)
		foundSB, sbErr := r.findDiscoverySandbox(ctx, run)
		if sbErr != nil {
			logger.Error(sbErr, "Watchdog: failed to find discovery sandbox for expired run", "run", run.Name)
		}

		if _, err := r.failRun(ctx, run, foundSB, msg); err != nil {
			logger.Error(err, "Watchdog: failed to fail expired run", "run", run.Name)
		} else {
			failedCount++
		}
	}

	return failedCount, nil
}

// StartDiscoveryWatchdog runs a periodic loop checking for Runs whose discovery deadline has expired.
func (r *RunReconciler) StartDiscoveryWatchdog(ctx context.Context) error {
	ticker := time.NewTicker(r.watchdogInterval())
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			if _, err := r.CheckDiscoveryDeadlines(ctx); err != nil {
				log.FromContext(ctx).V(1).Info("Watchdog check encountered error", "error", err)
			}
		}
	}
}

const runControllerMaxConcurrentReconciles = 16

// SetupWithManager sets up the controller with the Manager.
func (r *RunReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if err := mgr.Add(manager.RunnableFunc(r.StartDiscoveryWatchdog)); err != nil {
		return fmt.Errorf("failed to add discovery watchdog runnable: %w", err)
	}
	if err := mgr.Add(&BranchHeadBackfillRunnable{
		Reconciler: r,
	}); err != nil {
		return fmt.Errorf("failed to add branch-head backfill runnable: %w", err)
	}
	controllerBuilder := ctrl.NewControllerManagedBy(mgr).
		WithOptions(ctrlcontroller.Options{MaxConcurrentReconciles: runControllerMaxConcurrentReconciles})
	if r.RunCache != nil {
		controllerBuilder = controllerBuilder.
			Named("run").
			WatchesRawSource(source.Kind(r.RunCache, &v1alpha1.Run{}, &handler.TypedEnqueueRequestForObject[*v1alpha1.Run]{}))
	} else {
		controllerBuilder = controllerBuilder.For(&v1alpha1.Run{})
	}
	controllerBuilder = controllerBuilder.
		Watches(
			&sandboxv1beta1.Sandbox{},
			handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, obj client.Object) []reconcile.Request {
				runName := obj.GetLabels()[discovery.LabelRunName]
				runNS := obj.GetLabels()[discovery.LabelRunNamespace]
				if runName != "" && runNS != "" {
					return []reconcile.Request{
						{NamespacedName: types.NamespacedName{Namespace: runNS, Name: runName}},
					}
				}
				return nil
			}),
		).
		Watches(
			&corev1.Pod{},
			handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, obj client.Object) []reconcile.Request {
				runName := obj.GetLabels()[discovery.LabelRunName]
				runNS := obj.GetLabels()[discovery.LabelRunNamespace]
				if runName != "" && runNS != "" {
					return []reconcile.Request{
						{NamespacedName: types.NamespacedName{Namespace: runNS, Name: runName}},
					}
				}
				return nil
			}),
		)
	if r.RunEvents != nil {
		controllerBuilder = controllerBuilder.WatchesRawSource(r.RunEvents)
	}
	return controllerBuilder.Complete(r)
}

func truncateHostList(hosts []string, limit int) []string {
	if len(hosts) <= limit {
		return hosts
	}
	res := append([]string(nil), hosts[:limit]...)
	return append(res, fmt.Sprintf("... (%d total)", len(hosts)))
}
