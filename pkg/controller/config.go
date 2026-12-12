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
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"reflect"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	"github.com/gke-labs/eval-runner/pkg/artifacts/gcs"
	"github.com/gke-labs/eval-runner/pkg/artifacts/sinkconfig"
	"github.com/gke-labs/eval-runner/pkg/configkeys"
	"github.com/gke-labs/eval-runner/pkg/discovery"
	"github.com/gke-labs/eval-runner/pkg/forge/consumer"
	"github.com/gke-labs/eval-runner/pkg/forge/syncer"
	"github.com/gke-labs/eval-runner/pkg/github"
	"github.com/gke-labs/eval-runner/pkg/modelcache"
	"github.com/gke-labs/eval-runner/pkg/options"
	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	// DefaultConfigMapName is the name of the per-cluster configuration ConfigMap.
	DefaultConfigMapName = configkeys.DefaultConfigMapName

	// DefaultGitHubTokenSecret is the built-in default name of the Secret containing the GitHub token.
	DefaultGitHubTokenSecret = "github-token"
	// DefaultInconclusivePolicy is the built-in default check-run conclusion for INCONCLUSIVE verdicts.
	DefaultInconclusivePolicy = configkeys.InconclusivePolicyNeutral
	// DefaultHeadTargetCIHalfWidth is the default target 95% CI half-width for head top-ups.
	DefaultHeadTargetCIHalfWidth = 0.05
	// DefaultBatchSize is the built-in default batch size for paired adaptive sampling.
	DefaultBatchSize = 8
	// DefaultMaxSamplesPerEval is the built-in default maximum samples per eval across batches.
	DefaultMaxSamplesPerEval = 64
	// DefaultCohort is the built-in default cohort identifier for created Runs.
	DefaultCohort = "default"

	// ConfigSentinelDisabled is the canonical sentinel value ("none") used in ConfigMap values
	// and CLI flags to explicitly disable an optional feature or clear a built-in default.
	ConfigSentinelDisabled = configkeys.ConfigSentinelDisabled

	// ConfigMap keys for eval-runner-config (re-exported from pkg/configkeys).
	ConfigMapKeyArtifactBucket                    = configkeys.ConfigMapKeyArtifactBucket
	ConfigMapKeyArtifactDir                       = configkeys.ConfigMapKeyArtifactDir
	ConfigMapKeyArtifactMaxUploadBytes            = configkeys.ConfigMapKeyArtifactMaxUploadBytes
	ConfigMapKeyDiscoveryDeadline                 = configkeys.ConfigMapKeyDiscoveryDeadline
	ConfigMapKeyExecutionDeadline                 = configkeys.ConfigMapKeyExecutionDeadline
	ConfigMapKeyMaxParallelEvals                  = configkeys.ConfigMapKeyMaxParallelEvals
	ConfigMapKeyMaxParallelKindSandboxes          = configkeys.ConfigMapKeyMaxParallelKindSandboxes
	ConfigMapKeyModelSecret                       = configkeys.ConfigMapKeyModelSecret
	ConfigMapKeySandboxdImage                     = configkeys.ConfigMapKeySandboxdImage
	ConfigMapKeyImageRegistry                     = configkeys.ConfigMapKeyImageRegistry
	ConfigMapKeyImageRegistryPushSecret           = configkeys.ConfigMapKeyImageRegistryPushSecret
	ConfigMapKeyEvalGracePeriod                   = configkeys.ConfigMapKeyEvalGracePeriod
	ConfigMapKeyPollProgressInterval              = configkeys.ConfigMapKeyPollProgressInterval
	ConfigMapKeyGitHubTokenSecret                 = configkeys.ConfigMapKeyGitHubTokenSecret
	ConfigMapKeyGitHubAppSecret                   = configkeys.ConfigMapKeyGitHubAppSecret
	ConfigMapKeyUIBaseURL                         = configkeys.ConfigMapKeyUIBaseURL
	ConfigMapKeyInconclusivePolicy                = configkeys.ConfigMapKeyInconclusivePolicy
	ConfigMapKeyComparisonTTL                     = configkeys.ConfigMapKeyComparisonTTL
	ConfigMapKeyGCPWorkloadIdentityProvider       = configkeys.ConfigMapKeyGCPWorkloadIdentityProvider
	ConfigMapKeyModelPrices                       = configkeys.ConfigMapKeyModelPrices
	ConfigMapKeyModelCacheMode                    = configkeys.ConfigMapKeyModelCacheMode
	ConfigMapKeyCommandUsers                      = configkeys.ConfigMapKeyCommandUsers
	ConfigMapKeyAffinityMode                      = configkeys.ConfigMapKeyAffinityMode
	ConfigMapKeySandboxEgressHosts                = configkeys.ConfigMapKeySandboxEgressHosts
	ConfigMapKeyRepositories                      = configkeys.ConfigMapKeyRepositories
	ConfigMapKeyDefaultBatchSize                  = configkeys.ConfigMapKeyDefaultBatchSize
	ConfigMapKeyDefaultMaxSamplesPerEval          = configkeys.ConfigMapKeyDefaultMaxSamplesPerEval
	ConfigMapKeyGCPProjectParentFolderID          = configkeys.ConfigMapKeyGCPProjectParentFolderID
	ConfigMapKeyGCPProjectBillingAccountID        = configkeys.ConfigMapKeyGCPProjectBillingAccountID
	ConfigMapKeyGCPProjectPool                    = configkeys.ConfigMapKeyGCPProjectPool
	ConfigMapKeyGCPProjectEvalRoles               = configkeys.ConfigMapKeyGCPProjectEvalRoles
	ConfigMapKeyGKEClusterPool                    = configkeys.ConfigMapKeyGKEClusterPool
	ConfigMapKeyServicePortalControllerAddress    = configkeys.ConfigMapKeyServicePortalControllerAddress
	ConfigMapKeyServicePortalControllerCAFile     = configkeys.ConfigMapKeyServicePortalControllerCAFile
	ConfigMapKeyServicePortalTokenFile            = configkeys.ConfigMapKeyServicePortalTokenFile
	ConfigMapKeyServicePortalAllowedHosts         = configkeys.ConfigMapKeyServicePortalAllowedHosts
	ConfigMapKeyServicePortalAllowedHTTPHosts     = configkeys.ConfigMapKeyServicePortalAllowedHTTPHosts
	ConfigMapKeyServicePortalModelBaseURL         = configkeys.ConfigMapKeyServicePortalModelBaseURL
	ConfigMapKeyServicePortalModelCacheBackendURL = configkeys.ConfigMapKeyServicePortalModelCacheBackendURL
	ConfigMapKeyGoProxyServicePortalEnabled       = configkeys.ConfigMapKeyGoProxyServicePortalEnabled
	ConfigMapKeyRegistryServicePortalEnabled      = configkeys.ConfigMapKeyRegistryServicePortalEnabled
	ConfigMapKeyHTTPCacheServicePortalEnabled     = configkeys.ConfigMapKeyHTTPCacheServicePortalEnabled
	ConfigMapKeyOCICacheServicePortalEnabled      = configkeys.ConfigMapKeyOCICacheServicePortalEnabled
	ConfigMapKeyServicePortalsNamespace           = configkeys.ConfigMapKeyServicePortalsNamespace
)

// DefaultGCPProjectEvalRoles is the default set of project-level IAM roles granted
// to per-project eval service accounts created for gcp-project evals.
var DefaultGCPProjectEvalRoles = []string{
	"roles/editor",
}

// KnownConfigMapKeys is the set of all recognised keys in the eval-runner-config ConfigMap
// across all eval-runner components (controller, webhook, UI).
var KnownConfigMapKeys = map[string]struct{}{
	// Controller keys
	ConfigMapKeyArtifactBucket:                    {},
	ConfigMapKeyArtifactDir:                       {},
	ConfigMapKeyArtifactMaxUploadBytes:            {},
	ConfigMapKeyDiscoveryDeadline:                 {},
	ConfigMapKeyExecutionDeadline:                 {},
	ConfigMapKeyMaxParallelEvals:                  {},
	ConfigMapKeyMaxParallelKindSandboxes:          {},
	ConfigMapKeyModelSecret:                       {},
	ConfigMapKeySandboxdImage:                     {},
	ConfigMapKeyImageRegistry:                     {},
	ConfigMapKeyImageRegistryPushSecret:           {},
	ConfigMapKeyEvalGracePeriod:                   {},
	ConfigMapKeyPollProgressInterval:              {},
	ConfigMapKeyGitHubTokenSecret:                 {},
	ConfigMapKeyGitHubAppSecret:                   {},
	ConfigMapKeyUIBaseURL:                         {},
	ConfigMapKeyInconclusivePolicy:                {},
	ConfigMapKeyComparisonTTL:                     {},
	ConfigMapKeyGCPWorkloadIdentityProvider:       {},
	ConfigMapKeyModelPrices:                       {},
	ConfigMapKeyModelCacheMode:                    {},
	ConfigMapKeyCommandUsers:                      {},
	ConfigMapKeyAffinityMode:                      {},
	ConfigMapKeySandboxEgressHosts:                {},
	ConfigMapKeyRepositories:                      {},
	ConfigMapKeyGCPProjectParentFolderID:          {},
	ConfigMapKeyGCPProjectBillingAccountID:        {},
	ConfigMapKeyGCPProjectPool:                    {},
	ConfigMapKeyGCPProjectEvalRoles:               {},
	ConfigMapKeyGKEClusterPool:                    {},
	ConfigMapKeyServicePortalControllerAddress:    {},
	ConfigMapKeyServicePortalControllerCAFile:     {},
	ConfigMapKeyServicePortalTokenFile:            {},
	ConfigMapKeyServicePortalAllowedHosts:         {},
	ConfigMapKeyServicePortalAllowedHTTPHosts:     {},
	ConfigMapKeyServicePortalModelBaseURL:         {},
	ConfigMapKeyServicePortalModelCacheBackendURL: {},
	ConfigMapKeyGoProxyServicePortalEnabled:       {},
	ConfigMapKeyRegistryServicePortalEnabled:      {},
	ConfigMapKeyHTTPCacheServicePortalEnabled:     {},
	ConfigMapKeyOCICacheServicePortalEnabled:      {},
	ConfigMapKeyServicePortalsNamespace:           {},

	// Webhook keys (shared ConfigMap)
	configkeys.ConfigMapKeyGitHubWebhookSecret:      {},
	configkeys.ConfigMapKeyWebhookRepositories:      {},
	configkeys.ConfigMapKeyAllowedCloneHosts:        {},
	configkeys.ConfigMapKeyDefaultModel:             {},
	configkeys.ConfigMapKeyDefaultCohort:            {},
	configkeys.ConfigMapKeyDefaultLimit:             {},
	configkeys.ConfigMapKeyDefaultBatchSize:         {},
	configkeys.ConfigMapKeyDefaultMaxSamplesPerEval: {},
	configkeys.ConfigMapKeyDefaultBudgetUSD:         {},
	configkeys.ConfigMapKeyLsRemoteInterval:         {},
	configkeys.ConfigMapKeyFullReconcileInterval:    {},
	configkeys.ConfigMapKeyRateLimitFloorPercent:    {},
	configkeys.ConfigMapKeyHeadTopUpInterval:        {},
	configkeys.ConfigMapKeyHeadTargetCIHalfWidth:    {},
	configkeys.ConfigMapKeyHeadMaxSamplesPerEval:    {},
	configkeys.ConfigMapKeyHeadTopUpTimeBudget:      {},
	configkeys.ConfigMapKeyHeadTopUpMaxEvals:        {},
}

// UnknownConfigMapKeys returns a sorted slice of keys present in cm.Data
// that are not in KnownConfigMapKeys. Returns nil if cm is nil or all keys are recognised.
func UnknownConfigMapKeys(cm *corev1.ConfigMap) []string {
	if cm == nil || len(cm.Data) == 0 {
		return nil
	}
	var unknown []string
	for key := range cm.Data {
		if _, ok := KnownConfigMapKeys[key]; !ok {
			unknown = append(unknown, key)
		}
	}
	if len(unknown) == 0 {
		return nil
	}
	sort.Strings(unknown)
	return unknown
}

// ModelPrice specifies token pricing in USD per 1M tokens.
type ModelPrice struct {
	InputPer1M  float64 `json:"inputPer1M"`
	OutputPer1M float64 `json:"outputPer1M"`
}

// ModelConfig groups model defaults and pricing settings.
type ModelConfig struct {
	Prices         map[string]ModelPrice
	PriceSources   map[string]v1alpha1.CostSource
	PricesDisabled bool
	DefaultModel   string
}

var _ options.Defaulter = (*ModelConfig)(nil)

// InitDefaults populates non-zero built-in default values for model configuration.
func (modelConfig *ModelConfig) InitDefaults() {
	modelConfig.Prices = DefaultModelPrices()
	modelConfig.PriceSources = DefaultModelPriceSources()
}

// DefaultModelConfig returns a ModelConfig populated with built-in model pricing defaults.
func DefaultModelConfig() ModelConfig {
	var cfg ModelConfig
	cfg.InitDefaults()
	return cfg
}

// GitHubOptions groups GitHub authentication, check-run reporting, command authorization,
// and API rate-limit settings bound directly through pkg/options.
type GitHubOptions struct {
	GithubTokenSecret     string   `desc:"Name of Secret in controller namespace containing GitHub token"`
	GithubAppSecret       string   `desc:"Name of Secret in controller namespace containing GitHub App credentials"`
	InconclusivePolicy    string   `desc:"Check-run conclusion policy for inconclusive verdicts: neutral (default) or failure"`
	UIBaseURL             string   `desc:"Base URL for the eval-runner UI (e.g. https://eval-runner.example.com)"`
	CommandUsers          []string `desc:"Comma-separated allow-list of GitHub usernames permitted to execute comment commands without checking GitHub permissions"`
	RateLimitFloorPercent int      `desc:"Minimum percentage of GitHub rate limit quota remaining before REST API calls are suppressed"`
}

// GitHubConfig is an alias for GitHubOptions.
type GitHubConfig = GitHubOptions

var _ options.Defaulter = (*GitHubOptions)(nil)

// InitDefaults populates non-zero built-in default values for GitHub configuration.
func (gitHubOptions *GitHubOptions) InitDefaults() {
	gitHubOptions.GithubTokenSecret = DefaultGitHubTokenSecret
	gitHubOptions.InconclusivePolicy = DefaultInconclusivePolicy
	gitHubOptions.RateLimitFloorPercent = syncer.DefaultRateFloorPercent
}

// NormalizeAndValidate normalizes and validates GitHub options.
func (gitHubOptions *GitHubOptions) NormalizeAndValidate() error {
	gitHubOptions.GithubTokenSecret = normalizeDisableableString(gitHubOptions.GithubTokenSecret)
	gitHubOptions.GithubAppSecret = normalizeDisableableString(gitHubOptions.GithubAppSecret)
	gitHubOptions.UIBaseURL = strings.TrimRight(normalizeDisableableString(gitHubOptions.UIBaseURL), "/")
	gitHubOptions.InconclusivePolicy = strings.ToLower(strings.TrimSpace(gitHubOptions.InconclusivePolicy))
	gitHubOptions.CommandUsers = normalizeStringList(gitHubOptions.CommandUsers)

	if gitHubOptions.GithubTokenSecret != "" {
		if errs := validation.IsDNS1123Subdomain(gitHubOptions.GithubTokenSecret); len(errs) > 0 {
			return fmt.Errorf("invalid %s %q: %s", ConfigMapKeyGitHubTokenSecret, gitHubOptions.GithubTokenSecret, strings.Join(errs, ", "))
		}
	}
	if gitHubOptions.GithubAppSecret != "" {
		if errs := validation.IsDNS1123Subdomain(gitHubOptions.GithubAppSecret); len(errs) > 0 {
			return fmt.Errorf("invalid %s %q: %s", ConfigMapKeyGitHubAppSecret, gitHubOptions.GithubAppSecret, strings.Join(errs, ", "))
		}
	}
	if gitHubOptions.UIBaseURL != "" {
		if !strings.HasPrefix(gitHubOptions.UIBaseURL, "http://") && !strings.HasPrefix(gitHubOptions.UIBaseURL, "https://") {
			return fmt.Errorf("invalid %s %q: must begin with http:// or https://", ConfigMapKeyUIBaseURL, gitHubOptions.UIBaseURL)
		}
	}
	if gitHubOptions.InconclusivePolicy != configkeys.InconclusivePolicyNeutral && gitHubOptions.InconclusivePolicy != configkeys.InconclusivePolicyFailure {
		return fmt.Errorf("invalid %s %q: must be %q or %q",
			ConfigMapKeyInconclusivePolicy, gitHubOptions.InconclusivePolicy, configkeys.InconclusivePolicyNeutral, configkeys.InconclusivePolicyFailure)
	}
	if gitHubOptions.RateLimitFloorPercent <= 0 {
		return fmt.Errorf("invalid %s %d: must be a positive integer", configkeys.ConfigMapKeyRateLimitFloorPercent, gitHubOptions.RateLimitFloorPercent)
	}
	return nil
}

// Clone returns an independent copy of GitHubOptions.
func (gitHubOptions GitHubOptions) Clone() GitHubOptions {
	gitHubOptions.CommandUsers = cloneStringSlice(gitHubOptions.CommandUsers)
	return gitHubOptions
}

// DefaultGitHubConfig returns a GitHubConfig populated with built-in defaults.
func DefaultGitHubConfig() GitHubConfig {
	var cfg GitHubConfig
	cfg.InitDefaults()
	return cfg
}

// ClusterConfig holds the resolved cluster-wide controller configuration.
// Precedence: explicit CLI flags > environment variables > ConfigMap > InitDefaults().
//
// Standard option fields on ClusterConfig are bound directly by pkg/options via
// embedding in Options; adding a new standard option only requires adding the field
// here (with a desc tag), setting its default in InitDefaults, and registering its
// ConfigMap key.
type ClusterConfig struct {
	sinkconfig.Config

	DiscoveryDeadline          time.Duration        `desc:"Overall deadline for discovery to complete"`
	ExecutionDeadline          time.Duration        `desc:"Overall deadline for sample execution to complete"`
	GitHub                     GitHubConfig         `options:"-"`
	MaxParallelEvals           int                  `desc:"Maximum number of eval sandboxes to run concurrently"`
	MaxParallelKindSandboxes   int                  `options:"-"`
	Model                      ModelConfig          `options:"-"`
	PollProgressInterval       time.Duration        `desc:"Interval between eval progress polling attempts (minimum 1s)"`
	SandboxdImage              string               `desc:"Container image used for sandboxd init container"`
	ImageRegistry              string               `desc:"Container image registry host (or host/prefix) for pushing and pulling built manifest images"`
	ImageRegistryPushSecret    string               `desc:"Optional kubernetes.io/dockerconfigjson Secret name in the sandbox namespace mounted into synthetic image-build prebuild sandboxes for authenticated pushes to imageRegistry"`
	EvalGracePeriod            time.Duration        `desc:"Grace period before failing a Running eval whose sandbox is missing"`
	ComparisonTTL              time.Duration        `options:"-"`
	AffinityMode               string               `desc:"Changed-file eval affinity mode (order or prune)"`
	SandboxEgressHosts         []string             `desc:"Comma-separated allow-list of FQDN hostnames for sandbox HTTPS egress"`
	Repositories               []syncer.RepoConfig  `options:"-"`
	DefaultCohort              string               `desc:"Default cohort identifier for created Runs"`
	DefaultBatchSize           int                  `desc:"Default batch size for paired adaptive sampling"`
	DefaultMaxSamplesPerEval   int                  `desc:"Default maximum samples per eval across batches"`
	DefaultBudgetUSD           *float64             `options:"-"`
	HeadTopUpInterval          time.Duration        `options:"-"`
	HeadTargetCIHalfWidth      float64              `desc:"Target 95% confidence interval half-width for head top-ups"`
	HeadMaxSamplesPerEval      int                  `options:"-"`
	HeadTopUpTimeBudget        time.Duration        `options:"-"`
	HeadTopUpMaxEvals          int                  `options:"-"`
	LsRemoteInterval           time.Duration        `desc:"Interval between forge ls-remote polls"`
	FullReconcileInterval      time.Duration        `desc:"Interval between full forge reconciliations"`
	GCPProjectParentFolderID   string               `desc:"GCP parent folder ID under which per-eval ephemeral projects are created"`
	GCPProjectBillingAccountID string               `desc:"GCP billing account ID linked to per-eval ephemeral projects"`
	GCPProjectPool             []string             `desc:"Comma-separated list of pre-created GCP project IDs leased exclusively to gcp-project evals"`
	GCPProjectEvalRoles        []string             `desc:"Comma-separated project-level IAM roles granted to per-project eval service accounts"`
	GKEClusterPool             []string             `desc:"Comma-separated list of pre-created GKE cluster references (projects/<project>/locations/<location>/clusters/<cluster>[=https://<dns-endpoint>]) leased exclusively to gke-cluster evals"`
	ModelCacheMode             modelcache.Mode      `desc:"Content-addressed LLM response cache mode: off (default), record, or replay"`
	ServicePortal              ServicePortalOptions `options:"-"`
}

var _ options.Defaulter = (*ClusterConfig)(nil)

// InitDefaults populates non-zero built-in default values for ClusterConfig and all embedded/nested configs.
func (clusterConfig *ClusterConfig) InitDefaults() {
	clusterConfig.Config.InitDefaults()
	clusterConfig.DiscoveryDeadline = DefaultDiscoveryDeadline
	clusterConfig.ExecutionDeadline = DefaultExecutionDeadline
	clusterConfig.GitHub.InitDefaults()
	clusterConfig.MaxParallelEvals = DefaultMaxParallelEvals
	clusterConfig.Model.InitDefaults()
	clusterConfig.PollProgressInterval = DefaultPollProgressInterval
	clusterConfig.SandboxdImage = discovery.SandboxdImage
	clusterConfig.EvalGracePeriod = DefaultEvalGracePeriod
	clusterConfig.AffinityMode = configkeys.AffinityModeOrder
	clusterConfig.SandboxEgressHosts = discovery.CloneSandboxEgressHosts(discovery.DefaultSandboxEgressHosts)
	clusterConfig.DefaultCohort = DefaultCohort
	clusterConfig.DefaultBatchSize = DefaultBatchSize
	clusterConfig.DefaultMaxSamplesPerEval = DefaultMaxSamplesPerEval
	clusterConfig.HeadTargetCIHalfWidth = DefaultHeadTargetCIHalfWidth
	clusterConfig.HeadMaxSamplesPerEval = DefaultMaxSamplesPerEval
	clusterConfig.LsRemoteInterval = syncer.DefaultLsRemoteInterval
	clusterConfig.FullReconcileInterval = syncer.DefaultFullReconcileInterval
	clusterConfig.GCPProjectEvalRoles = append([]string(nil), DefaultGCPProjectEvalRoles...)
	clusterConfig.ModelCacheMode = modelcache.ModeOff
	clusterConfig.ServicePortal.InitDefaults()
}

// ArtifactConfig returns the artifact sink configuration derived from ClusterConfig.
func (c ClusterConfig) ArtifactConfig() sinkconfig.Config {
	return c.Config
}

// DefaultClusterConfig returns a ClusterConfig populated with built-in defaults.
func DefaultClusterConfig() ClusterConfig {
	var cfg ClusterConfig
	cfg.InitDefaults()
	return cfg
}

// Options holds the configurable cluster-wide controller settings bound through pkg/options.
//
// Standard option fields are composed directly from ClusterConfig, GitHubOptions,
// ServicePortalControllerOptions (prefixed with servicePortal via its ServicePortal
// field name), and CachingServicePortalOptions. Only fields that require custom
// pkg/options types (DisableableDuration, OptionalBudgetUSD, OptionalPositiveInt),
// DefaultModel (stored in ModelConfig), or startup-only flags (StrictConfig) are
// declared directly here.
type Options struct {
	ClusterConfig
	GitHubOptions

	ServicePortal ServicePortalControllerOptions
	CachingServicePortalOptions

	DefaultModel string `desc:"Default model identifier for created Runs"`

	MaxParallelKindSandboxes options.OptionalPositiveInt `desc:"Maximum number of kind-cluster sandboxes to run concurrently (defaults to maxParallelEvals)"`
	ComparisonTTL            options.DisableableDuration `desc:"TTL duration for retaining Completed Comparisons (default 0 = disabled)"`
	DefaultBudgetUSD         options.OptionalBudgetUSD   `desc:"Default comparison budget in USD across all evals and batches (0 = unlimited)"`
	HeadTopUpInterval        options.DisableableDuration `desc:"Interval between periodic head top-up Runs (0 = disabled)"`
	HeadMaxSamplesPerEval    options.OptionalPositiveInt `desc:"Maximum samples per eval for head top-ups (defaults to defaultMaxSamplesPerEval)"`
	HeadTopUpTimeBudget      options.DisableableDuration `desc:"Estimated time budget for selecting a high-signal Eval subset on head top-up Runs (0 = full suite)"`
	HeadTopUpMaxEvals        options.OptionalLimit       `desc:"Maximum number of Evals to select on head top-up Runs (0 = full suite)"`

	StrictConfig bool `desc:"Fail startup if eval-runner-config contains unrecognised keys"`
}

// NormalizeAndValidate trims strings, applies disabled sentinels ("none" / "disabled"),
// normalizes host and list fields, restores required string defaults when whitespace-only,
// and validates the resulting option values.
func (controllerOptions *Options) NormalizeAndValidate() error {
	if err := controllerOptions.Config.NormalizeAndValidate(); err != nil {
		return err
	}
	if err := controllerOptions.GitHubOptions.NormalizeAndValidate(); err != nil {
		return err
	}
	controllerOptions.DefaultModel = strings.TrimSpace(controllerOptions.DefaultModel)
	controllerOptions.ServicePortal.Normalize()
	controllerOptions.CachingServicePortalOptions.Normalize()

	controllerOptions.SandboxdImage = strings.TrimSpace(controllerOptions.SandboxdImage)
	controllerOptions.ImageRegistry = strings.TrimRight(normalizeDisableableString(controllerOptions.ImageRegistry), "/")
	if controllerOptions.ImageRegistry != "" {
		if strings.Contains(controllerOptions.ImageRegistry, "://") {
			return fmt.Errorf("invalid %s %q: must not include a URL scheme", ConfigMapKeyImageRegistry, controllerOptions.ImageRegistry)
		}
		if strings.ContainsAny(controllerOptions.ImageRegistry, " \t\r\n\"'\\") {
			return fmt.Errorf("invalid %s %q: must not contain whitespace, quotes, or backslashes", ConfigMapKeyImageRegistry, controllerOptions.ImageRegistry)
		}
		for _, char := range controllerOptions.ImageRegistry {
			if char < 0x20 || char == 0x7f {
				return fmt.Errorf("invalid %s %q: must not contain control characters", ConfigMapKeyImageRegistry, controllerOptions.ImageRegistry)
			}
		}
	}
	controllerOptions.ImageRegistryPushSecret = normalizeDisableableString(controllerOptions.ImageRegistryPushSecret)
	if controllerOptions.ImageRegistryPushSecret != "" {
		if errs := validation.IsDNS1123Subdomain(controllerOptions.ImageRegistryPushSecret); len(errs) > 0 {
			return fmt.Errorf("invalid %s %q: %s", ConfigMapKeyImageRegistryPushSecret, controllerOptions.ImageRegistryPushSecret, strings.Join(errs, ", "))
		}
	}
	controllerOptions.AffinityMode = strings.ToLower(strings.TrimSpace(controllerOptions.AffinityMode))
	controllerOptions.SandboxEgressHosts = normalizeHostList(controllerOptions.SandboxEgressHosts)
	controllerOptions.DefaultCohort = normalizeRequiredString(controllerOptions.DefaultCohort, DefaultCohort)
	controllerOptions.GCPProjectParentFolderID = normalizeDisableableString(controllerOptions.GCPProjectParentFolderID)
	controllerOptions.GCPProjectBillingAccountID = normalizeDisableableString(controllerOptions.GCPProjectBillingAccountID)
	controllerOptions.GCPProjectPool = normalizeDeduplicatedList(controllerOptions.GCPProjectPool)
	controllerOptions.GCPProjectEvalRoles = normalizeDeduplicatedList(controllerOptions.GCPProjectEvalRoles)
	controllerOptions.GKEClusterPool = normalizeDeduplicatedList(controllerOptions.GKEClusterPool)
	if _, err := ParseGKEClusterPool(controllerOptions.GKEClusterPool); err != nil {
		return fmt.Errorf("invalid %s: %w", ConfigMapKeyGKEClusterPool, err)
	}

	parsedModelCacheMode, err := modelcache.ParseMode(string(controllerOptions.ModelCacheMode))
	if err != nil {
		return fmt.Errorf("invalid %s: %w", ConfigMapKeyModelCacheMode, err)
	}
	controllerOptions.ModelCacheMode = parsedModelCacheMode

	if controllerOptions.ArtifactBucket != "" {
		if err := gcs.ValidateBucket(controllerOptions.ArtifactBucket); err != nil {
			return fmt.Errorf("invalid %s %q: %w", ConfigMapKeyArtifactBucket, controllerOptions.ArtifactBucket, err)
		}
	}
	if controllerOptions.DiscoveryDeadline <= 0 {
		return fmt.Errorf("invalid %s %v: duration must be positive", ConfigMapKeyDiscoveryDeadline, controllerOptions.DiscoveryDeadline)
	}
	if controllerOptions.ExecutionDeadline <= 0 {
		return fmt.Errorf("invalid %s %v: duration must be positive", ConfigMapKeyExecutionDeadline, controllerOptions.ExecutionDeadline)
	}
	if controllerOptions.EvalGracePeriod <= 0 {
		return fmt.Errorf("invalid %s %v: duration must be positive", ConfigMapKeyEvalGracePeriod, controllerOptions.EvalGracePeriod)
	}
	if controllerOptions.PollProgressInterval < time.Second {
		return fmt.Errorf("invalid %s %v: must be at least 1s", ConfigMapKeyPollProgressInterval, controllerOptions.PollProgressInterval)
	}
	if controllerOptions.MaxParallelEvals <= 0 {
		return fmt.Errorf("invalid %s %d: must be positive", ConfigMapKeyMaxParallelEvals, controllerOptions.MaxParallelEvals)
	}
	if strings.EqualFold(controllerOptions.SandboxdImage, ConfigSentinelDisabled) {
		return fmt.Errorf("invalid %s %q: %s cannot be disabled", ConfigMapKeySandboxdImage, controllerOptions.SandboxdImage, ConfigMapKeySandboxdImage)
	}
	if controllerOptions.AffinityMode != configkeys.AffinityModeOrder && controllerOptions.AffinityMode != configkeys.AffinityModePrune {
		return fmt.Errorf("invalid %s %q: must be %q or %q",
			ConfigMapKeyAffinityMode, controllerOptions.AffinityMode, configkeys.AffinityModeOrder, configkeys.AffinityModePrune)
	}
	if controllerOptions.ComparisonTTL.Value < 0 {
		return fmt.Errorf("invalid %s %v: duration cannot be negative", ConfigMapKeyComparisonTTL, controllerOptions.ComparisonTTL.Value)
	}
	if controllerOptions.DefaultBatchSize <= 0 {
		return fmt.Errorf("invalid %s %d: must be a positive integer", ConfigMapKeyDefaultBatchSize, controllerOptions.DefaultBatchSize)
	}
	if controllerOptions.DefaultMaxSamplesPerEval <= 0 {
		return fmt.Errorf("invalid %s %d: must be a positive integer", ConfigMapKeyDefaultMaxSamplesPerEval, controllerOptions.DefaultMaxSamplesPerEval)
	}
	if controllerOptions.LsRemoteInterval <= 0 {
		return fmt.Errorf("invalid %s %v: duration must be positive", configkeys.ConfigMapKeyLsRemoteInterval, controllerOptions.LsRemoteInterval)
	}
	if controllerOptions.FullReconcileInterval <= 0 {
		return fmt.Errorf("invalid %s %v: duration must be positive", configkeys.ConfigMapKeyFullReconcileInterval, controllerOptions.FullReconcileInterval)
	}
	if controllerOptions.HeadTopUpInterval.Value < 0 {
		return fmt.Errorf("invalid %s %v: duration cannot be negative", configkeys.ConfigMapKeyHeadTopUpInterval, controllerOptions.HeadTopUpInterval.Value)
	}
	if math.IsNaN(controllerOptions.HeadTargetCIHalfWidth) || controllerOptions.HeadTargetCIHalfWidth <= 0 || controllerOptions.HeadTargetCIHalfWidth >= 1 {
		return fmt.Errorf("invalid %s %v: must be a float between 0 and 1", configkeys.ConfigMapKeyHeadTargetCIHalfWidth, controllerOptions.HeadTargetCIHalfWidth)
	}
	if controllerOptions.HeadMaxSamplesPerEval.Value != nil && *controllerOptions.HeadMaxSamplesPerEval.Value <= 0 {
		return fmt.Errorf("invalid %s %d: must be a positive integer", configkeys.ConfigMapKeyHeadMaxSamplesPerEval, *controllerOptions.HeadMaxSamplesPerEval.Value)
	}
	if controllerOptions.HeadTopUpTimeBudget.Value < 0 {
		return fmt.Errorf("invalid %s %v: duration cannot be negative", configkeys.ConfigMapKeyHeadTopUpTimeBudget, controllerOptions.HeadTopUpTimeBudget.Value)
	}
	if controllerOptions.HeadTopUpMaxEvals.Value != nil && *controllerOptions.HeadTopUpMaxEvals.Value <= 0 {
		return fmt.Errorf("invalid %s %d: must be a positive integer", configkeys.ConfigMapKeyHeadTopUpMaxEvals, *controllerOptions.HeadTopUpMaxEvals.Value)
	}
	if err := controllerOptions.ServicePortal.Validate(); err != nil {
		return err
	}
	if err := controllerOptions.CachingServicePortalOptions.Validate(); err != nil {
		return err
	}
	return nil
}

// ToClusterConfig converts normalized and validated Options into a runtime ClusterConfig.
func (controllerOptions Options) ToClusterConfig() ClusterConfig {
	cfg := controllerOptions.ClusterConfig
	cfg.SandboxEgressHosts = cloneStringSlice(cfg.SandboxEgressHosts)
	cfg.GCPProjectPool = cloneStringSlice(cfg.GCPProjectPool)
	cfg.GCPProjectEvalRoles = cloneStringSlice(cfg.GCPProjectEvalRoles)
	cfg.GKEClusterPool = cloneStringSlice(cfg.GKEClusterPool)
	cfg.Repositories = nil

	cfg.MaxParallelKindSandboxes = 0
	if controllerOptions.MaxParallelKindSandboxes.Value != nil {
		cfg.MaxParallelKindSandboxes = *controllerOptions.MaxParallelKindSandboxes.Value
	}
	cfg.ComparisonTTL = controllerOptions.ComparisonTTL.Value
	cfg.DefaultBudgetUSD = controllerOptions.DefaultBudgetUSD.Clone()
	cfg.HeadTopUpInterval = controllerOptions.HeadTopUpInterval.Value
	cfg.HeadMaxSamplesPerEval = cfg.DefaultMaxSamplesPerEval
	if controllerOptions.HeadMaxSamplesPerEval.Value != nil {
		cfg.HeadMaxSamplesPerEval = *controllerOptions.HeadMaxSamplesPerEval.Value
	}
	cfg.HeadTopUpTimeBudget = controllerOptions.HeadTopUpTimeBudget.Value
	cfg.HeadTopUpMaxEvals = 0
	if controllerOptions.HeadTopUpMaxEvals.Value != nil {
		cfg.HeadTopUpMaxEvals = *controllerOptions.HeadTopUpMaxEvals.Value
	}

	cfg.Model = DefaultModelConfig()
	cfg.Model.DefaultModel = controllerOptions.DefaultModel
	cfg.GitHub = controllerOptions.GitHubOptions.Clone()
	cfg.ServicePortal = ServicePortalOptions{
		ServicePortalControllerOptions: controllerOptions.ServicePortal.Clone(),
		CachingServicePortalOptions:    controllerOptions.CachingServicePortalOptions,
	}
	return cfg
}

// BindFlags initializes built-in defaults on target and registers all controller CLI flags
// on flagSet using pkg/options.
func BindFlags(flagSet *flag.FlagSet, target *Options) error {
	if err := options.InitDefaults(target); err != nil {
		return err
	}
	return options.BindFlags(flagSet, target)
}

// Parse binds controller flags to flagSet, parses arguments, and resolves ClusterConfig
// with precedence: explicit CLI flags > environment variables > ConfigMap > InitDefaults().
func Parse(
	flagSet *flag.FlagSet,
	arguments []string,
	configMap *corev1.ConfigMap,
	resolveOptions ...options.ResolveOption,
) (ClusterConfig, error) {
	if flagSet == nil {
		return ClusterConfig{}, fmt.Errorf("controller options: flagSet must not be nil")
	}
	var boundOptions Options
	if err := BindFlags(flagSet, &boundOptions); err != nil {
		return ClusterConfig{}, err
	}
	if err := flagSet.Parse(arguments); err != nil {
		return ClusterConfig{}, err
	}
	allOptions := make([]options.ResolveOption, 0, len(resolveOptions)+1)
	allOptions = append(allOptions, resolveOptions...)
	allOptions = append(allOptions, options.WithFlagSet(flagSet))
	return Resolve(configMap, allOptions...)
}

// Resolve resolves a fresh ClusterConfig from configMap, environment variables, explicit CLI flags,
// and InitDefaults() with precedence:
//
//	explicit CLI flags > environment variables > ConfigMap > InitDefaults()
//
// Resolution runs into a fresh Options struct so keys removed from a ConfigMap revert to defaults
// and malformed updates fail cleanly without mutating active state. Structured ConfigMap keys
// (such as repositories and modelPrices) are parsed alongside pkg/options-bound fields.
func Resolve(configMap *corev1.ConfigMap, resolveOptions ...options.ResolveOption) (ClusterConfig, error) {
	var data map[string]string
	if configMap != nil {
		data = configMap.Data
	}

	var resolvedOptions Options
	allOptions := make([]options.ResolveOption, 0, len(resolveOptions)+1)
	allOptions = append(allOptions, options.WithMap(data))
	allOptions = append(allOptions, resolveOptions...)
	if err := options.Resolve(&resolvedOptions, allOptions...); err != nil {
		return ClusterConfig{}, err
	}

	if resolvedOptions.StrictConfig && configMap != nil {
		if unknown := UnknownConfigMapKeys(configMap); len(unknown) > 0 {
			namespace := configMap.Namespace
			name := configMap.Name
			if name == "" {
				name = DefaultConfigMapName
			}
			return ClusterConfig{}, fmt.Errorf("unrecognised keys in ConfigMap %s/%s: %v", namespace, name, unknown)
		}
	}

	if err := resolvedOptions.NormalizeAndValidate(); err != nil {
		return ClusterConfig{}, err
	}

	cfg := resolvedOptions.ToClusterConfig()
	if err := applyStructuredConfigMapKeys(&cfg, configMap); err != nil {
		return ClusterConfig{}, err
	}

	return cfg, nil
}

func applyStructuredConfigMapKeys(cfg *ClusterConfig, configMap *corev1.ConfigMap) error {
	if configMap == nil || len(configMap.Data) == 0 {
		return nil
	}

	namespace := configMap.Namespace
	name := configMap.Name
	if name == "" {
		name = DefaultConfigMapName
	}

	// modelPrices: structured JSON map (or "none" sentinel to disable cost estimation)
	if rawValue, ok := configMap.Data[ConfigMapKeyModelPrices]; ok {
		trimmed := strings.TrimSpace(rawValue)
		if trimmed != "" {
			if strings.EqualFold(trimmed, ConfigSentinelDisabled) {
				cfg.Model.Prices = nil
				cfg.Model.PriceSources = nil
				cfg.Model.PricesDisabled = true
			} else {
				var parsed map[string]ModelPrice
				decoder := json.NewDecoder(strings.NewReader(trimmed))
				decoder.DisallowUnknownFields()
				if err := decoder.Decode(&parsed); err != nil {
					return fmt.Errorf("invalid %s in ConfigMap %s/%s: %w", ConfigMapKeyModelPrices, namespace, name, err)
				}
				for modelName, price := range parsed {
					if price.InputPer1M < 0 || price.OutputPer1M < 0 {
						return fmt.Errorf("invalid %s in ConfigMap %s/%s: price for %q cannot be negative", ConfigMapKeyModelPrices, namespace, name, modelName)
					}
					if strings.HasPrefix(modelName, "prefix:") && strings.TrimPrefix(modelName, "prefix:") == "" {
						return fmt.Errorf("invalid %s in ConfigMap %s/%s: prefix for %q cannot be empty", ConfigMapKeyModelPrices, namespace, name, modelName)
					}
				}
				for modelName, price := range parsed {
					cfg.Model.Prices[modelName] = price
					cfg.Model.PriceSources[modelName] = v1alpha1.CostSourceConfigMap
				}
			}
		}
	}

	// repositories: structured YAML/text repository configuration list
	if rawValue, ok := configMap.Data[ConfigMapKeyRepositories]; ok {
		trimmed := strings.TrimSpace(rawValue)
		if trimmed != "" {
			repositories, err := syncer.ParseRepoConfigList(rawValue)
			if err != nil {
				return fmt.Errorf("invalid %s in ConfigMap %s/%s: %w", ConfigMapKeyRepositories, namespace, name, err)
			}
			cfg.Repositories = repositories
		}
	}

	return nil
}

func normalizeRequiredString(value, defaultValue string) string {
	trimmed := strings.TrimSpace(value)
	if trimmed == "" {
		return defaultValue
	}
	return trimmed
}

func normalizeDisableableString(value string) string {
	trimmed := strings.TrimSpace(value)
	if strings.EqualFold(trimmed, ConfigSentinelDisabled) {
		return ""
	}
	return trimmed
}

func normalizeServicePortalString(value string) string {
	trimmed := strings.TrimSpace(value)
	if trimmed == "" || strings.EqualFold(trimmed, "disabled") || strings.EqualFold(trimmed, ConfigSentinelDisabled) {
		return ""
	}
	return trimmed
}

func normalizeStringList(values []string) []string {
	var normalized []string
	for _, entry := range values {
		trimmed := strings.TrimSpace(entry)
		if trimmed != "" {
			normalized = append(normalized, trimmed)
		}
	}
	return normalized
}

func normalizeDeduplicatedList(values []string) []string {
	var normalized []string
	seen := make(map[string]struct{}, len(values))
	for _, entry := range values {
		trimmed := strings.TrimSpace(entry)
		if trimmed == "" {
			continue
		}
		if _, duplicate := seen[trimmed]; duplicate {
			continue
		}
		seen[trimmed] = struct{}{}
		normalized = append(normalized, trimmed)
	}
	return normalized
}

func normalizeHostList(values []string) []string {
	if len(values) == 0 {
		return nil
	}
	if len(values) == 1 {
		trimmed := strings.TrimSpace(values[0])
		if strings.EqualFold(trimmed, "disabled") || strings.EqualFold(trimmed, ConfigSentinelDisabled) {
			return nil
		}
	}
	return discovery.ParseHostList(strings.Join(values, ","))
}

func cloneStringSlice(values []string) []string {
	if values == nil {
		return nil
	}
	cloned := make([]string, len(values))
	copy(cloned, values)
	return cloned
}

// ParseUserList parses a comma-separated list of GitHub usernames.
func ParseUserList(s string) []string {
	var users []string
	for _, part := range strings.Split(s, ",") {
		trimmed := strings.TrimSpace(part)
		if trimmed != "" {
			users = append(users, trimmed)
		}
	}
	return users
}

// IsUserAllowed checks whether user is in allowList (case-insensitive exact match).
// Returns false if allowList is empty or user is empty. Wildcards are not supported.
func IsUserAllowed(user string, allowList []string) bool {
	if len(allowList) == 0 {
		return false
	}
	normalized := strings.ToLower(strings.TrimSpace(user))
	if normalized == "" {
		return false
	}
	for _, allowed := range allowList {
		trimmed := strings.ToLower(strings.TrimSpace(allowed))
		if trimmed == normalized {
			return true
		}
	}
	return false
}

// LoadClusterConfig retrieves the ConfigMap using the uncached reader.
// Returns (nil, nil) if the ConfigMap does not exist.
func LoadClusterConfig(ctx context.Context, reader client.Reader, namespace, name string) (*corev1.ConfigMap, error) {
	if name == "" {
		name = DefaultConfigMapName
	}
	if namespace == "" {
		namespace = discovery.DefaultControllerNamespace
	}

	var cm corev1.ConfigMap
	err := reader.Get(ctx, types.NamespacedName{
		Namespace: namespace,
		Name:      name,
	}, &cm)
	if err == nil {
		return &cm, nil
	}
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	return nil, fmt.Errorf("failed to get configmap %s/%s: %w", namespace, name, err)
}

// LoadAndResolve reads the configuration ConfigMap using reader (uncached), resolves it via
// pkg/options (explicit CLI flags > env vars > ConfigMap > InitDefaults()), logs warnings for
// any unrecognised ConfigMap keys, and logs effective settings.
// Missing ConfigMap is handled gracefully by falling back to defaults.
func LoadAndResolve(
	ctx context.Context,
	reader client.Reader,
	namespace, name string,
	logger logr.Logger,
	resolveOptions ...options.ResolveOption,
) (ClusterConfig, error) {
	cm, err := LoadClusterConfig(ctx, reader, namespace, name)
	if err != nil {
		return ClusterConfig{}, err
	}
	if cm != nil {
		logger.Info("loaded per-cluster configmap", "namespace", cm.Namespace, "name", cm.Name)
		if unknown := UnknownConfigMapKeys(cm); len(unknown) > 0 {
			logger.Info("warning: unrecognised keys in ConfigMap", "unrecognisedKeys", unknown, "namespace", cm.Namespace, "name", cm.Name)
		}
		if _, ok := cm.Data[ConfigMapKeyModelSecret]; ok {
			logger.Info("modelSecret is no longer used; the model credential is never attached to pods")
		}
	} else {
		logger.Info("per-cluster configmap not found; using defaults", "namespace", namespace, "name", name)
	}

	resolved, err := Resolve(cm, resolveOptions...)
	if err != nil {
		return ClusterConfig{}, err
	}

	LogEffectiveClusterSettings(logger, resolved)

	return resolved, nil
}

// LogEffectiveClusterSettings logs the effective cluster settings in a standardized one-line format.
func LogEffectiveClusterSettings(logger logr.Logger, resolved ClusterConfig) {
	logger.Info("effective cluster settings",
		"artifactBucket", resolved.ArtifactBucket,
		"artifactDir", resolved.ArtifactDir,
		"comparisonTTL", resolved.ComparisonTTL,
		"discoveryDeadline", resolved.DiscoveryDeadline,
		"executionDeadline", resolved.ExecutionDeadline,
		"githubTokenSecret", resolved.GitHub.GithubTokenSecret,
		"maxParallelEvals", resolved.MaxParallelEvals,
		"maxParallelKindSandboxes", resolved.MaxParallelKindSandboxes,
		"pollProgressInterval", resolved.PollProgressInterval,
		"sandboxdImage", resolved.SandboxdImage,
		"imageRegistry", resolved.ImageRegistry,
		"imageRegistryPushSecret", resolved.ImageRegistryPushSecret,
		"evalGracePeriod", resolved.EvalGracePeriod,
		"sandboxEgressHosts", strings.Join(resolved.SandboxEgressHosts, ","),
		"gcpProjectParentFolderID", resolved.GCPProjectParentFolderID,
		"gcpProjectBillingAccountID", resolved.GCPProjectBillingAccountID,
		"gcpProjectPool", strings.Join(resolved.GCPProjectPool, ","),
		"gcpProjectEvalRoles", strings.Join(resolved.GCPProjectEvalRoles, ","),
		"gkeClusterPool", strings.Join(resolved.GKEClusterPool, ","),
		"modelCacheMode", resolved.ModelCacheMode,
		"servicePortalModelBaseURL", resolved.ServicePortal.ModelBaseURL,
		"servicePortalModelCacheBackendURL", resolved.ServicePortal.ModelCacheBackendURL,
		"goproxyServicePortalEnabled", resolved.ServicePortal.GoproxyServicePortalEnabled,
		"registryServicePortalEnabled", resolved.ServicePortal.RegistryServicePortalEnabled,
		"httpCacheServicePortalEnabled", resolved.ServicePortal.HTTPCacheServicePortalEnabled,
		"ociCacheServicePortalEnabled", resolved.ServicePortal.OCICacheServicePortalEnabled,
		"servicePortalsNamespace", resolved.ServicePortal.ServicePortalsNamespace,
		"headTopUpInterval", resolved.HeadTopUpInterval,
		"headTargetCIHalfWidth", resolved.HeadTargetCIHalfWidth,
		"headMaxSamplesPerEval", resolved.HeadMaxSamplesPerEval,
		"headTopUpTimeBudget", resolved.HeadTopUpTimeBudget,
		"headTopUpMaxEvals", resolved.HeadTopUpMaxEvals,
	)
}

// ConfigReloaderOptions configures a ConfigReloader for runtime cluster configuration updates.
type ConfigReloaderOptions struct {
	// ResolveOptions are passed to Resolve on each ConfigMap reload (e.g. options.WithFlagSet).
	ResolveOptions           []options.ResolveOption
	Logger                   logr.Logger
	SinkFactory              sinkconfig.SinkFactory
	ReloadableSink           *artifacts.ReloadableSink
	RunReconciler            *RunReconciler
	SessionMessageReconciler *SessionMessageReconciler
	ModelCacheHTTPHandler    *modelcache.HTTPHandler
	CompReconciler           *ComparisonReconciler
	Syncer                   *syncer.Syncer
	Consumer                 *consumer.Consumer
	TopUpRunner              *HeadTopUpRunner
	InitialConfig            *ClusterConfig
	FQDNSyncFunc             func(ctx context.Context, hosts []string) error
	PooledResourceSyncFunc   func(ctx context.Context) error
	GitHubClient             *github.HTTPClient
}

// ConfigReloader dynamically applies eval-runner-config updates at runtime.
type ConfigReloader struct {
	mu                       sync.Mutex
	resolveOptions           []options.ResolveOption
	logger                   logr.Logger
	sinkFactory              sinkconfig.SinkFactory
	reloadableSink           *artifacts.ReloadableSink
	runReconciler            *RunReconciler
	sessionMessageReconciler *SessionMessageReconciler
	modelCacheHTTPHandler    *modelcache.HTTPHandler
	compReconciler           *ComparisonReconciler
	syncer                   *syncer.Syncer
	consumer                 *consumer.Consumer
	topUpRunner              *HeadTopUpRunner
	fqdnSyncFunc             func(ctx context.Context, hosts []string) error
	pooledResourceSyncFunc   func(ctx context.Context) error
	gitHubClient             *github.HTTPClient
	lastConfig               *ClusterConfig
}

// NewConfigReloader constructs a new ConfigReloader.
func NewConfigReloader(opts ConfigReloaderOptions) *ConfigReloader {
	sf := opts.SinkFactory
	if sf == nil {
		sf = sinkconfig.NewArtifactSink
	}
	var resolveOptions []options.ResolveOption
	if len(opts.ResolveOptions) > 0 {
		resolveOptions = append([]options.ResolveOption(nil), opts.ResolveOptions...)
	}
	r := &ConfigReloader{
		resolveOptions:           resolveOptions,
		logger:                   opts.Logger,
		sinkFactory:              sf,
		reloadableSink:           opts.ReloadableSink,
		runReconciler:            opts.RunReconciler,
		sessionMessageReconciler: opts.SessionMessageReconciler,
		modelCacheHTTPHandler:    opts.ModelCacheHTTPHandler,
		compReconciler:           opts.CompReconciler,
		syncer:                   opts.Syncer,
		consumer:                 opts.Consumer,
		topUpRunner:              opts.TopUpRunner,
		fqdnSyncFunc:             opts.FQDNSyncFunc,
		pooledResourceSyncFunc:   opts.PooledResourceSyncFunc,
		gitHubClient:             opts.GitHubClient,
	}
	if opts.InitialConfig != nil {
		copied := *opts.InitialConfig
		r.lastConfig = &copied
	}
	return r
}

// Reload re-resolves and applies configuration from the provided ConfigMap (or nil on deletion).
// Swaps the artifact sink (closing the old sink after in-flight uploads finish) and updates reconcilers.
func (r *ConfigReloader) Reload(ctx context.Context, cm *corev1.ConfigMap) error {
	return r.reloadInternal(ctx, cm, false)
}

// ReloadWait performs Reload and synchronously waits for any retired artifact sink to finish closing.
// This is primarily useful in unit tests.
func (r *ConfigReloader) ReloadWait(ctx context.Context, cm *corev1.ConfigMap) error {
	return r.reloadInternal(ctx, cm, true)
}

func (r *ConfigReloader) reloadInternal(ctx context.Context, cm *corev1.ConfigMap, wait bool) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	if cm != nil {
		if unknown := UnknownConfigMapKeys(cm); len(unknown) > 0 {
			r.logger.Info("warning: unrecognised keys in ConfigMap", "unrecognisedKeys", unknown, "namespace", cm.Namespace, "name", cm.Name)
		}
	}

	resolved, err := Resolve(cm, r.resolveOptions...)
	if err != nil {
		r.logger.Error(err, "failed to resolve cluster configuration; retaining active settings")
		return err
	}

	if r.lastConfig != nil && reflect.DeepEqual(*r.lastConfig, resolved) {
		return nil
	}

	sinkChanged := r.lastConfig == nil || r.lastConfig.Config != resolved.Config

	if sinkChanged && r.reloadableSink != nil {
		newSink, err := r.sinkFactory(ctx, resolved.ArtifactConfig())
		if err != nil {
			r.logger.Error(err, "unable to configure artifact sink; retaining active sink", "bucket", resolved.ArtifactBucket, "dir", resolved.ArtifactDir)
			if r.lastConfig != nil {
				resolved.Config = r.lastConfig.Config
			} else {
				resolved.Config = sinkconfig.Config{}
			}
		} else {
			if resolved.ArtifactBucket != "" && newSink != nil {
				probeCtx, probeCancel := context.WithTimeout(ctx, 10*time.Second)
				if probeErr := sinkconfig.ProbeArtifactSink(probeCtx, newSink); probeErr != nil {
					r.logger.Info(fmt.Sprintf("WARN: artifactBucket is set but artifact storage is unavailable: %v; ensure workload identity or pod credentials are configured, or set artifactBucket: %q in eval-runner-config to disable", probeErr, configkeys.ConfigSentinelDisabled))
					if closeErr := newSink.Close(); closeErr != nil {
						r.logger.Error(closeErr, "closing replaced artifact sink")
					}
					newSink = artifacts.NewUnavailableSink(resolved.ArtifactBucket, probeErr)
				}
				probeCancel()
			}
			if newSink == nil {
				r.logger.Info("neither artifactBucket nor artifactDir configured; using default in-memory sink (non-durable: controller restarts reset Runs to Pending to re-discover)")
				newSink = artifacts.NewInMemorySink()
			}
			if wait {
				if err := r.reloadableSink.SwapWait(newSink); err != nil {
					r.logger.Error(err, "error closing retired artifact sink")
				}
			} else {
				r.reloadableSink.Swap(newSink)
			}
		}
	}

	if r.runReconciler != nil {
		r.runReconciler.UpdateConfig(resolved)
	}
	if r.sessionMessageReconciler != nil {
		r.sessionMessageReconciler.UpdateModelCacheMode(resolved.ModelCacheMode)
	}
	if r.modelCacheHTTPHandler != nil {
		r.modelCacheHTTPHandler.SetMode(resolved.ModelCacheMode)
	}
	if r.compReconciler != nil {
		r.compReconciler.UpdateConfig(resolved)
	}
	if r.consumer != nil {
		var repoNames []string
		for _, repo := range resolved.Repositories {
			repoNames = append(repoNames, repo.Name)
		}
		r.consumer.UpdateConfig(consumer.Config{
			DefaultModel:             resolved.Model.DefaultModel,
			DefaultCohort:            resolved.DefaultCohort,
			DefaultBatchSize:         resolved.DefaultBatchSize,
			DefaultMaxSamplesPerEval: resolved.DefaultMaxSamplesPerEval,
			DefaultBudgetUSD:         resolved.DefaultBudgetUSD,
			TrackedRepos:             resolved.Repositories,
			IsMultiRepo:              consumer.IsMultiRepo(repoNames),
		})
	}
	if r.gitHubClient != nil && resolved.GitHub.RateLimitFloorPercent > 0 {
		r.gitHubClient.SetRateFloorPercent(resolved.GitHub.RateLimitFloorPercent)
	}
	if r.syncer != nil {
		oldRepos := make(map[string]bool)
		if r.lastConfig != nil {
			for _, repo := range r.lastConfig.Repositories {
				oldRepos[repo.Ref.String()] = true
			}
		}
		for _, repo := range resolved.Repositories {
			if !oldRepos[repo.Ref.String()] && !repo.Ref.IsZero() {
				r.logger.Info("syncing newly added repository", "repo", repo.Ref.String())
			}
		}
		r.syncer.UpdateConfig(resolved.Repositories, resolved.LsRemoteInterval, resolved.FullReconcileInterval, resolved.GitHub.RateLimitFloorPercent)
	}

	if r.topUpRunner != nil {
		r.topUpRunner.UpdateConfig(resolved)
	}

	fqdnChanged := r.lastConfig == nil || !reflect.DeepEqual(r.lastConfig.SandboxEgressHosts, resolved.SandboxEgressHosts)
	if fqdnChanged && r.fqdnSyncFunc != nil {
		if fqdnErr := r.fqdnSyncFunc(ctx, resolved.SandboxEgressHosts); fqdnErr != nil {
			r.logger.Error(fqdnErr, "error updating sandbox FQDN network policy")
		}
	}

	pooledResourcesChanged := r.lastConfig == nil ||
		!reflect.DeepEqual(r.lastConfig.GCPProjectPool, resolved.GCPProjectPool) ||
		!reflect.DeepEqual(r.lastConfig.GKEClusterPool, resolved.GKEClusterPool)
	if pooledResourcesChanged && r.pooledResourceSyncFunc != nil {
		if poolErr := r.pooledResourceSyncFunc(ctx); poolErr != nil {
			r.logger.Error(poolErr, "error syncing PooledResources from cluster configuration")
		}
	}

	r.lastConfig = &resolved

	LogEffectiveClusterSettings(r.logger, resolved)
	return nil
}
