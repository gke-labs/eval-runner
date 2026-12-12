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

// Package configkeys defines the recognized ConfigMap keys and configuration sentinels
// used across eval-runner components (controller and webhook).
//
// It is a leaf package with no imports beyond the standard library so that components
// can reference configuration keys without coupling their dependency graphs.
package configkeys

const (
	// DefaultConfigMapName is the fixed name of the per-cluster configuration ConfigMap.
	DefaultConfigMapName = "eval-runner-config"

	// ConfigSentinelDisabled is the sentinel value used in ConfigMap or CLI flags to explicitly disable
	// a credential or feature that otherwise has a non-empty built-in default.
	ConfigSentinelDisabled = "none"

	// Controller keys

	// ConfigMapKeyArtifactBucket is the ConfigMap key for the GCS artifact bucket.
	ConfigMapKeyArtifactBucket = "artifactBucket"
	// ConfigMapKeyArtifactDir is the ConfigMap key for the local artifact directory.
	ConfigMapKeyArtifactDir = "artifactDir"
	// DefaultArtifactCacheDirectory is the default local filesystem directory for cached artifact files.
	DefaultArtifactCacheDirectory = "/tmp/eval-runner-artifacts"
	// ConfigMapKeyArtifactMaxUploadBytes is the ConfigMap key for the maximum artifact upload byte limit.
	ConfigMapKeyArtifactMaxUploadBytes = "artifactMaxUploadBytes"
	// ConfigMapKeyGCPWorkloadIdentityProvider is the ConfigMap key for the GCP Workload Identity Federation provider resource name.
	ConfigMapKeyGCPWorkloadIdentityProvider = "gcpWorkloadIdentityProvider"
	// ConfigMapKeyGCPProjectParentFolderID is the ConfigMap key for the GCP parent folder ID under which per-eval projects are created.
	ConfigMapKeyGCPProjectParentFolderID = "gcpProjectParentFolderID"
	// ConfigMapKeyGCPProjectBillingAccountID is the ConfigMap key for the GCP billing account ID linked to per-eval projects.
	ConfigMapKeyGCPProjectBillingAccountID = "gcpProjectBillingAccountID"
	// ConfigMapKeyGCPProjectPool is the ConfigMap key for comma-separated pre-created GCP project IDs leased to gcp-project evals.
	ConfigMapKeyGCPProjectPool = "gcpProjectPool"
	// ConfigMapKeyGCPProjectEvalRoles is the ConfigMap key for comma-separated project-level IAM roles granted to per-project eval service accounts.
	ConfigMapKeyGCPProjectEvalRoles = "gcpProjectEvalRoles"
	// ConfigMapKeyGKEClusterPool is the ConfigMap key for comma-separated pre-created GKE cluster references leased to gke-cluster evals.
	ConfigMapKeyGKEClusterPool = "gkeClusterPool"
	// DefaultWorkloadIdentityTokenFile is the contract path for the projected Kubernetes ServiceAccount token.
	DefaultWorkloadIdentityTokenFile = "/var/run/secrets/eval-runner/gcp/token"
	// ConfigMapKeyDiscoveryDeadline is the ConfigMap key for discovery deadline.
	ConfigMapKeyDiscoveryDeadline = "discoveryDeadline"
	// ConfigMapKeyExecutionDeadline is the ConfigMap key for sample execution deadline.
	ConfigMapKeyExecutionDeadline = "executionDeadline"
	// ConfigMapKeyMaxParallelEvals is the ConfigMap key for maximum parallel eval sandboxes.
	ConfigMapKeyMaxParallelEvals = "maxParallelEvals"
	// ConfigMapKeyMaxParallelKindSandboxes is the ConfigMap key for maximum parallel kind-cluster sandboxes.
	ConfigMapKeyMaxParallelKindSandboxes = "maxParallelKindSandboxes"
	// ConfigMapKeyPollProgressInterval is the ConfigMap key for eval progress polling interval.
	ConfigMapKeyPollProgressInterval = "pollProgressInterval"
	// ConfigMapKeyModelSecret is the legacy ConfigMap key for default model credentials Secret name.
	// Deprecated: modelSecret is no longer used; the model credential is never attached to pods.
	ConfigMapKeyModelSecret = "modelSecret"
	// ConfigMapKeySandboxdImage is the ConfigMap key for sandboxd init container image.
	ConfigMapKeySandboxdImage = "sandboxdImage"
	// ConfigMapKeyImageRegistry is the ConfigMap key for the container image registry host (or host/prefix)
	// used to push and pull container images declared in Manifest.Images.
	ConfigMapKeyImageRegistry = "imageRegistry"
	// ConfigMapKeyImageRegistryPushSecret is the ConfigMap key for the optional kubernetes.io/dockerconfigjson
	// Secret name in the sandbox namespace mounted read-only into synthetic image-build prebuild sandboxes
	// for authenticated pushes to imageRegistry.
	ConfigMapKeyImageRegistryPushSecret = "imageRegistryPushSecret"
	// ConfigMapKeyEvalGracePeriod is the ConfigMap key for eval sandbox cache grace period.
	ConfigMapKeyEvalGracePeriod = "evalGracePeriod"
	// ConfigMapKeyGitHubTokenSecret is the ConfigMap key for GitHub token Secret name.
	ConfigMapKeyGitHubTokenSecret = "githubTokenSecret"
	// ConfigMapKeyGitHubAppSecret is the ConfigMap key for GitHub App credentials Secret name.
	ConfigMapKeyGitHubAppSecret = "githubAppSecret"
	// ConfigMapKeyUIBaseURL is the ConfigMap key for the eval-runner UI base URL.
	ConfigMapKeyUIBaseURL = "uiBaseURL"
	// ConfigMapKeyInconclusivePolicy is the ConfigMap key for check run inconclusive verdict policy ("neutral" or "failure").
	ConfigMapKeyInconclusivePolicy = "inconclusivePolicy"
	// ConfigMapKeyComparisonTTL is the ConfigMap key for completed comparison TTL duration.
	ConfigMapKeyComparisonTTL = "comparisonTTL"
	// ConfigMapKeyModelPrices is the ConfigMap key for model pricing table (JSON map model -> {inputPer1M, outputPer1M} in USD).
	ConfigMapKeyModelPrices = "modelPrices"
	// ConfigMapKeyModelCacheMode is the ConfigMap key for the content-addressed LLM response cache mode ("off", "record", or "replay").
	ConfigMapKeyModelCacheMode = "modelCacheMode"

	// Service Portal keys (Service Portal Controller)

	// ConfigMapKeyServicePortalControllerAddress is the ConfigMap key for the Service Portal Controller address (host:port).
	ConfigMapKeyServicePortalControllerAddress = "servicePortalControllerAddress"
	// ConfigMapKeyServicePortalControllerCAFile is the ConfigMap key for the Service Portal Controller CA certificate file path.
	ConfigMapKeyServicePortalControllerCAFile = "servicePortalControllerCAFile"
	// ConfigMapKeyServicePortalTokenFile is the ConfigMap key for the Service Portal Controller token file path.
	ConfigMapKeyServicePortalTokenFile = "servicePortalTokenFile"
	// ConfigMapKeyServicePortalAllowedHosts is the ConfigMap key for comma-separated allowed egress hosts for the service portal.
	ConfigMapKeyServicePortalAllowedHosts = "servicePortalAllowedHosts"
	// ConfigMapKeyServicePortalAllowedHTTPHosts is the ConfigMap key for comma-separated allowed cleartext HTTP egress hosts for the service portal.
	ConfigMapKeyServicePortalAllowedHTTPHosts = "servicePortalAllowedHTTPHosts"
	// ConfigMapKeyServicePortalModelBaseURL is the ConfigMap key for an optional custom model API base URL routed through the service portal.
	ConfigMapKeyServicePortalModelBaseURL = "servicePortalModelBaseURL"
	// ConfigMapKeyServicePortalModelCacheBackendURL is the ConfigMap key for an optional model cache HTTP reverse-proxy backend URL routed via service-portals BackendUrl.
	ConfigMapKeyServicePortalModelCacheBackendURL = "servicePortalModelCacheBackendURL"
	// ConfigMapKeyGoProxyServicePortalEnabled is the ConfigMap key enabling forwarding proxy.golang.org HTTPS traffic to the in-cluster Go proxy service portal.
	ConfigMapKeyGoProxyServicePortalEnabled = "goproxyServicePortalEnabled"
	// ConfigMapKeyRegistryServicePortalEnabled is the ConfigMap key enabling the in-cluster OCI registry service portal for eval sandboxes.
	ConfigMapKeyRegistryServicePortalEnabled = "registryServicePortalEnabled"
	// ConfigMapKeyHTTPCacheServicePortalEnabled is the ConfigMap key enabling forwarding package and tool download traffic to the in-cluster HTTP cache service portal.
	ConfigMapKeyHTTPCacheServicePortalEnabled = "httpCacheServicePortalEnabled"
	// ConfigMapKeyOCICacheServicePortalEnabled is the ConfigMap key enabling forwarding OCI container registry HTTPS traffic to the in-cluster OCI cache service portal.
	ConfigMapKeyOCICacheServicePortalEnabled = "ociCacheServicePortalEnabled"
	// ConfigMapKeyServicePortalsNamespace is the ConfigMap key for the namespace where ecosystem caching service portals run.
	ConfigMapKeyServicePortalsNamespace = "servicePortalsNamespace"

	// Webhook keys

	// ConfigMapKeyGitHubWebhookSecret is the ConfigMap key for the webhook secret name (used by eval-runner-webhook).
	ConfigMapKeyGitHubWebhookSecret = "githubWebhookSecret"
	// ConfigMapKeyWebhookRepositories is the ConfigMap key for repository allow-list (used by eval-runner-webhook).
	ConfigMapKeyWebhookRepositories = "webhookRepositories"
	// ConfigMapKeyAllowedCloneHosts is the ConfigMap key for clone URL host allow-list (used by eval-runner-webhook; empty defaults to github.com).
	ConfigMapKeyAllowedCloneHosts = "allowedCloneHosts"
	// ConfigMapKeyDefaultModel is the ConfigMap key for the default model (used by eval-runner-webhook).
	ConfigMapKeyDefaultModel = "defaultModel"
	// ConfigMapKeyDefaultLimit is the ConfigMap key for the default sample limit (used by eval-runner-webhook).
	ConfigMapKeyDefaultLimit = "defaultLimit"
	// ConfigMapKeyDefaultBatchSize is the ConfigMap key for the default batch size (used by eval-runner-webhook).
	ConfigMapKeyDefaultBatchSize = "defaultBatchSize"
	// ConfigMapKeyDefaultMaxSamplesPerEval is the ConfigMap key for the default maximum samples per eval (used by eval-runner-webhook).
	ConfigMapKeyDefaultMaxSamplesPerEval = "defaultMaxSamplesPerEval"
	// ConfigMapKeyDefaultBudgetUSD is the ConfigMap key for the default budget in USD across all evals and batches (used by eval-runner-webhook).
	ConfigMapKeyDefaultBudgetUSD = "defaultBudgetUSD"
	// ConfigMapKeyDefaultCohort is the ConfigMap key for the default cohort identifier (used by eval-runner-webhook).
	ConfigMapKeyDefaultCohort = "defaultCohort"
	// ConfigMapKeyCommandUsers is the ConfigMap key for allowed comment command users (used by eval-runner controller).
	ConfigMapKeyCommandUsers = "commandUsers"
	// ConfigMapKeyAffinityMode is the ConfigMap key for changed-file eval affinity mode ("order" or "prune").
	ConfigMapKeyAffinityMode = "affinityMode"
	// ConfigMapKeySandboxEgressHosts is the ConfigMap key for comma-separated allowed FQDN egress hostnames for sandboxes.
	ConfigMapKeySandboxEgressHosts = "sandboxEgressHosts"
	// ConfigMapKeyRepositories is the ConfigMap key for tracked repositories.
	ConfigMapKeyRepositories = "repositories"
	// ConfigMapKeyLsRemoteInterval is the ConfigMap key for forge ls-remote polling interval (default "60s").
	ConfigMapKeyLsRemoteInterval = "lsRemoteInterval"
	// ConfigMapKeyFullReconcileInterval is the ConfigMap key for forge full reconcile interval (default "1h").
	ConfigMapKeyFullReconcileInterval = "fullReconcileInterval"
	// ConfigMapKeyRateLimitFloorPercent is the ConfigMap key for GitHub rate limit floor percentage (default "10").
	ConfigMapKeyRateLimitFloorPercent = "rateLimitFloorPercent"
	// ConfigMapKeyHeadTopUpInterval is the ConfigMap key for periodic head top-up interval (default "0" = disabled).
	ConfigMapKeyHeadTopUpInterval = "headTopUpInterval"
	// ConfigMapKeyHeadTargetCIHalfWidth is the ConfigMap key for target 95% CI half-width for head top-ups (default "0.05").
	ConfigMapKeyHeadTargetCIHalfWidth = "headTargetCIHalfWidth"
	// ConfigMapKeyHeadMaxSamplesPerEval is the ConfigMap key for maximum samples per eval for head top-ups (defaults to defaultMaxSamplesPerEval).
	ConfigMapKeyHeadMaxSamplesPerEval = "headMaxSamplesPerEval"
	// ConfigMapKeyHeadTopUpTimeBudget is the ConfigMap key for the estimated time budget when selecting a high-signal Eval subset on head top-up Runs (default "0" = full suite).
	ConfigMapKeyHeadTopUpTimeBudget = "headTopUpTimeBudget"
	// ConfigMapKeyHeadTopUpMaxEvals is the ConfigMap key for the maximum number of Evals selected on head top-up Runs (default "0" = full suite).
	ConfigMapKeyHeadTopUpMaxEvals = "headTopUpMaxEvals"
)

const (
	// InconclusivePolicyNeutral maps an INCONCLUSIVE verdict to a "neutral" check-run conclusion (default).
	InconclusivePolicyNeutral = "neutral"
	// InconclusivePolicyFailure maps an INCONCLUSIVE verdict to a "failure" check-run conclusion.
	InconclusivePolicyFailure = "failure"
)

const (
	// AffinityModeOrder sorts each batch's spec.evals matched/always first then unmatched (default).
	AffinityModeOrder = "order"
	// AffinityModePrune drops unmatched evals from evaluation.
	AffinityModePrune = "prune"
)

const (
	// LabelBranch tracks the branch name on created baseline Runs and Comparisons.
	LabelBranch = "evalrunner.gke-labs.dev/branch"
)
