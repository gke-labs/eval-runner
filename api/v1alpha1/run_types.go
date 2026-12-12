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

package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// RunPhase represents the lifecycle phase of a Run.
// +kubebuilder:validation:Enum=Pending;Discovering;Discovered;Running;Completed;Failed
type RunPhase string

const (
	// RunPhasePending means the Run has been created and is awaiting discovery.
	RunPhasePending RunPhase = "Pending"

	// RunPhaseDiscovering means discovery is actively running in an isolated sandbox.
	RunPhaseDiscovering RunPhase = "Discovering"

	// RunPhaseDiscovered means discovery completed successfully and the manifest is populated.
	RunPhaseDiscovered RunPhase = "Discovered"

	// RunPhaseRunning means sample evals are actively executing in sandboxes.
	RunPhaseRunning RunPhase = "Running"

	// RunPhaseCompleted means all sample evals have finished executing.
	RunPhaseCompleted RunPhase = "Completed"

	// RunPhaseFailed means discovery or execution encountered an error.
	RunPhaseFailed RunPhase = "Failed"
)

// EvalPhase defines the lifecycle phase of an individual eval.
// +kubebuilder:validation:Enum=Pending;Running;Completed;Failed;Skipped
type EvalPhase string

const (
	// EvalPhasePending means the eval is waiting to run in a sandbox.
	EvalPhasePending EvalPhase = "Pending"

	// EvalPhaseRunning means the eval is currently executing in a sandbox.
	EvalPhaseRunning EvalPhase = "Running"

	// EvalPhaseCompleted means the eval completed execution and scores were recorded.
	EvalPhaseCompleted EvalPhase = "Completed"

	// EvalPhaseFailed means the eval encountered an error or failed to run.
	EvalPhaseFailed EvalPhase = "Failed"

	// EvalPhaseSkipped means the eval was skipped and not executed.
	EvalPhaseSkipped EvalPhase = "Skipped"
)

// PrebuildPhase defines the lifecycle phase of a manifest prebuild.
// +kubebuilder:validation:Enum=Pending;Running;Completed;Failed
type PrebuildPhase string

const (
	// PrebuildPhasePending means the prebuild is waiting to start.
	PrebuildPhasePending PrebuildPhase = "Pending"

	// PrebuildPhaseRunning means the prebuild is currently executing in a sandbox.
	PrebuildPhaseRunning PrebuildPhase = "Running"

	// PrebuildPhaseCompleted means the prebuild completed (or hit cache) and dependent evals may start.
	PrebuildPhaseCompleted PrebuildPhase = "Completed"

	// PrebuildPhaseFailed means the prebuild encountered an error and dependent evals will be failed.
	PrebuildPhaseFailed PrebuildPhase = "Failed"
)

// PrebuildStatus records the execution status of a named manifest prebuild for a Run.
type PrebuildStatus struct {
	// Name is the prebuild name from Manifest.Prebuilds.
	// +kubebuilder:validation:Required
	Name string `json:"name"`

	// Phase is the current execution phase of this prebuild.
	// +optional
	Phase PrebuildPhase `json:"phase,omitempty"`

	// StartedAt is the time when the prebuild transitioned to Running.
	// +optional
	StartedAt *metav1.Time `json:"startedAt,omitempty"`

	// FinishedAt is the time when the prebuild reached a terminal phase (Completed or Failed).
	// +optional
	FinishedAt *metav1.Time `json:"finishedAt,omitempty"`

	// Message is human-readable detail on prebuild status or failure.
	// +optional
	Message string `json:"message,omitempty"`

	// ExecutionID identifies the in-flight async process running inside the prebuild sandbox.
	// Cleared when the prebuild reaches a terminal phase.
	// +optional
	ExecutionID string `json:"executionID,omitempty"`

	// ServicePortalBoundPodUID records the UID of the prebuild pod that has already
	// had its service portal egress policy bound.
	// +optional
	ServicePortalBoundPodUID string `json:"servicePortalBoundPodUID,omitempty"`
}

// EvalSetSandboxState defines the lifecycle state of a warm sandbox in an evalSet pool.
// +kubebuilder:validation:Enum=Booting;SettingUp;Idle;Busy;Resetting;Unhealthy;Deleting
type EvalSetSandboxState string

const (
	// EvalSetSandboxStateBooting means the warm sandbox has been created and is waiting for its pod to become ready.
	EvalSetSandboxStateBooting EvalSetSandboxState = "Booting"

	// EvalSetSandboxStateSettingUp means the evalSet setupCommand is running inside the warm sandbox.
	EvalSetSandboxStateSettingUp EvalSetSandboxState = "SettingUp"

	// EvalSetSandboxStateIdle means the warm sandbox is ready to accept the next pending eval in the evalSet.
	EvalSetSandboxStateIdle EvalSetSandboxState = "Idle"

	// EvalSetSandboxStateBusy means the warm sandbox is actively executing an eval.
	EvalSetSandboxStateBusy EvalSetSandboxState = "Busy"

	// EvalSetSandboxStateResetting means the evalSet resetCommand is running between evals in the warm sandbox.
	EvalSetSandboxStateResetting EvalSetSandboxState = "Resetting"

	// EvalSetSandboxStateUnhealthy means the warm sandbox encountered a fatal error and is awaiting teardown.
	EvalSetSandboxStateUnhealthy EvalSetSandboxState = "Unhealthy"

	// EvalSetSandboxStateDeleting means the warm sandbox is being torn down.
	EvalSetSandboxStateDeleting EvalSetSandboxState = "Deleting"
)

// EvalSetSandboxStatus records the persisted state of a single warm sandbox in an evalSet pool.
type EvalSetSandboxStatus struct {
	// SandboxID is the per-pool identifier for this warm sandbox (e.g. "1", "2").
	// +kubebuilder:validation:Required
	SandboxID string `json:"sandboxID"`

	// SandboxName is the Kubernetes Sandbox resource name for this warm sandbox.
	// +kubebuilder:validation:Required
	SandboxName string `json:"sandboxName"`

	// State is the current lifecycle state of this warm sandbox.
	// +kubebuilder:validation:Required
	State EvalSetSandboxState `json:"state"`

	// CreatedAt is the timestamp when this warm sandbox was created.
	// +optional
	CreatedAt *metav1.Time `json:"createdAt,omitempty"`

	// CurrentEvalID is the ID of the eval currently executing in this sandbox when State is Busy.
	// +optional
	CurrentEvalID string `json:"currentEvalID,omitempty"`

	// ExecutionID is the identifier of the in-flight async command (setup, eval, or reset) running in this sandbox.
	// +optional
	ExecutionID string `json:"executionID,omitempty"`

	// StepStartedAt is the timestamp when the current setup, eval, or reset step began.
	// +optional
	StepStartedAt *metav1.Time `json:"stepStartedAt,omitempty"`

	// ResetCount is the number of reset commands initiated on this warm sandbox.
	// +optional
	ResetCount int32 `json:"resetCount,omitempty"`

	// LastErrorMessage is the most recent error encountered by this warm sandbox.
	// +optional
	LastErrorMessage string `json:"lastErrorMessage,omitempty"`

	// ServicePortalBoundPodUID records the UID of the warm sandbox pod that has already
	// had its service portal egress policy bound.
	// +optional
	ServicePortalBoundPodUID string `json:"servicePortalBoundPodUID,omitempty"`

	// GCPProject records the leased or ephemeral GCP project ID currently assigned to this warm sandbox.
	// +optional
	GCPProject string `json:"gcpProject,omitempty"`

	// GKECluster records the leased GKE cluster resource name
	// (projects/<project>/locations/<location>/clusters/<cluster>) currently assigned to this warm sandbox.
	// +optional
	GKECluster string `json:"gkeCluster,omitempty"`

	// GKEClusterEndpoint records the resolved HTTPS DNS endpoint URL for the leased GKE cluster
	// assigned to this warm sandbox.
	// +optional
	GKEClusterEndpoint string `json:"gkeClusterEndpoint,omitempty"`
}

// EvalSetStepTiming summarizes cumulative durations and outcome counts for a
// warm sandbox lifecycle step (boot+setup, reset, or teardown) over a Run.
type EvalSetStepTiming struct {
	// CompletedCount is the number of succeeded executions of this lifecycle step.
	// +optional
	CompletedCount int32 `json:"completedCount,omitempty"`

	// FailedCount is the number of failed executions of this lifecycle step.
	// +optional
	FailedCount int32 `json:"failedCount,omitempty"`

	// TotalDurationMilliseconds is the cumulative wall-clock duration in milliseconds across all recorded executions of this step.
	// +optional
	TotalDurationMilliseconds int64 `json:"totalDurationMilliseconds,omitempty"`

	// MinDurationMilliseconds is the minimum observed wall-clock duration in milliseconds across recorded executions of this step.
	// +optional
	MinDurationMilliseconds int64 `json:"minDurationMilliseconds,omitempty"`

	// MaxDurationMilliseconds is the maximum observed wall-clock duration in milliseconds across recorded executions of this step.
	// +optional
	MaxDurationMilliseconds int64 `json:"maxDurationMilliseconds,omitempty"`
}

// EvalSetTimingSummary persists compact warm sandbox lifecycle timing telemetry
// for an EvalSet pool over the lifetime of a Run.
type EvalSetTimingSummary struct {
	// Setup summarizes warm sandbox boot + setupCommand durations and counts (including failures).
	// +optional
	Setup *EvalSetStepTiming `json:"setup,omitempty"`

	// Reset summarizes per-eval resetCommand durations and counts (including failures).
	// +optional
	Reset *EvalSetStepTiming `json:"reset,omitempty"`

	// Teardown summarizes warm sandbox teardown durations and counts.
	// +optional
	Teardown *EvalSetStepTiming `json:"teardown,omitempty"`
}

// EvalSetPoolStatus records the persisted warm sandbox pool state for a single manifest evalSet.
type EvalSetPoolStatus struct {
	// Name is the evalSet name from Manifest.EvalSets.
	// +kubebuilder:validation:Required
	Name string `json:"name"`

	// NextSandboxSequence is the monotonically increasing sequence number used to assign SandboxID values.
	// +optional
	NextSandboxSequence int32 `json:"nextSandboxSequence,omitempty"`

	// ConsecutiveSetupFailures is the number of consecutive warm sandbox boot/setup failures for this evalSet.
	// +optional
	ConsecutiveSetupFailures int32 `json:"consecutiveSetupFailures,omitempty"`

	// LastSetupFailureMessage is the error message from the most recent setup failure.
	// +optional
	LastSetupFailureMessage string `json:"lastSetupFailureMessage,omitempty"`

	// Timing summarizes warm sandbox boot+setup, reset, and teardown durations and counts over the lifetime of this Run.
	// Retained after all warm sandboxes are torn down.
	// +optional
	Timing *EvalSetTimingSummary `json:"timing,omitempty"`

	// Sandboxes lists the currently tracked warm sandboxes in this pool.
	// +optional
	Sandboxes []EvalSetSandboxStatus `json:"sandboxes,omitempty"`
}

// CostSource represents the provenance of model prices used to compute costUSD.
// +kubebuilder:validation:Enum=configmap;default
type CostSource string

const (
	// CostSourceConfigMap indicates evaluation cost was computed from ConfigMap model prices.
	CostSourceConfigMap CostSource = "configmap"

	// CostSourceDefault indicates evaluation cost was computed from built-in default model prices.
	CostSourceDefault CostSource = "default"
)

// ConfidenceInterval represents a statistical confidence interval for a metric.
type ConfidenceInterval struct {
	// Lower is the lower confidence bound.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=1
	Lower float64 `json:"lower"`

	// Upper is the upper confidence bound.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=1
	Upper float64 `json:"upper"`

	// Confidence is the confidence level (e.g. 0.95 for 95% confidence).
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=1
	Confidence float64 `json:"confidence"`

	// Method is the estimation method used (e.g. "wilson", "t").
	Method string `json:"method"`
}

// EvalStatus records the execution status and scores for a single eval.
type EvalStatus struct {
	// ID is the unique identifier of the eval (e.g. docs/readme_comprehension).
	// +kubebuilder:validation:Required
	ID string `json:"id"`

	// Phase is the current execution phase of this eval.
	// +optional
	Phase EvalPhase `json:"phase,omitempty"`

	// StartedAt is the time when the eval transitioned to Running.
	// +optional
	StartedAt *metav1.Time `json:"startedAt,omitempty"`

	// FinishedAt is the time when the eval reached a terminal phase (Completed, Failed).
	// +optional
	FinishedAt *metav1.Time `json:"finishedAt,omitempty"`

	// Samples is the number of samples scored.
	// +optional
	Samples int `json:"samples"`

	// Successes is the number of samples with score == 1 (for binary scorers).
	// +optional
	Successes int `json:"successes"`

	// MeanScore is the mean of per-sample scores in [0, 1].
	// +optional
	MeanScore *float64 `json:"meanScore,omitempty"`

	// SuccessRate is the point estimate of the success rate in [0, 1].
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=1
	// +optional
	SuccessRate *float64 `json:"successRate,omitempty"`

	// SuccessRateCI is the confidence interval for the success rate.
	// +optional
	SuccessRateCI *ConfidenceInterval `json:"successRateCI,omitempty"`

	// SuccessRateSD is the sample standard deviation of scores (for non-binary scorers).
	// +optional
	SuccessRateSD *float64 `json:"successRateSD,omitempty"`

	// Message contains failure detail or bounded error information.
	// +optional
	Message string `json:"message,omitempty"`

	// ErrorSamples is the number of samples in this eval that encountered an LLM or infrastructure error.
	// +optional
	ErrorSamples int `json:"errorSamples,omitempty"`

	// ErrorSummary is a bounded, single-line representative error message from errored samples in this eval.
	// +optional
	ErrorSummary string `json:"errorSummary,omitempty"`

	// LogPath is the path or URI where the Inspect log was stored by the artifact sink.
	// +optional
	LogPath string `json:"logPath,omitempty"`

	// LogHash is the sha256 checksum (in sha256:<hex> format) of the stored eval artifact's content as produced.
	// +optional
	LogHash string `json:"logHash,omitempty"`

	// SampleRange is the sample window evaluated for this eval.
	// +optional
	SampleRange *SampleRange `json:"sampleRange,omitempty"`

	// Tokens is the token usage breakdown consumed for this eval, when present in Inspect logs.
	// +optional
	Tokens *EvalTokens `json:"tokens,omitempty"`

	// Latency records sample latency percentiles (p50 and p95 in seconds) aggregated across evaluated samples.
	// +optional
	Latency *EvalLatency `json:"latency,omitempty"`

	// CostUSD is the estimated eval cost in USD from model prices.
	// +optional
	CostUSD *float64 `json:"costUSD,omitempty"`

	// CostSource is the provenance of model prices used to compute costUSD (configmap or default).
	// +optional
	CostSource CostSource `json:"costSource,omitempty"`

	// PossibleSamples is the total dataset size (possible samples) when known from the Inspect log.
	// +optional
	PossibleSamples int `json:"possibleSamples,omitempty"`

	// SamplesDone is the number of samples completed so far while the eval is running.
	// +optional
	SamplesDone int `json:"samplesDone,omitempty"`

	// SamplesPlanned is the expected total number of samples to be evaluated for this eval.
	// +optional
	SamplesPlanned int `json:"samplesPlanned,omitempty"`

	// LastProgressAt is the timestamp when samplesDone was last updated.
	// +optional
	LastProgressAt *metav1.Time `json:"lastProgressAt,omitempty"`

	// Cohort is the cohort identifier of the eval (defaults to "default").
	// +kubebuilder:validation:MaxLength=64
	// +optional
	Cohort string `json:"cohort,omitempty"`

	// EvalSet is the optional name of the ManifestEvalSet this eval belongs to.
	// Omitted for standalone evals.
	// +optional
	EvalSet string `json:"evalSet,omitempty"`

	// TimeoutSeconds records the effective execution timeout applied to the eval command in seconds.
	// +optional
	TimeoutSeconds int `json:"timeoutSeconds,omitempty"`

	// Resources records the compute resource limits applied to the eval sandbox container.
	// Only set for sandbox evals.
	// +optional
	Resources *EvalResources `json:"resources,omitempty"`

	// Restarts records the number of times the eval was restarted after being interrupted.
	// +optional
	Restarts int `json:"restarts,omitempty"`

	// FailureAttempts records the number of attempts that failed due to infrastructure issues.
	// Controller restarts do not count toward this limit.
	// +optional
	FailureAttempts int `json:"failureAttempts,omitempty"`

	// RestartReason records the reason why the last eval restart occurred.
	// +optional
	RestartReason string `json:"restartReason,omitempty"`

	// ExecutionID is the identifier of an in-flight asynchronous command running in the eval sandbox.
	// +optional
	ExecutionID string `json:"executionID,omitempty"`

	// StepStartedAt is the timestamp when the current in-flight asynchronous command (ExecutionID) began.
	// +optional
	StepStartedAt *metav1.Time `json:"stepStartedAt,omitempty"`

	// SessionName is the name of the Session resource running the controller-hosted agent loop for this eval.
	// +optional
	SessionName string `json:"sessionName,omitempty"`

	// ServicePortalBoundPodUID records the UID of the eval pod that has already
	// had its service portal egress policy bound.
	// +optional
	ServicePortalBoundPodUID string `json:"servicePortalBoundPodUID,omitempty"`

	// GCPProject records the leased GCP project ID currently assigned to this eval while running.
	// +optional
	GCPProject string `json:"gcpProject,omitempty"`

	// GKECluster records the leased GKE cluster resource name
	// (projects/<project>/locations/<location>/clusters/<cluster>) currently assigned to this eval while running.
	// +optional
	GKECluster string `json:"gkeCluster,omitempty"`

	// GKEClusterEndpoint records the resolved HTTPS DNS endpoint URL for the leased GKE cluster
	// assigned to this eval while running.
	// +optional
	GKEClusterEndpoint string `json:"gkeClusterEndpoint,omitempty"`

	// Artifacts records extra diagnostic logs and artifacts captured from /workspace/out/logs/ for this eval.
	// +optional
	Artifacts []EvalArtifact `json:"artifacts,omitempty"`
}

// EvalArtifact records an extra diagnostic log or artifact captured for an eval.
type EvalArtifact struct {
	// Name is the safe relative filename captured from /workspace/out/logs/ (for example, litellm.log).
	Name string `json:"name"`

	// Path is the artifact store URI or path returned when storing this file.
	Path string `json:"path"`

	// SizeBytes is the size of the stored file in bytes.
	// +optional
	SizeBytes int64 `json:"sizeBytes,omitempty"`
}

// EvalResources describes compute resource requirements and limits for an eval container.
type EvalResources struct {
	// Limits describes the maximum amount of compute resources allowed.
	// +optional
	Limits corev1.ResourceList `json:"limits,omitempty"`
}

// EvalLatency records latency percentiles (in seconds) aggregated across evaluated samples.
type EvalLatency struct {
	// P50 is the 50th percentile sample latency in seconds.
	// +optional
	P50 float64 `json:"p50,omitempty"`

	// P95 is the 95th percentile sample latency in seconds.
	// +optional
	P95 float64 `json:"p95,omitempty"`
}

// EvalTokens records token usage breakdown for an eval.
type EvalTokens struct {
	// Input is the number of input/prompt tokens consumed.
	// +optional
	Input int `json:"input,omitempty"`

	// Output is the number of output/completion tokens consumed.
	// +optional
	Output int `json:"output,omitempty"`

	// Total is the total number of tokens consumed (input + output).
	// +optional
	Total int `json:"total,omitempty"`

	// Reasoning is the number of reasoning/thinking tokens consumed.
	// +optional
	Reasoning int `json:"reasoning,omitempty"`

	// CacheRead is the number of cached input tokens read.
	// +optional
	CacheRead int `json:"cacheRead,omitempty"`

	// CacheWrite is the number of tokens written to the cache.
	// +optional
	CacheWrite int `json:"cacheWrite,omitempty"`
}

// SampleRange specifies a 1-based, inclusive window of samples to evaluate.
// +kubebuilder:validation:XValidation:rule="self.end >= self.start",message="end must be greater than or equal to start"
type SampleRange struct {
	// Start is the 1-based inclusive start index in the dataset.
	// +kubebuilder:validation:Minimum=1
	Start int `json:"start"`

	// End is the 1-based inclusive end index in the dataset.
	// +kubebuilder:validation:Minimum=1
	End int `json:"end"`
}

// ConditionTypeDiscovered is the condition type reporting whether discovery succeeded.
const ConditionTypeDiscovered = "Discovered"

// FinalizerDiscoverySandbox is the finalizer placed on Runs to ensure discovery and eval sandboxes are deleted.
const FinalizerDiscoverySandbox = "evalrunner.gke-labs.dev/discovery-sandbox"

// RepoSpec specifies the git repository and commit to evaluate.
type RepoSpec struct {
	// URL is the git clone URL for the repository under test.
	// +kubebuilder:validation:Required
	URL string `json:"url"`

	// Commit is the exact git commit SHA to checkout.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:Pattern=`^[0-9a-fA-F]{7,64}$`
	Commit string `json:"commit"`
}

// EvalSubsetSpec configures budgeted stratified subset selection across eval strata
// (such as historically failing, uncertain, unseen, and passing evals).
type EvalSubsetSpec struct {
	// MaxEvals caps the number of evals selected from the full suite.
	// +kubebuilder:validation:Minimum=1
	// +optional
	MaxEvals *int `json:"maxEvals,omitempty"`

	// MinPassingFraction is the minimum fraction of the subset budget reserved for the
	// consistently-passing stratum to maintain full-suite regression coverage (default: 0.20).
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=1
	// +optional
	MinPassingFraction *float64 `json:"minPassingFraction,omitempty"`

	// Seed optionally pins the deterministic random seed for within-stratum sampling.
	// When unset, the controller derives a deterministic seed from the resource name and commit.
	// +optional
	Seed *int64 `json:"seed,omitempty"`
}

// RunSpec defines the desired state of Run.
// +kubebuilder:validation:XValidation:rule="!(has(self.limit) && has(self.sampleRange))",message="limit and sampleRange are mutually exclusive"
type RunSpec struct {
	// Repo specifies the repository and commit to run.
	// +kubebuilder:validation:Required
	Repo RepoSpec `json:"repo"`

	// Model is the Inspect model identifier (e.g. mockllm/model, google/gemini-3.5-flash-lite).
	// If empty, the Run stops after discovery.
	// +optional
	Model string `json:"model,omitempty"`

	// Evals is an optional allow-list of eval IDs to run.
	// If empty, all evals with empty resources are eligible.
	// +optional
	Evals []string `json:"evals,omitempty"`

	// EvalSubset optionally selects a budgeted, high-signal stratified subset of discovered
	// evals while maintaining statistical coverage across the full suite.
	// Ignored when Evals is explicitly set.
	// +optional
	EvalSubset *EvalSubsetSpec `json:"evalSubset,omitempty"`

	// Limit is an optional per-eval cap on samples (passed to Inspect as --limit).
	// Mutually exclusive with SampleRange.
	// +kubebuilder:validation:Minimum=1
	// +optional
	Limit *int `json:"limit,omitempty"`

	// SampleRange is an optional 1-based inclusive window of samples to evaluate (e.g. {start: 1, end: 5}).
	// Passed to Inspect as --limit START-END. Mutually exclusive with Limit.
	// +optional
	SampleRange *SampleRange `json:"sampleRange,omitempty"`

	// Cohort is an optional cohort identifier grouping runs across suite expansions or configurations.
	// +optional
	Cohort string `json:"cohort,omitempty"`
}

// ManifestResource describes a resource needed by an eval.
type ManifestResource struct {
	// Type is the resource type (e.g., docker, kind-cluster, kubernetes-namespace, sandbox, gcp-project, gke-cluster).
	Type string `json:"type"`

	// Limits specifies the maximum resource limits for the eval sandbox container or docker/kind-cluster DinD sidecar.
	// Only valid when Type is "sandbox", "docker", or "kind-cluster". Supported keys are "cpu" and "memory".
	// +optional
	Limits corev1.ResourceList `json:"limits,omitempty"`
}

const (
	// ResourceTypeSandbox indicates the eval runs in its own sandbox from image, harness inside, no cluster credentials.
	ResourceTypeSandbox = "sandbox"

	// ResourceTypeDocker indicates the eval requires a Docker-in-Docker sidecar providing a Docker daemon.
	ResourceTypeDocker = "docker"

	// ResourceTypeGCPProject indicates the eval requires a leased GCP project from the controller pool.
	ResourceTypeGCPProject = "gcp-project"

	// ResourceTypeGKECluster indicates the eval requires a leased GKE cluster from the controller pool.
	ResourceTypeGKECluster = "gke-cluster"

	// ResourceTypeKindCluster indicates the eval requires a Docker-in-Docker sidecar on a kind node for ephemeral kind clusters.
	ResourceTypeKindCluster = "kind-cluster"
)

// ManifestImageBuild describes how to build a container image from the repository.
type ManifestImageBuild struct {
	// Context is the build context directory path within the repository (e.g. "hack/env" or ".").
	Context string `json:"context"`

	// Dockerfile is the optional path to the Dockerfile (resolved relative to Context first,
	// then relative to the repository root). Defaults to "Dockerfile" inside Context when empty.
	// +optional
	Dockerfile string `json:"dockerfile,omitempty"`

	// Target is the optional multi-stage build target passed via --target.
	// +optional
	Target string `json:"target,omitempty"`

	// Platform is the optional target platform passed via --platform (e.g. "linux/amd64").
	// +optional
	Platform string `json:"platform,omitempty"`

	// BuildArgs specifies optional key-value build arguments passed via --build-arg.
	// +optional
	BuildArgs map[string]string `json:"buildArgs,omitempty"`

	// TimeoutSeconds is the optional maximum duration in seconds the image build may run.
	// +kubebuilder:validation:Minimum=0
	// +optional
	TimeoutSeconds int32 `json:"timeoutSeconds,omitempty"`
}

// ManifestImage describes a named container image built from the repository.
type ManifestImage struct {
	// Name is the image name / tag (e.g. "support-agent-env:v12").
	Name string `json:"name"`

	ManifestImageBuild `json:",inline"`
}

// ManifestRepoCheckoutMode controls whether and when the eval repository is checked out
// into /workspace/repo inside an eval or evalSet sandbox.
// +kubebuilder:validation:Enum=always;none;verify-only
type ManifestRepoCheckoutMode string

const (
	// RepoCheckoutAlways clones the eval repository into /workspace/repo before the eval container starts (default).
	RepoCheckoutAlways ManifestRepoCheckoutMode = "always"

	// RepoCheckoutNone skips cloning the eval repository into the sandbox entirely.
	RepoCheckoutNone ManifestRepoCheckoutMode = "none"

	// RepoCheckoutVerifyOnly removes /workspace/repo before the agent phase starts and restores
	// verification files (or the repository) into /workspace/repo before running the verify command.
	RepoCheckoutVerifyOnly ManifestRepoCheckoutMode = "verify-only"
)

// ManifestEval describes a single eval discovered from .evals/list.
type ManifestEval struct {
	// ID is the unique stable identifier for the eval (e.g. triage/runbook_lookup).
	// +kubebuilder:validation:Required
	ID string `json:"id"`

	// Workdir is the directory to run the eval from.
	// Relative paths are resolved inside /workspace/repo; sandbox evals may also specify an
	// absolute path inside the container (e.g. "/app").
	// +optional
	Workdir string `json:"workdir,omitempty"`

	// RepoCheckout controls whether and when the eval repository is checked out into /workspace/repo.
	// Defaults to "always". "none" skips cloning the repository; "verify-only" (agent evals only)
	// removes /workspace/repo before the agent session begins and restores files for verification.
	// +optional
	RepoCheckout ManifestRepoCheckoutMode `json:"repoCheckout,omitempty"`

	// VerifyPaths specifies repository-relative file or directory paths staged before removing
	// /workspace/repo and restored into /workspace/repo before verification.
	// Valid only on agent evals with repoCheckout "verify-only".
	// +optional
	VerifyPaths []string `json:"verifyPaths,omitempty"`

	// Spec is the framework-specific eval reference (e.g. file.py@task_fn).
	// +kubebuilder:validation:Required
	Spec string `json:"spec"`

	// Image is the container image the eval runs in (prebuilt image reference or declared image build name).
	// If empty and ImageBuild is unset, uses the shared sample-runner image.
	// Mutually exclusive with ImageBuild.
	// +optional
	Image string `json:"image,omitempty"`

	// ImageBuild specifies an inline container image build spec for this eval's sandbox container.
	// Mutually exclusive with Image.
	// +optional
	ImageBuild *ManifestImageBuild `json:"imageBuild,omitempty"`

	// Command is the argv run inside the sandbox. If empty, uses the default invocation.
	// +optional
	Command []string `json:"command,omitempty"`

	// Resources specifies the declarative resource requirements for the eval.
	// +optional
	Resources []ManifestResource `json:"resources,omitempty"`

	// Images specifies which named images declared in the manifest this eval requires.
	// +optional
	Images []string `json:"images,omitempty"`

	// ImageBuilds declares named container image builds scoped to this eval.
	// Built only when this eval is scheduled in a Run.
	// +optional
	ImageBuilds []ManifestImage `json:"imageBuilds,omitempty"`

	// Paths specifies repository-relative path globs this eval is sensitive to.
	// When evaluating pull requests, changed files are matched against these globs.
	// +optional
	Paths []string `json:"paths,omitempty"`

	// Cohort is an optional cohort identifier grouping evals (e.g. default, customer-reported).
	// +kubebuilder:validation:MaxLength=64
	// +kubebuilder:validation:Pattern=`^[a-zA-Z0-9]([-_a-zA-Z0-9.]*[a-zA-Z0-9])?$`
	// +optional
	Cohort string `json:"cohort,omitempty"`

	// TimeoutSeconds is the maximum duration in seconds the eval command may run in the sandbox.
	// When unset, the controller's default execution step timeout is used.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=7200
	// +optional
	TimeoutSeconds *int `json:"timeoutSeconds,omitempty"`

	// Agent configures an optional agent evaluation on a sandbox eval.
	// Semantics: prepareCommand runs first; the file at instructionPath inside the sandbox
	// is the instruction given to an agent that runs outside the sandbox and drives it with
	// shell commands for at most agent.timeoutSeconds; then command runs as today and produces
	// /out/results.json.
	// +optional
	Agent *ManifestEvalAgent `json:"agent,omitempty"`

	// Prebuild is the optional name of a prebuild declared in Manifest.Prebuilds
	// that prepares shared artifacts before this eval runs.
	// +optional
	Prebuild string `json:"prebuild,omitempty"`

	// EvalSet is the optional name of the ManifestEvalSet this eval belongs to.
	// Populated automatically during normalization for evals nested under an evalSet.
	// +optional
	EvalSet string `json:"evalSet,omitempty"`
}

// ManifestEvalSet groups evals that share a common sandbox environment and optional
// one-time setupCommand / per-eval resetCommand.
type ManifestEvalSet struct {
	// Name is the unique identifier for this eval set (DNS-1123 label).
	// +kubebuilder:validation:Required
	Name string `json:"name"`

	// Image is the default container image (prebuilt reference or declared image build name) for evals in this set.
	// Mutually exclusive with ImageBuild.
	// +optional
	Image string `json:"image,omitempty"`

	// ImageBuild specifies the default inline container image build spec for evals in this set.
	// Mutually exclusive with Image.
	// +optional
	ImageBuild *ManifestImageBuild `json:"imageBuild,omitempty"`

	// Workdir is the default working directory for evals in this set.
	// Relative paths are resolved inside /workspace/repo; sandbox evalSets may also specify an
	// absolute path inside the container (e.g. "/app").
	// +optional
	Workdir string `json:"workdir,omitempty"`

	// RepoCheckout is the default repository checkout mode for evals in this set ("always", "none", or "verify-only").
	// +optional
	RepoCheckout ManifestRepoCheckoutMode `json:"repoCheckout,omitempty"`

	// VerifyPaths specifies default repository-relative file or directory paths staged and restored
	// for verification on agent evals using repoCheckout "verify-only".
	// +optional
	VerifyPaths []string `json:"verifyPaths,omitempty"`

	// Resources specifies the default declarative resource requirements for the eval set's sandbox.
	// +optional
	Resources []ManifestResource `json:"resources,omitempty"`

	// Images specifies default manifest image names required by evals in this set.
	// +optional
	Images []string `json:"images,omitempty"`

	// ImageBuilds declares named container image builds scoped to this eval set.
	// Built only when at least one eval in this set is scheduled in a Run.
	// +optional
	ImageBuilds []ManifestImage `json:"imageBuilds,omitempty"`

	// Paths specifies default repository-relative path globs for evals in this set.
	// +optional
	Paths []string `json:"paths,omitempty"`

	// Cohort is the default cohort identifier for evals in this set.
	// +optional
	Cohort string `json:"cohort,omitempty"`

	// Prebuild is the default prebuild name (key in Manifest.Prebuilds) for evals in this set.
	// +optional
	Prebuild string `json:"prebuild,omitempty"`

	// SetupCommand is the optional command argv run once per sandbox before executing evals in this set.
	// +optional
	SetupCommand []string `json:"setupCommand,omitempty"`

	// SetupTimeoutSeconds is the optional maximum duration in seconds SetupCommand may run.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=7200
	// +optional
	SetupTimeoutSeconds *int `json:"setupTimeoutSeconds,omitempty"`

	// ResetCommand is the optional command argv run between evals in a reused sandbox to clean or verify state.
	// +optional
	ResetCommand []string `json:"resetCommand,omitempty"`

	// ResetTimeoutSeconds is the optional maximum duration in seconds ResetCommand may run.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=7200
	// +optional
	ResetTimeoutSeconds *int `json:"resetTimeoutSeconds,omitempty"`

	// MaxSandboxes is the optional maximum number of concurrent warm sandboxes
	// for this eval set (capped by the cluster's maxParallelEvals and, for
	// kind-cluster eval sets, maxParallelKindSandboxes).
	// +kubebuilder:validation:Minimum=1
	// +optional
	MaxSandboxes *int `json:"maxSandboxes,omitempty"`

	// Evals lists the evals belonging to this eval set.
	// Cleared after normalization flattens them into Manifest.Evals.
	// +optional
	Evals []ManifestEval `json:"evals,omitempty"`
}

// ManifestPrebuild describes an optional named prebuild script declared in .evals/list
// that can be run once per (repo, commit, prebuildName) and cached across evals.
type ManifestPrebuild struct {
	// Image is the container image to run the prebuild command in.
	// +kubebuilder:validation:Required
	Image string `json:"image"`

	// Command is the command/script argv to run inside the prebuild container.
	// +kubebuilder:validation:Required
	Command []string `json:"command"`

	// TimeoutSeconds is the optional maximum duration in seconds the prebuild command may run.
	// +kubebuilder:validation:Minimum=0
	// +optional
	TimeoutSeconds int32 `json:"timeoutSeconds,omitempty"`

	// Paths specifies optional repository-relative path globs that affect this prebuild.
	// +optional
	Paths []string `json:"paths,omitempty"`

	// Resources specifies optional declarative resource requirements for the prebuild
	// (e.g. sandbox, kind-cluster).
	// +optional
	Resources []ManifestResource `json:"resources,omitempty"`
}

// ManifestEvalAgent configures an agent evaluation on a sandbox eval.
type ManifestEvalAgent struct {
	// PrepareCommand is the optional argv run inside the sandbox before the agent starts.
	// When present, argv must be non-empty.
	// +optional
	PrepareCommand []string `json:"prepareCommand,omitempty"`

	// InstructionPath is the required absolute path inside the sandbox to the instruction file for the agent.
	// +kubebuilder:validation:Required
	InstructionPath string `json:"instructionPath"`

	// TimeoutSeconds is the maximum duration in seconds the agent may drive the sandbox.
	// The default is unspecified until execution lands.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=7200
	// +optional
	TimeoutSeconds *int `json:"timeoutSeconds,omitempty"`
}

const (
	// DefaultCohort is the fallback cohort assigned to evals that do not declare one.
	DefaultCohort = "default"

	// MinEvalTimeoutSeconds is the minimum allowed timeout in seconds for an eval command.
	MinEvalTimeoutSeconds = 1

	// MaxEvalTimeoutSeconds is the maximum allowed timeout in seconds for an eval command (2 hours).
	MaxEvalTimeoutSeconds = 7200

	// DefaultEvalCPULimit is the fallback CPU limit applied to a sandbox eval container when unset.
	DefaultEvalCPULimit = "500m"

	// DefaultEvalMemoryLimit is the fallback memory limit applied to a sandbox eval container when unset.
	DefaultEvalMemoryLimit = "512Mi"

	// MaxEvalCPULimit is the maximum allowed CPU limit for a sandbox eval (16 cores).
	MaxEvalCPULimit = "16"

	// MaxEvalMemoryLimit is the maximum allowed memory limit for a sandbox eval (64Gi).
	MaxEvalMemoryLimit = "64Gi"
)

// Manifest is the parsed output of .evals/list.
type Manifest struct {
	// Images lists the images declared by the repository.
	// +optional
	Images []ManifestImage `json:"images,omitempty"`

	// Prebuilds lists optional named prebuild scripts declared by the repository.
	// +optional
	Prebuilds map[string]ManifestPrebuild `json:"prebuilds,omitempty"`

	// Evals lists all discovered evals.
	Evals []ManifestEval `json:"evals"`

	// EvalSets lists optional groups of evals sharing a sandbox environment
	// and optional setup/reset commands.
	// +optional
	EvalSets []ManifestEvalSet `json:"evalSets,omitempty"`
}

// RunDiscoveryStatus records pointers, counts, and checksum from eval discovery.
type RunDiscoveryStatus struct {
	// ManifestPath is the URI or path where the discovered manifest is stored in the artifact store.
	// +optional
	ManifestPath string `json:"manifestPath,omitempty"`

	// ManifestHash is the sha256 checksum (in sha256:<hex> format) of the stored manifest.
	// +optional
	ManifestHash string `json:"manifestHash,omitempty"`

	// EvalCount is the total number of evals in the discovered manifest.
	// +optional
	EvalCount int `json:"evalCount,omitempty"`

	// EligibleEvalCount is the number of evals in the manifest eligible for evaluation.
	// +optional
	EligibleEvalCount int `json:"eligibleEvalCount,omitempty"`

	// EvalIDs is a list of discovered eval IDs, capped at 50 to bound status size.
	// +optional
	EvalIDs []string `json:"evalIDs,omitempty"`
}

// ScoreRange represents the minimum and maximum values of a score or rate.
type ScoreRange struct {
	// Min is the minimum value in the range.
	Min float64 `json:"min"`

	// Max is the maximum value in the range.
	Max float64 `json:"max"`
}

// SuiteStratumStatus records per-stratum weights, coverage, and observed means for a
// modeled full-suite score estimate.
type SuiteStratumStatus struct {
	// Name identifies the stratum (for example, "failing", "uncertain", "unseen", or "passing").
	// +kubebuilder:validation:Required
	Name string `json:"name"`

	// TotalEvals is the total number of evals belonging to this stratum across the full suite.
	// +kubebuilder:validation:Minimum=1
	TotalEvals int `json:"totalEvals"`

	// EvaluatedEvals is the number of evals evaluated from this stratum.
	// +kubebuilder:validation:Minimum=0
	EvaluatedEvals int `json:"evaluatedEvals"`

	// Weight is the stratum's share of the full suite (TotalEvals / suite TotalEvals).
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=1
	Weight float64 `json:"weight"`

	// CandidateScore is the mean observed candidate score in this stratum.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=1
	// +optional
	CandidateScore *float64 `json:"candidateScore,omitempty"`

	// BaselineScore is the mean baseline score in this stratum when available.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=1
	// +optional
	BaselineScore *float64 `json:"baselineScore,omitempty"`

	// Delta is the mean paired delta (candidate - baseline) in this stratum when available.
	// +kubebuilder:validation:Minimum=-1
	// +kubebuilder:validation:Maximum=1
	// +optional
	Delta *float64 `json:"delta,omitempty"`
}

// SuiteEstimateStatus records an unbiased full-suite score (and optional baseline score and delta)
// with confidence intervals modeled from a prioritized or stratified subset of evals.
type SuiteEstimateStatus struct {
	// Score is the unbiased estimated full-suite score in [0, 1].
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=1
	Score float64 `json:"score"`

	// ScoreCI is the two-sided confidence interval for Score.
	ScoreCI ConfidenceInterval `json:"scoreCI"`

	// BaselineScore is the estimated full-suite baseline score in [0, 1] when available.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=1
	// +optional
	BaselineScore *float64 `json:"baselineScore,omitempty"`

	// Delta is the unbiased estimated full-suite delta (candidate - baseline) in [-1, 1] when available.
	// +kubebuilder:validation:Minimum=-1
	// +kubebuilder:validation:Maximum=1
	// +optional
	Delta *float64 `json:"delta,omitempty"`

	// DeltaCI is the two-sided confidence interval for Delta when available.
	// +optional
	DeltaCI *DeltaConfidenceInterval `json:"deltaCI,omitempty"`

	// DeltaMethod is the statistical method used to compute DeltaCI (e.g. "stratified-paired").
	// +optional
	DeltaMethod string `json:"deltaMethod,omitempty"`

	// EvaluatedEvals is the number of evals evaluated across all strata.
	// +kubebuilder:validation:Minimum=0
	EvaluatedEvals int `json:"evaluatedEvals"`

	// TotalEvals is the total number of evals in the full suite.
	// +kubebuilder:validation:Minimum=1
	TotalEvals int `json:"totalEvals"`

	// IsSubset is true when EvaluatedEvals < TotalEvals (i.e. the score is modeled from a subset).
	// +optional
	IsSubset bool `json:"isSubset,omitempty"`

	// HasFullStrataCoverage is true when every non-empty stratum has at least one evaluated eval.
	// +optional
	HasFullStrataCoverage bool `json:"hasFullStrataCoverage,omitempty"`

	// UsedBaselineHistory is true when historical baseline scores were used in the difference estimator.
	// +optional
	UsedBaselineHistory bool `json:"usedBaselineHistory,omitempty"`

	// Strata records per-stratum weights, coverage, and observed means.
	// +optional
	Strata []SuiteStratumStatus `json:"strata,omitempty"`
}

// RunSummary provides aggregate statistics across evals in a Run.
type RunSummary struct {
	// Evals is a compact string representing completed vs total evals (e.g. "2/2").
	// +optional
	Evals string `json:"evals,omitempty"`

	// EvalsCompleted is the number of evals that completed successfully.
	EvalsCompleted int `json:"evalsCompleted"`

	// EvalsFailed is the number of evals that failed.
	EvalsFailed int `json:"evalsFailed"`

	// EvalsTotal is the total number of evals.
	EvalsTotal int `json:"evalsTotal"`

	// TotalSamples is the total number of samples evaluated across all evals.
	TotalSamples int `json:"totalSamples"`

	// MeanSuccessRate is the simple mean of eval success rates across completed evals.
	// +optional
	MeanSuccessRate *float64 `json:"meanSuccessRate,omitempty"`

	// SuccessRateRange is the min and max of eval success rates across completed evals.
	// +optional
	SuccessRateRange *ScoreRange `json:"successRateRange,omitempty"`

	// Rates is a compact string of per-eval rates and confidence intervals for wide printer column display.
	// +optional
	Rates string `json:"rates,omitempty"`

	// SuiteEstimate records the unbiased estimated full-suite score and confidence interval
	// when this Run evaluates a subset of the discovered suite.
	// +optional
	SuiteEstimate *SuiteEstimateStatus `json:"suiteEstimate,omitempty"`
}

// RunStatus defines the observed state of Run.
type RunStatus struct {
	// Phase is the current lifecycle phase of the Run.
	// +optional
	Phase RunPhase `json:"phase,omitempty"`

	// Message is human-readable detail on failure or current status.
	// +optional
	Message string `json:"message,omitempty"`

	// Conditions represent the latest observations of the Run's state.
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// Discovery records pointers, hash, and counts for the discovered manifest.
	// +optional
	Discovery *RunDiscoveryStatus `json:"discovery,omitempty"`

	// DiscoveryDeadline is the deadline by which discovery must complete.
	// +optional
	DiscoveryDeadline *metav1.Time `json:"discoveryDeadline,omitempty"`

	// ExecutionDeadline is the deadline by which sample execution must complete.
	// +optional
	ExecutionDeadline *metav1.Time `json:"executionDeadline,omitempty"`

	// Prebuilds records the execution status of named manifest prebuilds required by this Run.
	// +optional
	Prebuilds []PrebuildStatus `json:"prebuilds,omitempty"`

	// EvalSetPools records the warm sandbox pool state for manifest evalSets in this Run.
	// +optional
	EvalSetPools []EvalSetPoolStatus `json:"evalSetPools,omitempty"`

	// Evals records the status and results for each executed eval.
	// +optional
	Evals []EvalStatus `json:"evals,omitempty"`

	// Artifacts is the base URI or prefix where artifacts for this Run are stored (e.g. gs://bucket/runs/<commit>/).
	// +optional
	Artifacts string `json:"artifacts,omitempty"`

	// Summary provides aggregate statistics across evals in the Run.
	// +optional
	Summary *RunSummary `json:"summary,omitempty"`

	// CostUSD is the estimated total evaluation cost in USD for this Run.
	// +optional
	CostUSD *float64 `json:"costUSD,omitempty"`

	// GitHubCheckRun records the status of the GitHub check run posted for this Run.
	// +optional
	GitHubCheckRun *RunGitHubCheckRunStatus `json:"githubCheckRun,omitempty"`
}

// RunGitHubCheckRunStatus records the status of the GitHub check run posted for a branch-head Run.
type RunGitHubCheckRunStatus struct {
	// ID is the ID of the posted GitHub check run.
	// +optional
	ID int64 `json:"id,omitempty"`

	// LastPostedHash is the hash of the check run state when last posted.
	// +optional
	LastPostedHash string `json:"lastPostedHash,omitempty"`

	// PermanentError indicates that check-run reporting encountered a non-retryable GitHub error
	// (such as 403 or 404) and will not be retried for this Run.
	// +optional
	PermanentError bool `json:"permanentError,omitempty"`

	// Message is human-readable detail on check-run status or failure.
	// +optional
	Message string `json:"message,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Namespaced,shortName=run
// +kubebuilder:printcolumn:name="Phase",type="string",JSONPath=".status.phase"
// +kubebuilder:printcolumn:name="Evals",type="string",JSONPath=".status.summary.evals"
// +kubebuilder:printcolumn:name="Samples",type="integer",JSONPath=".status.summary.totalSamples"
// +kubebuilder:printcolumn:name="Rates",type="string",priority=1,JSONPath=".status.summary.rates"
// +kubebuilder:printcolumn:name="Age",type="date",JSONPath=".metadata.creationTimestamp"

// Run is the Schema for the runs API.
type Run struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   RunSpec   `json:"spec,omitempty"`
	Status RunStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// RunList contains a list of Run.
type RunList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []Run `json:"items"`
}

func init() {
	SchemeBuilder.Register(&Run{}, &RunList{})
}
