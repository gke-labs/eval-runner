<!--
Copyright 2026 Google LLC

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# API Reference: Run (v1alpha1)

**Group**: `evalrunner.gke-labs.dev`  
**Version**: `v1alpha1`  
**Kind**: `Run`  
**Scope**: Namespaced (runs reside in the `eval-runner` namespace)

> **Note**: `v1alpha1` is provisional and subject to change in future releases.

## Overview

A `Run` represents an evaluation run against a specific commit of a git repository. The eval-runner controller reconciles `Run` objects in two stages:
1. **Discovery**: Executes `.evals/list` discovery inside an untrusted, zero-privilege sandbox in the `eval-runner-sandbox` namespace (`mkdir -p /var/lib/eval-runner/out && ./.evals/list > /var/lib/eval-runner/out/manifest.json`). The controller pulls the file via sandboxd REST `ReadFile` (`/out/manifest.json`), stores the manifest in the artifact store under `runs/<commit>/manifest.json`, and records progress and pointers in `status.discovery` (`manifestPath`, `manifestHash`, `evalCount`, `eligibleEvalCount`, and up to 50 `evalIDs`). If `spec.model` is empty, the Run stops at `Discovered`.
2. **Sample Execution**: If `spec.model` is set, the controller loads the manifest by URI (with an in-memory cache, commit prefix confinement, and hash verification), executes eligible evals from the manifest in isolated sandboxes in `eval-runner-sandbox` using Inspect, pulls out results, computes aggregate scores, and records per-eval status in `status.evals`.

## Example

```yaml
apiVersion: evalrunner.gke-labs.dev/v1alpha1
kind: Run
metadata:
  name: docs-comprehension-run
  namespace: eval-runner
spec:
  repo:
    url: https://github.com/gke-labs/eval-runner.git
    commit: abc123def456...
  model: google/gemini-3.5-flash-lite
  evals:
    - docs/readme_comprehension
    - docs/readme_comprehension_blind
  limit: 20
status:
  phase: Completed
  message: ""
  conditions:
    - type: Discovered
      status: "True"
      reason: Discovered
      message: "Discovered 2 evals"
  discovery:
    manifestPath: gs://my-eval-bucket/runs/abc123def456/manifest.json
    manifestHash: sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855
    evalCount: 2
    eligibleEvalCount: 2
    evalIDs:
      - docs/readme_comprehension
      - docs/readme_comprehension_blind
  evals:
    - id: docs/readme_comprehension
      phase: Completed
      samples: 20
      successes: 17
      meanScore: 0.85
      successRate: 0.85
      successRateCI:
        lower: 0.64
        upper: 0.95
        confidence: 0.95
        method: wilson
      logPath: ""
      logHash: ""
    - id: docs/readme_comprehension_blind
      phase: Completed
      samples: 20
      successes: 5
      meanScore: 0.25
      successRate: 0.25
      successRateCI:
        lower: 0.11
        upper: 0.47
        confidence: 0.95
        method: wilson
      logPath: ""
      logHash: ""
  summary:
    evals: "2/2"
    evalsCompleted: 2
    evalsFailed: 0
    evalsTotal: 2
    totalSamples: 40
    meanSuccessRate: 0.55
    successRateRange:
      min: 0.25
      max: 0.85
    rates: "docs/readme_comprehension=0.85 [0.64, 0.95], docs/readme_comprehension_blind=0.25 [0.11, 0.47]"
```

## Specification (`spec`)

| Field | Type | Description |
|---|---|---|
| `repo` | `RepoSpec` | Git repository and commit to evaluate. **Required.** |
| `repo.url` | `string` | The clone URL for the repository under test. **Required.** |
| `repo.commit` | `string` | The exact git commit SHA (7 to 64 hex characters) to check out. **Required.** |
| `model` | `string` | Inspect model identifier (e.g. `mockllm/model`, `google/gemini-3.5-flash-lite`). If empty, the Run stops after discovery. |
| `evals` | `[]string` | Optional allow-list of eval IDs to run. Default: all evals declaring `resources: []`. |
| `limit` | `*int` | Optional per-eval cap on samples (passed to Inspect as `--limit`) for cost and time control. Mutually exclusive with `sampleRange`. |
| `sampleRange` | `*SampleRange` | Optional 1-based inclusive window of samples to evaluate (`{start, end}`). Passed to Inspect as `--limit START-END`. Mutually exclusive with `limit`. |
| `sampleRange.start` | `int` | 1-based inclusive start index in the dataset order ($\ge 1$). |
| `sampleRange.end` | `int` | 1-based inclusive end index in the dataset order ($\ge \text{start}$). |
| `cohort` | `string` | Optional run-level cohort identifier grouping runs across suite expansions or configurations (e.g. set by webhook `defaultCohort`). Operates as a run-level filter (`?cohort=`) on `/series` and series detail pages. Distinct from eval-level cohorts (`evals[].cohort` in manifest and `status.evals[].cohort` in Run status) which group evals within a Run. |

## Status (`status`)

| Field | Type | Description |
|---|---|---|
| `phase` | `string` | The current lifecycle phase of the run. See [Phases](#phases). |
| `message` | `string` | Human-readable explanation or error details (including stderr tail on failure). |
| `conditions` | `[]metav1.Condition` | Standard Kubernetes condition list. Includes condition `Discovered`. |
| `manifest` | `*Manifest` | The parsed output of `.evals/list` upon successful discovery. |
| `discoveryDeadline` | `*metav1.Time` | Overall deadline by which discovery must complete. |
| `executionDeadline` | `*metav1.Time` | Overall deadline by which sample execution must complete. |
| `prebuilds` | `[]PrebuildStatus` | Per-prebuild execution status for manifest prebuilds required by this Run. See [PrebuildStatus](#prebuildstatus-statusprebuilds). |
| `evals` | `[]EvalStatus` | Per-eval execution results and score aggregates. See [EvalStatus](#evalstatus-statusevals). |
| `artifacts` | `string` | Storage base URI or prefix where artifacts for this Run are persisted (e.g. `gs://<bucket>/runs/<commit>/`). |
| `summary` | `*RunSummary` | Aggregate execution counts and success rate range across evals. See [Summary](#runsummary). |
| `costUSD` | `*float64` | Total estimated evaluation cost in USD for this Run from model prices when known (omitted otherwise). |
| `githubCheckRun` | `*RunGitHubCheckRunStatus` | Status of the GitHub check run posted for this Run. See [RunGitHubCheckRunStatus](#rungithubcheckrunstatus-statusgithubcheckrun). |

### Phases

| Phase | Description |
|---|---|
| `Pending` | The Run has been created and is queued for discovery. |
| `Discovering` | A sandbox is running in `eval-runner-sandbox` performing discovery via git clone and `.evals/list`. |
| `Discovered` | Discovery succeeded. `status.discovery` records the stored manifest pointer and discovered evals, and the discovery sandbox has been cleaned up. (Terminal if `spec.model` is empty). |
| `Running` | Evals are actively executing in parallel sandboxes in `eval-runner-sandbox`. |
| `Completed` | All evals have finished execution and per-eval aggregates are recorded in `status.evals`. |
| `Failed` | Discovery or execution encountered a terminal error (e.g. invalid commit, non-zero command exit, invalid manifest, deadline exceeded). Details are in `status.message`. |

### PrebuildStatus (`status.prebuilds[]`)

| Field | Type | Description |
|---|---|---|
| `name` | `string` | Prebuild name matching a key in `Manifest.Prebuilds`. |
| `phase` | `string` | Execution phase of the prebuild (`Pending`, `Running`, `Completed`, `Failed`). |
| `startedAt` | `*metav1.Time` | Timestamp when the prebuild transitioned to `Running`. |
| `finishedAt` | `*metav1.Time` | Timestamp when the prebuild reached a terminal phase (`Completed`, `Failed`). |
| `message` | `string` | Human-readable detail on prebuild status (such as cache hit or failure detail). |
| `executionID` | `string` | In-flight async process identifier while the prebuild is running (cleared on terminal phase). |

### EvalStatus (`status.evals[]`)

| Field | Type | Description |
|---|---|---|
| `id` | `string` | Unique eval identifier matching the manifest. |
| `phase` | `string` | Execution phase of the eval (`Pending`, `Running`, `Completed`, `Failed`). |
| `startedAt` | `*metav1.Time` | Timestamp when the eval transitioned to `Running`. |
| `finishedAt` | `*metav1.Time` | Timestamp when the eval reached a terminal phase (`Completed`, `Failed`). |
| `samples` | `int` | Number of samples scored. |
| `successes` | `int` | Number of samples with score >= 1.0 (for binary scorers). |
| `meanScore` | `*float64` | Mean of per-sample scores. Numeric values are taken as-is (unclamped), 'C'/'CORRECT'/'YES'/'TRUE' map to 1.0, 'P'/'PARTIAL' map to 0.5, and 'I'/'INCORRECT'/'N'/'NOANSWER' map to 0.0. |
| `successRate` | `*float64` | Point estimate of the eval success rate in [0, 1]. |
| `successRateCI` | `*ConfidenceInterval` | 95% confidence interval for success rate. See [ConfidenceInterval](#confidenceinterval) and [Statistics](statistics.md). |
| `successRateSD` | `*float64` | Sample standard deviation of scores (for non-binary scorers via `stats.Mean`). |
| `message` | `string` | Failure detail or bounded error information if the eval failed. |
| `logPath` | `string` | Storage path or URI where the raw Inspect log was stored by the artifact sink. |
| `logHash` | `string` | SHA-256 checksum (in `sha256:<hex>` format) of the stored eval artifact's content as produced. |
| `sampleRange` | `*SampleRange` | Sample window evaluated for this eval (`{start, end}`). |
| `tokens` | `*EvalTokens` | Token usage breakdown consumed for this eval when present in Inspect logs. |
| `latency` | `*EvalLatency` | Sample latency percentiles (`p50`, `p95` in seconds) aggregated across evaluated samples. |
| `costUSD` | `*float64` | Estimated eval cost in USD from model prices when known (omitted otherwise). |
| `costSource` | `string` | Provenance of model prices used to compute `costUSD` (`configmap` or `default`). |
| `possibleSamples` | `int` | Total dataset size (possible samples) when known from the Inspect log (`eval.dataset.samples`). |
| `samplesDone` | `int` | Number of samples completed so far while the eval is running. |
| `samplesPlanned` | `int` | Expected total number of samples to be evaluated for this eval. |
| `lastProgressAt` | `*metav1.Time` | Timestamp when `samplesDone` was last updated. |
| `cohort` | `string` | Cohort identifier of the eval (defaults to `"default"`). Written with the eval execution result so that the UI can group evals by cohort directly from Run status without reloading the stored manifest. |
| `timeoutSeconds` | `int` | Effective execution timeout applied to the eval command in seconds (sandbox evals). |
| `resources` | `*EvalResources` | Compute resource limits applied to the eval sandbox container (`limits.cpu`, `limits.memory`). |
| `restarts` | `int` | Number of times the eval was restarted after being interrupted (e.g. by a controller restart or infrastructure retry). |
| `failureAttempts` | `int` | Number of eval execution attempts that failed due to infrastructure issues. Controller restarts do not count toward this limit. |
| `restartReason` | `string` | Reason for the last eval restart (e.g. controller restart, pod failure, missing sandbox). |
| `sessionName` | `string` | Name of the `Session` resource in the same namespace running the controller-hosted agent loop for an agent eval. |

### EvalLatency

| Field | Type | Description |
|---|---|---|
| `p50` | `float64` | 50th percentile sample latency in seconds. |
| `p95` | `float64` | 95th percentile sample latency in seconds. |

### ConfidenceInterval

| Field | Type | Description |
|---|---|---|
| `lower` | `float64` | Lower confidence bound (bounded in [0, 1]). |
| `upper` | `float64` | Upper confidence bound (bounded in [0, 1]). |
| `confidence` | `float64` | Confidence level (0.95 for 95% confidence). |
| `method` | `string` | Method used: `"wilson"` for binary scorers via `stats.Proportion`, or `"t"` for partial credit continuous scores via `stats.Mean`. |

### RunSummary (`status.summary`)

| Field | Type | Description |
|---|---|---|
| `evals` | `string` | Compact completed vs total evals string (e.g. `"2/2"`). Displayed in `kubectl get runs` under `EVALS`. |
| `evalsCompleted` | `int` | Number of evals that completed successfully. |
| `evalsFailed` | `int` | Number of evals that failed. |
| `evalsTotal` | `int` | Total number of evals. |
| `totalSamples` | `int` | Sum of scored samples across all evals. Displayed in `kubectl get runs` under `SAMPLES`. |
| `meanSuccessRate` | `*float64` | Simple arithmetic mean of eval success rates across completed evals. |
| `successRateRange` | `*ScoreRange` | Min and max eval success rates across completed evals (`{min, max}`). |
| `rates` | `string` | Compact per-eval rates and confidence intervals `id=rate [lo,hi]` capped at 120 chars. Displayed in `kubectl get runs -o wide` under `RATES`. |

### RunGitHubCheckRunStatus (`status.githubCheckRun`)

| Field | Type | Description |
|---|---|---|
| `id` | `int64` | ID of the posted GitHub check run. |
| `lastPostedHash` | `string` | Hash of the check run state when last posted. |
| `permanentError` | `bool` | Indicates that check-run reporting encountered a non-retryable GitHub error (such as 403 or 404) and will not be retried for this Run. |
| `message` | `string` | Human-readable detail on check-run status or failure. |

### Printer Columns

The `Run` CRD declares additional printer columns for `kubectl`:

- **Standard view (`kubectl get runs`)**:
  - `PHASE` (`.status.phase`): Current lifecycle phase.
  - `EVALS` (`.status.summary.evals`): Evals completed / total (e.g. `2/2`).
  - `SAMPLES` (`.status.summary.totalSamples`): Total samples evaluated across all evals.
  - `AGE` (`.metadata.creationTimestamp`): Age of the custom resource.
- **Wide view (`kubectl get runs -o wide`)**:
  - `RATES` (`.status.summary.rates`): Compact string of per-eval rates and 95% confidence intervals (e.g. `docs/readme_comprehension=1.00 [0.84, 1.00]`), capped in length with ellipsis.

### Discovery (`status.discovery`)

> **Breaking change in v1alpha1**: `status.manifest` has been removed from the `Run` status to prevent etcd bloat and unbounded custom resource sizes. Discovered manifests are stored durably in the artifact store under `runs/<commit>/manifest.json`, and progress, pointers, and counts are tracked in `status.discovery`.

| Field | Type | Description |
|---|---|---|
| `manifestPath` | `string` | Storage path or URI in the artifact store (e.g., `gs://bucket/runs/<commit>/manifest.json`, local path, or `mem://...`). |
| `manifestHash` | `string` | Checksum of the raw manifest JSON stored in the artifact store (`sha256:<hex>`). Verified on load to detect hash drift. |
| `evalCount` | `int` | Total number of evals declared in the discovered manifest. |
| `eligibleEvalCount` | `int` | Number of evals in the manifest eligible for execution (evals with empty resources). |
| `evalIDs` | `[]string` | Initial slice of discovered eval IDs, capped at 50 to bound serialized CRD size. Consumers requiring more than 50 evals load the manifest by URI from `manifestPath`. |

### Stored Manifest Format (`runs/<commit>/manifest.json`)

The raw manifest generated by the repository's `.evals/list` discovery step is written to `/var/lib/eval-runner/out/manifest.json` in the discovery sandbox, pulled by the controller, and persisted to the artifact store as `runs/<commit>/manifest.json`:

| Field | Type | Description |
|---|---|---|
| `images` | `[]ManifestImage` | Container images declared by the repository under test. Referenced images (via `evals[].image`, `evals[].images`, `evalSets[].image`, `evalSets[].images`, or `prebuilds.<name>.image`) are automatically lowered into synthetic `Prebuild` entries (`image:<name>`) running `docker buildx build --push` in a `docker` sandbox with BuildKit registry caching into `imageRegistry` (or `EVAL_IMAGE_REGISTRY` when `registryServicePortalEnabled=true`) at deterministic tag `<registry>/eval-images/<repo>/<image>:<commit>`. |
| `images[].name` | `string` | Unique image name / tag (e.g. `support-agent-env:v12`). |
| `images[].context` | `string` | Build context directory path within the repository (e.g. `hack/env` or `.`). |
| `images[].dockerfile` | `string` | Optional path to the Dockerfile (resolved relative to `context` first, then repository root; defaults to `<context>/Dockerfile`). |
| `images[].target` | `string` | Optional multi-stage build target passed via `--target`. |
| `images[].platform` | `string` | Optional target platform passed via `--platform` (e.g. `linux/amd64`). |
| `images[].buildArgs` | `map[string]string` | Optional key-value build arguments passed via `--build-arg`. |
| `images[].timeoutSeconds` | `int32` | Optional maximum duration in seconds the image build may run (defaults to 600s). |
| `prebuilds` | `map[string]ManifestPrebuild` | Optional named prebuild scripts keyed by DNS-1123 label (`[a-z0-9]([-a-z0-9]*[a-z0-9])?`, max 63 chars) that can run once per `(repo, commit, prebuildName)` and be cached across evals. |
| `prebuilds.<name>.image` | `string` | Required container image to run the prebuild command in. |
| `prebuilds.<name>.command` | `[]string` | Required command/script argv to run inside the prebuild container. |
| `prebuilds.<name>.timeoutSeconds` | `int32` | Optional maximum duration in seconds the prebuild command may run ($\ge 0$). |
| `prebuilds.<name>.paths` | `[]string` | Optional repository-relative glob patterns of source paths that affect this prebuild. |
| `prebuilds.<name>.resources` | `[]ManifestResource` | Optional declarative resource requirements for the prebuild (e.g. `sandbox`, `docker`, `kind-cluster`), validated with the same rules as `evals[].resources`. |
| `evalSets` | `[]ManifestEvalSet` | Optional eval sets grouping evals that share a warm sandbox pool (optionally initialized with `setupCommand` and cleaned between evals with `resetCommand`). Nested evals are flattened into `evals` during normalization while inheriting set-level defaults (`image` or `imageBuild`, `workdir`, `resources`, `images`, `paths`, `cohort`, `prebuild`). |
| `evalSets[].name` | `string` | Required unique DNS-1123 label identifying the eval set. |
| `evalSets[].image` | `string` | Default container image (prebuilt reference or declared image build name) inherited by evals in this set; mutually exclusive with `imageBuild`; one of `image` or `imageBuild` is required when `setupCommand` or `resetCommand` is set. |
| `evalSets[].imageBuild` | `ManifestImageBuild` | Default inline container image build spec (`context`, `dockerfile`, `target`, `platform`, `buildArgs`, `timeoutSeconds`) inherited by evals in this set unless overridden. Mutually exclusive with `image`. Built only when at least one scheduled eval uses it. |
| `evalSets[].imageBuilds` | `[]ManifestImage` | Named container image builds scoped to this evalSet. Built only when at least one eval in this set is scheduled in the Run; resolved before top-level `images` and injected via `EVAL_IMAGES`. |
| `evalSets[].workdir` | `string` | Default working directory inherited by evals in this set. Relative paths resolve inside `/var/lib/eval-runner/repo`; sandbox evalSets may also specify an absolute container path (e.g. `/app` or `/workspace`). |
| `evalSets[].repoCheckout` | `string` | Default repository checkout mode inherited by evals in this set (`"always"`, `"none"`, or `"verify-only"`). |
| `evalSets[].verifyPaths` | `[]string` | Default repository-relative file or directory paths staged and restored for verification (inherited by agent evals using `repoCheckout: "verify-only"`). |
| `evalSets[].resources` | `[]ManifestResource` | Default declarative resource requirements (e.g. `sandbox`, `docker`, `kind-cluster`, `gcp-project`, `gke-cluster`) inherited by evals in this set. Warm sandboxes lease one `gcp-project` and/or `gke-cluster` per warm sandbox and propagate credentials/env across `setupCommand`, evals, and `resetCommand`. |
| `evalSets[].images` | `[]string` | Default container image names inherited by evals in this set. |
| `evalSets[].paths` | `[]string` | Default repository-relative path globs inherited by evals in this set. |
| `evalSets[].cohort` | `string` | Default eval cohort identifier inherited by evals in this set. |
| `evalSets[].prebuild` | `string` | Default prebuild name inherited by evals in this set. |
| `evalSets[].setupCommand` | `[]string` | Optional command argv run once per warm sandbox before executing evals in this set. |
| `evalSets[].setupTimeoutSeconds` | `integer` | Optional maximum duration in seconds `setupCommand` may run (`1` to `7200`). |
| `evalSets[].resetCommand` | `[]string` | Optional command argv run between evals in a reused warm sandbox to reset or verify state. |
| `evalSets[].resetTimeoutSeconds` | `integer` | Optional maximum duration in seconds `resetCommand` may run (`1` to `7200`). |
| `evalSets[].maxSandboxes` | `integer` | Optional maximum number of concurrent warm sandboxes for this eval set ($\ge 1$). Capped by the cluster's `maxParallelEvals` (and, for `kind-cluster` eval sets, `maxParallelKindSandboxes`). When omitted, warm pool size is bounded only by the cluster concurrency limits and pending eval count. Warm sandboxes are reused sequentially across evals until all evals in the set complete. |
| `evalSets[].evals` | `[]ManifestEval` | Evals belonging to this set (cleared after normalization flattens them into `evals` with `evalSet` set to the set's `name`). |
| `evals` | `[]ManifestEval` | Discovered evals. |
| `evals[].id` | `string` | Stable unique eval identifier (e.g., `triage/runbook_lookup`). |
| `evals[].workdir` | `string` | Optional working directory from which to execute the eval (and agent `Session`). Relative paths resolve inside `/var/lib/eval-runner/repo`; sandbox evals may also specify an absolute path inside the container (e.g. `/app` or `/workspace`). When omitted, defaults to `/var/lib/eval-runner/repo` when the repository is mounted for that phase, or the container image's `WORKDIR` (falling back to `/var/lib/eval-runner`) when the repository is not mounted (`repoCheckout: "none"`, `run.spec.repo.url` empty, or the agent phase of `repoCheckout: "verify-only"`). Must be empty or an absolute path outside `/var/lib/eval-runner/repo` when `repoCheckout` is `"none"` or `"verify-only"`. |
| `evals[].repoCheckout` | `string` | Controls whether and when the eval repository is checked out into `/var/lib/eval-runner/repo`. Defaults to `"always"`. `"none"` (sandbox evals only) omits the `checkout-repo` init container so `/var/lib/eval-runner/repo` is never created. `"verify-only"` (sandbox agent evals only) runs `prepareCommand` and reads `instructionPath`, stages `verifyPaths` (or the repository excluding `.git`) outside the container, removes `/var/lib/eval-runner/repo` before starting the agent `Session`, and restores the staged files into `/var/lib/eval-runner/repo` before running `command`. |
| `evals[].verifyPaths` | `[]string` | Optional repository-relative file or directory paths (valid only on sandbox agent evals with `repoCheckout: "verify-only"`). When set, only these paths are staged and restored into `/var/lib/eval-runner/repo` for verification (keeping solutions and unrelated benchmark files out of the container). |
| `evals[].spec` | `string` | Framework-specific entrypoint specification (e.g. `file.py@task_fn`). |
| `evals[].image` | `string` | Container image the eval runs in (prebuilt reference or declared image build name); mutually exclusive with `imageBuild`. Empty (when `imageBuild` is unset) uses the shared sample-runner image. |
| `evals[].imageBuild` | `ManifestImageBuild` | Inline container image build spec (`context`, `dockerfile`, `target`, `platform`, `buildArgs`, `timeoutSeconds`) for this eval's sandbox container. Mutually exclusive with `image`. Built only when this eval is scheduled in the Run; identical build specs across evals (such as agent/oracle pairs) share a single spec-fingerprinted synthetic `Prebuild`. |
| `evals[].imageBuilds` | `[]ManifestImage` | Named container image builds scoped to this eval. Built only when this eval is scheduled in the Run; resolved lexically (`eval.imageBuilds` -> `evalSet.imageBuilds` -> top-level `images`) and injected via `EVAL_IMAGES`. |
| `evals[].command` | `[]string` | Argv run inside the sandbox; empty means the current `inspect eval` invocation. Required when `agent` is set. |
| `evals[].timeoutSeconds` | `integer` | Optional maximum duration in seconds the sandbox eval `command` may run. When unset, defaults to the controller execution step timeout (2 minutes). Valid values are `1` to `7200` (2 hours). Values outside this range fail the eval at discovery with an error message. The eval command timeout is capped by the Run's `ExecutionDeadline` (the shorter duration wins). Standard step timeouts continue to apply to git clone, git checkout, results read, and artifact storage. |
| `evals[].resources` | `[]ManifestResource` | Declarative resource requirements for the eval. Resource type `sandbox` means run this eval in its own sandbox from `image` or `imageBuild`, harness inside, no cluster credentials. Resource type `docker` adds a privileged Docker-in-Docker sidecar (`2` CPU, `4Gi` memory, and `20Gi` ephemeral-storage default requests; `4` CPU and `8Gi` memory default limits) sharing `/var/lib/eval-runner`, injects `DOCKER_HOST=tcp://127.0.0.1:2375` (clearing `DOCKER_TLS_VERIFY` and `DOCKER_CERT_PATH`), and wires Service Portal CA and per-repository OCI registry (`EVAL_IMAGE_REGISTRY`) without coupling the sandbox to `nodes-kind` or kind bootstrap assets. Resource type `kind-cluster` adds the same Docker-in-Docker sidecar, schedules the pod onto `nodes-kind` nodes, and mounts kind service-portal bootstrap assets when Service Portal is enabled. Resource type `gcp-project` leases a pooled project (`PooledResource` CR of type `gcp-project`, optionally synchronized from `gcpProjectPool`) or creates an ephemeral GCP project and injects impersonated OAuth2 credentials via the Service Portal for `*.googleapis.com`, `*.gke.goog`, and `*.pkg.dev`. Resource type `gke-cluster` leases a pre-created GKE cluster (`PooledResource` CR of type `gke-cluster`, optionally synchronized from `gkeClusterPool`), mounts a read-only zero-secret kubeconfig at `/var/run/eval-runner/kubeconfig/config` (`KUBECONFIG` + `GKE_CLUSTER_*` env vars), and injects an impersonated OAuth2 Bearer token via the Service Portal for the cluster's DNS endpoint. Sandbox evals run as the image's user (root allowed, admitted under baseline), clone the evaluated repository at the Run's commit, and execute `command` at the repository root, reporting sample outcomes via `/out/results.json`. Evals with unknown resource types are marked `Failed`. |
| `evals[].resources[].type` | `string` | Resource type (e.g. `sandbox`, `docker`, `kind-cluster`, `gcp-project`, `gke-cluster`). |
| `evals[].resources[].limits` | `corev1.ResourceList` | Optional compute resource limits for the eval sandbox container or DinD sidecar (for `type: "sandbox"`, `cpu` $\le 16$ default `500m`, `memory` $\le 64\text{Gi}$ default `512Mi`; for `type: "docker"` or `type: "kind-cluster"`, `cpu` $\le 16$ default `4`, `memory` $\le 64\text{Gi}$ default `8Gi`). |
| `evals[].images` | `[]string` | Names of declared images (`eval.imageBuilds`, `evalSet.imageBuilds`, or top-level `images`) required by this eval. |
| `evals[].paths` | `[]string` | Optional repository-relative glob patterns (e.g. `["docs/**", "evals/docs_*"]`) this eval is sensitive to. Used for changed-file affinity in PR Comparisons. |
| `evals[].cohort` | `string` | Optional eval cohort identifier (e.g. `customer-reported-q4`). Validated to $\le 64$ characters, label-safe (`^[a-zA-Z0-9]([-_a-zA-Z0-9.]*[a-zA-Z0-9])?$`). Defaults to `"default"`. Groups evals into cohorts for suite expansion tracking on `/series?view=cohorts`. |
| `evals[].agent` | `ManifestEvalAgent` | Optional agent evaluation configuration, valid only on evals declaring a `sandbox` resource. `command` is required when `agent` is set. Semantics: `prepareCommand` runs first; the file at `instructionPath` inside the sandbox is the instruction given to an agent that runs outside the sandbox and drives it with shell commands for at most `agent.timeoutSeconds`; then `command` runs as today and produces `/out/results.json`. |
| `evals[].agent.prepareCommand` | `[]string` | Optional argv run inside the sandbox before the agent starts. When present, argv must be non-empty. |
| `evals[].agent.instructionPath` | `string` | Required absolute path inside the sandbox to the instruction file for the agent. |
| `evals[].agent.timeoutSeconds` | `integer` | Optional maximum duration in seconds the agent may drive the sandbox. Valid values are `1` to `7200` (2 hours). |
| `evals[].prebuild` | `string` | Optional name of a prebuild declared in `prebuilds` that prepares shared artifacts before this eval runs. Must reference an existing key in `prebuilds`. |
| `evals[].evalSet` | `string` | Optional name of the `ManifestEvalSet` in `evalSets` this eval belongs to. |

### Manifest Image Builds (`images`, `imageBuild`, `imageBuilds`)

When `.evals/list` declares container image builds—either top-level in `images[]` or scoped to an eval or `evalSet` via `imageBuild` / `imageBuilds[]`—the controller synthesizes `Prebuild` entries with `resources: [{type: "sandbox"}, {type: "docker"}]` and tracks them in `Run.status.prebuilds[]`, building only the images required by the evals and `evalSets` actually scheduled in the `Run`:

- **Deterministic image references, lexical scoping & deduplication**: Top-level `images[]` lower to `image:<name>` at `<registry>/eval-images/<repo>/<name>:<commit>`. Per-eval and per-evalSet `imageBuild`/`imageBuilds[]` lower to spec-fingerprinted `image:spec-<fingerprint>` entries at `<registry>/eval-images/<repo>/spec-<fingerprint>:<commit>`, deduplicating identical build specs (such as agent/oracle eval pairs or evals inheriting `evalSet.imageBuild`) across subsets and Runs. Named image lookups resolve lexically (`eval.imageBuilds` -> `evalSet.imageBuilds` -> top-level `images`), rewrite `eval.image`/`evalSet.image`/`prebuild.image` to the pushed reference (using `imageRegistry` from `eval-runner-config`, falling back to `EVAL_IMAGE_REGISTRY` when `registryServicePortalEnabled=true`), and inject all resolved named references required by an eval or `evalSet` as a JSON map in `EVAL_IMAGES`.
- **Caching**: Same-commit reruns (including across different eval subsets sharing the same build spec) skip the build sandbox via the standard `Prebuild` completion marker (`runs/<commit>/prebuilds/<prebuildName>/done.json`); cross-commit builds reuse layers via BuildKit registry caching (`--cache-from` and `mode=max` `--cache-to` on baseline/branch/manual Runs; `read-only` on PRs).
- **Failure isolation**: Build failures (or missing registry configuration) mark the synthetic `Prebuild` as `Failed` in `Run.status.prebuilds[]` with the build error tail and fail only dependent evals while independent evals continue to execute.

### Prebuild BuildKit Layer Cache Contract

When the cluster enables the in-cluster OCI registry Service Portal (`registryServicePortalEnabled=true` in `eval-runner-config`) and a manifest prebuild declares `resources: [{type: docker}]` or `resources: [{type: kind-cluster}]`, the controller automatically configures persistent cross-run BuildKit layer caching backed by `EVAL_IMAGE_REGISTRY`:

- **DinD containerd image store**: The controller reconciles the `eval-runner-kind-bootstrap` ConfigMap in the sandbox namespace and mounts `daemon.json` (`{"features":{"containerd-snapshotter":true}}`) read-only at `/etc/docker/daemon.json` on the prebuild `dind` sidecar so the default `docker` buildx driver supports full multi-stage `--cache-to type=registry,mode=max` exports natively over the Service Portal CA.
- **Per-repository registry isolation**: When `registryServicePortalEnabled=true`, the controller lazily reconciles a dedicated PVC-backed `registry:2` instance and Kubernetes Service (`registry-<repo-slug>-<hash>.<servicePortalsNamespace>.svc`) for each repository that runs a prebuild or `docker`/`kind-cluster` eval/`evalSet`, waiting until the Deployment is ready before launching dependent sandboxes. Each sandbox's `EVAL_IMAGE_REGISTRY`, `EVAL_BUILDKIT_CACHE_REPO`, and Service Portal `EgressPolicy` allow access only to its own repository's registry Service (fork pull request Runs resolve to the target upstream repository's Service). Upstream base-image caching remains shared across repositories via `ocicache-service-portal` (routing `ghcr.io`, `registry-1.docker.io`, `registry.k8s.io`, `gcr.io`, `quay.io`, and—for non-`gcp-project` sandboxes—`*.pkg.dev` when `ociCacheServicePortalEnabled=true`; `gcp-project` sandboxes route `*.pkg.dev` directly with `gcp-access-token` injection).
- **Read-only vs read-write scoping**:
  - Baseline, branch, and manual Runs receive `EVAL_BUILDKIT_CACHE_MODE=read-write` (import and export `mode=max` cache manifests).
  - Pull request candidate Runs (`evalrunner.gke-labs.dev/pr` set without `evalrunner.gke-labs.dev/branch`) receive `EVAL_BUILDKIT_CACHE_MODE=read-only` (import baseline cache only, without exporting back to it).
- **Injected environment variables** (prebuild `docker` and `kind-cluster` sandboxes when `registryServicePortalEnabled=true`):

| Environment Variable | Description |
|---|---|
| `DOCKER_BUILDKIT` | Set to `"1"`. |
| `EVAL_BUILDKIT_CACHE_REPO` | Repository- and prebuild-scoped OCI cache repository without tag on the repository's dedicated registry Service (e.g., `registry-gke-labs-kube-agents-<hash>.eval-runner-service-portals.svc/buildkit-cache/gke-labs_kube-agents/kind-images`). |
| `EVAL_BUILDKIT_CACHE_MODE` | Effective access mode: `"read-write"` or `"read-only"`. |

- **Multi-image prebuild usage**: Prebuilds that build multiple images should use a distinct tag per image under `${EVAL_BUILDKIT_CACHE_REPO}:<image>` with `docker buildx build` (or `docker buildx bake`) so images do not overwrite each other's cache manifests:

```sh
#!/bin/sh
set -eu
for service in controller agent ui proxy; do
  cache_ref="${EVAL_BUILDKIT_CACHE_REPO}:${service}"
  set -- --cache-from "type=registry,ref=${cache_ref}"
  if [ "${EVAL_BUILDKIT_CACHE_MODE:-}" = "read-write" ]; then
    set -- "$@" --cache-to "type=registry,ref=${cache_ref},mode=max,ignore-error=true"
  fi
  docker buildx build "$@" \
    -f "Dockerfile.${service}" \
    -t "${EVAL_IMAGE_REGISTRY}/my-repo-${service}:${COMMIT_SHA}" \
    --push \
    .
done
```

### Sandbox Eval Results Contract (`/out/results.json`)

Evals declaring `resources: [{type: sandbox}]` execute their declared `command` inside their own sandbox container with the evaluated repository checked out at the Run's commit. Whenever `Run.spec.model` is set, the controller injects `EVAL_MODEL=<Run.spec.model>` into eval and warm `evalSet` sandboxes (both container environment and command execution environment across `setupCommand`, eval `command`, and `resetCommand`; prebuild sandboxes omit `EVAL_MODEL` because prebuilds are shared across models for a commit). Sandbox evals run as the user declared by the eval container image (root if the image does not specify a `USER`, matching standard container runtime behavior), without requiring any special user declaration in the manifest. Sandbox pods run under and are admitted by `pod-security.kubernetes.io/enforce: baseline` in the `eval-runner-sandbox` namespace, which serves as the trust boundary today. The command executes with the repository root as its working directory and reports sample outcomes by writing `/out/results.json` (currently public repository URLs are supported for checkout; private repository credentials are not injected). The command execution is bounded by the eval's `timeoutSeconds` (default 2 minutes, maximum 7200 seconds / 2 hours), capped by the Run's `ExecutionDeadline` (the shorter duration wins). Standard step bounds continue to apply to clone, checkout, reading results, and artifact storage. A timed-out eval command fails the eval with the standard step timeout message (`step task command failed: sandbox did not report completion`).

The controller reads `/out/results.json` via sandboxd `ReadFile` and classifies it via `artifacts.ClassifyArtifact`. Two formats are supported in `/out/results.json` (Inspect AI JSON `version > 0` and legacy `schemaVersion: 1`); JSON lacking both fails the eval with a parse error.

When `/out/results.json` is absent, the controller also checks Harbor-style verifier reward outputs in precedence order:
1. `/logs/verifier/reward.json`
2. `/logs/verifier/reward.txt`
3. `/out/reward.json`
4. `/out/reward.txt`

The sandbox container mounts `/logs/verifier` as a `SubPath` of the workspace volume alongside `/out`, so verifiers writing to `/logs/verifier/reward.json` or `/logs/verifier/reward.txt` require no wrapper shim. `reward.txt` must contain a single finite score in `[0, 1]`; `reward.json` must contain either a JSON object mapping metric names to numeric values (preferring `"reward"`, then a single-key object, then `"score"`, then the mean of unit-interval metrics) or a bare JSON number in `[0, 1]`. Harbor verifier outputs are normalized into canonical Inspect AI JSON (`version: 2`) at ingestion time and stored as `results.json` (with agent trajectory enrichment applied when `evals[].agent` is set). Existing `/out/results.json` behavior is unchanged and always takes precedence when present.

#### Preferred Format: Inspect AI JSON (`version: 2`)

Inspect AI JSON (`version: 2`) is the preferred interchange format for `/out/results.json`. Emitting Inspect AI JSON natively populates per-sample scores, `messages`/`tool_calls` trajectories, `model_usage` token counts and computed cost, `total_time` / timestamp latency percentiles, `eval.dataset.samples` (`possibleSamples`), and per-sample `error` summaries in both `Run.status.evals[]`, `summary.json`, and the web UI:

```json
{
  "version": 2,
  "status": "success",
  "eval": {
    "task": "bench/eval",
    "dataset": {"samples": 10},
    "scorers": [{"name": "accuracy"}]
  },
  "samples": [
    {
      "id": "sample-1",
      "epoch": 1,
      "input": "Fix the failing test.",
      "messages": [
        {"role": "user", "content": "Fix the failing test."},
        {"role": "assistant", "content": "Checking tests.", "tool_calls": [{"id": "call-1", "function": "bash", "arguments": {"cmd": "go test ./..."}}]},
        {"role": "tool", "tool_call_id": "call-1", "function": "bash", "content": "ok"}
      ],
      "scores": {"accuracy": {"value": "C", "explanation": "All tests pass"}},
      "model_usage": {"google/gemini-2.5-flash": {"input_tokens": 1200, "output_tokens": 300}},
      "total_time": 4.2
    }
  ]
}
```

When a controller-hosted `Session` (`evals[].agent`) completes and its grading command writes `/out/results.json` (in either Inspect AI JSON `version: 2` or legacy `schemaVersion: 1`), the controller persists an Inspect AI JSON (`version: 2`) artifact enriched with the `Session` transcript (`messages` with `tool_calls`/`tool` outputs), token usage (`stats.model_usage` and `sample.model_usage`), latency (`total_time`), and verifier score/explanation without overwriting fields already populated by the verifier. Controller-recorded `Session` token usage and cost take precedence in `Run.status.evals[]` and `summary.json`.

#### Minimal Fallback: `schemaVersion: 1`

For simple harnesses that only report pass/fail outcomes, the minimal `schemaVersion: 1` format remains supported for backwards compatibility (and `pkg/ui/` continues reading already-stored `schemaVersion: 1` artifacts):

```json
{"schemaVersion": 1, "samples": [{"id": "sample-1", "passed": true, "score": 1.0, "message": ""}]}
```

| Field | Type | Description |
|---|---|---|
| `schemaVersion` | `integer` | Required. Schema version indicator (`1`). |
| `samples` | `[]object` | Required. List of sample evaluation results. |
| `samples[].id` | `string` | Required. Unique identifier of the evaluated sample. |
| `samples[].passed` | `boolean` | Required. Whether the sample evaluation passed. |
| `samples[].score` | `number` | Optional. Normalized score in `[0, 1]`. Defaults to `1.0` if `passed` is true, or `0.0` if false. |
| `samples[].message` | `string` | Optional. Diagnostic message or failure details. |

In both formats, the controller computes eval aggregates (samples planned and completed, passes, failures, success rate, confidence intervals) and persists both `results.json` and a standard `summary.json` to the artifact store.

## Stored Artifact Formats

Artifact sinks store evaluation logs and metadata according to the [functionality concept](concept/functionality.md §6). Each eval run writes its evaluation log (an Inspect JSON log) and a companion `summary.json` metadata document under `runs/<commit>/<eval>/summary.json` (or `runs/<namespace>/<runName>/<eval>/summary.json` when commit is empty).

### Eval Summary (`summary.json`)

`summary.json` provides a self-describing record of per-eval statistics, provenance, and sample outcomes that can be recovered without access to the Kubernetes API or re-parsing the full Inspect log.

| Field | Type | Description |
|---|---|---|
| `schemaVersion` | `integer` | Schema version indicator (`1` for current self-describing summaries; legacy unversioned summaries omit this field). |
| `evalId` | `string` | Unique eval identifier matching the manifest and Run status. |
| `model` | `string` | Model identifier evaluated (from `Run.spec.model`). |
| `commit` | `string` | Git commit SHA evaluated (from `Run.spec.repo.commit`). |
| `runName` | `string` | Name of the Kubernetes `Run` resource (omitted if empty). |
| `runNamespace` | `string` | Namespace of the Kubernetes `Run` resource (omitted if empty). |
| `controllerVersion` | `string` | Version or build identifier of the eval-runner controller (omitted if empty). |
| `scorer` | `string` | Primary scorer used to score samples, e.g. `accuracy`, `choice`, `includes` (omitted if empty). |
| `sampleCount` | `integer` | Total number of scored samples evaluated for this eval (matching `Run.status.evals[].samples`, denominator N for statistical estimates). Note that `sampleCount` counts scored samples only; `samples[]` may contain unscored samples as well. |
| `samples` | `[]object` | Per-sample outcome summaries, capped at 10,000 entries (omitted if empty). |
| `samples[].id` | `string` | Unique sample identifier formatted per eval-runner conventions (e.g. `"1"`, `"sample-1"`). |
| `samples[].epoch` | `integer` | Evaluation epoch index (omitted if 0). |
| `samples[].score` | `number` | Numeric sample score in [0, 1] (null/omitted if unscored). |
| `samples[].status` | `string` | Sample outcome: `"pass"` (score >= 1.0), `"fail"` (score < 1.0), or `"unknown"`. |
| `samples[].latencySeconds` | `number` | Sample execution duration in seconds (omitted if unknown). |
| `samples[].tokens` | `object` | Sample token usage (omitted if unknown). |
| `samples[].tokens.input` | `integer` | Number of input/prompt tokens consumed by this sample. |
| `samples[].tokens.output` | `integer` | Number of completion/output tokens generated by this sample. |
| `samplesTruncated` | `boolean` | True if the eval evaluated more than 10,000 samples and `samples` was truncated to 10,000 entries (omitted if false). |
| `successes` | `integer` | Total number of passing samples (score >= 1.0). |
| `meanScore` | `number` | Arithmetic mean score across scored samples (null if no scored samples). |
| `successRate` | `number` | Point estimate of eval success rate in [0, 1] (point proportion or mean score; omitted if uncomputed). |
| `successRateCI` | `object` | 95% confidence interval for success rate (omitted if uncomputed). |
| `successRateCI.lower` | `number` | Lower confidence bound in [0, 1]. |
| `successRateCI.upper` | `number` | Upper confidence bound in [0, 1]. |
| `successRateCI.confidence` | `number` | Confidence level (0.95). |
| `successRateCI.method` | `string` | Statistical method used: `"wilson"` for binary scores, `"t"` for continuous scores. |
| `successRateSD` | `number` | Sample standard deviation for continuous scorers (omitted for binary scorers). |
| `startedAt` | `string` | RFC 3339 timestamp when eval execution started (omitted if empty). |
| `finishedAt` | `string` | RFC 3339 timestamp when eval execution finished (omitted if empty). |
| `sampleRange` | `object` | 1-based inclusive sample range executed if configured on the Run (omitted if whole dataset). |
| `sampleRange.start` | `integer` | First sample index in range. |
| `sampleRange.end` | `integer` | Last sample index in range. |
| `tokens` | `object` | Aggregated eval token usage breakdown (omitted if empty). |
| `tokens.input` | `integer` | Total input tokens consumed by the eval. |
| `tokens.output` | `integer` | Total output tokens generated by the eval. |
| `tokens.total` | `integer` | Total tokens (strictly equal to input + output). |
| `tokens.reasoning` | `integer` | Reasoning/thinking tokens included in output. |
| `tokens.cacheRead` | `integer` | Prompt tokens read from cache. |
| `tokens.cacheWrite` | `integer` | Prompt tokens written to cache. |
| `latency` | `object` | Aggregated sample latency percentiles (omitted if empty). |
| `latency.p50` | `number` | 50th percentile (median) sample execution duration in seconds. |
| `latency.p95` | `number` | 95th percentile sample execution duration in seconds. |
| `costUSD` | `number` | Estimated eval cost in USD from model prices (omitted if empty). |
| `costSource` | `string` | Provenance of model pricing used to compute costUSD (`"configmap"` or `"default"`; omitted if empty). |
| `possibleSamples` | `integer` | Total dataset size (possible samples) when known from the Inspect log (omitted if empty). |

## Resource and Output Limits

Because `.evals/list` and `inspect eval` execute within untrusted sandboxes, the controller enforces strict size boundaries on exec streams, manifests, and status updates. This protects the controller against memory exhaustion and prevents rejected status writes to the Kubernetes API server (etcd enforces a ~1.5 MiB object limit).

Limits on exec streams and sandbox file reads are owned exclusively by `pkg/sandboxclient`. The reconciler interprets typed limit errors (`discovery.LimitError`) without duplicate checks. Oversized gRPC responses (including gRPC `ResourceExhausted` errors when a command exceeds message bounds) map directly to typed stream limit errors.

| Limit | Constant / Flag | Default | Behavior when Exceeded |
|---|---|---|---|
| Discovery stdout | `--max-stdout-bytes` | `1048576` (1 MiB) | Enforced by sandbox client; remaining output discarded; Run marked `Failed` with `stdout limit exceeded`. |
| Discovery stderr | `--max-stderr-bytes` | `65536` (64 KiB) | Enforced by sandbox client; remaining output discarded; Run marked `Failed` with `stderr limit exceeded`. |
| Sandbox file read | `DefaultReadFileLimit` | `10485760` (10 MiB) | Enforced by sandbox client REST `ReadFile` (`io.LimitReader`); fails with typed `file limit exceeded`. |
| Manifest file size | `MaxManifestBytes` | `1048576` (1 MiB) | Controller-side check on manifest bytes read from `/out/manifest.json`; fails Run if exceeded. |
| gRPC message receive headroom | `DefaultGRPCHeadroom` | `4194304` (4 MiB) | Headroom added to stream limits to configure gRPC `MaxCallRecvMsgSize`; oversized messages trigger `ResourceExhausted` which maps to typed `stdout limit exceeded`. |
| Manifest evals | `MaxEvals` | `1000` | Validation fails, Run marked `Failed` with eval count error. |
| Failure message length | `MaxMessageBytes` | `4096` | Truncated safely with `\n... [truncated]`. |
| Stderr tail lines | `MaxStderrLines` | `10` | Only the most recent lines of stderr are retained. |
| Stderr tail bytes | `MaxStderrTailBytes` | `3072` | Stderr tail is capped before inclusion in failure message. |
| Discovery deadline | `--discovery-deadline` / ConfigMap `discoveryDeadline` | `10m` | Overall discovery deadline exceeded; Run marked `Failed` and sandbox deleted. |
| Execution deadline | `--execution-deadline` / ConfigMap `executionDeadline` | `30m` | Overall sample execution deadline exceeded; Run marked `Failed` and sandboxes deleted. |
| Max parallel evals | `--max-parallel-evals` / ConfigMap `maxParallelEvals` | `4` | Caps concurrent eval sandboxes executing at one time. |
| Max parallel kind sandboxes | `--max-parallel-kind-sandboxes` / ConfigMap `maxParallelKindSandboxes` | `""` (inherits `maxParallelEvals`) | Caps concurrent `kind-cluster` sandboxes across `evalSet` pools, standalone evals, and concurrent Runs in the sandbox namespace so heavy DinD pods do not saturate node ephemeral storage. Non-`kind-cluster` evals may still use remaining `maxParallelEvals` slots. |
| GCP project pool | `--gcp-project-pool` / ConfigMap `gcpProjectPool` | `""` (disabled) | Comma-separated list of pre-created GCP project IDs reconciled into `PooledResource` CRs (`type: gcp-project`) in the controller namespace for exclusive leasing to `gcp-project` evals and warm `evalSet` sandboxes. Manually created `PooledResource` CRs are also honored without requiring `gcpProjectPool`. |
| GKE cluster pool | `--gke-cluster-pool` / ConfigMap `gkeClusterPool` | `""` (disabled) | Comma-separated list of pre-created GKE clusters (`projects/<project>/locations/<location>/clusters/<cluster>[=https://<dns-endpoint>]`) reconciled into `PooledResource` CRs (`type: gke-cluster`) in the controller namespace for exclusive leasing to `gke-cluster` evals and warm `evalSet` sandboxes. Manually created `PooledResource` CRs are also honored. When `endpoint` (or the `=https://...` suffix) is omitted, the controller resolves the cluster's GKE DNS control plane endpoint (`*.gke.goog`) via the GKE Container API. |
| Poll progress interval | `--poll-progress-interval` / ConfigMap `pollProgressInterval` | `10s` | Interval between eval progress polling attempts and per-eval write floor (minimum `1s`). |
| Model credentials | (none / removed) | (none) | Eval sandboxes and pods never receive or hold real model credentials. Real model credentials belong exclusively to the controller and service portals. Sample-runner pods receive plain literal placeholder credentials (e.g. `GEMINI_API_KEY=placeholder-model-credential`), swapped on egress when a service portal is connected. Legacy ConfigMap key `modelSecret` is deprecated and ignored (it does not prevent startup even under `--strict-config`); the `--model-secret` CLI flag has been removed. |
| Model pricing | ConfigMap `modelPrices` | Built-in defaults | JSON map model -> `{inputPer1M, outputPer1M}` in USD for computing eval and comparison evaluation costs. Built-in defaults ship for `google/gemini-3.5-flash-lite`, `google/gemini-2.5-flash`, `google/gemini-2.5-pro`, and `mockllm/model` (0). ConfigMap entries override or extend defaults (merge, not replace); sentinel `"none"` disables defaults entirely. An existing `modelPrices: "{}"` (the previously documented default) now yields the built-in defaults rather than omitting cost; pass `"none"` to disable model pricing entirely. Supports exact string match on `Run.spec.model` or `"prefix:<model-prefix>"` for family-wide pricing. ConfigMap entries (exact first, then longest `prefix:`) take precedence over built-in defaults; within a source, exact beats prefix. Unknown JSON fields and negative prices rejected. |
| Default batch size | `--default-batch-size` / ConfigMap `defaultBatchSize` | `8` | Default batch size for paired adaptive sampling in webhook-created Comparisons and seed Run sampleRange. |
| Default max samples | `--default-max-samples-per-eval` / ConfigMap `defaultMaxSamplesPerEval` | `64` | Maximum total samples per eval across batches in webhook-created Comparisons; bounds `/eval more <n>`. |
| Command users | `--command-users` / ConfigMap `commandUsers` | `""` | Comma-separated list of GitHub logins allowed to execute `/eval more <n>` PR comment commands without checking GitHub permissions. |
| Strict configuration | `--strict-config` | `false` | When true, fails controller startup immediately if `eval-runner-config` contains unrecognised keys. |
| Sample runner image | `--sample-runner-image` | `""` (derived from controller pod image) | Container image used for sample eval sandboxes (derived from controller pod image when unset). |
| Artifact bucket | `--artifact-bucket` / ConfigMap `artifactBucket` | `""` (in-memory sink) | GCS bucket URI (`gs://<bucket>`) or name where manifests, Inspect logs, and `summary.json` are stored. |
| GCP Workload Identity provider | ConfigMap `gcpWorkloadIdentityProvider` | `""` (ADC) | Full GCP Workload Identity Federation provider resource name (`//iam.googleapis.com/projects/<number>/locations/global/workloadIdentityPools/<pool>/providers/<provider>`) for non-GKE clusters. |
| Artifact directory | `--artifact-dir` | `""` (in-memory sink) | Local filesystem directory for storing manifests, evaluation logs, and comparison artifacts when GCS is not configured. |
| Artifact cache directory | `--artifact-cache-directory` | `"/tmp/eval-runner-artifacts"` | Directory for local artifact files. Files placed here are never removed yet. |
| Artifact upload size | `--artifact-max-upload-bytes` / ConfigMap `artifactMaxUploadBytes` | `10485760` (10 MiB) | Maximum size of an uploaded artifact (default 10 MiB, equal to sandbox ReadFile limit); files exceeding the limit are refused and not written to storage. |
| Artifact load size | `DefaultMaxLoadBytes` | `10485760` (10 MiB) | Maximum size of an artifact loaded from the sink. |
| Eval path patterns | `MaxEvalPaths` | `100` | Maximum number of path glob patterns allowed per eval in a discovered manifest. |
| Eval path pattern length | `MaxPathLength` | `1024` | Maximum character length of a single path glob pattern. |
| Eval cohort length | `MaxCohortLength` | `64` | Maximum character length of a cohort identifier; must be label-safe. |
| Changed files cap | `MaxPullRequestFiles` | `300` | Maximum changed files retrieved from GitHub; exceeding cap treats all evals declaring paths as matched. |
| Affinity mode | `--affinity-mode` / ConfigMap `affinityMode` | `"order"` | Changed-file eval affinity scheduling mode: `"order"` (matched/always evals scheduled first, unmatched second) or `"prune"` (unmatched evals dropped from batches and reported as skipped). |
| Comparison TTL | `--comparison-ttl` / ConfigMap `comparisonTTL` | `0` (keep indefinitely) | Duration after which `Completed` Comparisons are deleted by the controller as a safety net; defaults to `0` (keep indefinitely). Governs retention of Comparisons on PR close. Owned batch Runs are deleted via Kubernetes owner references. Baseline Runs are preserved. |
| Tracked repositories | ConfigMap `repositories` | `""` | YAML list of `{name, branches, cloneURL, pullRequests, models, compareModels}` repository entries tracked by the forge syncer, consumer, head top-up loop, and webhook. Optional `pullRequests` defaults to `true`; setting `pullRequests: false` disables automatic PR Runs/Comparisons and skips PR polling/syncing while keeping tracked branch baselines and head top-ups active. Optional `models` lists models to track per repository (defaulting to global `defaultModel` when omitted, with the first model acting as the primary baseline model); optional `compareModels` defaults to `false` and, when `true` with multiple models, creates same-commit model-to-model Comparisons of each secondary model against the primary baseline model. |
| ls-remote interval | ConfigMap `lsRemoteInterval` | `60s` | Interval between `git ls-remote` reference advertisement checks per repository; randomized with ±20% jitter. |
| Full reconcile interval | ConfigMap `fullReconcileInterval` | `1h` | Cadence for full reconciliation of branches and change requests using HTTP conditional headers. |
| Rate limit floor percent | ConfigMap `rateLimitFloorPercent` | `10` | Minimum percentage of GitHub rate limit quota remaining before REST API calls are suppressed until reset. |

---

# Comparison (`evalrunner.gke-labs.dev/v1alpha1`)

The `Comparison` custom resource specifies and reports a paired statistical evaluation between two `Run` resources (baseline and candidate) evaluated on identical sample inputs. The controller loads per-sample Inspect logs from the artifact sink, matches samples by sample ID, computes paired differences and confidence intervals, assigns eval-level decision labels, and produces a run-level verdict with $P(\text{improvement})$.

## Example

```yaml
apiVersion: evalrunner.gke-labs.dev/v1alpha1
kind: Comparison
metadata:
  name: pr-418-eval
  namespace: eval-runner
spec:
  baseline:
    run: run-main-a81d0c4
  candidate:
    run: run-pr-418-3f9c2e1
  equivalenceMargin: 0.05
  evals:
  - triage/runbook_lookup
  - triage/escalation_policy
```

## Spec (`spec`)

| Field | Type | Description |
|---|---|---|
| `baseline` | `ComparisonRunRef` | **Required.** Reference to the baseline `Run` resource in the same namespace (`spec.baseline.run`). |
| `candidate` | `ComparisonRunRef` | **Required.** Reference to the candidate (e.g. PR) `Run` resource in the same namespace (`spec.candidate.run`). |
| `equivalenceMargin` | `*float64` | Statistical equivalence margin $\delta$ (default: `0.05` for $\pm 0.05$). |
| `sampling` | `*ComparisonSamplingSpec` | Optional. Configures adaptive paired batch sampling driven by the stopping rule. When omitted, only the single pair of referenced runs is compared. |
| `sampling.batchSize` | `int` | Number of samples to evaluate in each subsequent batch (default: `8`). |
| `sampling.maxSamplesPerEval` | `int` | Maximum total number of samples evaluated per eval across all batches (default: `64`). Clamps the stopping rule's sample range window; once reached without resolving, undecided evals are marked `inconclusive`. Note that explicit `extraSamples` requests are not bounded by this cap. |
| `budgetUSD` | `*float64` | Optional maximum total evaluation cost in USD for this Comparison across all evals and batches (minimum 0; 0 = unset / unlimited). Webhook default via ConfigMap key `defaultBudgetUSD`. When spent reaches budget, undecided evals stop sampling with decision `inconclusive` and the budget reason. Prior to spawning each batch, window shrinks to fit remaining budget (min 1) or stops early. Explicit `extraSamples` requests are exempt from this limit. |
| `extraSamples` | `int` | Optional. Additional samples requested beyond the stopping rule per undecided eval (or all evals if decided) (default: `0`). Evaluates beyond `sampling.maxSamplesPerEval` (explicit user requests are not bounded by the sample cap); bumping triggers more. In PR workflows, review comments of the form `/eval more <n>` increment this value. |
| `evals` | `[]string` | Optional allow-list of eval IDs to evaluate. When omitted, all evals present in both runs are compared. |

## Status (`status`)

| Field | Type | Description |
|---|---|---|
| `phase` | `ComparisonPhase` | High-level comparison lifecycle phase: `Running`, `Completed`. |
| `completionTime` | `*metav1.Time` | Timestamp when the comparison reached the `Completed` phase; cleared if a subsequent `extraSamples` bump moves the comparison back to `Running`. Used to measure `comparisonTTL` retention. |
| `verdict` | `ComparisonVerdict` | Aggregate run-level verdict: `IMPROVED`, `REGRESSED`, `UNCHANGED`, `INCONCLUSIVE`, `RUNNING`. |
| `pImprovement` | `*float64` | Posterior probability that the candidate is a net improvement across evaluated evals (range `[0, 1]`). |
| `batches` | `[]ComparisonBatchStatus` | Records execution state of each paired batch of Runs (`index`, `sampleRange`, `candidateRun`, `baselineRun`, `phase`). |
| `extraSamplesApplied` | `int` | Count of extra samples scheduled into extension batches (consumed request count). |
| `evals` | `[]ComparisonEvalStatus` | Per-eval paired comparison statistics and labels. |
| `evals[].id` | `string` | Unique eval identifier (e.g. `triage/runbook_lookup`). |
| `evals[].baseRate` | `*float64` | Mean score or success rate on baseline samples. |
| `evals[].candidateRate` | `*float64` | Mean score or success rate on candidate samples. |
| `evals[].delta` | `*float64` | Mean paired difference ($\text{candidate} - \text{baseline}$). |
| `evals[].deltaCI` | `*DeltaConfidenceInterval` | 95% confidence interval on the delta (`lower`, `upper`). |
| `evals[].pImprovement` | `*float64` | Posterior probability that candidate is better than baseline for this eval (range `[0, 1]`). |
| `evals[].pairs` | `int` | Number of matched sample pairs evaluated. |
| `evals[].wins` | `int` | Number of pairs where candidate scored higher than baseline. |
| `evals[].losses` | `int` | Number of pairs where candidate scored lower than baseline. |
| `evals[].ties` | `int` | Number of pairs where candidate and baseline scored equally. |
| `evals[].dropped` | `ComparisonDropped` | Samples dropped without matches (`candidate`, `baseline`). |
| `evals[].label` | `ComparisonEvalLabel` | Decision outcome: `improved`, `regressed`, `unchanged`, `inconclusive`, `running`. |
| `evals[].samplesRun` | `int` | Total number of samples evaluated for this eval across all batches. |
| `evals[].decision` | `ComparisonEvalLabel` | Stopping rule decision: `improved`, `regressed`, `unchanged`, `inconclusive`, `continue`. |
| `evals[].suggestedNext` | `int` | Suggested number of additional samples to evaluate if undecided (0 when dataset is exhausted). |
| `evals[].tokens` | `*EvalTokens` | Token counts (`input`, `output`, `total`) consumed across evaluated eval runs when present in Inspect logs. |
| `evals[].latency` | `*EvalLatency` | Sample latency percentiles (`p50`, `p95` in seconds) aggregated across evaluated samples. |
| `evals[].costUSD` | `*float64` | Estimated eval cost in USD from model prices across candidate and baseline runs when known. |
| `evals[].costSource` | `string` | Provenance of model prices used to compute `costUSD` (`configmap` or `default`). |
| `evals[].possibleSamples` | `int` | Total dataset size (possible samples) for this eval when known from the Inspect log. |
| `evals[].affinity` | `string` | Changed-file eval affinity: `always` (no paths declared), `matched` (path globs matched changed files), or `unmatched` (globs declared but none matched). |
| `costUSD` | `*float64` | Total estimated evaluation cost in USD across all evals in this Comparison when prices are known. |
| `possibleSamples` | `int` | Total possible samples across evals when known from Inspect logs. |
| `summary` | `*ComparisonSummary` | Aggregate statistics across evals in the Comparison. |
| `summary.evals` | `string` | Compact string representing decided vs planned evals (e.g. `2/2`, where planned excludes pruned evals). |
| `summary.skipped` | `int` | Count of evals discovered in the manifest but not planned by either Run, or pruned by affinityMode=prune. |
| `summary.affinityMatched` | `int` | Count of evals with affinity `matched`. |
| `affinity` | `*ComparisonAffinityStatus` | Metadata of changed-file PR affinity resolution (`filesHash`, `filesCount`, `truncated`). |
| `budget` | `*ComparisonBudgetStatus` | Budget spend and enforcement status against `spec.budgetUSD` (`limitUSD`, `spentUSD`, `enforced`, `note`). |
| `summaryPath` | `string` | Storage path or URI where the complete paired table was stored (`comparisons/<name>.json`). |
| `message` | `string` | Human-readable explanation of the aggregate verdict or failure. In addition to the aggregate verdict summary, the controller emits policy notes: `missing batch run: <ids>` (or `runs`, batch Runs not found), `failed batch run: <ids>` (or `runs`, batch Runs that failed or whose eval logs did not match the artifact sink's commit prefix), `candidate task failed: <ids>` (caps UNCHANGED or IMPROVED verdicts to INCONCLUSIVE with $P(\text{improvement}) \le 0.50$), `failed in both runs: <ids>` (evals that failed in both runs), `tasks not executed: <ids>` (evals in scope executed by neither run), `tasks not executed by both runs: <ids>` (evals executed by only one run), `skipped (not planned): <ids>` (evals discovered in the manifest but not planned by either run), and `skipped (unmatched): <ids>` (evals whose declared paths did not match PR changed files when affinityMode=prune). |
| `conditions` | `[]metav1.Condition` | Standard Kubernetes condition list. Includes conditions `ExtraSamples` (reasons: `ArtifactPrefixMismatch`, `ArtifactNotFound`, `NoEligibleEvals`, `Scheduled`) and `ArtifactsReadable` (reasons: `PrefixMismatch`, `NotFound`). |
| `reporting` | `*ComparisonReportingStatus` | GitHub PR comment and Check Run reporting state (`commentID`, `checkRunIDs`, `checkRunID`, `lastPostedHash`, `message`). |

### EvalTokens (`status.evals[].tokens`)

`EvalTokens` records token usage breakdown for an eval. Across all resources (`Run.status.evals[].tokens`, `Comparison.status.evals[].tokens`), summary files (`summary.json`), and comparison artifacts (`comparisons/<name>.json`), eval-runner enforces the token accounting invariant:

$$\text{total} = \text{input} + \text{output}$$

Inspect log provider-specific totals are dropped so that `total` is strictly and deterministically reproducible from the exposed components. Reasoning tokens (`reasoning`) and prompt cache token counts (`cacheRead`, `cacheWrite`) are recorded as separate optional fields and are not folded into `total` because token billing differs per provider (e.g. Gemini and Anthropic bill reasoning as output tokens; cost mapping is configured via `modelPrices`).

| Field | Type | Description |
|---|---|---|
| `input` | `int` | Input/prompt tokens consumed by models for this eval. |
| `output` | `int` | Output/completion tokens consumed by models for this eval. |
| `total` | `int` | Total tokens consumed for this eval (`input + output`). |
| `reasoning` | `int` | Reasoning/thinking tokens consumed by models for this eval (reported separately). |
| `cacheRead` | `int` | Cached input tokens read by models for this eval. |
| `cacheWrite` | `int` | Tokens written to cache by models for this eval. |

### ComparisonAffinityStatus (`status.affinity`)

| Field | Type | Description |
|---|---|---|
| `filesHash` | `string` | SHA-256 checksum of the sorted changed files list (`sha256:<hex>`). |
| `filesCount` | `int` | Count of changed files retrieved from GitHub (capped at 300). |
| `truncated` | `bool` | True if changed files exceeded the cap (300 files), causing all evals with paths to be treated as matched. |
| `fallbackReason` | `string` | Reason why changed-file affinity fell back to order mode with all evals always (e.g. GitHub API error or permissions). |

### ComparisonBudgetStatus (`status.budget`)

| Field | Type | Description |
|---|---|---|
| `limitUSD` | `*float64` | Configured budget limit in USD from `spec.budgetUSD`. |
| `spentUSD` | `*float64` | Total spend in USD across all batches and evals so far. |
| `enforced` | `bool` | Whether the budget was enforced. Set to `false` if any evaluated model lacks a known price. |
| `note` | `string` | Explanation if budget could not be enforced (e.g. `"cost unknown for <model>; budget not enforced"`). |

### ComparisonSummary (`status.summary`)

| Field | Type | Description |
|---|---|---|
| `evals` | `string` | Compact string representing decided vs planned evals (e.g. `"2/2"`, where planned excludes pruned evals). |
| `skipped` | `int` | Count of evals discovered in the manifest but not planned by either Run, or pruned by affinityMode=prune. |
| `affinityMatched` | `int` | Count of evals with affinity `"matched"`. |

### ComparisonReportingStatus (`status.reporting`)

| Field | Type | Description |
|---|---|---|
| `commentID` | `int64` | GitHub PR comment ID updated in-place for this comparison. |
| `checkRunIDs` | `map[string]int64` | GitHub check run IDs keyed by commit SHA created and updated for this comparison. |
| `checkRunID` | `int64` | Legacy GitHub check run ID created and updated for this comparison (deprecated). |
| `lastPostedHash` | `string` | Idempotency SHA-256 hash across markdown comment body and check run state. |
| `message` | `string` | Informational status message (e.g. `"disabled"`, permanent error message). |
| `attempts` | `int` | Number of times the controller has attempted to report to GitHub for the current update. |
| `nextAttemptAt` | `metav1.Time` | Earliest time for the next reporting retry attempt. |

Check run titles display per-label counts: `<VERDICT>: N improved, M unchanged, K regressed, J inconclusive` built from `status.evals[].label` (omitting zero buckets). The check run conclusion for `INCONCLUSIVE` comparisons is governed by the `inconclusivePolicy` cluster ConfigMap key: `"neutral"` (default, non-blocking) or `"failure"` (blocks merging).

## Series Labels

Tools that compare a series of candidate Runs can label each Comparison with the kind of baseline it uses. The controller ignores these labels; the web UI reads them to group Comparisons on `/comparisons`.

| Label | Value | Meaning |
|---|---|---|
| `evalrunner.gke-labs.dev/vs-baseline` | `"true"` | The baseline Run is the fixed reference Run for the series. |
| `evalrunner.gke-labs.dev/vs-previous` | `"true"` | The baseline Run is the Run that preceded the candidate in the series. |

A Comparison may carry both labels, for example when the previous Run is also the reference Run. The UI shows one row per `spec.candidate.run` with the newest Comparison of each kind; Comparisons with neither label are listed individually.

## Webhook Resource Naming

Comparisons, candidate Runs, and baseline Runs created automatically by `eval-runner-webhook` follow deterministic naming conventions based on the configured `webhookRepositories`:

- **Single repository**: `pr-<number>` for Comparisons, `pr-<number>-<headSHA7>` for candidate Runs, and `base-<sha7>` for baseline Runs.
- **Multiple repositories or wildcard (`*`)**: `pr-<repoHash>-<number>` for Comparisons, `pr-<repoHash>-<number>-<headSHA7>` for candidate Runs, and `base-<repoHash>-<sha7>` for baseline Runs, where `<repoHash>` is a 7-character hexadecimal SHA-256 hash of the normalized repository name (`owner/repo`). This guarantees RFC 1123 DNS subdomain compliance and prevents collisions when multiple allow-listed repositories share the same pull request number or commit SHA.
- **Branch and Commit-Time Tracking**: Baseline Runs created on pushes to the default branch carry the label `evalrunner.gke-labs.dev/branch=<defaultBranch>` and the annotation `evalrunner.gke-labs.dev/commit-time=<RFC3339>`. The web UI uses these to power the main-branch series page (`/series/{repohash}/{branch}`), ordering commits chronologically by commit-time (falling back to `creationTimestamp` with a visible note if absent). Pre-existing Runs lacking the branch label are excluded.
- **Label-based resolution**: Webhook lookups (synchronization, `/eval more` comment commands, and PR closure cleanup) resolve objects by labels (`evalrunner.gke-labs.dev/pr` and `evalrunner.gke-labs.dev/repo`), preserving compatibility with existing single-repo or pre-upgrade objects. Baseline reuse keys on repository URL, commit, model, evals, and window via labels, never on name alone.

## Retention and Cleanup

Eval-runner provides two complementary mechanisms to manage the lifecycle of Comparisons and Runs:

### 1. Webhook PR Close Handling
When a pull request closes (merged or closed without merge), GitHub sends a `pull_request` event with `action: closed`. The forge consumer / webhook handler retains the pull request's Comparisons and referenced candidate/baseline Runs to preserve evaluation history:
- **Comparisons**: Retained and labeled `evalrunner.gke-labs.dev/pr-state: merged` (when merged) or `evalrunner.gke-labs.dev/pr-state: closed` (when closed without merge).
- **Candidate and Baseline Runs**: Any Run referenced by a retained Comparison as candidate or baseline is preserved.
- **Orphaned Seed Runs**: Orphaned PR-labelled seed Runs (not referenced by any retained Comparison or carrying an owner reference to a surviving Comparison) may still be deleted on close.
- **Baseline Runs**: Never touched. Baseline Runs are keyed to default branch commits (`base-<sha7>` or `base-<repoHash>-<sha7>`), are not tagged with PR labels, and are reused across pull requests to eliminate redundant evaluation work.
- **Reopen**: If a closed PR is reopened, existing Comparisons have their `evalrunner.gke-labs.dev/pr-state` label updated back to `open`.
- **Artifacts**: Artifacts in the artifact sink (GCS or local directory) are not purged by PR closure or TTL; artifact retention is governed independently by storage lifecycle policies.

### 2. Comparison TTL (`comparisonTTL`)
Comparison retention is governed by the existing `comparisonTTL` setting (in the ConfigMap or via `--comparison-ttl` CLI flag, duration, default `0` = keep indefinitely). When configured (> 0):
- The controller automatically deletes `Completed` Comparisons whose age exceeds the TTL. Age is measured from completion (`status.completionTime`), falling back to creation (`metadata.creationTimestamp`) only for objects that predate the field.
- Owned batch Runs are garbage-collected via owner references.
- Baseline Runs are preserved.
- Active Comparisons (`Running` phase, or `Completed` comparisons with pending `extraSamples` requested) are not deleted until complete.
- Artifacts in the artifact sink (GCS or local directory) are not purged.

## Printer Columns

`kubectl get comparisons` displays:

```text
NAME          VERDICT     P(IMP)   EVALS   BASELINE             CANDIDATE             COMPLETED   AGE
pr-418-eval   IMPROVED    0.98     2/2     run-main-a81d0c4     run-pr-418-3f9c2e1    1m          2m
```

---

# API Reference: Session (v1alpha1)

**Group**: `evalrunner.gke-labs.dev`  
**Version**: `v1alpha1`  
**Kind**: `Session`  
**Short Name**: `sess`  
**Scope**: Namespaced (sessions reside in the `eval-runner` namespace)

## Overview

A `Session` declaratively represents a controller-hosted agent loop bound to a target `Sandbox`. For manifest evals declaring an `agent` block, `RunReconciler` runs any optional `prepareCommand`, reads `instructionPath`, and creates an owned `Session` resource instead of driving the LLM/tool loop inline. `SessionReconciler` advances the `Session` state machine by creating immutable `SessionMessage` objects in sequence, updating cumulative token and latency usage in `Session.status`, and recording a terminal phase and outcome; `SessionMessageReconciler` executes each `SessionMessage` (`user`, `assistant`, and `tool`) and writes outputs to `SessionMessage.status`. `RunReconciler` watches owned `Session` objects, reconstructs the agent record (`agent.json`) and enriched `/out/results.json` upon completion, and executes the eval's verify command.

## Example

```yaml
apiVersion: evalrunner.gke-labs.dev/v1alpha1
kind: Session
metadata:
  name: session-tb-run-hello-a0-1a2b3c4d
  namespace: eval-runner
  labels:
    evalrunner.gke-labs.dev/run-name: tb-run
  annotations:
    evalrunner.gke-labs.dev/eval-id: terminal-bench/hello-world
spec:
  runName: tb-run
  evalID: terminal-bench/hello-world
  evalAttempt: 0
  model: google/gemini-2.5-flash
  instruction: "Create /app/hello.txt containing 'Hello, world!'."
  sandbox:
    name: eval-tb-run-terminal-bench-hello-world-a1b2c3d4
    namespace: eval-runner-sandbox
    authSecretName: eval-auth-tb-run-terminal-bench-hello-world-e5f6a7b8
  workingDir: repo
  maxSteps: 50
  deadline: "2026-12-02T12:15:00Z"
status:
  phase: Succeeded
  outcome: Completed
  turns: 2
  messageCount: 4
  tokens:
    input: 250
    output: 50
    total: 300
  modelDurationMilliseconds: 1420
  toolDurationMilliseconds: 85
  durationMilliseconds: 1510
  startedAt: "2026-12-02T12:00:00Z"
  finishedAt: "2026-12-02T12:00:02Z"
  observedAt: "2026-12-02T12:00:02Z"
```

## Specification (`spec`)

| Field | Type | Description |
|---|---|---|
| `runName` | `string` | Optional name of the owning `Run` resource in the same namespace. |
| `evalID` | `string` | Optional manifest eval identifier within the owning `Run`. |
| `evalAttempt` | `int` | Optional zero-based eval restart attempt index ($\ge 0$). |
| `model` | `string` | LLM model identifier used for this session (e.g., `google/gemini-2.5-flash`, `mockllm/model`). **Required.** |
| `systemPrompt` | `string` | Optional system instruction passed to the model on every turn. |
| `instruction` | `string` | Initial user prompt assigned to the agent session. **Required.** |
| `sandbox` | `SessionSandboxReference` | Target `Sandbox` reference backing tool command execution. **Required.** |
| `sandbox.name` | `string` | Name of the target `Sandbox` resource. **Required.** |
| `sandbox.namespace` | `string` | Namespace containing the target `Sandbox` (defaults to the controller's sandbox namespace). |
| `sandbox.authSecretName` | `string` | Optional `Secret` name in the `Session`'s namespace holding the sandboxd bearer token. |
| `workingDir` | `string` | Optional working directory inside the sandbox for agent tool commands. |
| `env` | `map[string]string` | Optional environment variables passed to agent tool commands in the sandbox. |
| `maxSteps` | `int` | Optional maximum number of assistant model turns (`0` uses `agent.DefaultMaxSteps`). |
| `maxOutputBytes` | `int` | Optional byte limit per tool command output before truncation (`0` uses `agent.DefaultMaxOutputBytes`). |
| `commandTimeoutSeconds` | `int` | Optional per-command timeout in seconds (`0` uses `agent.DefaultCommandTimeout`). |
| `deadline` | `*metav1.Time` | Optional absolute deadline by which the session must stop. |

## Status (`status`)

| Field | Type | Description |
|---|---|---|
| `phase` | `SessionPhase` | Lifecycle phase: `Pending`, `Running`, `Succeeded`, `Failed`, or `Canceled`. |
| `outcome` | `SessionOutcome` | Terminal classification: `Completed`, `MaxSteps`, `DeadlineExceeded`, `ModelError`, `Canceled`, or `Failed`. |
| `message` | `string` | Human-readable details about the current phase, error, or terminal outcome. |
| `conditions` | `[]metav1.Condition` | Standard Kubernetes status conditions tracking session state transitions. |
| `turns` | `int` | Number of assistant model turns completed so far. |
| `messageCount` | `int` | Total number of `SessionMessage` objects recorded for this session. |
| `tokens` | `*EvalTokens` | Cumulative token usage (`input`, `output`, `total`) across all assistant turns. |
| `modelDurationMilliseconds` | `int64` | Cumulative wall-clock time spent waiting on model generation calls (ms). |
| `toolDurationMilliseconds` | `int64` | Cumulative wall-clock time spent executing sandbox tool commands (ms). |
| `durationMilliseconds` | `int64` | Total elapsed wall-clock duration of the session (ms). |
| `startedAt` | `*metav1.Time` | Timestamp when the session began executing. |
| `finishedAt` | `*metav1.Time` | Timestamp when the session reached a terminal phase. |
| `observedAt` | `*metav1.Time` | Timestamp when the session controller last updated status. |

## Labels and Ownership

- `Session` objects created by `RunReconciler` carry a controller `OwnerReference` pointing to the owning `Run`, so deleting a `Run` automatically garbage-collects its `Session`s and (transitively) all `SessionMessage`s.
- Standard label: `evalrunner.gke-labs.dev/run-name: <runName>` (when `spec.runName` is set).
- Standard annotation: `evalrunner.gke-labs.dev/eval-id: <evalID>` (when created for a manifest eval).

## Printer Columns

`kubectl get sessions` (`kubectl get sess`) displays:

```text
NAME                               RUN      EVAL                         PHASE       OUTCOME     TURNS   AGE
session-tb-run-hello-a0-1a2b3c4d   tb-run   terminal-bench/hello-world   Succeeded   Completed   2       35s
```

---

# API Reference: SessionMessage (v1alpha1)

**Group**: `evalrunner.gke-labs.dev`  
**Version**: `v1alpha1`  
**Kind**: `SessionMessage`  
**Short Name**: `smsg`  
**Scope**: Namespaced (resides in the same namespace as its parent `Session`)

## Overview

A `SessionMessage` represents one conversation entry belonging to a `Session`: the initial `user` instruction (`sequence: 0, turn: 0`), each model-generated `assistant` turn (optional `status.text` and/or shell `status.toolCalls`), and each `tool` response batch (`status.toolResults` returned by the sandbox). `SessionMessage.spec` holds only immutable inputs written at creation time, while `SessionMessageReconciler` drives each message through `Pending`, `Running`, and `Completed` (or `Failed`) and atomically persists controller-produced outputs in `SessionMessage.status`. Persisting every turn and any active async tool execution (`status.activeToolExecution`) enables live inspection via `kubectl get sessionmessages -l evalrunner.gke-labs.dev/session=<session>` and idempotent resume after controller restarts without duplicating completed turns or tool commands.

## Example

```yaml
apiVersion: evalrunner.gke-labs.dev/v1alpha1
kind: SessionMessage
metadata:
  name: session-tb-run-hello-a0-1a2b3c4d-0001
  namespace: eval-runner
  labels:
    evalrunner.gke-labs.dev/session: session-tb-run-hello-a0-1a2b3c4d
    evalrunner.gke-labs.dev/run-name: tb-run
spec:
  sessionName: session-tb-run-hello-a0-1a2b3c4d
  runName: tb-run
  sequence: 1
  turn: 1
  role: assistant
status:
  phase: Completed
  toolCalls:
    - id: call-1
      command: "printf 'Hello, world!\n' > /app/hello.txt"
  modelDurationMilliseconds: 710
  tokens:
    input: 100
    output: 20
    total: 120
  startedAt: "2026-12-02T12:00:00Z"
  finishedAt: "2026-12-02T12:00:01Z"
```

## Specification (`spec`)

| Field | Type | Description |
|---|---|---|
| `sessionName` | `string` | Name of the parent `Session` resource in the same namespace. **Required.** |
| `runName` | `string` | Optional name of the `Run` owning the parent `Session`. |
| `sequence` | `int` | Zero-based monotonically increasing index of this message within the `Session` ($\ge 0$). **Required.** |
| `turn` | `int` | One-based agent turn number (`0` for the initial user instruction). |
| `role` | `SessionMessageRole` | Sender role: `user`, `assistant`, or `tool`. **Required.** |
| `text` | `string` | Natural-language prompt content for a `user` message. |

## Status (`status`)

| Field | Type | Description |
|---|---|---|
| `phase` | `SessionMessagePhase` | Processing phase: `Pending`, `Running`, `Completed`, or `Failed`. |
| `message` | `string` | Optional human-readable status or error detail. |
| `text` | `string` | Natural-language content generated by the model for an `assistant` message. |
| `toolCalls` | `[]SessionToolCall` | Ordered shell commands requested by an `assistant` message (`id`, `command`, optional provider `opaque` metadata). |
| `toolResults` | `[]SessionToolResult` | Ordered command outputs produced for a `tool` message (`id`, `command`, `output`, `exitCode`, `durationMilliseconds`). |
| `modelDurationMilliseconds` | `int64` | Wall-clock latency of the model generation call that produced an `assistant` message (ms). |
| `tokens` | `*EvalTokens` | Token usage (`input`, `output`, `total`) for the model call that produced an `assistant` message. |
| `activeToolExecution` | `*SessionToolExecution` | Tracks the currently running async sandbox command (`callIndex`, `executionID`, `startedAt`) for a `tool` message; cleared once all tool calls finish. |
| `startedAt` | `*metav1.Time` | Timestamp when processing of this message started. |
| `finishedAt` | `*metav1.Time` | Timestamp when processing of this message finished. |

## Labels and Ownership

- Each `SessionMessage` carries a controller `OwnerReference` pointing to its parent `Session`.
- Standard labels: `evalrunner.gke-labs.dev/session: <sessionName>` and (when associated with a Run) `evalrunner.gke-labs.dev/run-name: <runName>`.

## Printer Columns

`kubectl get sessionmessages` (`kubectl get smsg`) displays:

```text
NAME                                    SESSION                            SEQ   TURN   ROLE        PHASE       AGE
session-tb-run-hello-a0-1a2b3c4d-0000   session-tb-run-hello-a0-1a2b3c4d   0     0      user        Completed   35s
session-tb-run-hello-a0-1a2b3c4d-0001   session-tb-run-hello-a0-1a2b3c4d   1     1      assistant   Completed   34s
session-tb-run-hello-a0-1a2b3c4d-0002   session-tb-run-hello-a0-1a2b3c4d   2     1      tool        Completed   34s
session-tb-run-hello-a0-1a2b3c4d-0003   session-tb-run-hello-a0-1a2b3c4d   3     2      assistant   Completed   33s
```

# API Reference: PooledResource (v1alpha1)

- **Group**: `evalrunner.gke-labs.dev`
- **Version**: `v1alpha1`
- **Kind**: `PooledResource`
- **Scope**: Namespaced (controller namespace, e.g. `eval-runner`)
- **Plural / Singular**: `pooledresources` / `pooledresource`

## Overview

A `PooledResource` represents a single pre-created external resource (`gcp-project` or `gke-cluster`) available for exclusive leasing to `Run` evals and warm `evalSet` sandboxes. Lease ownership is stored in Kubernetes `status` and updated via optimistic concurrency (`resourceVersion`), eliminating in-memory lease tracking and `RunList` scanning.

Operators can either create `PooledResource` objects directly or configure `gcpProjectPool` / `gkeClusterPool` in `eval-runner-config`; the controller reconciles ConfigMap entries into `PooledResource` objects labeled `evalrunner.gke-labs.dev/managed-by: eval-runner-config` while leaving manually created `PooledResource` objects untouched.

## Example

```yaml
apiVersion: evalrunner.gke-labs.dev/v1alpha1
kind: PooledResource
metadata:
  name: gke-cluster-eval-fleet-us-central1-seeded-1
  namespace: eval-runner
spec:
  type: gke-cluster
  resourceName: projects/eval-fleet/locations/us-central1/clusters/seeded-1
  endpoint: https://gke-seeded-1.us-central1.gke.goog
```

## Specification (`spec`)

| Field | Type | Description |
|---|---|---|
| `type` | `string` | Required. Resource type: `gcp-project` or `gke-cluster`. |
| `resourceName` | `string` | Required. Canonical identifier: GCP project ID for `gcp-project`, or `projects/<project>/locations/<location>/clusters/<cluster>` for `gke-cluster`. |
| `endpoint` | `string` | Optional resource endpoint metadata (e.g. GKE DNS control plane URL for `gke-cluster`). |

## Status (`status`)

| Field | Type | Description |
|---|---|---|
| `state` | `PooledResourceState` | Lease state: `Available` (or empty) or `Leased`. |
| `runName` | `string` | Name of the `Run` currently holding the lease. |
| `evalID` | `string` | Standalone eval ID currently holding the lease, when leased by a standalone eval. |
| `evalSetName` | `string` | `evalSet` name currently holding the lease, when leased by a warm `evalSet` sandbox. |
| `sandboxName` | `string` | Sandbox resource name currently holding the lease. |
| `leasedAt` | `*metav1.Time` | Timestamp when the current lease was acquired. |

## Lease Lifecycle & Reclamation

- **Acquire**: Lists `PooledResource` objects in the controller namespace matching `spec.type`, selects an `Available` (or empty-state) object, and claims it via `Status().Update` (`resourceVersion` CAS; on `409 Conflict`, falls back to the next available object).
- **Release**: Transitions `status` back to `Available` (clearing owner fields) when a standalone eval completes/fails/restarts, a warm `evalSet` sandbox is deleted, or the owning `Run` terminates/is deleted.
- **Orphan Reclamation**: Periodically (and on demand when no `Available` resource is found), reclaims any `Leased` `PooledResource` whose owning `Run` is deleted, `Completed`, or `Failed`, or whose owning eval/warm sandbox is no longer active.

## Printer Columns

`kubectl get pooledresources` displays:

```text
NAME                                          TYPE          RESOURCENAME                                                STATE       RUN           AGE
gcp-project-eval-pool-1                       gcp-project   eval-pool-1                                                 Available                 2d
gke-cluster-eval-fleet-us-central1-seeded-1   gke-cluster   projects/eval-fleet/locations/us-central1/clusters/seeded-1   Leased      run-abc123    2d
```




