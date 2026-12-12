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

# Development Guide

This document describes how to set up your local development environment, deploy eval-runner, and run tests.

## Prerequisites

- **Go**: 1.27 or newer
- **Docker**: Docker daemon running (locally or via `DOCKER_HOST`). (The `buildx` plugin is only required if building multi-arch images with `ap`.)
- **Git**
- **Kubernetes cluster with agent-sandbox**: `agent-sandbox` is a prerequisite for running `eval-runner`. When deploying with `./dev/tasks/deploy-to-kube` (or `./dev/tasks/deploy-to-gke`), `agent-sandbox` is installed automatically. To install the pinned `v1.0.7` release manually on any cluster where `eval-runner` is deployed:

  ```bash
  kubectl apply -f https://github.com/kubernetes-sigs/agent-sandbox/releases/download/v1.0.7/sandbox.yaml
  ```

  The controller will verify that the `Sandbox` CRD (`agents.x-k8s.io/v1beta1`) is present upon startup and fail fast with an error message if it is missing.

### Upgrading the `sandboxd` Image

`eval-runner` injects `sandboxd` into discovery sandboxes via an initContainer using the image reference pinned by digest in `pkg/discovery/sandbox.go` (`SandboxdImage` constant).

To upgrade or repin the `sandboxd` image:
1. Locate the target release or staging image from [agent-sandbox](https://github.com/kubernetes-sigs/agent-sandbox).
2. Inspect the multi-architecture manifest list using `docker buildx imagetools inspect <image-ref>` to verify available platforms and obtain its exact `@sha256:` digest.
3. Update `SandboxdImage` in `pkg/discovery/sandbox.go` with the pinned digest reference.
4. Run `ap test` and `ap e2e` to verify.

### Working Against the `agent-sandbox` Fork

For mTLS support between the controller and `sandboxd`, `eval-runner` relies on a prototype fork of `kubernetes-sigs/agent-sandbox` (`github.com/codebot-robot/agent-sandbox` on branch `sandboxd-mtls`).

#### Local Development with `go.work`
For local multi-module development, a `go.work` file at the repository root points to a sibling checkout:
```bash
# Sibling checkout
cd /workspaces
git clone https://github.com/codebot-robot/agent-sandbox.git
cd agent-sandbox
git checkout sandboxd-mtls

# In eval-runner:
go work init . ../agent-sandbox
```
`go.work` and `go.work.sum` are git-ignored so local workspace configurations do not affect CI.

Because container image builds use the repository root as their build context, a sibling module referenced via `go.work` (e.g. `../agent-sandbox`) is not included in the image build context. Multi-module `go.work` setups pointing to sibling directories are therefore local-only workflows (or the sibling module must be vendored into the tree). For container image builds, the pinned `replace` directive in `go.mod` is used instead.

#### CI Builds via `replace`
In `go.mod`, a pinned `replace` directive resolves `sigs.k8s.io/agent-sandbox` to the fork commit on GitHub so CI builds succeed without requiring a multi-module workspace:
```
replace sigs.k8s.io/agent-sandbox => github.com/codebot-robot/agent-sandbox <commit>
```

#### Building the `sandboxd` Image
To build the `sandboxd` image from the fork:
```bash
./dev/tasks/sandboxd-image
```
Pass `--push` to push the image to a container registry, or pass `IMAGE_PREFIX` and `IMAGE_TAG` to customize the tag.
Pass `--clone-only` to prepare the checkout without building the image.

`dev/tasks/sandboxd-image` uses a sibling checkout (`../agent-sandbox`) if present, or clones the pinned commit outside the repository into `${XDG_CACHE_HOME:-~/.cache}/eval-runner/agent-sandbox` (configurable via `AGENT_SANDBOX_DIR`). The fork is intentionally never cloned under the repository tree.

For production and multi-platform releases (`linux/amd64,linux/arm64`), maintainers build and push the image using:
```bash
git clone https://github.com/codebot-robot/agent-sandbox.git && cd agent-sandbox && git checkout 0d9e0d2e62d1
docker buildx build --platform linux/amd64,linux/arm64 -f packages/sandboxd/Dockerfile \
  --build-arg GIT_VERSION=v1.0.7-mtls --build-arg GIT_SHA=0d9e0d2e62d1 \
  -t gcr.io/justinsb-knotai-dev/sandboxd:0d9e0d2 --push .
```
Note: Pushing the multi-arch image to the registry is a maintainer step whenever the fork commit changes. After pushing, update the pinned image digest in `pkg/discovery/sandbox.go`.

### CA Bootstrap and Rotation Procedure

The controller maintains a self-signed CA that issues the controller's client certificate and per-sandbox server certificates:
1. **Initial Bootstrap**: At startup, the controller checks for Secret `sandbox-ca` in `eval-runner`. If absent, it generates an ECDSA P-256 keypair and self-signed CA certificate, stores both CA and client keypairs in `eval-runner/sandbox-ca`, and synchronizes the public CA certificate to ConfigMap `sandbox-ca` in `eval-runner-sandbox`.
2. **Restart Idempotency**: Controller restarts read the existing `sandbox-ca` Secret and verify the ConfigMap without regenerating certificates.
3. **Manual CA Rotation Procedure**:
   - **Important**: Because sandboxd instances load the CA certificate pool once at startup and the controller verifies sandbox server certificates against the active CA, rotating `sandbox-ca` breaks mTLS handshakes with in-flight sandboxes (the controller's new client certificate will not be trusted by existing sandboxd daemons, and existing sandboxes' server certificates will not chain to the controller's new CA). Therefore, in-flight Runs will fail upon CA rotation. Operators should allow active Runs to complete (or drain/delete active Runs) before rotating the CA.
   - Delete or replace Secret `eval-runner/sandbox-ca` with a newly minted CA keypair and client keypair.
   - Restart the controller deployment:
     ```bash
     kubectl rollout restart deployment/eval-runner-controller -n eval-runner
     ```
   - On startup, the controller updates ConfigMap `eval-runner-sandbox/sandbox-ca` with the new public CA cert.
   - All subsequent sandboxes created by the controller mount the updated ConfigMap and receive server certificates signed by the new CA.

Tools like `kind` and `kubectl` do not need to be installed beforehand for testing; test scripts can download and manage them automatically under `.build/bin/`.

## Project Automation (`ap`)

This repository uses [`ap` (autoproject)](https://github.com/gke-labs/gke-labs-infra/blob/main/ap/llms.txt) for project automation, manifests, and CI generation.

Common commands:

- `ap generate`: Formats code, stamps copyright headers, runs CRD generation tasks, updates CI presubmit scripts (`dev/ci/presubmits/`), and regenerates `.github/workflows/ci-presubmits.yaml`.
- `ap lint`: Runs Go linters (`govet`, `gofmt`, etc.).
- `ap test`: Runs unit tests (`go test`).
- `ap build`: Builds container images defined under `images/`.
- `ap deploy`: Builds and deploys images and Kubernetes manifests from `k8s/` into the active cluster.
- `ap e2e`: Discovers and executes all end-to-end tests.

### Task Script Discovery in `dev/tasks/`

`ap` automatically discovers executable scripts located in `dev/tasks/` based on reserved prefixes:
- `build-*`: Executed during `ap build` (and therefore `ap deploy`).
- `test-*`: Executed during `ap test`.
- `lint-*`: Executed during `ap lint`.
- `test-e2e*`: Executed during `ap e2e`.

New scripts added to `dev/tasks/` must pick prefixes deliberately. Standalone utility or maintenance scripts (such as `sandboxd-image` or `deploy-to-kube`) must use names outside these reserved prefixes so they are not run unexpectedly during every build or deploy cycle.

## Generating CRDs and DeepCopy

CRD manifests under `k8s/` and Go `runtime.Object` deepcopy methods are generated using `controller-gen`.

Run:

```bash
./dev/tasks/generate-crds
```

This task is also invoked automatically whenever `ap generate` is executed.

## Building Container Images (`ap build`)

`eval-runner` builds the primary Go container image:
- `images/eval-runner/Dockerfile` (packaging the controller, web UI, and GitHub webhook server)

### Full Git Source Tree Builds and VCS Stamping

Each Go image builds from the full git tree using `COPY . .` rather than a hand-maintained list of subdirectories. Builds use Go package paths (`go build -o <bin> ./cmd/<name>`) rather than file arguments:
- **Automatic VCS Stamping**: Go embeds version control metadata (`vcs.revision`, `vcs.time`, and `vcs.modified`) into the binary via `runtime/debug.ReadBuildInfo()` without needing `-ldflags` or manual build arguments.
- **Reporting and Visibility**:
  - The controller logs the stamped VCS revision at startup (`{"version": "<sha>[-dirty]"}`).
  - The UI displays `eval-runner <sha>[-dirty]` in page footers.
  - All three binaries support `--version` (or `-version`) to print the stamped git revision and exit 0 before any Kubernetes client or network connection is initialized (allowing `docker run --rm <image> --version` to work in distroless environments without cluster access).
- **Caching**: Docker dependency caching is preserved by running `COPY go.mod go.sum ./` and `RUN go mod download` with cache mounts (`--mount=type=cache,target=/go/pkg/mod` and `/root/.cache/go-build`) before `COPY . .`.
- **`.dockerignore`**: A top-level `.dockerignore` excludes ephemeral build outputs (`.build/`, `bin/`), local workspace configurations (`go.work`, `go.work.sum`), credentials, editor configs, and temporary caches, while explicitly keeping `.git` in the context so VCS stamping works. Note: because Go's VCS stamping runs `git status --porcelain` inside the build context, `.dockerignore` must not exclude any git-tracked files, or git inside the container will perceive them as deleted and stamp `-dirty`.

## Deploying to a Cluster (`ap deploy`)

To deploy `eval-runner` into a target Kubernetes cluster (with `agent-sandbox` installed), deploys must use a unique image tag rather than `latest`. Deploying with `latest` leaves the Deployment manifest byte-identical when updating an existing installation, causing `kubectl apply` to report `unchanged` and leaving the cluster silently running the previous digest.

The recommended way to deploy is using the `./dev/tasks/deploy` wrapper, which automatically sets `IMAGE_TAG` from git (short SHA, plus a `-dirty` suffix when the working tree is dirty), invokes `ap` at the repository-pinned version via `go run` (never from `PATH`), and applies the manifests:

```bash
IMAGE_PREFIX=<registry> ./dev/tasks/deploy
```

For example, on Google Kubernetes Engine (GKE):

```bash
IMAGE_PREFIX=gcr.io/my-gke-project ./dev/tasks/deploy
```

### Deploying to any Kubernetes cluster in one step (`dev/tasks/deploy-to-kube`)

For generic Kubernetes clusters (kind, kops, EKS, etc.), `./dev/tasks/deploy-to-kube` (bash, standard library tools only) handles cluster bring-up and deployment idempotently in one step:
1. Ensures namespaces `eval-runner` and `eval-runner-sandbox` exist with restricted pod-security labels (`k8s/00-namespaces.yaml`).
2. Installs `agent-sandbox` at the pinned release (`v1.0.7`, shared with the e2e test harness via `dev/tasks/versions.sh`), waits for the CRD to be established, and waits for the controller deployment rollout.
3. Builds and makes the pinned fork `sandboxd` image available under `IMAGE_PREFIX` (or reuses an existing image with `--skip-sandboxd-build`). When built on an arm64 host, it produces a `linux/amd64` image by default so x86 cluster nodes can execute it.
4. Updates the `eval-runner-config` ConfigMap via `./dev/tasks/configure` with `sandboxdImage`, default service portal settings, and any extra settings supplied via `--set KEY=VALUE`.
5. Invokes `./dev/tasks/deploy`, waits for controller, UI, and webhook rollouts, and confirms effective cluster settings took effect.

Usage:

```bash
IMAGE_PREFIX=<registry> ./dev/tasks/deploy-to-kube
```

On kind clusters (active context matching `kind-*`), `IMAGE_PREFIX` defaults to `images.local`, `IMAGE_TAG` defaults to `dev`, and `sandboxd` is loaded directly into the kind node. On real clusters, `IMAGE_PREFIX` is required (e.g. `IMAGE_PREFIX=gcr.io/my-project`).

Options:
- `--set KEY=VALUE`: Merges extra ConfigMap entries (repeatable), for example `--set artifactBucket=my-bucket` or `--set defaultModel=gemini-2.5-flash`.
- `--skip-sandboxd-build`: Skips building and pushing `sandboxd`, reusing an already pushed image index.
- `--skip-sample-runner-build`: Skips building and loading `sample-runner`, reusing an already built image.
- `--skip-service-portal`: Skips deploying the service portal (NRI agent and controller) and connecting the eval-runner controller to it.
- `--skip-deploy`: Provisions namespaces, `agent-sandbox`, `sandboxd`, and ConfigMap without running `./dev/tasks/deploy`.
- `--restart`: Restarts deployments after deploy.
- `--dry-run`: Prints commands without executing mutating actions.

If `artifactBucket` is configured, the controller and UI interact with GCS using Application Default Credentials (ADC). On non-GKE clusters, GCP Workload Identity Federation can be configured via `./dev/tasks/setup-workload-identity-federation` and `./dev/tasks/setup-artifact-bucket` (see below), or ensure the node service account (or cloud IAM role provider) is granted `roles/storage.objectAdmin` on the bucket.

### Deploying to GKE in one step (`dev/tasks/deploy-to-gke`)

For a fresh GKE cluster, `./dev/tasks/deploy-to-gke` (Python, standard library only) performs the GKE-specific cloud setup and delegates generic cluster bring-up and deployment to `./dev/tasks/deploy-to-kube`:

```bash
./dev/tasks/deploy-to-gke --cluster projects/<project>/locations/<region>/clusters/<cluster>
```

It:
1. Fetches cluster credentials into a dedicated kubeconfig (`~/.kube/eval-runner-<project>-<cluster>.kubeconfig`, never `~/.kube/config`, so your default context is untouched).
2. Provisions the artifact bucket and Workload Identity IAM bindings via `./dev/tasks/setup-artifact-bucket` (creates `<project>-eval-runner` if absent and binds controller and UI Kubernetes ServiceAccounts as direct principals without needing Google Service Account keys or KSA annotations).
3. Delegates the remainder to `./dev/tasks/deploy-to-kube` with `IMAGE_PREFIX=gcr.io/<project>` and `--set artifactBucket=... --set artifactDir=none`.

Every step is idempotent; `--dry-run` prints the commands instead of running them. Use `--set KEY=VALUE` for extra ConfigMap entries, `--bucket`, `--image-prefix` and `--kubeconfig` to override defaults, and `--skip-bucket`, `--skip-sandboxd-build`, or `--skip-deploy` to run only part of it. Use `--restart` to restart deployments after deploying if running a controller older than #277 (the controller and UI reload at runtime since #277).

Granting bucket access needs `storage.buckets.setIamPolicy`. If that step is denied, the script prints the account you are authenticated as and suggests the project-level grant to ask for (or to give yourself, if you administer the project):

```bash
gcloud projects add-iam-policy-binding <project> --member="user:<you>" --role="roles/storage.admin"
```

### Workload Identity Federation on non-GKE clusters (`dev/tasks/setup-workload-identity-federation`)

For clusters running outside GKE (such as kOps on GCE, AWS EKS, or on-premises clusters), pods have no metadata-server credentials to obtain Google Cloud credentials. Setup is split into two steps (cluster identity first, then bucket):

1. **Cluster Identity (`./dev/tasks/setup-workload-identity-federation`)**:
   Configures GCP Workload Identity Federation using uploaded cluster JWKS keys (no publicly reachable cluster OIDC endpoint required) and creates the Workload Identity Pool and OIDC provider:

   ```bash
   ./dev/tasks/setup-workload-identity-federation \
       --project <project-id> \
       --pool <workload-identity-pool-id>
   ```

2. **Artifact Bucket & IAM (`./dev/tasks/setup-artifact-bucket`)**:
   Creates the GCS artifact bucket (if absent, with uniform bucket-level access) and grants direct principal IAM permissions to the controller (`roles/storage.objectAdmin`) and UI (`roles/storage.objectViewer`) Kubernetes ServiceAccounts in the pool:

   ```bash
   ./dev/tasks/setup-artifact-bucket \
       --project <project-id> \
       --bucket <bucket-name> \
       --location <bucket-location> \
       --workload-identity-pool <workload-identity-pool-id>
   ```

3. **Configure `eval-runner-config`**:
   Set `gcpWorkloadIdentityProvider` in the `eval-runner-config` ConfigMap to the provider resource name output by `setup-workload-identity-federation`:

   ```yaml
   apiVersion: v1
   kind: ConfigMap
   metadata:
     name: eval-runner-config
     namespace: eval-runner
   data:
     artifactBucket: "gs://<bucket-name>"
     gcpWorkloadIdentityProvider: "//iam.googleapis.com/projects/<number>/locations/global/workloadIdentityPools/<pool>/providers/<provider>"
   ```

The `eval-runner-controller` and `eval-runner-ui` Deployments in `k8s/` wire this contract in:
- **Audience**: Projected ServiceAccount token with audience `eval-runner.gke-labs.dev/gcp-workload-identity` and `expirationSeconds: 3600`.
- **Token path**: Mounted read-only at `/var/run/secrets/eval-runner/gcp/token`.
- **In-process TokenSource**: When `gcpWorkloadIdentityProvider` is set, the GCS client builds its token source in-process from `golang.org/x/oauth2/google/externalaccount` using that audience and projected token file. No credential configuration file, separate ConfigMap, or `GOOGLE_APPLICATION_CREDENTIALS` environment variable is needed.

When `gcpWorkloadIdentityProvider` is absent or unset (such as on GKE or kind), Application Default Credentials fall back to standard behavior.

Alternatively, invoke `ap deploy` directly by setting a unique tag:

```bash
IMAGE_TAG=$(git rev-parse --short HEAD) IMAGE_PREFIX=<registry> ap deploy
```

(`ap` honours `IMAGE_TAG`.)

`./dev/tasks/deploy` will:
1. Build the `eval-runner` container image (for `linux/amd64` and `linux/arm64`, pinned in `.ap/images.yaml`).
2. Tag and push the multi-platform image index to `<IMAGE_PREFIX>/eval-runner:<IMAGE_TAG>`.
3. Apply the manifests in `k8s/` in order (`00-namespaces.yaml`, `evalrunner.gke-labs.dev_runs.yaml`, `evalrunner.gke-labs.dev_pooledresources.yaml`, `rbac.yaml`, `sandbox-networkpolicy.yaml`, `runner-deployment.yaml`).
4. Substitute the `eval-runner` image reference in the deployment with the full pushed image reference (`<IMAGE_PREFIX>/eval-runner:<IMAGE_TAG>`).
5. Wait for the CRD to be established and the deployment to become available.

### Verifying the Running Digest

To verify which image digest is actively running in the cluster:

```bash
kubectl -n eval-runner get pods -o jsonpath='{.items[*].status.containerStatuses[*].imageID}'
```

### Recovery: Manual Rollout Restart

If a cluster was previously deployed with `latest` (or an unchanged tag) and did not roll automatically, restart the deployment to force Kubernetes to pull and start updated pods:

```bash
kubectl -n eval-runner rollout restart deployment/eval-runner-controller
```

### Repository Isolation and Manifest Guards

`ap` automatically discovers all `k8s/` and `images/` directories located anywhere under the repository tree to determine manifests to apply and container images to build.

**Rule**: Nothing under the repository tree may contain a `k8s/` or `images/` directory that is not ours.

**Why**: If an external project or fork (such as `agent-sandbox`) is cloned under the repo tree (e.g. under `.build/`), `ap deploy` will discover and attempt to apply all of its manifests (such as `controller.yaml` and CRD definitions) to the target cluster. In the case of `agent-sandbox`, this can roll the cluster's `agent-sandbox-controller` Deployment to an unresolvable image reference and fail CRD reconciliation, breaking sandbox management across the cluster.

`./dev/tasks/deploy` enforces this by asserting that `ap deploy --dry-run` lists only the manifests from this repository's `k8s/` directory and rejecting any foreign manifest paths or directories.

#### Operator Recovery Note

If a deployment was accidentally performed with foreign `agent-sandbox` manifests in the tree, rolling `agent-sandbox-controller` to an unresolvable image, operators can recover the deployment on the cluster with:

```bash
kubectl -n agent-sandbox-system rollout undo deployment/agent-sandbox-controller
```

## Creating a Run by Hand

Once the controller is deployed, you can create a `Run` resource targeting any git repository:

```bash
kubectl apply -f - <<EOF
apiVersion: evalrunner.gke-labs.dev/v1alpha1
kind: Run
metadata:
  name: test-run
  namespace: eval-runner
spec:
  repo:
    url: https://github.com/my-org/my-repo.git
    commit: abc1234def5678...
EOF
```

### Inspecting Runs

View the status and phase of runs:

```bash
kubectl get runs -n eval-runner
```

View detailed status, conditions, and the discovered manifest:

```bash
kubectl get run test-run -n eval-runner -o yaml
```

### Web UI (`eval-runner-ui`)

`eval-runner` includes a read-only web view (`eval-runner-ui`) that displays Runs and Comparisons with per-eval success rates, 95% confidence interval bars, and PR-comment comparison tables.

#### Port-Forwarding to the UI

To access the UI running in your cluster:

```bash
kubectl -n eval-runner port-forward svc/eval-runner-ui 8080:80
```

Then open your browser:
- `http://localhost:8080/`: repository index listing distinct repositories and counts in the namespace.
- `http://localhost:8080/<host>/<owner>/<repo>`: repository home page and Overview tab displaying overall eval score headline with 95% interval, eval suites and evals with main-branch scores, deltas, and observation trend sparklines.
- `http://localhost:8080/<host>/<owner>/<repo>/badge.svg`: embeddable Shields-style flat badge with pooled score and 95% CI.
- `http://localhost:8080/<host>/<owner>/<repo>/sparkline.svg`: embeddable SVG sparkline trend over the last ≤ 20 commits with shaded CI band.
- `http://localhost:8080/<host>/<owner>/<repo>/badge.json`: shields.io endpoint JSON schema for custom badge styling.
- `http://localhost:8080/<host>/<owner>/<repo>/runs`: view all Runs for the repository.
- `http://localhost:8080/<host>/<owner>/<repo>/comparisons`: view all Comparisons for the repository.
- `http://localhost:8080/<host>/<owner>/<repo>/pulls`: view all pull requests for the repository with latest verdicts, base → head commit SHAs, samples, batches, completion time, and age.
- `http://localhost:8080/<host>/<owner>/<repo>/pulls/<number>`: view verdict history across pushes for a pull request with links to the Comparison and both candidate and baseline Runs.
- `http://localhost:8080/pulls`: view all pull requests derived from Comparisons, grouped by repository and PR number with latest verdicts, base → head commit SHAs, samples, batches, completion time, and age.
- `http://localhost:8080/pulls/<repohash>/<number>`: view verdict history across pushes for a pull request with links to the Comparison and both candidate and baseline Runs.
- `http://localhost:8080/runs`: view all Runs in the namespace with their phase, eval completion, sample counts, and rates.
- `http://localhost:8080/runs/<namespace>/<name>`: view detailed Run statistics with per-eval rates, 95% CI bars against a 0–1 axis, sample counts, estimation method, and artifact pointers.
- `http://localhost:8080/runs/<namespace>/<name>/evals/<eval>/samples`: per-eval sample list with scores, preview snippets, latency, and sample counts.
- `http://localhost:8080/runs/<namespace>/<name>/evals/<eval>/samples/<sample>`: sample transcript viewer rendering multi-turn message and event streams as typed text rows.
- `http://localhost:8080/comparisons/<namespace>/<name>`: view paired comparison results in the PR-comment table shape with Δ CI bars drawn against a zero line, verdict chip, P(improvement), and base/candidate commits. The top of the page shows the Quality, Tokens and Cost changes between the two Runs, `status.message` in a Reason panel, and a Regressed evals table (base → candidate rate, Δ, and 95% CI) when any eval is labeled `regressed`. A message with line breaks renders as a headline (its first line) followed by blocks: blank lines separate blocks, consecutive `- ` lines form a list, a line ending in `:` directly above a list is its heading, other lines keep their line breaks, and `http(s)` URLs become links. A message without line breaks renders as one block.
- `http://localhost:8080/comparisons`: view all Comparisons in the namespace. Each row shows the completion time in UTC, a reason line under the verdict (the first line of `status.message`, or for a `REGRESSED` Comparison without a message, the regressed evals with the most negative Δ), and the Quality, Tokens and Cost changes between its two Runs. Comparisons labeled `evalrunner.gke-labs.dev/vs-baseline: "true"` or `evalrunner.gke-labs.dev/vs-previous: "true"` are grouped into one row per candidate Run with side-by-side "vs baseline" and "vs previous" cells, ordered by candidate Run creation time; `?kind=baseline` or `?kind=previous` shows one kind only.
- `http://localhost:8080/series`: view all main-branch series across repositories.
- `http://localhost:8080/series/<repohash>/<branch>`: view main-branch progression series chart with confidence interval bands and per-eval rates over time.

#### Eval Routes, Path Decoding, and Escape Hatches

The UI serves eval sample lists and individual sample transcripts under `http://localhost:8080/runs/<namespace>/<name>/evals/<eval>/samples[/<sample>]`. Internally, these routes are registered as `GET /runs/{namespace}/{name}/evals` and `GET /runs/{namespace}/{name}/evals/{rest...}`.

**Why `{rest...}` is used**:
Eval IDs frequently contain slashes (such as `docs/readme_comprehension`). The UI generates canonical links using URL-encoded eval IDs (`url.PathEscape`, e.g. `docs%2Freadme_comprehension`). However, ingress controllers, reverse proxies, and cloud load balancers often decode `%2F` into `/` before proxying requests to the container. If the route were registered with single-segment `{eval}` (such as `.../evals/{eval}/samples`), Go's router would treat each slash as a path separator, causing decoded multi-segment paths to return 404.

The `{rest...}` wildcard captures the full trailing path. The server extracts the eval ID and optional sample ID by splitting backwards at the last `/samples` delimiter:
- Canonical `%2F`-encoded paths (`.../evals/docs%2Freadme_comprehension/samples`) and proxy-decoded paths (`.../evals/docs/readme_comprehension/samples`) resolve to the same eval sample list.
- Sample transcripts (`.../samples/<sample>`) preserve `#`-suffixed sample IDs (such as epoch identifiers `sample-017#2`).

**Escape-Hatch Query Form**:
If intermediate proxies or gateways rewrite paths in unsupported ways, query parameters provide an explicit escape hatch that bypasses path parsing entirely:
- `http://localhost:8080/runs/<namespace>/<name>/evals?eval=<eval>`: opens the sample list for `<eval>`.
- `http://localhost:8080/runs/<namespace>/<name>/evals?eval=<eval>&sample=<sample>`: opens the transcript for `<sample>`.

Query parameters take precedence over path-extracted values when provided.

**Repository-Scoped Routes**:
Equivalent routes are registered under `http://localhost:8080/<host>/<owner>/<repo>/runs/<name>/evals/<eval>/samples[/<sample>]` (as `/{host}/{owner}/{repo}/runs/{name}/evals/{rest...}`), supporting the same decoded multi-segment paths and `?eval=&sample=` query escape hatch.

#### Diagnosing Missing Artifact Storage

The UI requires access to evaluation logs via an `ArtifactSink` (`artifactBucket` or `artifactDir` in `eval-runner-config`). When artifact storage is missing or not configured:
- **Page Footer**: Run detail, sample list, and transcript pages display an `artifacts: ...` footer line (`artifacts: gs://<bucket>`, `artifacts: dir <path>`, or `artifacts: none`) alongside the application version (`eval-runner <version>`). This allows operators to quickly verify whether the UI is connected to an artifact sink and check the running version without running `kubectl`.
- **Nil-Sink Guidance Message**: Navigating to an eval sample list or sample transcript when no sink is configured renders an actionable guidance message rather than a 404:
  > `artifact storage is not configured for the UI; set artifactBucket or artifactDir in eval-runner-config`

  The missing sink is also logged in the UI container output (`artifact storage not configured for UI`).
- **Run Detail Page**: On `http://localhost:8080/runs/<namespace>/<name>`, eval IDs that have a log path are displayed as plain text without links alongside an `(artifacts unavailable)` note when artifact storage is unconfigured, preventing navigation to unbacked pages.

#### Running the UI Locally

You can also run the web UI binary locally against your active Kubernetes context:

```bash
go run ./cmd/eval-runner-ui --namespace=eval-runner --listen-addr=:8080
```

#### Security Architecture

- **No Custom Auth**: The UI has no authentication mechanism of its own. Access is restricted to `kubectl port-forward` (authenticated via Kubernetes RBAC) or cluster-internal Services.
- **Zero Secrets**: Nothing rendered in the UI is a secret. Model credentials and tokens never appear in custom resources or templates; the UI only displays public metadata and pointers.
- **Least-Privilege RBAC**: The UI ServiceAccount (`eval-runner-ui`) has read-only (`get`, `list`, `watch`) access exclusively to `runs` and `comparisons` custom resources in the `eval-runner` namespace.
- **PSA Restricted**: The UI Deployment runs as a non-root distroless container with a read-only root filesystem and all capabilities dropped, fully compliant with Pod Security Standards `restricted`.

### Inspecting Sandboxes in `eval-runner-sandbox`

During discovery, the controller creates an isolated sandbox in the `eval-runner-sandbox` namespace:

```bash
# View active sandboxes
kubectl get sandboxes -n eval-runner-sandbox

# View backing discovery pods
kubectl get pods -n eval-runner-sandbox

# View logs from a discovery container
kubectl logs -n eval-runner-sandbox discovery-test-run -c agent
```

Once discovery completes (or fails), the sandbox is automatically deleted.

### NetworkPolicy Enforcement and Debugging

Network isolation for sandboxes is defined via `eval-runner-sandbox-ingress` (static manifest in `k8s/sandbox-networkpolicy.yaml`) and `eval-runner-sandbox-egress` (dynamically owned and reconciled by the controller), applying to all pods labeled `evalrunner.gke-labs.dev/sandbox: "true"`.

#### FQDN Narrowing on GKE Dataplane V2 (`FQDNNetworkPolicy`)

Standard Kubernetes `NetworkPolicy` operates at L3/L4 (IP blocks and CIDRs) and cannot express domain names, meaning baseline egress policies without domain controls must allow port 443 to `0.0.0.0/0` (external IPs) so sandboxes can reach git hosts and model APIs.

On GKE Dataplane V2 clusters, the controller dynamically renders and reconciles an `FQDNNetworkPolicy` (`networking.gke.io/v1alpha1`, ADR-029) named `eval-runner-sandbox-fqdn-egress` in `eval-runner-sandbox` that selects `evalrunner.gke-labs.dev/sandbox: "true"` and specifies the allowed hostnames for HTTPS egress on port 443.

**Allow-Union Semantics and Controller Ownership**: On GKE Dataplane V2, an `FQDNNetworkPolicy` combines with standard `NetworkPolicy` resources selecting the same Pod as an **allow-union** (traffic is allowed if either policy matches). To achieve true egress narrowing, the controller owns both the baseline `eval-runner-sandbox-egress` NetworkPolicy and the `eval-runner-sandbox-fqdn-egress` FQDN policy. Whenever FQDN narrowing is active, the controller drops the `0.0.0.0/0` internet rule (allowing TCP 80/443/9418) from `eval-runner-sandbox-egress`, leaving only DNS (UDP/TCP 53) and the internal git fixture (TCP 9418). All HTTPS traffic on port 443 is governed exclusively by the `FQDNNetworkPolicy`. Consequently, probes to unlisted domains (e.g. `curl -sSf https://example.com`) from a sandbox will time out on clusters with `--enable-fqdn-network-policy`. When FQDN narrowing is absent or disabled (`sandboxEgressHosts: "none"`), the controller restores the 3-rule baseline including `0.0.0.0/0:80/443/9418`.

- **GKE-only feature**: FQDN policies require GKE Dataplane V2 with FQDN network policy enabled. Clusters without Dataplane V2 (e.g. local `kind` clusters running `kindnet`) retain the controller-rendered 3-rule baseline `NetworkPolicy` without breaking or degrading.
- **Enabling FQDN Network Policy on GKE**: The cluster must be running GKE Dataplane V2 (GKE >= 1.26.4-gke.500 / 1.27.1-gke.400) with FQDN network policy enabled. The CRD is installed by this feature flag, not by Dataplane V2 alone:
  ```bash
  gcloud container clusters update CLUSTER --enable-fqdn-network-policy
  ```
  Verify that the CRD is available in the cluster:
  ```bash
  kubectl api-resources --api-group=networking.gke.io
  ```
  The controller checks for this CRD at startup and logs whether FQDN policy management is enabled or disabled until restart.
- **ConfigMap Key (`sandboxEgressHosts`)**: The allow-list of hostnames is driven by the ConfigMap key `sandboxEgressHosts` in `eval-runner-config` (or CLI flag `--sandbox-egress-hosts`).
- **Built-in Defaults**: If `sandboxEgressHosts` is omitted, the controller defaults to:
  - Model APIs: `*.googleapis.com` (covers `generativelanguage.googleapis.com`, etc.)
  - Git hosts: `github.com`, `*.github.com`, `*.githubusercontent.com`
  - Package repositories: `pypi.org`, `*.pypi.org`, `files.pythonhosted.org`, `*.pythonhosted.org`
- **GKE FQDN Constraints**:
  - `pattern: *.googleapis.com` matches exactly one DNS label (e.g. `generativelanguage.googleapis.com` matches, but multi-label subdomains like `a.b.googleapis.com` do not).
  - A single `FQDNNetworkPolicy` resolves at most 50 IP addresses; the default set of `*.googleapis.com` plus GitHub and PyPI endpoints may approach that under load.
- **Extending the List**: Operators can extend the allow-list without code changes by setting `sandboxEgressHosts` in `eval-runner-config`:
  ```yaml
  apiVersion: v1
  kind: ConfigMap
  metadata:
    name: eval-runner-config
    namespace: eval-runner
  data:
    sandboxEgressHosts: "*.googleapis.com, github.com, *.github.com, *.githubusercontent.com, pypi.org, *.pypi.org, files.pythonhosted.org, *.pythonhosted.org, api.openai.com, *.anthropic.com"
  ```
  Wildcard domains (containing `*`) are rendered as `pattern` matchers, while exact domains are rendered as `name` matchers.
- **Disabling FQDN Egress**: Setting `sandboxEgressHosts: "none"` disables the FQDN policy and removes the `FQDNNetworkPolicy` object.
- **Hot-Reloading**: Changes to `sandboxEgressHosts` in `eval-runner-config` are reloaded at runtime by `ConfigReloader` without restarting the controller pod.

#### Enforcement Prerequisites

Enforcement requires a cluster CNI with NetworkPolicy support enabled, such as GKE Dataplane V2 (e.g. `gke-labs-corp-dev`) or Calico.
- **Local `kind` clusters**: kind's default `kindnet` CNI does not enforce NetworkPolicy; manifests apply cleanly and rules are verified by unit tests in `pkg/discovery/networkpolicy_test.go`.
- **GKE Dev Cluster (`ai-us-central1-b`)**: Uses the legacy datapath with the network policy addon disabled and does not enforce NetworkPolicies.

#### Inspecting Applied Policies

To inspect the applied policies in the sandbox namespace:

```bash
kubectl -n eval-runner-sandbox describe networkpolicy eval-runner-sandbox-ingress
kubectl -n eval-runner-sandbox describe networkpolicy eval-runner-sandbox-egress
# On GKE Dataplane V2 clusters with FQDN policy enabled:
kubectl -n eval-runner-sandbox describe fqdnnetworkpolicy eval-runner-sandbox-fqdn-egress
```

#### Dataplane V2 Deny Logging

On GKE clusters with Dataplane V2, you can enable policy action logging to observe allowed and denied connections:

```bash
kubectl apply -f - <<EOF
apiVersion: networking.gke.io/v1alpha1
kind: NetworkLogging
metadata:
  name: default
spec:
  cluster:
    allow:
      delegate: true
      log: false
    deny:
      delegate: true
      log: true
EOF
```

##### Debugging a Blocked Host

When an Inspect task or git clone fails with connection timeouts or `Connection refused`:
1. Check Cloud Logging for dropped egress traffic:
   ```
   resource.type="k8s_node"
   jsonPayload.disposition="DENY"
   jsonPayload.dest_port=443
   ```
2. Or inspect the node's local log at `/var/log/network/policy_action.log`.
3. If an evaluation task requires an external API or package index not in the default allow-list, add the required hostname(s) to `sandboxEgressHosts` in `eval-runner-config`.

#### Manual Verification Probes (GKE Dataplane V2)

To manually verify ingress and egress policy enforcement on an enforcing cluster:

1. **Verify Ingress Enforcement**:
   - Run a labelled listener in `eval-runner-sandbox` (use images like `busybox:1.36` or `alpine` with `nc` pre-installed, since egress package managers are blocked):
     ```bash
     kubectl run -n eval-runner-sandbox listener --image=busybox:1.36 --labels="evalrunner.gke-labs.dev/sandbox=true" -- nc -l -p 28080
     ```
   - From another namespace (e.g. `default`), attempt to connect:
     ```bash
     kubectl run -n default probe --rm -i --tty --image=busybox:1.36 -- nc -zvw3 listener.eval-runner-sandbox.svc 28080
     ```
   - **Expected**: Connection fails / times out (blocked by ingress policy; only controller pods in `eval-runner` can connect).

2. **Verify Egress Enforcement**:
   - Run a probe pod in `eval-runner-sandbox` with the sandbox label and no ServiceAccount token:
     ```bash
     kubectl -n eval-runner-sandbox run np-probe --rm -it --restart=Never --image=busybox:1.36 --labels=evalrunner.gke-labs.dev/sandbox=true --overrides='{"spec":{"automountServiceAccountToken":false}}' -- sh
     ```
   - From within the probe pod:
     - `nslookup github.com`: resolves (DNS egress to kube-system CoreDNS / link-local DNSCache succeeds).
     - `nc -zvw3 git-server.eval-runner-sandbox.svc.cluster.local 9418`: succeeds (in-cluster git fixture on port 9418).
     - `wget -qO- --timeout=5 https://api.github.com/zen`: succeeds (external HTTPS 443 to allowed host).
     - `nc -zvw3 generativelanguage.googleapis.com 443`: succeeds (model API HTTPS 443 to allowed host).
     - `nc -zvw3 eval-runner-controller.eval-runner.svc.cluster.local 8081`: times out (controller probe endpoint blocked).
     - `nc -zvw3 eval-runner-ui.eval-runner.svc.cluster.local 80`: times out (controller namespace blocked).
     - `wget -qO- --timeout=3 http://169.254.169.254/computeMetadata/v1/ --header 'Metadata-Flavor: Google'`: times out (GCE metadata server on :80 blocked).
     - `nc -zvw3 example.com 8080`: times out (default-deny egress on non-whitelisted ports).
     - `nc -zvw3 kubernetes.default.svc.cluster.local 443`: times out if control plane is private (`10.x`); if control plane is a public IP, connection succeeds at L4 but requests without credentials return 401/403 (`automountServiceAccountToken: false`).

### Running Sample Evaluations with a Real Model

Eval sandboxes and pods NEVER receive or hold real model credentials. Real model credentials belong exclusively to the controller and service portals:

- **Controller-namespace Secret**: Create a Secret named `model-credentials` in the controller's namespace (`eval-runner`) holding the provider API keys your evals need (`GEMINI_API_KEY`, `OPENAI_API_KEY`, or `ANTHROPIC_API_KEY`):

  ```bash
  kubectl -n eval-runner create secret generic model-credentials \
    --from-literal=GEMINI_API_KEY=<your-api-key>
  ```

- **Placeholder credentials in pods**: Sample-runner pods hold recognisable placeholder credentials (plain literal values like `GEMINI_API_KEY=placeholder-model-credential`, never referencing any Secret) so that evaluation SDKs construct and dispatch requests normally without hanging.
- **Service portal model interception**: For each sample-runner pod running a real model, the controller reads the provider key from `eval-runner/model-credentials`, binds a service portal egress policy rule with `replace_headers` referencing `secret://<name>`, and delivers the secret bytes for that pod via `InjectSecrets`. The service portal node proxy swaps in the real key only on requests to the model API host that carry the provider header; requests without the header or to any other host are forwarded without the credential. On clusters where the service portal is not connected, the provider rejects the placeholder at once, and evals fail promptly with the provider's authentication error.
- **Removing legacy sandbox Secrets**: Once service portal interception is active, no pod in `eval-runner-sandbox` needs or mounts `model-credentials`. Remove any leftover Secret from the sandbox namespace:

  ```bash
  kubectl -n eval-runner-sandbox delete secret model-credentials --ignore-not-found
  ```

- **Mock / offline models**: For offline or mock models (e.g. `mockllm/model`), evals run directly in the sandbox without credentials.

To create a Run with a model:

```bash
kubectl apply -f - <<EOF
apiVersion: evalrunner.gke-labs.dev/v1alpha1
kind: Run
metadata:
  name: docs-comprehension-run
  namespace: eval-runner
spec:
  repo:
    url: https://github.com/gke-labs/eval-runner.git
    commit: $(git rev-parse HEAD)
  model: mockllm/model
  evals:
    - docs/readme_comprehension
    - docs/readme_comprehension_blind
  limit: 10
EOF
```

Watch the run progress from `Pending` -> `Discovering` -> `Running` -> `Completed`:

```bash
kubectl get run docs-comprehension-run -n eval-runner -w
```

View per-eval scores and aggregates once completed:

```bash
kubectl get run docs-comprehension-run -n eval-runner -o yaml
```

### Running Agent Evals with a Real Model (Terminal-Bench)

Agent evals (such as Terminal-Bench evals) drive multi-turn shell interactions from outside the sandbox. When an agent eval runs against a Gemini model, the agent loop calls Gemini using credentials held exclusively by the controller:

- **Component holding the key**: The controller Deployment (`eval-runner-controller` in namespace `eval-runner`) alone holds `GEMINI_API_KEY`. Eval sandboxes and pods NEVER receive or hold model credentials.
- **Providing the key**: Create a Secret named `model-credentials` in the controller's namespace (`eval-runner`):

  ```bash
  kubectl -n eval-runner create secret generic model-credentials \
    --from-literal=GEMINI_API_KEY=<your-api-key>
  ```

  The controller Deployment reads `GEMINI_API_KEY` from this Secret as an optional reference (`secretKeyRef`) and starts normally when the Secret is absent. If an agent eval requests a real model while no key is configured, the controller fails the eval immediately with `controller has no model credential` without launching a sandbox or calling external APIs.
- **Running one Terminal-Bench eval in agent mode**: Create a `Run` referencing an eval whose `.evals/list` manifest entry declares an `agent` block (such as `terminal-bench/regex-log`) and naming a Gemini model:

  ```bash
  kubectl apply -f - <<EOF
  apiVersion: evalrunner.gke-labs.dev/v1alpha1
  kind: Run
  metadata:
    name: terminal-bench-agent-run
    namespace: eval-runner
  spec:
    repo:
      url: https://github.com/gke-labs/eval-runner.git
      commit: $(git rev-parse HEAD)
    model: google/gemini-3.5-flash-lite
    evals:
      - terminal-bench/regex-log
  EOF
  ```

  Watch progress and view outcomes:

  ```bash
  kubectl get run terminal-bench-agent-run -n eval-runner -w
  kubectl get run terminal-bench-agent-run -n eval-runner -o yaml
  ```

  To confirm the model was called, verify that the eval's token counts are non-zero (`status.evals[].tokens.total > 0`). Estimated costs from model usage are recorded on `status.evals[].costUSD` and rolled up into `status.costUSD`.

#### Provider Dependencies and Custom Images

The default sample runner sandbox image (`images/sample-runner`) includes Inspect AI alongside pinned provider dependencies for common model providers out of the box:
- `google-genai` (for Gemini models, our default)
- `openai`
- `anthropic`

For evaluations requiring other model providers or custom environments, a repository can declare custom images in `.evals/list` using the manifest's top-level `images[]` declarations and `evals[].images[]` references (see concept §2.2 in `docs/concept/functionality.md`).

### Service Portal NRI Mode with Central Controller (Model Gateway Interception)

The `service-portal-controller` Deployment and `portal-node-agent` DaemonSet run in namespace `service-portal-system` using Node Resource Interface (NRI) mode deployed from `gke-labs/service-portals`.

- `service-portal-controller`: Central gRPC controller that receives egress policies from the sandbox controller and pushes them to node agents.
- `portal-node-agent`: Per-node agent connecting to containerd (`/var/run/nri/nri.sock`) that redirects intercepted traffic to a local proxy, dynamically mints TLS certificates, and swaps authentic credentials based on bound egress policies.

`dev/tasks/deploy-to-kube` installs the service portal components in the `service-portal-system` namespace, generates throwaway TLS and CA Secrets, copies the CA to the `eval-runner` namespace, and configures the eval-runner controller via `eval-runner-config` (`servicePortalControllerAddress`, `servicePortalControllerCAFile`, `servicePortalTokenFile`). Workload eval sandboxes carry the `service-portal.gke.io/intercept` label and have their egress policies bound by the controller before running evals. When service portal interception is enabled, the controller also reconciles a companion `eval-runner-sandbox-service-portal-egress` `NetworkPolicy` in the sandbox namespace permitting post-DNAT egress on the local node proxy ports (`UDP/TCP 1053`, `TCP 8080`, `TCP 8443`) for pods labeled `service-portal.gke.io/intercept: "true"` (and removes it when service portal is disabled).

To deploy without the service portal, pass `--skip-service-portal` to `dev/tasks/deploy-to-kube`. When deployed without the service portal, the controller logs `Service Portal disabled (no controller address configured)` and eval sandboxes run without service portal interception.

#### Node Prerequisite

The node agent requires containerd with NRI enabled (configured via `containerdConfigPatches` on kind, or default in containerd 2.0+).

#### In-Cluster OCI Registry and Caching Service Portals

`k8s/registry-service-portal.yaml` installs the `eval-runner-service-portal` `PriorityClass`. When `registryServicePortalEnabled=true` is set in `eval-runner-config`, `eval-runner-controller` lazily reconciles an isolated OCI registry instance (`registry-<repo-slug>-<hash>` PVC, Deployment, and Service in `eval-runner-service-portals`) on first use for each repository that runs a prebuild or `kind-cluster` eval/`evalSet`, and waits for the Deployment to become ready before launching dependent sandboxes. Single-repo deployments require no additional manifests beyond enabling `registryServicePortalEnabled=true`:

- **Hard repository isolation**: Each repository receives its own PVC-backed `registry:2` pod and port-`5000` Service. A sandbox's `EVAL_IMAGE_REGISTRY`, `EVAL_BUILDKIT_CACHE_REPO`, and Service Portal `EgressPolicy` only allow egress to its own repository's registry Service (fork PRs target the upstream repository's Service). Sandboxes for repository A cannot read or write repository B's prebuilt images or BuildKit cache.
- **Durable storage & eviction protection**: Each repository's `/var/lib/registry` is backed by a `50Gi` `ReadWriteOnce` `PersistentVolumeClaim` with `strategy.type: Recreate`, explicit compute/memory requests and limits, `priorityClassName: eval-runner-service-portal` (`value: 1000000`), `cluster-autoscaler.kubernetes.io/safe-to-evict: "false"`, and required `nodeAffinity` excluding `eval-runner.gke-labs.dev/kind=true` so it never schedules onto DinD `kind-cluster` worker nodes.
- **Shared upstream base-image caching**: Optional caching service portals from `gke-labs/service-portals` (`ocicache-service-portal`, `goproxy-service-portal`, `httpcache-service-portal`) remain shared across repositories so upstream base images (`ghcr.io`, `registry-1.docker.io`, `registry.k8s.io`, `gcr.io`, `quay.io`, and `*.pkg.dev` for non-`gcp-project` sandboxes; `gcp-project` sandboxes route `*.pkg.dev` directly with `gcp-access-token` injection) are pulled only once, and can attach the same `eval-runner-service-portal` `PriorityClass`, `safe-to-evict: "false"` annotation, and `eval-runner.gke-labs.dev/kind` node anti-affinity.
- **Prebuild `done.json` and `EVAL_IMAGE_REGISTRY` durability contract**: When a manifest prebuild succeeds, the controller writes a completion marker at `prebuilds/<commit>/<prebuild>/done.json` in the configured `ArtifactSink` (for example, GCS) and subsequent runs on the same commit skip re-running that prebuild, assuming the images pushed to `EVAL_IMAGE_REGISTRY` (`registry-<repo-slug>-<hash>.<namespace>.svc`) are still present. Because `done.json` lives in durable artifact storage, `EVAL_IMAGE_REGISTRY` **must** also be backed by durable storage (PVC or GCS), never `emptyDir`. If a repository's registry PVC is ever wiped or replaced, delete the affected `prebuilds/<commit>/<prebuild>/done.json` marker(s) from the artifact store so the next run re-executes the prebuild and repopulates the registry.
- **Upgrading existing single-repo clusters from shared `registry-service-portal`**: Switching from the legacy shared `registry-service-portal.<namespace>.svc` to controller-managed per-repository registries (`registry-<repo-slug>-<hash>.<namespace>.svc`) provisions a fresh, empty PVC for each repository while existing `prebuilds/<commit>/<prebuild>/done.json` markers remain in the artifact store. After upgrading:
  1. Delete existing `prebuilds/<commit>/<prebuild>/done.json` markers from the artifact bucket (for example, `gsutil -m rm "gs://<bucket>/prebuilds/**/done.json"`) so the next Run re-executes prebuilds and repopulates the new per-repository registry PVC.
  2. Delete the orphaned legacy shared registry resources in `eval-runner-service-portals`:
     ```bash
     kubectl -n eval-runner-service-portals delete deployment,service,pvc registry-service-portal --ignore-not-found
     ```

## Results in GCS

By default, the controller runs with an in-memory no-op artifact sink. When `artifactBucket` is configured (via the `eval-runner-config` ConfigMap or the `--artifact-bucket` flag), the controller persists raw Inspect evaluation JSON logs alongside a per-eval aggregate `summary.json` directly to Google Cloud Storage under `runs/<commit>/<eval-id>/`.

Writes happen exclusively from the controller pod using Application Default Credentials (ADC). Sandboxes never hold bucket credentials or cloud service account tokens (zero-trust architecture).

### One-Time Cloud Setup

`./dev/tasks/deploy-to-gke` performs this setup automatically (via `./dev/tasks/setup-artifact-bucket`) using Workload Identity Federation principals (`principal://iam.googleapis.com/projects/<number>/locations/global/workloadIdentityPools/<project>.svc.id.goog/subject/ns/eval-runner/sa/eval-runner-controller`) bound directly on the bucket. The steps below are the manual alternative using a Google Service Account:

1. **Create the Google Service Account (GSA):**

   ```bash
   gcloud iam service-accounts create eval-runner-controller \
     --project=<project> \
     --description="Service account for eval-runner controller artifact uploads"
   ```

2. **Grant `roles/storage.objectAdmin` on the target bucket:**

   ```bash
   gcloud storage buckets add-iam-policy-binding gs://<bucket> \
     --member="serviceAccount:eval-runner-controller@<project>.iam.gserviceaccount.com" \
     --role="roles/storage.objectAdmin"
   ```

3. **Bind the Kubernetes ServiceAccount (KSA) via Workload Identity:**

   Allow the `eval-runner/eval-runner-controller` Kubernetes ServiceAccount to impersonate the Google Service Account:

   ```bash
   gcloud iam service-accounts add-iam-policy-binding eval-runner-controller@<project>.iam.gserviceaccount.com \
     --project=<project> \
     --role="roles/iam.workloadIdentityUser" \
     --member="serviceAccount:<project>.svc.id.goog[eval-runner/eval-runner-controller]"
   ```

4. **Annotate the Kubernetes ServiceAccount:**

   Annotate `eval-runner-controller` in the `eval-runner` namespace with the GSA email:

   ```bash
   kubectl -n eval-runner annotate serviceaccount eval-runner-controller \
     iam.gke.io/gcp-service-account=eval-runner-controller@<project>.iam.gserviceaccount.com \
     --overwrite
   ```

   *(Note: Manifests remain project-agnostic and do not include the GCP project annotation so that repeated `ap deploy` runs do not overwrite cluster annotations. `kubectl apply` leaves existing annotations in place.)*

### UI Artifact Storage Access (Workload Identity)

To allow the web dashboard (`eval-runner-ui`) to read Inspect logs and display sample lists and trajectory transcripts directly from GCS using Application Default Credentials (ADC, no Secret required):

1. **Create the Google Service Account (GSA) and grant `roles/storage.objectViewer`:**

   ```bash
   gcloud iam service-accounts create eval-runner-ui \
     --project=<project> \
     --description="Service account for eval-runner UI artifact reads"

   gcloud storage buckets add-iam-policy-binding gs://<bucket> \
     --member="serviceAccount:eval-runner-ui@<project>.iam.gserviceaccount.com" \
     --role="roles/storage.objectViewer"
   ```

2. **Bind the Kubernetes ServiceAccount via Workload Identity:**

   ```bash
   gcloud iam service-accounts add-iam-policy-binding eval-runner-ui@<project>.iam.gserviceaccount.com \
     --project=<project> \
     --role="roles/iam.workloadIdentityUser" \
     --member="serviceAccount:<project>.svc.id.goog[eval-runner/eval-runner-ui]"
   ```

3. **Annotate the Kubernetes ServiceAccount:**

   ```bash
   kubectl -n eval-runner annotate serviceaccount eval-runner-ui \
     iam.gke.io/gcp-service-account=eval-runner-ui@<project>.iam.gserviceaccount.com \
     --overwrite
   ```

> **Note on LocalDir mode:** When running in `artifactDir` mode in Kubernetes, artifacts are written to an `emptyDir` volume attached to the controller pod and are unreadable from the UI pod. GCS is the recommended sink for multi-pod deployments. LocalDir mode is intended for local development and test environments where storage is shared.

### Configuring the Cluster ConfigMap

Per-cluster settings (such as the artifact bucket or default model) live in a ConfigMap named `eval-runner-config` in the `eval-runner` namespace. Because deployment manifests in `k8s/` are project-agnostic, deploys require no argument patching with `kubectl patch`.

Use `./dev/tasks/configure` to update `eval-runner/eval-runner-config` without re-running infrastructure provisioning or image builds. It verifies and prints the active `kubectl` context, merges changes while preserving untouched keys, skips applying when nothing changed, and automatically restarts `eval-runner-controller` or `eval-runner-webhook` when restart-only keys change:

```bash
# Change defaultModel (automatically restarts eval-runner-webhook)
./dev/tasks/configure --set defaultModel=google/gemini-2.5-flash

# Update multiple hot-reloaded settings (no restart needed)
./dev/tasks/configure --set maxParallelEvals=8 --set uiBaseURL=https://evals.example.com

# Remove a key or preview changes without mutating the cluster
./dev/tasks/configure --unset defaultModel --dry-run
```

Options:
- `--set KEY=VALUE`: Sets a ConfigMap key (repeatable).
- `--unset KEY`: Removes a ConfigMap key if present (repeatable).
- `--restart` / `--no-restart`: Automatically restarts deployments affected by restart-only key changes (default: `--restart`). Pass `--no-restart` to apply the ConfigMap without restarting deployments.
- `--dry-run`: Prints mutating `kubectl` commands without executing them.

You can also create or apply the ConfigMap directly with `kubectl`:

```bash
kubectl -n eval-runner create configmap eval-runner-config \
  --from-literal=artifactBucket=gs://<bucket>
```

For our GKE dev cluster (bucket `gs://justinbs-knotai-dev-eval-runner`):

```bash
kubectl -n eval-runner create configmap eval-runner-config \
  --from-literal=artifactBucket=gs://justinbs-knotai-dev-eval-runner
```

Or apply as a manifest:

```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: eval-runner-config
  namespace: eval-runner
data:
  artifactBucket: gs://justinbs-knotai-dev-eval-runner
```

Supported ConfigMap keys include:
- `allowedCloneHosts`: Comma-separated allow-list of clone URL hosts for webhook-received pull requests and pushes (default `github.com`; an empty list defaults to `github.com`; wildcards are not supported).
- `artifactBucket`: GCS bucket URI (`gs://<bucket>`) or name where Inspect logs and `summary.json` are stored.
- `artifactDir`: Local filesystem directory for storing evaluation artifacts.
- `artifactMaxUploadBytes`: Maximum size in bytes of an uploaded artifact before it is refused (default `10485760`, 10 MiB).
- `commandUsers`: Comma-separated allow-list of specific GitHub usernames permitted to execute comment commands (e.g. `/eval more <n>`) without checking the GitHub collaborator permission API (exact case-insensitive match; wildcards are not supported).
- `defaultBatchSize`: Default batch size for paired adaptive sampling in webhook-created Comparisons and initial sample window on seed Runs (default `8`).
- `defaultLimit`: Deprecated: previously set sample limit for webhook-created Runs; seed Runs now evaluate paired sample windows (`defaultBatchSize`).
- `defaultMaxSamplesPerEval`: Maximum total samples evaluated per eval across all batches in webhook-created Comparisons (default `64`).
- `defaultModel`: Default model identifier for webhook-created Runs (e.g. `mockllm/model`).
- `discoveryDeadline`: Overall deadline for discovery to complete (default `10m`).
- `executionDeadline`: Overall deadline for sample execution to complete (default `30m`).
- `gcpWorkloadIdentityProvider`: Full GCP Workload Identity Federation provider resource name (`//iam.googleapis.com/projects/<number>/locations/global/workloadIdentityPools/<pool>/providers/<provider>`) used for in-process token exchange with GCP STS when authenticating to GCS on non-GKE clusters.
- `githubAppSecret`: Name of Secret in controller namespace containing GitHub App credentials.
- `githubTokenSecret`: Name of Secret in controller namespace containing GitHub credentials (default `github-token`).
- `githubWebhookSecret`: Name of Secret in controller namespace containing GitHub webhook secret (default `github-webhook`).
- `headTopUpInterval`: Interval for periodic head top-up loop evaluating current branch heads (default `0` = disabled; e.g. `6h`).
- `headTargetCIHalfWidth`: Target 95% confidence interval half-width for branch head scores (default `0.05`). When the pooled CI half-width reaches or falls below this target, top-ups stop for that commit.
- `headMaxSamplesPerEval`: Maximum total samples evaluated per eval across all top-up runs at a branch head commit (defaults to `defaultMaxSamplesPerEval`, typically `64`).
- `imageRegistry`: Container image registry host or host/prefix (e.g. `us-central1-docker.pkg.dev/<project>/<repo>` or `ghcr.io/<org>`) for pushing and pulling container images built from `.evals/list` (`images`, `imageBuild`, `imageBuilds`). Required when cluster node `kubelet`s need to pull built primary eval container images. When Service Portal is enabled, synthetic image-build prebuilds allow direct HTTPS egress to the configured registry host (and `registry-1.docker.io` / `auth.docker.io` for Docker Hub), bypassing the read-only `ocicache-service-portal`.
- `imageRegistryPushSecret`: Optional name of a `kubernetes.io/dockerconfigjson` Secret in the sandbox namespace (`eval-runner-sandbox`) mounted read-only as `config.json` (`DOCKER_CONFIG=/var/run/eval-runner/docker-config`) strictly on Container 0 of synthetic image-build prebuild sandboxes (never on the `dind` sidecar, eval, `evalSet`, discovery, or user-declared prebuild sandboxes) for authenticated `docker buildx build --push` to `imageRegistry`. Use `"none"` to explicitly clear a default.
- `inconclusivePolicy`: Check-run conclusion policy for INCONCLUSIVE comparisons (`neutral` or `failure`, default `neutral`). When set to `failure`, an INCONCLUSIVE comparison marks the `eval-runner / evals` check run conclusion as `failure` to block PR merging.
- `maxParallelKindSandboxes`: Optional maximum concurrent `kind-cluster` sandboxes across eval sets, standalone evals, and concurrent Runs (defaults to `maxParallelEvals` when unset).
- `maxParallelEvals`: Maximum concurrent eval sandboxes (default `4`).
- `pollProgressInterval`: Interval between eval progress polling attempts and per-eval write floor (default `10s`, minimum `1s`).
- `modelSecret`: Deprecated and ignored. Model credentials are never injected into eval sandboxes. Tolerated for backwards compatibility so existing ConfigMaps do not prevent startup.
- `repositories`: YAML list of tracked repositories (`{name, branches, cloneURL, pullRequests, models, compareModels}`). Optional `pullRequests` defaults to `true`; set `pullRequests: false` to disable automatic PR Runs/Comparisons and skip PR polling/syncing while keeping tracked branch baselines and head top-ups enabled. Optional `models` specifies one or more tracked models for the repository (defaulting to `defaultModel` when omitted, with the first model acting as the primary baseline model); optional `compareModels` defaults to `false` and, when set to `true` with multiple models, creates same-commit Comparisons comparing each secondary model against the primary baseline model.
- `sandboxdImage`: Container image used for sandboxd init container (defaults to pinned SandboxdImage if unset).
- `servicePortalModelBaseURL`: Optional custom model API base URL (`http://` or `https://`) for sample-runner evals routed through the service portal. When set, the controller passes `--model-base-url` to `inspect eval` for non-mock models and binds the service portal `replace_headers` rule to that endpoint's scheme, hostname, and port.
- `evalGracePeriod`: Grace period before failing a Running eval whose sandbox is missing (default `30s`).
- `uiBaseURL`: Base URL for the eval-runner UI (e.g. `https://eval-runner.example.com`) to generate absolute links in PR comments.
- `webhookRepositories`: Comma-separated list of allowed repositories (`owner/name`). If unset or empty, all incoming repositories are rejected (fail-closed). Use `*` to explicitly allow all repositories.

Precedence is: explicit CLI flag > ConfigMap key > built-in default. If the ConfigMap is absent, all built-in defaults are used.

### Runtime Configuration Reloading

Both the controller and UI watch `eval-runner-config` and dynamically apply configuration changes at runtime without requiring a deployment restart:
- **Artifact Sink**: When `artifactBucket`, `artifactDir`, `artifactMaxUploadBytes`, or `gcpWorkloadIdentityProvider` is modified (e.g. setting `artifactBucket` after initial cluster deploy), the controller and UI construct the new artifact sink and safely retire the previous one. In-flight uploads and reads are permitted to complete before the old sink is closed. *(Note: Swapping away from the default in-memory sink discards previously stored in-memory artifacts, so Runs or Comparisons in flight at that moment may encounter unreadable artifacts.)*
- **Reloadable Settings**: Changes to deadlines (`discoveryDeadline`, `executionDeadline`), concurrency limits (`maxParallelEvals`, `maxParallelKindSandboxes`), progress polling intervals (`pollProgressInterval`), sandbox eval grace periods (`evalGracePeriod`), sandbox images (`sandboxdImage`), external image build registries (`imageRegistry`, `imageRegistryPushSecret`), token pricing (`modelPrices`), command authorizers (`commandUsers`), GitHub credentials (`githubTokenSecret`, `githubAppSecret`), PR reporting (`uiBaseURL`, `inconclusivePolicy`), head top-up loop (`headTopUpInterval`, `headTargetCIHalfWidth`, `headMaxSamplesPerEval`), completed comparison retention expiry, and eval affinity (`affinityMode`) take effect immediately for subsequent evaluations.
- **Observability**: When settings reload, the controller logs a single `"effective cluster settings"` line reflecting all active values, and the UI increments its internal `config_generation` value and updates the artifact sink status in page footers (`artifacts: gs://bucket`).

#### Restart-Only Settings

Settings that bind to host interfaces, define process identity, or configure webhook startup cannot change at runtime and require restarting the corresponding Deployment or pod:
- **Listen and Probe Addresses**: Controller and UI bind addresses (e.g. `--health-probe-bind-address`, `--listen-addr`).
- **Namespaces**: Target Kubernetes namespaces (e.g. `--namespace`, `--sandbox-namespace`).
- **Service Portal Settings**: `servicePortalControllerAddress`, `servicePortalControllerCAFile`, and `servicePortalTokenFile` configure the gRPC client connection at controller startup and require restarting `eval-runner-controller` if modified.
- **Webhook Settings**: Keys consumed by `eval-runner-webhook` (`githubWebhookSecret`, `webhookRepositories`, `repositories`, `allowedCloneHosts`, `defaultBatchSize`, `defaultMaxSamplesPerEval`, `defaultModel`) are read once at webhook startup and remain restart-only.

### Empty-Value Semantics and Feature Disabling

Empty values in the ConfigMap (empty string or whitespace-only) are unified across all keys to mean **"unset, use default"**; they do not disable features or clear defaults.

To explicitly disable a feature or credential that has a non-empty built-in default (such as `githubTokenSecret`), specify the sentinel value `none`:

```yaml
data:
  # Disables posting GitHub comments or check runs
  githubTokenSecret: "none"
```

Note that `sandboxdImage` is required for sandbox initialization and cannot be disabled with `none`. Attempts to set `sandboxdImage: none` will fail configuration validation.

### Unrecognised Keys and Strict Configuration

At startup, the controller inspects `eval-runner-config` and logs an informational warning listing any unrecognised keys (such as typos like `artifactBuckets`).

To protect against misconfigurations by failing startup immediately when unrecognised keys are detected, pass `--strict-config` to the controller (default is off).

## GitHub PR Reporting

When a `Comparison` resource is linked to a pull request via `spec.pullRequest`, the controller automatically posts and updates a single in-place comment on the PR containing the statistical verdict and per-eval results table, alongside a GitHub check run named `eval-runner / evals`.

Both GitHub App authentication (preferred, supporting full check runs) and Personal Access Token (PAT) authentication (comment-only) are supported. When credentials for both are provided, GitHub App authentication is preferred.

### Option A: GitHub App Authentication (Preferred)

Creating and updating GitHub Check Runs via the REST API requires a GitHub App (fine-grained personal access tokens are restricted by GitHub's security model from creating check runs).

1. **Register a GitHub App:**
   In GitHub Organization / User Settings -> Developer Settings -> GitHub Apps -> New GitHub App:
   - **GitHub App name**: e.g. `eval-runner` (or your choice).
   - **Homepage URL**: Your project or UI URL.
   - **Webhook**:
     - Check **Active**
     - **Webhook URL**: `https://<host>/webhook`
     - **Webhook secret**: Generate a random secret and store it in Kubernetes (see step 3).
     - **Subscribe to events**: Check `Issue comment` and `Check run` (`check_run`) to enable interactive review comments and check-run action buttons ("Run 32 more samples", "Re-run baseline", "Re-run candidate"). (The forge poller handles branch pushes and PR synchronization).
   - **Repository permissions:**
     - **Pull requests**: Read and write (to list, create, and update PR comments)
     - **Checks**: Read and write (to create and update check runs)
   - Install the GitHub App on your target repositories (e.g. `gke-labs/eval-runner`).

2. **Download Private Key & Note IDs:**
   - Under App settings, generate and download a private key (`eval-runner.private-key.pem`).
   - Note the **App ID** on the General settings page.
   - Under Install App, select your account/organization and note the **Installation ID** from the URL (`https://github.com/settings/installations/<installation-id>`).

3. **Create the Secret in the controller namespace:**
   ```bash
   kubectl create secret generic github-app \
     --namespace=eval-runner \
     --from-literal=app-id=123456 \
     --from-literal=installation-id=987654 \
     --from-file=private-key=eval-runner.private-key.pem \
     --from-literal=webhook-secret=your-webhook-secret
   ```

   *(Note: The controller and webhook load GitHub App credentials from `github-app`. The webhook uses `webhook-secret` to verify HMAC signatures and the App credentials to check collaborator permissions and update check run states. The private key and tokens live exclusively in the `eval-runner` namespace and are never mounted in sandbox pods.)*

### Option B: Personal Access Token (PAT) Authentication

If you do not have permission to install a GitHub App, a personal access token (PAT) can be used for PR commenting. Check runs will be skipped gracefully with a recorded status message.

1. **Generate a fine-grained GitHub token:**
   In GitHub Settings -> Developer Settings -> Personal Access Tokens -> Fine-grained tokens:
   - Target repository: Select the target repository (e.g. `gke-labs/eval-runner`).
   - Repository permissions:
     - **Pull requests**: Read and write (to list, create, and update PR comments)

2. **Create the Secret in the controller namespace:**
   ```bash
   kubectl create secret generic github-token \
     --namespace=eval-runner \
     --from-literal=token=github_pat_...
   ```

3. **Custom Secret Name (Optional):**
   To use a secret other than `github-token`, configure `githubTokenSecret` (or `githubAppSecret`) in the `eval-runner-config` ConfigMap or pass `--github-token-secret=<secret-name>` (or `--github-app-secret=<secret-name>`).

### Web UI Links in Comments

By default, the web view link in the footer of PR comments renders as code text (e.g. `` `/comparisons/eval-runner/comp-1` ``). To format it as an absolute Markdown link (e.g. `[web view](https://eval-runner.example.com/comparisons/eval-runner/comp-1)`), configure `uiBaseURL` in the `eval-runner-config` ConfigMap or pass `--ui-base-url=<url>`.

### Linking a Comparison to a PR

Specify `spec.pullRequest` on a `Comparison` custom resource:

```yaml
apiVersion: evalrunner.gke-labs.dev/v1alpha1
kind: Comparison
metadata:
  name: docs-eval-same-commit
  namespace: eval-runner
spec:
  baseline:
    run: docs-eval-base-05ce4d8
  candidate:
    run: docs-eval-cand-05ce4d8
  pullRequest:
    repository: gke-labs/eval-runner
    number: 98
    headSHA: 05ce4d8
    baseSHA: a81d0c4
```

### What the PR Comment Looks Like

The comment is updated in-place on each reconcile using a hidden HTML marker (`<!-- eval-runner:comparison:<namespace>/<name> -->`), ensuring zero duplicate comments:

```markdown
<!-- eval-runner:comparison:eval-runner/docs-eval-same-commit -->

## INCONCLUSIVE · P(improvement) = 0.26

| eval | base | this PR | Δ (95% CI) | label | samples |
| --- | --- | --- | --- | --- | --- |
| docs/readme\_comprehension | 1.00 | 1.00 | +0.00 [+0.00, +0.00] | unchanged | 20 |
| docs/readme\_comprehension\_blind | 0.20 | 0.15 | -0.05 [-0.15, +0.00] | inconclusive | 20 |

80 run · 40 paired · paired against base commit 05ce4d8 · `/comparisons/eval-runner/docs-eval-same-commit` · gs://eval-bucket/comparisons/docs-eval-same-commit.json
```

### Check Run State Mapping

The controller creates and updates a check run named `eval-runner / evals` on `headSHA`:
- **Title**: `<VERDICT>: N improved, M unchanged, K regressed, J inconclusive` built from `status.evals[].label` (omitting zero buckets). For running comparisons, `running · N of M samples` or `running`.
- **Summary**: The existing body plus, for inconclusive evals, the suggested extra sample hint text (e.g. `- comment `/eval more <n>` to run N more samples`).
- **State and conclusion mapping**:
  - `RUNNING`: status `in_progress`, conclusion `""`
  - `IMPROVED`: status `completed`, conclusion `success`
  - `UNCHANGED`: status `completed`, conclusion `success`
  - `INCONCLUSIVE`: status `completed`, conclusion `neutral` (default) or `failure` if `inconclusivePolicy` is set to `failure`
  - `REGRESSED`: status `completed`, conclusion `failure`

### Browsing and Inspecting Results

Artifacts follow a deterministic layout:
- Raw Inspect log: `gs://<bucket>/runs/<commit>/<eval-id>/<log-filename>.json`
- Eval summary: `gs://<bucket>/runs/<commit>/<eval-id>/summary.json`

List all artifacts for a specific commit:

```bash
gcloud storage ls --recursive gs://<bucket>/runs/<commit>/
```

View the JSON summary for a specific eval:

```bash
gcloud storage cat gs://<bucket>/runs/<commit>/<eval-id>/summary.json
```

The `summary.json` contains:
```json
{
  "evalId": "docs/readme_comprehension",
  "model": "google/gemini-3.5-flash-lite",
  "commit": "abcdef123456",
  "samples": 10,
  "successes": 8,
  "meanScore": 0.8,
  "startedAt": "2026-10-17T14:52:45Z",
  "finishedAt": "2026-10-17T14:52:47Z"
}
```

Upload sizes are bounded to 10 MiB; if an artifact exceeds this limit, it is refused and nothing is written to storage.

Eval artifacts in GCS are stored compressed with gzip content encoding (`Content-Encoding: gzip`). While web browsers and `gcloud storage cp` transparently decompress them on download, `gcloud storage cat` does not decompress and outputs raw compressed bytes. To read a stored artifact by hand:

```bash
# Stream and decompress to stdout:
gcloud storage cat gs://<bucket>/runs/<commit>/<eval-id>/<log-filename>.json | gunzip

# Or copy locally (gcloud storage cp decompresses transparently):
gcloud storage cp gs://<bucket>/runs/<commit>/<eval-id>/<log-filename>.json ./<log-filename>.json
```

`summary.json`, the manifest and comparison objects are stored uncompressed, and the recorded `sha256` is of the uncompressed content, so it is checked after decompression.

On the `Run` custom resource, `status.artifacts` records the run-level prefix (e.g. `gs://<bucket>/runs/<commit>/`), and `status.evals[].logPath` points directly to the `gs://` URI of each eval's log.

## GitHub Webhook Automation

The `eval-runner-webhook` service receives GitHub webhook events (`pull_request` and `push`), creates candidate and baseline `Run` custom resources, and automatically creates a `Comparison` linked to the PR.

### Creating the Webhook Secret

The webhook verifies incoming payloads using HMAC-SHA256 (`X-Hub-Signature-256`). Create a Kubernetes Secret containing your shared webhook secret in the `eval-runner` namespace:

```bash
kubectl create secret generic github-webhook \
  --namespace=eval-runner \
  --from-literal=secret=YOUR_WEBHOOK_SECRET
```

*(Note: To use a secret name other than `github-webhook`, set `githubWebhookSecret` in the `eval-runner-config` ConfigMap or pass `--github-webhook-secret=<name>`.)*

### Configuring the GitHub Webhook

In your GitHub repository settings under **Settings -> Webhooks -> Add webhook**:
1. **Payload URL**: `https://<your-domain-or-tunnel>/webhook` (or `/`)
2. **Content type**: `application/json`
3. **Secret**: `YOUR_WEBHOOK_SECRET` (matching the value stored in the Secret)
4. **SSL verification**: Enable SSL verification
5. **Which events would you like to trigger this webhook?**:
   - Select **Let me select individual events**:
     - Check **Pull requests**
     - Check **Pushes**
6. Click **Add webhook**.

### Exposing the Service

`eval-runner-webhook` runs in namespace `eval-runner` and exposes a ClusterIP Service on port 80 (targetPort 8080):
- **Production Ingress**: Configure your cluster's ingress controller or Gateway API (e.g. GKE Gateway or Ingress with a managed TLS certificate) routing traffic to `eval-runner-webhook.eval-runner.svc.cluster.local:80`.
- **Development / Local Testing**: Use a secure tunnel (e.g. Cloudflare Tunnel `cloudflared` or `ngrok`), or port-forward for local testing:
  ```bash
  kubectl port-forward -n eval-runner svc/eval-runner-webhook 8080:80
  ```

### What Gets Created

When an event arrives:
1. **On `pull_request` (`opened`, `synchronize`, `reopened`)**:
   - **Candidate Run**:
     - Single repository allow-list: `pr-<number>-<headSHA7>`
     - Multiple repositories or wildcard (`*`): `pr-<repoHash>-<number>-<headSHA7>`, where `<repoHash>` is a 7-character lowercase hexadecimal SHA-256 hash of the normalized repository name (`owner/repo`), preventing collisions across allow-listed repositories.
     - Evaluates PR head commit with `defaultModel` and initial `sampleRange {1, defaultBatchSize}`.
   - **Baseline Run**:
     - Single repository allow-list: `base-<baseSHA7>`
     - Multiple repositories or wildcard (`*`): `base-<repoHash>-<baseSHA7>`, where `<repoHash>` is a 7-character lowercase hexadecimal SHA-256 hash of the normalized repository name (`owner/repo`), preventing collisions across allow-listed repositories.
     - Evaluates merge target commit with initial `sampleRange {1, defaultBatchSize}`. If an already `Completed` Run with that commit, repo URL, and model exists, it is reused immediately (baseline cache from concept §4.1). Reuse matches on repository URL, commit, and model via labels/spec, never on name alone.
   - **Comparison**:
     - Single repository allow-list: `pr-<number>`
     - Multiple repositories or wildcard (`*`): `pr-<repoHash>-<number>`
     - Links candidate and baseline runs with `spec.pullRequest` and `spec.sampling {batchSize: defaultBatchSize, maxSamplesPerEval: defaultMaxSamplesPerEval}` configured.
   - **Lookups & Backwards Compatibility**: Comparison lookups for synchronization, `/eval more` comment commands, and PR cleanup resolve primarily by labels (`evalrunner.gke-labs.dev/pr` and `evalrunner.gke-labs.dev/repo`), falling back to direct name checks (`pr-<number>` and `pr-<repoHash>-<number>`). Already-created objects from previous deployments continue to resolve and update in-place without collision or duplication.
   - **Redelivery & Synchronize**: Redelivery of the same event is idempotent and makes no duplicate objects. A `synchronize` event creates the new candidate Run `pr-<number>-<newHead7>` (or `pr-<repoHash>-<number>-<newHead7>`), keeps previous candidate Runs in place (they are not deleted, preserving execution history), and updates `spec.candidate.run` and `spec.pullRequest.headSHA` on the existing Comparison.
2. **On `pull_request` (`closed`)**:
   - **Cleanup**: Label-selects the Comparison(s) matching `evalrunner.gke-labs.dev/pr` and `spec.pullRequest.repository` and deletes them; their owned batch Runs cascade via Kubernetes owner references.
   - **Seed Runs**: Deletes seed candidate Runs for the PR head. If a seed Run carries an owner reference to a surviving live Comparison or is referenced as `spec.baseline.run` by another surviving Comparison (e.g. stacked branches or fast-forward merges), it is preserved.
   - **Baseline Runs**: Preserved for reuse across PRs.
   - **Reopen**: If a closed PR is subsequently reopened, resources are recreated on the next `pull_request` event.
   - **Artifacts**: Artifacts stored in the artifact sink (GCS or local directory) are not purged by PR closure.
3. **On `push` to the default branch**:
   - **Warm Baseline Run**: `base-<sha7>` (single repository allow-list) or `base-<repoHash>-<sha7>` (multiple repositories or wildcard `*`) is created with initial `sampleRange {1, defaultBatchSize}` so the baseline run is pre-warmed before PRs arrive.
   - **Branch Label & Commit Time Annotation**: The run is labeled with `evalrunner.gke-labs.dev/branch=<defaultBranch>` and annotated with `evalrunner.gke-labs.dev/commit-time=<RFC3339>`. If configured in ConfigMap key `defaultCohort`, `spec.cohort` is set on the Run.
   - **Main-Branch Series Page**: Powers `/series` and `/series/{repohash}/{branch}?eval=<id>&n=50` displaying commit-by-commit success rates via static SVG with confidence interval bands and commit metadata table. Commits are ordered chronologically by commit-time, falling back to `creationTimestamp` with a visible "ordered by creation time" note. Pre-existing Runs lacking the branch label are excluded.
4. **On `issue_comment` (`created`)**:
   - **More Samples Command**: Comments of the form `/eval more <n>` on a pull request trigger evaluation of additional samples.
   - **Credential-Free Webhook**: After verifying HMAC and the repository allow-list, the webhook appends `{commentId, login, requested, receivedAt}` to a bounded `status.pendingCommands` on the Comparison (idempotent per comment ID against pending and handled commands). The webhook holds no GitHub tokens and makes no outbound GitHub calls.
   - **Controller Processing**: The controller asynchronously processes pending commands: it verifies write or admin permission via the GitHub collaborator permissions API or the `commandUsers` allow-list, failing closed on API error. Transient permission API errors and transient Secret read errors are retried with time-gated bounded retry (up to 3 attempts with backoff: 10s, 1m, 5m, or `Retry-After`, recorded in `status.pendingCommands[].attempts` and `nextAttemptAt`), after which errors become terminal. For authorized commands, it clamps and increments `spec.extraSamples` on the Comparison, acknowledges the comment via reaction (`eyes`) or fallback comment reply, and records the outcome in a bounded `status.handledCommands`. Denied or errored commands react with `confused` feedback (no comment replies).
5. **Labels**:
   All created resources are labeled with:
   - `evalrunner.gke-labs.dev/pr`: PR number (for PR runs and comparisons)
   - `evalrunner.gke-labs.dev/target-repo`: Sanitized target repository identifier (e.g. `owner_name`)
   - `evalrunner.gke-labs.dev/repo`: Sanitized repository identifier (e.g. `owner_name`)
   - `evalrunner.gke-labs.dev/head-sha`: Commit SHA
   - `evalrunner.gke-labs.dev/branch`: Default branch name (for push-created baseline Runs)

### Operational Notes

- **Queue Saturation & 503 Responses**: If event volume fills the bounded in-memory worker queue, the webhook responds with HTTP 503 (`worker queue full`). Note that GitHub does not automatically retry failed deliveries on 5xx responses; operators can trigger manual redeliveries from the repository's Webhooks settings under **Recent Deliveries**.
- **ConfigMap Startup Loading**: The `eval-runner-config` ConfigMap is read at process startup. After modifying settings such as `defaultModel`, `defaultLimit`, or `webhookRepositories`, restart the webhook deployment to pick up changes:
  ```bash
  kubectl rollout restart deployment/eval-runner-webhook -n eval-runner
  ```

## Running Unit Tests

Run all unit tests with:

```bash
go test ./...
```

E2E tests will automatically be skipped unless `RUN_E2E=1` is provided.

## Running End-to-End (E2E) Tests

E2E tests live in `tests/e2e/`. They test eval-runner against a real Kubernetes cluster using `kind`, `kubernetes-sigs/agent-sandbox`, and in-cluster git server fixtures.

### Option 1: Automated via `ap e2e` (Recommended)

Run:

```bash
ap e2e
```

(or `go run github.com/gke-labs/gke-labs-infra/ap@latest e2e .` or `./dev/ci/presubmits/ap-e2e`)

This provides a one-command run with no pre-installed `kind` or `kubectl`:
1. Executes `dev/tasks/test-e2e` to download and install pinned versions of `kind` and `kubectl` into `.build/bin/`.
2. Automatically discovers and executes all Go E2E tests under `tests/e2e/` with `RUN_E2E=1`, running `TestRunDiscovery`.

### Option 2: Running via `go test` directly

If `kind` and `kubectl` are already installed on your system `PATH` (or after running `./dev/tasks/test-e2e` once to populate `.build/bin`):

```bash
RUN_E2E=1 go test -v -count=1 ./tests/e2e/...
```

To run a specific test:

```bash
RUN_E2E=1 go test -v -count=1 ./tests/e2e/... -run TestRunDiscovery
```

> **Note on Kubeconfig Context:** When running tests against a cluster, the harness switches the active kubectl context using `kubectl config use-context kind-<clusterName>`, which updates the current context in your kubeconfig (`~/.kube/config`).

## Environment Variables

The E2E test harness recognizes several environment variables:

| Variable | Default | Description |
|---|---|---|
| `RUN_E2E` | _(unset)_ | When set to `1` (or any non-empty value), enables running the E2E test suite. When unset, E2E tests are skipped. |
| `KIND_CLUSTER_NAME` | `kind` | Name of the kind cluster to create or use. If a cluster with this name already exists, the test reuses it without re-creating it or deleting it afterwards. |
| `SKIP_CLEANUP` | _(unset)_ | When set to `1` (or any non-empty value), preserves the kind cluster and test namespaces created by the test instead of deleting them when the test completes. This is useful for manual debugging, e.g. inspecting pods and resources with `kubectl`. |

## Evals

We dogfood our own evals to measure whether our documentation is understandable to a reader. An Inspect task feeds the documentation (`README.md` and `docs/development.md`) to a model and asks multiple-choice comprehension questions whose answers can only be found in the docs.

The eval is managed with [`uv`](https://docs.astral.sh/uv/) under the `evals/` directory.

### Setup

Install `uv` if not already installed, then install Python dependencies in `evals/`:

```bash
cd evals
uv sync
```

### Running Locally

To run the comprehension eval with a real model, set your provider API key in the environment (e.g. `GEMINI_API_KEY` for Google Gemini models). The default model across code and configuration is `google/gemini-3.5-flash-lite`:

```bash
cd evals
uv run inspect eval docs_comprehension.py@readme_comprehension --model google/gemini-3.5-flash-lite
```

(Note: `--model` can also be omitted when `GEMINI_API_KEY` is set; the task falls back to `DEFAULT_MODEL = "google/gemini-3.5-flash-lite"`.)

To run the blind control task (which omits the documents to check for pretraining leakage):

```bash
cd evals
uv run inspect eval docs_comprehension.py@readme_comprehension_blind --model google/gemini-3.5-flash-lite
```

To run offline without requiring an API key (using Inspect's built-in `mockllm/model` provider):

```bash
cd evals
uv run inspect eval docs_comprehension.py --model mockllm/model
```

### Viewing Results (`inspect view`)

Inspect includes an interactive web UI for inspecting sample logs, evaluation scores, prompts, and model responses:

```bash
cd evals
uv run inspect view
```

This launches a local web server (usually at `http://localhost:7575`) displaying evaluation runs stored in `evals/logs/`.

### How to Add a Question

Questions live in `evals/datasets/readme_questions.jsonl`. Each line is a JSON record with the following schema:

```json
{
  "id": "dev-unit-tests",
  "input": "Which command runs unit tests in the repository?",
  "choices": [
    "go test ./...",
    "npm test",
    "cargo test",
    "The documents do not state this."
  ],
  "target": "A",
  "source": "docs/development.md: Running Unit Tests",
  "evidence": "go test ./..."
}
```

Guidelines for writing questions:
- **`id`**: A unique, stable sample identifier string (e.g. `readme-tagline`, `dev-kind-cluster`). Tasks must assign explicit sample IDs so that cross-commit comparisons pair identical questions by ID rather than relying on positional fallback. Positional IDs are a fallback, not a design. **Invariant: IDs are permanent.** Never rename or renumber an existing ID, and a question whose text, choices, or target changes materially gets a *new* ID (the old one retires). Otherwise the comparison will pair two different questions under the same key.
- **`input`**: A clear question testing comprehension of facts stated in `README.md` or `docs/development.md`.
- **`choices`**: Exactly 4 options (`A`, `B`, `C`, `D`).
- **`target`**: The letter of the correct answer (`A`, `B`, `C`, or `D`).
- **`source`**: The document and section where the answer is found (e.g., `README.md: Core Concepts`, `docs/development.md: Environment Variables`).
- **`evidence`**: A short, non-empty substring from the injected documentation that must be present (verified by `test-evals` in CI as a drift guard).
- **`absent`**: An optional list of non-empty substrings that must NOT appear in the injected documentation (verified by `test-evals` in CI to ensure negative controls do not break when previously omitted facts are added to the documentation).
- **`dataset order`**: Keep dataset order stable by appending new questions to the end of the file. Sampling windows are positional, but explicit IDs ensure cross-commit pairing survives dataset edits.
- **Guard against leakage**: Ask about repo-specific details (names of tools, commands, environment variables, verdicts) rather than general Kubernetes or software engineering facts.
- **Negative controls ("Not stated")**: Include questions about plausible facts that are intentionally omitted from our documentation, with the correct target being "The documents do not state this." (or similar). This punishes models that guess confidently.

