# Terminal-Bench 2.0 Example

This example demonstrates running Terminal-Bench 2.0 benchmark tasks natively as sandbox `Eval`s within `eval-runner` from the upstream benchmark repository (`laude-institute/terminal-bench-2`).

Each `Eval` executes in its dedicated `Sandbox` using either the prebuilt Docker Hub image declared in `task.toml` (for example `alexgshaw/<name>:20251031`) or, when task files live inside the `Run`'s repository checkout, an on-demand per-eval `imageBuild` from `environment/Dockerfile`. The sandbox container executes as the image's user (root for Terminal-Bench images) under Kubernetes baseline Pod Security Admission, bounded by per-eval `timeoutSeconds` and resource limits.

Note: Prebuilt Terminal-Bench 2.0 container images are built for `linux/amd64` only. Cluster worker nodes must run amd64 architecture.

## How the List is Generated

The `Manifest` in `examples/terminal-bench/.evals/list` is generated dynamically at discovery time. When discovery runs in a sandbox pod with network egress, `.evals/list` shallow-fetches `laude-institute/terminal-bench-2` at the pinned commit into a temporary directory (or inspects `CHECKOUT_DIRECTORY` when provided) and emits all 89 Terminal-Bench tasks as both agent-mode and oracle-mode `Eval`s (178 `Eval`s in total). For each task directory, it reads:
- `docker_image`, `build_timeout_sec`, `cpus`, `memory`, and `memory_mb` from `[environment]` in `task.toml`
  - When `memory_mb` is set, it is emitted as `<memory_mb>Mi` (capped at `65536Mi` / `64Gi`, for example `memory_mb = 4096` becomes `4096Mi`); otherwise `memory` is used verbatim (defaulting to `2G`). `cpus` is clamped to the controller limit of `[1m, 16]`.
  - When `docker_image` is set, the `Eval` emits `"image": "<docker_image>"`.
  - When `docker_image` is omitted (or blank) and `environment/Dockerfile` exists inside the `Run`'s repository checkout (i.e. `CHECKOUT_DIRECTORY` resolves within the repository root), the `Eval` emits `"imageBuild": {"context": "<repo-relative-task>/environment", "dockerfile": "Dockerfile"}` (plus `"timeoutSeconds"` from `build_timeout_sec` when declared) so the controller builds the image via a spec-fingerprinted synthetic `Prebuild` shared across the agent and oracle `Eval` pair. Discovery fails clearly if neither `docker_image` nor `environment/Dockerfile` is present, or if `docker_image` is omitted when discovering from an ephemeral clone or an outside-repo `CHECKOUT_DIRECTORY` (since synthetic image-build `Prebuild`s clone the `Run`'s repository and require the build context inside it).
- `agent.timeout_sec` and `verifier.timeout_sec` from `task.toml` (`timeoutSeconds` is their sum, capped at the controller maximum of 7200 seconds; `agent.timeoutSeconds` is taken from `agent.timeout_sec` where declared, capped at 7200 seconds)
- The working directory from the last `WORKDIR` directive in `environment/Dockerfile` (defaulting to `/app`)
- Docker / Docker Compose requirements: if the task declares a compose file (`docker-compose.yaml`, `docker-compose.yml`, `compose.yaml`, or `compose.yml`) under `environment/` (or the task root), `{"type": "docker"}` is appended to `resources` so the controller provisions a Docker-in-Docker sidecar and configures `DOCKER_HOST` inside the `Sandbox`.

For each Terminal-Bench task, two `Eval` entries are emitted:
- **Agent-mode `Eval` (`terminal-bench/<name>`)**: Configured with an `agent` block and repository isolation:
  - `workdir`: the task's absolute `WORKDIR` from `environment/Dockerfile` when declared (otherwise omitted so the controller auto-detects the container image's `WORKDIR`).
  - `repoCheckout`: `"verify-only"`, removing `/var/lib/eval-runner/repo` before the agent `Session` starts so benchmark solutions and grading tests are never readable during the agent phase, and restoring only `verifyPaths` (`["examples/terminal-bench"]`, plus `"<task>/tests"` when tasks live inside the repository) before verification.
  - `agent.prepareCommand`: `["bash", "/var/lib/eval-runner/repo/examples/terminal-bench/run-task.sh", "<name>", "prepare", "<workdir>"]`, which writes the prompt to `/out/instruction.md`.
  - `agent.instructionPath`: `"/out/instruction.md"`.
  - `agent.timeoutSeconds`: the task's declared `agent.timeout_sec` (capped at 7200 seconds).
  - `command`: `["bash", "/var/lib/eval-runner/repo/examples/terminal-bench/run-task.sh", "<name>", "verify", "<workdir>"]`, which runs verification after the agent loop ends.
  - The reference solution is never installed and `/solution` is never present in the sandbox.
- **Oracle `Eval` (`terminal-bench/<name>/oracle`)**: Runs the one-shot `oracle` phase (`run-task.sh <name> oracle <workdir>`), which prepares the environment, runs the reference solution, and verifies.

The declared `cpus` and memory (`memory_mb` or `memory`) from `task.toml` are emitted in the `sandbox` resource entry (`resources: [{"type": "sandbox", "limits": {"cpu": "<cpus>", "memory": "<memory>"}}]`, plus `{"type": "docker"}` when a Docker Compose file is present) and applied as container limits on the eval `Sandbox` pod.

## Execution Phases

`run-task.sh` supports execution phases selected via the second positional argument:

```bash
examples/terminal-bench/run-task.sh <task-name> [oracle|prepare|verify|agent] [workdir]
```

- **`prepare`**: Fetches the task repository at the pinned commit, creates log directories, and writes the task's prompt to `${OUT_DIRECTORY}/instruction.md` (default `/out/instruction.md`). Neither the reference solution nor the verifier tests are installed in the sandbox during prepare, ensuring `/solution` and `/tests` are not present while the agent is running. Exits 0 on success; on failure writes a failing `/out/results.json` and exits non-zero. Safe to run once per sandbox during startup for model-driven evaluation.
- **`verify`**: Obtains the verifier tests at the pinned commit immediately before running them, discarding anything the agent may have created under `${TESTS_DIRECTORY}` beforehand and clearing stale reward/results files (`/logs/verifier/reward.json`, `/logs/verifier/reward.txt`, `/out/reward.json`, `/out/reward.txt`, `/out/results.json`) so planted verifiers or rewards cannot succeed. Executes `${TESTS_DIRECTORY}/test.sh` and relies on `eval-runner` native Harbor reward ingestion to read `/logs/verifier/reward.json` or `/logs/verifier/reward.txt` (or `/out/reward.{json,txt}`) directly into Inspect AI JSON (`version: 2`). Writes a failing fallback `/out/results.json` only if the verifier writes no reward file (or if `prepare`/fetch fails). Fails clearly if `prepare` has not been run.
- **`oracle`**: The default phase. Runs the full one-shot evaluation pipeline (`prepare`, installs and runs the reference solution at `${SOLUTION_DIRECTORY}/solve.sh`, then `verify`).
- **`agent`**: Kept as an alias for `prepare` followed immediately by `verify` without installing or running the solution.

### Verifier Isolation Guarantee and Limits

During agent execution (between `prepare` and `verify`), neither the task's reference solution nor its verifier tests are present anywhere in the sandbox, ensuring an agent cannot inspect tests or expected answers beforehand, nor plant a fake verifier. When verification begins, `verify` discards whatever the agent created under `${TESTS_DIRECTORY}`, removes any stale or planted reward and `results.json` files, and obtains the genuine tests at the pinned commit.

Note the limit of this guarantee: the sandbox container currently has network egress, so a determined agent could fetch the public benchmark repository directly. Closing network egress is egress-policy work, not handled here.

## Pinned Commit and How to Bump It

The benchmark repository commit is pinned in `examples/terminal-bench/version.sh`:

```sh
PINNED_COMMIT="69671fbaac6d67a7ef0dfec016cc38a64ef7a77c"
```

To bump the benchmark version across both discovery and execution, update `PINNED_COMMIT` in `examples/terminal-bench/version.sh`.

## Curated Subset in Root `.evals/list`

The root `.evals/list` includes a curated subset of 4 lightweight tasks for dogfooding on development clusters:
- `terminal-bench/regex-log`
- `terminal-bench/fix-code-vulnerability`
- `terminal-bench/log-summary-date-ranges`
- `terminal-bench/polyglot-c-py`

Each entry carries `paths: ["examples/terminal-bench/**"]` so changes to this directory trigger evaluation.

## Running on a Cluster

### Oracle Mode

To evaluate the `terminal-bench/regex-log` task in oracle mode against this repository on your cluster, select `terminal-bench/regex-log/oracle` and specify a valid 7–64 character git commit hash for `spec.repo.commit`:

```yaml
apiVersion: evalrunner.gke-labs.dev/v1alpha1
kind: Run
metadata:
  name: terminal-bench-regex-log-run
  namespace: eval-runner
spec:
  repo:
    url: https://github.com/gke-labs/eval-runner.git
    commit: 0123456789abcdef0123456789abcdef01234567
  tasks:
  - terminal-bench/regex-log/oracle
```

Apply the Run manifest:

```bash
kubectl apply -f run.yaml
```

Inspect progress and outcomes using `kubectl`:

```bash
kubectl get run terminal-bench-regex-log-run -n eval-runner -o yaml
```

### Agent Mode

To run a task in agent mode where a model drives the sandbox, select the bare task ID (e.g. `terminal-bench/regex-log`) in `spec.tasks` and specify `spec.model`:

```yaml
apiVersion: evalrunner.gke-labs.dev/v1alpha1
kind: Run
metadata:
  name: terminal-bench-regex-log-agent-run
  namespace: eval-runner
spec:
  repo:
    url: https://github.com/gke-labs/eval-runner.git
    commit: 0123456789abcdef0123456789abcdef01234567
  model: mockllm/model
  tasks:
  - terminal-bench/regex-log
```

#### Task Selection

How a Run chooses between agent and oracle mode relies on existing task selection via `spec.tasks`:
- Listing `terminal-bench/<name>` runs the agent-mode entry.
- Listing `terminal-bench/<name>/oracle` runs the oracle entry.
- If `spec.tasks` is omitted, the Run executes all discovered tasks (both agent and oracle).

Running only one kind across the suite requires listing the desired task IDs explicitly in `spec.tasks`. A filtering switch (such as a glob pattern like `terminal-bench/*/oracle` or an execution mode selector on the Run) does not exist today.

#### Real Models vs Mock Model

- **Mock model**: In testing environments without a real model configured, the controller runs a deterministic mock/scripted model. Because real task instructions contain no scripted test commands, an agent driven by the mock model issues no commands and completes the loop cleanly; then the task's verifier runs and fails verification (score 0.0). Nothing pretends to be a model.
- **Real model**: To produce real evaluation results where an LLM solves the task, the controller must have a real model client configured (such as Gemini, Anthropic, or OpenAI via service portals and credentials). Real model client configuration is handled in the controller and is separate work.

## E2E Testing Notes

In `images/git-server/Dockerfile`, `sed` removes `terminal-bench` entries from the `docs-eval.git` fixture's `.evals/list` so existing comprehension and comparison tests remain focused solely on documentation tasks. The `terminal-bench.git` e2e test fixture repository duplicates `examples/terminal-bench/` at both the repository root (to serve `.evals/list` during discovery) and nested under `examples/terminal-bench/` (to match the task command path).
