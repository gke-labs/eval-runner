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
	"path"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	"github.com/gke-labs/eval-runner/pkg/sandboxclient"
	corev1 "k8s.io/api/core/v1"
	sandboxv1beta1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

const (
	taskLogsSandboxDirectory    = "/out/logs"
	taskLogsReadPathPrefix      = "/out/logs"
	taskArtifactStoragePrefix   = "logs-"
	defaultMaxTaskArtifacts     = 20
	defaultMaxTaskArtifactBytes = 2 * 1024 * 1024 // 2 MiB
	maxTaskArtifactNameLength   = 200
	defaultTaskArtifactTimeout  = 15 * time.Second
)

// listTaskLogFilesScript prints basenames of regular, non-symlink, non-hidden
// files directly inside the given directory. Missing or symlinked directories
// exit cleanly with no output.
const listTaskLogFilesScript = `directory="$1"
[ -d "$directory" ] && [ ! -L "$directory" ] || exit 0
for entry in "$directory"/*; do
	[ -e "$entry" ] || continue
	[ -L "$entry" ] && continue
	[ -f "$entry" ] || continue
	printf '%s\n' "${entry##*/}"
done
`

var safeTaskArtifactNamePattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]*$`)

func listTaskLogFilesCommand() []string {
	return []string{"/bin/sh", "-c", listTaskLogFilesScript, "_", taskLogsSandboxDirectory}
}

func isSafeTaskArtifactName(name string) bool {
	if name == "" || len(name) > maxTaskArtifactNameLength {
		return false
	}
	if strings.Contains(name, "..") {
		return false
	}
	if !safeTaskArtifactNamePattern.MatchString(name) {
		return false
	}
	return artifacts.ValidateSafeComponent("filename", taskArtifactStoragePrefix+name) == nil
}

func parseTaskLogFileNames(stdout string, maxFiles int) (validNames []string, rejectedNames []string, truncatedCount int) {
	if strings.TrimSpace(stdout) == "" {
		return nil, nil, 0
	}
	seen := make(map[string]struct{})
	for _, rawLine := range strings.Split(stdout, "\n") {
		name := strings.TrimSuffix(rawLine, "\r")
		if name == "" {
			continue
		}
		if !isSafeTaskArtifactName(name) {
			rejectedNames = append(rejectedNames, name)
			continue
		}
		if _, exists := seen[name]; exists {
			continue
		}
		seen[name] = struct{}{}
		validNames = append(validNames, name)
	}
	sort.Strings(validNames)
	if maxFiles > 0 && len(validNames) > maxFiles {
		truncatedCount = len(validNames) - maxFiles
		validNames = validNames[:maxFiles]
	}
	return validNames, rejectedNames, truncatedCount
}

func (r *RunReconciler) taskArtifactStepTimeout() time.Duration {
	stepTimeout := r.executionStepTimeout()
	if stepTimeout > 0 && stepTimeout < defaultTaskArtifactTimeout {
		return stepTimeout
	}
	return defaultTaskArtifactTimeout
}

func (r *RunReconciler) maxTaskArtifactBytes() int64 {
	limit := int64(defaultMaxTaskArtifactBytes)
	r.cfgMu.RLock()
	configuredLimit := r.Config.ArtifactMaxUploadBytes
	r.cfgMu.RUnlock()
	if configuredLimit > 0 && configuredLimit < limit {
		limit = configuredLimit
	}
	return limit
}

func (r *RunReconciler) captureTaskExtraArtifacts(
	ctx context.Context,
	run *v1alpha1.Run,
	taskID string,
	sandboxClient sandboxclient.Client,
) []v1alpha1.EvalArtifact {
	if sandboxClient == nil || ctx.Err() != nil || r.isExecutionDeadlineExceeded(run.Status.ExecutionDeadline) {
		return nil
	}

	logger := log.FromContext(ctx).WithValues("task", taskID, "run", run.Name)
	stepTimeout := r.taskArtifactStepTimeout()

	listContext, listCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, stepTimeout)
	listResult, listError := executeSandboxWithTimeout(listContext, sandboxClient, sandboxclient.ProcessConfig{
		Command: listTaskLogFilesCommand(),
	})
	listCancel()
	if listError != nil {
		logger.V(1).Info("Failed to list extra task logs", "directory", taskLogsSandboxDirectory, "error", listError)
		return nil
	}
	if listResult == nil || listResult.ExitCode != 0 {
		exitCode := 0
		if listResult != nil {
			exitCode = listResult.ExitCode
		}
		logger.V(1).Info("Listing extra task logs exited non-zero", "directory", taskLogsSandboxDirectory, "exitCode", exitCode)
		return nil
	}

	fileNames, rejectedNames, truncatedCount := parseTaskLogFileNames(listResult.Stdout, defaultMaxTaskArtifacts)
	if len(rejectedNames) > 0 {
		logger.Info("Skipped unsafe extra task log filenames", "count", len(rejectedNames), "rejected", rejectedNames)
	}
	if truncatedCount > 0 {
		logger.Info("Capped extra task log capture at maximum file count", "limit", defaultMaxTaskArtifacts, "skipped", truncatedCount)
	}
	if len(fileNames) == 0 {
		return nil
	}

	sink := r.artifactSink()
	maxFileBytes := r.maxTaskArtifactBytes()
	metadata := artifacts.RunMetadata{
		RunName:      run.Name,
		RunNamespace: run.Namespace,
		EvalID:       taskID,
		Commit:       run.Spec.Repo.Commit,
	}

	var capturedArtifacts []v1alpha1.EvalArtifact
	for _, fileName := range fileNames {
		if ctx.Err() != nil || r.isExecutionDeadlineExceeded(run.Status.ExecutionDeadline) {
			break
		}

		readContext, readCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, stepTimeout)
		data, readError := readFileWithTimeout(readContext, sandboxClient, path.Join(taskLogsReadPathPrefix, fileName))
		readCancel()
		if readError != nil {
			logger.Info("Skipping unreadable extra task log", "file", fileName, "error", readError)
			continue
		}
		if int64(len(data)) > maxFileBytes {
			logger.Info("Skipping oversized extra task log", "file", fileName, "sizeBytes", len(data), "limitBytes", maxFileBytes)
			continue
		}

		storedFilename := taskArtifactStoragePrefix + fileName
		sinkContext, sinkCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.artifactSinkTimeout())
		storedPath, storeError := artifacts.StoreEvalFileWithTimeout(sinkContext, sink, metadata, storedFilename, data)
		sinkCancel()
		if storeError != nil {
			logger.Error(storeError, "Failed to store extra task log", "file", fileName, "storedFilename", storedFilename)
			continue
		}
		if storedPath == "" {
			continue
		}

		capturedArtifacts = append(capturedArtifacts, v1alpha1.EvalArtifact{
			Name:      fileName,
			Path:      storedPath,
			SizeBytes: int64(len(data)),
		})
	}

	if len(capturedArtifacts) == 0 {
		return nil
	}
	return capturedArtifacts
}

func (r *RunReconciler) captureTaskExtraArtifactsFromSandbox(
	ctx context.Context,
	run *v1alpha1.Run,
	taskID string,
	sandbox *sandboxv1beta1.Sandbox,
	pod *corev1.Pod,
) []v1alpha1.EvalArtifact {
	if sandbox == nil || pod == nil || ctx.Err() != nil || r.isExecutionDeadlineExceeded(run.Status.ExecutionDeadline) {
		return nil
	}

	logger := log.FromContext(ctx).WithValues("task", taskID, "run", run.Name)
	clientContext, clientCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.taskArtifactStepTimeout())
	sandboxClient, err := r.newTaskSandboxClient(clientContext, run, taskID, sandbox, pod)
	clientCancel()
	if err != nil {
		logger.V(1).Info("Failed to connect to task sandbox for extra log capture", "error", err)
		return nil
	}
	defer func() {
		if closeError := sandboxClient.Close(); closeError != nil {
			logger.Error(closeError, "Failed to close sandbox client after extra log capture")
		}
	}()

	return r.captureTaskExtraArtifacts(ctx, run, taskID, sandboxClient)
}
