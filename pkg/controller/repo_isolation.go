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
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"strings"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/discovery"
	"github.com/gke-labs/eval-runner/pkg/sandboxclient"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

const (
	detectContainerWorkdirCommand = `cd /proc/1/cwd 2>/dev/null && pwd -P`
	sandboxVerifyArchiveName      = ".eval-runner-verify.tar.gz"
	sandboxVerifyArchivePath      = discovery.SandboxWorkspaceRoot + "/" + sandboxVerifyArchiveName
)

var errStagedVerifyBundleMissing = errors.New("staged verification bundle not found")

type evalExecutionPhase int

const (
	evalPhasePrepare evalExecutionPhase = iota
	evalPhaseAgent
	evalPhaseVerify
	evalPhaseCommand
)

type repoIsolationError struct {
	transient bool
	err       error
}

func (e *repoIsolationError) Error() string { return e.err.Error() }
func (e *repoIsolationError) Unwrap() error { return e.err }

func effectiveRepoCheckoutMode(mode v1alpha1.ManifestRepoCheckoutMode) v1alpha1.ManifestRepoCheckoutMode {
	if mode == "" {
		return v1alpha1.RepoCheckoutAlways
	}
	return mode
}

func shouldCloneRepo(run *v1alpha1.Run, mode v1alpha1.ManifestRepoCheckoutMode) bool {
	if run == nil || run.Spec.Repo.URL == "" {
		return false
	}
	return effectiveRepoCheckoutMode(mode) != v1alpha1.RepoCheckoutNone
}

func needsAgentRepoIsolation(run *v1alpha1.Run, manifestEval v1alpha1.ManifestEval) bool {
	if run == nil || run.Spec.Repo.URL == "" || manifestEval.Agent == nil {
		return false
	}
	return effectiveRepoCheckoutMode(manifestEval.RepoCheckout) == v1alpha1.RepoCheckoutVerifyOnly
}

func detectContainerWorkingDir(ctx context.Context, sandboxClient sandboxclient.Client) string {
	if sandboxClient == nil {
		return discovery.SandboxWorkspaceRoot
	}
	result, err := executeSandboxWithTimeout(ctx, sandboxClient, sandboxclient.ProcessConfig{
		Command: []string{"/bin/sh", "-c", detectContainerWorkdirCommand},
	})
	if err != nil || result == nil || result.ExitCode != 0 {
		return discovery.SandboxWorkspaceRoot
	}
	detected := strings.TrimSpace(result.Stdout)
	if detected == "" || !path.IsAbs(detected) {
		return discovery.SandboxWorkspaceRoot
	}
	return path.Clean(detected)
}

func resolveSandboxWorkingDir(
	ctx context.Context,
	run *v1alpha1.Run,
	repoCheckout v1alpha1.ManifestRepoCheckoutMode,
	workdir string,
	phase evalExecutionPhase,
	sandboxClient sandboxclient.Client,
) string {
	trimmedWorkdir := strings.TrimSpace(workdir)
	if trimmedWorkdir != "" {
		if path.IsAbs(trimmedWorkdir) {
			return path.Clean(trimmedWorkdir)
		}
		cleaned := path.Clean(trimmedWorkdir)
		baseDirectory := discovery.SandboxWorkspaceRoot
		if shouldCloneRepo(run, repoCheckout) {
			baseDirectory = "repo"
		}
		if cleaned == "." {
			return baseDirectory
		}
		return path.Join(baseDirectory, cleaned)
	}

	repoPresent := shouldCloneRepo(run, repoCheckout)
	if phase == evalPhaseAgent && effectiveRepoCheckoutMode(repoCheckout) == v1alpha1.RepoCheckoutVerifyOnly {
		repoPresent = false
	}
	if repoPresent {
		return "repo"
	}
	return detectContainerWorkingDir(ctx, sandboxClient)
}

func (r *RunReconciler) verifyStagingRoot() string {
	if strings.TrimSpace(r.VerifyStagingDir) != "" {
		return r.VerifyStagingDir
	}
	return filepath.Join(os.TempDir(), "eval-runner-verify")
}

func stagingKeyHash(value string) string {
	sum := sha256.Sum256([]byte(value))
	return hex.EncodeToString(sum[:16])
}

func (r *RunReconciler) runVerifyStagingDir(runKey string) string {
	return filepath.Join(r.verifyStagingRoot(), stagingKeyHash(runKey))
}

func (r *RunReconciler) stagedVerifyFilePath(run *v1alpha1.Run, evalID string, attempt int, suffix string) string {
	runKey := run.Namespace + "/" + run.Name
	filename := fmt.Sprintf("%s-%d%s", stagingKeyHash(evalID), attempt, suffix)
	return filepath.Join(r.runVerifyStagingDir(runKey), filename)
}

func removePathBestEffort(targetPath string) {
	if err := os.Remove(targetPath); err != nil && !os.IsNotExist(err) {
		log.Log.V(1).Info("failed to remove staged verification file", "path", targetPath, "error", err)
	}
}

func (r *RunReconciler) cleanupRunVerifyStaging(runKey string) {
	stagingDir := r.runVerifyStagingDir(runKey)
	if err := os.RemoveAll(stagingDir); err != nil && !os.IsNotExist(err) {
		log.Log.V(1).Info("failed to remove run verify staging directory", "path", stagingDir, "error", err)
	}
}

func (r *RunReconciler) removeStagedVerifyFiles(run *v1alpha1.Run, evalID string, attempt int) {
	removePathBestEffort(r.stagedVerifyFilePath(run, evalID, attempt, ".tar.gz"))
	removePathBestEffort(r.stagedVerifyFilePath(run, evalID, attempt, ".instruction"))
}

func (r *RunReconciler) removeStagedInstructionFile(run *v1alpha1.Run, evalID string, attempt int) {
	removePathBestEffort(r.stagedVerifyFilePath(run, evalID, attempt, ".instruction"))
}

func (r *RunReconciler) loadStagedInstruction(run *v1alpha1.Run, evalID string, attempt int) (string, bool, error) {
	bundlePath := r.stagedVerifyFilePath(run, evalID, attempt, ".tar.gz")
	if _, err := os.Stat(bundlePath); err != nil {
		if os.IsNotExist(err) {
			return "", false, nil
		}
		return "", false, fmt.Errorf("stat staged verification bundle: %w", err)
	}
	data, err := os.ReadFile(r.stagedVerifyFilePath(run, evalID, attempt, ".instruction"))
	if err != nil {
		if os.IsNotExist(err) {
			return "", false, nil
		}
		return "", false, fmt.Errorf("read staged agent instruction: %w", err)
	}
	return string(data), true, nil
}

func writeFileAtomically(targetPath string, data []byte) error {
	if err := os.MkdirAll(filepath.Dir(targetPath), 0o700); err != nil {
		return err
	}
	tempFile, err := os.CreateTemp(filepath.Dir(targetPath), ".stage-*")
	if err != nil {
		return err
	}
	tempPath := tempFile.Name()
	if _, err := tempFile.Write(data); err != nil {
		return errors.Join(err, tempFile.Close(), os.Remove(tempPath))
	}
	if err := tempFile.Close(); err != nil {
		return errors.Join(err, os.Remove(tempPath))
	}
	if err := os.Rename(tempPath, targetPath); err != nil {
		return errors.Join(err, os.Remove(tempPath))
	}
	return nil
}

func buildVerifyTarCommand(verifyPaths []string) []string {
	// tar without -h records symlinks without dereferencing, preventing cyclic symlink traversal.
	command := []string{"tar", "-czf", sandboxVerifyArchivePath, "--exclude=.git", "-C", discovery.SandboxRepoDirectory}
	if len(verifyPaths) == 0 {
		return append(command, ".")
	}
	for _, rawPath := range verifyPaths {
		command = append(command, path.Clean(rawPath))
	}
	return command
}

func (r *RunReconciler) stageAndIsolateRepoForAgent(
	ctx context.Context,
	run *v1alpha1.Run,
	evalStatus v1alpha1.EvalStatus,
	manifestEval v1alpha1.ManifestEval,
	sandboxClient sandboxclient.Client,
	instruction string,
) error {
	stageContext, stageCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.executionStepTimeout())
	defer stageCancel()

	tarResult, tarErr := executeSandboxWithTimeout(stageContext, sandboxClient, sandboxclient.ProcessConfig{
		Command: buildVerifyTarCommand(manifestEval.VerifyPaths),
	})
	if tarErr != nil {
		return &repoIsolationError{transient: true, err: fmt.Errorf("archive verification files: %w", tarErr)}
	}
	if tarResult != nil && tarResult.ExitCode != 0 {
		return fmt.Errorf("archive verification files failed (exit %d): %s", tarResult.ExitCode, strings.TrimSpace(tarResult.Stderr))
	}

	bundle, readErr := readFileWithTimeout(stageContext, sandboxClient, sandboxVerifyArchiveName)
	if readErr != nil {
		var limitErr *discovery.LimitError
		if errors.As(readErr, &limitErr) {
			return fmt.Errorf("verification archive exceeds limit (%d bytes); specify verifyPaths to stage only the files needed for verification", limitErr.Limit)
		}
		return &repoIsolationError{transient: true, err: fmt.Errorf("read staged verification archive: %w", readErr)}
	}

	bundlePath := r.stagedVerifyFilePath(run, evalStatus.ID, evalStatus.Restarts, ".tar.gz")
	instructionPath := r.stagedVerifyFilePath(run, evalStatus.ID, evalStatus.Restarts, ".instruction")
	if err := writeFileAtomically(bundlePath, bundle); err != nil {
		return fmt.Errorf("save staged verification archive: %w", err)
	}
	if err := writeFileAtomically(instructionPath, []byte(instruction)); err != nil {
		removePathBestEffort(bundlePath)
		return fmt.Errorf("save staged agent instruction: %w", err)
	}

	return removeSandboxRepoNonFollowing(stageContext, sandboxClient)
}

func removeSandboxRepoNonFollowing(ctx context.Context, sandboxClient sandboxclient.Client) error {
	// Use rm -rf (which never follows target symlinks) rather than sandboxd REST DELETE
	// so an adversarial symlink at SandboxRepoDirectory cannot wipe SandboxOutDirectory or fail with HTTP 403.
	result, err := executeSandboxWithTimeout(ctx, sandboxClient, sandboxclient.ProcessConfig{
		Command: []string{"rm", "-rf", "--", discovery.SandboxRepoDirectory, sandboxVerifyArchivePath},
	})
	if err != nil {
		return &repoIsolationError{transient: true, err: fmt.Errorf("remove %s: %w", discovery.SandboxRepoDirectory, err)}
	}
	if result != nil && result.ExitCode != 0 {
		return fmt.Errorf("remove %s failed (exit %d): %s", discovery.SandboxRepoDirectory, result.ExitCode, strings.TrimSpace(result.Stderr))
	}
	return nil
}

func (r *RunReconciler) restoreStagedRepoForVerify(
	ctx context.Context,
	run *v1alpha1.Run,
	evalStatus v1alpha1.EvalStatus,
	sandboxClient sandboxclient.Client,
) error {
	bundlePath := r.stagedVerifyFilePath(run, evalStatus.ID, evalStatus.Restarts, ".tar.gz")
	bundle, err := os.ReadFile(bundlePath)
	if err != nil {
		if os.IsNotExist(err) {
			return errStagedVerifyBundleMissing
		}
		return fmt.Errorf("read staged verification archive: %w", err)
	}

	restoreContext, restoreCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.executionStepTimeout())
	defer restoreCancel()

	if err := removeSandboxRepoNonFollowing(restoreContext, sandboxClient); err != nil {
		return err
	}
	mkdirResult, mkdirErr := executeSandboxWithTimeout(restoreContext, sandboxClient, sandboxclient.ProcessConfig{
		Command: []string{"mkdir", "-p", discovery.SandboxRepoDirectory},
	})
	if mkdirErr != nil {
		return &repoIsolationError{transient: true, err: fmt.Errorf("recreate %s: %w", discovery.SandboxRepoDirectory, mkdirErr)}
	}
	if mkdirResult != nil && mkdirResult.ExitCode != 0 {
		return fmt.Errorf("recreate %s failed (exit %d): %s", discovery.SandboxRepoDirectory, mkdirResult.ExitCode, strings.TrimSpace(mkdirResult.Stderr))
	}

	if writeErr := sandboxClient.WriteFile(restoreContext, sandboxVerifyArchiveName, bundle, 0o600); writeErr != nil {
		return &repoIsolationError{transient: true, err: fmt.Errorf("upload verification archive: %w", writeErr)}
	}

	extractResult, extractErr := executeSandboxWithTimeout(restoreContext, sandboxClient, sandboxclient.ProcessConfig{
		Command: []string{"/bin/sh", "-c", `tar -xzf "$1" -C "$2" && rm -f -- "$1"`, "_", sandboxVerifyArchivePath, discovery.SandboxRepoDirectory},
	})
	if extractErr != nil {
		return &repoIsolationError{transient: true, err: fmt.Errorf("extract verification archive: %w", extractErr)}
	}
	if extractResult != nil && extractResult.ExitCode != 0 {
		return fmt.Errorf("extract verification archive failed (exit %d): %s", extractResult.ExitCode, strings.TrimSpace(extractResult.Stderr))
	}

	r.removeStagedVerifyFiles(run, evalStatus.ID, evalStatus.Restarts)
	return nil
}
