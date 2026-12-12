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

package discovery

import (
	"encoding/json"
	"fmt"
	"maps"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/affinity"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/util/validation"
)

var (
	validCohortRegex      = regexp.MustCompile(`^[a-zA-Z0-9]([-_a-zA-Z0-9.]*[a-zA-Z0-9])?$`)
	validBuildArgKeyRegex = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

	maxEvalResourceLimits = map[corev1.ResourceName]struct {
		capQuantity resource.Quantity
		capString   string
	}{
		corev1.ResourceCPU:    {capQuantity: resource.MustParse(v1alpha1.MaxEvalCPULimit), capString: v1alpha1.MaxEvalCPULimit},
		corev1.ResourceMemory: {capQuantity: resource.MustParse(v1alpha1.MaxEvalMemoryLimit), capString: v1alpha1.MaxEvalMemoryLimit},
	}
)

const (
	// MaxManifestBytes is the maximum allowed size of a manifest JSON file (1 MiB).
	MaxManifestBytes int64 = 1 * 1024 * 1024

	// DiscoveryManifestWorkspaceDir is the directory in the sandbox pod where discovery writes the manifest.
	DiscoveryManifestWorkspaceDir = SandboxOutDirectory

	// DiscoveryManifestFilename is the filename of the discovered manifest JSON.
	DiscoveryManifestFilename = "manifest.json"

	// DiscoveryManifestWritePath is the absolute path inside the sandbox where discovery writes manifest.json.
	// The discovery step executes: mkdir -p /var/lib/eval-runner/out && ./.evals/list > /var/lib/eval-runner/out/manifest.json
	DiscoveryManifestWritePath = SandboxOutDirectory + "/" + DiscoveryManifestFilename

	// DiscoveryManifestReadPath is the relative path from sandboxd's root-dir (/var/lib/eval-runner) used by REST ReadFile.
	// Since sandboxd runs with --root-dir=/var/lib/eval-runner, requesting /out/manifest.json resolves to /var/lib/eval-runner/out/manifest.json.
	DiscoveryManifestReadPath = "/out/manifest.json"

	// DiscoveryCommand is the shell command used to discover evals and write the manifest file.
	DiscoveryCommand = "mkdir -p " + SandboxOutDirectory + " && ./.evals/list > " + DiscoveryManifestWritePath
)

// ParseManifest unmarshals raw JSON bytes into a Manifest and normalizes any evalSets.
func ParseManifest(data []byte) (*v1alpha1.Manifest, error) {
	var manifest v1alpha1.Manifest
	if err := json.Unmarshal(data, &manifest); err != nil {
		return nil, fmt.Errorf("failed to parse manifest JSON: %w", err)
	}
	NormalizeManifest(&manifest)
	return &manifest, nil
}

// NormalizeManifest applies evalSet defaults to nested evals and flattens them into
// manifest.Evals, clearing each evalSet's nested Evals slice so repeated calls and
// JSON round-trips are idempotent. Nested evals that explicitly specify a conflicting
// EvalSet name are left un-flattened so ValidateManifest can report the mismatch.
func NormalizeManifest(manifest *v1alpha1.Manifest) {
	if manifest == nil || len(manifest.EvalSets) == 0 {
		return
	}

	for i := range manifest.EvalSets {
		evalSet := &manifest.EvalSets[i]
		if len(evalSet.Evals) == 0 {
			continue
		}

		var remainingEvals []v1alpha1.ManifestEval
		for _, nestedEval := range evalSet.Evals {
			if nestedEval.EvalSet != "" && nestedEval.EvalSet != evalSet.Name {
				remainingEvals = append(remainingEvals, nestedEval)
				continue
			}
			applyEvalSetDefaults(&nestedEval, *evalSet)
			manifest.Evals = append(manifest.Evals, nestedEval)
		}
		evalSet.Evals = remainingEvals
	}
}

func applyEvalSetDefaults(eval *v1alpha1.ManifestEval, evalSet v1alpha1.ManifestEvalSet) {
	if strings.TrimSpace(eval.Image) == "" && eval.ImageBuild == nil {
		if evalSet.Image != "" {
			eval.Image = evalSet.Image
		} else if evalSet.ImageBuild != nil {
			eval.ImageBuild = evalSet.ImageBuild.DeepCopy()
		}
	}
	if eval.Workdir == "" {
		eval.Workdir = evalSet.Workdir
	}
	if eval.RepoCheckout == "" {
		eval.RepoCheckout = evalSet.RepoCheckout
	}
	if len(eval.VerifyPaths) == 0 && len(evalSet.VerifyPaths) > 0 && eval.Agent != nil && eval.RepoCheckout == v1alpha1.RepoCheckoutVerifyOnly {
		eval.VerifyPaths = slices.Clone(evalSet.VerifyPaths)
	}
	if eval.Cohort == "" {
		eval.Cohort = evalSet.Cohort
	}
	if eval.Prebuild == "" {
		eval.Prebuild = evalSet.Prebuild
	}
	if len(eval.Resources) == 0 && len(evalSet.Resources) > 0 {
		copiedResources := make([]v1alpha1.ManifestResource, len(evalSet.Resources))
		for i := range evalSet.Resources {
			evalSet.Resources[i].DeepCopyInto(&copiedResources[i])
		}
		eval.Resources = copiedResources
	}
	if len(eval.Images) == 0 && len(evalSet.Images) > 0 {
		eval.Images = slices.Clone(evalSet.Images)
	}
	if len(eval.Paths) == 0 && len(evalSet.Paths) > 0 {
		eval.Paths = slices.Clone(evalSet.Paths)
	}
	eval.EvalSet = evalSet.Name
}

// ValidateManifest validates the discovered manifest:
// - Manifest must not be nil
// - Images (if present) must have unique valid names and valid build specs
// - Prebuilds (if present) must have valid DNS-1123 label names, non-blank image, non-empty command, timeoutSeconds >= 0, valid paths, and valid resources
// - EvalSets (if present) must have unique valid DNS-1123 label names, at least one eval, valid image/imageBuild/imageBuilds/images/prebuild/resources/workdir/paths/cohort, valid setup/reset commands and timeouts, and no conflicting nested evalSet names
// - evals (across top-level evals and evalSets) must not be empty and must not exceed MaxEvals
// - Each eval must have a non-empty, unique ID
// - Each eval must have a non-empty Spec that does not start with '-'
// - Each eval's EvalSet (if set) must reference an existing evalSet in Manifest.EvalSets
// - Each eval's Workdir (if set) must be relative and not contain '..'
// - Each eval specifying command requires a non-blank image or imageBuild
// - Each eval specifying sandbox resource requires a non-blank image or imageBuild
// - Each eval specifying gcp-project or gke-cluster resource must not set limits (limits are only valid on sandbox, docker, or kind-cluster)
// - Each eval's Prebuild (if set) must reference an existing key in Manifest.Prebuilds
func ValidateManifest(m *v1alpha1.Manifest) error {
	if m == nil {
		return fmt.Errorf("manifest cannot be nil")
	}

	declaredImages, err := validateManifestImages("images", m.Images)
	if err != nil {
		return err
	}

	if err := validateManifestPrebuilds(m.Prebuilds); err != nil {
		return err
	}

	seenEvalSets, evalSetImagesByName, err := validateManifestEvalSets(m.EvalSets, m.Prebuilds, declaredImages)
	if err != nil {
		return err
	}

	NormalizeManifest(m)

	if len(m.Evals) == 0 {
		if len(m.EvalSets) > 0 {
			return fmt.Errorf("evalSet %q contains no evals", m.EvalSets[0].Name)
		}
		return fmt.Errorf("manifest contains no evals")
	}

	if len(m.Evals) > MaxEvals {
		return fmt.Errorf("manifest contains %d evals, exceeding maximum allowed (%d)", len(m.Evals), MaxEvals)
	}

	seenIDs := make(map[string]struct{}, len(m.Evals))
	evalCountBySet := make(map[string]int, len(m.EvalSets))
	for i, eval := range m.Evals {
		id := strings.TrimSpace(eval.ID)
		if id == "" {
			return fmt.Errorf("eval at index %d has empty id", i)
		}
		if _, exists := seenIDs[id]; exists {
			return fmt.Errorf("duplicate eval id %q at index %d", id, i)
		}
		seenIDs[id] = struct{}{}

		spec := strings.TrimSpace(eval.Spec)
		if spec == "" {
			return fmt.Errorf("eval %q has empty spec", id)
		}
		if strings.HasPrefix(spec, "-") {
			return fmt.Errorf("eval %q has invalid spec %q: must not start with '-'", id, eval.Spec)
		}

		if eval.EvalSet != "" {
			if _, exists := seenEvalSets[eval.EvalSet]; !exists {
				return fmt.Errorf("eval %q references undefined evalSet %q", id, eval.EvalSet)
			}
			evalCountBySet[eval.EvalSet]++
		}

		hasImage := strings.TrimSpace(eval.Image) != ""
		hasImageBuild := eval.ImageBuild != nil
		if hasImage && hasImageBuild {
			return fmt.Errorf("eval %q specifies both image and imageBuild: only one may be set", id)
		}
		if hasImageBuild {
			if err := ValidateManifestImageBuild(fmt.Sprintf("eval %q imageBuild", id), *eval.ImageBuild); err != nil {
				return err
			}
		}

		evalDeclaredImages, err := validateManifestImages(fmt.Sprintf("eval %q imageBuilds", id), eval.ImageBuilds)
		if err != nil {
			return err
		}

		if len(eval.Command) > 0 && !hasImage && !hasImageBuild {
			return fmt.Errorf("eval %q specifies command without image: command requires a non-blank image or imageBuild", id)
		}

		hasSandbox := hasSandboxResource(eval.Resources)
		for _, manifestResource := range eval.Resources {
			if manifestResource.Type == v1alpha1.ResourceTypeSandbox && !hasImage && !hasImageBuild {
				return fmt.Errorf("eval %q specifies sandbox resource without image: sandbox resource requires a non-blank image or imageBuild", id)
			}
			if (manifestResource.Type == v1alpha1.ResourceTypeGCPProject || manifestResource.Type == v1alpha1.ResourceTypeGKECluster) && len(manifestResource.Limits) > 0 {
				return fmt.Errorf("eval %q has invalid limits %v on %s resource: limits are only valid on sandbox, docker, or kind-cluster resources", id, manifestResource.Limits, manifestResource.Type)
			}
		}

		if err := validateRepoCheckoutMode(fmt.Sprintf("eval %q", id), eval.RepoCheckout, hasSandbox, eval.Agent != nil); err != nil {
			return err
		}

		if err := validateVerifyPaths(fmt.Sprintf("eval %q", id), eval.VerifyPaths, eval.RepoCheckout, eval.Agent != nil); err != nil {
			return err
		}

		if err := validateWorkdir(fmt.Sprintf("eval %q", id), eval.Workdir, hasSandbox, eval.RepoCheckout); err != nil {
			return err
		}

		if err := validatePathPatterns(fmt.Sprintf("eval %q", id), eval.Paths); err != nil {
			return err
		}

		if eval.Prebuild != "" {
			if _, exists := m.Prebuilds[eval.Prebuild]; !exists {
				return fmt.Errorf("eval %q references undefined prebuild %q", id, eval.Prebuild)
			}
		}

		if err := validateImageReferences(
			fmt.Sprintf("eval %q", id),
			eval.Images,
			evalDeclaredImages,
			evalSetImagesByName[eval.EvalSet],
			declaredImages,
		); err != nil {
			return err
		}

		if eval.Cohort == "" {
			m.Evals[i].Cohort = v1alpha1.DefaultCohort
		} else if err := validateCohort(fmt.Sprintf("eval %q", id), eval.Cohort); err != nil {
			return err
		}
	}

	for _, evalSet := range m.EvalSets {
		if evalCountBySet[evalSet.Name] == 0 {
			return fmt.Errorf("evalSet %q contains no evals", evalSet.Name)
		}
	}

	return nil
}

func validateManifestEvalSets(
	evalSets []v1alpha1.ManifestEvalSet,
	prebuilds map[string]v1alpha1.ManifestPrebuild,
	declaredImages map[string]v1alpha1.ManifestImage,
) (map[string]struct{}, map[string]map[string]v1alpha1.ManifestImage, error) {
	seenEvalSets := make(map[string]struct{}, len(evalSets))
	evalSetImagesByName := make(map[string]map[string]v1alpha1.ManifestImage, len(evalSets))
	for i, evalSet := range evalSets {
		if validationErrors := validation.IsDNS1123Label(evalSet.Name); len(validationErrors) > 0 {
			return nil, nil, fmt.Errorf("evalSet at index %d has invalid name %q: %s", i, evalSet.Name, strings.Join(validationErrors, "; "))
		}
		if _, exists := seenEvalSets[evalSet.Name]; exists {
			return nil, nil, fmt.Errorf("duplicate evalSet name %q at index %d", evalSet.Name, i)
		}
		seenEvalSets[evalSet.Name] = struct{}{}

		subject := fmt.Sprintf("evalSet %q", evalSet.Name)
		hasImage := strings.TrimSpace(evalSet.Image) != ""
		hasImageBuild := evalSet.ImageBuild != nil
		if hasImage && hasImageBuild {
			return nil, nil, fmt.Errorf("%s specifies both image and imageBuild: only one may be set", subject)
		}
		if hasImageBuild {
			if err := ValidateManifestImageBuild(subject+" imageBuild", *evalSet.ImageBuild); err != nil {
				return nil, nil, err
			}
		}
		evalSetDeclaredImages, err := validateManifestImages(subject+" imageBuilds", evalSet.ImageBuilds)
		if err != nil {
			return nil, nil, err
		}
		evalSetImagesByName[evalSet.Name] = evalSetDeclaredImages

		evalSetHasSandbox := hasSandboxResource(evalSet.Resources)
		evalSetAllowSandboxFeatures := evalSetHasSandbox || (len(evalSet.Resources) == 0 && len(evalSet.Evals) > 0)
		if err := validateRepoCheckoutMode(subject, evalSet.RepoCheckout, evalSetAllowSandboxFeatures, true); err != nil {
			return nil, nil, err
		}
		if err := validateVerifyPaths(subject, evalSet.VerifyPaths, evalSet.RepoCheckout, true); err != nil {
			return nil, nil, err
		}
		if err := validateWorkdir(subject, evalSet.Workdir, evalSetAllowSandboxFeatures, evalSet.RepoCheckout); err != nil {
			return nil, nil, err
		}
		if err := validatePathPatterns(subject, evalSet.Paths); err != nil {
			return nil, nil, err
		}
		if evalSet.Cohort != "" {
			if err := validateCohort(subject, evalSet.Cohort); err != nil {
				return nil, nil, err
			}
		}
		if evalSet.Prebuild != "" {
			if _, exists := prebuilds[evalSet.Prebuild]; !exists {
				return nil, nil, fmt.Errorf("evalSet %q references undefined prebuild %q", evalSet.Name, evalSet.Prebuild)
			}
		}
		if err := validateImageReferences(subject, evalSet.Images, evalSetDeclaredImages, declaredImages); err != nil {
			return nil, nil, err
		}
		if err := ValidateEvalSetResources(evalSet); err != nil {
			return nil, nil, err
		}
		if len(evalSet.SetupCommand) > 0 {
			if strings.TrimSpace(evalSet.SetupCommand[0]) == "" {
				return nil, nil, fmt.Errorf("evalSet %q has invalid setupCommand: executable must be non-blank", evalSet.Name)
			}
			if !hasImage && !hasImageBuild {
				return nil, nil, fmt.Errorf("evalSet %q specifies setupCommand without image: setupCommand requires a non-blank image or imageBuild", evalSet.Name)
			}
		}
		if evalSet.SetupTimeoutSeconds != nil {
			if *evalSet.SetupTimeoutSeconds < v1alpha1.MinEvalTimeoutSeconds || *evalSet.SetupTimeoutSeconds > v1alpha1.MaxEvalTimeoutSeconds {
				return nil, nil, fmt.Errorf("evalSet %q has invalid setupTimeoutSeconds %d: must be between %d and %d", evalSet.Name, *evalSet.SetupTimeoutSeconds, v1alpha1.MinEvalTimeoutSeconds, v1alpha1.MaxEvalTimeoutSeconds)
			}
		}
		if len(evalSet.ResetCommand) > 0 {
			if strings.TrimSpace(evalSet.ResetCommand[0]) == "" {
				return nil, nil, fmt.Errorf("evalSet %q has invalid resetCommand: executable must be non-blank", evalSet.Name)
			}
			if !hasImage && !hasImageBuild {
				return nil, nil, fmt.Errorf("evalSet %q specifies resetCommand without image: resetCommand requires a non-blank image or imageBuild", evalSet.Name)
			}
		}
		if evalSet.ResetTimeoutSeconds != nil {
			if *evalSet.ResetTimeoutSeconds < v1alpha1.MinEvalTimeoutSeconds || *evalSet.ResetTimeoutSeconds > v1alpha1.MaxEvalTimeoutSeconds {
				return nil, nil, fmt.Errorf("evalSet %q has invalid resetTimeoutSeconds %d: must be between %d and %d", evalSet.Name, *evalSet.ResetTimeoutSeconds, v1alpha1.MinEvalTimeoutSeconds, v1alpha1.MaxEvalTimeoutSeconds)
			}
		}
		if evalSet.MaxSandboxes != nil && *evalSet.MaxSandboxes < 1 {
			return nil, nil, fmt.Errorf("evalSet %q has invalid maxSandboxes %d: must be >= 1", evalSet.Name, *evalSet.MaxSandboxes)
		}
		for _, nestedEval := range evalSet.Evals {
			if nestedEval.EvalSet != "" && nestedEval.EvalSet != evalSet.Name {
				return nil, nil, fmt.Errorf("eval %q in evalSet %q has mismatched evalSet %q", nestedEval.ID, evalSet.Name, nestedEval.EvalSet)
			}
		}
	}
	return seenEvalSets, evalSetImagesByName, nil
}

func hasSandboxResource(resources []v1alpha1.ManifestResource) bool {
	for _, manifestResource := range resources {
		if manifestResource.Type == v1alpha1.ResourceTypeSandbox {
			return true
		}
	}
	return false
}

func validateRepoCheckoutMode(subject string, mode v1alpha1.ManifestRepoCheckoutMode, allowNonDefault bool, allowVerifyOnly bool) error {
	switch mode {
	case "", v1alpha1.RepoCheckoutAlways:
		return nil
	case v1alpha1.RepoCheckoutNone:
		if !allowNonDefault {
			return fmt.Errorf("%s has invalid repoCheckout %q: requires a sandbox resource", subject, mode)
		}
		return nil
	case v1alpha1.RepoCheckoutVerifyOnly:
		if !allowNonDefault {
			return fmt.Errorf("%s has invalid repoCheckout %q: requires a sandbox resource", subject, mode)
		}
		if !allowVerifyOnly {
			return fmt.Errorf("%s has invalid repoCheckout %q: requires an agent configuration", subject, mode)
		}
		return nil
	default:
		return fmt.Errorf("%s has invalid repoCheckout %q: must be one of %q, %q, or %q", subject, mode, v1alpha1.RepoCheckoutAlways, v1alpha1.RepoCheckoutNone, v1alpha1.RepoCheckoutVerifyOnly)
	}
}

func validateVerifyPaths(subject string, verifyPaths []string, repoCheckout v1alpha1.ManifestRepoCheckoutMode, allowVerifyPaths bool) error {
	if len(verifyPaths) == 0 {
		return nil
	}
	if !allowVerifyPaths {
		return fmt.Errorf("%s specifies verifyPaths without agent: verifyPaths is only valid on agent evals", subject)
	}
	if repoCheckout != v1alpha1.RepoCheckoutVerifyOnly {
		return fmt.Errorf("%s specifies verifyPaths with repoCheckout %q: verifyPaths is only valid when repoCheckout is %q", subject, repoCheckout, v1alpha1.RepoCheckoutVerifyOnly)
	}
	seen := make(map[string]struct{}, len(verifyPaths))
	for _, rawPath := range verifyPaths {
		if err := validateRelativeRepoPath(subject+" verifyPaths entry", rawPath, false); err != nil {
			return err
		}
		cleanPath := path.Clean(rawPath)
		if cleanPath == ".git" || strings.HasPrefix(cleanPath, ".git/") {
			return fmt.Errorf("%s verifyPaths entry %q must not reference .git", subject, rawPath)
		}
		if _, duplicate := seen[cleanPath]; duplicate {
			return fmt.Errorf("%s has duplicate verifyPaths entry %q", subject, rawPath)
		}
		seen[cleanPath] = struct{}{}
	}
	return nil
}

func validateWorkdir(subject string, workdir string, allowAbsolute bool, repoCheckout v1alpha1.ManifestRepoCheckoutMode) error {
	if workdir == "" {
		return nil
	}
	if strings.TrimSpace(workdir) != workdir {
		return fmt.Errorf("%s has invalid workdir %q: must not have leading or trailing whitespace", subject, workdir)
	}
	for _, character := range workdir {
		if character < 0x20 || character == 0x7f {
			return fmt.Errorf("%s has invalid workdir %q: must not contain control characters", subject, workdir)
		}
	}
	if strings.Contains(workdir, "\\") {
		return fmt.Errorf("%s has invalid workdir %q: must use forward slashes", subject, workdir)
	}
	cleanWorkdir := filepath.Clean(workdir)
	if strings.HasPrefix(cleanWorkdir, "..") || cleanWorkdir == ".." || strings.Contains(workdir, "..") {
		if allowAbsolute {
			return fmt.Errorf("%s has invalid workdir %q: must not contain '..'", subject, workdir)
		}
		return fmt.Errorf("%s has invalid workdir %q: must be relative and not contain '..'", subject, workdir)
	}
	if filepath.IsAbs(workdir) {
		if !allowAbsolute {
			return fmt.Errorf("%s has invalid workdir %q: must be relative and not contain '..'", subject, workdir)
		}
		if repoCheckout == v1alpha1.RepoCheckoutNone || repoCheckout == v1alpha1.RepoCheckoutVerifyOnly {
			cleanedPosix := path.Clean(workdir)
			if cleanedPosix == SandboxRepoDirectory || strings.HasPrefix(cleanedPosix, SandboxRepoDirectory+"/") {
				return fmt.Errorf("%s has invalid workdir %q: must not target %s when repoCheckout is %q", subject, workdir, SandboxRepoDirectory, repoCheckout)
			}
		}
		return nil
	}
	if repoCheckout == v1alpha1.RepoCheckoutNone || repoCheckout == v1alpha1.RepoCheckoutVerifyOnly {
		return fmt.Errorf("%s has invalid workdir %q: must be an absolute path when repoCheckout is %q", subject, workdir, repoCheckout)
	}
	return nil
}

// ValidateManifestImageBuild validates a single ManifestImageBuild specification.
func ValidateManifestImageBuild(subject string, build v1alpha1.ManifestImageBuild) error {
	contextPath := strings.TrimSpace(build.Context)
	if contextPath == "" {
		return fmt.Errorf("%s has empty context", subject)
	}
	if err := validateRelativeRepoPath(subject+" context", build.Context, true); err != nil {
		return err
	}

	if build.Dockerfile != "" {
		if err := validateRelativeRepoPath(subject+" dockerfile", build.Dockerfile, false); err != nil {
			return err
		}
	}

	if build.Target != "" {
		if err := validateBuildFlagValue(subject, "target", build.Target); err != nil {
			return err
		}
	}

	if build.Platform != "" {
		if err := validateBuildFlagValue(subject, "platform", build.Platform); err != nil {
			return err
		}
	}

	if build.TimeoutSeconds < 0 {
		return fmt.Errorf("%s has invalid timeoutSeconds %d: must be >= 0", subject, build.TimeoutSeconds)
	}

	for key := range build.BuildArgs {
		if !validBuildArgKeyRegex.MatchString(key) {
			return fmt.Errorf("%s has invalid buildArg key %q", subject, key)
		}
	}

	return nil
}

// ValidateManifestImage validates a single named ManifestImage declaration.
func ValidateManifestImage(image v1alpha1.ManifestImage) error {
	name := strings.TrimSpace(image.Name)
	if name == "" {
		return fmt.Errorf("image has empty name")
	}
	if name != image.Name || containsWhitespaceOrControl(name) {
		return fmt.Errorf("image %q has invalid name: must not contain whitespace or control characters", image.Name)
	}
	if strings.HasPrefix(name, "-") || strings.Contains(name, "@") {
		return fmt.Errorf("image %q has invalid name: must not start with '-' or contain '@'", image.Name)
	}
	return ValidateManifestImageBuild(fmt.Sprintf("image %q", name), image.ManifestImageBuild)
}

func validateBuildFlagValue(subject, fieldName, rawValue string) error {
	if strings.TrimSpace(rawValue) != rawValue || containsWhitespaceOrControl(rawValue) || strings.HasPrefix(rawValue, "-") {
		return fmt.Errorf("%s has invalid %s %q", subject, fieldName, rawValue)
	}
	return nil
}

func containsWhitespaceOrControl(value string) bool {
	for _, character := range value {
		if character <= 0x20 || character == 0x7f {
			return true
		}
	}
	return false
}

func validateRelativeRepoPath(subject string, relativePath string, allowDot bool) error {
	trimmed := strings.TrimSpace(relativePath)
	if trimmed == "" || trimmed != relativePath {
		return fmt.Errorf("%s %q must be a non-empty relative path without leading or trailing whitespace", subject, relativePath)
	}
	for _, character := range relativePath {
		if character < 0x20 || character == 0x7f {
			return fmt.Errorf("%s %q must not contain control characters", subject, relativePath)
		}
	}
	if strings.HasPrefix(relativePath, "-") {
		return fmt.Errorf("%s %q must not start with '-'", subject, relativePath)
	}
	if strings.HasPrefix(relativePath, "/") || strings.Contains(relativePath, "\\") || filepath.IsAbs(relativePath) {
		return fmt.Errorf("%s %q must be a relative repository path", subject, relativePath)
	}
	for _, segment := range strings.Split(relativePath, "/") {
		if segment == ".." {
			return fmt.Errorf("%s %q must not contain '..' path segments", subject, relativePath)
		}
	}
	cleanPath := path.Clean(relativePath)
	if strings.HasPrefix(cleanPath, "-") {
		return fmt.Errorf("%s %q must not start with '-'", subject, relativePath)
	}
	if cleanPath == ".." || strings.HasPrefix(cleanPath, "../") {
		return fmt.Errorf("%s %q must not contain '..' path segments", subject, relativePath)
	}
	if !allowDot && cleanPath == "." {
		return fmt.Errorf("%s %q must point to a file", subject, relativePath)
	}
	return nil
}

func validateManifestImages(subject string, images []v1alpha1.ManifestImage) (map[string]v1alpha1.ManifestImage, error) {
	declared := make(map[string]v1alpha1.ManifestImage, len(images))
	for index, image := range images {
		if err := ValidateManifestImage(image); err != nil {
			return nil, fmt.Errorf("%s[%d]: %w", subject, index, err)
		}
		if _, exists := declared[image.Name]; exists {
			return nil, fmt.Errorf("duplicate image name %q at index %d", image.Name, index)
		}
		declared[image.Name] = image
	}
	return declared, nil
}

func validateImageReferences(subject string, imageReferences []string, scopes ...map[string]v1alpha1.ManifestImage) error {
	for index, imageReference := range imageReferences {
		if strings.TrimSpace(imageReference) == "" {
			return fmt.Errorf("%s has empty image reference at index %d", subject, index)
		}
		found := false
		for _, scope := range scopes {
			if _, exists := scope[imageReference]; exists {
				found = true
				break
			}
		}
		if !found {
			return fmt.Errorf("%s references undefined image %q", subject, imageReference)
		}
	}
	return nil
}

func validateCohort(subject string, cohort string) error {
	if len(cohort) > MaxCohortLength {
		return fmt.Errorf("%s cohort %q exceeds maximum length (%d)", subject, cohort, MaxCohortLength)
	}
	if !validCohortRegex.MatchString(cohort) {
		return fmt.Errorf("%s has invalid cohort %q: must be label-safe (alphanumeric, '-', '_', or '.', starting and ending with alphanumeric)", subject, cohort)
	}
	return nil
}

func validateManifestPrebuilds(prebuilds map[string]v1alpha1.ManifestPrebuild) error {
	for _, prebuildName := range slices.Sorted(maps.Keys(prebuilds)) {
		prebuild := prebuilds[prebuildName]
		if validationErrors := validation.IsDNS1123Label(prebuildName); len(validationErrors) > 0 {
			return fmt.Errorf("prebuild %q has invalid name: %s", prebuildName, strings.Join(validationErrors, "; "))
		}
		if strings.TrimSpace(prebuild.Image) == "" {
			return fmt.Errorf("prebuild %q has empty image: image is required", prebuildName)
		}
		if len(prebuild.Command) == 0 || strings.TrimSpace(prebuild.Command[0]) == "" {
			return fmt.Errorf("prebuild %q has empty command: command is required", prebuildName)
		}
		if prebuild.TimeoutSeconds < 0 {
			return fmt.Errorf("prebuild %q has invalid timeoutSeconds %d: must be >= 0", prebuildName, prebuild.TimeoutSeconds)
		}
		if err := validatePathPatterns(fmt.Sprintf("prebuild %q", prebuildName), prebuild.Paths); err != nil {
			return err
		}
		if err := ValidatePrebuildResources(prebuildName, prebuild); err != nil {
			return err
		}
	}
	return nil
}

func validatePathPatterns(subject string, paths []string) error {
	if len(paths) > MaxEvalPaths {
		return fmt.Errorf("%s has %d paths, exceeding maximum allowed (%d)", subject, len(paths), MaxEvalPaths)
	}
	for _, pattern := range paths {
		if len(pattern) == 0 {
			return fmt.Errorf("%s has empty path pattern", subject)
		}
		if len(pattern) > MaxPathLength {
			return fmt.Errorf("%s path pattern exceeds maximum length (%d)", subject, MaxPathLength)
		}
		if err := affinity.ValidatePattern(pattern); err != nil {
			return fmt.Errorf("%s has invalid path pattern %q: %w", subject, pattern, err)
		}
	}
	return nil
}

// ValidateEvalResources validates declarative resource requirements for an eval:
// - resource type must be non-empty.
// - cpu and memory limits are only valid on resources of type sandbox, docker, or kind-cluster.
// - cpu and memory limits must be positive (> 0).
// - cpu limit must not exceed MaxEvalCPULimit (16).
// - memory limit must not exceed MaxEvalMemoryLimit (64Gi).
func ValidateEvalResources(eval v1alpha1.ManifestEval) error {
	return validateManifestResources(fmt.Sprintf("eval %q", eval.ID), eval.Resources)
}

// ValidatePrebuildResources validates declarative resource requirements for a prebuild
// using the same resource validation rules as ValidateEvalResources.
func ValidatePrebuildResources(prebuildName string, prebuild v1alpha1.ManifestPrebuild) error {
	return validateManifestResources(fmt.Sprintf("prebuild %q", prebuildName), prebuild.Resources)
}

// ValidateEvalSetResources validates declarative resource requirements for an eval set
// using the same resource validation rules as ValidateEvalResources.
func ValidateEvalSetResources(evalSet v1alpha1.ManifestEvalSet) error {
	return validateManifestResources(fmt.Sprintf("evalSet %q", evalSet.Name), evalSet.Resources)
}

func validateManifestResources(subject string, resources []v1alpha1.ManifestResource) error {
	for _, manifestResource := range resources {
		if strings.TrimSpace(manifestResource.Type) == "" {
			return fmt.Errorf("%s has resource with empty type", subject)
		}
		if manifestResource.Type != v1alpha1.ResourceTypeSandbox &&
			manifestResource.Type != v1alpha1.ResourceTypeDocker &&
			manifestResource.Type != v1alpha1.ResourceTypeKindCluster {
			if len(manifestResource.Limits) > 0 {
				return fmt.Errorf("%s has invalid limits %v: limits are only valid on sandbox, docker, or kind-cluster resources", subject, manifestResource.Limits)
			}
			continue
		}

		for _, resourceName := range slices.Sorted(maps.Keys(manifestResource.Limits)) {
			quantity := manifestResource.Limits[resourceName]
			limitCap, supported := maxEvalResourceLimits[resourceName]
			if !supported {
				return fmt.Errorf("%s has invalid resource limit %q with value %q: unsupported resource key", subject, string(resourceName), quantity.String())
			}

			if quantity.Sign() <= 0 {
				return fmt.Errorf("%s has invalid %s %q: must be positive", subject, string(resourceName), quantity.String())
			}
			if quantity.Cmp(limitCap.capQuantity) > 0 {
				return fmt.Errorf("%s has invalid %s %q: exceeds maximum allowed %s", subject, string(resourceName), quantity.String(), limitCap.capString)
			}
		}
	}
	return nil
}

// EvalResourceLimits returns an eval's effective limits as a corev1.ResourceList.
// For sandbox evals, if limits are specified in resources, those values are used,
// with the defaults (500m / 512Mi) filled in for keys the manifest omits.
func EvalResourceLimits(eval v1alpha1.ManifestEval) corev1.ResourceList {
	return sandboxResourceLimits(eval.Resources)
}

// PrebuildResourceLimits returns a prebuild's effective sandbox container limits as a corev1.ResourceList.
func PrebuildResourceLimits(prebuild v1alpha1.ManifestPrebuild) corev1.ResourceList {
	return sandboxResourceLimits(prebuild.Resources)
}

// EvalSetResourceLimits returns an evalSet's effective sandbox container limits as a corev1.ResourceList.
func EvalSetResourceLimits(evalSet v1alpha1.ManifestEvalSet) corev1.ResourceList {
	return sandboxResourceLimits(evalSet.Resources)
}

func sandboxResourceLimits(resources []v1alpha1.ManifestResource) corev1.ResourceList {
	limits := corev1.ResourceList{
		corev1.ResourceCPU:    resource.MustParse(v1alpha1.DefaultEvalCPULimit),
		corev1.ResourceMemory: resource.MustParse(v1alpha1.DefaultEvalMemoryLimit),
	}

	for _, manifestResource := range resources {
		if manifestResource.Type == v1alpha1.ResourceTypeSandbox {
			if manifestResource.Limits != nil {
				if quantity, ok := manifestResource.Limits[corev1.ResourceCPU]; ok && !quantity.IsZero() {
					limits[corev1.ResourceCPU] = quantity
				}
				if quantity, ok := manifestResource.Limits[corev1.ResourceMemory]; ok && !quantity.IsZero() {
					limits[corev1.ResourceMemory] = quantity
				}
			}
			break
		}
	}

	return limits
}

// DockerResourceLimits returns the effective Docker-in-Docker sidecar limits
// for an eval declaring a docker and/or kind-cluster resource as a corev1.ResourceList.
// If limits are specified on docker or kind-cluster resources, those values are used,
// with the defaults (DefaultDockerInDockerCPULimit / DefaultDockerInDockerMemoryLimit)
// filled in for keys the manifest omits.
func DockerResourceLimits(eval v1alpha1.ManifestEval) corev1.ResourceList {
	return dockerSidecarResourceLimits(eval.Resources)
}

// PrebuildDockerResourceLimits returns the effective Docker-in-Docker sidecar limits
// for a prebuild declaring a docker and/or kind-cluster resource as a corev1.ResourceList.
func PrebuildDockerResourceLimits(prebuild v1alpha1.ManifestPrebuild) corev1.ResourceList {
	return dockerSidecarResourceLimits(prebuild.Resources)
}

// EvalSetDockerResourceLimits returns the effective Docker-in-Docker sidecar limits
// for an evalSet declaring a docker and/or kind-cluster resource as a corev1.ResourceList.
func EvalSetDockerResourceLimits(evalSet v1alpha1.ManifestEvalSet) corev1.ResourceList {
	return dockerSidecarResourceLimits(evalSet.Resources)
}

func dockerSidecarResourceLimits(resources []v1alpha1.ManifestResource) corev1.ResourceList {
	limits := corev1.ResourceList{
		corev1.ResourceCPU:    resource.MustParse(DefaultDockerInDockerCPULimit),
		corev1.ResourceMemory: resource.MustParse(DefaultDockerInDockerMemoryLimit),
	}

	var customCPU, customMemory *resource.Quantity
	for _, manifestResource := range resources {
		if manifestResource.Type != v1alpha1.ResourceTypeDocker && manifestResource.Type != v1alpha1.ResourceTypeKindCluster {
			continue
		}
		if manifestResource.Limits == nil {
			continue
		}
		if quantity, ok := manifestResource.Limits[corev1.ResourceCPU]; ok && !quantity.IsZero() {
			if customCPU == nil || quantity.Cmp(*customCPU) > 0 {
				copyQuantity := quantity.DeepCopy()
				customCPU = &copyQuantity
			}
		}
		if quantity, ok := manifestResource.Limits[corev1.ResourceMemory]; ok && !quantity.IsZero() {
			if customMemory == nil || quantity.Cmp(*customMemory) > 0 {
				copyQuantity := quantity.DeepCopy()
				customMemory = &copyQuantity
			}
		}
	}
	if customCPU != nil {
		limits[corev1.ResourceCPU] = *customCPU
	}
	if customMemory != nil {
		limits[corev1.ResourceMemory] = *customMemory
	}

	return limits
}

// ValidateEvalAgent validates the optional agent configuration for an eval:
// - agent is valid only on an eval that has a sandbox resource.
// - command is required when agent is set.
// - prepareCommand is optional; when present, argv must be non-empty.
// - instructionPath is required and must be an absolute path.
// - agent.timeoutSeconds is optional; when present, must be between MinEvalTimeoutSeconds and MaxEvalTimeoutSeconds.
func ValidateEvalAgent(eval v1alpha1.ManifestEval) error {
	if eval.Agent == nil {
		return nil
	}

	evalID := eval.ID

	hasSandboxResource := false
	for _, manifestResource := range eval.Resources {
		if manifestResource.Type == v1alpha1.ResourceTypeSandbox {
			hasSandboxResource = true
			break
		}
	}
	if !hasSandboxResource {
		return fmt.Errorf("eval %q has invalid agent: agent is only valid on evals with a sandbox resource", evalID)
	}

	if len(eval.Command) == 0 {
		return fmt.Errorf("eval %q has invalid command: command is required when agent is set", evalID)
	}

	if eval.Agent.PrepareCommand != nil {
		if len(eval.Agent.PrepareCommand) == 0 {
			return fmt.Errorf("eval %q has invalid agent.prepareCommand: must be non-empty argv", evalID)
		}
	}

	if strings.TrimSpace(eval.Agent.InstructionPath) == "" {
		return fmt.Errorf("eval %q has invalid agent.instructionPath: instructionPath is required", evalID)
	}
	if !path.IsAbs(eval.Agent.InstructionPath) {
		return fmt.Errorf("eval %q has invalid agent.instructionPath %q: must be an absolute path", evalID, eval.Agent.InstructionPath)
	}

	if eval.Agent.TimeoutSeconds != nil {
		if *eval.Agent.TimeoutSeconds < v1alpha1.MinEvalTimeoutSeconds || *eval.Agent.TimeoutSeconds > v1alpha1.MaxEvalTimeoutSeconds {
			return fmt.Errorf("eval %q has invalid agent.timeoutSeconds %d: must be between %d and %d", evalID, *eval.Agent.TimeoutSeconds, v1alpha1.MinEvalTimeoutSeconds, v1alpha1.MaxEvalTimeoutSeconds)
		}
	}

	return nil
}
