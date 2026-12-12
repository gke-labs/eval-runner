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
	"crypto/sha256"
	"encoding/hex"
	"maps"
	"path"
	"slices"
	"strconv"
	"strings"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
)

const imageBuildScript = `
set -eu

target_image="$1"
image_context="$2"
image_dockerfile="$3"
image_target="$4"
image_platform="$5"
shift 5

repo_root=$(pwd -P)

if [ ! -d "$image_context" ]; then
  echo "image build context directory not found: $image_context" >&2
  exit 1
fi
context_real=$(cd -P -- "$image_context" 2>/dev/null && pwd -P) || {
  echo "image build context directory not found: $image_context" >&2
  exit 1
}
case "$context_real" in
  "$repo_root"|"$repo_root"/*) ;;
  *)
    echo "image build context escapes repository root: $image_context" >&2
    exit 1
    ;;
esac

if [ -z "$image_dockerfile" ]; then
  dockerfile_path="${image_context}/Dockerfile"
elif [ -f "${image_context}/${image_dockerfile}" ]; then
  dockerfile_path="${image_context}/${image_dockerfile}"
else
  dockerfile_path="$image_dockerfile"
fi
if [ ! -f "$dockerfile_path" ]; then
  echo "Dockerfile not found: $dockerfile_path" >&2
  exit 1
fi
dockerfile_real=$(readlink -f -- "$dockerfile_path" 2>/dev/null) || {
  echo "Dockerfile not found: $dockerfile_path" >&2
  exit 1
}
case "$dockerfile_real" in
  "$repo_root"/*) ;;
  *)
    echo "Dockerfile escapes repository root: $dockerfile_path" >&2
    exit 1
    ;;
esac
if [ ! -f "$dockerfile_real" ]; then
  echo "Dockerfile not found: $dockerfile_path" >&2
  exit 1
fi

docker_ready=0
attempt=0
while [ "$attempt" -lt 30 ]; do
  if docker info >/dev/null 2>&1; then
    docker_ready=1
    break
  fi
  attempt=$((attempt + 1))
  sleep 1
done
if [ "$docker_ready" -ne 1 ]; then
  echo "Docker daemon did not become ready within 30s" >&2
  exit 1
fi

arg_count=$#
while [ "$arg_count" -gt 0 ]; do
  build_arg="$1"
  shift
  set -- "$@" --build-arg "$build_arg"
  arg_count=$((arg_count - 1))
done

set -- "$@" -f "$dockerfile_real"
if [ -n "$image_target" ]; then
  set -- "$@" --target "$image_target"
fi
if [ -n "$image_platform" ]; then
  set -- "$@" --platform "$image_platform"
fi
if [ -n "${EVAL_BUILDKIT_CACHE_REPO:-}" ]; then
  cache_ref="${EVAL_BUILDKIT_CACHE_REPO}:cache"
  set -- "$@" --cache-from "type=registry,ref=${cache_ref}"
  if [ "${EVAL_BUILDKIT_CACHE_MODE:-}" = "read-write" ]; then
    set -- "$@" --cache-to "type=registry,ref=${cache_ref},mode=max,ignore-error=true"
  fi
fi

if [ -n "${DOCKER_CONFIG:-}" ] && [ -f "${DOCKER_CONFIG}/config.json" ] && [ ! -w "$DOCKER_CONFIG" ]; then
  writable_docker_config=$(mktemp -d)
  chmod 0700 "$writable_docker_config"
  trap 'rm -rf "$writable_docker_config"' EXIT
  cp "${DOCKER_CONFIG}/config.json" "${writable_docker_config}/config.json"
  chmod 0600 "${writable_docker_config}/config.json"
  export DOCKER_CONFIG="$writable_docker_config"
fi

docker buildx build "$@" -t "$target_image" --push -- "$context_real"
`

// ImageBuildSpecFingerprint computes a deterministic 12-hex-character SHA-256 fingerprint
// over the normalized build inputs of spec (context, dockerfile, target, platform, and sorted buildArgs).
// TimeoutSeconds is excluded because it does not affect the built image content.
func ImageBuildSpecFingerprint(spec v1alpha1.ManifestImageBuild) string {
	contextPath := strings.TrimSpace(spec.Context)
	if contextPath != "" {
		contextPath = path.Clean(contextPath)
	}
	dockerfilePath := strings.TrimSpace(spec.Dockerfile)
	if dockerfilePath != "" {
		dockerfilePath = path.Clean(dockerfilePath)
	}
	target := strings.TrimSpace(spec.Target)
	platform := strings.TrimSpace(spec.Platform)

	hasher := sha256.New()
	writeField := func(label, value string) {
		hasher.Write([]byte(label))
		hasher.Write([]byte("="))
		hasher.Write([]byte(strconv.Itoa(len(value))))
		hasher.Write([]byte(":"))
		hasher.Write([]byte(value))
		hasher.Write([]byte(";"))
	}
	writeField("context", contextPath)
	writeField("dockerfile", dockerfilePath)
	writeField("target", target)
	writeField("platform", platform)
	for _, key := range slices.Sorted(maps.Keys(spec.BuildArgs)) {
		writeField("argKey", key)
		writeField("argVal", spec.BuildArgs[key])
	}
	return hex.EncodeToString(hasher.Sum(nil)[:6])
}

// BuildImageBuildCommand constructs the POSIX sh argv used by a synthetic image prebuild
// to validate paths inside the repository root and run docker buildx build --push with
// BuildKit registry caching. All user-controlled parameters are passed via positional
// arguments to avoid shell interpolation.
func BuildImageBuildCommand(build v1alpha1.ManifestImageBuild, targetImage string) []string {
	argv := []string{
		"/bin/sh",
		"-c",
		imageBuildScript,
		"image-build",
		strings.TrimSpace(targetImage),
		strings.TrimSpace(build.Context),
		strings.TrimSpace(build.Dockerfile),
		strings.TrimSpace(build.Target),
		strings.TrimSpace(build.Platform),
	}
	if len(build.BuildArgs) > 0 {
		for _, key := range slices.Sorted(maps.Keys(build.BuildArgs)) {
			argv = append(argv, key+"="+build.BuildArgs[key])
		}
	}
	return argv
}
