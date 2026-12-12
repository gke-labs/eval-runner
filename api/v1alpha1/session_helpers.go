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

const (
	// LabelSession records the parent Session name on Session-owned resources such as SessionMessage.
	LabelSession = "evalrunner.gke-labs.dev/session"

	// LabelSessionRun records the owning Run name associated with a Session or SessionMessage.
	LabelSessionRun = "evalrunner.gke-labs.dev/run-name"
)

// IsTerminal reports whether the session phase is terminal.
func (phase SessionPhase) IsTerminal() bool {
	switch phase {
	case SessionPhaseSucceeded, SessionPhaseFailed, SessionPhaseCanceled:
		return true
	default:
		return false
	}
}

// Labels returns the standard Kubernetes labels for a Session with this spec.
func (spec SessionSpec) Labels() map[string]string {
	labels := make(map[string]string, 1)
	if spec.RunName != "" {
		labels[LabelSessionRun] = spec.RunName
	}
	return labels
}

// IsTerminal reports whether the message phase is terminal.
func (phase SessionMessagePhase) IsTerminal() bool {
	switch phase {
	case SessionMessagePhaseCompleted, SessionMessagePhaseFailed:
		return true
	default:
		return false
	}
}

// Labels returns the standard Kubernetes labels for a SessionMessage with this spec.
func (spec SessionMessageSpec) Labels() map[string]string {
	labels := make(map[string]string, 2)
	if spec.SessionName != "" {
		labels[LabelSession] = spec.SessionName
	}
	if spec.RunName != "" {
		labels[LabelSessionRun] = spec.RunName
	}
	return labels
}
