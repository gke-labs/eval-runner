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
	"encoding/json"
	"reflect"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

var (
	_ client.Object  = (*Session)(nil)
	_ client.Object  = (*SessionMessage)(nil)
	_ runtime.Object = (*SessionList)(nil)
	_ runtime.Object = (*SessionMessageList)(nil)
)

func TestSessionPhaseIsTerminal(t *testing.T) {
	testCases := []struct {
		phase    SessionPhase
		terminal bool
	}{
		{phase: "", terminal: false},
		{phase: SessionPhasePending, terminal: false},
		{phase: SessionPhaseRunning, terminal: false},
		{phase: SessionPhaseSucceeded, terminal: true},
		{phase: SessionPhaseFailed, terminal: true},
		{phase: SessionPhaseCanceled, terminal: true},
	}

	for _, testCase := range testCases {
		if got := testCase.phase.IsTerminal(); got != testCase.terminal {
			t.Errorf("SessionPhase(%q).IsTerminal() = %v, want %v", testCase.phase, got, testCase.terminal)
		}
	}
}

func TestSessionMessagePhaseIsTerminal(t *testing.T) {
	testCases := []struct {
		phase    SessionMessagePhase
		terminal bool
	}{
		{phase: "", terminal: false},
		{phase: SessionMessagePhasePending, terminal: false},
		{phase: SessionMessagePhaseRunning, terminal: false},
		{phase: SessionMessagePhaseCompleted, terminal: true},
		{phase: SessionMessagePhaseFailed, terminal: true},
	}

	for _, testCase := range testCases {
		if got := testCase.phase.IsTerminal(); got != testCase.terminal {
			t.Errorf("SessionMessagePhase(%q).IsTerminal() = %v, want %v", testCase.phase, got, testCase.terminal)
		}
	}
}

func TestSessionSpecLabels(t *testing.T) {
	spec := SessionSpec{RunName: "run-123"}
	want := map[string]string{"evalrunner.gke-labs.dev/run-name": "run-123"}
	if got := spec.Labels(); !reflect.DeepEqual(got, want) {
		t.Errorf("SessionSpec.Labels() = %v, want %v", got, want)
	}

	empty := SessionSpec{}
	if got := empty.Labels(); len(got) != 0 {
		t.Errorf("empty SessionSpec.Labels() = %v, want empty map", got)
	}
}

func TestSessionMessageSpecLabels(t *testing.T) {
	spec := SessionMessageSpec{
		SessionName: "session-1",
		RunName:     "run-123",
	}
	want := map[string]string{
		"evalrunner.gke-labs.dev/session":  "session-1",
		"evalrunner.gke-labs.dev/run-name": "run-123",
	}
	if got := spec.Labels(); !reflect.DeepEqual(got, want) {
		t.Errorf("SessionMessageSpec.Labels() = %v, want %v", got, want)
	}
}

func TestSessionAndMessageDeepCopy(t *testing.T) {
	now := metav1.NewTime(time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC))
	session := &Session{
		ObjectMeta: metav1.ObjectMeta{Name: "session-1", Namespace: "eval-runner"},
		Spec: SessionSpec{
			RunName:     "run-1",
			EvalID:      "eval/one",
			Model:       "mockllm/model",
			Instruction: "solve",
			Sandbox:     SessionSandboxReference{Name: "eval-sb", Namespace: "eval-runner-sandbox"},
			Env:         map[string]string{"KEY": "VAL"},
			Deadline:    &now,
		},
		Status: SessionStatus{
			Phase:  SessionPhaseRunning,
			Tokens: &EvalTokens{Input: 10, Output: 5, Total: 15},
		},
	}

	copiedSession := session.DeepCopy()
	copiedSession.Spec.Env["KEY"] = "MUTATED"
	copiedSession.Status.Tokens.Input = 99
	if session.Spec.Env["KEY"] != "VAL" {
		t.Errorf("DeepCopy mutated original Env")
	}
	if session.Status.Tokens.Input != 10 {
		t.Errorf("DeepCopy mutated original Tokens")
	}

	nowMicro := metav1.NewMicroTime(now.Time)
	message := &SessionMessage{
		ObjectMeta: metav1.ObjectMeta{Name: "session-1-0001", Namespace: "eval-runner"},
		Spec: SessionMessageSpec{
			SessionName: "session-1",
			Sequence:    1,
			Turn:        1,
			Role:        SessionMessageRoleAssistant,
		},
		Status: SessionMessageStatus{
			Phase:       SessionMessagePhaseRunning,
			Text:        "assistant response",
			ToolCalls:   []SessionToolCall{{ID: "1", Command: "echo hi"}},
			ToolResults: []SessionToolResult{{ID: "1", Output: "hi", ExitCode: 0}},
			Tokens:      &EvalTokens{Input: 10, Output: 5, Total: 15},
			ActiveToolExecution: &SessionToolExecution{
				CallIndex:   0,
				ExecutionID: "session-1-0002-t00",
				StartedAt:   &nowMicro,
			},
		},
	}

	copiedMessage := message.DeepCopy()
	copiedMessage.Status.ToolCalls[0].Command = "mutated"
	copiedMessage.Status.ToolResults[0].Output = "mutated"
	copiedMessage.Status.Tokens.Output = 42
	copiedMessage.Status.ActiveToolExecution.ExecutionID = "mutated-exec"
	later := metav1.NewMicroTime(now.Add(time.Minute))
	*copiedMessage.Status.ActiveToolExecution.StartedAt = later
	if message.Status.ToolCalls[0].Command != "echo hi" {
		t.Errorf("DeepCopy mutated original Status.ToolCalls")
	}
	if message.Status.ToolResults[0].Output != "hi" {
		t.Errorf("DeepCopy mutated original Status.ToolResults")
	}
	if message.Status.Tokens.Output != 5 {
		t.Errorf("DeepCopy mutated original Status.Tokens")
	}
	if message.Status.ActiveToolExecution.ExecutionID != "session-1-0002-t00" {
		t.Errorf("DeepCopy mutated original ActiveToolExecution.ExecutionID")
	}
	if !message.Status.ActiveToolExecution.StartedAt.Equal(&nowMicro) {
		t.Errorf("DeepCopy mutated original ActiveToolExecution.StartedAt")
	}
	if _, ok := session.DeepCopyObject().(*Session); !ok {
		t.Errorf("Session.DeepCopyObject() did not return *Session")
	}
	if _, ok := message.DeepCopyObject().(*SessionMessage); !ok {
		t.Errorf("SessionMessage.DeepCopyObject() did not return *SessionMessage")
	}
}

func TestSessionAndMessageJSONWireCompatibility(t *testing.T) {
	testCases := []struct {
		name   string
		golden string
		target func() any
	}{
		{
			name: "Session",
			golden: `{
				"apiVersion": "evalrunner.gke-labs.dev/v1alpha1",
				"kind": "Session",
				"metadata": {"name": "session-1", "namespace": "eval-runner"},
				"spec": {
					"runName": "run-1",
					"evalID": "eval/one",
					"evalAttempt": 2,
					"model": "google/gemini-2.5-flash",
					"systemPrompt": "Be concise.",
					"instruction": "Solve task.",
					"sandbox": {"name": "sb-1", "namespace": "eval-runner-sandbox", "authSecretName": "auth-1"},
					"workingDir": "/workspace",
					"env": {"FOO": "BAR"},
					"maxSteps": 10,
					"maxOutputBytes": 4096,
					"commandTimeoutSeconds": 60,
					"deadline": "2026-12-02T12:30:00Z"
				},
				"status": {
					"phase": "Running",
					"outcome": "Completed",
					"message": "active",
					"turns": 2,
					"messageCount": 4,
					"tokens": {"input": 100, "output": 50, "total": 150, "cacheRead": 20},
					"modelDurationMilliseconds": 1200,
					"toolDurationMilliseconds": 300,
					"durationMilliseconds": 1500,
					"startedAt": "2026-12-02T12:00:00Z"
				}
			}`,
			target: func() any { return &Session{} },
		},
		{
			name: "SessionMessage",
			golden: `{
				"apiVersion": "evalrunner.gke-labs.dev/v1alpha1",
				"kind": "SessionMessage",
				"metadata": {"name": "session-1-0000", "namespace": "eval-runner"},
				"spec": {
					"sessionName": "session-1",
					"runName": "run-1",
					"sequence": 0,
					"role": "user",
					"text": "Solve task."
				},
				"status": {
					"phase": "Pending",
					"toolCalls": [{"id": "call-1", "command": "ls"}],
					"toolResults": [{"id": "call-1", "command": "ls", "output": "ok", "exitCode": 0}],
					"activeToolExecution": {
						"callIndex": 0,
						"executionID": "session-1-0002-t00",
						"startedAt": "2026-12-02T12:00:01.250000Z"
					},
					"startedAt": "2026-12-02T12:00:00Z"
				}
			}`,
			target: func() any { return &SessionMessage{} },
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			object := testCase.target()
			if err := json.Unmarshal([]byte(testCase.golden), object); err != nil {
				t.Fatalf("json.Unmarshal golden %s: %v", testCase.name, err)
			}
			encoded, err := json.Marshal(object)
			if err != nil {
				t.Fatalf("json.Marshal %s: %v", testCase.name, err)
			}

			var wantMap, gotMap map[string]any
			if err := json.Unmarshal([]byte(testCase.golden), &wantMap); err != nil {
				t.Fatalf("json.Unmarshal golden map: %v", err)
			}
			if err := json.Unmarshal(encoded, &gotMap); err != nil {
				t.Fatalf("json.Unmarshal encoded map: %v", err)
			}
			if !reflect.DeepEqual(gotMap, wantMap) {
				t.Errorf("%s JSON round-trip mismatch: got %s, want %s", testCase.name, encoded, testCase.golden)
			}
		})
	}
}
