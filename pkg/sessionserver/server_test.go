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

package sessionserver_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"strconv"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	apiv1alpha1 "github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/sessionserver"
)

func newTestScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := apiv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("AddToScheme failed: %v", err)
	}
	return scheme
}

func startTestServer(t *testing.T, options sessionserver.StoreOptions) (*sessionserver.Store, *httptest.Server, client.WithWatch, *rest.Config, *runtime.Scheme) {
	t.Helper()
	if options.Path == "" {
		options.Path = filepath.Join(t.TempDir(), "sessions.db")
	}
	store, err := sessionserver.OpenStore(options)
	if err != nil {
		t.Fatalf("OpenStore failed: %v", err)
	}
	t.Cleanup(func() {
		_ = store.Close()
	})

	httpServer := httptest.NewServer(sessionserver.NewServer(store))
	t.Cleanup(httpServer.Close)

	scheme := newTestScheme(t)
	restConfig := &rest.Config{
		Host: httpServer.URL,
		QPS:  -1,
	}
	kubeClient, err := client.NewWithWatch(restConfig, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatalf("client.NewWithWatch failed: %v", err)
	}
	return store, httpServer, kubeClient, restConfig, scheme
}

func TestProtoConversionRoundTrip(t *testing.T) {
	now := metav1.NewTime(time.Date(2026, 12, 12, 10, 20, 30, 0, time.UTC))
	later := metav1.NewTime(now.Add(5 * time.Minute))
	micro := metav1.NewMicroTime(time.Date(2026, 12, 12, 10, 21, 30, 123456000, time.UTC))
	controllerTrue := true
	controllerFalse := false
	blockOwnerDeletionTrue := true

	session := &apiv1alpha1.Session{
		TypeMeta: metav1.TypeMeta{
			APIVersion: sessionserver.APIVersion,
			Kind:       sessionserver.KindSession,
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:              "session-1",
			Namespace:         "eval-runner",
			UID:               types.UID("uid-session-1"),
			ResourceVersion:   "42",
			Generation:        3,
			CreationTimestamp: now,
			Labels:            map[string]string{apiv1alpha1.LabelSessionRun: "run-1"},
			Annotations:       map[string]string{"example.com/key": "val"},
			OwnerReferences: []metav1.OwnerReference{
				{
					APIVersion:         sessionserver.APIVersion,
					Kind:               "Run",
					Name:               "run-1",
					UID:                types.UID("uid-run-1"),
					Controller:         &controllerTrue,
					BlockOwnerDeletion: &blockOwnerDeletionTrue,
				},
				{
					APIVersion:         sessionserver.APIVersion,
					Kind:               "Run",
					Name:               "run-secondary",
					UID:                types.UID("uid-run-2"),
					Controller:         &controllerFalse,
					BlockOwnerDeletion: nil,
				},
			},
			Finalizers: []string{"evalrunner.gke-labs.dev/test"},
		},
		Spec: apiv1alpha1.SessionSpec{
			RunName:               "run-1",
			EvalID:                "eval/alpha",
			EvalAttempt:           2,
			Model:                 "gemini-2.5-pro",
			SystemPrompt:          "be concise",
			Instruction:           "fix the test",
			Sandbox:               apiv1alpha1.SessionSandboxReference{Name: "sb-1", Namespace: "eval-runner-sandbox", AuthSecretName: "auth-1"},
			WorkingDir:            "/workspace",
			Env:                   map[string]string{"FOO": "bar"},
			MaxSteps:              25,
			MaxOutputBytes:        65536,
			CommandTimeoutSeconds: 120,
			Deadline:              &later,
		},
		Status: apiv1alpha1.SessionStatus{
			Phase:   apiv1alpha1.SessionPhaseSucceeded,
			Outcome: apiv1alpha1.SessionOutcomeCompleted,
			Message: "done",
			Conditions: []metav1.Condition{{
				Type:               "Ready",
				Status:             metav1.ConditionTrue,
				ObservedGeneration: 3,
				LastTransitionTime: now,
				Reason:             "Completed",
				Message:            "finished cleanly",
			}},
			Turns:                     4,
			MessageCount:              9,
			Tokens:                    &apiv1alpha1.EvalTokens{Input: 100, Output: 50, Total: 150, Reasoning: 20, CacheRead: 10, CacheWrite: 5},
			ModelDurationMilliseconds: 1234,
			ToolDurationMilliseconds:  5678,
			DurationMilliseconds:      6912,
			StartedAt:                 &now,
			FinishedAt:                &later,
			ObservedAt:                &later,
		},
	}

	gotSession := sessionserver.SessionFromProto(sessionserver.SessionToProto(session))
	if !reflect.DeepEqual(gotSession, session) {
		t.Fatalf("Session proto round-trip mismatch:\ngot:  %#v\nwant: %#v", gotSession, session)
	}

	message := &apiv1alpha1.SessionMessage{
		TypeMeta: metav1.TypeMeta{
			APIVersion: sessionserver.APIVersion,
			Kind:       sessionserver.KindSessionMessage,
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:              "session-1-0001",
			Namespace:         "eval-runner",
			UID:               types.UID("uid-msg-1"),
			ResourceVersion:   "43",
			Generation:        1,
			CreationTimestamp: now,
			Labels: map[string]string{
				apiv1alpha1.LabelSession:    "session-1",
				apiv1alpha1.LabelSessionRun: "run-1",
			},
		},
		Spec: apiv1alpha1.SessionMessageSpec{
			SessionName: "session-1",
			RunName:     "run-1",
			Sequence:    1,
			Turn:        1,
			Role:        apiv1alpha1.SessionMessageRoleTool,
			Text:        "run command",
		},
		Status: apiv1alpha1.SessionMessageStatus{
			Phase:   apiv1alpha1.SessionMessagePhaseRunning,
			Message: "executing",
			Text:    "output text",
			ToolCalls: []apiv1alpha1.SessionToolCall{{
				ID:      "call-1",
				Command: "echo hi",
				Opaque:  "opaque-token",
			}},
			ToolResults: []apiv1alpha1.SessionToolResult{{
				ID:                   "call-1",
				Command:              "echo hi",
				Output:               "hi\n",
				ExitCode:             0,
				DurationMilliseconds: 42,
			}},
			ModelDurationMilliseconds: 321,
			Tokens:                    &apiv1alpha1.EvalTokens{Input: 10, Output: 5, Total: 15},
			ActiveToolExecution: &apiv1alpha1.SessionToolExecution{
				CallIndex:   0,
				ExecutionID: "session-1-0001-t00",
				StartedAt:   &micro,
			},
			StartedAt:  &now,
			FinishedAt: &later,
		},
	}

	gotMessage := sessionserver.SessionMessageFromProto(sessionserver.SessionMessageToProto(message))
	if !reflect.DeepEqual(gotMessage, message) {
		t.Fatalf("SessionMessage proto round-trip mismatch:\ngot:  %#v\nwant: %#v", gotMessage, message)
	}

	// Verify proto3 zero values (such as Sequence: 0 on the initial user message) round-trip cleanly.
	zeroSequenceMessage := &apiv1alpha1.SessionMessage{
		TypeMeta: metav1.TypeMeta{
			APIVersion: sessionserver.APIVersion,
			Kind:       sessionserver.KindSessionMessage,
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:      "session-1-0000",
			Namespace: "eval-runner",
		},
		Spec: apiv1alpha1.SessionMessageSpec{
			SessionName: "session-1",
			Sequence:    0,
			Turn:        0,
			Role:        apiv1alpha1.SessionMessageRoleUser,
			Text:        "initial prompt",
		},
	}
	gotZeroSequence := sessionserver.SessionMessageFromProto(sessionserver.SessionMessageToProto(zeroSequenceMessage))
	if !reflect.DeepEqual(gotZeroSequence, zeroSequenceMessage) {
		t.Fatalf("zero-sequence SessionMessage round-trip mismatch:\ngot:  %#v\nwant: %#v", gotZeroSequence, zeroSequenceMessage)
	}
}

func TestControllerRuntimeClientCRUDAndStatus(t *testing.T) {
	ctx := t.Context()
	_, httpServer, kubeClient, _, scheme := startTestServer(t, sessionserver.StoreOptions{})

	// Verify health endpoints.
	for _, endpoint := range []string{"/healthz", "/readyz"} {
		resp, err := http.Get(httpServer.URL + endpoint)
		if err != nil {
			t.Fatalf("GET %s failed: %v", endpoint, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s status = %d, want 200", endpoint, resp.StatusCode)
		}
	}

	// Missing object returns NotFound.
	var missing apiv1alpha1.Session
	if err := kubeClient.Get(ctx, types.NamespacedName{Namespace: "eval-runner", Name: "missing"}, &missing); !apierrors.IsNotFound(err) {
		t.Fatalf("Get missing session err = %v, want NotFound", err)
	}

	// Create Session (status supplied on Create must be ignored, matching CRD status subresource semantics).
	session := &apiv1alpha1.Session{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "sess-1",
			Namespace: "eval-runner",
			Labels:    map[string]string{apiv1alpha1.LabelSessionRun: "run-1"},
		},
		Spec: apiv1alpha1.SessionSpec{
			RunName:     "run-1",
			EvalID:      "eval-1",
			Model:       "mockllm/test",
			Instruction: "solve task",
		},
		Status: apiv1alpha1.SessionStatus{
			Phase: apiv1alpha1.SessionPhaseSucceeded,
		},
	}
	if err := kubeClient.Create(ctx, session); err != nil {
		t.Fatalf("Create session failed: %v", err)
	}
	if session.UID == "" {
		t.Fatalf("expected non-empty UID after Create")
	}
	if session.ResourceVersion == "" {
		t.Fatalf("expected non-empty ResourceVersion after Create")
	}
	if session.Generation != 1 {
		t.Fatalf("Generation = %d, want 1", session.Generation)
	}
	if session.CreationTimestamp.IsZero() {
		t.Fatalf("expected non-zero CreationTimestamp after Create")
	}
	if session.Status.Phase != "" {
		t.Fatalf("Status.Phase after Create = %q, want empty", session.Status.Phase)
	}

	// Duplicate Create returns AlreadyExists.
	duplicate := &apiv1alpha1.Session{
		ObjectMeta: metav1.ObjectMeta{Name: "sess-1", Namespace: "eval-runner"},
		Spec:       session.Spec,
	}
	if err := kubeClient.Create(ctx, duplicate); !apierrors.IsAlreadyExists(err) {
		t.Fatalf("duplicate Create err = %v, want AlreadyExists", err)
	}

	// Update /status subresource.
	staleCopy := session.DeepCopy()
	startedAt := metav1.NewTime(time.Now().UTC().Truncate(time.Second))
	session.Status.Phase = apiv1alpha1.SessionPhaseRunning
	session.Status.Turns = 1
	session.Status.StartedAt = &startedAt
	session.Status.Tokens = &apiv1alpha1.EvalTokens{Input: 12, Output: 8, Total: 20}
	if err := kubeClient.Status().Update(ctx, session); err != nil {
		t.Fatalf("Status().Update failed: %v", err)
	}
	if session.Generation != 1 {
		t.Fatalf("Generation changed after Status().Update: got %d, want 1", session.Generation)
	}
	if session.ResourceVersion == staleCopy.ResourceVersion {
		t.Fatalf("expected ResourceVersion to advance after Status().Update")
	}

	// Stale ResourceVersion must fail with 409 Conflict, and RetryOnConflict must recover.
	staleCopy.Status.Turns = 2
	if err := kubeClient.Status().Update(ctx, staleCopy); !apierrors.IsConflict(err) {
		t.Fatalf("stale Status().Update err = %v, want Conflict", err)
	}

	conflictAttempts := 0
	if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		conflictAttempts++
		var target *apiv1alpha1.Session
		if conflictAttempts == 1 {
			target = staleCopy.DeepCopy()
		} else {
			var latest apiv1alpha1.Session
			if err := kubeClient.Get(ctx, types.NamespacedName{Namespace: "eval-runner", Name: "sess-1"}, &latest); err != nil {
				return err
			}
			target = &latest
		}
		target.Status.Turns = 2
		return kubeClient.Status().Update(ctx, target)
	}); err != nil {
		t.Fatalf("RetryOnConflict failed: %v", err)
	}
	if conflictAttempts != 2 {
		t.Fatalf("conflictAttempts = %d, want 2", conflictAttempts)
	}

	// Main resource Update preserves status and bumps Generation on Spec change.
	var fetched apiv1alpha1.Session
	if err := kubeClient.Get(ctx, types.NamespacedName{Namespace: "eval-runner", Name: "sess-1"}, &fetched); err != nil {
		t.Fatalf("Get session failed: %v", err)
	}
	fetched.Annotations = map[string]string{"note": "annotation-only"}
	fetched.Status.Phase = apiv1alpha1.SessionPhaseFailed // must be ignored by main resource Update
	if err := kubeClient.Update(ctx, &fetched); err != nil {
		t.Fatalf("Update metadata failed: %v", err)
	}
	if fetched.Generation != 1 {
		t.Fatalf("metadata-only Update bumped Generation to %d, want 1", fetched.Generation)
	}
	if fetched.Status.Phase != apiv1alpha1.SessionPhaseRunning || fetched.Status.Turns != 2 {
		t.Fatalf("main Update clobbered status: %+v", fetched.Status)
	}

	fetched.Spec.MaxSteps = 10
	if err := kubeClient.Update(ctx, &fetched); err != nil {
		t.Fatalf("Update spec failed: %v", err)
	}
	if fetched.Generation != 2 {
		t.Fatalf("spec Update Generation = %d, want 2", fetched.Generation)
	}

	// MergePatch on main resource and Status().Patch.
	patchBase := fetched.DeepCopy()
	fetched.Annotations["patched"] = "yes"
	if err := kubeClient.Patch(ctx, &fetched, client.MergeFrom(patchBase)); err != nil {
		t.Fatalf("MergePatch failed: %v", err)
	}
	if fetched.Annotations["patched"] != "yes" {
		t.Fatalf("expected annotation patched=yes, got %v", fetched.Annotations)
	}

	statusPatchBase := fetched.DeepCopy()
	fetched.Status.Phase = apiv1alpha1.SessionPhaseSucceeded
	fetched.Status.Outcome = apiv1alpha1.SessionOutcomeCompleted
	if err := kubeClient.Status().Patch(ctx, &fetched, client.MergeFrom(statusPatchBase)); err != nil {
		t.Fatalf("Status().Patch failed: %v", err)
	}
	if fetched.Status.Phase != apiv1alpha1.SessionPhaseSucceeded || fetched.Status.Outcome != apiv1alpha1.SessionOutcomeCompleted {
		t.Fatalf("unexpected status after Status().Patch: %+v", fetched.Status)
	}

	// JSONPatch on main resource.
	jsonPatch := client.RawPatch(types.JSONPatchType, []byte(`[{"op":"add","path":"/metadata/annotations/jsonPatched","value":"ok"}]`))
	if err := kubeClient.Patch(ctx, &fetched, jsonPatch); err != nil {
		t.Fatalf("JSONPatch failed: %v", err)
	}
	if fetched.Annotations["jsonPatched"] != "ok" {
		t.Fatalf("expected annotation jsonPatched=ok, got %v", fetched.Annotations)
	}

	// Create and update SessionMessage with MicroTime in ActiveToolExecution.
	message := &apiv1alpha1.SessionMessage{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "sess-1-0001",
			Namespace: "eval-runner",
			Labels: map[string]string{
				apiv1alpha1.LabelSession:    "sess-1",
				apiv1alpha1.LabelSessionRun: "run-1",
			},
		},
		Spec: apiv1alpha1.SessionMessageSpec{
			SessionName: "sess-1",
			RunName:     "run-1",
			Sequence:    1,
			Turn:        1,
			Role:        apiv1alpha1.SessionMessageRoleTool,
		},
	}
	if err := controllerutil.SetControllerReference(&fetched, message, scheme); err != nil {
		t.Fatalf("SetControllerReference failed: %v", err)
	}
	if err := kubeClient.Create(ctx, message); err != nil {
		t.Fatalf("Create SessionMessage failed: %v", err)
	}

	microTime := metav1.NewMicroTime(time.Date(2026, 12, 12, 11, 22, 33, 654321000, time.UTC))
	message.Status.Phase = apiv1alpha1.SessionMessagePhaseRunning
	message.Status.ActiveToolExecution = &apiv1alpha1.SessionToolExecution{
		CallIndex:   0,
		ExecutionID: "sess-1-0001-t00",
		StartedAt:   &microTime,
	}
	if err := kubeClient.Status().Update(ctx, message); err != nil {
		t.Fatalf("SessionMessage Status().Update failed: %v", err)
	}

	var fetchedMessage apiv1alpha1.SessionMessage
	if err := kubeClient.Get(ctx, types.NamespacedName{Namespace: "eval-runner", Name: "sess-1-0001"}, &fetchedMessage); err != nil {
		t.Fatalf("Get SessionMessage failed: %v", err)
	}
	if fetchedMessage.Status.ActiveToolExecution == nil || fetchedMessage.Status.ActiveToolExecution.StartedAt == nil {
		t.Fatalf("expected ActiveToolExecution.StartedAt to be preserved")
	}
	if !fetchedMessage.Status.ActiveToolExecution.StartedAt.Equal(&microTime) {
		t.Fatalf("ActiveToolExecution.StartedAt = %v, want %v", fetchedMessage.Status.ActiveToolExecution.StartedAt, microTime)
	}
}

func TestControllerRuntimeListAndFiltering(t *testing.T) {
	ctx := t.Context()
	_, _, kubeClient, _, _ := startTestServer(t, sessionserver.StoreOptions{})

	sessions := []struct {
		namespace string
		name      string
		runName   string
		tier      string
	}{
		{"ns-a", "sess-1", "run-1", "fast"},
		{"ns-a", "sess-2", "run-1", "slow"},
		{"ns-a", "sess-3", "run-2", "fast"},
		{"ns-b", "sess-4", "run-1", "fast"},
	}
	for _, item := range sessions {
		if err := kubeClient.Create(ctx, &apiv1alpha1.Session{
			ObjectMeta: metav1.ObjectMeta{
				Name:      item.name,
				Namespace: item.namespace,
				Labels: map[string]string{
					apiv1alpha1.LabelSessionRun: item.runName,
					"tier":                      item.tier,
				},
			},
			Spec: apiv1alpha1.SessionSpec{RunName: item.runName},
		}); err != nil {
			t.Fatalf("Create %s/%s failed: %v", item.namespace, item.name, err)
		}
	}

	// Cluster-wide list.
	var allList apiv1alpha1.SessionList
	if err := kubeClient.List(ctx, &allList); err != nil {
		t.Fatalf("cluster-wide List failed: %v", err)
	}
	if len(allList.Items) != 4 {
		t.Fatalf("cluster-wide List len = %d, want 4", len(allList.Items))
	}
	if allList.ResourceVersion == "" {
		t.Fatalf("expected List ResourceVersion to be set")
	}

	// Namespace + MatchingLabels list.
	var filteredList apiv1alpha1.SessionList
	if err := kubeClient.List(ctx, &filteredList,
		client.InNamespace("ns-a"),
		client.MatchingLabels{apiv1alpha1.LabelSessionRun: "run-1"},
	); err != nil {
		t.Fatalf("namespaced label List failed: %v", err)
	}
	if len(filteredList.Items) != 2 {
		t.Fatalf("filtered List len = %d, want 2", len(filteredList.Items))
	}

	// Multi-label selector (equality + set-based).
	selector, err := labels.Parse(apiv1alpha1.LabelSessionRun + "=run-1,tier in (fast)")
	if err != nil {
		t.Fatalf("labels.Parse failed: %v", err)
	}
	var setList apiv1alpha1.SessionList
	if err := kubeClient.List(ctx, &setList, client.InNamespace("ns-a"), client.MatchingLabelsSelector{Selector: selector}); err != nil {
		t.Fatalf("set-based label List failed: %v", err)
	}
	if len(setList.Items) != 1 || setList.Items[0].Name != "sess-1" {
		t.Fatalf("set-based List got %+v, want [sess-1]", setList.Items)
	}

	// Field selector on metadata.name.
	var fieldList apiv1alpha1.SessionList
	if err := kubeClient.List(ctx, &fieldList,
		client.InNamespace("ns-a"),
		client.MatchingFieldsSelector{Selector: fields.OneTermEqualSelector("metadata.name", "sess-3")},
	); err != nil {
		t.Fatalf("fieldSelector List failed: %v", err)
	}
	if len(fieldList.Items) != 1 || fieldList.Items[0].Name != "sess-3" {
		t.Fatalf("fieldSelector List got %+v, want [sess-3]", fieldList.Items)
	}

	// Pagination with limit & continue.
	var collected []string
	continueToken := ""
	pages := 0
	for {
		var page apiv1alpha1.SessionList
		if err := kubeClient.List(ctx, &page, client.InNamespace("ns-a"), client.Limit(2), client.Continue(continueToken)); err != nil {
			t.Fatalf("paginated List page %d failed: %v", pages, err)
		}
		pages++
		for _, item := range page.Items {
			collected = append(collected, item.Name)
		}
		if page.Continue == "" {
			break
		}
		continueToken = page.Continue
	}
	if pages != 2 || !reflect.DeepEqual(collected, []string{"sess-1", "sess-2", "sess-3"}) {
		t.Fatalf("paginated List pages=%d items=%v, want pages=2 items=[sess-1 sess-2 sess-3]", pages, collected)
	}

	// DeleteAllOf with namespace + MatchingLabels.
	if err := kubeClient.DeleteAllOf(ctx, &apiv1alpha1.Session{}, client.InNamespace("ns-a"), client.MatchingLabels{apiv1alpha1.LabelSessionRun: "run-1"}); err != nil {
		t.Fatalf("DeleteAllOf failed: %v", err)
	}
	var remaining apiv1alpha1.SessionList
	if err := kubeClient.List(ctx, &remaining, client.InNamespace("ns-a")); err != nil {
		t.Fatalf("List after DeleteAllOf failed: %v", err)
	}
	if len(remaining.Items) != 1 || remaining.Items[0].Name != "sess-3" {
		t.Fatalf("remaining items after DeleteAllOf = %+v, want [sess-3]", remaining.Items)
	}
}

func TestOwnerReferencesCascadeDeleteAndFinalizers(t *testing.T) {
	ctx := t.Context()
	_, _, kubeClient, _, scheme := startTestServer(t, sessionserver.StoreOptions{})

	createSessionWithMessages := func(name string, finalizers []string) (*apiv1alpha1.Session, []*apiv1alpha1.SessionMessage) {
		session := &apiv1alpha1.Session{
			ObjectMeta: metav1.ObjectMeta{
				Name:       name,
				Namespace:  "eval-runner",
				Finalizers: finalizers,
			},
			Spec: apiv1alpha1.SessionSpec{RunName: "run-1"},
		}
		if err := kubeClient.Create(ctx, session); err != nil {
			t.Fatalf("Create session %s failed: %v", name, err)
		}
		var messages []*apiv1alpha1.SessionMessage
		for sequence := 1; sequence <= 2; sequence++ {
			message := &apiv1alpha1.SessionMessage{
				ObjectMeta: metav1.ObjectMeta{
					Name:      name + "-msg-" + strconv.Itoa(sequence),
					Namespace: "eval-runner",
					Labels:    map[string]string{apiv1alpha1.LabelSession: name},
				},
				Spec: apiv1alpha1.SessionMessageSpec{
					SessionName: name,
					Sequence:    sequence,
					Role:        apiv1alpha1.SessionMessageRoleUser,
				},
			}
			if err := controllerutil.SetControllerReference(session, message, scheme); err != nil {
				t.Fatalf("SetControllerReference failed: %v", err)
			}
			if err := kubeClient.Create(ctx, message); err != nil {
				t.Fatalf("Create message %s failed: %v", message.Name, err)
			}
			messages = append(messages, message)
		}
		return session, messages
	}

	// Default (Background) deletion cascades to owned SessionMessages.
	cascadeSession, cascadeMessages := createSessionWithMessages("sess-cascade", nil)
	if err := kubeClient.Delete(ctx, cascadeSession); err != nil {
		t.Fatalf("Delete cascadeSession failed: %v", err)
	}
	for _, message := range cascadeMessages {
		var check apiv1alpha1.SessionMessage
		if err := kubeClient.Get(ctx, client.ObjectKeyFromObject(message), &check); !apierrors.IsNotFound(err) {
			t.Fatalf("expected owned message %s to be cascade deleted, err=%v", message.Name, err)
		}
	}

	// Orphan propagation keeps owned SessionMessages alive and clears the deleted ownerReference.
	orphanSession, orphanMessages := createSessionWithMessages("sess-orphan", nil)
	if err := kubeClient.Delete(ctx, orphanSession, client.PropagationPolicy(metav1.DeletePropagationOrphan)); err != nil {
		t.Fatalf("Delete orphanSession failed: %v", err)
	}
	for _, message := range orphanMessages {
		var check apiv1alpha1.SessionMessage
		if err := kubeClient.Get(ctx, client.ObjectKeyFromObject(message), &check); err != nil {
			t.Fatalf("expected orphaned message %s to remain, err=%v", message.Name, err)
		}
		if len(check.OwnerReferences) != 0 {
			t.Fatalf("expected orphaned message %s ownerReferences cleared, got %+v", message.Name, check.OwnerReferences)
		}
	}

	// Finalizer defers deletion until finalizers are removed, then cascades.
	finalizerSession, finalizerMessages := createSessionWithMessages("sess-finalizer", []string{"evalrunner.gke-labs.dev/hold"})
	if err := kubeClient.Delete(ctx, finalizerSession); err != nil {
		t.Fatalf("Delete finalizerSession failed: %v", err)
	}
	var pendingDelete apiv1alpha1.Session
	if err := kubeClient.Get(ctx, client.ObjectKeyFromObject(finalizerSession), &pendingDelete); err != nil {
		t.Fatalf("expected finalizerSession to remain until finalizer removed, err=%v", err)
	}
	if pendingDelete.DeletionTimestamp.IsZero() {
		t.Fatalf("expected DeletionTimestamp to be set on finalizerSession")
	}

	beforeFinalizerRemovalResourceVersion := mustParseInt64(t, pendingDelete.ResourceVersion)
	pendingDelete.Finalizers = nil
	if err := kubeClient.Update(ctx, &pendingDelete); err != nil {
		t.Fatalf("removing finalizer failed: %v", err)
	}
	afterFinalizerRemovalResourceVersion := mustParseInt64(t, pendingDelete.ResourceVersion)
	if afterFinalizerRemovalResourceVersion <= beforeFinalizerRemovalResourceVersion {
		t.Fatalf("finalizer-removal Update returned stale ResourceVersion %d <= %d", afterFinalizerRemovalResourceVersion, beforeFinalizerRemovalResourceVersion)
	}
	if err := kubeClient.Get(ctx, client.ObjectKeyFromObject(finalizerSession), &pendingDelete); !apierrors.IsNotFound(err) {
		t.Fatalf("expected finalizerSession to be deleted after finalizer removal, err=%v", err)
	}
	for _, message := range finalizerMessages {
		var check apiv1alpha1.SessionMessage
		if err := kubeClient.Get(ctx, client.ObjectKeyFromObject(message), &check); !apierrors.IsNotFound(err) {
			t.Fatalf("expected owned message %s to be cascade deleted after finalizer removal, err=%v", message.Name, err)
		}
	}
}

func TestControllerRuntimeWatch(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	_, _, kubeClient, _, _ := startTestServer(t, sessionserver.StoreOptions{
		MaxWatchEvents: 3,
	})

	// Initial empty list must return a non-zero ResourceVersion ("1") so watching from it
	// exercises SQL replay rather than colliding with Kubernetes's "0" watch sentinel.
	var initialList apiv1alpha1.SessionList
	if err := kubeClient.List(ctx, &initialList, client.InNamespace("eval-runner")); err != nil {
		t.Fatalf("initial List failed: %v", err)
	}
	if initialList.ResourceVersion != "1" {
		t.Fatalf("empty initial List ResourceVersion = %q, want \"1\"", initialList.ResourceVersion)
	}

	// Perform Create + Status().Update + Delete BEFORE starting the watch to verify full SQL replay.
	replayedSession := &apiv1alpha1.Session{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "sess-watch-replay",
			Namespace: "eval-runner",
			Labels:    map[string]string{apiv1alpha1.LabelSessionRun: "run-watch"},
		},
		Spec: apiv1alpha1.SessionSpec{RunName: "run-watch"},
	}
	if err := kubeClient.Create(ctx, replayedSession); err != nil {
		t.Fatalf("Create replayedSession failed: %v", err)
	}
	replayedSession.Status.Phase = apiv1alpha1.SessionPhaseRunning
	if err := kubeClient.Status().Update(ctx, replayedSession); err != nil {
		t.Fatalf("Status().Update replayedSession failed: %v", err)
	}
	if err := kubeClient.Delete(ctx, replayedSession); err != nil {
		t.Fatalf("Delete replayedSession failed: %v", err)
	}

	// Start watch from initialList.ResourceVersion ("1") with labelSelector.
	watcher, err := kubeClient.Watch(ctx, &apiv1alpha1.SessionList{},
		client.InNamespace("eval-runner"),
		client.MatchingLabels{apiv1alpha1.LabelSessionRun: "run-watch"},
		&client.ListOptions{Raw: &metav1.ListOptions{ResourceVersion: initialList.ResourceVersion}},
	)
	if err != nil {
		t.Fatalf("Watch failed: %v", err)
	}
	defer watcher.Stop()

	nextEvent := func() watch.Event {
		t.Helper()
		select {
		case event, ok := <-watcher.ResultChan():
			if !ok {
				t.Fatalf("watch channel closed unexpectedly")
			}
			return event
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for watch event")
			return watch.Event{}
		}
	}

	// 1. Replayed ADDED, MODIFIED, and DELETED events from SQLite watch_events.
	event := nextEvent()
	if event.Type != watch.Added || event.Object.(*apiv1alpha1.Session).Name != "sess-watch-replay" {
		t.Fatalf("replayed event 1 = (%q, %v), want (ADDED, sess-watch-replay)", event.Type, event.Object)
	}
	event = nextEvent()
	if event.Type != watch.Modified || event.Object.(*apiv1alpha1.Session).Status.Phase != apiv1alpha1.SessionPhaseRunning {
		t.Fatalf("replayed event 2 = (%q, %v), want (MODIFIED, Running)", event.Type, event.Object)
	}
	event = nextEvent()
	if event.Type != watch.Deleted || event.Object.(*apiv1alpha1.Session).Name != "sess-watch-replay" {
		t.Fatalf("replayed event 3 = (%q, %v), want (DELETED, sess-watch-replay)", event.Type, event.Object)
	}

	// 2. Live ADDED, MODIFIED, and DELETED events.
	liveSession := &apiv1alpha1.Session{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "sess-watch-live",
			Namespace: "eval-runner",
			Labels:    map[string]string{apiv1alpha1.LabelSessionRun: "run-watch"},
		},
		Spec: apiv1alpha1.SessionSpec{RunName: "run-watch"},
	}
	if err := kubeClient.Create(ctx, liveSession); err != nil {
		t.Fatalf("Create liveSession failed: %v", err)
	}
	event = nextEvent()
	if event.Type != watch.Added || event.Object.(*apiv1alpha1.Session).Name != "sess-watch-live" {
		t.Fatalf("live ADDED event = (%q, %v), want (ADDED, sess-watch-live)", event.Type, event.Object)
	}

	liveSession.Status.Phase = apiv1alpha1.SessionPhaseRunning
	if err := kubeClient.Status().Update(ctx, liveSession); err != nil {
		t.Fatalf("Status().Update liveSession failed: %v", err)
	}
	event = nextEvent()
	if event.Type != watch.Modified || event.Object.(*apiv1alpha1.Session).Status.Phase != apiv1alpha1.SessionPhaseRunning {
		t.Fatalf("live MODIFIED event = (%q, %v), want (MODIFIED, Running)", event.Type, event.Object)
	}

	// 3. Label selector transition: entering emits ADDED, exiting emits synthetic DELETED
	//    with the newly allocated ResourceVersion (never rewinding to the stale RV).
	otherSession := &apiv1alpha1.Session{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "sess-watch-other",
			Namespace: "eval-runner",
			Labels:    map[string]string{apiv1alpha1.LabelSessionRun: "run-other"},
		},
		Spec: apiv1alpha1.SessionSpec{RunName: "run-other"},
	}
	if err := kubeClient.Create(ctx, otherSession); err != nil {
		t.Fatalf("Create otherSession failed: %v", err)
	}

	patchBase := otherSession.DeepCopy()
	otherSession.Labels[apiv1alpha1.LabelSessionRun] = "run-watch"
	if err := kubeClient.Patch(ctx, otherSession, client.MergeFrom(patchBase)); err != nil {
		t.Fatalf("Patch adding matching label failed: %v", err)
	}
	event = nextEvent()
	addedSession := event.Object.(*apiv1alpha1.Session)
	if event.Type != watch.Added || addedSession.Name != "sess-watch-other" {
		t.Fatalf("label-enter event = (%q, %v), want (ADDED, sess-watch-other)", event.Type, event.Object)
	}
	addedResourceVersion := mustParseInt64(t, addedSession.ResourceVersion)

	patchBase = otherSession.DeepCopy()
	otherSession.Labels[apiv1alpha1.LabelSessionRun] = "run-other"
	if err := kubeClient.Patch(ctx, otherSession, client.MergeFrom(patchBase)); err != nil {
		t.Fatalf("Patch removing matching label failed: %v", err)
	}
	event = nextEvent()
	deletedSession := event.Object.(*apiv1alpha1.Session)
	if event.Type != watch.Deleted || deletedSession.Name != "sess-watch-other" {
		t.Fatalf("label-exit event = (%q, %v), want (DELETED, sess-watch-other)", event.Type, event.Object)
	}
	deletedResourceVersion := mustParseInt64(t, deletedSession.ResourceVersion)
	if deletedResourceVersion <= addedResourceVersion {
		t.Fatalf("label-exit synthetic DELETED emitted stale ResourceVersion %d <= %d", deletedResourceVersion, addedResourceVersion)
	}

	if err := kubeClient.Delete(ctx, liveSession); err != nil {
		t.Fatalf("Delete liveSession failed: %v", err)
	}
	event = nextEvent()
	if event.Type != watch.Deleted || event.Object.(*apiv1alpha1.Session).Name != "sess-watch-live" {
		t.Fatalf("delete event = (%q, %v), want (DELETED, sess-watch-live)", event.Type, event.Object)
	}

	// 4. Automatic compaction (after >3 writes with MaxWatchEvents=3) expires RV "1" with 410 Gone.
	expiredWatcher, err := kubeClient.Watch(ctx, &apiv1alpha1.SessionList{},
		client.InNamespace("eval-runner"),
		&client.ListOptions{Raw: &metav1.ListOptions{ResourceVersion: "1"}},
	)
	if err == nil {
		expiredWatcher.Stop()
		t.Fatalf("expected ResourceExpired error watching compacted ResourceVersion 1, got nil")
	}
	if !apierrors.IsResourceExpired(err) {
		t.Fatalf("expected apierrors.IsResourceExpired for compacted ResourceVersion, got %v", err)
	}

	// 5. Watching a future ResourceVersion newer than currentResourceVersion returns 410 Gone.
	futureWatcher, err := kubeClient.Watch(ctx, &apiv1alpha1.SessionList{},
		client.InNamespace("eval-runner"),
		&client.ListOptions{Raw: &metav1.ListOptions{ResourceVersion: "999999"}},
	)
	if err == nil {
		futureWatcher.Stop()
		t.Fatalf("expected ResourceExpired error watching future ResourceVersion, got nil")
	}
	if !apierrors.IsResourceExpired(err) {
		t.Fatalf("expected apierrors.IsResourceExpired for future ResourceVersion, got %v", err)
	}
}

func TestControllerRuntimeInformerCache(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	_, _, directClient, restConfig, scheme := startTestServer(t, sessionserver.StoreOptions{})

	// Seed an object before the informer starts to verify initial list/WatchList sync.
	seedSession := &apiv1alpha1.Session{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "sess-seed",
			Namespace: "eval-runner",
			Labels:    map[string]string{apiv1alpha1.LabelSessionRun: "run-cache"},
		},
		Spec: apiv1alpha1.SessionSpec{
			RunName:     "run-cache",
			Instruction: "initial",
		},
	}
	if err := directClient.Create(ctx, seedSession); err != nil {
		t.Fatalf("Create seedSession failed: %v", err)
	}

	informerCache, err := cache.New(restConfig, cache.Options{
		Scheme: scheme,
		DefaultNamespaces: map[string]cache.Config{
			"eval-runner": {},
		},
	})
	if err != nil {
		t.Fatalf("cache.New failed: %v", err)
	}

	if _, err := informerCache.GetInformer(ctx, &apiv1alpha1.Session{}, cache.BlockUntilSynced(false)); err != nil {
		t.Fatalf("GetInformer Session failed: %v", err)
	}
	if _, err := informerCache.GetInformer(ctx, &apiv1alpha1.SessionMessage{}, cache.BlockUntilSynced(false)); err != nil {
		t.Fatalf("GetInformer SessionMessage failed: %v", err)
	}

	cacheDone := make(chan error, 1)
	go func() {
		cacheDone <- informerCache.Start(ctx)
	}()

	if !informerCache.WaitForCacheSync(ctx) {
		t.Fatalf("WaitForCacheSync returned false")
	}

	// Verify seeded object is immediately visible through the informer cache.
	var cachedSeed apiv1alpha1.Session
	if err := informerCache.Get(ctx, types.NamespacedName{Namespace: "eval-runner", Name: "sess-seed"}, &cachedSeed); err != nil {
		t.Fatalf("informerCache.Get seedSession failed: %v", err)
	}
	if cachedSeed.Spec.Instruction != "initial" {
		t.Fatalf("cached seed instruction = %q, want initial", cachedSeed.Spec.Instruction)
	}

	// Mutate via directClient and verify the informer observes live ADDED, MODIFIED, and DELETED events.
	liveMessage := &apiv1alpha1.SessionMessage{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "sess-seed-0001",
			Namespace: "eval-runner",
			Labels:    map[string]string{apiv1alpha1.LabelSession: "sess-seed"},
		},
		Spec: apiv1alpha1.SessionMessageSpec{
			SessionName: "sess-seed",
			Sequence:    1,
			Role:        apiv1alpha1.SessionMessageRoleAssistant,
		},
	}
	if err := directClient.Create(ctx, liveMessage); err != nil {
		t.Fatalf("Create liveMessage failed: %v", err)
	}

	waitForCondition(t, 5*time.Second, "informer sees created SessionMessage", func() bool {
		var cached apiv1alpha1.SessionMessage
		return informerCache.Get(ctx, client.ObjectKeyFromObject(liveMessage), &cached) == nil
	})

	liveMessage.Status.Phase = apiv1alpha1.SessionMessagePhaseCompleted
	liveMessage.Status.Text = "finished"
	if err := directClient.Status().Update(ctx, liveMessage); err != nil {
		t.Fatalf("Status().Update liveMessage failed: %v", err)
	}

	waitForCondition(t, 5*time.Second, "informer sees updated SessionMessage status", func() bool {
		var cached apiv1alpha1.SessionMessage
		if err := informerCache.Get(ctx, client.ObjectKeyFromObject(liveMessage), &cached); err != nil {
			return false
		}
		return cached.Status.Phase == apiv1alpha1.SessionMessagePhaseCompleted && cached.Status.Text == "finished"
	})

	if err := directClient.Delete(ctx, liveMessage); err != nil {
		t.Fatalf("Delete liveMessage failed: %v", err)
	}

	waitForCondition(t, 5*time.Second, "informer sees deleted SessionMessage", func() bool {
		var cached apiv1alpha1.SessionMessage
		err := informerCache.Get(ctx, client.ObjectKeyFromObject(liveMessage), &cached)
		return apierrors.IsNotFound(err)
	})

	cancel()
	select {
	case err := <-cacheDone:
		if err != nil {
			t.Fatalf("informerCache.Start returned error on shutdown: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for informerCache shutdown")
	}
}

func TestSQLitePersistenceAcrossRestart(t *testing.T) {
	ctx := t.Context()
	databasePath := filepath.Join(t.TempDir(), "persistent", "sessions.db")

	// Start first server instance and write data.
	store1, err := sessionserver.OpenStore(sessionserver.StoreOptions{Path: databasePath})
	if err != nil {
		t.Fatalf("OpenStore 1 failed: %v", err)
	}
	server1 := httptest.NewServer(sessionserver.NewServer(store1))
	scheme := newTestScheme(t)
	client1, err := client.New(&rest.Config{Host: server1.URL}, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatalf("client1 creation failed: %v", err)
	}

	session := &apiv1alpha1.Session{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "sess-persist",
			Namespace: "eval-runner",
			Labels:    map[string]string{apiv1alpha1.LabelSessionRun: "run-persist"},
		},
		Spec: apiv1alpha1.SessionSpec{
			RunName:     "run-persist",
			Instruction: "survive restart",
		},
	}
	if err := client1.Create(ctx, session); err != nil {
		t.Fatalf("Create failed: %v", err)
	}
	session.Status.Phase = apiv1alpha1.SessionPhaseRunning
	session.Status.Turns = 3
	if err := client1.Status().Update(ctx, session); err != nil {
		t.Fatalf("Status().Update failed: %v", err)
	}
	uidBeforeRestart := session.UID
	resourceVersionBeforeRestart := mustParseInt64(t, session.ResourceVersion)

	server1.Close()
	if err := store1.Close(); err != nil {
		t.Fatalf("store1.Close failed: %v", err)
	}

	// Reopen SQLite file in a brand-new server instance.
	_, _, client2, _, _ := startTestServer(t, sessionserver.StoreOptions{Path: databasePath})

	var restored apiv1alpha1.Session
	if err := client2.Get(ctx, types.NamespacedName{Namespace: "eval-runner", Name: "sess-persist"}, &restored); err != nil {
		t.Fatalf("Get after restart failed: %v", err)
	}
	if restored.UID != uidBeforeRestart {
		t.Fatalf("UID after restart = %q, want %q", restored.UID, uidBeforeRestart)
	}
	if restored.Spec.Instruction != "survive restart" || restored.Status.Phase != apiv1alpha1.SessionPhaseRunning || restored.Status.Turns != 3 {
		t.Fatalf("restored session mismatch: %+v", restored)
	}

	// Label index and ResourceVersion sequence continue cleanly after restart.
	var list apiv1alpha1.SessionList
	if err := client2.List(ctx, &list, client.InNamespace("eval-runner"), client.MatchingLabels{apiv1alpha1.LabelSessionRun: "run-persist"}); err != nil {
		t.Fatalf("List after restart failed: %v", err)
	}
	if len(list.Items) != 1 || list.Items[0].Name != "sess-persist" {
		t.Fatalf("List after restart got %+v, want [sess-persist]", list.Items)
	}

	restored.Status.Turns = 4
	if err := client2.Status().Update(ctx, &restored); err != nil {
		t.Fatalf("Status().Update after restart failed: %v", err)
	}
	resourceVersionAfterRestart := mustParseInt64(t, restored.ResourceVersion)
	if resourceVersionAfterRestart <= resourceVersionBeforeRestart {
		t.Fatalf("expected ResourceVersion to increase monotonically across restart: got %d <= %d", resourceVersionAfterRestart, resourceVersionBeforeRestart)
	}
}

func mustParseInt64(t *testing.T, raw string) int64 {
	t.Helper()
	value, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		t.Fatalf("invalid int64 %q: %v", raw, err)
	}
	return value
}

func waitForCondition(t *testing.T, timeout time.Duration, description string, check func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if check() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for condition: %s", description)
}
