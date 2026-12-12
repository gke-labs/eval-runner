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
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlcontroller "sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/agent"
	"github.com/gke-labs/eval-runner/pkg/modelclient/gemini"
)

const (
	sessionControllerMaxConcurrentReconciles = 16
	sessionTimeoutMessage                    = "agent loop stopped: timeout"
	sessionMaxStepsMessage                   = "agent loop stopped: step bound reached"
)

// SessionReconciler reconciles Session objects as a pure state machine over Session
// and its owned SessionMessage sequence. Individual SessionMessage execution is handled
// by SessionMessageReconciler.
type SessionReconciler struct {
	client.Client
	APIReader client.Reader
	Scheme    *runtime.Scheme

	// Now overrides the current clock for deterministic unit tests.
	Now func() time.Time
}

// DefaultSessionModelConstructor constructs the agent model for a Session from its spec.model.
func DefaultSessionModelConstructor(geminiAPIKey string) func(session *v1alpha1.Session) (agent.Model, error) {
	return func(session *v1alpha1.Session) (agent.Model, error) {
		if session == nil {
			return nil, errors.New("session is required")
		}
		return newAgentModelForName(session.Spec.Model, geminiAPIKey)
	}
}

func newAgentModelForName(modelName, geminiAPIKey string) (agent.Model, error) {
	if isMockModel(modelName) {
		return agent.NewScriptedModel(), nil
	}
	if !gemini.IsGeminiModel(modelName) {
		return nil, fmt.Errorf("unsupported model %q for agent task: only Gemini models are supported", modelName)
	}
	if geminiAPIKey == "" {
		return nil, errors.New("controller has no model credential")
	}
	return gemini.New(gemini.Options{
		Model:  modelName,
		APIKey: geminiAPIKey,
	})
}

// SessionMessageName deterministically names a SessionMessage for a parent Session and zero-based sequence index.
func SessionMessageName(sessionName string, sequence int) string {
	return fmt.Sprintf("%s-%04d", sessionName, sequence)
}

func sessionToolExecutionID(sessionName string, sequence, callIndex int) string {
	suffix := fmt.Sprintf("-%04d-t%02d", sequence, callIndex)
	const maxBaseAndSuffix = 120
	base := sessionName
	if len(base)+len(suffix) > maxBaseAndSuffix {
		sum := sha256.Sum256([]byte(sessionName))
		prefixLen := maxBaseAndSuffix - len(suffix) - 9
		if prefixLen < 1 {
			prefixLen = 1
		}
		trimmed := strings.TrimRight(base[:prefixLen], ".-")
		if trimmed == "" {
			trimmed = "s"
		}
		base = fmt.Sprintf("%s-%x", trimmed, sum[:4])
	}
	return base + suffix
}

func (r *SessionReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

func (r *SessionReconciler) uncachedReader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

// SetupWithManager registers the Session controller with the controller-runtime manager.
func (r *SessionReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		WithOptions(ctrlcontroller.Options{MaxConcurrentReconciles: sessionControllerMaxConcurrentReconciles}).
		For(&v1alpha1.Session{}).
		Owns(&v1alpha1.SessionMessage{}).
		Complete(r)
}

// Reconcile advances a single non-terminal Session by creating immutable SessionMessage objects
// in sequence, updating cumulative metrics, and finalizing the Session when a terminal condition is met.
func (r *SessionReconciler) Reconcile(ctx context.Context, request reconcile.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx).WithValues("session", request.NamespacedName)

	var session v1alpha1.Session
	if err := r.uncachedReader().Get(ctx, request.NamespacedName, &session); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}

	if !session.DeletionTimestamp.IsZero() || session.Status.Phase.IsTerminal() {
		return ctrl.Result{}, nil
	}

	if session.Status.Phase == "" || session.Status.Phase == v1alpha1.SessionPhasePending {
		startedAt := metav1.NewTime(r.now())
		session.Status.Phase = v1alpha1.SessionPhaseRunning
		if session.Status.StartedAt == nil {
			session.Status.StartedAt = &startedAt
		}
		session.Status.ObservedAt = &startedAt
		if err := r.Status().Update(ctx, &session); err != nil {
			return ctrl.Result{}, err
		}
	}

	messages, err := listSessionMessages(ctx, r.uncachedReader(), session.Namespace, session.Name)
	if err != nil {
		return ctrl.Result{}, err
	}

	for _, message := range messages {
		if message.Status.Phase == v1alpha1.SessionMessagePhaseFailed {
			outcome := r.failedSessionOutcome(&session, message)
			return ctrl.Result{}, r.finalizeSession(ctx, &session, messages, v1alpha1.SessionPhaseFailed, outcome, message.Status.Message)
		}
	}

	if len(messages) == 0 {
		if r.isSessionDeadlineExceeded(&session) {
			return ctrl.Result{}, r.finalizeSession(ctx, &session, messages, v1alpha1.SessionPhaseFailed, v1alpha1.SessionOutcomeDeadlineExceeded, sessionTimeoutMessage)
		}
		userSpec := v1alpha1.SessionMessageSpec{
			SessionName: session.Name,
			RunName:     session.Spec.RunName,
			Sequence:    0,
			Turn:        0,
			Role:        v1alpha1.SessionMessageRoleUser,
			Text:        session.Spec.Instruction,
		}
		userMessage, createErr := r.ensureSessionMessage(ctx, &session, userSpec)
		if createErr != nil {
			logger.Error(createErr, "failed to create initial user SessionMessage")
			return ctrl.Result{}, createErr
		}
		messages = append(messages, *userMessage)
		if err := r.updateRunningSessionStatus(ctx, &session, messages); err != nil {
			return ctrl.Result{}, err
		}
		return r.waitForMessageResult(&session), nil
	}

	lastMessage := messages[len(messages)-1]
	if lastMessage.Status.Phase != v1alpha1.SessionMessagePhaseCompleted {
		switch lastMessage.Status.Phase {
		case "", v1alpha1.SessionMessagePhasePending, v1alpha1.SessionMessagePhaseRunning:
			if r.isSessionDeadlineExceeded(&session) {
				return ctrl.Result{}, r.finalizeSession(ctx, &session, messages, v1alpha1.SessionPhaseFailed, v1alpha1.SessionOutcomeDeadlineExceeded, sessionTimeoutMessage)
			}
			if err := r.updateRunningSessionStatus(ctx, &session, messages); err != nil {
				return ctrl.Result{}, err
			}
			return r.waitForMessageResult(&session), nil
		default:
			return ctrl.Result{}, r.finalizeSession(ctx, &session, messages, v1alpha1.SessionPhaseFailed, v1alpha1.SessionOutcomeFailed, fmt.Sprintf("unexpected message phase %q", lastMessage.Status.Phase))
		}
	}

	maxSteps := int(session.Spec.MaxSteps)
	if maxSteps <= 0 {
		maxSteps = agent.DefaultMaxSteps
	}

	switch lastMessage.Spec.Role {
	case v1alpha1.SessionMessageRoleUser, v1alpha1.SessionMessageRoleTool:
		return r.scheduleNextModelTurn(ctx, &session, messages, lastMessage, maxSteps)
	case v1alpha1.SessionMessageRoleAssistant:
		if len(lastMessage.Status.ToolCalls) == 0 {
			return ctrl.Result{}, r.finalizeSession(ctx, &session, messages, v1alpha1.SessionPhaseSucceeded, v1alpha1.SessionOutcomeCompleted, "")
		}
		if r.isSessionDeadlineExceeded(&session) {
			return ctrl.Result{}, r.finalizeSession(ctx, &session, messages, v1alpha1.SessionPhaseFailed, v1alpha1.SessionOutcomeDeadlineExceeded, sessionTimeoutMessage)
		}
		toolSpec := v1alpha1.SessionMessageSpec{
			SessionName: session.Name,
			RunName:     session.Spec.RunName,
			Sequence:    lastMessage.Spec.Sequence + 1,
			Turn:        lastMessage.Spec.Turn,
			Role:        v1alpha1.SessionMessageRoleTool,
		}
		toolMessage, createErr := r.ensureSessionMessage(ctx, &session, toolSpec)
		if createErr != nil {
			logger.Error(createErr, "failed to create tool SessionMessage", "sequence", toolSpec.Sequence)
			return ctrl.Result{}, createErr
		}
		messages = append(messages, *toolMessage)
		if err := r.updateRunningSessionStatus(ctx, &session, messages); err != nil {
			return ctrl.Result{}, err
		}
		return r.waitForMessageResult(&session), nil
	default:
		return ctrl.Result{}, r.finalizeSession(ctx, &session, messages, v1alpha1.SessionPhaseFailed, v1alpha1.SessionOutcomeFailed, fmt.Sprintf("unexpected message role %q", lastMessage.Spec.Role))
	}
}

func (r *SessionReconciler) scheduleNextModelTurn(
	ctx context.Context,
	session *v1alpha1.Session,
	messages []v1alpha1.SessionMessage,
	lastMessage v1alpha1.SessionMessage,
	maxSteps int,
) (ctrl.Result, error) {
	completedTurns := countCompletedAssistantTurns(messages)
	if completedTurns >= maxSteps {
		return ctrl.Result{}, r.finalizeSession(ctx, session, messages, v1alpha1.SessionPhaseSucceeded, v1alpha1.SessionOutcomeMaxSteps, sessionMaxStepsMessage)
	}
	if r.isSessionDeadlineExceeded(session) {
		return ctrl.Result{}, r.finalizeSession(ctx, session, messages, v1alpha1.SessionPhaseFailed, v1alpha1.SessionOutcomeDeadlineExceeded, sessionTimeoutMessage)
	}

	assistantSpec := v1alpha1.SessionMessageSpec{
		SessionName: session.Name,
		RunName:     session.Spec.RunName,
		Sequence:    lastMessage.Spec.Sequence + 1,
		Turn:        int32(completedTurns + 1),
		Role:        v1alpha1.SessionMessageRoleAssistant,
	}
	assistantMessage, err := r.ensureSessionMessage(ctx, session, assistantSpec)
	if err != nil {
		return ctrl.Result{}, err
	}
	messages = append(messages, *assistantMessage)
	if err := r.updateRunningSessionStatus(ctx, session, messages); err != nil {
		return ctrl.Result{}, err
	}
	return r.waitForMessageResult(session), nil
}

func (r *SessionReconciler) ensureSessionMessage(
	ctx context.Context,
	session *v1alpha1.Session,
	spec v1alpha1.SessionMessageSpec,
) (*v1alpha1.SessionMessage, error) {
	messageName := SessionMessageName(session.Name, int(spec.Sequence))
	message := &v1alpha1.SessionMessage{
		ObjectMeta: metav1.ObjectMeta{
			Name:      messageName,
			Namespace: session.Namespace,
			Labels:    spec.Labels(),
		},
		Spec: spec,
	}
	if r.Scheme != nil {
		if err := controllerutil.SetControllerReference(session, message, r.Scheme); err != nil {
			return nil, fmt.Errorf("set owner reference on SessionMessage %s: %w", messageName, err)
		}
	}

	if err := r.Create(ctx, message); err != nil {
		if !apierrors.IsAlreadyExists(err) {
			return nil, fmt.Errorf("create SessionMessage %s: %w", messageName, err)
		}
		var existing v1alpha1.SessionMessage
		if getErr := r.uncachedReader().Get(ctx, types.NamespacedName{Namespace: session.Namespace, Name: messageName}, &existing); getErr != nil {
			return nil, fmt.Errorf("get existing SessionMessage %s: %w", messageName, getErr)
		}
		return &existing, nil
	}
	return message, nil
}

func (r *SessionReconciler) failedSessionOutcome(session *v1alpha1.Session, message v1alpha1.SessionMessage) v1alpha1.SessionOutcome {
	if message.Status.Message == sessionTimeoutMessage || r.isSessionDeadlineExceeded(session) {
		return v1alpha1.SessionOutcomeDeadlineExceeded
	}
	if message.Spec.Role == v1alpha1.SessionMessageRoleAssistant {
		return v1alpha1.SessionOutcomeModelError
	}
	return v1alpha1.SessionOutcomeFailed
}

func (r *SessionReconciler) waitForMessageResult(session *v1alpha1.Session) ctrl.Result {
	if session.Spec.Deadline == nil {
		return ctrl.Result{}
	}
	remaining := session.Spec.Deadline.Time.Sub(r.now())
	if remaining <= 0 {
		return ctrl.Result{Requeue: true}
	}
	return ctrl.Result{RequeueAfter: remaining}
}

func (r *SessionReconciler) updateRunningSessionStatus(ctx context.Context, session *v1alpha1.Session, messages []v1alpha1.SessionMessage) error {
	now := r.now()
	updated := session.DeepCopy()
	applySessionMetrics(&updated.Status, messages, now)
	updated.Status.Phase = v1alpha1.SessionPhaseRunning
	if sessionRunningStatusEqual(session.Status, updated.Status) {
		return nil
	}
	observedAt := metav1.NewTime(now)
	updated.Status.ObservedAt = &observedAt
	if err := r.Status().Update(ctx, updated); err != nil {
		return err
	}
	*session = *updated
	return nil
}

func sessionRunningStatusEqual(a, b v1alpha1.SessionStatus) bool {
	return a.Phase == b.Phase &&
		a.Outcome == b.Outcome &&
		a.Message == b.Message &&
		a.Turns == b.Turns &&
		a.MessageCount == b.MessageCount &&
		a.ModelDurationMilliseconds == b.ModelDurationMilliseconds &&
		a.ToolDurationMilliseconds == b.ToolDurationMilliseconds &&
		reflect.DeepEqual(a.Tokens, b.Tokens)
}

func (r *SessionReconciler) finalizeSession(
	ctx context.Context,
	session *v1alpha1.Session,
	messages []v1alpha1.SessionMessage,
	phase v1alpha1.SessionPhase,
	outcome v1alpha1.SessionOutcome,
	message string,
) error {
	now := r.now()
	finishedAt := metav1.NewTime(now)
	if session.Status.StartedAt == nil {
		session.Status.StartedAt = &finishedAt
	}
	applySessionMetrics(&session.Status, messages, now)
	session.Status.Phase = phase
	session.Status.Outcome = outcome
	session.Status.Message = message
	session.Status.FinishedAt = &finishedAt
	session.Status.ObservedAt = &finishedAt
	return r.Status().Update(ctx, session)
}

func (r *SessionReconciler) isSessionDeadlineExceeded(session *v1alpha1.Session) bool {
	return session.Spec.Deadline != nil && !r.now().Before(session.Spec.Deadline.Time)
}

func listSessionMessages(ctx context.Context, reader client.Reader, namespace, sessionName string) ([]v1alpha1.SessionMessage, error) {
	var messageList v1alpha1.SessionMessageList
	if err := reader.List(ctx, &messageList,
		client.InNamespace(namespace),
		client.MatchingLabels{v1alpha1.LabelSession: sessionName},
	); err != nil {
		return nil, fmt.Errorf("list SessionMessages for session %s: %w", sessionName, err)
	}
	sort.Slice(messageList.Items, func(i, j int) bool {
		if messageList.Items[i].Spec.Sequence != messageList.Items[j].Spec.Sequence {
			return messageList.Items[i].Spec.Sequence < messageList.Items[j].Spec.Sequence
		}
		return messageList.Items[i].Name < messageList.Items[j].Name
	})
	return messageList.Items, nil
}

func applySessionMetrics(sessionStatus *v1alpha1.SessionStatus, messages []v1alpha1.SessionMessage, now time.Time) {
	turns := 0
	var inputTokens, outputTokens int
	var modelDurationMilliseconds, toolDurationMilliseconds int64

	for _, message := range messages {
		if message.Spec.Role == v1alpha1.SessionMessageRoleAssistant &&
			message.Status.Phase == v1alpha1.SessionMessagePhaseCompleted {
			turns++
		}
		if message.Status.Tokens != nil {
			inputTokens += message.Status.Tokens.Input
			outputTokens += message.Status.Tokens.Output
		}
		modelDurationMilliseconds += message.Status.ModelDurationMilliseconds
		for _, toolResult := range message.Status.ToolResults {
			toolDurationMilliseconds += toolResult.DurationMilliseconds
		}
	}

	sessionStatus.Turns = int32(turns)
	sessionStatus.MessageCount = int32(len(messages))
	if inputTokens > 0 || outputTokens > 0 {
		sessionStatus.Tokens = &v1alpha1.EvalTokens{
			Input:  inputTokens,
			Output: outputTokens,
			Total:  inputTokens + outputTokens,
		}
	} else {
		sessionStatus.Tokens = nil
	}
	sessionStatus.ModelDurationMilliseconds = modelDurationMilliseconds
	sessionStatus.ToolDurationMilliseconds = toolDurationMilliseconds
	if sessionStatus.StartedAt != nil {
		elapsed := now.Sub(sessionStatus.StartedAt.Time)
		if elapsed < 0 {
			elapsed = 0
		}
		sessionStatus.DurationMilliseconds = elapsed.Milliseconds()
	}
}

func countCompletedAssistantTurns(messages []v1alpha1.SessionMessage) int {
	turns := 0
	for _, message := range messages {
		if message.Spec.Role == v1alpha1.SessionMessageRoleAssistant &&
			message.Status.Phase == v1alpha1.SessionMessagePhaseCompleted {
			turns++
		}
	}
	return turns
}

func findPrecedingAssistantMessage(messages []v1alpha1.SessionMessage, toolSequence int32) (v1alpha1.SessionMessage, bool) {
	for i := len(messages) - 1; i >= 0; i-- {
		if messages[i].Spec.Sequence < toolSequence && messages[i].Spec.Role == v1alpha1.SessionMessageRoleAssistant {
			return messages[i], true
		}
	}
	return v1alpha1.SessionMessage{}, false
}

func sessionToolCallsFromAgent(calls []agent.ToolCall) []v1alpha1.SessionToolCall {
	if len(calls) == 0 {
		return nil
	}
	toolCalls := make([]v1alpha1.SessionToolCall, len(calls))
	for i, toolCall := range calls {
		toolCalls[i] = v1alpha1.SessionToolCall{
			ID:      toolCall.ID,
			Command: toolCall.Command,
			Opaque:  toolCall.Opaque,
		}
	}
	return toolCalls
}

func tokensFromAgentResponse(response *agent.Response) *v1alpha1.EvalTokens {
	if response == nil || (response.InputTokens <= 0 && response.OutputTokens <= 0) {
		return nil
	}
	return &v1alpha1.EvalTokens{
		Input:  response.InputTokens,
		Output: response.OutputTokens,
		Total:  response.InputTokens + response.OutputTokens,
	}
}

func buildAgentMessagesFromSessionMessages(messages []v1alpha1.SessionMessage) []agent.Message {
	history := make([]agent.Message, 0, len(messages))
	for _, message := range messages {
		if message.Status.Phase != "" && message.Status.Phase != v1alpha1.SessionMessagePhaseCompleted {
			continue
		}
		switch message.Spec.Role {
		case v1alpha1.SessionMessageRoleUser:
			history = append(history, agent.Message{
				Role: agent.RoleUser,
				Text: message.Spec.Text,
			})
		case v1alpha1.SessionMessageRoleAssistant:
			var toolCalls []agent.ToolCall
			if len(message.Status.ToolCalls) > 0 {
				toolCalls = make([]agent.ToolCall, len(message.Status.ToolCalls))
				for i, call := range message.Status.ToolCalls {
					toolCalls[i] = agent.ToolCall{
						ID:      call.ID,
						Command: call.Command,
						Opaque:  call.Opaque,
					}
				}
			}
			history = append(history, agent.Message{
				Role:      agent.RoleAssistant,
				Text:      message.Status.Text,
				ToolCalls: toolCalls,
			})
		case v1alpha1.SessionMessageRoleTool:
			var toolResults []agent.ToolResult
			if len(message.Status.ToolResults) > 0 {
				toolResults = make([]agent.ToolResult, len(message.Status.ToolResults))
				for i, result := range message.Status.ToolResults {
					toolResults[i] = agent.ToolResult{
						ID:                   result.ID,
						Command:              result.Command,
						Output:               result.Output,
						ExitCode:             int(result.ExitCode),
						DurationMilliseconds: result.DurationMilliseconds,
					}
				}
			}
			history = append(history, agent.Message{
				Role:        agent.RoleTool,
				ToolResults: toolResults,
			})
		}
	}
	return history
}

// buildAgentOutcomeFromSession reconstructs the agentPhaseOutcome and agent.Result
// from a terminal Session and its ordered SessionMessage list so artifact storage and
// results.json enrichment match the existing agent record format.
func buildAgentOutcomeFromSession(session *v1alpha1.Session, messages []v1alpha1.SessionMessage) agentPhaseOutcome {
	sorted := append([]v1alpha1.SessionMessage(nil), messages...)
	sort.Slice(sorted, func(i, j int) bool {
		if sorted[i].Spec.Sequence != sorted[j].Spec.Sequence {
			return sorted[i].Spec.Sequence < sorted[j].Spec.Sequence
		}
		return sorted[i].Name < sorted[j].Name
	})

	result := &agent.Result{
		StopReason: sessionOutcomeToStopReason(session.Status.Outcome),
	}
	for i := 0; i < len(sorted); i++ {
		message := sorted[i]
		if message.Spec.Role != v1alpha1.SessionMessageRoleAssistant {
			continue
		}
		if message.Status.Phase != "" && message.Status.Phase != v1alpha1.SessionMessagePhaseCompleted {
			continue
		}
		step := agent.Step{
			Text:                      message.Status.Text,
			ModelDurationMilliseconds: message.Status.ModelDurationMilliseconds,
		}
		if message.Status.Tokens != nil {
			step.InputTokens = message.Status.Tokens.Input
			step.OutputTokens = message.Status.Tokens.Output
			result.InputTokens += message.Status.Tokens.Input
			result.OutputTokens += message.Status.Tokens.Output
		}
		if len(message.Status.ToolCalls) > 0 {
			step.ToolCalls = make([]agent.ToolCall, len(message.Status.ToolCalls))
			for j, call := range message.Status.ToolCalls {
				step.ToolCalls[j] = agent.ToolCall{
					ID:      call.ID,
					Command: call.Command,
					Opaque:  call.Opaque,
				}
			}
		}
		if i+1 < len(sorted) && sorted[i+1].Spec.Role == v1alpha1.SessionMessageRoleTool {
			toolMessage := sorted[i+1]
			if len(toolMessage.Status.ToolResults) > 0 {
				step.ToolResults = make([]agent.ToolResult, len(toolMessage.Status.ToolResults))
				for j, toolResult := range toolMessage.Status.ToolResults {
					step.ToolResults[j] = agent.ToolResult{
						ID:                   toolResult.ID,
						Command:              toolResult.Command,
						Output:               toolResult.Output,
						ExitCode:             int(toolResult.ExitCode),
						DurationMilliseconds: toolResult.DurationMilliseconds,
					}
				}
			}
		}
		result.Steps = append(result.Steps, step)
	}

	var duration time.Duration
	var startedAt *time.Time
	var finishedAt *time.Time
	if session.Status.StartedAt != nil && session.Status.FinishedAt != nil {
		duration = session.Status.FinishedAt.Sub(session.Status.StartedAt.Time)
		if duration < 0 {
			duration = 0
		}
		startTime := session.Status.StartedAt.Time.UTC()
		finishTime := session.Status.FinishedAt.Time.UTC()
		startedAt = &startTime
		finishedAt = &finishTime
	} else if session.Status.DurationMilliseconds > 0 {
		duration = time.Duration(session.Status.DurationMilliseconds) * time.Millisecond
	}

	outcome := agentPhaseOutcome{
		instruction: session.Spec.Instruction,
		duration:    duration,
		startedAt:   startedAt,
		finishedAt:  finishedAt,
		result:      result,
	}
	switch session.Status.Outcome {
	case v1alpha1.SessionOutcomeMaxSteps:
		outcome.loopEndingMessage = sessionMaxStepsMessage
	case v1alpha1.SessionOutcomeDeadlineExceeded, v1alpha1.SessionOutcomeCanceled:
		outcome.loopEndingMessage = sessionTimeoutMessage
	}
	return outcome
}

func sessionOutcomeToStopReason(outcome v1alpha1.SessionOutcome) agent.StopReason {
	switch outcome {
	case v1alpha1.SessionOutcomeCompleted:
		return agent.StopReasonCompleted
	case v1alpha1.SessionOutcomeMaxSteps:
		return agent.StopReasonMaxSteps
	case v1alpha1.SessionOutcomeDeadlineExceeded, v1alpha1.SessionOutcomeCanceled:
		return agent.StopReasonContextDone
	default:
		return agent.StopReasonModelError
	}
}
