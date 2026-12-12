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
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/go-logr/logr"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	sandboxv1beta1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlcontroller "sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/agent"
	"github.com/gke-labs/eval-runner/pkg/discovery"
	"github.com/gke-labs/eval-runner/pkg/modelcache"
	"github.com/gke-labs/eval-runner/pkg/pki"
	"github.com/gke-labs/eval-runner/pkg/replay"
	"github.com/gke-labs/eval-runner/pkg/sandboxclient"
)

const (
	sessionMessageControllerMaxConcurrentReconciles = 64
	sessionSandboxPollInterval                      = time.Second
	sessionToolPollInterval                         = 500 * time.Millisecond
	sessionDefaultRPCTimeout                        = 30 * time.Second
)

// permanentSessionError marks errors that should permanently fail a SessionMessage rather than
// returning a transient reconcile error for controller-runtime backoff retry.
type permanentSessionError struct {
	err error
}

func (e *permanentSessionError) Error() string {
	return e.err.Error()
}

func (e *permanentSessionError) Unwrap() error {
	return e.err
}

func newPermanentSessionError(err error) error {
	if err == nil {
		return nil
	}
	return &permanentSessionError{err: err}
}

func isPermanentSessionError(err error) bool {
	var target *permanentSessionError
	return errors.As(err, &target)
}

// SessionMessageReconciler executes individual non-terminal SessionMessage resources
// without holding any in-memory execution state:
//   - user messages transition directly to Completed;
//   - assistant messages invoke the model in a bounded worker goroutine and persist
//     outputs in a single atomic Status().Update with conflict retry;
//   - tool messages drive non-blocking StartAsync/PollAsync sandbox execution using
//     status.activeToolExecution and status.toolResults.
type SessionMessageReconciler struct {
	client.Client
	APIReader client.Reader
	Scheme    *runtime.Scheme

	ClientFactory sandboxclient.Factory
	// SandboxClient allows injecting a fake sandbox client directly in unit tests.
	SandboxClient sandboxclient.Client

	PKIManager *pki.Manager
	pkiMutex   sync.Mutex

	ControllerNamespace string
	SandboxNamespace    string

	// AgentModel overrides model construction in unit tests.
	AgentModel agent.Model
	// NewAgentModel constructs the agent model for a Session from its spec.model.
	NewAgentModel func(session *v1alpha1.Session) (agent.Model, error)

	// ModelCacheMode enables optional content-addressed LLM response caching ("off", "record", "replay").
	ModelCacheMode modelcache.Mode
	// ModelCacheStore backs the model cache when ModelCacheMode is "record" or "replay".
	ModelCacheStore modelcache.Store
	// ModelCacheNormalizer optionally overrides the default replay normalizer used by the model cache.
	ModelCacheNormalizer *replay.Normalizer
	modelCacheMu         sync.RWMutex

	// Logger optionally provides a fallback controller logger when none is present on the context.
	Logger logr.Logger

	// Now overrides the current clock for deterministic unit tests.
	Now func() time.Time

	MaxMessageBytes      int
	ExecutionStepTimeout time.Duration

	// Poll intervals override defaults for unit tests.
	SandboxPollInterval time.Duration
	ToolPollInterval    time.Duration
}

func (r *SessionMessageReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

func (r *SessionMessageReconciler) controllerNamespace() string {
	if r.ControllerNamespace != "" {
		return r.ControllerNamespace
	}
	return discovery.DefaultControllerNamespace
}

func (r *SessionMessageReconciler) sandboxNamespace() string {
	if r.SandboxNamespace != "" {
		return r.SandboxNamespace
	}
	return discovery.DefaultSandboxNamespace
}

func (r *SessionMessageReconciler) maxMessageBytes() int {
	if r.MaxMessageBytes > 0 {
		return r.MaxMessageBytes
	}
	return discovery.MaxMessageBytes
}

func (r *SessionMessageReconciler) rpcTimeout() time.Duration {
	if r.ExecutionStepTimeout > 0 {
		return r.ExecutionStepTimeout
	}
	return sessionDefaultRPCTimeout
}

func (r *SessionMessageReconciler) sandboxPollInterval() time.Duration {
	if r.SandboxPollInterval > 0 {
		return r.SandboxPollInterval
	}
	return sessionSandboxPollInterval
}

func (r *SessionMessageReconciler) toolPollInterval() time.Duration {
	if r.ToolPollInterval > 0 {
		return r.ToolPollInterval
	}
	return sessionToolPollInterval
}

func (r *SessionMessageReconciler) effectivePollInterval(session *v1alpha1.Session, baseInterval time.Duration, commandStartedAt *time.Time) time.Duration {
	return r.effectivePollIntervalAt(session, baseInterval, commandStartedAt, r.now())
}

func (r *SessionMessageReconciler) effectivePollIntervalAt(session *v1alpha1.Session, baseInterval time.Duration, commandStartedAt *time.Time, now time.Time) time.Duration {
	interval := baseInterval
	if session.Spec.Deadline != nil {
		if remaining := session.Spec.Deadline.Time.Sub(now); remaining > 0 && remaining < interval {
			interval = remaining
		}
	}
	if commandStartedAt != nil {
		commandTimeout := r.commandTimeout(session)
		if remaining := commandTimeout - now.Sub(*commandStartedAt); remaining > 0 && remaining < interval {
			interval = remaining
		}
	}
	if interval <= 0 {
		return time.Millisecond
	}
	return interval
}

func (r *SessionMessageReconciler) commandTimeout(session *v1alpha1.Session) time.Duration {
	if session.Spec.CommandTimeoutSeconds > 0 {
		return time.Duration(session.Spec.CommandTimeoutSeconds) * time.Second
	}
	return agent.DefaultCommandTimeout
}

func (r *SessionMessageReconciler) maxOutputBytes(session *v1alpha1.Session) int {
	if session.Spec.MaxOutputBytes > 0 {
		return session.Spec.MaxOutputBytes
	}
	return agent.DefaultMaxOutputBytes
}

func (r *SessionMessageReconciler) uncachedReader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

func (r *SessionMessageReconciler) pki() *pki.Manager {
	r.pkiMutex.Lock()
	defer r.pkiMutex.Unlock()
	if r.PKIManager == nil {
		r.PKIManager = pki.NewManager(r.Client, r.controllerNamespace(), r.sandboxNamespace())
	}
	return r.PKIManager
}

// UpdateModelCacheMode updates the active model cache mode safely at runtime.
func (r *SessionMessageReconciler) UpdateModelCacheMode(mode modelcache.Mode) {
	r.modelCacheMu.Lock()
	r.ModelCacheMode = mode
	r.modelCacheMu.Unlock()
}

func (r *SessionMessageReconciler) modelCacheMode() modelcache.Mode {
	r.modelCacheMu.RLock()
	defer r.modelCacheMu.RUnlock()
	return r.ModelCacheMode
}

func (r *SessionMessageReconciler) loggerFromContext(ctx context.Context) logr.Logger {
	if ctx != nil {
		if logger, err := logr.FromContext(ctx); err == nil && logger.GetSink() != nil {
			return logger
		}
	}
	if r.Logger.GetSink() != nil {
		return r.Logger
	}
	return log.FromContext(ctx)
}

func (r *SessionMessageReconciler) agentModelForSession(ctx context.Context, session *v1alpha1.Session) (agent.Model, error) {
	var baseModel agent.Model
	if r.AgentModel != nil {
		baseModel = r.AgentModel
	} else {
		if r.NewAgentModel == nil {
			return nil, errors.New("agent model constructor is not configured")
		}
		var err error
		baseModel, err = r.NewAgentModel(session)
		if err != nil {
			return nil, err
		}
	}
	logger := r.loggerFromContext(ctx)
	modelName := ""
	runName := ""
	sessionName := ""
	var annotations map[string]string
	if session != nil {
		modelName = session.Spec.Model
		runName = session.Spec.RunName
		sessionName = session.Name
		annotations = session.Annotations
	}
	mode := resolveAnnotationModelCacheMode(
		annotations,
		r.modelCacheMode(),
		logger,
		"session", sessionName,
		"runName", runName,
	)
	if mode == "" || mode == modelcache.ModeOff || r.ModelCacheStore == nil {
		return baseModel, nil
	}
	return modelcache.WrapModel(baseModel, modelcache.ModelOptions{
		Mode:       mode,
		Model:      modelName,
		RunName:    runName,
		Store:      r.ModelCacheStore,
		Normalizer: r.ModelCacheNormalizer,
		Logger:     logger,
	}), nil
}

func (r *SessionMessageReconciler) isSessionDeadlineExceeded(session *v1alpha1.Session) bool {
	return session.Spec.Deadline != nil && !r.now().Before(session.Spec.Deadline.Time)
}

func (r *SessionMessageReconciler) deadlineContext(ctx context.Context, session *v1alpha1.Session) (context.Context, context.CancelFunc) {
	if session.Spec.Deadline == nil {
		return context.WithCancel(ctx)
	}
	remaining := session.Spec.Deadline.Time.Sub(r.now())
	if remaining <= 0 {
		expiredContext, cancel := context.WithTimeout(ctx, 0)
		return expiredContext, cancel
	}
	return context.WithTimeout(ctx, remaining)
}

func (r *SessionMessageReconciler) rpcContext(ctx context.Context, session *v1alpha1.Session) (context.Context, context.CancelFunc) {
	timeout := r.rpcTimeout()
	if session.Spec.Deadline != nil {
		remaining := session.Spec.Deadline.Time.Sub(r.now())
		if remaining <= 0 {
			return context.WithTimeout(ctx, 0)
		}
		if remaining < timeout {
			timeout = remaining
		}
	}
	return context.WithTimeout(ctx, timeout)
}

// SetupWithManager registers the SessionMessage controller with the controller-runtime manager.
func (r *SessionMessageReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		WithOptions(ctrlcontroller.Options{MaxConcurrentReconciles: sessionMessageControllerMaxConcurrentReconciles}).
		For(&v1alpha1.SessionMessage{}).
		Complete(r)
}

// Reconcile advances a single non-terminal SessionMessage through its role-specific lifecycle.
func (r *SessionMessageReconciler) Reconcile(ctx context.Context, request reconcile.Request) (ctrl.Result, error) {
	var message v1alpha1.SessionMessage
	if err := r.uncachedReader().Get(ctx, request.NamespacedName, &message); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}

	if !message.DeletionTimestamp.IsZero() || message.Status.Phase.IsTerminal() {
		return ctrl.Result{}, nil
	}

	if message.Spec.SessionName == "" {
		return ctrl.Result{}, r.failMessage(ctx, &message, "sessionMessage spec.sessionName is required", r.now())
	}

	var session v1alpha1.Session
	sessionKey := types.NamespacedName{Namespace: message.Namespace, Name: message.Spec.SessionName}
	if err := r.uncachedReader().Get(ctx, sessionKey, &session); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}

	if !session.DeletionTimestamp.IsZero() || session.Status.Phase.IsTerminal() {
		return ctrl.Result{}, nil
	}

	switch message.Spec.Role {
	case v1alpha1.SessionMessageRoleUser:
		return r.reconcileUserMessage(ctx, &message)
	case v1alpha1.SessionMessageRoleAssistant:
		return r.reconcileAssistantMessage(ctx, &session, &message)
	case v1alpha1.SessionMessageRoleTool:
		return r.reconcileToolMessage(ctx, &session, &message)
	default:
		return ctrl.Result{}, r.failMessage(ctx, &message, fmt.Sprintf("unexpected message role %q", message.Spec.Role), r.now())
	}
}

func (r *SessionMessageReconciler) reconcileUserMessage(
	ctx context.Context,
	message *v1alpha1.SessionMessage,
) (ctrl.Result, error) {
	now := metav1.NewTime(r.now())
	err := r.updateMessageStatusWithConflictRetry(ctx, message, func(latest *v1alpha1.SessionMessage) {
		latest.Status.Phase = v1alpha1.SessionMessagePhaseCompleted
		if latest.Status.StartedAt == nil {
			latest.Status.StartedAt = &now
		}
		latest.Status.FinishedAt = &now
	})
	return ctrl.Result{}, err
}

func (r *SessionMessageReconciler) reconcileAssistantMessage(
	ctx context.Context,
	session *v1alpha1.Session,
	message *v1alpha1.SessionMessage,
) (ctrl.Result, error) {
	if r.isSessionDeadlineExceeded(session) {
		return ctrl.Result{}, r.failMessage(ctx, message, sessionTimeoutMessage, r.now())
	}

	agentModel, err := r.agentModelForSession(ctx, session)
	if err != nil {
		return ctrl.Result{}, r.failMessage(ctx, message, truncateMessage(err.Error(), r.maxMessageBytes()), r.now())
	}

	messages, err := listSessionMessages(ctx, r.uncachedReader(), session.Namespace, session.Name)
	if err != nil {
		return ctrl.Result{}, err
	}
	preceding := make([]v1alpha1.SessionMessage, 0, len(messages))
	for _, candidate := range messages {
		if candidate.Spec.Sequence < message.Spec.Sequence {
			preceding = append(preceding, candidate)
		}
	}
	history := buildAgentMessagesFromSessionMessages(preceding)

	if message.Status.Phase != v1alpha1.SessionMessagePhaseRunning {
		startedAt := metav1.NewTime(r.now())
		if err := r.updateMessageStatusWithConflictRetry(ctx, message, func(latest *v1alpha1.SessionMessage) {
			latest.Status.Phase = v1alpha1.SessionMessagePhaseRunning
			if latest.Status.StartedAt == nil {
				latest.Status.StartedAt = &startedAt
			}
		}); err != nil {
			return ctrl.Result{}, err
		}
		if message.Status.Phase.IsTerminal() {
			return ctrl.Result{}, nil
		}
	}

	callCtx, cancel := r.deadlineContext(ctx, session)
	callStartTime := r.now()
	response, generateErr := agentModel.Generate(callCtx, agent.Request{
		SystemInstruction: session.Spec.SystemPrompt,
		Messages:          history,
	})
	finishedTime := r.now()
	callCtxErr := callCtx.Err()
	cancel()

	// If controller-runtime canceled the reconcile context (e.g., manager shutdown), leave
	// the message Running so the next controller instance can resume it cleanly.
	if ctx.Err() != nil {
		return ctrl.Result{}, ctx.Err()
	}

	if callCtxErr != nil || r.isSessionDeadlineExceeded(session) {
		return ctrl.Result{}, r.failMessage(ctx, message, sessionTimeoutMessage, finishedTime)
	}

	if generateErr != nil || response == nil {
		if generateErr == nil {
			generateErr = errors.New("model returned nil response")
		}
		return ctrl.Result{}, r.failMessage(ctx, message, truncateMessage(generateErr.Error(), r.maxMessageBytes()), finishedTime)
	}

	modelDuration := finishedTime.Sub(callStartTime)
	if modelDuration < 0 {
		modelDuration = 0
	}
	toolCalls := sessionToolCallsFromAgent(response.ToolCalls)
	tokens := tokensFromAgentResponse(response)
	startedAt := metav1.NewTime(callStartTime)
	finishedAt := metav1.NewTime(finishedTime)

	err = r.updateMessageStatusWithConflictRetry(ctx, message, func(latest *v1alpha1.SessionMessage) {
		latest.Status.Phase = v1alpha1.SessionMessagePhaseCompleted
		latest.Status.Message = ""
		latest.Status.Text = response.Text
		latest.Status.ToolCalls = toolCalls
		latest.Status.ModelDurationMilliseconds = modelDuration.Milliseconds()
		latest.Status.Tokens = tokens
		if latest.Status.StartedAt == nil {
			latest.Status.StartedAt = &startedAt
		}
		latest.Status.FinishedAt = &finishedAt
	})
	return ctrl.Result{}, err
}

func (r *SessionMessageReconciler) reconcileToolMessage(
	ctx context.Context,
	session *v1alpha1.Session,
	toolMessage *v1alpha1.SessionMessage,
) (ctrl.Result, error) {
	logger := log.FromContext(ctx).WithValues("session", session.Name, "sessionMessage", toolMessage.Name)

	messages, err := listSessionMessages(ctx, r.uncachedReader(), session.Namespace, session.Name)
	if err != nil {
		return ctrl.Result{}, err
	}
	assistantMessage, found := findPrecedingAssistantMessage(messages, toolMessage.Spec.Sequence)
	if !found || len(assistantMessage.Status.ToolCalls) == 0 {
		return ctrl.Result{}, r.failMessage(ctx, toolMessage, fmt.Sprintf("missing preceding assistant tool calls for sequence %d", toolMessage.Spec.Sequence), r.now())
	}

	completedCount := len(toolMessage.Status.ToolResults)
	if completedCount >= len(assistantMessage.Status.ToolCalls) {
		return ctrl.Result{}, r.completeToolMessage(ctx, toolMessage)
	}

	if r.isSessionDeadlineExceeded(session) {
		return ctrl.Result{}, r.failMessage(ctx, toolMessage, sessionTimeoutMessage, r.now())
	}

	sandboxClient, ready, clientErr := r.newSandboxClient(ctx, session)
	if clientErr != nil {
		if isPermanentSessionError(clientErr) {
			return ctrl.Result{}, r.failMessage(ctx, toolMessage, truncateMessage(clientErr.Error(), r.maxMessageBytes()), r.now())
		}
		logger.Error(clientErr, "transient error connecting to sandbox for tool execution")
		return ctrl.Result{}, clientErr
	}
	if !ready {
		return ctrl.Result{RequeueAfter: r.effectivePollInterval(session, r.sandboxPollInterval(), nil)}, nil
	}
	defer func() {
		if closeErr := sandboxClient.Close(); closeErr != nil {
			logger.Error(closeErr, "failed to close sandbox client")
		}
	}()

	active := toolMessage.Status.ActiveToolExecution
	if active == nil || active.CallIndex < completedCount {
		return r.startNextAsyncToolCall(ctx, session, toolMessage, assistantMessage, completedCount, sandboxClient)
	}
	return r.pollActiveAsyncToolCall(ctx, session, toolMessage, assistantMessage, completedCount, sandboxClient)
}

func (r *SessionMessageReconciler) startNextAsyncToolCall(
	ctx context.Context,
	session *v1alpha1.Session,
	toolMessage *v1alpha1.SessionMessage,
	assistantMessage v1alpha1.SessionMessage,
	callIndex int,
	sandboxClient sandboxclient.Client,
) (ctrl.Result, error) {
	call := assistantMessage.Status.ToolCalls[callIndex]
	executionID := sessionToolExecutionID(session.Name, toolMessage.Spec.Sequence, callIndex)

	rpcCtx, rpcCancel := r.rpcContext(ctx, session)
	startErr := sandboxClient.StartAsync(rpcCtx, executionID, sandboxclient.ProcessConfig{
		Command: []string{"bash", "-c", call.Command},
		Cwd:     session.Spec.WorkingDir,
		Env:     session.Spec.Env,
	})
	rpcCancel()

	if startErr != nil && !errors.Is(startErr, sandboxclient.ErrAsyncTaskAlreadyExists) {
		if ctx.Err() != nil {
			return ctrl.Result{}, ctx.Err()
		}
		if r.isSessionDeadlineExceeded(session) {
			return ctrl.Result{}, r.failMessage(ctx, toolMessage, sessionTimeoutMessage, r.now())
		}
		if status.Code(startErr) == codes.Unauthenticated {
			return ctrl.Result{}, r.failMessage(ctx, toolMessage, truncateMessage(fmt.Sprintf("sandbox authentication failed starting tool command: %v", startErr), r.maxMessageBytes()), r.now())
		}
		return ctrl.Result{}, fmt.Errorf("start async tool execution %s: %w", executionID, startErr)
	}

	startTime := r.now()
	startedAt := metav1.NewTime(startTime)
	startedAtMicro := metav1.NewMicroTime(startTime)
	if err := r.updateMessageStatusWithConflictRetry(ctx, toolMessage, func(latest *v1alpha1.SessionMessage) {
		latest.Status.Phase = v1alpha1.SessionMessagePhaseRunning
		if latest.Status.StartedAt == nil {
			latest.Status.StartedAt = &startedAt
		}
		latest.Status.ActiveToolExecution = &v1alpha1.SessionToolExecution{
			CallIndex:   callIndex,
			ExecutionID: executionID,
			StartedAt:   &startedAtMicro,
		}
	}); err != nil {
		return ctrl.Result{}, err
	}

	return ctrl.Result{RequeueAfter: r.effectivePollIntervalAt(session, r.toolPollInterval(), &startTime, startTime)}, nil
}

func (r *SessionMessageReconciler) pollActiveAsyncToolCall(
	ctx context.Context,
	session *v1alpha1.Session,
	toolMessage *v1alpha1.SessionMessage,
	assistantMessage v1alpha1.SessionMessage,
	callIndex int,
	sandboxClient sandboxclient.Client,
) (ctrl.Result, error) {
	active := toolMessage.Status.ActiveToolExecution
	call := assistantMessage.Status.ToolCalls[callIndex]
	maxOutputBytes := r.maxOutputBytes(session)

	rpcCtx, rpcCancel := r.rpcContext(ctx, session)
	pollStatus, pollErr := sandboxClient.PollAsync(rpcCtx, active.ExecutionID)
	rpcCancel()

	if pollErr != nil {
		if ctx.Err() != nil {
			return ctrl.Result{}, ctx.Err()
		}
		if r.isSessionDeadlineExceeded(session) {
			return ctrl.Result{}, r.failMessage(ctx, toolMessage, sessionTimeoutMessage, r.now())
		}
		if status.Code(pollErr) == codes.Unauthenticated {
			return ctrl.Result{}, r.failMessage(ctx, toolMessage, truncateMessage(fmt.Sprintf("sandbox authentication failed polling tool command: %v", pollErr), r.maxMessageBytes()), r.now())
		}
		return ctrl.Result{}, fmt.Errorf("poll async tool execution %s: %w", active.ExecutionID, pollErr)
	}
	if pollStatus == nil {
		return ctrl.Result{}, fmt.Errorf("empty poll status for async tool execution %q", active.ExecutionID)
	}

	now := r.now()
	var elapsed time.Duration
	var startedAtTime *time.Time
	if active.StartedAt != nil {
		t := active.StartedAt.Time
		startedAtTime = &t
		elapsed = max(now.Sub(t), 0)
	}

	agentCall := agent.ToolCall{
		ID:      call.ID,
		Command: call.Command,
		Opaque:  call.Opaque,
	}

	switch pollStatus.State {
	case sandboxclient.AsyncTaskRunning:
		if startedAtTime != nil && elapsed >= r.commandTimeout(session) {
			formatted := agent.FormatToolResult(agentCall, agent.ExecuteResult{}, context.DeadlineExceeded, elapsed, maxOutputBytes)
			return r.recordToolResultAndAdvance(ctx, toolMessage, assistantMessage, callIndex, formatted)
		}
		return ctrl.Result{RequeueAfter: r.effectivePollInterval(session, r.toolPollInterval(), startedAtTime)}, nil

	case sandboxclient.AsyncTaskCompleted:
		formatted := agent.FormatToolResult(agentCall, agent.ExecuteResult{
			ExitCode: pollStatus.ExitCode,
			Stdout:   pollStatus.Stdout,
			Stderr:   pollStatus.Stderr,
		}, nil, elapsed, maxOutputBytes)
		return r.recordToolResultAndAdvance(ctx, toolMessage, assistantMessage, callIndex, formatted)

	case sandboxclient.AsyncTaskNotFound:
		return ctrl.Result{}, r.failMessage(ctx, toolMessage, fmt.Sprintf("async tool execution %q not found in sandbox", active.ExecutionID), now)

	default:
		return ctrl.Result{}, r.failMessage(ctx, toolMessage, fmt.Sprintf("unexpected async tool execution state %q for %q", pollStatus.State, active.ExecutionID), now)
	}
}

func (r *SessionMessageReconciler) recordToolResultAndAdvance(
	ctx context.Context,
	toolMessage *v1alpha1.SessionMessage,
	assistantMessage v1alpha1.SessionMessage,
	callIndex int,
	formatted agent.ToolResult,
) (ctrl.Result, error) {
	resultEntry := v1alpha1.SessionToolResult{
		ID:                   formatted.ID,
		Command:              formatted.Command,
		Output:               formatted.Output,
		ExitCode:             formatted.ExitCode,
		DurationMilliseconds: formatted.DurationMilliseconds,
	}
	expectedTotal := len(assistantMessage.Status.ToolCalls)
	finishedAt := metav1.NewTime(r.now())
	completed := false

	err := r.updateMessageStatusWithConflictRetry(ctx, toolMessage, func(latest *v1alpha1.SessionMessage) {
		if len(latest.Status.ToolResults) <= callIndex {
			latest.Status.ToolResults = append(latest.Status.ToolResults, resultEntry)
		}
		latest.Status.ActiveToolExecution = nil
		if latest.Status.StartedAt == nil {
			latest.Status.StartedAt = &finishedAt
		}
		if len(latest.Status.ToolResults) >= expectedTotal {
			latest.Status.Phase = v1alpha1.SessionMessagePhaseCompleted
			if latest.Status.FinishedAt == nil {
				latest.Status.FinishedAt = &finishedAt
			}
			completed = true
		} else {
			latest.Status.Phase = v1alpha1.SessionMessagePhaseRunning
			completed = false
		}
	})
	if err != nil {
		return ctrl.Result{}, err
	}
	if completed {
		return ctrl.Result{}, nil
	}
	return ctrl.Result{Requeue: true}, nil
}

func (r *SessionMessageReconciler) completeToolMessage(ctx context.Context, toolMessage *v1alpha1.SessionMessage) error {
	finishedAt := metav1.NewTime(r.now())
	return r.updateMessageStatusWithConflictRetry(ctx, toolMessage, func(latest *v1alpha1.SessionMessage) {
		latest.Status.Phase = v1alpha1.SessionMessagePhaseCompleted
		latest.Status.ActiveToolExecution = nil
		if latest.Status.StartedAt == nil {
			latest.Status.StartedAt = &finishedAt
		}
		if latest.Status.FinishedAt == nil {
			latest.Status.FinishedAt = &finishedAt
		}
	})
}

func (r *SessionMessageReconciler) failMessage(
	ctx context.Context,
	message *v1alpha1.SessionMessage,
	reason string,
	finishedTime time.Time,
) error {
	finishedAt := metav1.NewTime(finishedTime)
	return r.updateMessageStatusWithConflictRetry(ctx, message, func(latest *v1alpha1.SessionMessage) {
		latest.Status.Phase = v1alpha1.SessionMessagePhaseFailed
		latest.Status.Message = reason
		latest.Status.ActiveToolExecution = nil
		if latest.Status.StartedAt == nil {
			latest.Status.StartedAt = &finishedAt
		}
		latest.Status.FinishedAt = &finishedAt
	})
}

func (r *SessionMessageReconciler) updateMessageStatusWithConflictRetry(
	ctx context.Context,
	current *v1alpha1.SessionMessage,
	mutate func(message *v1alpha1.SessionMessage),
) error {
	key := types.NamespacedName{Namespace: current.Namespace, Name: current.Name}
	firstAttempt := true
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var target *v1alpha1.SessionMessage
		if firstAttempt {
			firstAttempt = false
			target = current.DeepCopy()
		} else {
			var latest v1alpha1.SessionMessage
			if err := r.uncachedReader().Get(ctx, key, &latest); err != nil {
				if apierrors.IsNotFound(err) {
					return nil
				}
				return err
			}
			if latest.Status.Phase.IsTerminal() {
				*current = latest
				return nil
			}
			target = &latest
		}
		mutate(target)
		if err := r.Status().Update(ctx, target); err != nil {
			return err
		}
		*current = *target
		return nil
	})
}

func (r *SessionMessageReconciler) newSandboxClient(ctx context.Context, session *v1alpha1.Session) (sandboxclient.Client, bool, error) {
	if r.SandboxClient != nil {
		return r.SandboxClient, true, nil
	}
	if session.Spec.Sandbox.Name == "" {
		return nil, false, newPermanentSessionError(errors.New("session spec.sandbox.name is required"))
	}

	sandboxNamespace := session.Spec.Sandbox.Namespace
	if sandboxNamespace == "" {
		sandboxNamespace = r.sandboxNamespace()
	}

	var sandbox sandboxv1beta1.Sandbox
	sandboxKey := types.NamespacedName{Namespace: sandboxNamespace, Name: session.Spec.Sandbox.Name}
	if err := r.uncachedReader().Get(ctx, sandboxKey, &sandbox); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, false, newPermanentSessionError(fmt.Errorf("target sandbox %s not found", sandboxKey))
		}
		return nil, false, fmt.Errorf("get target sandbox %s: %w", sandboxKey, err)
	}

	podName := sandbox.Name
	if annotatedPodName := sandbox.Annotations[sandboxv1beta1.SandboxPodNameAnnotation]; annotatedPodName != "" {
		podName = annotatedPodName
	}
	var pod corev1.Pod
	podKey := types.NamespacedName{Namespace: sandboxNamespace, Name: podName}
	if err := r.uncachedReader().Get(ctx, podKey, &pod); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("get target sandbox pod %s: %w", podKey, err)
	}

	if pod.Status.Phase == corev1.PodFailed || pod.Status.Phase == corev1.PodSucceeded {
		return nil, false, newPermanentSessionError(fmt.Errorf("target sandbox pod %s terminated with phase %s", podKey, pod.Status.Phase))
	}
	if pod.Status.PodIP == "" || !isPodReady(&pod) {
		return nil, false, nil
	}

	var clientOptions []sandboxclient.Option
	authSecretName := session.Spec.Sandbox.AuthSecretName
	if authSecretName == "" && session.Spec.RunName != "" && session.Spec.EvalID != "" {
		authSecretName = discovery.EvalAuthSecretNameForRun(session.Spec.RunName, session.Spec.EvalID)
	}
	if authSecretName != "" {
		var secret corev1.Secret
		secretKey := types.NamespacedName{Namespace: session.Namespace, Name: authSecretName}
		if err := r.uncachedReader().Get(ctx, secretKey, &secret); err != nil {
			if !apierrors.IsNotFound(err) {
				return nil, false, fmt.Errorf("get sandbox auth secret %s: %w", secretKey, err)
			}
		} else if tokenBytes, ok := secret.Data["token"]; ok && len(tokenBytes) > 0 {
			clientOptions = append(clientOptions, sandboxclient.WithAuthToken(string(tokenBytes)))
		}
	}

	if tlsConfig := r.pki().ClientTLSConfig(sandbox.Name, sandbox.Namespace); tlsConfig != nil {
		clientOptions = append(clientOptions, sandboxclient.WithTLSConfig(tlsConfig))
	}
	if workspaceRoot := sandboxWorkspaceRootFromPod(&pod); workspaceRoot != "" {
		clientOptions = append(clientOptions, sandboxclient.WithWorkspaceRoot(workspaceRoot))
	}

	factory := r.ClientFactory
	if factory == nil {
		factory = sandboxclient.DefaultFactory()
	}
	sandboxClient, err := factory.NewClient(pod.Status.PodIP, clientOptions...)
	if err != nil {
		if status.Code(err) == codes.Unauthenticated {
			return nil, false, newPermanentSessionError(fmt.Errorf("sandbox authentication failed: %w", err))
		}
		return nil, false, fmt.Errorf("create sandbox client for %s: %w", podKey, err)
	}
	return sandboxClient, true, nil
}
