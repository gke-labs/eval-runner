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

package sessionserver

import (
	"maps"
	"slices"

	"google.golang.org/protobuf/types/known/timestamppb"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	apiv1alpha1 "github.com/gke-labs/eval-runner/api/v1alpha1"
	protov1alpha1 "github.com/gke-labs/eval-runner/proto/v1alpha1"
)

const (
	// GroupName is the Kubernetes API group served by sessionserver.
	GroupName = "evalrunner.gke-labs.dev"
	// VersionName is the Kubernetes API version served by sessionserver.
	VersionName = "v1alpha1"
	// APIVersion is the full apiVersion string for served resources.
	APIVersion = GroupName + "/" + VersionName

	// KindSession is the Kubernetes Kind for Session objects.
	KindSession = "Session"
	// KindSessionList is the Kubernetes Kind for SessionList objects.
	KindSessionList = "SessionList"
	// KindSessionMessage is the Kubernetes Kind for SessionMessage objects.
	KindSessionMessage = "SessionMessage"
	// KindSessionMessageList is the Kubernetes Kind for SessionMessageList objects.
	KindSessionMessageList = "SessionMessageList"

	// ResourceSessions is the plural REST resource name for Session.
	ResourceSessions = "sessions"
	// ResourceSessionMessages is the plural REST resource name for SessionMessage.
	ResourceSessionMessages = "sessionmessages"
)

// SessionToProto converts a Kubernetes Session object into its protobuf representation.
func SessionToProto(session *apiv1alpha1.Session) *protov1alpha1.Session {
	if session == nil {
		return nil
	}
	return &protov1alpha1.Session{
		Metadata: objectMetaToProto(&session.ObjectMeta),
		Spec:     sessionSpecToProto(&session.Spec),
		Status:   sessionStatusToProto(&session.Status),
	}
}

// SessionFromProto converts a protobuf Session into a Kubernetes Session object with TypeMeta populated.
func SessionFromProto(sessionProto *protov1alpha1.Session) *apiv1alpha1.Session {
	if sessionProto == nil {
		return nil
	}
	session := &apiv1alpha1.Session{
		TypeMeta: metav1.TypeMeta{
			APIVersion: APIVersion,
			Kind:       KindSession,
		},
		ObjectMeta: objectMetaFromProto(sessionProto.GetMetadata()),
		Spec:       sessionSpecFromProto(sessionProto.GetSpec()),
		Status:     sessionStatusFromProto(sessionProto.GetStatus()),
	}
	return session
}

// SessionMessageToProto converts a Kubernetes SessionMessage object into its protobuf representation.
func SessionMessageToProto(message *apiv1alpha1.SessionMessage) *protov1alpha1.SessionMessage {
	if message == nil {
		return nil
	}
	return &protov1alpha1.SessionMessage{
		Metadata: objectMetaToProto(&message.ObjectMeta),
		Spec:     sessionMessageSpecToProto(&message.Spec),
		Status:   sessionMessageStatusToProto(&message.Status),
	}
}

// SessionMessageFromProto converts a protobuf SessionMessage into a Kubernetes SessionMessage object with TypeMeta populated.
func SessionMessageFromProto(messageProto *protov1alpha1.SessionMessage) *apiv1alpha1.SessionMessage {
	if messageProto == nil {
		return nil
	}
	message := &apiv1alpha1.SessionMessage{
		TypeMeta: metav1.TypeMeta{
			APIVersion: APIVersion,
			Kind:       KindSessionMessage,
		},
		ObjectMeta: objectMetaFromProto(messageProto.GetMetadata()),
		Spec:       sessionMessageSpecFromProto(messageProto.GetSpec()),
		Status:     sessionMessageStatusFromProto(messageProto.GetStatus()),
	}
	return message
}

func objectMetaToProto(meta *metav1.ObjectMeta) *protov1alpha1.ObjectMeta {
	if meta == nil {
		return nil
	}
	result := &protov1alpha1.ObjectMeta{
		Name:            meta.Name,
		Namespace:       meta.Namespace,
		Uid:             string(meta.UID),
		ResourceVersion: meta.ResourceVersion,
		Generation:      meta.Generation,
	}
	if !meta.CreationTimestamp.IsZero() {
		result.CreationTimestamp = timestamppb.New(meta.CreationTimestamp.UTC())
	}
	if meta.DeletionTimestamp != nil && !meta.DeletionTimestamp.IsZero() {
		result.DeletionTimestamp = timestamppb.New(meta.DeletionTimestamp.UTC())
	}
	if len(meta.Labels) > 0 {
		result.Labels = maps.Clone(meta.Labels)
	}
	if len(meta.Annotations) > 0 {
		result.Annotations = maps.Clone(meta.Annotations)
	}
	if len(meta.OwnerReferences) > 0 {
		result.OwnerReferences = make([]*protov1alpha1.OwnerReference, len(meta.OwnerReferences))
		for i, reference := range meta.OwnerReferences {
			ownerProto := &protov1alpha1.OwnerReference{
				ApiVersion: reference.APIVersion,
				Kind:       reference.Kind,
				Name:       reference.Name,
				Uid:        string(reference.UID),
			}
			if reference.Controller != nil {
				value := *reference.Controller
				ownerProto.Controller = &value
			}
			if reference.BlockOwnerDeletion != nil {
				value := *reference.BlockOwnerDeletion
				ownerProto.BlockOwnerDeletion = &value
			}
			result.OwnerReferences[i] = ownerProto
		}
	}
	if len(meta.Finalizers) > 0 {
		result.Finalizers = slices.Clone(meta.Finalizers)
	}
	return result
}

func objectMetaFromProto(metaProto *protov1alpha1.ObjectMeta) metav1.ObjectMeta {
	if metaProto == nil {
		return metav1.ObjectMeta{}
	}
	meta := metav1.ObjectMeta{
		Name:            metaProto.GetName(),
		Namespace:       metaProto.GetNamespace(),
		UID:             types.UID(metaProto.GetUid()),
		ResourceVersion: metaProto.GetResourceVersion(),
		Generation:      metaProto.GetGeneration(),
	}
	if timestamp := metaProto.GetCreationTimestamp(); timestamp != nil {
		meta.CreationTimestamp = metav1.NewTime(timestamp.AsTime().UTC())
	}
	if timestamp := metaProto.GetDeletionTimestamp(); timestamp != nil {
		deletionTime := metav1.NewTime(timestamp.AsTime().UTC())
		meta.DeletionTimestamp = &deletionTime
	}
	if len(metaProto.GetLabels()) > 0 {
		meta.Labels = maps.Clone(metaProto.GetLabels())
	}
	if len(metaProto.GetAnnotations()) > 0 {
		meta.Annotations = maps.Clone(metaProto.GetAnnotations())
	}
	if len(metaProto.GetOwnerReferences()) > 0 {
		meta.OwnerReferences = make([]metav1.OwnerReference, len(metaProto.GetOwnerReferences()))
		for i, reference := range metaProto.GetOwnerReferences() {
			owner := metav1.OwnerReference{
				APIVersion: reference.GetApiVersion(),
				Kind:       reference.GetKind(),
				Name:       reference.GetName(),
				UID:        types.UID(reference.GetUid()),
			}
			if reference.Controller != nil {
				value := *reference.Controller
				owner.Controller = &value
			}
			if reference.BlockOwnerDeletion != nil {
				value := *reference.BlockOwnerDeletion
				owner.BlockOwnerDeletion = &value
			}
			meta.OwnerReferences[i] = owner
		}
	}
	if len(metaProto.GetFinalizers()) > 0 {
		meta.Finalizers = slices.Clone(metaProto.GetFinalizers())
	}
	return meta
}

func sessionSpecToProto(spec *apiv1alpha1.SessionSpec) *protov1alpha1.SessionSpec {
	if spec == nil {
		return nil
	}
	result := &protov1alpha1.SessionSpec{
		RunName:               spec.RunName,
		EvalId:                spec.EvalID,
		EvalAttempt:           int32(spec.EvalAttempt),
		Model:                 spec.Model,
		SystemPrompt:          spec.SystemPrompt,
		Instruction:           spec.Instruction,
		WorkingDir:            spec.WorkingDir,
		MaxSteps:              int32(spec.MaxSteps),
		MaxOutputBytes:        int32(spec.MaxOutputBytes),
		CommandTimeoutSeconds: int32(spec.CommandTimeoutSeconds),
	}
	if spec.Sandbox != (apiv1alpha1.SessionSandboxReference{}) {
		result.Sandbox = &protov1alpha1.SessionSandboxReference{
			Name:           spec.Sandbox.Name,
			Namespace:      spec.Sandbox.Namespace,
			AuthSecretName: spec.Sandbox.AuthSecretName,
		}
	}
	if len(spec.Env) > 0 {
		result.Env = maps.Clone(spec.Env)
	}
	if spec.Deadline != nil && !spec.Deadline.IsZero() {
		result.Deadline = timestamppb.New(spec.Deadline.UTC())
	}
	return result
}

func sessionSpecFromProto(specProto *protov1alpha1.SessionSpec) apiv1alpha1.SessionSpec {
	if specProto == nil {
		return apiv1alpha1.SessionSpec{}
	}
	spec := apiv1alpha1.SessionSpec{
		RunName:               specProto.GetRunName(),
		EvalID:                specProto.GetEvalId(),
		EvalAttempt:           int(specProto.GetEvalAttempt()),
		Model:                 specProto.GetModel(),
		SystemPrompt:          specProto.GetSystemPrompt(),
		Instruction:           specProto.GetInstruction(),
		WorkingDir:            specProto.GetWorkingDir(),
		MaxSteps:              int(specProto.GetMaxSteps()),
		MaxOutputBytes:        int(specProto.GetMaxOutputBytes()),
		CommandTimeoutSeconds: int(specProto.GetCommandTimeoutSeconds()),
	}
	if sandbox := specProto.GetSandbox(); sandbox != nil {
		spec.Sandbox = apiv1alpha1.SessionSandboxReference{
			Name:           sandbox.GetName(),
			Namespace:      sandbox.GetNamespace(),
			AuthSecretName: sandbox.GetAuthSecretName(),
		}
	}
	if len(specProto.GetEnv()) > 0 {
		spec.Env = maps.Clone(specProto.GetEnv())
	}
	if deadline := specProto.GetDeadline(); deadline != nil {
		deadlineTime := metav1.NewTime(deadline.AsTime().UTC())
		spec.Deadline = &deadlineTime
	}
	return spec
}

func sessionStatusToProto(status *apiv1alpha1.SessionStatus) *protov1alpha1.SessionStatus {
	if status == nil {
		return nil
	}
	result := &protov1alpha1.SessionStatus{
		Phase:                     sessionPhaseToProto(status.Phase),
		Outcome:                   sessionOutcomeToProto(status.Outcome),
		Message:                   status.Message,
		Turns:                     int32(status.Turns),
		MessageCount:              int32(status.MessageCount),
		Tokens:                    evalTokensToProto(status.Tokens),
		ModelDurationMilliseconds: status.ModelDurationMilliseconds,
		ToolDurationMilliseconds:  status.ToolDurationMilliseconds,
		DurationMilliseconds:      status.DurationMilliseconds,
	}
	if len(status.Conditions) > 0 {
		result.Conditions = make([]*protov1alpha1.Condition, len(status.Conditions))
		for i, condition := range status.Conditions {
			conditionProto := &protov1alpha1.Condition{
				Type:               condition.Type,
				Status:             string(condition.Status),
				ObservedGeneration: condition.ObservedGeneration,
				Reason:             condition.Reason,
				Message:            condition.Message,
			}
			if !condition.LastTransitionTime.IsZero() {
				conditionProto.LastTransitionTime = timestamppb.New(condition.LastTransitionTime.UTC())
			}
			result.Conditions[i] = conditionProto
		}
	}
	if status.StartedAt != nil && !status.StartedAt.IsZero() {
		result.StartedAt = timestamppb.New(status.StartedAt.UTC())
	}
	if status.FinishedAt != nil && !status.FinishedAt.IsZero() {
		result.FinishedAt = timestamppb.New(status.FinishedAt.UTC())
	}
	if status.ObservedAt != nil && !status.ObservedAt.IsZero() {
		result.ObservedAt = timestamppb.New(status.ObservedAt.UTC())
	}
	return result
}

func sessionStatusFromProto(statusProto *protov1alpha1.SessionStatus) apiv1alpha1.SessionStatus {
	if statusProto == nil {
		return apiv1alpha1.SessionStatus{}
	}
	status := apiv1alpha1.SessionStatus{
		Phase:                     sessionPhaseFromProto(statusProto.GetPhase()),
		Outcome:                   sessionOutcomeFromProto(statusProto.GetOutcome()),
		Message:                   statusProto.GetMessage(),
		Turns:                     int(statusProto.GetTurns()),
		MessageCount:              int(statusProto.GetMessageCount()),
		Tokens:                    evalTokensFromProto(statusProto.GetTokens()),
		ModelDurationMilliseconds: statusProto.GetModelDurationMilliseconds(),
		ToolDurationMilliseconds:  statusProto.GetToolDurationMilliseconds(),
		DurationMilliseconds:      statusProto.GetDurationMilliseconds(),
	}
	if len(statusProto.GetConditions()) > 0 {
		status.Conditions = make([]metav1.Condition, len(statusProto.GetConditions()))
		for i, conditionProto := range statusProto.GetConditions() {
			condition := metav1.Condition{
				Type:               conditionProto.GetType(),
				Status:             metav1.ConditionStatus(conditionProto.GetStatus()),
				ObservedGeneration: conditionProto.GetObservedGeneration(),
				Reason:             conditionProto.GetReason(),
				Message:            conditionProto.GetMessage(),
			}
			if timestamp := conditionProto.GetLastTransitionTime(); timestamp != nil {
				condition.LastTransitionTime = metav1.NewTime(timestamp.AsTime().UTC())
			}
			status.Conditions[i] = condition
		}
	}
	if timestamp := statusProto.GetStartedAt(); timestamp != nil {
		startedAt := metav1.NewTime(timestamp.AsTime().UTC())
		status.StartedAt = &startedAt
	}
	if timestamp := statusProto.GetFinishedAt(); timestamp != nil {
		finishedAt := metav1.NewTime(timestamp.AsTime().UTC())
		status.FinishedAt = &finishedAt
	}
	if timestamp := statusProto.GetObservedAt(); timestamp != nil {
		observedAt := metav1.NewTime(timestamp.AsTime().UTC())
		status.ObservedAt = &observedAt
	}
	return status
}

func sessionMessageSpecToProto(spec *apiv1alpha1.SessionMessageSpec) *protov1alpha1.SessionMessageSpec {
	if spec == nil {
		return nil
	}
	return &protov1alpha1.SessionMessageSpec{
		SessionName: spec.SessionName,
		RunName:     spec.RunName,
		Sequence:    int32(spec.Sequence),
		Turn:        int32(spec.Turn),
		Role:        sessionMessageRoleToProto(spec.Role),
		Text:        spec.Text,
	}
}

func sessionMessageSpecFromProto(specProto *protov1alpha1.SessionMessageSpec) apiv1alpha1.SessionMessageSpec {
	if specProto == nil {
		return apiv1alpha1.SessionMessageSpec{}
	}
	return apiv1alpha1.SessionMessageSpec{
		SessionName: specProto.GetSessionName(),
		RunName:     specProto.GetRunName(),
		Sequence:    int(specProto.GetSequence()),
		Turn:        int(specProto.GetTurn()),
		Role:        sessionMessageRoleFromProto(specProto.GetRole()),
		Text:        specProto.GetText(),
	}
}

func sessionMessageStatusToProto(status *apiv1alpha1.SessionMessageStatus) *protov1alpha1.SessionMessageStatus {
	if status == nil {
		return nil
	}
	result := &protov1alpha1.SessionMessageStatus{
		Phase:                     sessionMessagePhaseToProto(status.Phase),
		Message:                   status.Message,
		Text:                      status.Text,
		ModelDurationMilliseconds: status.ModelDurationMilliseconds,
		Tokens:                    evalTokensToProto(status.Tokens),
	}
	if len(status.ToolCalls) > 0 {
		result.ToolCalls = make([]*protov1alpha1.SessionToolCall, len(status.ToolCalls))
		for i, toolCall := range status.ToolCalls {
			result.ToolCalls[i] = &protov1alpha1.SessionToolCall{
				Id:      toolCall.ID,
				Command: toolCall.Command,
				Opaque:  toolCall.Opaque,
			}
		}
	}
	if len(status.ToolResults) > 0 {
		result.ToolResults = make([]*protov1alpha1.SessionToolResult, len(status.ToolResults))
		for i, toolResult := range status.ToolResults {
			result.ToolResults[i] = &protov1alpha1.SessionToolResult{
				Id:                   toolResult.ID,
				Command:              toolResult.Command,
				Output:               toolResult.Output,
				ExitCode:             int32(toolResult.ExitCode),
				DurationMilliseconds: toolResult.DurationMilliseconds,
			}
		}
	}
	if status.ActiveToolExecution != nil {
		execution := &protov1alpha1.SessionToolExecution{
			CallIndex:   int32(status.ActiveToolExecution.CallIndex),
			ExecutionId: status.ActiveToolExecution.ExecutionID,
		}
		if status.ActiveToolExecution.StartedAt != nil && !status.ActiveToolExecution.StartedAt.IsZero() {
			execution.StartedAt = timestamppb.New(status.ActiveToolExecution.StartedAt.UTC())
		}
		result.ActiveToolExecution = execution
	}
	if status.StartedAt != nil && !status.StartedAt.IsZero() {
		result.StartedAt = timestamppb.New(status.StartedAt.UTC())
	}
	if status.FinishedAt != nil && !status.FinishedAt.IsZero() {
		result.FinishedAt = timestamppb.New(status.FinishedAt.UTC())
	}
	return result
}

func sessionMessageStatusFromProto(statusProto *protov1alpha1.SessionMessageStatus) apiv1alpha1.SessionMessageStatus {
	if statusProto == nil {
		return apiv1alpha1.SessionMessageStatus{}
	}
	status := apiv1alpha1.SessionMessageStatus{
		Phase:                     sessionMessagePhaseFromProto(statusProto.GetPhase()),
		Message:                   statusProto.GetMessage(),
		Text:                      statusProto.GetText(),
		ModelDurationMilliseconds: statusProto.GetModelDurationMilliseconds(),
		Tokens:                    evalTokensFromProto(statusProto.GetTokens()),
	}
	if len(statusProto.GetToolCalls()) > 0 {
		status.ToolCalls = make([]apiv1alpha1.SessionToolCall, len(statusProto.GetToolCalls()))
		for i, toolCallProto := range statusProto.GetToolCalls() {
			status.ToolCalls[i] = apiv1alpha1.SessionToolCall{
				ID:      toolCallProto.GetId(),
				Command: toolCallProto.GetCommand(),
				Opaque:  toolCallProto.GetOpaque(),
			}
		}
	}
	if len(statusProto.GetToolResults()) > 0 {
		status.ToolResults = make([]apiv1alpha1.SessionToolResult, len(statusProto.GetToolResults()))
		for i, toolResultProto := range statusProto.GetToolResults() {
			status.ToolResults[i] = apiv1alpha1.SessionToolResult{
				ID:                   toolResultProto.GetId(),
				Command:              toolResultProto.GetCommand(),
				Output:               toolResultProto.GetOutput(),
				ExitCode:             int(toolResultProto.GetExitCode()),
				DurationMilliseconds: toolResultProto.GetDurationMilliseconds(),
			}
		}
	}
	if executionProto := statusProto.GetActiveToolExecution(); executionProto != nil {
		execution := &apiv1alpha1.SessionToolExecution{
			CallIndex:   int(executionProto.GetCallIndex()),
			ExecutionID: executionProto.GetExecutionId(),
		}
		if timestamp := executionProto.GetStartedAt(); timestamp != nil {
			startedAt := metav1.NewMicroTime(timestamp.AsTime().UTC())
			execution.StartedAt = &startedAt
		}
		status.ActiveToolExecution = execution
	}
	if timestamp := statusProto.GetStartedAt(); timestamp != nil {
		startedAt := metav1.NewTime(timestamp.AsTime().UTC())
		status.StartedAt = &startedAt
	}
	if timestamp := statusProto.GetFinishedAt(); timestamp != nil {
		finishedAt := metav1.NewTime(timestamp.AsTime().UTC())
		status.FinishedAt = &finishedAt
	}
	return status
}

func evalTokensToProto(tokens *apiv1alpha1.EvalTokens) *protov1alpha1.EvalTokens {
	if tokens == nil {
		return nil
	}
	return &protov1alpha1.EvalTokens{
		Input:      int64(tokens.Input),
		Output:     int64(tokens.Output),
		Total:      int64(tokens.Total),
		Reasoning:  int64(tokens.Reasoning),
		CacheRead:  int64(tokens.CacheRead),
		CacheWrite: int64(tokens.CacheWrite),
	}
}

func evalTokensFromProto(tokensProto *protov1alpha1.EvalTokens) *apiv1alpha1.EvalTokens {
	if tokensProto == nil {
		return nil
	}
	return &apiv1alpha1.EvalTokens{
		Input:      int(tokensProto.GetInput()),
		Output:     int(tokensProto.GetOutput()),
		Total:      int(tokensProto.GetTotal()),
		Reasoning:  int(tokensProto.GetReasoning()),
		CacheRead:  int(tokensProto.GetCacheRead()),
		CacheWrite: int(tokensProto.GetCacheWrite()),
	}
}

func sessionPhaseToProto(phase apiv1alpha1.SessionPhase) protov1alpha1.SessionPhase {
	switch phase {
	case apiv1alpha1.SessionPhasePending:
		return protov1alpha1.SessionPhase_SESSION_PHASE_PENDING
	case apiv1alpha1.SessionPhaseRunning:
		return protov1alpha1.SessionPhase_SESSION_PHASE_RUNNING
	case apiv1alpha1.SessionPhaseSucceeded:
		return protov1alpha1.SessionPhase_SESSION_PHASE_SUCCEEDED
	case apiv1alpha1.SessionPhaseFailed:
		return protov1alpha1.SessionPhase_SESSION_PHASE_FAILED
	case apiv1alpha1.SessionPhaseCanceled:
		return protov1alpha1.SessionPhase_SESSION_PHASE_CANCELED
	default:
		return protov1alpha1.SessionPhase_SESSION_PHASE_UNSPECIFIED
	}
}

func sessionPhaseFromProto(phase protov1alpha1.SessionPhase) apiv1alpha1.SessionPhase {
	switch phase {
	case protov1alpha1.SessionPhase_SESSION_PHASE_PENDING:
		return apiv1alpha1.SessionPhasePending
	case protov1alpha1.SessionPhase_SESSION_PHASE_RUNNING:
		return apiv1alpha1.SessionPhaseRunning
	case protov1alpha1.SessionPhase_SESSION_PHASE_SUCCEEDED:
		return apiv1alpha1.SessionPhaseSucceeded
	case protov1alpha1.SessionPhase_SESSION_PHASE_FAILED:
		return apiv1alpha1.SessionPhaseFailed
	case protov1alpha1.SessionPhase_SESSION_PHASE_CANCELED:
		return apiv1alpha1.SessionPhaseCanceled
	default:
		return ""
	}
}

func sessionOutcomeToProto(outcome apiv1alpha1.SessionOutcome) protov1alpha1.SessionOutcome {
	switch outcome {
	case apiv1alpha1.SessionOutcomeCompleted:
		return protov1alpha1.SessionOutcome_SESSION_OUTCOME_COMPLETED
	case apiv1alpha1.SessionOutcomeMaxSteps:
		return protov1alpha1.SessionOutcome_SESSION_OUTCOME_MAX_STEPS
	case apiv1alpha1.SessionOutcomeDeadlineExceeded:
		return protov1alpha1.SessionOutcome_SESSION_OUTCOME_DEADLINE_EXCEEDED
	case apiv1alpha1.SessionOutcomeModelError:
		return protov1alpha1.SessionOutcome_SESSION_OUTCOME_MODEL_ERROR
	case apiv1alpha1.SessionOutcomeCanceled:
		return protov1alpha1.SessionOutcome_SESSION_OUTCOME_CANCELED
	case apiv1alpha1.SessionOutcomeFailed:
		return protov1alpha1.SessionOutcome_SESSION_OUTCOME_FAILED
	default:
		return protov1alpha1.SessionOutcome_SESSION_OUTCOME_UNSPECIFIED
	}
}

func sessionOutcomeFromProto(outcome protov1alpha1.SessionOutcome) apiv1alpha1.SessionOutcome {
	switch outcome {
	case protov1alpha1.SessionOutcome_SESSION_OUTCOME_COMPLETED:
		return apiv1alpha1.SessionOutcomeCompleted
	case protov1alpha1.SessionOutcome_SESSION_OUTCOME_MAX_STEPS:
		return apiv1alpha1.SessionOutcomeMaxSteps
	case protov1alpha1.SessionOutcome_SESSION_OUTCOME_DEADLINE_EXCEEDED:
		return apiv1alpha1.SessionOutcomeDeadlineExceeded
	case protov1alpha1.SessionOutcome_SESSION_OUTCOME_MODEL_ERROR:
		return apiv1alpha1.SessionOutcomeModelError
	case protov1alpha1.SessionOutcome_SESSION_OUTCOME_CANCELED:
		return apiv1alpha1.SessionOutcomeCanceled
	case protov1alpha1.SessionOutcome_SESSION_OUTCOME_FAILED:
		return apiv1alpha1.SessionOutcomeFailed
	default:
		return ""
	}
}

func sessionMessageRoleToProto(role apiv1alpha1.SessionMessageRole) protov1alpha1.SessionMessageRole {
	switch role {
	case apiv1alpha1.SessionMessageRoleUser:
		return protov1alpha1.SessionMessageRole_SESSION_MESSAGE_ROLE_USER
	case apiv1alpha1.SessionMessageRoleAssistant:
		return protov1alpha1.SessionMessageRole_SESSION_MESSAGE_ROLE_ASSISTANT
	case apiv1alpha1.SessionMessageRoleTool:
		return protov1alpha1.SessionMessageRole_SESSION_MESSAGE_ROLE_TOOL
	default:
		return protov1alpha1.SessionMessageRole_SESSION_MESSAGE_ROLE_UNSPECIFIED
	}
}

func sessionMessageRoleFromProto(role protov1alpha1.SessionMessageRole) apiv1alpha1.SessionMessageRole {
	switch role {
	case protov1alpha1.SessionMessageRole_SESSION_MESSAGE_ROLE_USER:
		return apiv1alpha1.SessionMessageRoleUser
	case protov1alpha1.SessionMessageRole_SESSION_MESSAGE_ROLE_ASSISTANT:
		return apiv1alpha1.SessionMessageRoleAssistant
	case protov1alpha1.SessionMessageRole_SESSION_MESSAGE_ROLE_TOOL:
		return apiv1alpha1.SessionMessageRoleTool
	default:
		return ""
	}
}

func sessionMessagePhaseToProto(phase apiv1alpha1.SessionMessagePhase) protov1alpha1.SessionMessagePhase {
	switch phase {
	case apiv1alpha1.SessionMessagePhasePending:
		return protov1alpha1.SessionMessagePhase_SESSION_MESSAGE_PHASE_PENDING
	case apiv1alpha1.SessionMessagePhaseRunning:
		return protov1alpha1.SessionMessagePhase_SESSION_MESSAGE_PHASE_RUNNING
	case apiv1alpha1.SessionMessagePhaseCompleted:
		return protov1alpha1.SessionMessagePhase_SESSION_MESSAGE_PHASE_COMPLETED
	case apiv1alpha1.SessionMessagePhaseFailed:
		return protov1alpha1.SessionMessagePhase_SESSION_MESSAGE_PHASE_FAILED
	default:
		return protov1alpha1.SessionMessagePhase_SESSION_MESSAGE_PHASE_UNSPECIFIED
	}
}

func sessionMessagePhaseFromProto(phase protov1alpha1.SessionMessagePhase) apiv1alpha1.SessionMessagePhase {
	switch phase {
	case protov1alpha1.SessionMessagePhase_SESSION_MESSAGE_PHASE_PENDING:
		return apiv1alpha1.SessionMessagePhasePending
	case protov1alpha1.SessionMessagePhase_SESSION_MESSAGE_PHASE_RUNNING:
		return apiv1alpha1.SessionMessagePhaseRunning
	case protov1alpha1.SessionMessagePhase_SESSION_MESSAGE_PHASE_COMPLETED:
		return apiv1alpha1.SessionMessagePhaseCompleted
	case protov1alpha1.SessionMessagePhase_SESSION_MESSAGE_PHASE_FAILED:
		return apiv1alpha1.SessionMessagePhaseFailed
	default:
		return ""
	}
}
