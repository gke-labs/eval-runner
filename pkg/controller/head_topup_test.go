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
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	"github.com/gke-labs/eval-runner/pkg/forge"
	"github.com/gke-labs/eval-runner/pkg/forge/consumer"
	"github.com/gke-labs/eval-runner/pkg/forge/syncer"
	"github.com/gke-labs/eval-runner/pkg/ui"
	"github.com/go-logr/logr"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func makeBaseRun(name, repo, branch, commit string, commitTime time.Time, topUp string, phase v1alpha1.RunPhase, tasks []v1alpha1.EvalStatus, sRange *v1alpha1.SampleRange) *v1alpha1.Run {
	labels := map[string]string{
		consumer.LabelTargetRepo: consumer.SanitizeLabelValue(repo),
		consumer.LabelRepo:       consumer.SanitizeLabelValue(repo),
		consumer.LabelBranch:     consumer.SanitizeLabelValue(branch),
		consumer.LabelHeadSHA:    commit,
	}
	if topUp != "" {
		labels[consumer.LabelTopUp] = topUp
	}
	annotations := map[string]string{
		consumer.AnnotationCommitTime: commitTime.UTC().Format(time.RFC3339),
	}
	return &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:              name,
			Namespace:         "eval-runner",
			Labels:            labels,
			Annotations:       annotations,
			CreationTimestamp: metav1.NewTime(commitTime),
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "https://github.com/" + repo,
				Commit: commit,
			},
			Model:       "mockllm/model",
			Cohort:      "default",
			SampleRange: sRange,
		},
		Status: v1alpha1.RunStatus{
			Phase: phase,
			Evals: tasks,
		},
	}
}

// TestHeadTopUp_DisabledWhenIntervalZero verifies top-up does nothing if HeadTopUpInterval is 0.
func TestHeadTopUp_DisabledWhenIntervalZero(t *testing.T) {
	s := setupScheme(t)
	now := time.Now()
	run1 := makeBaseRun("base-1111111", "gke-labs/eval-runner", "main", "1111111", now, "",
		v1alpha1.RunPhaseCompleted,
		[]v1alpha1.EvalStatus{{ID: "task1", Phase: v1alpha1.EvalPhaseCompleted, Samples: 8, Successes: 4}},
		&v1alpha1.SampleRange{Start: 1, End: 8})

	fakeClient := fake.NewClientBuilder().WithScheme(s).WithObjects(run1).Build()
	cfg := DefaultClusterConfig()
	cfg.HeadTopUpInterval = 0 // disabled

	runner := NewHeadTopUpRunner(HeadTopUpRunnerOptions{
		Client:    fakeClient,
		Namespace: "eval-runner",
		Logger:    logr.Discard(),
		Config:    cfg,
	})

	created, err := runner.RunTopUpPass(t.Context())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(created) != 0 {
		t.Fatalf("expected 0 runs created when disabled, got %d", len(created))
	}
}

// TestHeadTopUp_StopCondition_TargetCIHalfWidth verifies that top-up stops when the CI half-width is narrow enough.
func TestHeadTopUp_StopCondition_TargetCIHalfWidth(t *testing.T) {
	s := setupScheme(t)
	now := time.Now()

	// High samples with narrow CI (e.g. 500 samples, 450 successes -> CI width is ~0.048, half-width ~0.024 <= 0.05)
	runNarrow := makeBaseRun("base-1111111", "gke-labs/eval-runner", "main", "1111111", now, "",
		v1alpha1.RunPhaseCompleted,
		[]v1alpha1.EvalStatus{{ID: "task1", Phase: v1alpha1.EvalPhaseCompleted, Samples: 500, Successes: 450}},
		&v1alpha1.SampleRange{Start: 1, End: 500})

	fakeClient := fake.NewClientBuilder().WithScheme(s).WithObjects(runNarrow).Build()
	cfg := DefaultClusterConfig()
	cfg.HeadTopUpInterval = 6 * time.Hour
	cfg.HeadTargetCIHalfWidth = 0.05
	cfg.HeadMaxSamplesPerEval = 1000

	runner := NewHeadTopUpRunner(HeadTopUpRunnerOptions{
		Client:    fakeClient,
		Namespace: "eval-runner",
		Logger:    logr.Discard(),
		Config:    cfg,
	})

	created, err := runner.RunTopUpPass(t.Context())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(created) != 0 {
		t.Fatalf("expected 0 runs created because CI is already narrower than 0.05, got %d", len(created))
	}

	// Conversely, with few samples (8 samples, 4 successes -> CI is wide, half-width ~0.30 > 0.05)
	runWide := makeBaseRun("base-2222222", "gke-labs/eval-runner", "main", "2222222", now, "",
		v1alpha1.RunPhaseCompleted,
		[]v1alpha1.EvalStatus{{ID: "task1", Phase: v1alpha1.EvalPhaseCompleted, Samples: 8, Successes: 4}},
		&v1alpha1.SampleRange{Start: 1, End: 8})

	fakeClient2 := fake.NewClientBuilder().WithScheme(s).WithObjects(runWide).Build()
	runner2 := NewHeadTopUpRunner(HeadTopUpRunnerOptions{
		Client:    fakeClient2,
		Namespace: "eval-runner",
		Logger:    logr.Discard(),
		Config:    cfg,
	})

	created2, err := runner2.RunTopUpPass(t.Context())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(created2) != 1 {
		t.Fatalf("expected 1 run created because CI half-width is > 0.05, got %d", len(created2))
	}
	if created2[0].Name != "base-2222222-2" {
		t.Errorf("expected run name base-2222222-2, got %s", created2[0].Name)
	}
}

// TestHeadTopUp_StopCondition_MaxSamplesPerTask verifies per-eval sample cap exclusion:
// capped evals are excluded from future top-ups while uncapped evals continue, and top-up
// stops once all eligible evals reach headMaxSamplesPerEval.
func TestHeadTopUp_StopCondition_MaxSamplesPerTask(t *testing.T) {
	now := time.Now()
	runPass := func(t *testing.T, run *v1alpha1.Run, sink artifacts.Store) []*v1alpha1.Run {
		t.Helper()
		cfg := DefaultClusterConfig()
		cfg.HeadTopUpInterval = 6 * time.Hour
		cfg.HeadTargetCIHalfWidth = 0.01
		cfg.HeadMaxSamplesPerEval = 64
		runner := NewHeadTopUpRunner(HeadTopUpRunnerOptions{
			Client:       fake.NewClientBuilder().WithScheme(setupScheme(t)).WithObjects(run).Build(),
			Namespace:    "eval-runner",
			Logger:       logr.Discard(),
			Config:       cfg,
			ArtifactSink: sink,
		})
		created, err := runner.RunTopUpPass(t.Context())
		if err != nil {
			t.Fatalf("RunTopUpPass: %v", err)
		}
		return created
	}

	t.Run("excludes capped eval and continues for uncapped evals", func(t *testing.T) {
		run := makeBaseRun("base-1111111", "gke-labs/eval-runner", "main", "1111111", now, "", v1alpha1.RunPhaseCompleted,
			[]v1alpha1.EvalStatus{
				{ID: "taskA", Phase: v1alpha1.EvalPhaseCompleted, Samples: 64, Successes: 32},
				{ID: "taskB", Phase: v1alpha1.EvalPhaseCompleted, Samples: 32, Successes: 16},
			},
			&v1alpha1.SampleRange{Start: 1, End: 64})
		created := runPass(t, run, nil)
		if len(created) != 1 || !slices.Equal(created[0].Spec.Evals, []string{"taskB"}) {
			t.Fatalf("expected 1 top-up run selecting [taskB], got %+v", created)
		}
	})

	t.Run("stops when all eligible evals reach cap", func(t *testing.T) {
		run := makeBaseRun("base-1111111", "gke-labs/eval-runner", "main", "1111111", now, "", v1alpha1.RunPhaseCompleted,
			[]v1alpha1.EvalStatus{
				{ID: "taskA", Phase: v1alpha1.EvalPhaseCompleted, Samples: 64, Successes: 32},
				{ID: "taskB", Phase: v1alpha1.EvalPhaseCompleted, Samples: 64, Successes: 32},
			},
			&v1alpha1.SampleRange{Start: 1, End: 64})
		if created := runPass(t, run, nil); len(created) != 0 {
			t.Fatalf("expected 0 runs when all evals reached cap, got %d", len(created))
		}
	})

	t.Run("excludes capped manifest eval and keeps unseen uncapped eval", func(t *testing.T) {
		manifestData, err := json.Marshal(v1alpha1.Manifest{
			EvalSets: []v1alpha1.ManifestEvalSet{{
				Name: "set-a",
				Evals: []v1alpha1.ManifestEval{
					{ID: "taskA", Spec: "a.py@taskA"},
					{ID: "taskB", Spec: "a.py@taskB"},
				},
			}},
		})
		if err != nil {
			t.Fatalf("marshal manifest: %v", err)
		}
		store := &artifacts.LocalDirStore{BaseDir: t.TempDir()}
		manifestPath, err := artifacts.StoreManifest(t.Context(), store, artifacts.RunMetadata{Commit: "1111111"}, manifestData)
		if err != nil {
			t.Fatalf("store manifest: %v", err)
		}
		run := makeBaseRun("base-1111111", "gke-labs/eval-runner", "main", "1111111", now, "", v1alpha1.RunPhaseCompleted,
			[]v1alpha1.EvalStatus{{ID: "taskA", Phase: v1alpha1.EvalPhaseCompleted, Samples: 64, Successes: 32}},
			&v1alpha1.SampleRange{Start: 1, End: 64})
		run.Status.Discovery = &v1alpha1.RunDiscoveryStatus{ManifestPath: manifestPath, EvalCount: 2}

		created := runPass(t, run, store)
		if len(created) != 1 || !slices.Equal(created[0].Spec.Evals, []string{"taskB"}) {
			t.Fatalf("expected 1 run selecting unseen uncapped [taskB], got %+v", created)
		}
	})
}

// TestHeadTopUp_StopCondition_USDBudget verifies that top-up stops when USD budget would be exceeded.
func TestHeadTopUp_StopCondition_USDBudget(t *testing.T) {
	s := setupScheme(t)
	now := time.Now()

	// 1. Spend already >= budget
	costSpent := 2.50
	runSpent := makeBaseRun("base-1111111", "gke-labs/eval-runner", "main", "1111111", now, "",
		v1alpha1.RunPhaseCompleted,
		[]v1alpha1.EvalStatus{{ID: "task1", Phase: v1alpha1.EvalPhaseCompleted, Samples: 8, Successes: 4}},
		&v1alpha1.SampleRange{Start: 1, End: 8})
	runSpent.Status.CostUSD = &costSpent

	fakeClient := fake.NewClientBuilder().WithScheme(s).WithObjects(runSpent).Build()
	budget := 2.00
	cfg := DefaultClusterConfig()
	cfg.HeadTopUpInterval = 6 * time.Hour
	cfg.HeadTargetCIHalfWidth = 0.01
	cfg.HeadMaxSamplesPerEval = 100
	cfg.DefaultBudgetUSD = &budget

	runner := NewHeadTopUpRunner(HeadTopUpRunnerOptions{
		Client:    fakeClient,
		Namespace: "eval-runner",
		Logger:    logr.Discard(),
		Config:    cfg,
	})

	created, err := runner.RunTopUpPass(t.Context())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(created) != 0 {
		t.Fatalf("expected 0 runs created because spend ($2.50) >= budget ($2.00), got %d", len(created))
	}

	// 2. Projected spend exceeds budget: spend $1.80 for 8 samples ($0.225/sample). Next batch of 8 samples costs $1.80 -> projected $3.60 > $2.00
	costProjected := 1.80
	runProjected := makeBaseRun("base-2222222", "gke-labs/eval-runner", "main", "2222222", now, "",
		v1alpha1.RunPhaseCompleted,
		[]v1alpha1.EvalStatus{{ID: "task1", Phase: v1alpha1.EvalPhaseCompleted, Samples: 8, Successes: 4}},
		&v1alpha1.SampleRange{Start: 1, End: 8})
	runProjected.Status.CostUSD = &costProjected

	fakeClient2 := fake.NewClientBuilder().WithScheme(s).WithObjects(runProjected).Build()
	runner2 := NewHeadTopUpRunner(HeadTopUpRunnerOptions{
		Client:    fakeClient2,
		Namespace: "eval-runner",
		Logger:    logr.Discard(),
		Config:    cfg,
	})

	created2, err := runner2.RunTopUpPass(t.Context())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(created2) != 0 {
		t.Fatalf("expected 0 runs created because projected spend ($3.60) > budget ($2.00), got %d", len(created2))
	}
}

// TestHeadTopUp_StopCondition_TwoConsecutiveFailedRunsZeroSamples verifies that top-up stops
// if the last two runs at head failed and contributed zero scored samples, logging the existing skip line.
func TestHeadTopUp_StopCondition_TwoConsecutiveFailedRunsZeroSamples(t *testing.T) {
	s := setupScheme(t)
	now := time.Now()

	runSeed := makeBaseRun("base-1111111", "gke-labs/eval-runner", "main", "1111111", now, "",
		v1alpha1.RunPhaseCompleted,
		[]v1alpha1.EvalStatus{{ID: "task1", Phase: v1alpha1.EvalPhaseCompleted, Samples: 8, Successes: 4}},
		&v1alpha1.SampleRange{Start: 1, End: 8})

	// Top-up run 2 failed with 0 samples
	run2Failed := makeBaseRun("base-1111111-2", "gke-labs/eval-runner", "main", "1111111", now.Add(time.Minute), "2",
		v1alpha1.RunPhaseFailed,
		nil,
		&v1alpha1.SampleRange{Start: 9, End: 16})

	// Top-up run 3 also failed with 0 samples
	run3Failed := makeBaseRun("base-1111111-3", "gke-labs/eval-runner", "main", "1111111", now.Add(2*time.Minute), "3",
		v1alpha1.RunPhaseFailed,
		nil,
		&v1alpha1.SampleRange{Start: 9, End: 16})

	fakeClient := fake.NewClientBuilder().WithScheme(s).WithObjects(runSeed, run2Failed, run3Failed).Build()
	cfg := DefaultClusterConfig()
	cfg.HeadTopUpInterval = 6 * time.Hour

	sink := &testLogSink{}
	logger := logr.New(sink)

	runner := NewHeadTopUpRunner(HeadTopUpRunnerOptions{
		Client:    fakeClient,
		Namespace: "eval-runner",
		Logger:    logger,
		Config:    cfg,
	})

	created, err := runner.RunTopUpPass(t.Context())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(created) != 0 {
		t.Fatalf("expected 0 runs created because two consecutive top-ups failed with zero samples, got %d", len(created))
	}

	foundLog := false
	for _, entry := range sink.entries {
		if strings.Contains(entry, "skipping head top-up: latest run failed at commit") {
			foundLog = true
			break
		}
	}
	if !foundLog {
		t.Fatalf("expected log 'skipping head top-up: latest run failed at commit', got logs: %v", sink.entries)
	}
}

// TestHeadTopUp_LatestRunFailed_WithScoredSamples_CreatesNextTopUp verifies that when the latest run
// is Failed but scored samples, top-up is not halted and the next run is created with the next window.
func TestHeadTopUp_LatestRunFailed_WithScoredSamples_CreatesNextTopUp(t *testing.T) {
	s := setupScheme(t)
	now := time.Now()

	runSeed := makeBaseRun("base-1111111", "gke-labs/eval-runner", "main", "1111111", now, "",
		v1alpha1.RunPhaseCompleted,
		[]v1alpha1.EvalStatus{{ID: "task1", Phase: v1alpha1.EvalPhaseCompleted, Samples: 8, Successes: 4}},
		&v1alpha1.SampleRange{Start: 1, End: 8})

	// Top-up run 2 failed, but scored 8 samples (e.g. restart rescued or one task hit deadline)
	run2Failed := makeBaseRun("base-1111111-2", "gke-labs/eval-runner", "main", "1111111", now.Add(time.Minute), "2",
		v1alpha1.RunPhaseFailed,
		[]v1alpha1.EvalStatus{
			{ID: "task1", Phase: v1alpha1.EvalPhaseCompleted, Samples: 8, Successes: 5},
			{ID: "task2", Phase: v1alpha1.EvalPhaseFailed, Samples: 0},
		},
		&v1alpha1.SampleRange{Start: 9, End: 16})

	fakeClient := fake.NewClientBuilder().WithScheme(s).WithObjects(runSeed, run2Failed).Build()
	cfg := DefaultClusterConfig()
	cfg.HeadTopUpInterval = 6 * time.Hour
	cfg.DefaultBatchSize = 8

	runner := NewHeadTopUpRunner(HeadTopUpRunnerOptions{
		Client:    fakeClient,
		Namespace: "eval-runner",
		Logger:    logr.Discard(),
		Config:    cfg,
	})

	created, err := runner.RunTopUpPass(t.Context())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(created) != 1 {
		t.Fatalf("expected 1 run created because failed run scored samples, got %d", len(created))
	}
	if created[0].Name != "base-1111111-3" {
		t.Errorf("expected run name base-1111111-3, got %s", created[0].Name)
	}
	if created[0].Labels[consumer.LabelTopUp] != "3" {
		t.Errorf("expected topUp label '3', got %s", created[0].Labels[consumer.LabelTopUp])
	}
	if created[0].Spec.SampleRange == nil || created[0].Spec.SampleRange.Start != 17 || created[0].Spec.SampleRange.End != 24 {
		t.Errorf("expected sample range 17..24, got %v", created[0].Spec.SampleRange)
	}
}

// TestHeadTopUp_LatestRunFailed_WithScoredSamples_SeenByStopConditions verifies that Failed-but-scored
// runs are pooled so stop conditions (CI half-width, sample cap) see all observations.
func TestHeadTopUp_LatestRunFailed_WithScoredSamples_SeenByStopConditions(t *testing.T) {
	s := setupScheme(t)
	now := time.Now()

	runSeed := makeBaseRun("base-1111111", "gke-labs/eval-runner", "main", "1111111", now, "",
		v1alpha1.RunPhaseCompleted,
		[]v1alpha1.EvalStatus{{ID: "task1", Phase: v1alpha1.EvalPhaseCompleted, Samples: 8, Successes: 4}},
		&v1alpha1.SampleRange{Start: 1, End: 8})

	// Top-up run 2 failed, but scored 8 samples
	run2Failed := makeBaseRun("base-1111111-2", "gke-labs/eval-runner", "main", "1111111", now.Add(time.Minute), "2",
		v1alpha1.RunPhaseFailed,
		[]v1alpha1.EvalStatus{{ID: "task1", Phase: v1alpha1.EvalPhaseCompleted, Samples: 8, Successes: 5}},
		&v1alpha1.SampleRange{Start: 9, End: 16})

	fakeClient := fake.NewClientBuilder().WithScheme(s).WithObjects(runSeed, run2Failed).Build()
	cfg := DefaultClusterConfig()
	cfg.HeadTopUpInterval = 6 * time.Hour
	cfg.HeadMaxSamplesPerEval = 16 // pooled samples (8 + 8 = 16) reaches this cap!

	runner := NewHeadTopUpRunner(HeadTopUpRunnerOptions{
		Client:    fakeClient,
		Namespace: "eval-runner",
		Logger:    logr.Discard(),
		Config:    cfg,
	})

	created, err := runner.RunTopUpPass(t.Context())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(created) != 0 {
		t.Fatalf("expected 0 runs created because sample cap reached (including Failed run's samples), got %d", len(created))
	}
}

// TestHeadTopUp_LatestRunFailed_SingleFailureZeroSamples_RetriesWindow verifies that a single Failed
// run with zero samples does not halt the loop and the un-evaluated window is retried.
func TestHeadTopUp_LatestRunFailed_SingleFailureZeroSamples_RetriesWindow(t *testing.T) {
	s := setupScheme(t)
	now := time.Now()

	runSeed := makeBaseRun("base-1111111", "gke-labs/eval-runner", "main", "1111111", now, "",
		v1alpha1.RunPhaseCompleted,
		[]v1alpha1.EvalStatus{{ID: "task1", Phase: v1alpha1.EvalPhaseCompleted, Samples: 8, Successes: 4}},
		&v1alpha1.SampleRange{Start: 1, End: 8})

	// Top-up run 2 failed with 0 samples
	run2Failed := makeBaseRun("base-1111111-2", "gke-labs/eval-runner", "main", "1111111", now.Add(time.Minute), "2",
		v1alpha1.RunPhaseFailed,
		nil,
		&v1alpha1.SampleRange{Start: 9, End: 16})

	fakeClient := fake.NewClientBuilder().WithScheme(s).WithObjects(runSeed, run2Failed).Build()
	cfg := DefaultClusterConfig()
	cfg.HeadTopUpInterval = 6 * time.Hour
	cfg.DefaultBatchSize = 8

	runner := NewHeadTopUpRunner(HeadTopUpRunnerOptions{
		Client:    fakeClient,
		Namespace: "eval-runner",
		Logger:    logr.Discard(),
		Config:    cfg,
	})

	created, err := runner.RunTopUpPass(t.Context())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(created) != 1 {
		t.Fatalf("expected 1 run created for single failure retry, got %d", len(created))
	}
	if created[0].Name != "base-1111111-3" {
		t.Errorf("expected run name base-1111111-3, got %s", created[0].Name)
	}
	// Window 9..16 should be retried because run2 contributed zero samples
	if created[0].Spec.SampleRange == nil || created[0].Spec.SampleRange.Start != 9 || created[0].Spec.SampleRange.End != 16 {
		t.Errorf("expected retried sample range 9..16, got %v", created[0].Spec.SampleRange)
	}
}

// TestHeadTopUp_WindowProgression_NormalAndDatasetExhaustion verifies the window progression
// and wrapping back to 1..batch when dataset is exhausted.
func TestHeadTopUp_WindowProgression_NormalAndDatasetExhaustion(t *testing.T) {
	s := setupScheme(t)
	now := time.Now()

	// 1. Normal progression: seed run evaluated 8 samples, next window is 9..16
	runSeed := makeBaseRun("base-1111111", "gke-labs/eval-runner", "main", "1111111", now, "",
		v1alpha1.RunPhaseCompleted,
		[]v1alpha1.EvalStatus{{ID: "task1", Phase: v1alpha1.EvalPhaseCompleted, Samples: 8, Successes: 4}},
		&v1alpha1.SampleRange{Start: 1, End: 8})

	fakeClient := fake.NewClientBuilder().WithScheme(s).WithObjects(runSeed).Build()
	cfg := DefaultClusterConfig()
	cfg.HeadTopUpInterval = 6 * time.Hour
	cfg.DefaultBatchSize = 8

	runner := NewHeadTopUpRunner(HeadTopUpRunnerOptions{
		Client:    fakeClient,
		Namespace: "eval-runner",
		Logger:    logr.Discard(),
		Config:    cfg,
	})

	created, err := runner.RunTopUpPass(t.Context())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(created) != 1 {
		t.Fatalf("expected 1 run created, got %d", len(created))
	}
	r2 := created[0]
	if r2.Name != "base-1111111-2" {
		t.Errorf("expected name base-1111111-2, got %s", r2.Name)
	}
	if r2.Labels[consumer.LabelTopUp] != "2" {
		t.Errorf("expected topup label '2', got %q", r2.Labels[consumer.LabelTopUp])
	}
	if r2.Spec.SampleRange == nil || r2.Spec.SampleRange.Start != 9 || r2.Spec.SampleRange.End != 16 {
		t.Errorf("expected sample range 9..16, got %+v", r2.Spec.SampleRange)
	}

	// 2. Dataset exhaustion: run-2 requested 9..16 (8 samples), but only evaluated 3 samples
	run2 := makeBaseRun("base-1111111-2", "gke-labs/eval-runner", "main", "1111111", now.Add(time.Minute), "2",
		v1alpha1.RunPhaseCompleted,
		[]v1alpha1.EvalStatus{{ID: "task1", Phase: v1alpha1.EvalPhaseCompleted, Samples: 3, Successes: 2, PossibleSamples: 10}},
		&v1alpha1.SampleRange{Start: 9, End: 16})

	fakeClient2 := fake.NewClientBuilder().WithScheme(s).WithObjects(runSeed, run2).Build()
	runner2 := NewHeadTopUpRunner(HeadTopUpRunnerOptions{
		Client:    fakeClient2,
		Namespace: "eval-runner",
		Logger:    logr.Discard(),
		Config:    cfg,
	})

	created2, err := runner2.RunTopUpPass(t.Context())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(created2) != 1 {
		t.Fatalf("expected 1 run created, got %d", len(created2))
	}
	r3 := created2[0]
	if r3.Name != "base-1111111-3" {
		t.Errorf("expected name base-1111111-3, got %s", r3.Name)
	}
	if r3.Labels[consumer.LabelTopUp] != "3" {
		t.Errorf("expected topup label '3', got %q", r3.Labels[consumer.LabelTopUp])
	}
	// Dataset was exhausted (prevEnd 16 >= PossibleSamples 10), so it should wrap back to 1..8
	if r3.Spec.SampleRange == nil || r3.Spec.SampleRange.Start != 1 || r3.Spec.SampleRange.End != 8 {
		t.Errorf("expected wrapped sample range 1..8, got %+v", r3.Spec.SampleRange)
	}
}

// TestHeadTopUp_NewestHeadOnlySelection verifies that only the newest head commit on a branch gets top-ups.
func TestHeadTopUp_NewestHeadOnlySelection(t *testing.T) {
	s := setupScheme(t)
	tOld := time.Now().Add(-24 * time.Hour)
	tNew := time.Now()

	// Old commit on main
	runOld := makeBaseRun("base-aaaaaaa", "gke-labs/eval-runner", "main", "aaaaaaa", tOld, "",
		v1alpha1.RunPhaseCompleted,
		[]v1alpha1.EvalStatus{{ID: "task1", Phase: v1alpha1.EvalPhaseCompleted, Samples: 8, Successes: 4}},
		&v1alpha1.SampleRange{Start: 1, End: 8})

	// Newest commit on main
	runNew := makeBaseRun("base-bbbbbbb", "gke-labs/eval-runner", "main", "bbbbbbb", tNew, "",
		v1alpha1.RunPhaseCompleted,
		[]v1alpha1.EvalStatus{{ID: "task1", Phase: v1alpha1.EvalPhaseCompleted, Samples: 8, Successes: 4}},
		&v1alpha1.SampleRange{Start: 1, End: 8})

	fakeClient := fake.NewClientBuilder().WithScheme(s).WithObjects(runOld, runNew).Build()
	cfg := DefaultClusterConfig()
	cfg.HeadTopUpInterval = 6 * time.Hour

	runner := NewHeadTopUpRunner(HeadTopUpRunnerOptions{
		Client:    fakeClient,
		Namespace: "eval-runner",
		Logger:    logr.Discard(),
		Config:    cfg,
	})

	created, err := runner.RunTopUpPass(t.Context())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(created) != 1 {
		t.Fatalf("expected exactly 1 run created for newest head only, got %d", len(created))
	}
	if created[0].Name != "base-bbbbbbb-2" {
		t.Errorf("expected top-up for newest head base-bbbbbbb-2, got %s", created[0].Name)
	}
	if created[0].Spec.Repo.Commit != "bbbbbbb" {
		t.Errorf("expected commit bbbbbbb, got %s", created[0].Spec.Repo.Commit)
	}
}

// TestHeadTopUp_InFlightSkip verifies that top-up does not run if a Run at the head commit is still in-flight.
func TestHeadTopUp_InFlightSkip(t *testing.T) {
	s := setupScheme(t)
	now := time.Now()

	phases := []v1alpha1.RunPhase{
		v1alpha1.RunPhasePending,
		v1alpha1.RunPhaseDiscovering,
		v1alpha1.RunPhaseRunning,
	}

	for _, phase := range phases {
		t.Run(string(phase), func(t *testing.T) {
			runInFlight := makeBaseRun("base-1111111", "gke-labs/eval-runner", "main", "1111111", now, "",
				phase, nil, &v1alpha1.SampleRange{Start: 1, End: 8})

			fakeClient := fake.NewClientBuilder().WithScheme(s).WithObjects(runInFlight).Build()
			cfg := DefaultClusterConfig()
			cfg.HeadTopUpInterval = 6 * time.Hour

			runner := NewHeadTopUpRunner(HeadTopUpRunnerOptions{
				Client:    fakeClient,
				Namespace: "eval-runner",
				Logger:    logr.Discard(),
				Config:    cfg,
			})

			created, err := runner.RunTopUpPass(t.Context())
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if len(created) != 0 {
				t.Fatalf("expected 0 runs created when run is in phase %s, got %d", phase, len(created))
			}
		})
	}
}

// TestHeadTopUp_ControllerAndSeriesPoolingIntegration verifies that a second base-<sha>-2 Run
// appears after the interval/pass and the series overview pools it with ObservationCount 2.
func TestHeadTopUp_ControllerAndSeriesPoolingIntegration(t *testing.T) {
	s := setupScheme(t)
	now := time.Now()
	repo := "gke-labs/eval-runner"
	branch := "main"
	commit := "c0ffee1"

	// 1. Initial completed seed run
	seedRun := makeBaseRun("base-c0ffee1", repo, branch, commit, now, "",
		v1alpha1.RunPhaseCompleted,
		[]v1alpha1.EvalStatus{
			{ID: "task/docs", Phase: v1alpha1.EvalPhaseCompleted, Samples: 8, Successes: 6},
		},
		&v1alpha1.SampleRange{Start: 1, End: 8})

	fakeClient := fake.NewClientBuilder().WithScheme(s).WithObjects(seedRun).Build()
	cfg := DefaultClusterConfig()
	cfg.HeadTopUpInterval = 6 * time.Hour
	cfg.DefaultBatchSize = 8
	cfg.HeadTargetCIHalfWidth = 0.01 // keep running top-ups
	cfg.HeadMaxSamplesPerEval = 64
	cfg.Repositories = []syncer.RepoConfig{
		{
			Name:     repo,
			Ref:      forge.RepoRef{Host: "github.com", Owner: "gke-labs", Name: "eval-runner"},
			Branches: []string{"main"},
		},
	}

	runner := NewHeadTopUpRunner(HeadTopUpRunnerOptions{
		Client:    fakeClient,
		Namespace: "eval-runner",
		Logger:    logr.Discard(),
		Config:    cfg,
	})

	// 2. Execute top-up pass
	created, err := runner.RunTopUpPass(t.Context())
	if err != nil {
		t.Fatalf("RunTopUpPass failed: %v", err)
	}
	if len(created) != 1 {
		t.Fatalf("expected 1 top-up run created, got %d", len(created))
	}
	topUpRun := created[0]
	if topUpRun.Name != "base-c0ffee1-2" {
		t.Fatalf("expected run name base-c0ffee1-2, got %s", topUpRun.Name)
	}

	// 3. Complete the top-up run
	topUpRun.Status.Phase = v1alpha1.RunPhaseCompleted
	topUpRun.Status.Evals = []v1alpha1.EvalStatus{
		{ID: "task/docs", Phase: v1alpha1.EvalPhaseCompleted, Samples: 8, Successes: 7},
	}
	if err := fakeClient.Update(t.Context(), topUpRun); err != nil {
		t.Fatalf("failed to update topUpRun: %v", err)
	}

	// 4. Verify that the UI pools both runs and displays pooled score 0.81 in overview
	uiServer := ui.NewServer(ui.Config{
		Client:           fakeClient,
		DefaultNamespace: "eval-runner",
	})

	req := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner?branch=main", nil)
	w := httptest.NewRecorder()
	uiServer.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("expected 200 OK from UI repo overview, got %d: %s", w.Code, w.Body.String())
	}
	body := w.Body.String()
	if !strings.Contains(body, "81.2%") {
		t.Errorf("expected overview body to contain pooled score 81.2%%, body:\n%s", body)
	}
}

// TestHeadTopUp_StartAndRearm verifies that the background Start loop runs on ticks and can rearm.
func TestHeadTopUp_StartAndRearm(t *testing.T) {
	s := setupScheme(t)
	now := time.Now()
	repo := "gke-labs/eval-runner"
	branch := "main"
	commit := "feedbac"

	seedRun := makeBaseRun("base-feedbac", repo, branch, commit, now, "",
		v1alpha1.RunPhaseCompleted,
		[]v1alpha1.EvalStatus{
			{ID: "task1", Phase: v1alpha1.EvalPhaseCompleted, Samples: 8, Successes: 4},
		},
		&v1alpha1.SampleRange{Start: 1, End: 8})

	fakeClient := fake.NewClientBuilder().WithScheme(s).WithObjects(seedRun).Build()
	cfg := DefaultClusterConfig()
	cfg.HeadTopUpInterval = 0 // start disabled

	runner := NewHeadTopUpRunner(HeadTopUpRunnerOptions{
		Client:       fakeClient,
		Namespace:    "eval-runner",
		Logger:       logr.Discard(),
		Config:       cfg,
		InitialDelay: 10 * time.Millisecond,
	})

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	errCh := make(chan error, 1)
	go func() {
		errCh <- runner.Start(ctx)
	}()

	// Since disabled, nothing created
	time.Sleep(20 * time.Millisecond)
	var runList v1alpha1.RunList
	if err := fakeClient.List(t.Context(), &runList); err != nil {
		t.Fatalf("failed to list runs: %v", err)
	}
	if len(runList.Items) != 1 {
		t.Fatalf("expected 1 run while disabled, got %d", len(runList.Items))
	}

	// Update config to 10ms interval
	cfg.HeadTopUpInterval = 10 * time.Millisecond
	runner.UpdateConfig(cfg)

	// Wait for tick using an Eventually loop
	pollCtx, pollCancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer pollCancel()
	created := false
	for !created {
		select {
		case <-pollCtx.Done():
			t.Fatalf("timed out waiting for top-up run to be created after rearm")
		case <-time.After(10 * time.Millisecond):
			if err := fakeClient.List(t.Context(), &runList); err == nil && len(runList.Items) >= 2 {
				created = true
			}
		}
	}

	cancel()
	select {
	case err := <-errCh:
		if err != nil {
			t.Errorf("expected clean exit from Start, got: %v", err)
		}
	case <-time.After(500 * time.Millisecond):
		t.Errorf("Start did not exit within 500ms after context cancellation")
	}
}

func TestHeadTopUp_VOISelection(t *testing.T) {
	now := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	sink := &artifacts.LocalDirStore{BaseDir: t.TempDir()}

	storeManifest := func(commit string, manifest v1alpha1.Manifest) string {
		t.Helper()
		data, err := json.Marshal(manifest)
		if err != nil {
			t.Fatalf("marshal manifest: %v", err)
		}
		path, err := artifacts.StoreManifest(t.Context(), sink, artifacts.RunMetadata{Commit: commit}, data)
		if err != nil {
			t.Fatalf("store manifest: %v", err)
		}
		return path
	}

	timedStatus := func(id, evalSet string, samples, successes int, duration time.Duration) v1alpha1.EvalStatus {
		started := metav1.NewTime(now)
		finished := metav1.NewTime(now.Add(duration))
		return v1alpha1.EvalStatus{
			ID: id, EvalSet: evalSet, Phase: v1alpha1.EvalPhaseCompleted,
			StartedAt: &started, FinishedAt: &finished, Samples: samples, Successes: successes,
		}
	}

	runPass := func(t *testing.T, cfg ClusterConfig, changedFiles func(context.Context, string, string, string) ([]string, error), runs ...client.Object) []*v1alpha1.Run {
		t.Helper()
		runner := NewHeadTopUpRunner(HeadTopUpRunnerOptions{
			Client:       fake.NewClientBuilder().WithScheme(setupScheme(t)).WithObjects(runs...).Build(),
			Namespace:    "eval-runner",
			Logger:       logr.Discard(),
			Config:       cfg,
			ArtifactSink: sink,
			ChangedFiles: changedFiles,
		})
		created, err := runner.RunTopUpPass(t.Context())
		if err != nil {
			t.Fatalf("RunTopUpPass: %v", err)
		}
		return created
	}

	assertSelectedEvals := func(t *testing.T, created []*v1alpha1.Run, want []string) {
		t.Helper()
		if len(created) != 1 {
			t.Fatalf("expected 1 run, got %d", len(created))
		}
		if !slices.Equal(created[0].Spec.Evals, want) {
			t.Fatalf("got Spec.Evals = %v, want %v", created[0].Spec.Evals, want)
		}
	}

	t.Run("orders positive-ROI evals by uncertainty and duration while excluding converged and capped evals", func(t *testing.T) {
		longTimeout := 1800
		manifestPath := storeManifest("1111111", v1alpha1.Manifest{
			Evals: []v1alpha1.ManifestEval{
				{ID: "slow-noisy", Spec: "s.py@slow"},
				{ID: "settled", Spec: "s.py@settled"},
				{ID: "noisy", Spec: "s.py@noisy"},
				{ID: "unseen", Spec: "s.py@unseen", TimeoutSeconds: &longTimeout},
				{ID: "capped", Spec: "s.py@capped"},
				{ID: "converged", Spec: "s.py@converged"},
			},
		})
		seed := makeBaseRun("base-1111111", "gke-labs/eval-runner", "main", "1111111", now, "", v1alpha1.RunPhaseCompleted,
			[]v1alpha1.EvalStatus{
				timedStatus("slow-noisy", "", 16, 8, 120*time.Second),
				timedStatus("settled", "", 16, 16, 10*time.Second),
				timedStatus("noisy", "", 16, 8, 10*time.Second),
				timedStatus("capped", "", 64, 32, 10*time.Second),
				timedStatus("converged", "", 50, 50, 10*time.Second),
			},
			&v1alpha1.SampleRange{Start: 1, End: 16})
		seed.Status.Discovery = &v1alpha1.RunDiscoveryStatus{ManifestPath: manifestPath}

		cfg := DefaultClusterConfig()
		cfg.HeadTopUpInterval = 6 * time.Hour
		// A tight pass time budget (100s) must still accept the unseen eval (estimated from suite median, not its 1800s timeout).
		cfg.HeadTopUpTimeBudget = 100 * time.Second
		assertSelectedEvals(t, runPass(t, cfg, nil, seed), []string{"unseen", "noisy", "settled", "slow-noisy"})
	})

	t.Run("amortizes warm evalSet setupCommand and falls back to older run manifest on retry", func(t *testing.T) {
		setupTimeout := 1800
		manifestPath := storeManifest("2222222", v1alpha1.Manifest{
			EvalSets: []v1alpha1.ManifestEvalSet{
				{
					Name: "set-a", SetupCommand: []string{"setup.sh"}, SetupTimeoutSeconds: &setupTimeout,
					Evals: []v1alpha1.ManifestEval{
						{ID: "a-noisy", Spec: "a.py@noisy"},
						{ID: "a-settled", Spec: "a.py@settled"},
					},
				},
				{
					Name: "set-b", SetupCommand: []string{"setup.sh"}, SetupTimeoutSeconds: &setupTimeout,
					Evals: []v1alpha1.ManifestEval{{ID: "b-moderate", Spec: "b.py@mod"}},
				},
			},
		})
		seed := makeBaseRun("base-2222222", "gke-labs/eval-runner", "main", "2222222", now, "", v1alpha1.RunPhaseCompleted,
			[]v1alpha1.EvalStatus{
				timedStatus("a-noisy", "set-a", 16, 8, 10*time.Second),
				timedStatus("a-settled", "set-a", 16, 16, 10*time.Second),
				timedStatus("b-moderate", "set-b", 16, 14, 10*time.Second),
			},
			&v1alpha1.SampleRange{Start: 1, End: 16})
		seed.Status.Discovery = &v1alpha1.RunDiscoveryStatus{ManifestPath: manifestPath}

		cfg := DefaultClusterConfig()
		cfg.HeadTopUpInterval = 6 * time.Hour
		// Unmeasured SetupTimeoutSeconds (1800s) must not starve a finite HeadTopUpTimeBudget (200s).
		cfg.HeadTopUpTimeBudget = 200 * time.Second
		assertSelectedEvals(t, runPass(t, cfg, nil, seed), []string{"a-noisy", "a-settled", "b-moderate"})

		timing := &v1alpha1.EvalSetTimingSummary{
			Setup:    &v1alpha1.EvalSetStepTiming{CompletedCount: 1, TotalDurationMilliseconds: 100000},
			Reset:    &v1alpha1.EvalSetStepTiming{CompletedCount: 1, TotalDurationMilliseconds: 5000},
			Teardown: &v1alpha1.EvalSetStepTiming{CompletedCount: 1, TotalDurationMilliseconds: 20000},
		}
		seed.Status.EvalSetPools = []v1alpha1.EvalSetPoolStatus{{Name: "set-a", Timing: timing}, {Name: "set-b", Timing: timing}}

		// Without a tight time budget, ROI ordering still fills warm set-a (a-settled) before opening cold set-b (b-moderate).
		cfg.HeadTopUpTimeBudget = 0
		assertSelectedEvals(t, runPass(t, cfg, nil, seed), []string{"a-noisy", "a-settled", "b-moderate"})
		cfg.HeadTopUpTimeBudget = 200 * time.Second
		assertSelectedEvals(t, runPass(t, cfg, nil, seed), []string{"a-noisy", "a-settled"})

		// Retry after zero-sample failure with missing manifest falls back to seed's manifest.
		failedRetry := makeBaseRun("base-2222222-2", "gke-labs/eval-runner", "main", "2222222", now.Add(time.Minute), "2",
			v1alpha1.RunPhaseFailed, nil, &v1alpha1.SampleRange{Start: 17, End: 24})
		failedRetry.Status.Discovery = &v1alpha1.RunDiscoveryStatus{ManifestPath: sink.ArtifactPrefix("missing") + "manifest.json"}
		cfg.HeadTopUpTimeBudget = 10 * time.Minute
		cfg.HeadTopUpMaxEvals = 1
		retried := runPass(t, cfg, nil, seed, failedRetry)
		assertSelectedEvals(t, retried, []string{"a-noisy"})
		if retried[0].Spec.SampleRange == nil || retried[0].Spec.SampleRange.Start != 17 {
			t.Fatalf("expected retry window starting at 17, got %+v", retried[0].Spec.SampleRange)
		}
	})

	t.Run("creates no Run when every eval has zero ROI", func(t *testing.T) {
		manifestPath := storeManifest("3333333", v1alpha1.Manifest{
			Evals: []v1alpha1.ManifestEval{
				{ID: "settled-pass", Spec: "p.py@pass"},
				{ID: "settled-fail", Spec: "f.py@fail"},
			},
		})
		// Pooled overall is 50/100 (50%, overall CI half-width ~0.097 > 0.05),
		// yet each individual eval is settled (50/50 and 0/50 -> individual CI half-width ~0.036 <= 0.05).
		seed := makeBaseRun("base-3333333", "gke-labs/eval-runner", "main", "3333333", now, "", v1alpha1.RunPhaseCompleted,
			[]v1alpha1.EvalStatus{
				timedStatus("settled-pass", "", 50, 50, 10*time.Second),
				timedStatus("settled-fail", "", 50, 0, 10*time.Second),
			},
			&v1alpha1.SampleRange{Start: 1, End: 50})
		seed.Status.Discovery = &v1alpha1.RunDiscoveryStatus{ManifestPath: manifestPath}

		cfg := DefaultClusterConfig()
		cfg.HeadTopUpInterval = 6 * time.Hour
		cfg.HeadTargetCIHalfWidth = 0.05
		cfg.HeadMaxSamplesPerEval = 100
		if created := runPass(t, cfg, nil, seed); len(created) != 0 {
			t.Fatalf("expected 0 runs when all evals have zero ROI, got %d (%v)", len(created), created[0].Spec.Evals)
		}
	})

	t.Run("invalidates cross-commit priors on touched paths or diverging head regressions", func(t *testing.T) {
		manifestPath := storeManifest("4444444", v1alpha1.Manifest{
			Evals: []v1alpha1.ManifestEval{
				{ID: "api-eval", Spec: "a.py@api", Paths: []string{"api/**"}},
				{ID: "docs-eval", Spec: "d.py@docs", Paths: []string{"docs/**"}},
			},
		})
		previousRun := makeBaseRun("base-3333333", "gke-labs/eval-runner", "main", "3333333", now.Add(-time.Hour), "", v1alpha1.RunPhaseCompleted,
			[]v1alpha1.EvalStatus{
				timedStatus("api-eval", "", 50, 50, 10*time.Second),
				timedStatus("docs-eval", "", 50, 50, 10*time.Second),
			},
			&v1alpha1.SampleRange{Start: 1, End: 50})
		headRun := makeBaseRun("base-4444444", "gke-labs/eval-runner", "main", "4444444", now, "", v1alpha1.RunPhaseCompleted,
			[]v1alpha1.EvalStatus{
				timedStatus("api-eval", "", 4, 4, 10*time.Second),
				timedStatus("docs-eval", "", 4, 4, 10*time.Second),
			},
			&v1alpha1.SampleRange{Start: 1, End: 4})
		headRun.Status.Discovery = &v1alpha1.RunDiscoveryStatus{ManifestPath: manifestPath}

		changedFiles := func(_ context.Context, _, _, _ string) ([]string, error) {
			return []string{"docs/guide.md"}, nil
		}
		cfg := DefaultClusterConfig()
		cfg.HeadTopUpInterval = 6 * time.Hour
		cfg.HeadTargetCIHalfWidth = 0.05
		// api-eval carries its decayed prior (40 + 4 = 44 -> CI <= 0.05 -> zero ROI);
		// docs-eval's prior is invalidated by docs/guide.md (only 4/4 -> high VOI).
		assertSelectedEvals(t, runPass(t, cfg, changedFiles, previousRun, headRun), []string{"docs-eval"})

		// Head regression (0/8) on untouched-paths api-eval after 10 green commits (16/16 each)
		// diverges from its prior and must not be suppressed.
		runs := make([]client.Object, 0, 11)
		for i := range 10 {
			sha := fmt.Sprintf("33333%02d", i)
			runs = append(runs, makeBaseRun("base-"+sha, "gke-labs/eval-runner", "main", sha, now.Add(-time.Duration(10-i)*time.Hour), "", v1alpha1.RunPhaseCompleted,
				[]v1alpha1.EvalStatus{timedStatus("api-eval", "", 16, 16, 10*time.Second)},
				&v1alpha1.SampleRange{Start: 1, End: 16}))
		}
		regressedHead := makeBaseRun("base-4444444", "gke-labs/eval-runner", "main", "4444444", now, "", v1alpha1.RunPhaseCompleted,
			[]v1alpha1.EvalStatus{
				timedStatus("api-eval", "", 8, 0, 10*time.Second),
				timedStatus("docs-eval", "", 50, 50, 10*time.Second),
			},
			&v1alpha1.SampleRange{Start: 1, End: 8})
		regressedHead.Status.Discovery = &v1alpha1.RunDiscoveryStatus{ManifestPath: manifestPath}
		runs = append(runs, regressedHead)
		assertSelectedEvals(t, runPass(t, cfg, changedFiles, runs...), []string{"api-eval"})
	})
}

func TestHeadTopUp_MultiModelIndependentTopUps(t *testing.T) {
	now := time.Now().UTC()
	repo := "gke-labs/eval-runner"
	branch := "main"
	commit := "1111111111111111111111111111111111111111"
	model1 := "google/gemini-3.8-flash"
	model2 := "google/gemini-3.7-flash"

	seed1Name := consumer.BaselineRunName(repo, commit, false)
	seed2Name := consumer.BaselineRunNameForModel(repo, commit, model2, false)

	seed1 := makeBaseRun(seed1Name, repo, branch, commit, now, "",
		v1alpha1.RunPhaseCompleted,
		[]v1alpha1.EvalStatus{{ID: "docs/task-1", Phase: v1alpha1.EvalPhaseCompleted, Samples: 8, Successes: 5}},
		&v1alpha1.SampleRange{Start: 1, End: 8})
	seed1.Spec.Model = model1

	seed2 := makeBaseRun(seed2Name, repo, branch, commit, now, "",
		v1alpha1.RunPhaseCompleted,
		[]v1alpha1.EvalStatus{{ID: "docs/task-1", Phase: v1alpha1.EvalPhaseCompleted, Samples: 8, Successes: 4}},
		&v1alpha1.SampleRange{Start: 1, End: 8})
	seed2.Spec.Model = model2

	t.Run("tops up each configured model independently without collisions", func(t *testing.T) {
		scheme := setupScheme(t)
		fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(seed1.DeepCopy(), seed2.DeepCopy()).Build()
		cfg := DefaultClusterConfig()
		cfg.HeadTopUpInterval = 6 * time.Hour
		cfg.DefaultBatchSize = 8
		cfg.HeadTargetCIHalfWidth = 0.01
		cfg.HeadMaxSamplesPerEval = 64
		cfg.Repositories = []syncer.RepoConfig{
			{
				Name:     repo,
				Ref:      forge.RepoRef{Host: "github.com", Owner: "gke-labs", Name: "eval-runner"},
				Branches: []string{branch},
				Models:   []string{model1, model2},
			},
		}

		runner := NewHeadTopUpRunner(HeadTopUpRunnerOptions{
			Client:    fakeClient,
			Namespace: "eval-runner",
			Logger:    logr.Discard(),
			Config:    cfg,
		})

		created, err := runner.RunTopUpPass(t.Context())
		if err != nil {
			t.Fatalf("RunTopUpPass failed: %v", err)
		}
		if len(created) != 2 {
			t.Fatalf("expected 2 top-up runs (one per model), got %d", len(created))
		}

		byModel := make(map[string]*v1alpha1.Run)
		for _, r := range created {
			byModel[r.Spec.Model] = r
		}
		if byModel[model1] == nil || byModel[model1].Name != seed1Name+"-2" {
			t.Errorf("expected top-up run %s-2 for %s, got %+v", seed1Name, model1, byModel[model1])
		}
		if byModel[model2] == nil || byModel[model2].Name != seed2Name+"-2" {
			t.Errorf("expected top-up run %s-2 for %s, got %+v", seed2Name, model2, byModel[model2])
		}
	})

	t.Run("in-flight run for one model does not block another model", func(t *testing.T) {
		scheme := setupScheme(t)
		inFlightModel1 := makeBaseRun(seed1Name+"-2", repo, branch, commit, now.Add(time.Minute), "2",
			v1alpha1.RunPhaseRunning, nil, &v1alpha1.SampleRange{Start: 9, End: 16})
		inFlightModel1.Spec.Model = model1

		fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(seed1.DeepCopy(), inFlightModel1, seed2.DeepCopy()).Build()
		cfg := DefaultClusterConfig()
		cfg.HeadTopUpInterval = 6 * time.Hour
		cfg.DefaultBatchSize = 8
		cfg.HeadTargetCIHalfWidth = 0.01
		cfg.HeadMaxSamplesPerEval = 64
		cfg.Repositories = []syncer.RepoConfig{
			{
				Name:     repo,
				Ref:      forge.RepoRef{Host: "github.com", Owner: "gke-labs", Name: "eval-runner"},
				Branches: []string{branch},
				Models:   []string{model1, model2},
			},
		}

		runner := NewHeadTopUpRunner(HeadTopUpRunnerOptions{
			Client:    fakeClient,
			Namespace: "eval-runner",
			Logger:    logr.Discard(),
			Config:    cfg,
		})

		created, err := runner.RunTopUpPass(t.Context())
		if err != nil {
			t.Fatalf("RunTopUpPass failed: %v", err)
		}
		if len(created) != 1 || created[0].Spec.Model != model2 || created[0].Name != seed2Name+"-2" {
			t.Fatalf("expected only model2 top-up %s-2, got %+v", seed2Name, created)
		}
	})

	t.Run("removing a model from config stops topping it up", func(t *testing.T) {
		scheme := setupScheme(t)
		fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(seed1.DeepCopy(), seed2.DeepCopy()).Build()
		cfg := DefaultClusterConfig()
		cfg.HeadTopUpInterval = 6 * time.Hour
		cfg.DefaultBatchSize = 8
		cfg.HeadTargetCIHalfWidth = 0.01
		cfg.HeadMaxSamplesPerEval = 64
		cfg.Repositories = []syncer.RepoConfig{
			{
				Name:     repo,
				Ref:      forge.RepoRef{Host: "github.com", Owner: "gke-labs", Name: "eval-runner"},
				Branches: []string{branch},
				Models:   []string{model1},
			},
		}

		runner := NewHeadTopUpRunner(HeadTopUpRunnerOptions{
			Client:    fakeClient,
			Namespace: "eval-runner",
			Logger:    logr.Discard(),
			Config:    cfg,
		})

		created, err := runner.RunTopUpPass(t.Context())
		if err != nil {
			t.Fatalf("RunTopUpPass failed: %v", err)
		}
		if len(created) != 1 || created[0].Spec.Model != model1 {
			t.Fatalf("expected only model1 top-up, got %+v", created)
		}
	})
}

func TestHeadTopUp_EvalSubsetSelection(t *testing.T) {
	now := time.Now().UTC()
	repo := "gke-labs/terminal-bench"
	commit := "1111111111111111111111111111111111111111"
	modelA := "google/gemini-3.8-flash"
	modelB := "google/gemini-3.7-flash"

	makeSuiteRun := func(name, model string, createdAt time.Time, rates map[string]float64, costUSD float64) *v1alpha1.Run {
		evals := make([]v1alpha1.EvalStatus, 0, len(rates))
		for id, rate := range rates {
			r := rate
			evals = append(evals, v1alpha1.EvalStatus{
				ID:          id,
				Phase:       v1alpha1.EvalPhaseCompleted,
				Samples:     2,
				Successes:   int(rate * 2),
				SuccessRate: &r,
			})
		}
		run := makeBaseRun(name, repo, "main", commit, createdAt, "", v1alpha1.RunPhaseCompleted, evals, &v1alpha1.SampleRange{Start: 1, End: 2})
		run.Spec.Model = model
		run.Status.Discovery = &v1alpha1.RunDiscoveryStatus{EvalCount: len(rates)}
		if costUSD > 0 {
			cost := costUSD
			run.Status.CostUSD = &cost
		}
		return run
	}

	buildRates := func() (*v1alpha1.Manifest, map[string]float64, map[string]float64) {
		manifest := &v1alpha1.Manifest{}
		ratesA, ratesB := make(map[string]float64), make(map[string]float64)
		for i := range 2 {
			id := fmt.Sprintf("divergent/eval-%02d", i)
			manifest.Evals = append(manifest.Evals, v1alpha1.ManifestEval{ID: id})
			ratesA[id], ratesB[id] = 1.0, 0.0
		}
		for i := range 2 {
			id := fmt.Sprintf("uncertain/eval-%02d", i)
			manifest.Evals = append(manifest.Evals, v1alpha1.ManifestEval{ID: id})
			ratesA[id], ratesB[id] = 0.5, 0.5
		}
		for i := range 8 {
			id := fmt.Sprintf("passing/eval-%02d", i)
			manifest.Evals = append(manifest.Evals, v1alpha1.ManifestEval{ID: id})
			ratesA[id], ratesB[id] = 1.0, 1.0
		}
		for i := range 8 {
			id := fmt.Sprintf("zero/eval-%02d", i)
			manifest.Evals = append(manifest.Evals, v1alpha1.ManifestEval{ID: id})
			ratesA[id], ratesB[id] = 0.0, 0.0
		}
		return manifest, ratesA, ratesB
	}

	t.Run("cluster HeadTopUpMaxEvals attaches EvalSubset and bounds projected USD cost", func(t *testing.T) {
		_, ratesA, _ := buildRates()
		// Seed cost $20 across 20 evals ($1/eval); budget $28 allows a 6-eval subset (+$6) but not a full 20-eval sweep (+$20).
		seed := makeSuiteRun("base-1111111", modelA, now.Add(-time.Hour), ratesA, 20.0)
		fakeClient := fake.NewClientBuilder().WithScheme(setupScheme(t)).WithObjects(seed).Build()
		budget := 28.0
		cfg := DefaultClusterConfig()
		cfg.HeadTopUpInterval = 6 * time.Hour
		cfg.DefaultBatchSize = 2
		cfg.DefaultBudgetUSD = &budget
		cfg.HeadTopUpMaxEvals = 6

		runner := NewHeadTopUpRunner(HeadTopUpRunnerOptions{
			Client:    fakeClient,
			Namespace: "eval-runner",
			Logger:    logr.Discard(),
			Config:    cfg,
		})
		created, err := runner.RunTopUpPass(t.Context())
		if err != nil {
			t.Fatalf("RunTopUpPass: %v", err)
		}
		if len(created) != 1 || created[0].Spec.EvalSubset == nil || created[0].Spec.EvalSubset.MaxEvals == nil || *created[0].Spec.EvalSubset.MaxEvals != 6 {
			t.Fatalf("expected 1 top-up Run with EvalSubset.MaxEvals=6, got %+v", created)
		}
		if len(created[0].Spec.Evals) != 0 {
			t.Errorf("expected empty Spec.Evals when EvalSubset is set, got %v", created[0].Spec.Evals)
		}
	})

	t.Run("repo EvalSubset overrides cluster config", func(t *testing.T) {
		_, ratesA, _ := buildRates()
		seed := makeSuiteRun("base-1111111", modelA, now.Add(-time.Hour), ratesA, 0)
		fakeClient := fake.NewClientBuilder().WithScheme(setupScheme(t)).WithObjects(seed).Build()
		repoMax := 8
		minPass := 0.25
		cfg := DefaultClusterConfig()
		cfg.HeadTopUpInterval = 6 * time.Hour
		cfg.HeadTopUpMaxEvals = 15
		cfg.Repositories = []syncer.RepoConfig{{
			Name:       "gke-labs/terminal-bench",
			Ref:        forge.RepoRef{Host: "github.com", Owner: "gke-labs", Name: "terminal-bench"},
			Branches:   []string{"main"},
			Models:     []string{modelA},
			EvalSubset: &v1alpha1.EvalSubsetSpec{MaxEvals: &repoMax, MinPassingFraction: &minPass},
		}}

		runner := NewHeadTopUpRunner(HeadTopUpRunnerOptions{
			Client:    fakeClient,
			Namespace: "eval-runner",
			Logger:    logr.Discard(),
			Config:    cfg,
		})
		created, err := runner.RunTopUpPass(t.Context())
		if err != nil {
			t.Fatalf("RunTopUpPass: %v", err)
		}
		if len(created) != 1 || created[0].Spec.EvalSubset == nil || *created[0].Spec.EvalSubset.MaxEvals != 8 || *created[0].Spec.EvalSubset.MinPassingFraction != 0.25 {
			t.Fatalf("expected repo EvalSubset {8, 0.25}, got %+v", created)
		}
	})

	t.Run("multi-model top-up auto-focuses EvalSubset and preserves RunReconciler SuiteEstimate", func(t *testing.T) {
		manifest, ratesA, ratesB := buildRates()
		seedA := makeSuiteRun("base-1111111-modela", modelA, now.Add(-time.Hour), ratesA, 0)
		seedB := makeSuiteRun("base-1111111-modelb", modelB, now.Add(-time.Hour), ratesB, 0)
		scheme := setupScheme(t)
		fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(seedA, seedB).Build()
		cfg := DefaultClusterConfig()
		cfg.HeadTopUpInterval = 6 * time.Hour
		cfg.Repositories = []syncer.RepoConfig{{
			Name:     "gke-labs/terminal-bench",
			Ref:      forge.RepoRef{Host: "github.com", Owner: "gke-labs", Name: "terminal-bench"},
			Branches: []string{"main"},
			Models:   []string{modelA, modelB},
		}}

		runner := NewHeadTopUpRunner(HeadTopUpRunnerOptions{
			Client:    fakeClient,
			Namespace: "eval-runner",
			Logger:    logr.Discard(),
			Config:    cfg,
		})
		created, err := runner.RunTopUpPass(t.Context())
		if err != nil {
			t.Fatalf("RunTopUpPass: %v", err)
		}
		if len(created) != 2 {
			t.Fatalf("expected 2 model top-up runs, got %d", len(created))
		}
		var topUpA *v1alpha1.Run
		for _, run := range created {
			if run.Spec.EvalSubset == nil || run.Spec.EvalSubset.MaxEvals == nil || *run.Spec.EvalSubset.MaxEvals >= len(manifest.Evals) {
				t.Fatalf("expected focused EvalSubset (< %d) on %s, got %+v", len(manifest.Evals), run.Name, run.Spec.EvalSubset)
			}
			if run.Spec.Model == modelA {
				topUpA = run
			}
		}
		if topUpA == nil {
			t.Fatalf("missing modelA top-up run")
		}
		topUpA.CreationTimestamp = metav1.NewTime(now)

		reconciler := &RunReconciler{Client: fakeClient}
		selected := reconciler.selectStratifiedSubset(t.Context(), topUpA, manifest)
		if len(selected) != *topUpA.Spec.EvalSubset.MaxEvals {
			t.Fatalf("selected %d evals, want %d", len(selected), *topUpA.Spec.EvalSubset.MaxEvals)
		}
		for _, mustInclude := range []string{"divergent/eval-00", "divergent/eval-01", "uncertain/eval-00", "uncertain/eval-01"} {
			if !slices.Contains(selected, mustInclude) {
				t.Errorf("expected high-signal eval %q in selected subset %v", mustInclude, selected)
			}
		}

		evalStatuses := make([]v1alpha1.EvalStatus, 0, len(selected))
		for _, id := range selected {
			rate := ratesA[id]
			evalStatuses = append(evalStatuses, v1alpha1.EvalStatus{
				ID:          id,
				Phase:       v1alpha1.EvalPhaseCompleted,
				Samples:     2,
				Successes:   int(rate * 2),
				SuccessRate: &rate,
			})
		}
		estimate := reconciler.computeRunSuiteEstimateStatus(t.Context(), topUpA, manifest, evalStatuses)
		wantScore := (2*1.0 + 2*0.5 + 8*1.0 + 8*0.0) / 20.0
		if estimate == nil || !estimate.IsSubset || !estimate.HasFullStrataCoverage {
			t.Fatalf("expected full-strata subset SuiteEstimate, got %+v", estimate)
		}
		if estimate.Score < wantScore-1e-6 || estimate.Score > wantScore+1e-6 {
			t.Errorf("SuiteEstimate.Score = %.5f, want %.5f", estimate.Score, wantScore)
		}
	})
}

func TestHeadTopUp_ReactiveTrigger(t *testing.T) {
	now := time.Now()

	t.Run("debounces burst into a single pass without waiting for hourly ticker", func(t *testing.T) {
		runSeed := makeBaseRun("base-1111111", "gke-labs/eval-runner", "main", "1111111", now, "",
			v1alpha1.RunPhaseCompleted,
			[]v1alpha1.EvalStatus{{ID: "task1", Phase: v1alpha1.EvalPhaseCompleted, Samples: 4, Successes: 2}},
			&v1alpha1.SampleRange{Start: 1, End: 4})
		var listCalls atomic.Int32
		createdCh := make(chan string, 4)
		fakeClient := fake.NewClientBuilder().WithScheme(setupScheme(t)).WithObjects(runSeed).
			WithInterceptorFuncs(interceptor.Funcs{
				List: func(ctx context.Context, underlying client.WithWatch, list client.ObjectList, options ...client.ListOption) error {
					if _, ok := list.(*v1alpha1.RunList); ok {
						listCalls.Add(1)
					}
					return underlying.List(ctx, list, options...)
				},
				Create: func(ctx context.Context, underlying client.WithWatch, obj client.Object, options ...client.CreateOption) error {
					if err := underlying.Create(ctx, obj, options...); err != nil {
						return err
					}
					if run, ok := obj.(*v1alpha1.Run); ok {
						createdCh <- run.Name
					}
					return nil
				},
			}).Build()

		cfg := DefaultClusterConfig()
		cfg.HeadTopUpInterval = time.Hour
		cfg.HeadMaxSamplesPerEval = 8
		runner := NewHeadTopUpRunner(HeadTopUpRunnerOptions{
			Client:          fakeClient,
			Namespace:       "eval-runner",
			Logger:          logr.Discard(),
			Config:          cfg,
			InitialDelay:    time.Hour,
			TriggerDebounce: 25 * time.Millisecond,
		})

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		errCh := make(chan error, 1)
		go func() { errCh <- runner.Start(ctx) }()

		for range 5 {
			runner.Trigger()
		}

		select {
		case name := <-createdCh:
			if name != "base-1111111-2" {
				t.Fatalf("created run = %q, want base-1111111-2", name)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for reactive top-up run")
		}

		cancel()
		select {
		case err := <-errCh:
			if err != nil {
				t.Errorf("Start returned error: %v", err)
			}
		case <-time.After(500 * time.Millisecond):
			t.Errorf("Start did not exit after cancel")
		}
		if got := listCalls.Load(); got != 1 {
			t.Fatalf("expected trigger burst to coalesce into 1 RunTopUpPass List call, got %d", got)
		}
	})

	t.Run("RunReconciler invokes OnBaselineRunTerminal only on non-superseded tracked-branch baseline terminal transitions", func(t *testing.T) {
		baseCompleted := makeBaseRun("base-1111111", "gke-labs/eval-runner", "main", "1111111", now, "", v1alpha1.RunPhaseRunning, nil, nil)
		baseFailed := makeBaseRun("base-2222222", "gke-labs/eval-runner", "main", "2222222", now, "", v1alpha1.RunPhaseRunning, nil, nil)
		baseSuperseded := makeBaseRun("base-5555555", "gke-labs/eval-runner", "main", "5555555", now, "", v1alpha1.RunPhaseRunning, nil, nil)
		baseSuperseded.Status.Conditions = []metav1.Condition{{Type: v1alpha1.ConditionTypeSuperseded, Status: metav1.ConditionTrue, Reason: "Superseded"}}
		prRun := makeBaseRun("pr-10-cand", "gke-labs/eval-runner", "main", "3333333", now, "", v1alpha1.RunPhaseRunning, nil, nil)
		prRun.Labels[consumer.LabelPR] = "10"
		manualRun := makeBaseRun("manual-run", "gke-labs/eval-runner", "main", "4444444", now, "", v1alpha1.RunPhaseRunning, nil, nil)
		delete(manualRun.Labels, consumer.LabelBranch)

		fakeClient := fake.NewClientBuilder().WithScheme(setupScheme(t)).
			WithStatusSubresource(&v1alpha1.Run{}).
			WithObjects(baseCompleted, baseFailed, baseSuperseded, prRun, manualRun).Build()

		var triggers atomic.Int32
		reconciler := &RunReconciler{
			Client:                fakeClient,
			OnBaselineRunTerminal: func() { triggers.Add(1) },
		}

		setPhase := func(name string, phase v1alpha1.RunPhase) {
			t.Helper()
			err := reconciler.updateRunStatus(t.Context(), types.NamespacedName{Namespace: "eval-runner", Name: name}, func(status *v1alpha1.RunStatus, _ int64) {
				status.Phase = phase
			})
			if err != nil {
				t.Fatalf("updateRunStatus(%s, %s): %v", name, phase, err)
			}
		}

		setPhase("base-1111111", v1alpha1.RunPhaseCompleted)
		setPhase("base-1111111", v1alpha1.RunPhaseCompleted) // already terminal -> must not re-trigger
		setPhase("base-2222222", v1alpha1.RunPhaseFailed)
		setPhase("base-5555555", v1alpha1.RunPhaseCompleted) // superseded drain -> must not trigger
		setPhase("pr-10-cand", v1alpha1.RunPhaseCompleted)
		setPhase("manual-run", v1alpha1.RunPhaseCompleted)

		if got := triggers.Load(); got != 2 {
			t.Fatalf("expected 2 reactive triggers (baseline Completed + baseline Failed), got %d", got)
		}
	})
}

func TestHeadTopUp_RegressionConfirmation(t *testing.T) {
	tOld := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	tNew := tOld.Add(time.Hour)
	repo := "gke-labs/eval-runner"

	evalStatus := func(id string, samples, successes int, expectedFail bool) v1alpha1.EvalStatus {
		return v1alpha1.EvalStatus{ID: id, Phase: v1alpha1.EvalPhaseCompleted, Samples: samples, Successes: successes, ExpectedFail: expectedFail}
	}
	makeRun := func(name, commit string, commitTime time.Time, end int, evals ...v1alpha1.EvalStatus) *v1alpha1.Run {
		return makeBaseRun(name, repo, "main", commit, commitTime, "", v1alpha1.RunPhaseCompleted, evals, &v1alpha1.SampleRange{Start: 1, End: end})
	}
	runPass := func(t *testing.T, mutateCfg func(*ClusterConfig), runs ...client.Object) []*v1alpha1.Run {
		t.Helper()
		cfg := DefaultClusterConfig()
		cfg.HeadTopUpInterval = time.Hour
		if mutateCfg != nil {
			mutateCfg(&cfg)
		}
		runner := NewHeadTopUpRunner(HeadTopUpRunnerOptions{
			Client:    fake.NewClientBuilder().WithScheme(setupScheme(t)).WithObjects(runs...).Build(),
			Namespace: "eval-runner",
			Logger:    logr.Discard(),
			Config:    cfg,
		})
		created, err := runner.RunTopUpPass(t.Context())
		if err != nil {
			t.Fatalf("RunTopUpPass: %v", err)
		}
		return created
	}

	t.Run("prioritizes suspected head and prior regression while skipping decided and expectedFail", func(t *testing.T) {
		runOld := makeRun("base-aaaaaaa", "aaaaaaa", tOld, 8,
			evalStatus("suspected", 8, 8, false), evalStatus("decided", 8, 8, false),
			evalStatus("exp-fail", 8, 8, false), evalStatus("noisy", 8, 4, false))
		runNew := makeRun("base-bbbbbbb", "bbbbbbb", tNew, 8,
			evalStatus("suspected", 8, 5, false), evalStatus("decided", 8, 0, false),
			evalStatus("exp-fail", 8, 5, true), evalStatus("noisy", 8, 4, false))

		created := runPass(t, nil, runOld, runNew)
		if len(created) != 2 || created[0].Spec.Repo.Commit != "bbbbbbb" || !slices.Equal(created[0].Spec.Evals, []string{"suspected"}) ||
			created[0].Annotations[AnnotationRegressionConfirmHead] != "" ||
			created[1].Spec.Repo.Commit != "aaaaaaa" || !slices.Equal(created[1].Spec.Evals, []string{"suspected"}) ||
			created[1].Annotations[AnnotationRegressionConfirmHead] != "bbbbbbb" {
			t.Fatalf("expected head and prior confirmation runs for suspected eval, got %+v", created)
		}

		// When C_old already has tighter lower error than C_new's upper error, schedule C_new only.
		created = runPass(t, nil,
			makeRun("base-aaaaaaa", "aaaaaaa", tOld, 16, evalStatus("suspected", 16, 15, false)),
			makeRun("base-bbbbbbb", "bbbbbbb", tNew, 8, evalStatus("suspected", 8, 5, false)),
		)
		if len(created) != 1 || created[0].Spec.Repo.Commit != "bbbbbbb" {
			t.Fatalf("expected single head confirmation run when prior error is tighter, got %+v", created)
		}
	})

	t.Run("clamps batch size and stops at confirmation cap", func(t *testing.T) {
		cap12 := func(cfg *ClusterConfig) { cfg.HeadMaxSamplesPerEval, cfg.DefaultBatchSize = 12, 8 }
		created := runPass(t, cap12,
			makeRun("base-aaaaaaa", "aaaaaaa", tOld, 8, evalStatus("suspected", 8, 8, false)),
			makeRun("base-bbbbbbb", "bbbbbbb", tNew, 8, evalStatus("suspected", 8, 5, false)),
		)
		if len(created) != 2 || created[0].Spec.SampleRange.Start != 9 || created[0].Spec.SampleRange.End != 12 ||
			created[1].Spec.Repo.Commit != "aaaaaaa" || created[1].Spec.SampleRange.Start != 9 || created[1].Spec.SampleRange.End != 12 {
			t.Fatalf("expected clamped 9..12 head and prior confirmation batches, got %+v", created)
		}

		// When C_new hits confirmation cap, schedule bounded confirmation on C_old alone.
		created = runPass(t, cap12,
			makeRun("base-aaaaaaa", "aaaaaaa", tOld, 8, evalStatus("suspected", 8, 8, false)),
			makeRun("base-bbbbbbb", "bbbbbbb", tNew, 12, evalStatus("suspected", 12, 8, false)),
		)
		if len(created) != 1 || created[0].Spec.Repo.Commit != "aaaaaaa" ||
			created[0].Spec.SampleRange.Start != 9 || created[0].Spec.SampleRange.End != 12 ||
			created[0].Annotations[AnnotationRegressionConfirmHead] != "bbbbbbb" {
			t.Fatalf("expected single clamped 9..12 prior confirmation run, got %+v", created)
		}

		if created := runPass(t, cap12,
			makeRun("base-aaaaaaa", "aaaaaaa", tOld, 12, evalStatus("suspected", 12, 12, false)),
			makeRun("base-bbbbbbb", "bbbbbbb", tNew, 12, evalStatus("suspected", 12, 9, false)),
		); len(created) != 0 {
			t.Fatalf("expected 0 runs once confirmation cap reached, got %d", len(created))
		}
	})

	t.Run("stops at branch USD budget including prior confirmation spend", func(t *testing.T) {
		headCost, priorConfirmCost := 4.0, 5.0
		withBudget := func(limit float64) func(*ClusterConfig) {
			return func(cfg *ClusterConfig) { cfg.DefaultBudgetUSD = &limit }
		}
		runOld := makeRun("base-aaaaaaa", "aaaaaaa", tOld, 8, evalStatus("suspected", 8, 8, false))
		runNew := makeRun("base-bbbbbbb", "bbbbbbb", tNew, 8, evalStatus("suspected", 8, 5, false))
		runNew.Status.CostUSD = &headCost

		if created := runPass(t, withBudget(6.0), runOld, runNew); len(created) != 0 {
			t.Fatalf("expected 0 runs when projected confirmation exceeds $6 budget, got %+v", created)
		}
		// $9 budget fits head confirmation ($4+$4=$8) but blocks a second prior confirmation ($8+$4=$12).
		if created := runPass(t, withBudget(9.0), runOld, runNew); len(created) != 1 || created[0].Spec.Repo.Commit != "bbbbbbb" {
			t.Fatalf("expected single head confirmation run under $9 budget, got %+v", created)
		}

		// Completed prior-commit confirmation spend for C_new counts toward C_new's $9 budget.
		runNewStillSuspected := makeRun("base-bbbbbbb", "bbbbbbb", tNew, 8, evalStatus("suspected", 8, 6, false))
		runNewStillSuspected.Status.CostUSD = &headCost
		confirmOld := makeBaseRun("base-aaaaaaa-2", repo, "main", "aaaaaaa", tOld, "2", v1alpha1.RunPhaseCompleted,
			[]v1alpha1.EvalStatus{evalStatus("suspected", 4, 4, false)}, &v1alpha1.SampleRange{Start: 9, End: 12})
		confirmOld.Annotations[AnnotationRegressionConfirmHead] = "bbbbbbb"
		confirmOld.Status.CostUSD = &priorConfirmCost
		if created := runPass(t, withBudget(9.0), runOld, confirmOld, runNewStillSuspected); len(created) != 0 {
			t.Fatalf("expected 0 runs once combined head + prior confirmation cost reaches $9 budget, got %+v", created)
		}
	})

	t.Run("falls back to normal head top-up when prior commit is unschedulable", func(t *testing.T) {
		cap12 := func(cfg *ClusterConfig) { cfg.HeadMaxSamplesPerEval, cfg.DefaultBatchSize = 12, 8 }
		baseRuns := func() (*v1alpha1.Run, *v1alpha1.Run) {
			return makeRun("base-aaaaaaa", "aaaaaaa", tOld, 8, evalStatus("suspected", 8, 8, false), evalStatus("other", 8, 4, false)),
				makeRun("base-bbbbbbb", "bbbbbbb", tNew, 12, evalStatus("suspected", 12, 8, false), evalStatus("other", 8, 4, false))
		}
		assertNormalFallback := func(t *testing.T, runs ...client.Object) {
			t.Helper()
			created := runPass(t, cap12, runs...)
			if len(created) != 1 || created[0].Spec.Repo.Commit != "bbbbbbb" || !slices.Equal(created[0].Spec.Evals, []string{"other"}) {
				t.Fatalf("expected normal head top-up fallback for uncapped eval, got %+v", created)
			}
		}

		runOld, runNew := baseRuns()
		inFlightOld := makeBaseRun("base-aaaaaaa-2", repo, "main", "aaaaaaa", tOld, "2", v1alpha1.RunPhaseRunning, nil, nil)
		assertNormalFallback(t, runOld, inFlightOld, runNew)

		runOld, runNew = baseRuns()
		fail1 := makeBaseRun("base-aaaaaaa-2", repo, "main", "aaaaaaa", tOld, "2", v1alpha1.RunPhaseFailed, nil, nil)
		fail2 := makeBaseRun("base-aaaaaaa-3", repo, "main", "aaaaaaa", tOld, "3", v1alpha1.RunPhaseFailed, nil, nil)
		assertNormalFallback(t, runOld, fail1, fail2, runNew)

		runOld, runNew = baseRuns()
		runOld.Spec.Repo.URL = ""
		assertNormalFallback(t, runOld, runNew)
	})

	t.Run("newer prior confirmation run does not overtake head on equal commit timestamp", func(t *testing.T) {
		runOld := makeRun("base-aaaaaaa", "aaaaaaa", tOld, 8, evalStatus("suspected", 8, 8, false))
		runNew := makeRun("base-bbbbbbb", "bbbbbbb", tOld, 8, evalStatus("suspected", 8, 5, false))
		runNew.CreationTimestamp = metav1.NewTime(tOld.Add(time.Second))
		confirmOld := makeBaseRun("base-aaaaaaa-2", repo, "main", "aaaaaaa", tOld, "2", v1alpha1.RunPhaseCompleted,
			[]v1alpha1.EvalStatus{evalStatus("suspected", 8, 7, false)}, &v1alpha1.SampleRange{Start: 9, End: 16})
		confirmOld.CreationTimestamp = metav1.NewTime(tOld.Add(5 * time.Minute))
		confirmOld.Annotations[AnnotationRegressionConfirmHead] = "bbbbbbb"

		created := runPass(t, nil, runOld, confirmOld, runNew)
		if len(created) != 1 || created[0].Spec.Repo.Commit != "bbbbbbb" {
			t.Fatalf("expected head commit bbbbbbb to remain newest despite newer C_old confirmation run, got %+v", created)
		}
	})
}
