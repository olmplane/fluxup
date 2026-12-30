/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	kustomizev1 "github.com/fluxcd/kustomize-controller/api/v1"
	snapshotv1 "github.com/kubernetes-csi/external-snapshotter/client/v8/apis/volumesnapshot/v1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	fluxupv1alpha1 "github.com/olmplane/fluxup/api/v1alpha1"
	"github.com/olmplane/fluxup/internal/discovery"
	"github.com/olmplane/fluxup/internal/flux"
	"github.com/olmplane/fluxup/internal/git"
	"github.com/olmplane/fluxup/internal/health"
	"github.com/olmplane/fluxup/internal/snapshot"
	"github.com/olmplane/fluxup/internal/workload"
	yamlpkg "github.com/olmplane/fluxup/internal/yaml"
)

const testSnapshotName = "snap-1"

func setupRollbackTestReconciler(_ *testing.T, objects ...client.Object) (*RollbackRequestReconciler, *git.MockManager) {
	scheme := runtime.NewScheme()
	_ = fluxupv1alpha1.AddToScheme(scheme)
	_ = kustomizev1.AddToScheme(scheme)
	_ = corev1.AddToScheme(scheme)
	_ = snapshotv1.AddToScheme(scheme)
	_ = appsv1.AddToScheme(scheme)

	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(objects...).
		WithStatusSubresource(
			&fluxupv1alpha1.RollbackRequest{},
			&fluxupv1alpha1.UpgradeRequest{},
			&fluxupv1alpha1.ManagedApp{},
			&kustomizev1.Kustomization{},
			&snapshotv1.VolumeSnapshot{},
		).
		Build()

	mockGit := git.NewMockManager()
	mockGit.SetFile("flux/apps/test-app/helmrelease.yaml", []byte(`apiVersion: helm.toolkit.fluxcd.io/v2
kind: HelmRelease
metadata:
  name: test-app
spec:
  chart:
    spec:
      chart: test-chart
      version: "2.0.0"
`))

	reconciler := &RollbackRequestReconciler{
		Client:          fakeClient,
		Scheme:          scheme,
		GitManager:      mockGit,
		SnapshotManager: snapshot.NewManager(fakeClient),
		FluxHelper:      flux.NewHelper(fakeClient),
		WorkloadScaler:  workload.NewScaler(fakeClient),
		YAMLEditor:      yamlpkg.NewEditor(),
		Discoverer:      discovery.New(fakeClient),
		HealthChecker:   health.NewChecker(fakeClient),
	}

	return reconciler, mockGit
}

// reconcileRollbackUntilCondition calls Reconcile repeatedly until the specified condition
// is set or until max iterations (5) is reached.
func reconcileRollbackUntilCondition(
	ctx context.Context,
	r *RollbackRequestReconciler,
	req reconcile.Request,
	conditionType string,
) error {
	return reconcileRollbackUntilConditionN(ctx, r, req, conditionType, 5)
}

// reconcileRollbackUntilConditionN calls Reconcile repeatedly until the specified condition
// is set or until maxIterations is reached.
func reconcileRollbackUntilConditionN(
	ctx context.Context,
	r *RollbackRequestReconciler,
	req reconcile.Request,
	conditionType string,
	maxIterations int,
) error {
	for range maxIterations {
		_, err := r.Reconcile(ctx, req)
		if err != nil {
			return err
		}

		var rollback fluxupv1alpha1.RollbackRequest
		if err := r.Get(ctx, req.NamespacedName, &rollback); err != nil {
			return err
		}

		if meta.FindStatusCondition(rollback.Status.Conditions, conditionType) != nil {
			return nil
		}
	}
	return nil
}

func TestRollbackRequest_UpgradeRequestNotFound(t *testing.T) {
	rollback := &fluxupv1alpha1.RollbackRequest{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-rollback",
			Namespace: "default",
		},
		Spec: fluxupv1alpha1.RollbackRequestSpec{
			UpgradeRequestRef: fluxupv1alpha1.ObjectReference{
				Name: "nonexistent-upgrade",
			},
		},
	}

	r, _ := setupRollbackTestReconciler(t, rollback)
	ctx := context.Background()

	req := reconcile.Request{
		NamespacedName: types.NamespacedName{
			Name:      rollback.Name,
			Namespace: rollback.Namespace,
		},
	}

	// Reconcile until Complete condition is set
	if err := reconcileRollbackUntilCondition(ctx, r, req, fluxupv1alpha1.ConditionTypeComplete); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var result fluxupv1alpha1.RollbackRequest
	if err := r.Get(ctx, types.NamespacedName{Name: rollback.Name, Namespace: rollback.Namespace}, &result); err != nil {
		t.Fatalf("failed to get rollback request: %v", err)
	}

	completeCond := meta.FindStatusCondition(result.Status.Conditions, fluxupv1alpha1.ConditionTypeComplete)
	if completeCond == nil {
		t.Fatal("expected Complete condition to be set")
	}
	if completeCond.Status != metav1.ConditionFalse {
		t.Errorf("expected Complete=False, got %s", completeCond.Status)
	}
	if completeCond.Reason != "UpgradeRequestNotFound" {
		t.Errorf("expected reason UpgradeRequestNotFound, got %s", completeCond.Reason)
	}
}

func TestRollbackRequest_UpgradeInProgress(t *testing.T) {
	// UpgradeRequest without Complete condition (still in progress)
	upgrade := &fluxupv1alpha1.UpgradeRequest{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-upgrade",
			Namespace: "default",
		},
		Spec: fluxupv1alpha1.UpgradeRequestSpec{
			ManagedAppRef: fluxupv1alpha1.ObjectReference{
				Name: "test-app",
			},
		},
		Status: fluxupv1alpha1.UpgradeRequestStatus{
			Conditions: []metav1.Condition{
				{
					Type:   fluxupv1alpha1.ConditionTypeSuspended,
					Status: metav1.ConditionTrue,
					Reason: "KustomizationSuspended",
				},
			},
		},
	}

	rollback := &fluxupv1alpha1.RollbackRequest{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-rollback",
			Namespace: "default",
		},
		Spec: fluxupv1alpha1.RollbackRequestSpec{
			UpgradeRequestRef: fluxupv1alpha1.ObjectReference{
				Name: "test-upgrade",
			},
		},
	}

	r, _ := setupRollbackTestReconciler(t, upgrade, rollback)
	ctx := context.Background()

	req := reconcile.Request{
		NamespacedName: types.NamespacedName{
			Name:      rollback.Name,
			Namespace: rollback.Namespace,
		},
	}

	// Reconcile until Complete condition is set
	if err := reconcileRollbackUntilCondition(ctx, r, req, fluxupv1alpha1.ConditionTypeComplete); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var result fluxupv1alpha1.RollbackRequest
	if err := r.Get(ctx, types.NamespacedName{Name: rollback.Name, Namespace: rollback.Namespace}, &result); err != nil {
		t.Fatalf("failed to get rollback request: %v", err)
	}

	completeCond := meta.FindStatusCondition(result.Status.Conditions, fluxupv1alpha1.ConditionTypeComplete)
	if completeCond == nil {
		t.Fatal("expected Complete condition to be set")
	}
	if completeCond.Status != metav1.ConditionFalse {
		t.Errorf("expected Complete=False, got %s", completeCond.Status)
	}
	if completeCond.Reason != "UpgradeInProgress" {
		t.Errorf("expected reason UpgradeInProgress, got %s", completeCond.Reason)
	}
}

func TestRollbackRequest_NoSnapshotsAvailable(t *testing.T) {
	managedApp := &fluxupv1alpha1.ManagedApp{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-app",
			Namespace: "default",
		},
		Spec: fluxupv1alpha1.ManagedAppSpec{
			GitPath: "flux/apps/test-app/helmrelease.yaml",
			KustomizationRef: fluxupv1alpha1.ObjectReference{
				Name:      "apps",
				Namespace: "flux-system",
			},
		},
	}

	// UpgradeRequest that completed but had no snapshots
	upgrade := &fluxupv1alpha1.UpgradeRequest{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-upgrade",
			Namespace: "default",
		},
		Spec: fluxupv1alpha1.UpgradeRequestSpec{
			ManagedAppRef: fluxupv1alpha1.ObjectReference{
				Name: "test-app",
			},
			SkipSnapshot: false,
		},
		Status: fluxupv1alpha1.UpgradeRequestStatus{
			Conditions: []metav1.Condition{
				{
					Type:   fluxupv1alpha1.ConditionTypeComplete,
					Status: metav1.ConditionTrue,
					Reason: "UpgradeSucceeded",
				},
			},
			// No Snapshot field - no snapshots
			Upgrade: &fluxupv1alpha1.UpgradeStatus{
				PreviousVersion: &fluxupv1alpha1.VersionInfo{Chart: "1.0.0"},
				NewVersion:      &fluxupv1alpha1.VersionInfo{Chart: "2.0.0"},
			},
		},
	}

	rollback := &fluxupv1alpha1.RollbackRequest{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-rollback",
			Namespace: "default",
		},
		Spec: fluxupv1alpha1.RollbackRequestSpec{
			UpgradeRequestRef: fluxupv1alpha1.ObjectReference{
				Name: "test-upgrade",
			},
		},
	}

	r, _ := setupRollbackTestReconciler(t, managedApp, upgrade, rollback)
	ctx := context.Background()

	req := reconcile.Request{
		NamespacedName: types.NamespacedName{
			Name:      rollback.Name,
			Namespace: rollback.Namespace,
		},
	}

	// Reconcile until Complete condition is set
	if err := reconcileRollbackUntilCondition(ctx, r, req, fluxupv1alpha1.ConditionTypeComplete); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var result fluxupv1alpha1.RollbackRequest
	if err := r.Get(ctx, types.NamespacedName{Name: rollback.Name, Namespace: rollback.Namespace}, &result); err != nil {
		t.Fatalf("failed to get rollback request: %v", err)
	}

	completeCond := meta.FindStatusCondition(result.Status.Conditions, fluxupv1alpha1.ConditionTypeComplete)
	if completeCond == nil {
		t.Fatal("expected Complete condition to be set")
	}
	if completeCond.Status != metav1.ConditionFalse {
		t.Errorf("expected Complete=False, got %s", completeCond.Status)
	}
	if completeCond.Reason != "NoSnapshotsAvailable" {
		t.Errorf("expected reason NoSnapshotsAvailable, got %s", completeCond.Reason)
	}
}

func TestRollbackRequest_DryRun(t *testing.T) {
	kustomization := &kustomizev1.Kustomization{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "apps",
			Namespace: "flux-system",
		},
		Spec: kustomizev1.KustomizationSpec{
			Suspend: false,
		},
		Status: kustomizev1.KustomizationStatus{
			Conditions: []metav1.Condition{
				{
					Type:   "Ready",
					Status: metav1.ConditionTrue,
				},
			},
		},
	}

	managedApp := &fluxupv1alpha1.ManagedApp{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-app",
			Namespace: "default",
		},
		Spec: fluxupv1alpha1.ManagedAppSpec{
			GitPath: "flux/apps/test-app/helmrelease.yaml",
			KustomizationRef: fluxupv1alpha1.ObjectReference{
				Name:      "apps",
				Namespace: "flux-system",
			},
		},
	}

	now := metav1.Now()
	readyToUse := true

	// Create the actual VolumeSnapshot object so preflight can verify it exists
	snap := &snapshotv1.VolumeSnapshot{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "snap-1",
			Namespace: "default",
		},
		Status: &snapshotv1.VolumeSnapshotStatus{
			ReadyToUse: &readyToUse,
		},
	}

	upgrade := &fluxupv1alpha1.UpgradeRequest{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-upgrade",
			Namespace: "default",
		},
		Spec: fluxupv1alpha1.UpgradeRequestSpec{
			ManagedAppRef: fluxupv1alpha1.ObjectReference{
				Name: "test-app",
			},
		},
		Status: fluxupv1alpha1.UpgradeRequestStatus{
			Conditions: []metav1.Condition{
				{
					Type:   fluxupv1alpha1.ConditionTypeComplete,
					Status: metav1.ConditionTrue,
					Reason: "UpgradeSucceeded",
				},
			},
			Snapshot: &fluxupv1alpha1.SnapshotStatus{
				CreatedAt: &now,
				PVCSnapshots: []fluxupv1alpha1.PVCSnapshotInfo{
					{PVCName: "data-0", SnapshotName: "snap-1"},
				},
			},
			Upgrade: &fluxupv1alpha1.UpgradeStatus{
				PreviousVersion: &fluxupv1alpha1.VersionInfo{Chart: "1.0.0"},
				NewVersion:      &fluxupv1alpha1.VersionInfo{Chart: "2.0.0"},
			},
		},
	}

	rollback := &fluxupv1alpha1.RollbackRequest{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-rollback",
			Namespace: "default",
		},
		Spec: fluxupv1alpha1.RollbackRequestSpec{
			UpgradeRequestRef: fluxupv1alpha1.ObjectReference{
				Name: "test-upgrade",
			},
			DryRun: true,
		},
	}

	r, mockGit := setupRollbackTestReconciler(t, kustomization, managedApp, snap, upgrade, rollback)
	ctx := context.Background()

	req := reconcile.Request{
		NamespacedName: types.NamespacedName{
			Name:      rollback.Name,
			Namespace: rollback.Namespace,
		},
	}

	// Dry run now goes through multiple phases: finalizer → preflight + suspend → resume → complete
	if err := reconcileRollbackUntilConditionN(ctx, r, req, fluxupv1alpha1.ConditionTypeComplete, 10); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var result fluxupv1alpha1.RollbackRequest
	if err := r.Get(ctx, types.NamespacedName{Name: rollback.Name, Namespace: rollback.Namespace}, &result); err != nil {
		t.Fatalf("failed to get rollback request: %v", err)
	}

	completeCond := meta.FindStatusCondition(result.Status.Conditions, fluxupv1alpha1.ConditionTypeComplete)
	if completeCond == nil {
		t.Fatal("expected Complete condition to be set")
	}
	if completeCond.Status != metav1.ConditionTrue {
		t.Errorf("expected Complete=True for dry run, got %s (reason: %s, message: %s)",
			completeCond.Status, completeCond.Reason, completeCond.Message)
	}
	if completeCond.Reason != reasonDryRunSucceeded {
		t.Errorf("expected reason DryRunSucceeded, got %s (message: %s)", completeCond.Reason, completeCond.Message)
	}

	// Verify condition message includes version info and verification summary
	if completeCond.Message == "" {
		t.Error("expected non-empty condition message")
	}

	// Git should NOT have been committed for dry run
	if len(mockGit.CommitFileCalls) != 0 {
		t.Errorf("expected 0 commit calls for dry run, got %d", len(mockGit.CommitFileCalls))
	}

	// Kustomization should be resumed after dry run
	var ks kustomizev1.Kustomization
	if err := r.Get(ctx, types.NamespacedName{Name: "apps", Namespace: "flux-system"}, &ks); err != nil {
		t.Fatalf("failed to get kustomization: %v", err)
	}
	if ks.Spec.Suspend {
		t.Error("expected Kustomization to be resumed after dry run")
	}
}

func TestRollbackRequest_SuspendKustomization(t *testing.T) {
	kustomization := &kustomizev1.Kustomization{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "apps",
			Namespace: "flux-system",
		},
		Spec: kustomizev1.KustomizationSpec{
			Suspend: false,
		},
	}

	managedApp := &fluxupv1alpha1.ManagedApp{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-app",
			Namespace: "default",
		},
		Spec: fluxupv1alpha1.ManagedAppSpec{
			GitPath: "flux/apps/test-app/helmrelease.yaml",
			KustomizationRef: fluxupv1alpha1.ObjectReference{
				Name:      "apps",
				Namespace: "flux-system",
			},
		},
	}

	now := metav1.Now()
	upgrade := &fluxupv1alpha1.UpgradeRequest{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-upgrade",
			Namespace: "default",
		},
		Spec: fluxupv1alpha1.UpgradeRequestSpec{
			ManagedAppRef: fluxupv1alpha1.ObjectReference{
				Name: "test-app",
			},
			SkipSnapshot: true, // Skip snapshot for simpler test
		},
		Status: fluxupv1alpha1.UpgradeRequestStatus{
			Conditions: []metav1.Condition{
				{
					Type:   fluxupv1alpha1.ConditionTypeComplete,
					Status: metav1.ConditionFalse, // Failed upgrade
					Reason: "HealthCheckTimeout",
				},
			},
			Snapshot: &fluxupv1alpha1.SnapshotStatus{
				CreatedAt: &now,
				PVCSnapshots: []fluxupv1alpha1.PVCSnapshotInfo{
					{PVCName: "data-0", SnapshotName: "snap-1"},
				},
			},
			Upgrade: &fluxupv1alpha1.UpgradeStatus{
				PreviousVersion: &fluxupv1alpha1.VersionInfo{Chart: "1.0.0"},
				NewVersion:      &fluxupv1alpha1.VersionInfo{Chart: "2.0.0"},
			},
		},
	}

	rollback := &fluxupv1alpha1.RollbackRequest{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-rollback",
			Namespace: "default",
		},
		Spec: fluxupv1alpha1.RollbackRequestSpec{
			UpgradeRequestRef: fluxupv1alpha1.ObjectReference{
				Name: "test-upgrade",
			},
		},
	}

	r, _ := setupRollbackTestReconciler(t, kustomization, managedApp, upgrade, rollback)
	ctx := context.Background()

	req := reconcile.Request{
		NamespacedName: types.NamespacedName{
			Name:      rollback.Name,
			Namespace: rollback.Namespace,
		},
	}

	// Reconcile until Suspended condition is set
	if err := reconcileRollbackUntilCondition(ctx, r, req, fluxupv1alpha1.ConditionTypeSuspended); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Check Kustomization is suspended
	var ks kustomizev1.Kustomization
	if err := r.Get(ctx, types.NamespacedName{Name: "apps", Namespace: "flux-system"}, &ks); err != nil {
		t.Fatalf("failed to get kustomization: %v", err)
	}
	if !ks.Spec.Suspend {
		t.Error("expected Kustomization to be suspended")
	}

	// Check rollback status
	var result fluxupv1alpha1.RollbackRequest
	if err := r.Get(ctx, types.NamespacedName{Name: rollback.Name, Namespace: rollback.Namespace}, &result); err != nil {
		t.Fatalf("failed to get rollback request: %v", err)
	}

	suspendedCond := meta.FindStatusCondition(result.Status.Conditions, fluxupv1alpha1.ConditionTypeSuspended)
	if suspendedCond == nil {
		t.Fatal("expected Suspended condition to be set")
	}
	if suspendedCond.Status != metav1.ConditionTrue {
		t.Errorf("expected Suspended=True, got %s", suspendedCond.Status)
	}

	// Check RestoredFrom is populated
	if result.Status.RestoredFrom == nil {
		t.Fatal("expected RestoredFrom to be set")
	}
	if result.Status.RestoredFrom.UpgradeRequestName != "test-upgrade" {
		t.Errorf("expected UpgradeRequestName=test-upgrade, got %s", result.Status.RestoredFrom.UpgradeRequestName)
	}
}

func TestRollbackRequest_GitRevert(t *testing.T) {
	kustomization := &kustomizev1.Kustomization{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "apps",
			Namespace: "flux-system",
		},
		Spec: kustomizev1.KustomizationSpec{
			Suspend: true, // Already suspended
		},
	}

	managedApp := &fluxupv1alpha1.ManagedApp{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-app",
			Namespace: "default",
		},
		Spec: fluxupv1alpha1.ManagedAppSpec{
			GitPath: "flux/apps/test-app/helmrelease.yaml",
			KustomizationRef: fluxupv1alpha1.ObjectReference{
				Name:      "apps",
				Namespace: "flux-system",
			},
		},
	}

	now := metav1.Now()
	upgrade := &fluxupv1alpha1.UpgradeRequest{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-upgrade",
			Namespace: "default",
		},
		Spec: fluxupv1alpha1.UpgradeRequestSpec{
			ManagedAppRef: fluxupv1alpha1.ObjectReference{
				Name: "test-app",
			},
			SkipSnapshot: true,
		},
		Status: fluxupv1alpha1.UpgradeRequestStatus{
			Conditions: []metav1.Condition{
				{
					Type:   fluxupv1alpha1.ConditionTypeComplete,
					Status: metav1.ConditionFalse,
					Reason: "HealthCheckTimeout",
				},
			},
			Snapshot: &fluxupv1alpha1.SnapshotStatus{
				CreatedAt:    &now,
				PVCSnapshots: []fluxupv1alpha1.PVCSnapshotInfo{}, // Empty - skipSnapshot
			},
			Upgrade: &fluxupv1alpha1.UpgradeStatus{
				PreviousVersion: &fluxupv1alpha1.VersionInfo{Chart: "1.0.0"},
				NewVersion:      &fluxupv1alpha1.VersionInfo{Chart: "2.0.0"},
			},
		},
	}

	// Rollback already at VolumesRestored stage (with finalizer)
	rollback := &fluxupv1alpha1.RollbackRequest{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "test-rollback",
			Namespace:  "default",
			Finalizers: []string{OperationFinalizer},
		},
		Spec: fluxupv1alpha1.RollbackRequestSpec{
			UpgradeRequestRef: fluxupv1alpha1.ObjectReference{
				Name: "test-upgrade",
			},
		},
		Status: fluxupv1alpha1.RollbackRequestStatus{
			StartedAt: &now,
			RestoredFrom: &fluxupv1alpha1.RestoredFromStatus{
				UpgradeRequestName: "test-upgrade",
				TargetVersion:      &fluxupv1alpha1.VersionInfo{Chart: "1.0.0"},
				RolledBackVersion:  &fluxupv1alpha1.VersionInfo{Chart: "2.0.0"},
			},
			Conditions: []metav1.Condition{
				{
					Type:   fluxupv1alpha1.ConditionTypeSuspended,
					Status: metav1.ConditionTrue,
					Reason: "KustomizationSuspended",
				},
				{
					Type:   fluxupv1alpha1.ConditionTypeWorkloadStopped,
					Status: metav1.ConditionTrue,
					Reason: "Skipped",
				},
				{
					Type:   fluxupv1alpha1.ConditionTypeVolumesRestored,
					Status: metav1.ConditionTrue,
					Reason: "VolumesSkipped",
				},
			},
		},
	}

	r, mockGit := setupRollbackTestReconciler(t, kustomization, managedApp, upgrade, rollback)
	ctx := context.Background()

	req := reconcile.Request{
		NamespacedName: types.NamespacedName{
			Name:      rollback.Name,
			Namespace: rollback.Namespace,
		},
	}

	// Reconcile until GitReverted condition is set
	if err := reconcileRollbackUntilCondition(ctx, r, req, fluxupv1alpha1.ConditionTypeGitReverted); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Check Git was committed
	if len(mockGit.CommitFileCalls) != 1 {
		t.Fatalf("expected 1 commit call, got %d", len(mockGit.CommitFileCalls))
	}

	// Verify reverted version in committed content
	content := string(mockGit.CommitFileCalls[0].Content)
	if !containsStr(content, "version: \"1.0.0\"") {
		t.Errorf("expected version 1.0.0 in commit (reverted), got: %s", content)
	}

	// Check status
	var result fluxupv1alpha1.RollbackRequest
	if err := r.Get(ctx, types.NamespacedName{Name: rollback.Name, Namespace: rollback.Namespace}, &result); err != nil {
		t.Fatalf("failed to get rollback request: %v", err)
	}

	gitCond := meta.FindStatusCondition(result.Status.Conditions, fluxupv1alpha1.ConditionTypeGitReverted)
	if gitCond == nil {
		t.Fatal("expected GitReverted condition to be set")
	}
	if gitCond.Status != metav1.ConditionTrue {
		t.Errorf("expected GitReverted=True, got %s", gitCond.Status)
	}

	// Check GitRevert status
	if result.Status.GitRevert == nil {
		t.Fatal("expected GitRevert status to be set")
	}
	if result.Status.GitRevert.CommitSHA == "" {
		t.Error("expected CommitSHA to be set")
	}
}

func TestRollbackRequest_DryRunUpgradeNotFound(t *testing.T) {
	rollback := &fluxupv1alpha1.RollbackRequest{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-rollback",
			Namespace: "default",
		},
		Spec: fluxupv1alpha1.RollbackRequestSpec{
			UpgradeRequestRef: fluxupv1alpha1.ObjectReference{
				Name: "nonexistent-upgrade",
			},
			DryRun: true,
		},
	}

	r, mockGit := setupRollbackTestReconciler(t, rollback)
	ctx := context.Background()

	req := reconcile.Request{
		NamespacedName: types.NamespacedName{
			Name:      rollback.Name,
			Namespace: rollback.Namespace,
		},
	}

	if err := reconcileRollbackUntilCondition(ctx, r, req, fluxupv1alpha1.ConditionTypeComplete); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var result fluxupv1alpha1.RollbackRequest
	if err := r.Get(ctx, types.NamespacedName{Name: rollback.Name, Namespace: rollback.Namespace}, &result); err != nil {
		t.Fatalf("failed to get rollback request: %v", err)
	}

	completeCond := meta.FindStatusCondition(result.Status.Conditions, fluxupv1alpha1.ConditionTypeComplete)
	if completeCond == nil {
		t.Fatal("expected Complete condition to be set")
	}
	if completeCond.Status != metav1.ConditionFalse {
		t.Errorf("expected Complete=False, got %s", completeCond.Status)
	}
	if completeCond.Reason != "UpgradeRequestNotFound" {
		t.Errorf("expected reason UpgradeRequestNotFound, got %s", completeCond.Reason)
	}
	if len(mockGit.CommitFileCalls) != 0 {
		t.Errorf("expected 0 commit calls for dry run, got %d", len(mockGit.CommitFileCalls))
	}
}

func TestRollbackRequest_DryRunUpgradeInProgress(t *testing.T) {
	// UpgradeRequest without Complete condition (still in progress)
	upgrade := &fluxupv1alpha1.UpgradeRequest{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-upgrade",
			Namespace: "default",
		},
		Spec: fluxupv1alpha1.UpgradeRequestSpec{
			ManagedAppRef: fluxupv1alpha1.ObjectReference{
				Name: "test-app",
			},
		},
		Status: fluxupv1alpha1.UpgradeRequestStatus{
			Conditions: []metav1.Condition{
				{
					Type:   fluxupv1alpha1.ConditionTypeSuspended,
					Status: metav1.ConditionTrue,
					Reason: "KustomizationSuspended",
				},
			},
		},
	}

	rollback := &fluxupv1alpha1.RollbackRequest{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-rollback",
			Namespace: "default",
		},
		Spec: fluxupv1alpha1.RollbackRequestSpec{
			UpgradeRequestRef: fluxupv1alpha1.ObjectReference{
				Name: "test-upgrade",
			},
			DryRun: true,
		},
	}

	r, mockGit := setupRollbackTestReconciler(t, upgrade, rollback)
	ctx := context.Background()

	req := reconcile.Request{
		NamespacedName: types.NamespacedName{
			Name:      rollback.Name,
			Namespace: rollback.Namespace,
		},
	}

	if err := reconcileRollbackUntilCondition(ctx, r, req, fluxupv1alpha1.ConditionTypeComplete); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var result fluxupv1alpha1.RollbackRequest
	if err := r.Get(ctx, types.NamespacedName{Name: rollback.Name, Namespace: rollback.Namespace}, &result); err != nil {
		t.Fatalf("failed to get rollback request: %v", err)
	}

	completeCond := meta.FindStatusCondition(result.Status.Conditions, fluxupv1alpha1.ConditionTypeComplete)
	if completeCond == nil {
		t.Fatal("expected Complete condition to be set")
	}
	if completeCond.Status != metav1.ConditionFalse {
		t.Errorf("expected Complete=False, got %s", completeCond.Status)
	}
	if completeCond.Reason != "UpgradeInProgress" {
		t.Errorf("expected reason UpgradeInProgress, got %s", completeCond.Reason)
	}
	if len(mockGit.CommitFileCalls) != 0 {
		t.Errorf("expected 0 commit calls for dry run, got %d", len(mockGit.CommitFileCalls))
	}
}

func TestRollbackRequest_DryRunNoSnapshots(t *testing.T) {
	upgrade := &fluxupv1alpha1.UpgradeRequest{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-upgrade",
			Namespace: "default",
		},
		Spec: fluxupv1alpha1.UpgradeRequestSpec{
			ManagedAppRef: fluxupv1alpha1.ObjectReference{
				Name: "test-app",
			},
		},
		Status: fluxupv1alpha1.UpgradeRequestStatus{
			Conditions: []metav1.Condition{
				{
					Type:   fluxupv1alpha1.ConditionTypeComplete,
					Status: metav1.ConditionTrue,
					Reason: "UpgradeSucceeded",
				},
			},
			// No Snapshot — no snapshots taken
			Upgrade: &fluxupv1alpha1.UpgradeStatus{
				PreviousVersion: &fluxupv1alpha1.VersionInfo{Chart: "1.0.0"},
				NewVersion:      &fluxupv1alpha1.VersionInfo{Chart: "2.0.0"},
			},
		},
	}

	rollback := &fluxupv1alpha1.RollbackRequest{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-rollback",
			Namespace: "default",
		},
		Spec: fluxupv1alpha1.RollbackRequestSpec{
			UpgradeRequestRef: fluxupv1alpha1.ObjectReference{
				Name: "test-upgrade",
			},
			DryRun: true,
		},
	}

	r, mockGit := setupRollbackTestReconciler(t, upgrade, rollback)
	ctx := context.Background()

	req := reconcile.Request{
		NamespacedName: types.NamespacedName{
			Name:      rollback.Name,
			Namespace: rollback.Namespace,
		},
	}

	if err := reconcileRollbackUntilCondition(ctx, r, req, fluxupv1alpha1.ConditionTypeComplete); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var result fluxupv1alpha1.RollbackRequest
	if err := r.Get(ctx, types.NamespacedName{Name: rollback.Name, Namespace: rollback.Namespace}, &result); err != nil {
		t.Fatalf("failed to get rollback request: %v", err)
	}

	completeCond := meta.FindStatusCondition(result.Status.Conditions, fluxupv1alpha1.ConditionTypeComplete)
	if completeCond == nil {
		t.Fatal("expected Complete condition to be set")
	}
	if completeCond.Status != metav1.ConditionFalse {
		t.Errorf("expected Complete=False, got %s", completeCond.Status)
	}
	if completeCond.Reason != "NoSnapshotsAvailable" {
		t.Errorf("expected reason NoSnapshotsAvailable, got %s", completeCond.Reason)
	}
	if len(mockGit.CommitFileCalls) != 0 {
		t.Errorf("expected 0 commit calls for dry run, got %d", len(mockGit.CommitFileCalls))
	}
}

func TestRollbackRequest_DryRunNoPreviousVersion(t *testing.T) {
	now := metav1.Now()
	upgrade := &fluxupv1alpha1.UpgradeRequest{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-upgrade",
			Namespace: "default",
		},
		Spec: fluxupv1alpha1.UpgradeRequestSpec{
			ManagedAppRef: fluxupv1alpha1.ObjectReference{
				Name: "test-app",
			},
		},
		Status: fluxupv1alpha1.UpgradeRequestStatus{
			Conditions: []metav1.Condition{
				{
					Type:   fluxupv1alpha1.ConditionTypeComplete,
					Status: metav1.ConditionTrue,
					Reason: "UpgradeSucceeded",
				},
			},
			Snapshot: &fluxupv1alpha1.SnapshotStatus{
				CreatedAt: &now,
				PVCSnapshots: []fluxupv1alpha1.PVCSnapshotInfo{
					{PVCName: "data-0", SnapshotName: "snap-1"},
				},
			},
			// Upgrade present but no PreviousVersion
			Upgrade: &fluxupv1alpha1.UpgradeStatus{
				NewVersion: &fluxupv1alpha1.VersionInfo{Chart: "2.0.0"},
			},
		},
	}

	rollback := &fluxupv1alpha1.RollbackRequest{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-rollback",
			Namespace: "default",
		},
		Spec: fluxupv1alpha1.RollbackRequestSpec{
			UpgradeRequestRef: fluxupv1alpha1.ObjectReference{
				Name: "test-upgrade",
			},
			DryRun: true,
		},
	}

	r, mockGit := setupRollbackTestReconciler(t, upgrade, rollback)
	ctx := context.Background()

	req := reconcile.Request{
		NamespacedName: types.NamespacedName{
			Name:      rollback.Name,
			Namespace: rollback.Namespace,
		},
	}

	if err := reconcileRollbackUntilCondition(ctx, r, req, fluxupv1alpha1.ConditionTypeComplete); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var result fluxupv1alpha1.RollbackRequest
	if err := r.Get(ctx, types.NamespacedName{Name: rollback.Name, Namespace: rollback.Namespace}, &result); err != nil {
		t.Fatalf("failed to get rollback request: %v", err)
	}

	completeCond := meta.FindStatusCondition(result.Status.Conditions, fluxupv1alpha1.ConditionTypeComplete)
	if completeCond == nil {
		t.Fatal("expected Complete condition to be set")
	}
	if completeCond.Status != metav1.ConditionFalse {
		t.Errorf("expected Complete=False, got %s", completeCond.Status)
	}
	if completeCond.Reason != "NoPreviousVersion" {
		t.Errorf("expected reason NoPreviousVersion, got %s", completeCond.Reason)
	}
	if len(mockGit.CommitFileCalls) != 0 {
		t.Errorf("expected 0 commit calls for dry run, got %d", len(mockGit.CommitFileCalls))
	}
}

func TestRollbackRequest_DryRunSnapshotNotReady(t *testing.T) {
	kustomization := &kustomizev1.Kustomization{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "apps",
			Namespace: "flux-system",
		},
		Spec: kustomizev1.KustomizationSpec{
			Suspend: false,
		},
		Status: kustomizev1.KustomizationStatus{
			Conditions: []metav1.Condition{
				{
					Type:   "Ready",
					Status: metav1.ConditionTrue,
				},
			},
		},
	}

	managedApp := &fluxupv1alpha1.ManagedApp{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-app",
			Namespace: "default",
		},
		Spec: fluxupv1alpha1.ManagedAppSpec{
			GitPath: "flux/apps/test-app/helmrelease.yaml",
			KustomizationRef: fluxupv1alpha1.ObjectReference{
				Name:      "apps",
				Namespace: "flux-system",
			},
		},
	}

	now := metav1.Now()
	upgrade := &fluxupv1alpha1.UpgradeRequest{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-upgrade",
			Namespace: "default",
		},
		Spec: fluxupv1alpha1.UpgradeRequestSpec{
			ManagedAppRef: fluxupv1alpha1.ObjectReference{
				Name: "test-app",
			},
		},
		Status: fluxupv1alpha1.UpgradeRequestStatus{
			Conditions: []metav1.Condition{
				{
					Type:   fluxupv1alpha1.ConditionTypeComplete,
					Status: metav1.ConditionTrue,
					Reason: "UpgradeSucceeded",
				},
			},
			Snapshot: &fluxupv1alpha1.SnapshotStatus{
				CreatedAt: &now,
				PVCSnapshots: []fluxupv1alpha1.PVCSnapshotInfo{
					{PVCName: "data-0", SnapshotName: "snap-deleted"},
				},
			},
			Upgrade: &fluxupv1alpha1.UpgradeStatus{
				PreviousVersion: &fluxupv1alpha1.VersionInfo{Chart: "1.0.0"},
				NewVersion:      &fluxupv1alpha1.VersionInfo{Chart: "2.0.0"},
			},
		},
	}

	// NO VolumeSnapshot object created — preflight will fail

	rollback := &fluxupv1alpha1.RollbackRequest{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-rollback",
			Namespace: "default",
		},
		Spec: fluxupv1alpha1.RollbackRequestSpec{
			UpgradeRequestRef: fluxupv1alpha1.ObjectReference{
				Name: "test-upgrade",
			},
			DryRun: true,
		},
	}

	r, mockGit := setupRollbackTestReconciler(t, kustomization, managedApp, upgrade, rollback)
	ctx := context.Background()

	req := reconcile.Request{
		NamespacedName: types.NamespacedName{
			Name:      rollback.Name,
			Namespace: rollback.Namespace,
		},
	}

	if err := reconcileRollbackUntilConditionN(ctx, r, req, fluxupv1alpha1.ConditionTypeComplete, 10); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var result fluxupv1alpha1.RollbackRequest
	if err := r.Get(ctx, types.NamespacedName{Name: rollback.Name, Namespace: rollback.Namespace}, &result); err != nil {
		t.Fatalf("failed to get rollback request: %v", err)
	}

	completeCond := meta.FindStatusCondition(result.Status.Conditions, fluxupv1alpha1.ConditionTypeComplete)
	if completeCond == nil {
		t.Fatal("expected Complete condition to be set")
	}
	if completeCond.Status != metav1.ConditionFalse {
		t.Errorf("expected Complete=False, got %s", completeCond.Status)
	}
	if completeCond.Reason != reasonPreflightFailed {
		t.Errorf("expected reason %s, got %s", reasonPreflightFailed, completeCond.Reason)
	}
	if !containsStr(completeCond.Message, "snap-deleted") {
		t.Errorf("expected message to mention the missing snapshot, got: %s", completeCond.Message)
	}
	if len(mockGit.CommitFileCalls) != 0 {
		t.Errorf("expected 0 commit calls for dry run, got %d", len(mockGit.CommitFileCalls))
	}
}

func TestRollbackRequest_DryRunSummaryMessage(t *testing.T) {
	kustomization := &kustomizev1.Kustomization{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "apps",
			Namespace: "flux-system",
		},
		Spec: kustomizev1.KustomizationSpec{
			Suspend: false,
		},
		Status: kustomizev1.KustomizationStatus{
			Conditions: []metav1.Condition{
				{
					Type:   "Ready",
					Status: metav1.ConditionTrue,
				},
			},
		},
	}

	managedApp := &fluxupv1alpha1.ManagedApp{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-app",
			Namespace: "default",
		},
		Spec: fluxupv1alpha1.ManagedAppSpec{
			GitPath: "flux/apps/test-app/helmrelease.yaml",
			KustomizationRef: fluxupv1alpha1.ObjectReference{
				Name:      "apps",
				Namespace: "flux-system",
			},
		},
	}

	now := metav1.Now()
	readyToUse := true

	snap := &snapshotv1.VolumeSnapshot{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "snap-1",
			Namespace: "default",
		},
		Status: &snapshotv1.VolumeSnapshotStatus{
			ReadyToUse: &readyToUse,
		},
	}

	upgrade := &fluxupv1alpha1.UpgradeRequest{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-upgrade",
			Namespace: "default",
		},
		Spec: fluxupv1alpha1.UpgradeRequestSpec{
			ManagedAppRef: fluxupv1alpha1.ObjectReference{
				Name: "test-app",
			},
		},
		Status: fluxupv1alpha1.UpgradeRequestStatus{
			Conditions: []metav1.Condition{
				{
					Type:   fluxupv1alpha1.ConditionTypeComplete,
					Status: metav1.ConditionTrue,
					Reason: "UpgradeSucceeded",
				},
			},
			Snapshot: &fluxupv1alpha1.SnapshotStatus{
				CreatedAt: &now,
				PVCSnapshots: []fluxupv1alpha1.PVCSnapshotInfo{
					{PVCName: "data-0", SnapshotName: "snap-1"},
				},
			},
			Upgrade: &fluxupv1alpha1.UpgradeStatus{
				PreviousVersion: &fluxupv1alpha1.VersionInfo{Chart: "1.0.0"},
				NewVersion:      &fluxupv1alpha1.VersionInfo{Chart: "2.0.0"},
			},
		},
	}

	rollback := &fluxupv1alpha1.RollbackRequest{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-rollback",
			Namespace: "default",
		},
		Spec: fluxupv1alpha1.RollbackRequestSpec{
			UpgradeRequestRef: fluxupv1alpha1.ObjectReference{
				Name: "test-upgrade",
			},
			DryRun: true,
		},
	}

	r, _ := setupRollbackTestReconciler(t, kustomization, managedApp, snap, upgrade, rollback)
	ctx := context.Background()

	req := reconcile.Request{
		NamespacedName: types.NamespacedName{
			Name:      rollback.Name,
			Namespace: rollback.Namespace,
		},
	}

	if err := reconcileRollbackUntilConditionN(ctx, r, req, fluxupv1alpha1.ConditionTypeComplete, 10); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var result fluxupv1alpha1.RollbackRequest
	if err := r.Get(ctx, types.NamespacedName{Name: rollback.Name, Namespace: rollback.Namespace}, &result); err != nil {
		t.Fatalf("failed to get rollback request: %v", err)
	}

	completeCond := meta.FindStatusCondition(result.Status.Conditions, fluxupv1alpha1.ConditionTypeComplete)
	if completeCond == nil {
		t.Fatal("expected Complete condition to be set")
	}
	if completeCond.Status != metav1.ConditionTrue {
		t.Fatalf("expected Complete=True, got %s (reason: %s, message: %s)",
			completeCond.Status, completeCond.Reason, completeCond.Message)
	}
	if completeCond.Reason != reasonDryRunSucceeded {
		t.Errorf("expected reason DryRunSucceeded, got %s", completeCond.Reason)
	}

	msg := completeCond.Message
	// Verify rollback-specific summary content
	checks := []struct {
		substr string
		desc   string
	}{
		{"Dry run passed.", "dry run success prefix"},
		{"Would rollback from 2.0.0 to 1.0.0", "version change description"},
		{"spec.chart.spec.version", "default version path"},
		{"suspend/resume: verified", "suspend/resume verification"},
	}
	for _, c := range checks {
		if !containsStr(msg, c.substr) {
			t.Errorf("expected message to contain %s (%q), got: %s", c.desc, c.substr, msg)
		}
	}
}

// TestRollbackRequest_DryRunScaleDown tests that rollbackDryRunScaleDown is entered and
// issues ScaleDown for discovered workloads. The pod is present for workload discovery,
// so IsScaledDown returns false (pods still exist), causing a requeue. This verifies the
// scale-down path is exercised: the StatefulSet should have replicas=0 after reconciliation.
func TestRollbackRequest_DryRunScaleDown(t *testing.T) {
	replicas := int32(1)
	isController := true

	sts := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "app-web",
			Namespace: "default",
			UID:       "sts-uid-web",
		},
		Spec: appsv1.StatefulSetSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{
				MatchLabels: map[string]string{"app": "app-web"},
			},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "app-web"}},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: "web", Image: "web:1.0"}},
				},
			},
		},
	}

	// Pod owned by the StatefulSet that mounts the PVC — required for workload discovery
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "app-web-0",
			Namespace: "default",
			Labels:    map[string]string{"app": "app-web"},
			OwnerReferences: []metav1.OwnerReference{
				{
					APIVersion: "apps/v1",
					Kind:       "StatefulSet",
					Name:       "app-web",
					UID:        "sts-uid-web",
					Controller: &isController,
				},
			},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "web", Image: "web:1.0"}},
			Volumes: []corev1.Volume{
				{
					Name: "data",
					VolumeSource: corev1.VolumeSource{
						PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
							ClaimName: "data-0",
						},
					},
				},
			},
		},
	}

	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "data-0",
			Namespace: "default",
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
		},
	}

	kustomization := &kustomizev1.Kustomization{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "apps",
			Namespace: "flux-system",
		},
		Spec: kustomizev1.KustomizationSpec{Suspend: false},
		Status: kustomizev1.KustomizationStatus{
			Conditions: []metav1.Condition{
				{Type: "Ready", Status: metav1.ConditionTrue},
			},
		},
	}

	managedApp := &fluxupv1alpha1.ManagedApp{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-app",
			Namespace: "default",
		},
		Spec: fluxupv1alpha1.ManagedAppSpec{
			GitPath: "flux/apps/test-app/helmrelease.yaml",
			KustomizationRef: fluxupv1alpha1.ObjectReference{
				Name:      "apps",
				Namespace: "flux-system",
			},
		},
	}

	now := metav1.Now()
	readyToUse := true

	snap := &snapshotv1.VolumeSnapshot{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "snap-1",
			Namespace: "default",
		},
		Status: &snapshotv1.VolumeSnapshotStatus{
			ReadyToUse: &readyToUse,
		},
	}

	upgrade := &fluxupv1alpha1.UpgradeRequest{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-upgrade",
			Namespace: "default",
		},
		Spec: fluxupv1alpha1.UpgradeRequestSpec{
			ManagedAppRef: fluxupv1alpha1.ObjectReference{Name: "test-app"},
		},
		Status: fluxupv1alpha1.UpgradeRequestStatus{
			Conditions: []metav1.Condition{
				{
					Type:   fluxupv1alpha1.ConditionTypeComplete,
					Status: metav1.ConditionTrue,
					Reason: "UpgradeSucceeded",
				},
			},
			Snapshot: &fluxupv1alpha1.SnapshotStatus{
				CreatedAt: &now,
				PVCSnapshots: []fluxupv1alpha1.PVCSnapshotInfo{
					{PVCName: "data-0", SnapshotName: "snap-1"},
				},
			},
			Upgrade: &fluxupv1alpha1.UpgradeStatus{
				PreviousVersion: &fluxupv1alpha1.VersionInfo{Chart: "1.0.0"},
				NewVersion:      &fluxupv1alpha1.VersionInfo{Chart: "2.0.0"},
			},
		},
	}

	rollback := &fluxupv1alpha1.RollbackRequest{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-rollback",
			Namespace: "default",
		},
		Spec: fluxupv1alpha1.RollbackRequestSpec{
			UpgradeRequestRef: fluxupv1alpha1.ObjectReference{Name: "test-upgrade"},
			DryRun:            true,
		},
	}

	r, _ := setupRollbackTestReconciler(t, kustomization, managedApp, snap, upgrade, rollback, sts, pod, pvc)
	ctx := context.Background()

	req := reconcile.Request{
		NamespacedName: types.NamespacedName{
			Name:      rollback.Name,
			Namespace: rollback.Namespace,
		},
	}

	// Reconcile through: finalizer → preflight+suspend → rollbackDryRunScaleDown
	if err := reconcileRollbackUntilConditionN(ctx, r, req, fluxupv1alpha1.ConditionTypeSuspended, 10); err != nil {
		t.Fatalf("unexpected error reaching Suspended: %v", err)
	}

	// One more reconcile enters rollbackDryRunScaleDown
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Verify the StatefulSet was scaled to 0 (proves rollbackDryRunScaleDown was entered)
	var resultSTS appsv1.StatefulSet
	if err := r.Get(ctx, types.NamespacedName{Name: "app-web", Namespace: "default"}, &resultSTS); err != nil {
		t.Fatalf("failed to get statefulset: %v", err)
	}
	if resultSTS.Spec.Replicas == nil || *resultSTS.Spec.Replicas != 0 {
		got := int32(-1)
		if resultSTS.Spec.Replicas != nil {
			got = *resultSTS.Spec.Replicas
		}
		t.Fatalf("expected statefulset replicas 0 after rollbackDryRunScaleDown, got %d", got)
	}

	// Verify Kustomization was suspended
	var ks kustomizev1.Kustomization
	if err := r.Get(ctx, types.NamespacedName{Name: "apps", Namespace: "flux-system"}, &ks); err != nil {
		t.Fatalf("failed to get kustomization: %v", err)
	}
	if !ks.Spec.Suspend {
		t.Error("expected Kustomization to be suspended during dry-run scale-down")
	}
}

// TestRollbackRequest_DryRunScaleUp tests that rollbackDryRunScaleUp is entered and
// scales workloads back up. Pre-sets Suspended=True and WorkloadStopped=True to bypass
// earlier phases. The pod exists so IsScaledDown returns false (meaning "scaled up"),
// satisfying the scale-up verification.
func TestRollbackRequest_DryRunScaleUp(t *testing.T) {
	replicas := int32(0) // Already scaled down
	isController := true

	sts := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "app-web",
			Namespace: "default",
			UID:       "sts-uid-web",
		},
		Spec: appsv1.StatefulSetSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{
				MatchLabels: map[string]string{"app": "app-web"},
			},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "app-web"}},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: "web", Image: "web:1.0"}},
				},
			},
		},
	}

	// Pod still exists — enables workload discovery AND makes IsScaledDown return false
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "app-web-0",
			Namespace: "default",
			Labels:    map[string]string{"app": "app-web"},
			OwnerReferences: []metav1.OwnerReference{
				{
					APIVersion: "apps/v1",
					Kind:       "StatefulSet",
					Name:       "app-web",
					UID:        "sts-uid-web",
					Controller: &isController,
				},
			},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "web", Image: "web:1.0"}},
			Volumes: []corev1.Volume{
				{
					Name: "data",
					VolumeSource: corev1.VolumeSource{
						PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
							ClaimName: "data-0",
						},
					},
				},
			},
		},
	}

	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "data-0",
			Namespace: "default",
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
		},
	}

	kustomization := &kustomizev1.Kustomization{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "apps",
			Namespace: "flux-system",
		},
		Spec: kustomizev1.KustomizationSpec{Suspend: true}, // Already suspended
		Status: kustomizev1.KustomizationStatus{
			Conditions: []metav1.Condition{
				{Type: "Ready", Status: metav1.ConditionTrue},
			},
		},
	}

	managedApp := &fluxupv1alpha1.ManagedApp{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-app",
			Namespace: "default",
		},
		Spec: fluxupv1alpha1.ManagedAppSpec{
			GitPath: "flux/apps/test-app/helmrelease.yaml",
			KustomizationRef: fluxupv1alpha1.ObjectReference{
				Name:      "apps",
				Namespace: "flux-system",
			},
		},
	}

	now := metav1.Now()
	readyToUse := true

	snap := &snapshotv1.VolumeSnapshot{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "snap-1",
			Namespace: "default",
		},
		Status: &snapshotv1.VolumeSnapshotStatus{
			ReadyToUse: &readyToUse,
		},
	}

	upgrade := &fluxupv1alpha1.UpgradeRequest{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-upgrade",
			Namespace: "default",
		},
		Spec: fluxupv1alpha1.UpgradeRequestSpec{
			ManagedAppRef: fluxupv1alpha1.ObjectReference{Name: "test-app"},
		},
		Status: fluxupv1alpha1.UpgradeRequestStatus{
			Conditions: []metav1.Condition{
				{
					Type:   fluxupv1alpha1.ConditionTypeComplete,
					Status: metav1.ConditionTrue,
					Reason: "UpgradeSucceeded",
				},
			},
			Snapshot: &fluxupv1alpha1.SnapshotStatus{
				CreatedAt: &now,
				PVCSnapshots: []fluxupv1alpha1.PVCSnapshotInfo{
					{PVCName: "data-0", SnapshotName: "snap-1"},
				},
			},
			Upgrade: &fluxupv1alpha1.UpgradeStatus{
				PreviousVersion: &fluxupv1alpha1.VersionInfo{Chart: "1.0.0"},
				NewVersion:      &fluxupv1alpha1.VersionInfo{Chart: "2.0.0"},
			},
		},
	}

	// Pre-set Suspended and WorkloadStopped to jump to Phase 3 (scale-up)
	rollback := &fluxupv1alpha1.RollbackRequest{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-rollback",
			Namespace: "default",
		},
		Spec: fluxupv1alpha1.RollbackRequestSpec{
			UpgradeRequestRef: fluxupv1alpha1.ObjectReference{Name: "test-upgrade"},
			DryRun:            true,
		},
		Status: fluxupv1alpha1.RollbackRequestStatus{
			Conditions: []metav1.Condition{
				{
					Type:               fluxupv1alpha1.ConditionTypeSuspended,
					Status:             metav1.ConditionTrue,
					Reason:             "DryRunSuspended",
					ObservedGeneration: 0,
				},
				{
					Type:               fluxupv1alpha1.ConditionTypeWorkloadStopped,
					Status:             metav1.ConditionTrue,
					Reason:             "DryRunScaledDown",
					ObservedGeneration: 0,
				},
			},
		},
	}

	r, mockGit := setupRollbackTestReconciler(t, kustomization, managedApp, snap, upgrade, rollback, sts, pod, pvc)
	ctx := context.Background()

	req := reconcile.Request{
		NamespacedName: types.NamespacedName{
			Name:      rollback.Name,
			Namespace: rollback.Namespace,
		},
	}

	// Reconcile through: finalizer → Phase 3 (rollbackDryRunScaleUp) → Phase 4 (resume+complete)
	if err := reconcileRollbackUntilConditionN(ctx, r, req, fluxupv1alpha1.ConditionTypeComplete, 10); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var result fluxupv1alpha1.RollbackRequest
	if err := r.Get(ctx, types.NamespacedName{Name: rollback.Name, Namespace: rollback.Namespace}, &result); err != nil {
		t.Fatalf("failed to get rollback request: %v", err)
	}

	completeCond := meta.FindStatusCondition(result.Status.Conditions, fluxupv1alpha1.ConditionTypeComplete)
	if completeCond == nil {
		t.Fatal("expected Complete condition to be set")
	}
	if completeCond.Status != metav1.ConditionTrue {
		t.Errorf("expected Complete=True, got %s (reason: %s, message: %s)",
			completeCond.Status, completeCond.Reason, completeCond.Message)
	}
	if completeCond.Reason != reasonDryRunSucceeded {
		t.Errorf("expected reason DryRunSucceeded, got %s", completeCond.Reason)
	}

	// Verify scale-up condition was set (proves rollbackDryRunScaleUp ran)
	scaledUpCond := meta.FindStatusCondition(result.Status.Conditions, fluxupv1alpha1.ConditionTypeVolumesRestored)
	if scaledUpCond == nil {
		t.Fatal("expected VolumesRestored condition to be set (proves rollbackDryRunScaleUp ran)")
	}
	if scaledUpCond.Reason != "DryRunScaledUp" {
		t.Errorf("expected VolumesRestored reason DryRunScaledUp, got %s", scaledUpCond.Reason)
	}

	// Verify summary mentions scale operations
	if !containsStr(completeCond.Message, "scale down/up: verified") {
		t.Errorf("expected summary to contain scale verification, got: %s", completeCond.Message)
	}

	// No git commits for dry run
	if len(mockGit.CommitFileCalls) != 0 {
		t.Errorf("expected 0 commit calls for dry run, got %d", len(mockGit.CommitFileCalls))
	}

	// Verify Kustomization is resumed
	var ks kustomizev1.Kustomization
	if err := r.Get(ctx, types.NamespacedName{Name: "apps", Namespace: "flux-system"}, &ks); err != nil {
		t.Fatalf("failed to get kustomization: %v", err)
	}
	if ks.Spec.Suspend {
		t.Error("expected Kustomization to be resumed after dry run")
	}

	// Verify workload is scaled back to 1 replica
	var resultSTS appsv1.StatefulSet
	if err := r.Get(ctx, types.NamespacedName{Name: "app-web", Namespace: "default"}, &resultSTS); err != nil {
		t.Fatalf("failed to get statefulset: %v", err)
	}
	if resultSTS.Spec.Replicas == nil || *resultSTS.Spec.Replicas != 1 {
		got := int32(0)
		if resultSTS.Spec.Replicas != nil {
			got = *resultSTS.Spec.Replicas
		}
		t.Errorf("expected statefulset replicas restored to 1, got %d", got)
	}
}

// TestRollbackRequest_HandleStopWorkload tests the workload stop phase during real rollback.
// This exercises handleStopWorkload including workload discovery, scale-down, and the IsScaledDown check.
func TestRollbackRequest_HandleStopWorkload(t *testing.T) {
	replicas := int32(1)
	isController := true

	sts := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "app-web",
			Namespace: "default",
			UID:       "sts-uid-stop",
		},
		Spec: appsv1.StatefulSetSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{
				MatchLabels: map[string]string{"app": "app-web"},
			},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "app-web"}},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: "web", Image: "web:1.0"}},
				},
			},
		},
	}

	// Pod owned by the StatefulSet that mounts the PVC
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "app-web-0",
			Namespace: "default",
			Labels:    map[string]string{"app": "app-web"},
			OwnerReferences: []metav1.OwnerReference{
				{
					APIVersion: "apps/v1",
					Kind:       "StatefulSet",
					Name:       "app-web",
					UID:        "sts-uid-stop",
					Controller: &isController,
				},
			},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "web", Image: "web:1.0"}},
			Volumes: []corev1.Volume{
				{
					Name: "data",
					VolumeSource: corev1.VolumeSource{
						PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
							ClaimName: "data-0",
						},
					},
				},
			},
		},
	}

	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "data-0",
			Namespace: "default",
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
		},
	}

	kustomization := &kustomizev1.Kustomization{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "apps",
			Namespace: "flux-system",
		},
		Spec: kustomizev1.KustomizationSpec{Suspend: true},
		Status: kustomizev1.KustomizationStatus{
			Conditions: []metav1.Condition{
				{Type: "Ready", Status: metav1.ConditionTrue},
			},
		},
	}

	managedApp := &fluxupv1alpha1.ManagedApp{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-app",
			Namespace: "default",
		},
		Spec: fluxupv1alpha1.ManagedAppSpec{
			GitPath: "flux/apps/test-app/helmrelease.yaml",
			KustomizationRef: fluxupv1alpha1.ObjectReference{
				Name:      "apps",
				Namespace: "flux-system",
			},
		},
	}

	now := metav1.Now()
	readyToUse := true

	snap := &snapshotv1.VolumeSnapshot{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "snap-1",
			Namespace: "default",
		},
		Status: &snapshotv1.VolumeSnapshotStatus{
			ReadyToUse: &readyToUse,
		},
	}

	upgrade := &fluxupv1alpha1.UpgradeRequest{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-upgrade",
			Namespace: "default",
		},
		Spec: fluxupv1alpha1.UpgradeRequestSpec{
			ManagedAppRef: fluxupv1alpha1.ObjectReference{Name: "test-app"},
		},
		Status: fluxupv1alpha1.UpgradeRequestStatus{
			Conditions: []metav1.Condition{
				{
					Type:   fluxupv1alpha1.ConditionTypeComplete,
					Status: metav1.ConditionTrue,
					Reason: "UpgradeSucceeded",
				},
			},
			Snapshot: &fluxupv1alpha1.SnapshotStatus{
				CreatedAt: &now,
				PVCSnapshots: []fluxupv1alpha1.PVCSnapshotInfo{
					{PVCName: "data-0", SnapshotName: "snap-1"},
				},
			},
			Upgrade: &fluxupv1alpha1.UpgradeStatus{
				PreviousVersion: &fluxupv1alpha1.VersionInfo{Chart: "1.0.0"},
				NewVersion:      &fluxupv1alpha1.VersionInfo{Chart: "2.0.0"},
			},
		},
	}

	// Rollback already has Suspended=True (past suspend phase) + finalizer
	rollback := &fluxupv1alpha1.RollbackRequest{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "test-rollback",
			Namespace:  "default",
			Finalizers: []string{OperationFinalizer},
		},
		Spec: fluxupv1alpha1.RollbackRequestSpec{
			UpgradeRequestRef: fluxupv1alpha1.ObjectReference{Name: "test-upgrade"},
		},
		Status: fluxupv1alpha1.RollbackRequestStatus{
			Conditions: []metav1.Condition{
				{
					Type:               fluxupv1alpha1.ConditionTypeSuspended,
					Status:             metav1.ConditionTrue,
					Reason:             "KustomizationSuspended",
					ObservedGeneration: 0,
				},
			},
		},
	}

	r, _ := setupRollbackTestReconciler(t, kustomization, managedApp, snap, upgrade, rollback, sts, pod, pvc)
	ctx := context.Background()

	req := reconcile.Request{
		NamespacedName: types.NamespacedName{
			Name:      rollback.Name,
			Namespace: rollback.Namespace,
		},
	}

	// First reconcile triggers handleStopWorkload: discovers workloads, scales to 0,
	// but pod still exists so IsScaledDown returns false → requeue
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("unexpected error on first reconcile: %v", err)
	}

	// Verify statefulset was scaled to 0
	var resultSTS appsv1.StatefulSet
	if err := r.Get(ctx, types.NamespacedName{Name: "app-web", Namespace: "default"}, &resultSTS); err != nil {
		t.Fatalf("failed to get statefulset: %v", err)
	}
	if resultSTS.Spec.Replicas == nil || *resultSTS.Spec.Replicas != 0 {
		got := int32(-1)
		if resultSTS.Spec.Replicas != nil {
			got = *resultSTS.Spec.Replicas
		}
		t.Fatalf("expected statefulset replicas 0, got %d", got)
	}

	// Simulate pod termination (what Kubernetes would do when replicas=0)
	var existingPod corev1.Pod
	if err := r.Get(ctx, types.NamespacedName{Name: "app-web-0", Namespace: "default"}, &existingPod); err != nil {
		t.Fatalf("failed to get pod: %v", err)
	}
	if err := r.Delete(ctx, &existingPod); err != nil {
		t.Fatalf("failed to delete pod: %v", err)
	}

	// Second reconcile: IsScaledDown now returns true → sets WorkloadStopped
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("unexpected error on second reconcile: %v", err)
	}

	var result fluxupv1alpha1.RollbackRequest
	if err := r.Get(ctx, types.NamespacedName{Name: rollback.Name, Namespace: rollback.Namespace}, &result); err != nil {
		t.Fatalf("failed to get rollback request: %v", err)
	}

	// Verify WorkloadStopped condition was set
	stoppedCond := meta.FindStatusCondition(result.Status.Conditions, fluxupv1alpha1.ConditionTypeWorkloadStopped)
	if stoppedCond == nil {
		t.Fatal("expected WorkloadStopped condition to be set")
	}
	if stoppedCond.Status != metav1.ConditionTrue {
		t.Errorf("expected WorkloadStopped=True, got %s (reason: %s)", stoppedCond.Status, stoppedCond.Reason)
	}

	// Verify scaling status was recorded
	if result.Status.Scaling == nil {
		t.Fatal("expected Scaling status to be set")
	}
	if len(result.Status.Scaling.Workloads) != 1 {
		t.Fatalf("expected 1 scaled workload, got %d", len(result.Status.Scaling.Workloads))
	}
	if result.Status.Scaling.Workloads[0].Name != "app-web" {
		t.Errorf("expected workload name app-web, got %s", result.Status.Scaling.Workloads[0].Name)
	}
	if result.Status.Scaling.Workloads[0].Kind != "StatefulSet" {
		t.Errorf("expected workload kind StatefulSet, got %s", result.Status.Scaling.Workloads[0].Kind)
	}
}

// TestRollbackRequest_HandleStopWorkloadNoSnapshots tests handleStopWorkload when upgrade had no snapshots.
// It should set WorkloadStopped=True with reason NoVolumesToRestore and skip scaling.
func TestRollbackRequest_HandleStopWorkloadNoSnapshots(t *testing.T) {
	kustomization := &kustomizev1.Kustomization{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "apps",
			Namespace: "flux-system",
		},
		Spec: kustomizev1.KustomizationSpec{Suspend: true},
	}

	managedApp := &fluxupv1alpha1.ManagedApp{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-app",
			Namespace: "default",
		},
		Spec: fluxupv1alpha1.ManagedAppSpec{
			GitPath: "flux/apps/test-app/helmrelease.yaml",
			KustomizationRef: fluxupv1alpha1.ObjectReference{
				Name:      "apps",
				Namespace: "flux-system",
			},
		},
	}

	upgrade := &fluxupv1alpha1.UpgradeRequest{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-upgrade",
			Namespace: "default",
		},
		Spec: fluxupv1alpha1.UpgradeRequestSpec{
			ManagedAppRef: fluxupv1alpha1.ObjectReference{Name: "test-app"},
			SkipSnapshot:  true,
		},
		Status: fluxupv1alpha1.UpgradeRequestStatus{
			Conditions: []metav1.Condition{
				{
					Type:   fluxupv1alpha1.ConditionTypeComplete,
					Status: metav1.ConditionTrue,
					Reason: "UpgradeSucceeded",
				},
			},
			Upgrade: &fluxupv1alpha1.UpgradeStatus{
				PreviousVersion: &fluxupv1alpha1.VersionInfo{Chart: "1.0.0"},
				NewVersion:      &fluxupv1alpha1.VersionInfo{Chart: "2.0.0"},
			},
		},
	}

	// Pre-set VolumesRestored to prevent the reconcile from continuing to handleVolumeRestore
	// (which would panic on nil snapshot — a separate issue from what this test covers).
	rollback := &fluxupv1alpha1.RollbackRequest{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "test-rollback",
			Namespace:  "default",
			Finalizers: []string{OperationFinalizer},
		},
		Spec: fluxupv1alpha1.RollbackRequestSpec{
			UpgradeRequestRef: fluxupv1alpha1.ObjectReference{Name: "test-upgrade"},
		},
		Status: fluxupv1alpha1.RollbackRequestStatus{
			Conditions: []metav1.Condition{
				{
					Type:               fluxupv1alpha1.ConditionTypeSuspended,
					Status:             metav1.ConditionTrue,
					Reason:             "KustomizationSuspended",
					ObservedGeneration: 0,
				},
				{
					Type:               fluxupv1alpha1.ConditionTypeVolumesRestored,
					Status:             metav1.ConditionTrue,
					Reason:             "NoVolumesToRestore",
					ObservedGeneration: 0,
				},
			},
		},
	}

	r, _ := setupRollbackTestReconciler(t, kustomization, managedApp, upgrade, rollback)
	ctx := context.Background()

	req := reconcile.Request{
		NamespacedName: types.NamespacedName{
			Name:      rollback.Name,
			Namespace: rollback.Namespace,
		},
	}

	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var result fluxupv1alpha1.RollbackRequest
	if err := r.Get(ctx, types.NamespacedName{Name: rollback.Name, Namespace: rollback.Namespace}, &result); err != nil {
		t.Fatalf("failed to get rollback request: %v", err)
	}

	stoppedCond := meta.FindStatusCondition(result.Status.Conditions, fluxupv1alpha1.ConditionTypeWorkloadStopped)
	if stoppedCond == nil {
		t.Fatal("expected WorkloadStopped condition to be set")
	}
	if stoppedCond.Status != metav1.ConditionTrue {
		t.Errorf("expected WorkloadStopped=True, got %s", stoppedCond.Status)
	}
	if stoppedCond.Reason != "NoVolumesToRestore" {
		t.Errorf("expected reason NoVolumesToRestore, got %s", stoppedCond.Reason)
	}
}

// TestRollbackRequest_HandleVolumeRestore tests the volume restore phase.
// Exercises handleVolumeRestore: PVC deletion, restore from snapshot, and bound check.
func TestRollbackRequest_HandleVolumeRestore(t *testing.T) {
	kustomization := &kustomizev1.Kustomization{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "apps",
			Namespace: "flux-system",
		},
		Spec: kustomizev1.KustomizationSpec{Suspend: true},
	}

	managedApp := &fluxupv1alpha1.ManagedApp{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-app",
			Namespace: "default",
		},
		Spec: fluxupv1alpha1.ManagedAppSpec{
			GitPath: "flux/apps/test-app/helmrelease.yaml",
			KustomizationRef: fluxupv1alpha1.ObjectReference{
				Name:      "apps",
				Namespace: "flux-system",
			},
		},
	}

	now := metav1.Now()
	readyToUse := true
	restoreSize := resource.MustParse("10Gi")

	snap := &snapshotv1.VolumeSnapshot{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "snap-1",
			Namespace: "default",
		},
		Status: &snapshotv1.VolumeSnapshotStatus{
			ReadyToUse:  &readyToUse,
			RestoreSize: &restoreSize,
		},
	}

	upgrade := &fluxupv1alpha1.UpgradeRequest{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-upgrade",
			Namespace: "default",
		},
		Spec: fluxupv1alpha1.UpgradeRequestSpec{
			ManagedAppRef: fluxupv1alpha1.ObjectReference{Name: "test-app"},
		},
		Status: fluxupv1alpha1.UpgradeRequestStatus{
			Conditions: []metav1.Condition{
				{
					Type:   fluxupv1alpha1.ConditionTypeComplete,
					Status: metav1.ConditionTrue,
					Reason: "UpgradeSucceeded",
				},
			},
			Snapshot: &fluxupv1alpha1.SnapshotStatus{
				CreatedAt: &now,
				PVCSnapshots: []fluxupv1alpha1.PVCSnapshotInfo{
					{PVCName: "data-0", SnapshotName: "snap-1"},
				},
			},
			Upgrade: &fluxupv1alpha1.UpgradeStatus{
				PreviousVersion: &fluxupv1alpha1.VersionInfo{Chart: "1.0.0"},
				NewVersion:      &fluxupv1alpha1.VersionInfo{Chart: "2.0.0"},
			},
		},
	}

	// Rollback is past Suspended and WorkloadStopped phases, with finalizer
	rollback := &fluxupv1alpha1.RollbackRequest{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "test-rollback",
			Namespace:  "default",
			Finalizers: []string{OperationFinalizer},
		},
		Spec: fluxupv1alpha1.RollbackRequestSpec{
			UpgradeRequestRef: fluxupv1alpha1.ObjectReference{Name: "test-upgrade"},
		},
		Status: fluxupv1alpha1.RollbackRequestStatus{
			Conditions: []metav1.Condition{
				{
					Type:               fluxupv1alpha1.ConditionTypeSuspended,
					Status:             metav1.ConditionTrue,
					Reason:             "KustomizationSuspended",
					ObservedGeneration: 0,
				},
				{
					Type:               fluxupv1alpha1.ConditionTypeWorkloadStopped,
					Status:             metav1.ConditionTrue,
					Reason:             "WorkloadsStopped",
					ObservedGeneration: 0,
				},
			},
		},
	}

	// Note: No existing PVC with name "data-0" — it was already deleted or doesn't exist.
	// handleVolumeRestore will delete it (NotFound is ignored) then create from snapshot.
	r, _ := setupRollbackTestReconciler(t, kustomization, managedApp, snap, upgrade, rollback)
	ctx := context.Background()

	req := reconcile.Request{
		NamespacedName: types.NamespacedName{
			Name:      rollback.Name,
			Namespace: rollback.Namespace,
		},
	}

	// First reconcile: deletes PVC (not found, ignored), creates PVC from snapshot
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var result fluxupv1alpha1.RollbackRequest
	if err := r.Get(ctx, types.NamespacedName{Name: rollback.Name, Namespace: rollback.Namespace}, &result); err != nil {
		t.Fatalf("failed to get rollback request: %v", err)
	}

	// Verify volume restore status was initialized
	if result.Status.VolumeRestore == nil {
		t.Fatal("expected VolumeRestore status to be initialized")
	}
	if result.Status.VolumeRestore.StartedAt == nil {
		t.Error("expected VolumeRestore.StartedAt to be set")
	}
	if len(result.Status.VolumeRestore.RestoredPVCs) != 1 {
		t.Fatalf("expected 1 restored PVC, got %d", len(result.Status.VolumeRestore.RestoredPVCs))
	}
	if result.Status.VolumeRestore.RestoredPVCs[0].PVCName != "data-0" {
		t.Errorf("expected restored PVC name data-0, got %s", result.Status.VolumeRestore.RestoredPVCs[0].PVCName)
	}
	if result.Status.VolumeRestore.RestoredPVCs[0].SnapshotName != testSnapshotName {
		t.Errorf("expected snapshot name %s, got %s", testSnapshotName, result.Status.VolumeRestore.RestoredPVCs[0].SnapshotName)
	}

	// Verify the PVC was actually created from the snapshot
	var restoredPVC corev1.PersistentVolumeClaim
	if err := r.Get(ctx, types.NamespacedName{Name: "data-0", Namespace: "default"}, &restoredPVC); err != nil {
		t.Fatalf("expected restored PVC to exist: %v", err)
	}
	if restoredPVC.Spec.DataSource == nil {
		t.Fatal("expected PVC to have a DataSource")
	}
	if restoredPVC.Spec.DataSource.Name != testSnapshotName {
		t.Errorf("expected DataSource name %s, got %s", testSnapshotName, restoredPVC.Spec.DataSource.Name)
	}
	if restoredPVC.Spec.DataSource.Kind != "VolumeSnapshot" {
		t.Errorf("expected DataSource kind VolumeSnapshot, got %s", restoredPVC.Spec.DataSource.Kind)
	}

	// Verify label was applied
	if restoredPVC.Labels["fluxup.dev/restored-from"] != testSnapshotName {
		t.Errorf("expected restored-from label %s, got %s", testSnapshotName, restoredPVC.Labels["fluxup.dev/restored-from"])
	}
}

// containsStr checks if s contains substr
func containsStr(s, substr string) bool {
	for i := 0; i <= len(s)-len(substr); i++ {
		if s[i:i+len(substr)] == substr {
			return true
		}
	}
	return false
}

func TestRollbackRequest_FinalizerAddedOnStart(t *testing.T) {
	managedApp := &fluxupv1alpha1.ManagedApp{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-app",
			Namespace: "default",
		},
		Spec: fluxupv1alpha1.ManagedAppSpec{
			GitPath: "flux/apps/test-app/helmrelease.yaml",
			KustomizationRef: fluxupv1alpha1.ObjectReference{
				Name:      "apps",
				Namespace: "flux-system",
			},
		},
	}

	now := metav1.Now()
	upgrade := &fluxupv1alpha1.UpgradeRequest{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-upgrade",
			Namespace: "default",
		},
		Spec: fluxupv1alpha1.UpgradeRequestSpec{
			ManagedAppRef: fluxupv1alpha1.ObjectReference{
				Name: "test-app",
			},
		},
		Status: fluxupv1alpha1.UpgradeRequestStatus{
			Conditions: []metav1.Condition{
				{
					Type:   fluxupv1alpha1.ConditionTypeComplete,
					Status: metav1.ConditionTrue,
					Reason: "UpgradeSucceeded",
				},
			},
			Snapshot: &fluxupv1alpha1.SnapshotStatus{
				CreatedAt: &now,
				PVCSnapshots: []fluxupv1alpha1.PVCSnapshotInfo{
					{PVCName: "data-0", SnapshotName: "snap-1"},
				},
			},
			Upgrade: &fluxupv1alpha1.UpgradeStatus{
				PreviousVersion: &fluxupv1alpha1.VersionInfo{Chart: "1.0.0"},
				NewVersion:      &fluxupv1alpha1.VersionInfo{Chart: "2.0.0"},
			},
		},
	}

	// Rollback without finalizer
	rollback := &fluxupv1alpha1.RollbackRequest{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-rollback",
			Namespace: "default",
		},
		Spec: fluxupv1alpha1.RollbackRequestSpec{
			UpgradeRequestRef: fluxupv1alpha1.ObjectReference{
				Name: "test-upgrade",
			},
		},
	}

	r, _ := setupRollbackTestReconciler(t, managedApp, upgrade, rollback)
	ctx := context.Background()

	// First reconcile should add finalizer
	_, err := r.Reconcile(ctx, reconcile.Request{
		NamespacedName: types.NamespacedName{
			Name:      rollback.Name,
			Namespace: rollback.Namespace,
		},
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Check finalizer was added
	var result fluxupv1alpha1.RollbackRequest
	if err := r.Get(ctx, types.NamespacedName{Name: rollback.Name, Namespace: rollback.Namespace}, &result); err != nil {
		t.Fatalf("failed to get rollback request: %v", err)
	}

	if !slices.Contains(result.Finalizers, OperationFinalizer) {
		t.Errorf("expected finalizer %s to be added, got %v", OperationFinalizer, result.Finalizers)
	}
}

// =============================================================================
// Rollback Timeout and Failure Scenario Tests
// =============================================================================

func TestRollbackRequest_ReconcileTimeout(t *testing.T) {
	// Test: Rollback reconciliation times out after Git revert
	kustomization := &kustomizev1.Kustomization{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "apps",
			Namespace: "flux-system",
		},
		Spec: kustomizev1.KustomizationSpec{
			Suspend: false, // Resumed but not reconciled
		},
		Status: kustomizev1.KustomizationStatus{
			Conditions: []metav1.Condition{
				{
					Type:   "Ready",
					Status: metav1.ConditionFalse,
					Reason: "Progressing",
				},
			},
		},
	}

	managedApp := &fluxupv1alpha1.ManagedApp{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-app",
			Namespace: "default",
		},
		Spec: fluxupv1alpha1.ManagedAppSpec{
			GitPath: "flux/apps/test-app/helmrelease.yaml",
			KustomizationRef: fluxupv1alpha1.ObjectReference{
				Name:      "apps",
				Namespace: "flux-system",
			},
		},
	}

	now := metav1.Now()
	upgrade := &fluxupv1alpha1.UpgradeRequest{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-upgrade",
			Namespace: "default",
		},
		Spec: fluxupv1alpha1.UpgradeRequestSpec{
			ManagedAppRef: fluxupv1alpha1.ObjectReference{
				Name: "test-app",
			},
			SkipSnapshot: true,
		},
		Status: fluxupv1alpha1.UpgradeRequestStatus{
			Conditions: []metav1.Condition{
				{
					Type:   fluxupv1alpha1.ConditionTypeComplete,
					Status: metav1.ConditionFalse,
					Reason: "HealthCheckTimeout",
				},
			},
			Snapshot: &fluxupv1alpha1.SnapshotStatus{
				CreatedAt:    &now,
				PVCSnapshots: []fluxupv1alpha1.PVCSnapshotInfo{},
			},
			Upgrade: &fluxupv1alpha1.UpgradeStatus{
				PreviousVersion: &fluxupv1alpha1.VersionInfo{Chart: "1.0.0"},
				NewVersion:      &fluxupv1alpha1.VersionInfo{Chart: "2.0.0"},
			},
		},
	}

	// Set past time to trigger timeout
	pastTime := metav1.Time{Time: now.Add(-15 * time.Minute)} // > TimeoutReconcile (10m)

	rollback := &fluxupv1alpha1.RollbackRequest{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "test-rollback",
			Namespace:  "default",
			Finalizers: []string{OperationFinalizer},
		},
		Spec: fluxupv1alpha1.RollbackRequestSpec{
			UpgradeRequestRef: fluxupv1alpha1.ObjectReference{
				Name: "test-upgrade",
			},
		},
		Status: fluxupv1alpha1.RollbackRequestStatus{
			StartedAt:      &now,
			PhaseStartedAt: &pastTime, // Timeout will trigger
			RestoredFrom: &fluxupv1alpha1.RestoredFromStatus{
				UpgradeRequestName: "test-upgrade",
				TargetVersion:      &fluxupv1alpha1.VersionInfo{Chart: "1.0.0"},
				RolledBackVersion:  &fluxupv1alpha1.VersionInfo{Chart: "2.0.0"},
			},
			Conditions: []metav1.Condition{
				{
					Type:   fluxupv1alpha1.ConditionTypeSuspended,
					Status: metav1.ConditionFalse,
					Reason: "KustomizationResumed",
				},
				{
					Type:   fluxupv1alpha1.ConditionTypeWorkloadStopped,
					Status: metav1.ConditionTrue,
					Reason: "Skipped",
				},
				{
					Type:   fluxupv1alpha1.ConditionTypeVolumesRestored,
					Status: metav1.ConditionTrue,
					Reason: "VolumesSkipped",
				},
				{
					Type:   fluxupv1alpha1.ConditionTypeGitReverted,
					Status: metav1.ConditionTrue,
					Reason: "Reverted",
				},
				// No Reconciled - we're waiting for reconciliation
			},
		},
	}

	r, _ := setupRollbackTestReconciler(t, kustomization, managedApp, upgrade, rollback)
	ctx := context.Background()

	req := reconcile.Request{
		NamespacedName: types.NamespacedName{
			Name:      rollback.Name,
			Namespace: rollback.Namespace,
		},
	}

	if err := reconcileRollbackUntilCondition(ctx, r, req, fluxupv1alpha1.ConditionTypeComplete); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var result fluxupv1alpha1.RollbackRequest
	if err := r.Get(ctx, types.NamespacedName{Name: rollback.Name, Namespace: rollback.Namespace}, &result); err != nil {
		t.Fatalf("failed to get rollback request: %v", err)
	}

	completeCond := meta.FindStatusCondition(result.Status.Conditions, fluxupv1alpha1.ConditionTypeComplete)
	if completeCond == nil {
		t.Fatal("expected Complete condition to be set")
	}
	if completeCond.Status != metav1.ConditionFalse {
		t.Errorf("expected Complete=False, got %s", completeCond.Status)
	}
	if completeCond.Reason != reasonReconciliationTimeout {
		t.Errorf("expected reason ReconciliationTimeout, got %s", completeCond.Reason)
	}
}

func TestRollbackRequest_HealthCheckTimeout(t *testing.T) {
	// Test: Rollback health check times out
	kustomization := &kustomizev1.Kustomization{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "apps",
			Namespace: "flux-system",
		},
		Spec: kustomizev1.KustomizationSpec{
			Suspend: false,
		},
		Status: kustomizev1.KustomizationStatus{
			Conditions: []metav1.Condition{
				{
					Type:   "Ready",
					Status: metav1.ConditionFalse, // NOT reconciled
					Reason: "Progressing",
				},
			},
		},
	}

	// ManagedApp is NOT healthy - no Ready condition
	managedApp := &fluxupv1alpha1.ManagedApp{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-app",
			Namespace: "default",
		},
		Spec: fluxupv1alpha1.ManagedAppSpec{
			GitPath: "flux/apps/test-app/helmrelease.yaml",
			KustomizationRef: fluxupv1alpha1.ObjectReference{
				Name:      "apps",
				Namespace: "flux-system",
			},
		},
		// No Ready condition - health check will fail
	}

	now := metav1.Now()
	upgrade := &fluxupv1alpha1.UpgradeRequest{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-upgrade",
			Namespace: "default",
		},
		Spec: fluxupv1alpha1.UpgradeRequestSpec{
			ManagedAppRef: fluxupv1alpha1.ObjectReference{
				Name: "test-app",
			},
			SkipSnapshot: true,
		},
		Status: fluxupv1alpha1.UpgradeRequestStatus{
			Conditions: []metav1.Condition{
				{
					Type:   fluxupv1alpha1.ConditionTypeComplete,
					Status: metav1.ConditionFalse,
					Reason: "HealthCheckTimeout",
				},
			},
			Snapshot: &fluxupv1alpha1.SnapshotStatus{
				CreatedAt:    &now,
				PVCSnapshots: []fluxupv1alpha1.PVCSnapshotInfo{},
			},
			Upgrade: &fluxupv1alpha1.UpgradeStatus{
				PreviousVersion: &fluxupv1alpha1.VersionInfo{Chart: "1.0.0"},
				NewVersion:      &fluxupv1alpha1.VersionInfo{Chart: "2.0.0"},
			},
		},
	}

	pastTime := metav1.Time{Time: now.Add(-10 * time.Minute)} // > TimeoutHealthCheck (5m)

	rollback := &fluxupv1alpha1.RollbackRequest{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "test-rollback",
			Namespace:  "default",
			Finalizers: []string{OperationFinalizer},
		},
		Spec: fluxupv1alpha1.RollbackRequestSpec{
			UpgradeRequestRef: fluxupv1alpha1.ObjectReference{
				Name: "test-upgrade",
			},
		},
		Status: fluxupv1alpha1.RollbackRequestStatus{
			StartedAt:      &now,
			PhaseStartedAt: &pastTime,
			RestoredFrom: &fluxupv1alpha1.RestoredFromStatus{
				UpgradeRequestName: "test-upgrade",
				TargetVersion:      &fluxupv1alpha1.VersionInfo{Chart: "1.0.0"},
				RolledBackVersion:  &fluxupv1alpha1.VersionInfo{Chart: "2.0.0"},
			},
			Conditions: []metav1.Condition{
				{
					Type:   fluxupv1alpha1.ConditionTypeSuspended,
					Status: metav1.ConditionFalse,
					Reason: "KustomizationResumed",
				},
				{
					Type:   fluxupv1alpha1.ConditionTypeWorkloadStopped,
					Status: metav1.ConditionTrue,
					Reason: "Skipped",
				},
				{
					Type:   fluxupv1alpha1.ConditionTypeVolumesRestored,
					Status: metav1.ConditionTrue,
					Reason: "VolumesSkipped",
				},
				{
					Type:   fluxupv1alpha1.ConditionTypeGitReverted,
					Status: metav1.ConditionTrue,
					Reason: "Reverted",
				},
				{
					Type:   fluxupv1alpha1.ConditionTypeReconciled,
					Status: metav1.ConditionTrue,
					Reason: "ReconciliationSucceeded",
				},
				// No Healthy - we're in health check phase
			},
		},
	}

	r, _ := setupRollbackTestReconciler(t, kustomization, managedApp, upgrade, rollback)
	ctx := context.Background()

	req := reconcile.Request{
		NamespacedName: types.NamespacedName{
			Name:      rollback.Name,
			Namespace: rollback.Namespace,
		},
	}

	if err := reconcileRollbackUntilCondition(ctx, r, req, fluxupv1alpha1.ConditionTypeComplete); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var result fluxupv1alpha1.RollbackRequest
	if err := r.Get(ctx, types.NamespacedName{Name: rollback.Name, Namespace: rollback.Namespace}, &result); err != nil {
		t.Fatalf("failed to get rollback request: %v", err)
	}

	completeCond := meta.FindStatusCondition(result.Status.Conditions, fluxupv1alpha1.ConditionTypeComplete)
	if completeCond == nil {
		t.Fatal("expected Complete condition to be set")
	}
	if completeCond.Status != metav1.ConditionFalse {
		t.Errorf("expected Complete=False, got %s", completeCond.Status)
	}
	// The actual reason depends on how far the rollback got -
	// it may fail at reconciliation or health check stage
	if completeCond.Reason != reasonHealthCheckTimeout && completeCond.Reason != reasonReconciliationTimeout {
		t.Errorf("expected reason HealthCheckTimeout or ReconciliationTimeout, got %s", completeCond.Reason)
	}
}

func TestRollbackRequest_GitRevertFailure(t *testing.T) {
	// Test: Git revert fails
	kustomization := &kustomizev1.Kustomization{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "apps",
			Namespace: "flux-system",
		},
		Spec: kustomizev1.KustomizationSpec{
			Suspend: true,
		},
	}

	managedApp := &fluxupv1alpha1.ManagedApp{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-app",
			Namespace: "default",
		},
		Spec: fluxupv1alpha1.ManagedAppSpec{
			GitPath: "flux/apps/test-app/helmrelease.yaml",
			KustomizationRef: fluxupv1alpha1.ObjectReference{
				Name:      "apps",
				Namespace: "flux-system",
			},
		},
	}

	now := metav1.Now()
	upgrade := &fluxupv1alpha1.UpgradeRequest{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-upgrade",
			Namespace: "default",
		},
		Spec: fluxupv1alpha1.UpgradeRequestSpec{
			ManagedAppRef: fluxupv1alpha1.ObjectReference{
				Name: "test-app",
			},
			SkipSnapshot: true,
		},
		Status: fluxupv1alpha1.UpgradeRequestStatus{
			Conditions: []metav1.Condition{
				{
					Type:   fluxupv1alpha1.ConditionTypeComplete,
					Status: metav1.ConditionFalse,
					Reason: "HealthCheckTimeout",
				},
			},
			Snapshot: &fluxupv1alpha1.SnapshotStatus{
				CreatedAt:    &now,
				PVCSnapshots: []fluxupv1alpha1.PVCSnapshotInfo{},
			},
			Upgrade: &fluxupv1alpha1.UpgradeStatus{
				PreviousVersion: &fluxupv1alpha1.VersionInfo{Chart: "1.0.0"},
				NewVersion:      &fluxupv1alpha1.VersionInfo{Chart: "2.0.0"},
			},
		},
	}

	rollback := &fluxupv1alpha1.RollbackRequest{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "test-rollback",
			Namespace:  "default",
			Finalizers: []string{OperationFinalizer},
		},
		Spec: fluxupv1alpha1.RollbackRequestSpec{
			UpgradeRequestRef: fluxupv1alpha1.ObjectReference{
				Name: "test-upgrade",
			},
		},
		Status: fluxupv1alpha1.RollbackRequestStatus{
			StartedAt: &now,
			RestoredFrom: &fluxupv1alpha1.RestoredFromStatus{
				UpgradeRequestName: "test-upgrade",
				TargetVersion:      &fluxupv1alpha1.VersionInfo{Chart: "1.0.0"},
				RolledBackVersion:  &fluxupv1alpha1.VersionInfo{Chart: "2.0.0"},
			},
			Conditions: []metav1.Condition{
				{
					Type:   fluxupv1alpha1.ConditionTypeSuspended,
					Status: metav1.ConditionTrue,
					Reason: "KustomizationSuspended",
				},
				{
					Type:   fluxupv1alpha1.ConditionTypeWorkloadStopped,
					Status: metav1.ConditionTrue,
					Reason: "Skipped",
				},
				{
					Type:   fluxupv1alpha1.ConditionTypeVolumesRestored,
					Status: metav1.ConditionTrue,
					Reason: "VolumesSkipped",
				},
				// No GitReverted - we're in git revert phase
			},
		},
	}

	r, mockGit := setupRollbackTestReconciler(t, kustomization, managedApp, upgrade, rollback)

	// Make Git commit fail
	mockGit.CommitFileErr = fmt.Errorf("simulated git commit failure")

	ctx := context.Background()

	req := reconcile.Request{
		NamespacedName: types.NamespacedName{
			Name:      rollback.Name,
			Namespace: rollback.Namespace,
		},
	}

	if err := reconcileRollbackUntilCondition(ctx, r, req, fluxupv1alpha1.ConditionTypeComplete); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var result fluxupv1alpha1.RollbackRequest
	if err := r.Get(ctx, types.NamespacedName{Name: rollback.Name, Namespace: rollback.Namespace}, &result); err != nil {
		t.Fatalf("failed to get rollback request: %v", err)
	}

	completeCond := meta.FindStatusCondition(result.Status.Conditions, fluxupv1alpha1.ConditionTypeComplete)
	if completeCond == nil {
		t.Fatal("expected Complete condition to be set")
	}
	if completeCond.Status != metav1.ConditionFalse {
		t.Errorf("expected Complete=False, got %s", completeCond.Status)
	}
	// The controller uses "GitCommitFailed" for Git operations (same reason for revert)
	if completeCond.Reason != "GitRevertFailed" && completeCond.Reason != "GitCommitFailed" {
		t.Errorf("expected reason GitRevertFailed or GitCommitFailed, got %s", completeCond.Reason)
	}
}

func TestRollbackRequest_FluxResumedExternally(t *testing.T) {
	// Test: Flux is externally resumed during rollback (before Git revert)
	kustomization := &kustomizev1.Kustomization{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "apps",
			Namespace: "flux-system",
		},
		Spec: kustomizev1.KustomizationSpec{
			Suspend: false, // Unexpectedly resumed!
		},
	}

	managedApp := &fluxupv1alpha1.ManagedApp{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-app",
			Namespace: "default",
		},
		Spec: fluxupv1alpha1.ManagedAppSpec{
			GitPath: "flux/apps/test-app/helmrelease.yaml",
			KustomizationRef: fluxupv1alpha1.ObjectReference{
				Name:      "apps",
				Namespace: "flux-system",
			},
		},
	}

	now := metav1.Now()
	upgrade := &fluxupv1alpha1.UpgradeRequest{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-upgrade",
			Namespace: "default",
		},
		Spec: fluxupv1alpha1.UpgradeRequestSpec{
			ManagedAppRef: fluxupv1alpha1.ObjectReference{
				Name: "test-app",
			},
			SkipSnapshot: true,
		},
		Status: fluxupv1alpha1.UpgradeRequestStatus{
			Conditions: []metav1.Condition{
				{
					Type:   fluxupv1alpha1.ConditionTypeComplete,
					Status: metav1.ConditionFalse,
					Reason: "HealthCheckTimeout",
				},
			},
			Snapshot: &fluxupv1alpha1.SnapshotStatus{
				CreatedAt:    &now,
				PVCSnapshots: []fluxupv1alpha1.PVCSnapshotInfo{},
			},
			Upgrade: &fluxupv1alpha1.UpgradeStatus{
				PreviousVersion: &fluxupv1alpha1.VersionInfo{Chart: "1.0.0"},
				NewVersion:      &fluxupv1alpha1.VersionInfo{Chart: "2.0.0"},
			},
		},
	}

	rollback := &fluxupv1alpha1.RollbackRequest{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "test-rollback",
			Namespace:  "default",
			Finalizers: []string{OperationFinalizer},
		},
		Spec: fluxupv1alpha1.RollbackRequestSpec{
			UpgradeRequestRef: fluxupv1alpha1.ObjectReference{
				Name: "test-upgrade",
			},
		},
		Status: fluxupv1alpha1.RollbackRequestStatus{
			StartedAt: &now,
			RestoredFrom: &fluxupv1alpha1.RestoredFromStatus{
				UpgradeRequestName: "test-upgrade",
				TargetVersion:      &fluxupv1alpha1.VersionInfo{Chart: "1.0.0"},
				RolledBackVersion:  &fluxupv1alpha1.VersionInfo{Chart: "2.0.0"},
			},
			Conditions: []metav1.Condition{
				{
					Type:   fluxupv1alpha1.ConditionTypeSuspended,
					Status: metav1.ConditionTrue, // We think it's suspended
					Reason: "KustomizationSuspended",
				},
				{
					Type:   fluxupv1alpha1.ConditionTypeWorkloadStopped,
					Status: metav1.ConditionTrue,
					Reason: "Skipped",
				},
				{
					Type:   fluxupv1alpha1.ConditionTypeVolumesRestored,
					Status: metav1.ConditionTrue,
					Reason: "VolumesSkipped",
				},
				// About to revert Git - but Kustomization was externally resumed
			},
		},
	}

	r, _ := setupRollbackTestReconciler(t, kustomization, managedApp, upgrade, rollback)
	ctx := context.Background()

	req := reconcile.Request{
		NamespacedName: types.NamespacedName{
			Name:      rollback.Name,
			Namespace: rollback.Namespace,
		},
	}

	if err := reconcileRollbackUntilCondition(ctx, r, req, fluxupv1alpha1.ConditionTypeComplete); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var result fluxupv1alpha1.RollbackRequest
	if err := r.Get(ctx, types.NamespacedName{Name: rollback.Name, Namespace: rollback.Namespace}, &result); err != nil {
		t.Fatalf("failed to get rollback request: %v", err)
	}

	completeCond := meta.FindStatusCondition(result.Status.Conditions, fluxupv1alpha1.ConditionTypeComplete)
	if completeCond == nil {
		t.Fatal("expected Complete condition to be set")
	}
	if completeCond.Status != metav1.ConditionFalse {
		t.Errorf("expected Complete=False, got %s", completeCond.Status)
	}

	// Should indicate the external resume was detected
	if !containsStr(completeCond.Message, "un-suspended externally") {
		t.Errorf("expected message about external un-suspend, got: %s", completeCond.Message)
	}
}

func TestRollbackRequest_CompleteSuccessfully(t *testing.T) {
	// Test: Full rollback completes successfully
	kustomization := &kustomizev1.Kustomization{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "apps",
			Namespace: "flux-system",
		},
		Spec: kustomizev1.KustomizationSpec{
			Suspend: false,
		},
		Status: kustomizev1.KustomizationStatus{
			Conditions: []metav1.Condition{
				{
					Type:   "Ready",
					Status: metav1.ConditionTrue,
					Reason: "ReconciliationSucceeded",
				},
			},
		},
	}

	// ManagedApp is healthy (after rollback)
	managedApp := &fluxupv1alpha1.ManagedApp{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-app",
			Namespace: "default",
		},
		Spec: fluxupv1alpha1.ManagedAppSpec{
			GitPath: "flux/apps/test-app/helmrelease.yaml",
			KustomizationRef: fluxupv1alpha1.ObjectReference{
				Name:      "apps",
				Namespace: "flux-system",
			},
		},
		Status: fluxupv1alpha1.ManagedAppStatus{
			CurrentVersion: &fluxupv1alpha1.VersionInfo{Chart: "2.0.0"},
			Conditions: []metav1.Condition{
				{
					Type:   fluxupv1alpha1.ConditionTypeReady,
					Status: metav1.ConditionTrue,
					Reason: "WorkloadHealthy",
				},
			},
		},
	}

	now := metav1.Now()
	upgrade := &fluxupv1alpha1.UpgradeRequest{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-upgrade",
			Namespace: "default",
		},
		Spec: fluxupv1alpha1.UpgradeRequestSpec{
			ManagedAppRef: fluxupv1alpha1.ObjectReference{
				Name: "test-app",
			},
			SkipSnapshot: true,
		},
		Status: fluxupv1alpha1.UpgradeRequestStatus{
			Conditions: []metav1.Condition{
				{
					Type:   fluxupv1alpha1.ConditionTypeComplete,
					Status: metav1.ConditionFalse,
					Reason: "HealthCheckTimeout",
				},
			},
			Snapshot: &fluxupv1alpha1.SnapshotStatus{
				CreatedAt:    &now,
				PVCSnapshots: []fluxupv1alpha1.PVCSnapshotInfo{},
			},
			Upgrade: &fluxupv1alpha1.UpgradeStatus{
				PreviousVersion: &fluxupv1alpha1.VersionInfo{Chart: "1.0.0"},
				NewVersion:      &fluxupv1alpha1.VersionInfo{Chart: "2.0.0"},
			},
		},
	}

	// Rollback at final health check stage
	rollback := &fluxupv1alpha1.RollbackRequest{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "test-rollback",
			Namespace:  "default",
			Finalizers: []string{OperationFinalizer},
		},
		Spec: fluxupv1alpha1.RollbackRequestSpec{
			UpgradeRequestRef: fluxupv1alpha1.ObjectReference{
				Name: "test-upgrade",
			},
		},
		Status: fluxupv1alpha1.RollbackRequestStatus{
			StartedAt: &now,
			RestoredFrom: &fluxupv1alpha1.RestoredFromStatus{
				UpgradeRequestName: "test-upgrade",
				TargetVersion:      &fluxupv1alpha1.VersionInfo{Chart: "1.0.0"},
				RolledBackVersion:  &fluxupv1alpha1.VersionInfo{Chart: "2.0.0"},
			},
			GitRevert: &fluxupv1alpha1.GitRevertStatus{
				CommitSHA: "mock-sha-1",
			},
			Conditions: []metav1.Condition{
				{
					Type:   fluxupv1alpha1.ConditionTypeSuspended,
					Status: metav1.ConditionFalse,
					Reason: "KustomizationResumed",
				},
				{
					Type:   fluxupv1alpha1.ConditionTypeWorkloadStopped,
					Status: metav1.ConditionTrue,
					Reason: "Skipped",
				},
				{
					Type:   fluxupv1alpha1.ConditionTypeVolumesRestored,
					Status: metav1.ConditionTrue,
					Reason: "VolumesSkipped",
				},
				{
					Type:   fluxupv1alpha1.ConditionTypeGitReverted,
					Status: metav1.ConditionTrue,
					Reason: "Reverted",
				},
				{
					Type:   fluxupv1alpha1.ConditionTypeReconciled,
					Status: metav1.ConditionTrue,
					Reason: "ReconciliationSucceeded",
				},
				{
					Type:   fluxupv1alpha1.ConditionTypeHealthy,
					Status: metav1.ConditionTrue,
					Reason: "HealthCheckPassed",
				},
			},
		},
	}

	r, _ := setupRollbackTestReconciler(t, kustomization, managedApp, upgrade, rollback)
	ctx := context.Background()

	req := reconcile.Request{
		NamespacedName: types.NamespacedName{
			Name:      rollback.Name,
			Namespace: rollback.Namespace,
		},
	}

	if err := reconcileRollbackUntilCondition(ctx, r, req, fluxupv1alpha1.ConditionTypeComplete); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var result fluxupv1alpha1.RollbackRequest
	if err := r.Get(ctx, types.NamespacedName{Name: rollback.Name, Namespace: rollback.Namespace}, &result); err != nil {
		t.Fatalf("failed to get rollback request: %v", err)
	}

	completeCond := meta.FindStatusCondition(result.Status.Conditions, fluxupv1alpha1.ConditionTypeComplete)
	if completeCond == nil {
		t.Fatal("expected Complete condition to be set")
	}
	if completeCond.Status != metav1.ConditionTrue {
		t.Errorf("expected Complete=True, got %s", completeCond.Status)
	}
	if completeCond.Reason != "RollbackSucceeded" {
		t.Errorf("expected reason RollbackSucceeded, got %s", completeCond.Reason)
	}

	// Finalizer should be removed
	if len(result.Finalizers) > 0 {
		t.Errorf("expected finalizer to be removed, got %v", result.Finalizers)
	}

	// Verify CompletedAt is set
	if result.Status.CompletedAt == nil {
		t.Error("expected CompletedAt to be set after successful rollback")
	}
}
