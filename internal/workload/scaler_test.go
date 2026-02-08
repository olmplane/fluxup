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

package workload

import (
	"context"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestScaleDown_Deployment(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = appsv1.AddToScheme(scheme)

	replicas := int32(3)
	deploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-deploy",
			Namespace: "default",
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
		},
	}

	client := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(deploy).
		Build()

	scaler := NewScaler(client)
	ctx := context.Background()

	info, err := scaler.ScaleDown(ctx, KindDeployment, "test-deploy", "default")
	if err != nil {
		t.Fatalf("ScaleDown failed: %v", err)
	}

	if info.OriginalReplicas != 3 {
		t.Errorf("expected original replicas 3, got %d", info.OriginalReplicas)
	}

	if info.Kind != KindDeployment {
		t.Errorf("expected kind %s, got %s", KindDeployment, info.Kind)
	}

	// Verify the deployment was scaled
	currentReplicas, err := scaler.GetCurrentReplicas(ctx, KindDeployment, "test-deploy", "default")
	if err != nil {
		t.Fatalf("GetCurrentReplicas failed: %v", err)
	}

	if currentReplicas != 0 {
		t.Errorf("expected current replicas 0, got %d", currentReplicas)
	}
}

func TestScaleDown_StatefulSet(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = appsv1.AddToScheme(scheme)

	replicas := int32(2)
	sts := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-sts",
			Namespace: "default",
		},
		Spec: appsv1.StatefulSetSpec{
			Replicas: &replicas,
		},
	}

	client := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(sts).
		Build()

	scaler := NewScaler(client)
	ctx := context.Background()

	info, err := scaler.ScaleDown(ctx, KindStatefulSet, "test-sts", "default")
	if err != nil {
		t.Fatalf("ScaleDown failed: %v", err)
	}

	if info.OriginalReplicas != 2 {
		t.Errorf("expected original replicas 2, got %d", info.OriginalReplicas)
	}

	if info.Kind != KindStatefulSet {
		t.Errorf("expected kind %s, got %s", KindStatefulSet, info.Kind)
	}
}

func TestScaleUp_Deployment(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = appsv1.AddToScheme(scheme)

	replicas := int32(0)
	deploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-deploy",
			Namespace: "default",
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
		},
	}

	client := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(deploy).
		Build()

	scaler := NewScaler(client)
	ctx := context.Background()

	err := scaler.ScaleUp(ctx, KindDeployment, "test-deploy", "default", 3)
	if err != nil {
		t.Fatalf("ScaleUp failed: %v", err)
	}

	currentReplicas, err := scaler.GetCurrentReplicas(ctx, KindDeployment, "test-deploy", "default")
	if err != nil {
		t.Fatalf("GetCurrentReplicas failed: %v", err)
	}

	if currentReplicas != 3 {
		t.Errorf("expected current replicas 3, got %d", currentReplicas)
	}
}

func TestScaleDown_UnsupportedKind(t *testing.T) {
	scheme := runtime.NewScheme()
	client := fake.NewClientBuilder().WithScheme(scheme).Build()

	scaler := NewScaler(client)
	ctx := context.Background()

	_, err := scaler.ScaleDown(ctx, "DaemonSet", "test", "default")
	if err == nil {
		t.Error("expected error for unsupported kind, got nil")
	}
}

func TestScaleDown_AlreadyAtZero(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = appsv1.AddToScheme(scheme)

	replicas := int32(0)
	deploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-deploy",
			Namespace: "default",
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
		},
	}

	client := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(deploy).
		Build()

	scaler := NewScaler(client)
	ctx := context.Background()

	info, err := scaler.ScaleDown(ctx, KindDeployment, "test-deploy", "default")
	if err != nil {
		t.Fatalf("ScaleDown failed: %v", err)
	}

	// Should still return correct info even if already at 0
	if info.OriginalReplicas != 0 {
		t.Errorf("expected original replicas 0, got %d", info.OriginalReplicas)
	}
}

func TestIsScaledDown_DeploymentScaledDown(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = appsv1.AddToScheme(scheme)
	_ = corev1.AddToScheme(scheme)

	replicas := int32(0)
	deploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-deploy",
			Namespace: "default",
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{
				MatchLabels: map[string]string{"app": "test"},
			},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "test"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "img"}}},
			},
		},
		Status: appsv1.DeploymentStatus{
			ReadyReplicas: 0,
		},
	}

	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(deploy).Build()
	scaler := NewScaler(c)

	down, err := scaler.IsScaledDown(context.Background(), KindDeployment, "test-deploy", "default")
	if err != nil {
		t.Fatalf("IsScaledDown failed: %v", err)
	}
	if !down {
		t.Error("expected IsScaledDown=true for deployment with 0 replicas and no pods")
	}
}

func TestIsScaledDown_DeploymentRunning(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = appsv1.AddToScheme(scheme)
	_ = corev1.AddToScheme(scheme)

	replicas := int32(1)
	deploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-deploy",
			Namespace: "default",
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{
				MatchLabels: map[string]string{"app": "test"},
			},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "test"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "img"}}},
			},
		},
		Status: appsv1.DeploymentStatus{
			ReadyReplicas: 1,
		},
	}

	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(deploy).Build()
	scaler := NewScaler(c)

	down, err := scaler.IsScaledDown(context.Background(), KindDeployment, "test-deploy", "default")
	if err != nil {
		t.Fatalf("IsScaledDown failed: %v", err)
	}
	if down {
		t.Error("expected IsScaledDown=false for deployment with 1 ready replica")
	}
}

func TestIsScaledDown_StatefulSetScaledDown(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = appsv1.AddToScheme(scheme)
	_ = corev1.AddToScheme(scheme)

	replicas := int32(0)
	sts := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-sts",
			Namespace: "default",
		},
		Spec: appsv1.StatefulSetSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{
				MatchLabels: map[string]string{"app": "test"},
			},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "test"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "img"}}},
			},
		},
		Status: appsv1.StatefulSetStatus{
			ReadyReplicas: 0,
		},
	}

	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(sts).Build()
	scaler := NewScaler(c)

	down, err := scaler.IsScaledDown(context.Background(), KindStatefulSet, "test-sts", "default")
	if err != nil {
		t.Fatalf("IsScaledDown failed: %v", err)
	}
	if !down {
		t.Error("expected IsScaledDown=true for statefulset with 0 replicas and no pods")
	}
}

func TestIsScaledDown_PodsStillTerminating(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = appsv1.AddToScheme(scheme)
	_ = corev1.AddToScheme(scheme)

	replicas := int32(0)
	deploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-deploy",
			Namespace: "default",
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{
				MatchLabels: map[string]string{"app": "test"},
			},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "test"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "img"}}},
			},
		},
		Status: appsv1.DeploymentStatus{
			ReadyReplicas: 0,
		},
	}

	// A pod still exists (terminating) with matching labels
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-deploy-abc",
			Namespace: "default",
			Labels:    map[string]string{"app": "test"},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "c", Image: "img"}},
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
		},
	}

	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(deploy, pod).Build()
	scaler := NewScaler(c)

	down, err := scaler.IsScaledDown(context.Background(), KindDeployment, "test-deploy", "default")
	if err != nil {
		t.Fatalf("IsScaledDown failed: %v", err)
	}
	if down {
		t.Error("expected IsScaledDown=false when pods still exist (terminating)")
	}
}

func TestIsScaledDown_UnsupportedKind(t *testing.T) {
	scheme := runtime.NewScheme()
	c := fake.NewClientBuilder().WithScheme(scheme).Build()
	scaler := NewScaler(c)

	_, err := scaler.IsScaledDown(context.Background(), "DaemonSet", "test", "default")
	if err == nil {
		t.Error("expected error for unsupported kind")
	}
}

func TestGetCurrentReplicas_DeploymentNilReplicas(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = appsv1.AddToScheme(scheme)

	deploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-deploy",
			Namespace: "default",
		},
		Spec: appsv1.DeploymentSpec{
			// Replicas is nil — default should be 1
		},
	}

	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(deploy).Build()
	scaler := NewScaler(c)

	replicas, err := scaler.GetCurrentReplicas(context.Background(), KindDeployment, "test-deploy", "default")
	if err != nil {
		t.Fatalf("GetCurrentReplicas failed: %v", err)
	}
	if replicas != 1 {
		t.Errorf("expected default replicas 1 for nil spec, got %d", replicas)
	}
}

func TestGetCurrentReplicas_StatefulSetNilReplicas(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = appsv1.AddToScheme(scheme)

	sts := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-sts",
			Namespace: "default",
		},
		Spec: appsv1.StatefulSetSpec{
			// Replicas is nil — default should be 1
		},
	}

	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(sts).Build()
	scaler := NewScaler(c)

	replicas, err := scaler.GetCurrentReplicas(context.Background(), KindStatefulSet, "test-sts", "default")
	if err != nil {
		t.Fatalf("GetCurrentReplicas failed: %v", err)
	}
	if replicas != 1 {
		t.Errorf("expected default replicas 1 for nil spec, got %d", replicas)
	}
}

func TestGetCurrentReplicas_NotFound(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = appsv1.AddToScheme(scheme)

	c := fake.NewClientBuilder().WithScheme(scheme).Build()
	scaler := NewScaler(c)

	_, err := scaler.GetCurrentReplicas(context.Background(), KindDeployment, "nonexistent", "default")
	if err == nil {
		t.Error("expected error for nonexistent deployment")
	}
}

func TestGetCurrentReplicas_UnsupportedKind(t *testing.T) {
	scheme := runtime.NewScheme()
	c := fake.NewClientBuilder().WithScheme(scheme).Build()
	scaler := NewScaler(c)

	_, err := scaler.GetCurrentReplicas(context.Background(), "DaemonSet", "test", "default")
	if err == nil {
		t.Error("expected error for unsupported kind")
	}
}

func TestScaleUp_StatefulSet(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = appsv1.AddToScheme(scheme)

	replicas := int32(0)
	sts := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-sts",
			Namespace: "default",
		},
		Spec: appsv1.StatefulSetSpec{
			Replicas: &replicas,
		},
	}

	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(sts).Build()
	scaler := NewScaler(c)

	err := scaler.ScaleUp(context.Background(), KindStatefulSet, "test-sts", "default", 2)
	if err != nil {
		t.Fatalf("ScaleUp failed: %v", err)
	}

	current, err := scaler.GetCurrentReplicas(context.Background(), KindStatefulSet, "test-sts", "default")
	if err != nil {
		t.Fatalf("GetCurrentReplicas failed: %v", err)
	}
	if current != 2 {
		t.Errorf("expected replicas 2, got %d", current)
	}
}

func TestScaleUp_UnsupportedKind(t *testing.T) {
	scheme := runtime.NewScheme()
	c := fake.NewClientBuilder().WithScheme(scheme).Build()
	scaler := NewScaler(c)

	err := scaler.ScaleUp(context.Background(), "DaemonSet", "test", "default", 1)
	if err == nil {
		t.Error("expected error for unsupported kind")
	}
}

func TestWaitForScaleDown_AlreadyScaledDown(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = appsv1.AddToScheme(scheme)
	_ = corev1.AddToScheme(scheme)

	replicas := int32(0)
	deploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-deploy",
			Namespace: "default",
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{
				MatchLabels: map[string]string{"app": "test"},
			},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "test"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "img"}}},
			},
		},
		Status: appsv1.DeploymentStatus{
			ReadyReplicas: 0,
		},
	}

	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(deploy).Build()
	scaler := NewScaler(c)

	// Should return immediately since already scaled down with no pods
	err := scaler.WaitForScaleDown(context.Background(), KindDeployment, "test-deploy", "default", 10*time.Second)
	if err != nil {
		t.Fatalf("WaitForScaleDown failed: %v", err)
	}
}

func TestWaitForScaleDown_Timeout(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = appsv1.AddToScheme(scheme)
	_ = corev1.AddToScheme(scheme)

	replicas := int32(0)
	deploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-deploy",
			Namespace: "default",
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{
				MatchLabels: map[string]string{"app": "test"},
			},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "test"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "img"}}},
			},
		},
		Status: appsv1.DeploymentStatus{
			ReadyReplicas: 0,
		},
	}

	// A pod still exists, preventing scale-down from completing
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-deploy-abc",
			Namespace: "default",
			Labels:    map[string]string{"app": "test"},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "c", Image: "img"}},
		},
	}

	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(deploy, pod).Build()
	scaler := NewScaler(c)

	// Use a very short timeout so the test doesn't wait long
	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()

	err := scaler.WaitForScaleDown(ctx, KindDeployment, "test-deploy", "default", 1*time.Second)
	if err == nil {
		t.Fatal("expected timeout error from WaitForScaleDown")
	}
}

func TestWaitForScaleDown_ContextCancelled(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = appsv1.AddToScheme(scheme)
	_ = corev1.AddToScheme(scheme)

	replicas := int32(1)
	deploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-deploy",
			Namespace: "default",
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{
				MatchLabels: map[string]string{"app": "test"},
			},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "test"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "img"}}},
			},
		},
		Status: appsv1.DeploymentStatus{
			ReadyReplicas: 1,
		},
	}

	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(deploy).Build()
	scaler := NewScaler(c)

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // Cancel immediately

	err := scaler.WaitForScaleDown(ctx, KindDeployment, "test-deploy", "default", 30*time.Second)
	if err == nil {
		t.Fatal("expected context cancelled error")
	}
}

func TestWaitForScaleUp_AlreadyScaledUp(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = appsv1.AddToScheme(scheme)

	replicas := int32(3)
	deploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-deploy",
			Namespace: "default",
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
		},
		Status: appsv1.DeploymentStatus{
			ReadyReplicas: 3,
		},
	}

	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(deploy).Build()
	scaler := NewScaler(c)

	err := scaler.WaitForScaleUp(context.Background(), KindDeployment, "test-deploy", "default", 3, 10*time.Second)
	if err != nil {
		t.Fatalf("WaitForScaleUp failed: %v", err)
	}
}

func TestWaitForScaleUp_Timeout(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = appsv1.AddToScheme(scheme)

	replicas := int32(3)
	deploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-deploy",
			Namespace: "default",
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
		},
		Status: appsv1.DeploymentStatus{
			ReadyReplicas: 0, // Not yet ready
		},
	}

	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(deploy).Build()
	scaler := NewScaler(c)

	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()

	err := scaler.WaitForScaleUp(ctx, KindDeployment, "test-deploy", "default", 3, 1*time.Second)
	if err == nil {
		t.Fatal("expected timeout error from WaitForScaleUp")
	}
}

func TestWaitForScaleUp_StatefulSet(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = appsv1.AddToScheme(scheme)

	replicas := int32(2)
	sts := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-sts",
			Namespace: "default",
		},
		Spec: appsv1.StatefulSetSpec{
			Replicas: &replicas,
		},
		Status: appsv1.StatefulSetStatus{
			ReadyReplicas: 2,
		},
	}

	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(sts).Build()
	scaler := NewScaler(c)

	err := scaler.WaitForScaleUp(context.Background(), KindStatefulSet, "test-sts", "default", 2, 10*time.Second)
	if err != nil {
		t.Fatalf("WaitForScaleUp failed: %v", err)
	}
}

func TestWaitForScaleDown_StatefulSet(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = appsv1.AddToScheme(scheme)
	_ = corev1.AddToScheme(scheme)

	replicas := int32(0)
	sts := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-sts",
			Namespace: "default",
		},
		Spec: appsv1.StatefulSetSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{
				MatchLabels: map[string]string{"app": "test"},
			},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "test"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "img"}}},
			},
		},
		Status: appsv1.StatefulSetStatus{
			ReadyReplicas: 0,
		},
	}

	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(sts).Build()
	scaler := NewScaler(c)

	err := scaler.WaitForScaleDown(context.Background(), KindStatefulSet, "test-sts", "default", 10*time.Second)
	if err != nil {
		t.Fatalf("WaitForScaleDown failed: %v", err)
	}
}
