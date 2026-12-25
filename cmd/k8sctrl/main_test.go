package main

import (
	"context"
	"testing"
)

type fakeKubeClient struct {
	pods        map[string]PodSummary
	createCalls int
	deleteCalls int
}

func newFakeKubeClient() *fakeKubeClient {
	return &fakeKubeClient{pods: make(map[string]PodSummary)}
}

func (f *fakeKubeClient) ListTaskPods(_ context.Context, _, _ string) ([]PodSummary, error) {
	out := make([]PodSummary, 0, len(f.pods))
	for _, p := range f.pods {
		out = append(out, p)
	}
	return out, nil
}

func (f *fakeKubeClient) EnsurePod(_ context.Context, _, _, podName, _ string) error {
	f.createCalls++
	f.pods[podName] = PodSummary{Name: podName, Phase: "Running"}
	return nil
}

func (f *fakeKubeClient) DeletePod(_ context.Context, _, podName string) error {
	f.deleteCalls++
	delete(f.pods, podName)
	return nil
}

func TestControllerIdempotentReconcileAndSelfHealing(t *testing.T) {
	fake := newFakeKubeClient()
	ctrl := NewController(ModelTaskSpec{
		Name:            "qwen-task",
		Namespace:       "hetero-ai-ctrl-lab",
		Image:           "hetero-ai-gateway:lab-drain",
		DesiredReplicas: 2,
	}, fake, nil)

	// 1. 首次 Reconcile：应创建 2 个期望 Pod 并收敛到 Ready
	st, err := ctrl.Reconcile(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if st.Phase != "Ready" || st.ReadyReplicas != 2 || fake.createCalls != 2 {
		t.Fatalf("expected Ready 2/2 with 2 creates, got %+v createCalls=%d", st, fake.createCalls)
	}

	// 2. 幂等性验证：连续再调 3 次 Reconcile，不能重复创建任何 Pod
	for i := 0; i < 3; i++ {
		st, err = ctrl.Reconcile(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if st.LastAction != "noop (in sync)" || fake.createCalls != 2 {
			t.Fatalf("reconcile %d should be idempotent noop, got action=%q createCalls=%d",
				i+2, st.LastAction, fake.createCalls)
		}
	}

	// 3. 故障自愈验证：外部删掉 qwen-task-1，下一次 Reconcile 必须自动把它补建回来
	delete(fake.pods, "qwen-task-1")
	st, err = ctrl.Reconcile(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if st.Phase != "Ready" || st.ReadyReplicas != 2 || fake.createCalls != 3 || st.LastAction != "created:qwen-task-1" {
		t.Fatalf("expected self-heal recreated qwen-task-1, got %+v createCalls=%d", st, fake.createCalls)
	}
}
