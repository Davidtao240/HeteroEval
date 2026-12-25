package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

type fakeExecutor struct {
	launchErr    error
	terminateErr error
	exists       bool
	launched     []ModelLaunchSpec
	terminated   []string
	existsCalls  int
}

func (f *fakeExecutor) Launch(_ context.Context, spec ModelLaunchSpec) (string, error) {
	f.launched = append(f.launched, spec)
	if f.launchErr != nil {
		return "", f.launchErr
	}
	f.exists = true
	return spec.ModelUID, nil
}

func (f *fakeExecutor) Terminate(_ context.Context, modelUID string) error {
	f.terminated = append(f.terminated, modelUID)
	if f.terminateErr != nil {
		return f.terminateErr
	}
	f.exists = false
	return nil
}

func (f *fakeExecutor) Exists(_ context.Context, _ string) (bool, error) {
	f.existsCalls++
	return f.exists, nil
}

func TestExecutorLaunchRunningAndTerminateRelease(t *testing.T) {
	scheduler := &Scheduler{gpus: []GPU{
		{id: "GPU-1", model: "NVIDIA A100-PCIE-40GB", freeMiB: 38378},
	}}
	exec := &fakeExecutor{}
	handler := newSchedulerHandler(scheduler, exec)

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/tasks",
		strings.NewReader(`{"id":"qwen-1","min_free_mib":32768,"required_model":"NVIDIA A100-PCIE-40GB","model_name":"qwen2.5-instruct"}`)))
	if rec.Code != http.StatusCreated {
		t.Fatalf("expected 201, got %d: %s", rec.Code, rec.Body.String())
	}
	var task TaskRecord
	_ = json.Unmarshal(rec.Body.Bytes(), &task)
	if task.Status != "Running" || task.ModelUID != "sched-qwen-1" || task.AssignedGPU != "GPU-1" {
		t.Fatalf("expected Running with sched-qwen-1 on GPU-1, got %+v", task)
	}

	// 释放时必须先销毁模型，再把 GPU 恢复为空闲
	rel := httptest.NewRecorder()
	handler.ServeHTTP(rel, httptest.NewRequest(http.MethodPost, "/api/tasks/qwen-1/release", nil))
	if rel.Code != http.StatusOK || len(exec.terminated) != 1 || exec.terminated[0] != "sched-qwen-1" {
		t.Fatalf("expected terminate called once, code=%d terminated=%v", rel.Code, exec.terminated)
	}
	if scheduler.gpus[0].owner != "" {
		t.Fatalf("expected GPU-1 owner cleared, got %q", scheduler.gpus[0].owner)
	}
}

func TestExecutorLaunchTimeoutReconcilesAndReclaimsGPU(t *testing.T) {
	scheduler := &Scheduler{gpus: []GPU{
		{id: "GPU-1", model: "NVIDIA A100-PCIE-40GB", freeMiB: 38378},
	}}
	// 模拟启动超时，但远端其实已经起了实例（exists=true）
	exec := &fakeExecutor{
		launchErr: context.DeadlineExceeded,
		exists:    true,
	}
	handler := newSchedulerHandler(scheduler, exec)

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/tasks",
		strings.NewReader(`{"id":"qwen-timeout","min_free_mib":32768,"model_name":"qwen2.5-instruct"}`)))
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("expected 502 on launch timeout, got %d: %s", rec.Code, rec.Body.String())
	}
	if exec.existsCalls != 1 || len(exec.terminated) != 1 {
		t.Fatalf("expected reconcile Exists + Terminate before releasing GPU, existsCalls=%d terminated=%v",
			exec.existsCalls, exec.terminated)
	}
	if scheduler.gpus[0].owner != "" {
		t.Fatalf("expected GPU-1 reclaimed after reconcile+terminate, got owner=%q", scheduler.gpus[0].owner)
	}
}

func TestExecutorLaunchExplicitFailureReclaimsGPU(t *testing.T) {
	scheduler := &Scheduler{gpus: []GPU{
		{id: "GPU-1", model: "NVIDIA A100-PCIE-40GB", freeMiB: 38378},
	}}
	exec := &fakeExecutor{launchErr: errors.New("model not found")}
	handler := newSchedulerHandler(scheduler, exec)

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/tasks",
		strings.NewReader(`{"id":"qwen-bad","min_free_mib":32768,"model_name":"bad-model"}`)))
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("expected 502, got %d", rec.Code)
	}
	if scheduler.gpus[0].owner != "" {
		t.Fatalf("expected GPU-1 released immediately on explicit failure, got owner=%q", scheduler.gpus[0].owner)
	}
}
