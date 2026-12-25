package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestSchedulerHTTPSubmitQueryAndRelease(t *testing.T) {
	scheduler := &Scheduler{gpus: []GPU{
		{id: "GPU-0", pciBusID: "00000000:18:00.0", model: "NVIDIA A100-PCIE-40GB", freeMiB: 24057},
		{id: "GPU-1", pciBusID: "00000000:3B:00.0", model: "NVIDIA A100-PCIE-40GB", freeMiB: 38378},
	}}
	handler := newSchedulerHandler(scheduler)

	// 1. 提交任务 A（32 GiB），应立即预留 GPU-1
	recA := httptest.NewRecorder()
	handler.ServeHTTP(recA, httptest.NewRequest(http.MethodPost, "/api/tasks",
		strings.NewReader(`{"id":"job-A","min_free_mib":32768,"required_model":"NVIDIA A100-PCIE-40GB"}`)))
	if recA.Code != http.StatusCreated {
		t.Fatalf("expected 201 for job-A, got %d: %s", recA.Code, recA.Body.String())
	}
	var taskA TaskRecord
	if err := json.Unmarshal(recA.Body.Bytes(), &taskA); err != nil {
		t.Fatal(err)
	}
	if taskA.Status != "Reserved" || taskA.AssignedGPU != "GPU-1" {
		t.Fatalf("expected job-A Reserved on GPU-1, got %+v", taskA)
	}

	// 2. 幂等校验：重复提交相同 ID job-A，应返回 200 和原记录
	recDup := httptest.NewRecorder()
	handler.ServeHTTP(recDup, httptest.NewRequest(http.MethodPost, "/api/tasks",
		strings.NewReader(`{"id":"job-A","min_free_mib":32768,"required_model":"NVIDIA A100-PCIE-40GB"}`)))
	if recDup.Code != http.StatusOK {
		t.Fatalf("expected 200 for duplicate job-A, got %d", recDup.Code)
	}

	// 3. 提交任务 B（32 GiB），GPU-1 已被占，应进入 Pending
	recB := httptest.NewRecorder()
	handler.ServeHTTP(recB, httptest.NewRequest(http.MethodPost, "/api/tasks",
		strings.NewReader(`{"id":"job-B","min_free_mib":32768,"required_model":"NVIDIA A100-PCIE-40GB"}`)))
	var taskB TaskRecord
	if err := json.Unmarshal(recB.Body.Bytes(), &taskB); err != nil {
		t.Fatal(err)
	}
	if taskB.Status != "Pending" || taskB.AssignedGPU != "" {
		t.Fatalf("expected job-B Pending, got %+v", taskB)
	}

	// 4. 查 GPU 台账，确认 GPU-1 状态为 Reserved 且 owner=job-A
	recGPUs := httptest.NewRecorder()
	handler.ServeHTTP(recGPUs, httptest.NewRequest(http.MethodGet, "/api/gpus", nil))
	var gpus []GPUView
	if err := json.Unmarshal(recGPUs.Body.Bytes(), &gpus); err != nil {
		t.Fatal(err)
	}
	if len(gpus) != 2 || gpus[1].Status != "Reserved" || gpus[1].Owner != "job-A" {
		t.Fatalf("unexpected GPU inventory: %+v", gpus)
	}

	// 5. 释放 job-A，应自动把 GPU-1 交给排队中的 job-B
	recRel := httptest.NewRecorder()
	handler.ServeHTTP(recRel, httptest.NewRequest(http.MethodPost, "/api/tasks/job-A/release", nil))
	if recRel.Code != http.StatusOK {
		t.Fatalf("expected 200 on release, got %d: %s", recRel.Code, recRel.Body.String())
	}

	// 6. 查单任务 job-B，确认已变为 Reserved 且拿到 GPU-1
	recGetB := httptest.NewRecorder()
	handler.ServeHTTP(recGetB, httptest.NewRequest(http.MethodGet, "/api/tasks/job-B", nil))
	if err := json.Unmarshal(recGetB.Body.Bytes(), &taskB); err != nil {
		t.Fatal(err)
	}
	if taskB.Status != "Reserved" || taskB.AssignedGPU != "GPU-1" {
		t.Fatalf("expected job-B promoted to Reserved on GPU-1, got %+v", taskB)
	}
}
