package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"
)

type GPUView struct {
	UUID     string `json:"uuid"`
	PCIBusID string `json:"pci_bus_id"`
	Model    string `json:"model"`
	FreeMiB  int    `json:"free_mib"`
	Owner    string `json:"owner"`
	Status   string `json:"status"`
}

type TaskRecord struct {
	ID            string `json:"id"`
	MinFreeMiB    int    `json:"min_free_mib"`
	RequiredModel string `json:"required_model,omitempty"`
	Status        string `json:"status"`
	AssignedGPU   string `json:"assigned_gpu,omitempty"`
	ModelUID      string `json:"model_uid,omitempty"`
	Reason        string `json:"reason,omitempty"`
	UpdatedAt     string `json:"updated_at"`
}

type submitTaskRequest struct {
	ID                  string  `json:"id"`
	MinFreeMiB          int     `json:"min_free_mib"`
	RequiredModel       string  `json:"required_model"`
	ModelName           string  `json:"model_name"`
	ModelEngine         string  `json:"model_engine"`
	ModelFormat         string `json:"model_format"`
	ModelSizeInBillions string `json:"model_size_in_billions"`
	Quantization        string `json:"quantization"`
}

type schedulerAPI struct {
	scheduler *Scheduler
	executor  Executor
	mu        sync.Mutex
	tasks     map[string]*TaskRecord
}

func newSchedulerHandler(scheduler *Scheduler, executor ...Executor) http.Handler {
	var exec Executor
	if len(executor) > 0 {
		exec = executor[0]
	}
	api := &schedulerAPI{
		scheduler: scheduler,
		executor:  exec,
		tasks:     make(map[string]*TaskRecord),
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/gpus", api.handleListGPUs)
	mux.HandleFunc("POST /api/tasks", api.handleSubmitTask)
	mux.HandleFunc("GET /api/tasks", api.handleListTasks)
	mux.HandleFunc("GET /api/tasks/{id}", api.handleGetTask)
	mux.HandleFunc("POST /api/tasks/{id}/release", api.handleReleaseTask)
	return mux
}

func (a *schedulerAPI) handleListGPUs(w http.ResponseWriter, _ *http.Request) {
	a.scheduler.mu.Lock()
	views := make([]GPUView, 0, len(a.scheduler.gpus))
	for _, g := range a.scheduler.gpus {
		status := "Idle"
		if g.owner != "" {
			status = "Reserved"
		}
		views = append(views, GPUView{
			UUID:     g.id,
			PCIBusID: g.pciBusID,
			Model:    g.model,
			FreeMiB:  g.freeMiB,
			Owner:    g.owner,
			Status:   status,
		})
	}
	a.scheduler.mu.Unlock()

	writeJSON(w, http.StatusOK, views)
}

func (a *schedulerAPI) handleSubmitTask(w http.ResponseWriter, r *http.Request) {
	var req submitTaskRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON body"})
		return
	}
	req.ID = strings.TrimSpace(req.ID)
	req.RequiredModel = strings.TrimSpace(req.RequiredModel)
	if req.ID == "" || req.MinFreeMiB <= 0 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "id and positive min_free_mib are required"})
		return
	}

	a.mu.Lock()
	// 幂等保护：相同任务 ID 重复提交时直接返回已有记录，不重复占卡
	if existing, ok := a.tasks[req.ID]; ok {
		cp := *existing
		a.mu.Unlock()
		writeJSON(w, http.StatusOK, cp)
		return
	}

	gpuID, reserved := a.scheduler.submit(Task{
		id:            req.ID,
		minFreeMiB:    req.MinFreeMiB,
		requiredModel: req.RequiredModel,
	})
	record := &TaskRecord{
		ID:            req.ID,
		MinFreeMiB:    req.MinFreeMiB,
		RequiredModel: req.RequiredModel,
		UpdatedAt:     time.Now().UTC().Format(time.RFC3339),
	}
	if reserved {
		record.Status = "Reserved"
		record.AssignedGPU = gpuID
	} else {
		record.Status = "Pending"
		record.Reason = "no matching idle GPU available; queued"
	}
	a.tasks[req.ID] = record
	a.mu.Unlock()

	// 若未配置真实执行器，或未指定模型名，或当前处于排队态，直接返回预留/排队结果
	if !reserved || a.executor == nil || strings.TrimSpace(req.ModelName) == "" {
		writeJSON(w, http.StatusCreated, *record)
		return
	}

	spec := ModelLaunchSpec{
		ModelUID:            "sched-" + req.ID,
		ModelName:           strings.TrimSpace(req.ModelName),
		ModelEngine:         strings.TrimSpace(req.ModelEngine),
		ModelFormat:         strings.TrimSpace(req.ModelFormat),
		ModelSizeInBillions: strings.TrimSpace(req.ModelSizeInBillions),
		Quantization:        strings.TrimSpace(req.Quantization),
		GPUIdx:              mapUUIDToXinferenceGPUIdx(gpuID), // 按调度器选中的物理卡 UUID 映射成 Xinference 的 gpu_idx
	}

	modelUID, launchErr := a.executor.Launch(r.Context(), spec)
	if launchErr == nil {
		a.mu.Lock()
		record.Status = "Running"
		record.ModelUID = modelUID
		record.UpdatedAt = time.Now().UTC().Format(time.RFC3339)
		cp := *record
		a.mu.Unlock()
		writeJSON(w, http.StatusCreated, cp)
		return
	}

	// 启动失败或超时状态未知时：先对账，确认远端实例已停止后再释放 GPU 预留
	reconcileErr := a.reconcileBeforeRelease(spec.ModelUID, launchErr)
	a.mu.Lock()
	if reconcileErr != nil {
		record.Status = "Failed"
		record.Reason = "launch failed and reconcile uncertain (GPU held): " + reconcileErr.Error()
		record.UpdatedAt = time.Now().UTC().Format(time.RFC3339)
		cp := *record
		a.mu.Unlock()
		writeJSON(w, http.StatusBadGateway, cp)
		return
	}
	nextID, nextGPU, assigned := a.scheduler.release(req.ID)
	now := time.Now().UTC().Format(time.RFC3339)
	record.Status = "Failed"
	record.AssignedGPU = ""
	record.Reason = "launch failed (GPU released): " + launchErr.Error()
	record.UpdatedAt = now
	if assigned {
		if nextTask, exists := a.tasks[nextID]; exists {
			nextTask.Status = "Reserved"
			nextTask.AssignedGPU = nextGPU
			nextTask.Reason = ""
			nextTask.UpdatedAt = now
		}
	}
	cp := *record
	a.mu.Unlock()
	writeJSON(w, http.StatusBadGateway, cp)
}

func (a *schedulerAPI) reconcileBeforeRelease(modelUID string, launchErr error) error {
	// 超时或网络不确定时，先查 /v1/models 核对实例是否其实启动起来了
	if !errors.Is(launchErr, context.DeadlineExceeded) && !strings.Contains(strings.ToLower(launchErr.Error()), "timeout") {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	exists, err := a.executor.Exists(ctx, modelUID)
	if err != nil {
		return err
	}
	if exists {
		return a.executor.Terminate(ctx, modelUID)
	}
	return nil
}

func (a *schedulerAPI) handleListTasks(w http.ResponseWriter, _ *http.Request) {
	a.mu.Lock()
	list := make([]*TaskRecord, 0, len(a.tasks))
	for _, t := range a.tasks {
		cp := *t
		list = append(list, &cp)
	}
	a.mu.Unlock()

	sort.Slice(list, func(i, j int) bool { return list[i].ID < list[j].ID })
	writeJSON(w, http.StatusOK, list)
}

func (a *schedulerAPI) handleGetTask(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	a.mu.Lock()
	t, ok := a.tasks[id]
	var cp TaskRecord
	if ok {
		cp = *t
	}
	a.mu.Unlock()

	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "task not found"})
		return
	}
	writeJSON(w, http.StatusOK, cp)
}

func (a *schedulerAPI) handleReleaseTask(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	a.mu.Lock()
	t, ok := a.tasks[id]
	if !ok {
		a.mu.Unlock()
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "task not found"})
		return
	}
	modelUID := t.ModelUID
	a.mu.Unlock()

	// 如果任务在真机上拉起了模型，必须先确认模型销毁成功，再释放 GPU 预留
	if modelUID != "" && a.executor != nil {
		if err := a.executor.Terminate(r.Context(), modelUID); err != nil {
			writeJSON(w, http.StatusBadGateway, map[string]string{
				"error": "terminate model failed; GPU reservation kept: " + err.Error(),
			})
			return
		}
	}

	a.mu.Lock()
	defer a.mu.Unlock()

	nextID, gpuID, assigned := a.scheduler.release(id)
	now := time.Now().UTC().Format(time.RFC3339)
	t.Status = "Released"
	t.AssignedGPU = ""
	t.ModelUID = ""
	t.Reason = "released by request"
	t.UpdatedAt = now

	var promoted *TaskRecord
	if assigned {
		if nextTask, exists := a.tasks[nextID]; exists {
			nextTask.Status = "Reserved"
			nextTask.AssignedGPU = gpuID
			nextTask.Reason = ""
			nextTask.UpdatedAt = now
			cp := *nextTask
			promoted = &cp
		}
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"released": *t,
		"promoted": promoted,
	})
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func mapUUIDToXinferenceGPUIdx(gpuUUID string) []int {
	if strings.HasSuffix(gpuUUID, "dc81") {
		return []int{1} // 物理 GPU 1（UUID 尾号 dc81）在 Xinference Worker 里暴露的编号是 [1]
	}
	return []int{0}
}
