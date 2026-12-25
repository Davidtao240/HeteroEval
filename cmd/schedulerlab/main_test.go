package main

import (
	"errors"
	"testing"
)

func TestFailedTaskReleasesGPUToQueueHead(t *testing.T) {
	scheduler := &Scheduler{gpus: []GPU{
		{id: "GPU 0", freeMiB: 24057},
		{id: "GPU 1", freeMiB: 38378},
	}}
	const requiredMiB = 32 * 1024

	if gpu, ok := scheduler.submit(Task{id: "A", minFreeMiB: requiredMiB}); !ok || gpu != "GPU 1" {
		t.Fatalf("任务 A 应预留 GPU 1，实际分配 %q，成功=%t", gpu, ok)
	}

	for _, id := range []string{"B", "C"} {
		if gpu, ok := scheduler.submit(Task{id: id, minFreeMiB: requiredMiB}); ok {
			t.Fatalf("任务 %s 应进入队列，实际分配 %q", id, gpu)
		}
	}

	loadErr := errors.New("模拟模型加载失败")
	next, gpu, assigned, err := scheduler.run("A", func() error {
		return loadErr
	})
	if !errors.Is(err, loadErr) {
		t.Fatalf("应返回任务 A 的加载错误，实际得到 %v", err)
	}
	if !assigned || next != "B" || gpu != "GPU 1" {
		t.Fatalf("A 失败后应把 GPU 1 分给 B，实际任务=%q，GPU=%q，已分配=%t",
			next, gpu, assigned)
	}

	next, gpu, assigned = scheduler.release("B")
	if !assigned || next != "C" || gpu != "GPU 1" {
		t.Fatalf("B 释放后应把 GPU 1 分给 C，实际任务=%q，GPU=%q，已分配=%t",
			next, gpu, assigned)
	}
}
func TestSubmitFiltersGPUModel(t *testing.T) {
	scheduler := &Scheduler{gpus: []GPU{
		{id: "titan", model: "NVIDIA TITAN RTX", freeMiB: 7646},
		{id: "a100", model: "NVIDIA A100-PCIE-40GB", freeMiB: 24057},
	}}

	gpu, ok := scheduler.submit(Task{
		id:            "A",
		minFreeMiB:    4 * 1024,
		requiredModel: "NVIDIA A100-PCIE-40GB",
	})
	if !ok || gpu != "a100" {
		t.Fatalf("预期跳过 TITAN RTX 并分配 A100，实际 GPU=%q，成功=%t", gpu, ok)
	}
}

func TestSmallTaskPreservesGPUForLargeTask(t *testing.T) {
	scheduler := &Scheduler{gpus: []GPU{
		{id: "GPU 1", model: "NVIDIA A100-PCIE-40GB", freeMiB: 38378},
		{id: "GPU 0", model: "NVIDIA A100-PCIE-40GB", freeMiB: 24057},
	}}

	small := Task{id: "small", minFreeMiB: 4 * 1024, requiredModel: "NVIDIA A100-PCIE-40GB"}
	if gpu, ok := scheduler.submit(small); !ok || gpu != "GPU 0" {
		t.Fatalf("小任务应分配 GPU 0，实际 GPU=%q，成功=%t", gpu, ok)
	}

	large := Task{id: "large", minFreeMiB: 32 * 1024, requiredModel: "NVIDIA A100-PCIE-40GB"}
	if gpu, ok := scheduler.submit(large); !ok || gpu != "GPU 1" {
		t.Fatalf("大任务应分配 GPU 1，实际 GPU=%q，成功=%t", gpu, ok)
	}
}

func TestSmallTaskCanUseIdleGPUWhileLargeTaskWaits(t *testing.T) {
	scheduler := &Scheduler{gpus: []GPU{
		{id: "GPU 0", freeMiB: 24057},
		{id: "GPU 1", freeMiB: 38378},
	}}

	if gpu, ok := scheduler.submit(Task{id: "A", minFreeMiB: 32 * 1024}); !ok || gpu != "GPU 1" {
		t.Fatalf("A 应预留 GPU 1，实际 GPU=%q，成功=%t", gpu, ok)
	}
	if gpu, ok := scheduler.submit(Task{id: "B", minFreeMiB: 32 * 1024}); ok {
		t.Fatalf("B 应进入队列，实际分配 %q", gpu)
	}
	if gpu, ok := scheduler.submit(Task{id: "C", minFreeMiB: 4 * 1024}); !ok || gpu != "GPU 0" {
		t.Fatalf("C 应使用空闲的 GPU 0，实际 GPU=%q，成功=%t", gpu, ok)
	}
	next, gpu, assigned := scheduler.release("A")
	if !assigned || next != "B" || gpu != "GPU 1" {
		t.Fatalf("A 释放后应把 GPU 1 分给 B，实际任务=%q，GPU=%q，已分配=%t",
			next, gpu, assigned)
	}

}

func TestConcurrentSubmissionsReserveGPUOnce(t *testing.T) {
	scheduler := &Scheduler{gpus: []GPU{
		{id: "GPU 0", freeMiB: 24057},
		{id: "GPU 1", freeMiB: 38378},
	}}

	type result struct {
		task string
		gpu  string
		ok   bool
	}

	start := make(chan struct{})
	results := make(chan result, 2)

	for _, id := range []string{"A", "B"} {
		go func(taskID string) {
			<-start
			gpu, ok := scheduler.submit(Task{id: taskID, minFreeMiB: 32 * 1024})
			results <- result{task: taskID, gpu: gpu, ok: ok}
		}(id)
	}
	close(start)

	var winner, waiting string
	for i := 0; i < 2; i++ {
		r := <-results
		if r.ok {
			if winner != "" || r.gpu != "GPU 1" {
				t.Fatalf("只应有一个任务拿到 GPU 1，实际又分配给了 %s：%q", r.task, r.gpu)
			}
			winner = r.task
		} else {
			waiting = r.task
		}
	}
	if winner == "" || waiting == "" {
		t.Fatalf("应有一个任务拿卡、一个等待，实际拿卡=%q，等待=%q", winner, waiting)
	}

	next, gpu, assigned := scheduler.release(winner)
	if !assigned || next != waiting || gpu != "GPU 1" {
		t.Fatalf("释放后应分配给 %s，实际任务=%q，GPU=%q，已分配=%t",
			waiting, next, gpu, assigned)
	}
}
