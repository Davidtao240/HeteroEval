package main

import (
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"sync"
	"time"
)

type GPU struct {
	id       string
	pciBusID string
	model    string
	freeMiB  int
	owner    string
}

type Task struct {
	id            string
	minFreeMiB    int
	requiredModel string
}

type Scheduler struct {
	mu    sync.Mutex
	gpus  []GPU
	queue []Task
}

func (s *Scheduler) submit(task Task) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if len(s.queue) == 0 || s.findBestGPULocked(s.queue[0]) == -1 {
		if gpu, ok := s.reserveLocked(task); ok {
			return gpu, true
		}
	}

	s.queue = append(s.queue, task)
	return "", false
}

// 调用者必须持有 s.mu。
// 调用者必须持有 s.mu。只找候选卡，返回它在清单中的位置。
func (s *Scheduler) findBestGPULocked(task Task) int {
	best := -1

	for i := range s.gpus {
		gpu := &s.gpus[i]
		if gpu.owner != "" || gpu.freeMiB < task.minFreeMiB {
			continue
		}
		if task.requiredModel != "" && gpu.model != task.requiredModel {
			continue
		}
		if best == -1 || gpu.freeMiB < s.gpus[best].freeMiB {
			best = i
		}
	}

	return best
}

// 调用者必须持有 s.mu。选到卡后，登记这张卡预留给谁。
func (s *Scheduler) reserveLocked(task Task) (string, bool) {
	best := s.findBestGPULocked(task)
	if best == -1 {
		return "", false
	}

	s.gpus[best].owner = task.id
	return s.gpus[best].id, true
}

func (s *Scheduler) release(taskID string) (nextID, gpuID string, assigned bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for i := range s.gpus {
		if s.gpus[i].owner != taskID {
			continue
		}

		s.gpus[i].owner = ""
		if len(s.queue) == 0 {
			return "", "", false
		}

		next := s.queue[0]
		gpu, ok := s.reserveLocked(next)
		if !ok {
			return "", "", false
		}

		s.queue = s.queue[1:]
		return next.id, gpu, true
	}

	return "", "", false
}

func (s *Scheduler) run(taskID string, execute func() error) (
	nextID, gpuID string, assigned bool, err error,
) {
	defer func() {
		nextID, gpuID, assigned = s.release(taskID)
	}()

	err = execute()
	return
}

func main() {
	serveAddr := flag.String("serve", "", "listen address for scheduler HTTP API (e.g. 127.0.0.1:8090)")
	inventoryPath := flag.String("inventory", "examples/inventory.csv", "path to GPU inventory CSV")
	xinferenceURL := flag.String("xinference", "", "Xinference API URL for real model launch/stop (e.g. http://127.0.0.1:19010)")
	flag.Parse()

	gpus, err := loadInventory(*inventoryPath)
	if err != nil {
		panic(err)
	}
	scheduler := &Scheduler{gpus: gpus}
	if *serveAddr != "" {
		var exec Executor
		if *xinferenceURL != "" {
			exec = NewXinferenceExecutor(*xinferenceURL, os.Getenv("HETERO_XINFERENCE_API_KEY"), 90*time.Second)
			log.Printf("scheduler API listening on %s (%d GPUs loaded, executor=%s)", *serveAddr, len(gpus), *xinferenceURL)
		} else {
			log.Printf("scheduler API listening on %s (%d GPUs loaded)", *serveAddr, len(gpus))
		}
		log.Fatal(http.ListenAndServe(*serveAddr, newSchedulerHandler(scheduler, exec)))
	}

	for _, gpu := range gpus {
		fmt.Printf("%s | %s | %s | 剩余 %d MiB\n",
			gpu.id, gpu.pciBusID, gpu.model, gpu.freeMiB)
	}
	const requiredMiB = 32 * 1024

	for _, id := range []string{"A", "B", "C"} {
		gpu, ok := scheduler.submit(Task{
			id:            id,
			minFreeMiB:    requiredMiB,
			requiredModel: "NVIDIA A100-PCIE-40GB",
		})
		if ok {
			fmt.Printf("任务 %s 预留 %s\n", id, gpu)
		} else {
			fmt.Printf("任务 %s 进入等待队列\n", id)
		}
	}

	current := "A"
	for _, expected := range []string{"B", "C"} {
		next, gpu, assigned, err := scheduler.run(current, func() error {
			if current == "A" {
				return fmt.Errorf("模拟模型加载失败")
			}
			return nil
		})
		if err != nil {
			fmt.Printf("任务 %s 启动失败：%v\n", current, err)
		}
		if !assigned || next != expected {
			panic(fmt.Sprintf("释放 %s 后，预期调度 %s，实际是 %q", current, expected, next))
		}
		fmt.Printf("任务 %s 释放 GPU\n", current)
		fmt.Printf("调度器自动为任务 %s 预留 %s\n", next, gpu)
		current = next
	}

	scheduler.release(current)
	fmt.Printf("任务 %s 释放 GPU，队列已处理完\n", current)
}
