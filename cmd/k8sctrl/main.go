package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os/signal"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"os/exec"
)

// ModelTaskSpec 描述“期望状态”（用户想要几个什么镜像的副本）。
type ModelTaskSpec struct {
	Name            string `json:"name"`
	Namespace       string `json:"namespace"`
	Image           string `json:"image"`
	DesiredReplicas int    `json:"desired_replicas"`
}

// ModelTaskStatus 描述 Controller 从 K8s 观测到的“实际状态”。
type ModelTaskStatus struct {
	Phase          string   `json:"phase"`
	ObservedPods   []string `json:"observed_pods"`
	ReadyReplicas  int      `json:"ready_replicas"`
	ReconcileCount int      `json:"reconcile_count"`
	LastAction     string   `json:"last_action"`
	UpdatedAt      string   `json:"updated_at"`
}

type PodSummary struct {
	Name  string
	Phase string
}

// KubeClient 抽象集群读写操作，单测用假集群、真机通过 kubectl 连 docker-desktop。
type KubeClient interface {
	ListTaskPods(ctx context.Context, namespace, taskName string) ([]PodSummary, error)
	EnsurePod(ctx context.Context, namespace, taskName, podName, image string) error
	DeletePod(ctx context.Context, namespace, podName string) error
}

type Controller struct {
	spec   ModelTaskSpec
	client KubeClient
	logger *log.Logger

	mu     sync.Mutex
	status ModelTaskStatus
}

func NewController(spec ModelTaskSpec, client KubeClient, logger *log.Logger) *Controller {
	return &Controller{
		spec:   spec,
		client: client,
		logger: logger,
		status: ModelTaskStatus{Phase: "Pending"},
	}
}

// Reconcile 是 K8s Controller 最核心的“调谐循环”：对比期望状态与实际状态，幂等对齐。
func (c *Controller) Reconcile(ctx context.Context) (ModelTaskStatus, error) {
	pods, err := c.client.ListTaskPods(ctx, c.spec.Namespace, c.spec.Name)
	if err != nil {
		return c.snapshotStatus(), err
	}

	existing := make(map[string]PodSummary, len(pods))
	for _, p := range pods {
		existing[p.Name] = p
	}

	// 1. 生成确定性的期望 Pod 名称（例如 qwen-task-0），保证重复 Reconcile 幂等、不会重复建一堆 Pod
	desiredNames := make(map[string]bool, c.spec.DesiredReplicas)
	actions := make([]string, 0)
	for i := 0; i < c.spec.DesiredReplicas; i++ {
		podName := fmt.Sprintf("%s-%d", c.spec.Name, i)
		desiredNames[podName] = true
		if _, ok := existing[podName]; !ok {
			if err := c.client.EnsurePod(ctx, c.spec.Namespace, c.spec.Name, podName, c.spec.Image); err != nil {
				return c.snapshotStatus(), err
			}
			actions = append(actions, "created:"+podName)
		}
	}

	// 2. 如果集群里有多出来的旧 Pod，裁掉它向期望副本数收敛
	for _, p := range pods {
		if !desiredNames[p.Name] {
			if err := c.client.DeletePod(ctx, c.spec.Namespace, p.Name); err != nil {
				return c.snapshotStatus(), err
			}
			actions = append(actions, "deleted:"+p.Name)
		}
	}

	// 3. 重新汇总当前观测到的 Pod 与 Running 数量，写回 Status
	if len(actions) > 0 {
		if refreshed, err := c.client.ListTaskPods(ctx, c.spec.Namespace, c.spec.Name); err == nil {
			pods = refreshed
		}
	}
	observed := make([]string, 0, len(pods))
	ready := 0
	for _, p := range pods {
		observed = append(observed, fmt.Sprintf("%s(%s)", p.Name, p.Phase))
		if p.Phase == "Running" {
			ready++
		}
	}
	sort.Strings(observed)

	phase := "Progressing"
	if ready == c.spec.DesiredReplicas && len(pods) == c.spec.DesiredReplicas {
		phase = "Ready"
	}
	lastAction := "noop (in sync)"
	if len(actions) > 0 {
		lastAction = strings.Join(actions, ", ")
	}

	c.mu.Lock()
	c.status.Phase = phase
	c.status.ObservedPods = observed
	c.status.ReadyReplicas = ready
	c.status.ReconcileCount++
	c.status.LastAction = lastAction
	c.status.UpdatedAt = time.Now().UTC().Format(time.RFC3339)
	snap := c.status
	c.mu.Unlock()

	if c.logger != nil {
		c.logger.Printf("reconcile #%d task=%s phase=%s ready=%d/%d action=%q pods=%v",
			snap.ReconcileCount, c.spec.Name, snap.Phase, snap.ReadyReplicas, c.spec.DesiredReplicas, snap.LastAction, snap.ObservedPods)
	}
	return snap, nil
}

func (c *Controller) snapshotStatus() ModelTaskStatus {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.status
}

// KubectlClient 通过本机 kubectl 命令操作真实 Docker Desktop Kubernetes 集群。
type KubectlClient struct {
	contextName string
}

func (k *KubectlClient) ListTaskPods(ctx context.Context, namespace, taskName string) ([]PodSummary, error) {
	cmd := exec.CommandContext(ctx, "kubectl",
		"--context", k.contextName, "-n", namespace,
		"get", "pods", "-l", "hetero-task="+taskName, "-o", "json")
	out, err := cmd.CombinedOutput()
	if err != nil {
		return nil, fmt.Errorf("kubectl get pods: %w: %s", err, strings.TrimSpace(string(out)))
	}
	var list struct {
		Items []struct {
			Metadata struct {
				Name              string  `json:"name"`
				DeletionTimestamp *string `json:"deletionTimestamp"`
			} `json:"metadata"`
			Status struct {
				Phase string `json:"phase"`
			} `json:"status"`
		} `json:"items"`
	}
	if err := json.Unmarshal(out, &list); err != nil {
		return nil, err
	}
	result := make([]PodSummary, 0, len(list.Items))
	for _, item := range list.Items {
		if item.Metadata.DeletionTimestamp != nil {
			continue // 正在删除中的 Pod 视作已离开期望集合，触发及时补建
		}
		result = append(result, PodSummary{
			Name:  item.Metadata.Name,
			Phase: item.Status.Phase,
		})
	}
	return result, nil
}

func (k *KubectlClient) EnsurePod(ctx context.Context, namespace, taskName, podName, image string) error {
	manifest := fmt.Sprintf(`apiVersion: v1
kind: Pod
metadata:
  name: %s
  namespace: %s
  labels:
    hetero-task: %s
spec:
  containers:
    - name: worker
      image: %s
      imagePullPolicy: Never
      resources:
        requests:
          cpu: "50m"
          memory: "64Mi"
`, podName, namespace, taskName, image)

	cmd := exec.CommandContext(ctx, "kubectl", "--context", k.contextName, "apply", "-f", "-")
	cmd.Stdin = bytes.NewBufferString(manifest)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("kubectl apply pod %s: %w: %s", podName, err, strings.TrimSpace(string(out)))
	}
	return nil
}

func (k *KubectlClient) DeletePod(ctx context.Context, namespace, podName string) error {
	cmd := exec.CommandContext(ctx, "kubectl",
		"--context", k.contextName, "-n", namespace,
		"delete", "pod", podName, "--ignore-not-found=true")
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("kubectl delete pod %s: %w: %s", podName, err, strings.TrimSpace(string(out)))
	}
	return nil
}

func main() {
	kubeCtx := flag.String("context", "docker-desktop", "kubectl context name")
	ns := flag.String("namespace", "hetero-ai-ctrl-lab", "target Kubernetes namespace")
	taskName := flag.String("task", "qwen-task", "logical ModelTask name")
	image := flag.String("image", "hetero-ai-gateway:lab-drain", "container image for managed Pods")
	replicas := flag.Int("replicas", 2, "desired replica count")
	interval := flag.Duration("interval", 3*time.Second, "reconcile interval")
	statusAddr := flag.String("status-addr", "127.0.0.1:8091", "HTTP address to inspect controller spec/status")
	flag.Parse()

	spec := ModelTaskSpec{
		Name:            *taskName,
		Namespace:       *ns,
		Image:           *image,
		DesiredReplicas: *replicas,
	}
	ctrl := NewController(spec, &KubectlClient{contextName: *kubeCtx}, log.Default())

	mux := http.NewServeMux()
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"spec":   spec,
			"status": ctrl.snapshotStatus(),
		})
	})
	go func() {
		log.Printf("controller status API listening on http://%s/status", *statusAddr)
		_ = http.ListenAndServe(*statusAddr, mux)
	}()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	log.Printf("starting ModelTask controller: namespace=%s task=%s desired_replicas=%d",
		spec.Namespace, spec.Name, spec.DesiredReplicas)

	if _, err := ctrl.Reconcile(ctx); err != nil {
		log.Printf("initial reconcile error: %v", err)
	}
	ticker := time.NewTicker(*interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			log.Println("controller stopped")
			return
		case <-ticker.C:
			if _, err := ctrl.Reconcile(ctx); err != nil {
				log.Printf("reconcile error: %v", err)
			}
		}
	}
}
