# HeteroEval · 异构 GPU 推理与评估平台

HeteroEval 把模型回答、流式请求表现与 GPU 遥测放在同一套实验工具里。可以用同一组题比较不同部署，也可以从一次断流追到请求在哪个环节超时。

[无 GPU 演示](#调度演示) · [实验数据与断流复盘](docs/experiments.md) · [本地配置与测试](docs/setup.md) · [能效分析界面](#能效分析)

## 实验发现

在 8 张 Tesla P40 上，短输入从单并发提高到六并发，整批输出吞吐从 **51.27 增至 155.00 tokens/s**。继续加到八并发，吞吐回落至 153.20，首字延迟 P95 从 2.64 秒升至 22.96 秒。固定六个推理槽位时，批处理选择六并发更合适。

另一次 64K 长输入测试中，服务已返回 HTTP 200，六条流仍在约 602 秒时中断。调整分发层超时后，完整响应从 **0/6 恢复到 6/6**。[查看测试条件和三轮对照](docs/experiments.md)

## 系统架构

```mermaid
flowchart TB
  UI["Web 控制台"] --> API["FastAPI · 评测 / 压测"]
  API --> DB[("SQLite · 任务 / 样本 / 指标")]
  API -->|网关端点| GW["Go 网关 · HTTP / SSE"]
  API -->|直连端点| MODEL["OpenAI 兼容推理服务"]
  GW --> MODEL
  BENCH["Go 流式压测工具"] --> GW
  API --> EN["能效分析 · 执行窗口与 GPU UUID"]
  PROM["Prometheus"] --> EN
  EXP["DCGM Exporter / Node Exporter"] --> PROM
  PROM --> GRAF["Grafana · 仪表盘与告警"]
  subgraph LAB["独立实验组件"]
    CSV["GPU 快照"] --> SCH["Go 调度器 · Best Fit 与等待队列"]
    SCH -. 可选执行器 .-> X["Xinference"]
    CR["ModelJob"] --> CTRL["Go 控制器"] --> POD["Kubernetes Pods"]
  end
```

评测端点可直连模型服务或经过网关。调度器、Kubernetes 控制器分别运行，启动控制台不会创建 Pod 或加载模型。

| 关注点 | 实现入口 | 可验证的行为 |
| --- | --- | --- |
| 流式推理 | [网关](main.go) · [测试](main_test.go) | 跟踪请求 ID，区分首部超时、完整 SSE 和缺少结束标记的响应 |
| GPU 调度 | [分配逻辑](cmd/schedulerlab/main.go) · [执行器](cmd/schedulerlab/executor.go) | 按型号、空闲显存与占用状态筛选，预留合适的卡，启动失败后释放 |
| 模型评测 | [任务执行](eval-platform/app/runner.py) · [判分](eval-platform/app/parser.py) | 记录逐样本结果，支持断点续跑及交换答案顺序的模型裁判 |
| 性能压测 | [压测引擎](eval-platform/app/perf_engine.py) · [报告](eval-platform/app/perf_report.py) | 分开预热与正式请求，比较吞吐、首字延迟及完成率 |
| 监控与能效 | [能耗计算](eval-platform/app/energy_metrics.py) · [归属条件](eval-platform/app/energy_policy.py) · [监控](monitoring/) | 处理漏采、计数器重置及共享设备上的任务归属问题 |
| Kubernetes | [网关部署](k8s/gateway.yaml) · [控制器](cmd/k8sctrl/main.go) | 可分别实验双副本网关和自定义资源控制器 |

## 调度演示

使用 Go 1.26.3，在仓库根目录执行以下命令。无需 GPU、模型或密钥。

```sh
go run ./cmd/schedulerlab
go test ./...
```

[模拟清单](examples/inventory.csv) 中只有一张 A100 满足 32 GiB 的需求。任务 A 模拟加载失败后，B 和 C 依次获得同一张卡。看到「队列已处理完」即表示回收和后续分配已完成。[调度器测试](cmd/schedulerlab/main_test.go) 覆盖其他分配场景。

## 启动本地控制台

在独立 Python 环境中运行。实测环境为 Python 3.9.12，依赖版本见 [requirements.txt](eval-platform/requirements.txt)。

```sh
cd eval-platform
python -m pip install -r requirements-dev.txt
python -m pytest -q
python -m uvicorn app.main:app --host 127.0.0.1 --port 8095
```

打开 [本地控制台](http://127.0.0.1:8095)，在「异构算力端点」中配置自己的兼容服务。内置端点仅作示例，新库没有历史任务或真实遥测。推理、监控和浏览器测试的前置条件见[配置指南](docs/setup.md)。

## 能效分析

在任务执行窗口内对多卡有效采样区间取交集，比较累计能量差分与功率积分的可用覆盖时长。覆盖不足时保留已观测电量，避免将缺失区间误计为零。仅在设备归属、采样质量与请求完整性满足要求时给出正式的单位能耗结果。

下图来自[浏览器测试](eval-platform/tests/energy_center_ui.cjs)，采用[合成数据](eval-platform/docs/energy-center.example.json)。图中的两张卡、功率和电费均为演示值。

![能效分析中心的模拟数据总览](docs/energy-demo.png)

## 使用范围

本项目是供可信本地环境使用的研究原型。请保持回环监听，不要将控制台或调度 API 暴露到公网。代码判题会执行模型生成的程序，请先阅读[执行限制](docs/setup.md)。仓库不包含模型权重、外部题库、原始日志、历史数据库或私有运行环境。
