# 配置与验证

各组件可以单独运行。默认只在本机实验，示例地址和节点名需要根据使用环境替换。请勿将模型服务密钥、SSH 配置、原始日志、运行数据库或设备清单提交到仓库。

## 推理与调度

在仓库根目录分别打开两个终端。以下命令使用 Bash。

```sh
GATEWAY_LISTEN_ADDR=127.0.0.1:8083 GATEWAY_UPSTREAM_URL=http://127.0.0.1:19010 go run .
```

```sh
go run ./cmd/schedulerlab -serve 127.0.0.1:8090
```

| 检查 | 预期 |
| --- | --- |
| `curl http://127.0.0.1:8083/healthz` | 网关存活，不代表上游模型可用 |
| `curl http://127.0.0.1:8083/metrics` | 读取网关指标 |
| `curl http://127.0.0.1:8090/api/gpus` | 返回模拟设备清单 |

Go 网关转发 `POST /v1/chat/completions`。示例上游需要自行启动，可改为其他兼容服务的根地址。在控制台配置经过网关的模型时，Base URL 使用 `http://127.0.0.1:8083/v1`。网关单独启动时默认端口是 8080，上面的命令将其与控制台的 8083 对齐。

模拟清单各列依次为设备标识、PCI 总线标识、型号、空闲显存（MiB）。HTTP 模式下可用 `-inventory` 指定自己的 CSV。只有接入真实 Xinference 执行器时才需要 `-xinference` 与对应的 `HETERO_XINFERENCE_API_KEY`。不要用模拟设备清单操作真实集群。调度器维护进程内状态，示例未实现分布式多实例协调。

## 平台与能效

从 [README](../README.md) 启动控制台。在新环境中先运行数学评测。自定义题库按各自的使用条款单独获取，导入 Parquet 另需 pyarrow。部分前端依赖通过 jsDelivr 加载。

| 环境变量 | 用途 |
| --- | --- |
| `HETEROEVAL_DB_PATH` | SQLite 路径，默认位于平台目录下的 data/heteroeval.db |
| `HETERO_PROMETHEUS_URL` | Prometheus HTTP 入口，默认 http://127.0.0.1:19090 |
| `HETERO_EVAL_RESOURCES_ENABLED=1` | 启用评测资源绑定 |
| `HETERO_ENERGY_ENABLED=1` | 开启能耗采集，需有监控数据 |
| `HETERO_ENERGY_ADVANCED=1` | 开启长窗口、任务对比和电费试算 |
| `HETERO_ENERGY_REGISTRY` | 可选的本地只读证据清单路径，勿提交实机配置 |
| `HETERO_LAB02_SSH` | 可选采样器使用的 SSH 别名，需提前核对主机指纹并配置授权 |

示例监控使用节点标签 lab01、lab02、lab5090。Grafana 导入[仪表盘](../monitoring/heteroai-cluster.json)时选择 Prometheus 数据源。使用[七条告警](../monitoring/alerts.json)前，将 `prometheus-demo` 替换为实际数据源 UID，核对节点标签、每节点 8 张卡的假设、温度和显存阈值。Prometheus 使用的作业标签为 `gpu-exporter` 和 `node-exporter`。采集服务、通知渠道及真实身份映射需要另行配置。

Windows 交互式传感器脚本 [monitor_lab02.py](../eval-platform/scripts/monitor_lab02.py) 读取 `HETERO_LAB02_HOST`、`HETERO_LAB02_USER` 和可选的 `HETERO_LAB02_PORT`（默认 22）。它会通过 SSH 在远端执行 Python 采样代码。启动本地演示无须运行此脚本。

## 浏览器回归测试

以下命令在 eval-platform 目录执行，使用独立的空数据库。需要 Chrome、Node.js 和可被 Node 解析的 Playwright。第一个终端运行以下命令。

```sh
HETEROEVAL_DB_PATH=data/ui-test.db HETERO_PROMETHEUS_URL=http://127.0.0.1:1 \
HETERO_EVAL_RESOURCES_ENABLED=1 HETERO_ENERGY_ENABLED=1 HETERO_ENERGY_ADVANCED=1 \
python -m uvicorn app.main:app --host 127.0.0.1 --port 8098
```

第二个终端运行以下命令。

```sh
npm install --no-save --package-lock=false playwright
node tests/energy_center_ui.cjs
```

测试拦截浏览器侧能效接口，覆盖缺测、超时、恢复、任务对比和移动端。截图写入平台目录的 output/playwright。该测试不验证真实电价或设备功率。

## Kubernetes 实验

[网关部署文件](../k8s/gateway.yaml) 使用本地镜像且拉取策略为 Never。在 Linux amd64 实验节点或对应的 Docker Desktop 环境，先从仓库根目录构建。

```sh
mkdir -p work
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o work/gateway-linux-amd64 .
docker build -t hetero-ai-gateway:lab-drain .
```

应用清单前需确认目标集群、镜像可见性与 host.docker.internal 的连通性。ModelJob 控制器通过 kubectl 操作 Pod，运行前核对上下文。示例没有附带集群凭据。

## 执行限制

- 平台只适用于可信、单用户的本地实验环境。请勿开放外部访问或导入未知端点。不要在含有其他业务凭据的进程环境中运行。
- 代码判题可能在本机子进程执行模型输出，超时限制无法阻止程序访问本机资源。只使用可信代码和数据。需要测试未知模型输出时，先准备无凭据、可销毁的隔离环境。
- 密钥持久化文件和本地数据库应一起保护。演示不需要保存任何真实密钥。
