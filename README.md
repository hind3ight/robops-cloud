# <img src="assets/icon.svg" width="36" height="36" align="center" alt=""> RoboOps Cloud

[![CI](https://github.com/hind3ight/robops-cloud/actions/workflows/ci.yml/badge.svg)](https://github.com/hind3ight/robops-cloud/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
[![Go](https://img.shields.io/badge/Go-1.22%2B-blue.svg)](https://go.dev/)
[![Docker](https://img.shields.io/badge/Docker-Compose-2496ED.svg)](https://docs.docker.com/compose/)

> **一句话定位**：用 Go + React 从零搭建的机器人设备云平台。把 200 台虚拟机器人接入 MQTT，实现设备影子、遥测时序存储、指令下发回执、告警闭环与 OTA 灰度，并用 Prometheus/Grafana + K8s Operator 完成可观测与自愈——本质是把互联网 SRE 能力迁移到机器人集群。

> 对应岗位：机器人云平台开发（Go 方向） / 机器人运维监控 DevOps。覆盖 JD 中的 MQTT、设备注册与影子、gRPC/WebSocket 双向通信、K8s Operator、可观测性、OTA 灰度等核心要求。

[完整方案与作战地图](docs/plan.md) · [功能对照 JD](#功能-vs-招聘-jd) · [快速开始](#快速开始) · [架构](#架构) · [设计决策](docs/adr/) · [压测数据](docs/benchmark.md)

---

## 功能一览

- 设备接入：EMQX + MQTT（QoS 分级 / 一机一密 / LWT 遗嘱消息）
- 设备影子：PostgreSQL + Redis，desired/reported 状态机
- 指令通道：gRPC 下发 + WebSocket 回执，幂等 + 超时重传
- 可观测性：Prometheus + Alertmanager + VictoriaMetrics + Loki + OpenTelemetry
- 告警闭环：PromQL 规则 → Webhook → 告警中心 → 大屏红点
- OTA 灰度：MinIO 包管理 + 5%/20%/100% 批次 + 自动暂停 + 一键回滚
- 声明式纳管：K8s CRD `RobotDevice` / `RobotFleet` + Operator reconcile
- 前端大屏：React + ECharts，设备状态 / 告警 / 指令 / 灰度控制台

## 快速开始

```bash
# 1. 克隆
git clone https://github.com/hind3ight/robops-cloud.git
cd robops-cloud

# 2. 一键启动全部依赖（EMQX / PostgreSQL / Redis / VictoriaMetrics / MinIO）
docker compose -f deploy/docker-compose.yml up -d

# 3. 启动 50 台虚拟机器人 + 后端 + 大屏
bash scripts/demo.sh
```

> 本机未安装 `make`，原方案里的 `make demo` / `make test` 统一用 `scripts/` 下的脚本替代（见下表）。脚本会检查依赖是否就绪，缺失时给出明确提示而不是静默失败。

| 原 make 命令 | 替代脚本 | 说明 |
|---|---|---|
| `make demo` | `bash scripts/demo.sh` | 起依赖 → 跑模拟器 → 提示打开大屏 |
| `make down` | `bash scripts/down.sh` | 停止并移除 compose 资源 |
| `make test` | `go test ./...` | Go 原生测试，无需 make |

打开 <http://localhost:3000> 查看大屏；一键演示会注入一次高温故障，30 秒内在告警中心看到闭环。

> 零硬件依赖：所有机器人由 `cmd/sim` 的 Go 模拟器生成。当前仓库处于第 1 周骨架阶段，脚本会在组件尚未实现时提示实现位置（见 [docs/plan.md](docs/plan.md) 第 5 节）。

## 目录结构

```text
robops-cloud/
├── cmd/sim/                 # 设备模拟器
├── cmd/api/                 # Go 后端入口
├── internal/{mqtt,shadow,command,ota,alert}/
├── api/proto/               # gRPC 定义
├── deploy/{docker-compose.yml,helm/robops/,operator/}
├── observability/           # prom rules / grafana dashboards / otel config
├── docs/{plan.md,adr/,benchmark.md}
├── scripts/{demo.sh,down.sh}
└── README.md
```

---

## 功能 vs 招聘 JD

| JD 要求 | 对应模块 | 状态 |
|---|---|---|
| MQTT / QoS / 设备注册影子 | P0-1 ~ P0-3 | 第 1–2 周 |
| gRPC / WebSocket 双向通信 | P1-1 | 第 5 周 |
| K8s Client-go / Operator / CRD | P2-1 | 第 9 周 |
| Prometheus / Grafana / OTel | P0-4 / P1-2 | 第 2、6 周 |
| OTA 灰度 / 回滚 | P1-3 | 第 7 周 |
| 压测 / 混沌 / 故障复盘 | P2-3 / P2-4 | 第 10–11 周 |

完整技术选型依据、12 周计划、24 条面试追问见 [docs/plan.md](docs/plan.md)。

## License

[MIT](LICENSE) © 2026 hind3ight
