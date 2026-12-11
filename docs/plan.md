# RoboOps Cloud 作战地图（方案 1–8）

> 来源：2026-12-09 WorkBuddy 会话「搜索机器人平台开发岗位技能要求」的原始输出，未删减。
> 代号 RoboOps Cloud，目标：机器人云平台开发（Go）/ 运维监控 DevOps 的面试作品集。

## 1. 一句话项目定位

**定位**：我用 Go + React 从零搭了一套机器人设备云平台，把 200 台虚拟机器人接入 MQTT，实现设备影子、遥测时序存储、指令下发回执、告警闭环和 OTA 灰度，再用 Prometheus/Grafana + K8s Operator 完成可观测与自愈——本质是把互联网 SRE 能力迁移到机器人集群。

**面试前 30 秒自介（照着说）**：

> "我在智元项目组做机器人状态监控和异常发现时，发现行业里最缺的不是会调一台机器人的人，而是能把一批机器人管起来的人。所以我把这块能力抽出来自己做了一个 RoboOps Cloud：Go 后端接 MQTT 设备遥测，PostgreSQL + Redis 做设备影子，VictoriaMetrics 存时序，React 做大屏；指令通道用 gRPC + WebSocket 做双向下发和回执；告警走 Prometheus → Alertmanager → 自研告警中心闭环；最后用 K8s CRD + Operator 把设备纳管做成声明式，还支持 OTA 灰度回滚。整套单机可跑，200 台模拟器压测下告警延迟在 30 秒内。"

**对应的 JD**（这些 JD 的要求被逐条覆盖）：
- 猎聘「机器人云平台工程师」20-40K·13薪（MQTT 为核心要求、设备注册/状态监控/日志/远程调试/批量 OTA）
- BOSS「云平台研发工程师（后端方向）」自变量机器人（Golang + K8s + 数据流水线 + 大规模节点双向通信）
- 智联「golang 开发工程师（AI 方向）」（Client-go/Operator/CRD、可观测性、边缘-云混合）
- 智联「具身智能机器人 DevOps」20-40K（ROS2 部署、容器化、灰度发布、故障自愈）

## 2. 架构设计

```mermaid
flowchart TB
  subgraph EDGE["边缘侧 · 设备模拟器"]
    SIM["Go 模拟器<br/>50-200 台虚拟机器人<br/>每 5s 上报一次遥测"]
  end

  subgraph ACCESS["接入层 · MQTT"]
    GW["一机一密鉴权<br/>clientID + Token 签名"]
    BROKER["EMQX Broker<br/>Docker 单机"]
  end

  subgraph PLATFORM["云平台 · Go 服务 / K8s"]
    ING["遥测接入服务<br/>订阅 / 解析 / 去重"]
    SHADOW["设备影子服务<br/>注册 / 状态机"]
    CMD["指令服务<br/>gRPC + WebSocket"]
    OTA["OTA 灰度服务<br/>包管理 / 版本状态机"]
    ALERTWEB["告警中心<br/>Webhook / 去重 / 升级"]
  end

  subgraph DATA["存储层"]
    TS[("VictoriaMetrics<br/>遥测时序")]
    PG[("PostgreSQL<br/>设备 / 影子 / 告警")]
    RD[("Redis<br/>影子缓存 / 幂等")]
    MINIO[("MinIO<br/>OTA 包 / MCAP")]
  end

  subgraph OBS["可观测性"]
    PROM["Prometheus + Alertmanager"]
    GRAF["Grafana"]
    LOKI["Loki + OTel Collector"]
  end

  subgraph UI["展示层"]
    DASH["React 大屏<br/>状态 / 告警 / 指令 / 灰度"]
  end

  SIM -->|"MQTT over TLS · QoS1 遥测"| GW
  GW -->|"Topic: robots/tenant/id/telemetry"| BROKER
  BROKER -->|"MQTT SUB · QoS1"| ING
  ING -->|"批量写入"| TS
  ING -->|"upsert 影子"| SHADOW
  SHADOW <-->|"读写缓存"| RD
  SHADOW -->|"持久化"| PG
  DASH -->|"gRPC 下发指令"| CMD
  CMD -->|"MQTT PUB · QoS1 指令"| BROKER
  BROKER -->|"QoS1 回执 cmd/ack"| CMD
  CMD -->|"WebSocket 推送回执"| DASH
  TS -->|"PromQL 查询"| PROM
  ING -->|"暴露 /metrics"| PROM
  OTA -->|"取包 / 上报版本"| MINIO
  PROM -->|"Webhook"| ALERTWEB
  ALERTWEB -->|"持久化"| PG
  ALERTWEB -->|"WebSocket 推送"| DASH
  GRAF --> TS
  LOKI --> GRAF
```

**链路协议标注表**

| 链路 | 协议/机制 | 为什么这样选 |
|---|---|---|
| 模拟器 → Broker | MQTT over TLS，遥测 QoS1 | 弱网容忍、上行轻；QoS1 保证至少一次，配合 deviceId+seq 去重 |
| Broker → 接入服务 | MQTT SUB，QoS1 | 与上行对称，断线重连能补消息 |
| 指令下发 | MQTT PUB QoS1 + 回执 Topic | QoS1 覆盖"至少送达"，业务层 ACK 解决"确实执行" |
| 大屏 ↔ 后端 | gRPC（下行指令）+ WebSocket（回执/告警推送） | gRPC 强类型带 deadline；WS 免轮询、服务端主动推 |
| 遥测 → 时序库 | 批量写 VictoriaMetrics | 高压缩、PromQL 原生兼容，单机资源占用低 |
| 告警链路 | Prometheus Rule → Alertmanager Webhook → 自研告警中心 | 复用成熟评估引擎，自研只做去重/静默/升级，工作量可控 |
| 服务间追踪 | OpenTelemetry Collector → Jaeger/Loki | JD 高频词，且能把"故障定位"讲成完整故事 |

## 3. 模块清单与优先级

### P0：MVP，2 周内可跑（目标是"大屏上有 50 台机器人在动，告警能闭环"）

| ID | 模块 | 输入 → 输出 | 技术点 | 验收标准 |
|---|---|---|---|---|
| P0-1 | 设备模拟器 | 配置 N 台虚拟机器人 → 每 5s 一条遥测 + 状态事件 | Go ticker、随机游走 battery/pose/temp/netRtt、指令 ACK 回调、可控掉线 | `go run ./cmd/sim --n=50` 后 Broker 可见 50 个在线 client；手动 kill 一台，5s 内触发 LWT 离线事件 |
| P0-2 | MQTT 接入与鉴权 | 模拟器 → EMQX → Go 订阅服务 | 一机一密（clientID + HMAC Token）、四级 Topic 设计、QoS 策略、LWT | Topic 规范成文；抓包验证遥测 QoS1 / 事件 QoS0；设备掉线 5s 内影子转 offline |
| P0-3 | 设备影子与注册 | 遥测/事件 → devices + shadow + events 表 | PG schema、Redis Hash 缓存、desired/reported 版本、online/offline/fault 状态机 | `GET /api/devices` 返回 50 台；影子版本号递增；重启后端不丢状态 |
| P0-4 | 遥测入库 + 指标暴露 | MQTT 消息 → 时序库 + `/metrics` | 批量写 VictoriaMetrics、prometheus/client_golang、Grafana 3 张面板 | 查到 5 分钟内 600+ 数据点；Grafana 显示在线率/平均电量/告警数 |
| P0-5 | 告警闭环 MVP | Prometheus Rule → Alertmanager → 告警中心 → 大屏红点 | Webhook 接收、告警指纹去重、静默窗口、alerts 表持久化 | 注入 temp>70℃，30s 内出现红点+告警记录；温度恢复后自动消除 |

**P0 的 Topic 规范**（面试会问"为什么这么设计"）：

```
robots/{tenantId}/{deviceId}/telemetry        QoS1  遥测，retain=false
robots/{tenantId}/{deviceId}/event            QoS0  事件，retain=false
robots/{tenantId}/{deviceId}/cmd              QoS1  下行指令
robots/{tenantId}/{deviceId}/cmd/ack          QoS1  指令回执
robots/{tenantId}/{deviceId}/status           QoS1  retain=true，LWT 遗嘱消息
robots/{tenantId}/ota/{batchId}               QoS1  灰度批次广播
```

### P1： weeks 5–8（目标是"能讲双向通信、灰度发布、容器化交付"）

| ID | 模块 | 输入 → 输出 | 技术点 | 验收标准 |
|---|---|---|---|---|
| P1-1 | 指令双向通道 | 大屏下发重启/采图/OTA 指令 → 回执与终态 | gRPC `SendCommand`（带 deadline）、WebSocket 推送、command_id 幂等、超时重传、状态机 pending→sent→acked→done/failed | 断网 10s 后重连，指令不重复执行；超时 15s 自动置 failed 并记录原因 |
| P1-2 | 可观测性深化 | 服务日志/指标/链路 → 统一查询 | OTel Collector、Loki、Jaeger、Grafana 三支柱面板、SLO 与错误预算 | 一次人为故障能在 3 分钟内靠面板定位到具体模块和请求 |
| P1-3 | OTA 灰度发布 | 上传固件包 → 按 5%/20%/100% 批次推送 → 回滚 | MinIO 对象存储、sha256 校验、版本状态机、灰度批次表、一键回滚 | 灰度 5% 失败率超阈值自动暂停；回滚在 60s 内完成并生成事件记录 |
| P1-4 | 容器化交付 | 代码提交 → 镜像 → K8s 运行/回滚 | kind/k3d、Helm Chart、GitHub Actions、RollingUpdate、readiness/liveness probe | `git push` 后 10 分钟内自动部署；手动 `helm rollback` 可回到上一版 |

### P2：weeks 9–12（目标是"能扛规模追问和 Operator 追问"）

| ID | 模块 | 输入 → 输出 | 技术点 | 验收标准 |
|---|---|---|---|---|
| P2-1 | K8s Operator / CRD | `RobotDevice`/`RobotFleet` YAML → 自动纳管 | CRD 定义、Client-go informer、Reconcile 循环、status 子资源、Finalizer | `kubectl apply -f robot.yaml` 后自动完成设备注册+影子初始化；删除 CR 时清理资源 |
| P2-2 | 数据管线 | 模拟 rosbag → MCAP → 对象存储 → 清单 | MCAP/HDF5 解析样例、对象存储分片上传、数据清单生成 | 一份样例 bag 解析出 topics/帧数/时长，生成 manifest 并可在页面下载 |
| P2-3 | 规模化与混沌 | 200→1000 台压测、故障注入 | 限流、背压、批量写、消息去重、混沌脚本（杀 Pod/断网/Broker 重启） | 1000 台下接入服务 CPU<60%；Broker 重启后 60s 内全量重连；无重复告警风暴 |
| P2-4 | 面试资产包 | README、Demo 脚本、截图、简历 bullet | 5 分钟 demo 脚本、架构图、故障演练录像 | README 含"3 分钟跑起来"；3 条 STAR 简历 bullet 全部带实测数字 |

---

---

## 4. 技术选型表

每一行都写成"面试被追问时你能直接说出口"的形式，数字要实测后填真实值。

| 模块 | 选型 | 不选谁 / 为什么 | 追问时的回答依据 |
|---|---|---|---|
| MQTT Broker | **EMQX**（Docker 单机） | Mosquitto 太轻：鉴权要自己写插件、无规则引擎、无集群演进路径 | "选 EMQX 是因为一机一密的认证和 ACL 是内置的，Rule Engine 能把消息直接桥到 Kafka/DB，后面讲集群扩展不用换 Broker" |
| 遥测 QoS | **QoS1** | QoS2 是 exactly-once，四次握手，弱网下 RTT 翻倍；200 台 × 5s = 40 msg/s，用不上 | "QoS1 保证至少一次，我在消费端用 deviceId + seq 做去重，用一次握手换掉 QoS2 的复杂度和延迟" |
| 事件 QoS | **QoS0** | 日志类事件丢了不影响状态一致性 | "事件是尽力而为，真正的状态变化走 retain + LWT，不靠 QoS" |
| 指令 QoS | **QoS1 + 业务 ACK** | QoS2 只保证传输层一次，不保证设备真的执行了 | "传输层 QoS1 + 业务层 cmd/ack，因为我要的是'执行成功'而不是'消息送达'" |
| 设备影子入库 | **PostgreSQL + JSONB** | MongoDB 多表关联和事务弱，讲状态机一致性时不好圆 | "设备/影子/告警是强关系，JSONB 存 reported/desired 兼顾灵活；ACL 和事务我用 PG 原生" |
| 影子热缓存 | **Redis Hash + TTL** | 直接读 PG 撑不住每 5s 一次 upsert | "影子是典型 KV + 过期场景，我用 Redis Hash 做热数据，PG 做持久化，重启不丢" |
| 时序库 | **VictoriaMetrics** | InfluxDB 单机内存吃紧；Prometheus TSDB 默认只留 15 天，长期存储要 Thanos 太重 | "VictoriaMetrics 单二进制、PromQL 原生兼容、压缩比高，一台机器就能同时喂 Prometheus 和 Grafana" |
| 指令通道 | **gRPC（protobuf + deadline）** | REST/JSON 没有 deadline 传播和强类型，超时语义要自己造 | "gRPC 的 deadline 能一路传到设备侧，指令超时我能精确控制 15s 并自动置 failed" |
| 状态推送 | **WebSocket** | SSE 单向且不支持二进制；轮询在 200 台下浪费连接 | "回执和告警都是服务端主动推，WebSocket 一条连接双向复用" |
| 告警评估 | **Prometheus Rule + Alertmanager** | 自研规则引擎要重复造分组/抑制/静默 | "评估交给 PromQL，我只做 Webhook 后的指纹去重、静默窗口和升级策略" |
| 日志 | **Loki + OTel Collector** | ELK 的 JVM 单机太重，全文索引对机器日志性价比低 | "Loki 只索引标签，和 Grafana 无缝；一次故障我能靠 trace_id 从面板跳到日志" |
| 固件仓库 | **MinIO** | 真 S3 每月要钱，本地目录没有 S3 API 兼容 | "MinIO 是 S3 兼容 API，固件上传、sha256 校验、分片下载都能按真实云上流程讲" |
| 机器人数据 | **MCAP** | rosbag 格式绑 ROS 生态；HDF5 偏离线分析、流式写入差 | "MCAP 是机器人场景新标准，流式友好，面试讲数据管线时是加分项" |
| 本地 K8s | **kind / k3d** | minikube 要起虚拟机，启动慢、多节点麻烦 | "kind 用 Docker 当节点，一条命令起多节点，正好练滚动更新和回滚" |
| CI/CD | **GitHub Actions** | Jenkins 要自己维护一台控制器，对练手项目是负担 | "YAML 即代码，和 repo 一体，push 后 10 分钟自动部署到我本地 k3d" |

**三个必须能脱口而出的数字依据**：

1. **QoS1 去重窗口**：Redis 存 `deviceId:seq`，TTL 设 5 分钟（= 上报周期 5s × 60 倍冗余）。理由：覆盖 MQTT 重连后最大重传风暴窗口，又不至于让 Redis 无限膨胀。
2. **高温告警阈值**：`temp > 70℃ 持续 30s`，而不是瞬时值。理由：单点毛刺是传感器噪声，连续 6 个采样点超阈才判定真实过热；这条正好能回答你之前担心的"说不清阈值依据"。
3. **灰度暂停阈值**：OTA 5% 批次失败率 > 10% 自动暂停。理由：样本量 10 台时 1 台失败就触发，宁可误停不可把故障推到全量；失败定义为 3 次重试后仍未上报新版本号。

## 5. 12 周实施计划

| 周 | 交付物 | 验收标准 | 本周要能讲清的 3 个问题 |
|---|---|---|---|
| 1 | 项目骨架 + docker-compose 全栈 + 模拟器 v1（10 台） | `docker compose up` 一键起 EMQX/PG/Redis/VictoriaMetrics/MinIO；模拟器能上报 | 为什么用 compose 不用全装本机？Topic 命名规则？QoS 怎么分？ |
| 2 | P0 全通：50 台在线 + 影子 + Grafana 面板 | 重启后端状态不丢；影子版本递增；5 分钟 600+ 数据点 | LWT 怎么配？desired/reported 冲突怎么解？50→200 台瓶颈在哪？ |
| 3 | 告警闭环：PromQL 规则 + Webhook + 告警中心 + 大屏红点 | 注入 temp>70℃ 30s 内告警；恢复后自动消除 | 阈值依据？告警风暴怎么抑制？重复告警怎么去重？ |
| 4 | P0 收尾：README v1 + 5 分钟 demo 脚本 + 录屏 | 陌生人按 README 5 分钟能跑起来 | 一句话介绍？对应哪个 JD？哪些是自己设计、哪些抄开源？ |
| 5 | 指令双向通道：gRPC proto + WebSocket + 幂等 + 超时重传 | 断网 10s 重连后指令不重复执行；超时 15s 置 failed | 为什么 gRPC 不用 REST？指令丢了怎么办？幂等 key 怎么设计？ |
| 6 | OTel + Loki + 三支柱面板 + 一次故障定位演练 | 人为故障 3 分钟内定位到模块和请求 | trace_id 怎么贯穿 MQTT 异步链路？日志采样策略？SLO 怎么定？ |
| 7 | OTA 灰度：MinIO 包管理 + sha256 + 5%/20%/100% + 一键回滚 | 失败率超阈自动暂停；回滚 60s 内完成并留事件记录 | 灰度阈值怎么定？包完整性怎么校验？回滚时状态怎么一致？ |
| 8 | 容器化 + CI/CD：Helm Chart + Actions + k3d + probe + 回滚 | `git push` 后 10 分钟自动部署；`helm rollback` 可回退 | readiness/liveness 区别？滚动更新 maxUnavailable 设多少？rollback 原理？ |
| 9 | CRD + Operator：`RobotDevice`/`RobotFleet` + reconcile + status 回写 | `kubectl apply -f robot.yaml` 自动完成注册+影子初始化 | reconcile 何时触发？为什么不用 Helm？Operator 挂了怎么办？ |
| 10 | 压测：200→1000 台，限流/背压/批量写/Redis pipeline | 1000 台下接入服务 CPU<60%；Broker 重启 60s 内全量重连 | 瓶颈在哪怎么测的？背压怎么做？连接池怎么配？ |
| 11 | 混沌故障：杀 Broker / 断网 / PG 宕机 / 告警误报 + 复盘文档 | 每次故障有复盘，写清现象→定位→修复→改进 | 怎么保证不误报？恢复时间多久？规模再大十倍怎么办？ |
| 12 | 面试资产包：README 终版 + 简历 bullet + 20 问自测 + demo 录像 | 脱稿讲满 20 分钟，追问能接住 | 项目难点？重做会改什么？和工作里的大屏有什么区别？ |

**每周时间分配建议**（8–10h）：编码 5h、跑通验收 2h、写文档/ADR 1–2h。第 4、12 周的文档时间不要省——那是面试资本变成钱的地方。

## 6. 面试资产清单

**README 结构（按这个顺序写）**

1. 一句话定位 + Mermaid 架构图
2. 30 秒动图 demo（放在最上面，招聘方只看这个）
3. 功能清单 → JD 逐条对照表
4. 快速开始：`docker compose up -d && make demo`
5. 关键设计决策：每条一页 ADR（QoS 选择、阈值依据、幂等设计、灰度策略）
6. 压测数据表格（台数 / 吞吐 / P95 延迟 / CPU / 告警延迟）
7. 故障复盘记录（第 11 周的三次演练）
8. 目录结构

**GitHub 目录**

```text
robops-cloud/
├── cmd/sim/                 # 设备模拟器
├── cmd/api/                 # Go 后端入口
├── internal/
│   ├── mqtt/                # 接入 / Topic / QoS / 去重
│   ├── shadow/              # 设备影子 / 状态机
│   ├── command/             # gRPC + WebSocket + 幂等
│   ├── ota/                 # 灰度 / 回滚
│   └── alert/               # 告警中心 / 指纹去重
├── api/proto/               # gRPC 定义
├── deploy/
│   ├── docker-compose.yml
│   ├── helm/robops/
│   └── operator/            # CRD + controller
├── observability/           # prom rules / grafana dashboards / otel config
├── docs/adr/                # 架构决策记录
├── scripts/demo.sh          # 一键演示
└── README.md
```

**必须准备的可视化资产**：Grafana 三张面板截图、一次告警红点的前后对比、OTA 灰度暂停+回滚的录屏、`demo.sh` 一键脚本（起服务 → 注入故障 → 大屏告警 → 回滚，全程 90 秒）。

**3 条简历 bullet（STAR + 量化，数字实测后填）**

1. **独立设计机器人设备云平台**，基于 Go + EMQX 接入 200 台虚拟设备，通过 QoS1 + 业务 ACK + 设备影子实现指令可靠下发，端到端回执 P95 < 800ms，断网重连后零重复执行。
2. **搭建可观测与告警闭环**，基于 Prometheus/Alertmanager 定义 12 条 PromQL 规则，异常检出到前端告警 < 30s，通过指纹去重与静默窗口将告警风暴压缩 80%。
3. **基于 client-go 实现设备声明式纳管**，自定义 RobotDevice CRD 与 Operator，替代人工配置；配合 Helm + GitHub Actions 实现 10 分钟自动部署、60 秒版本回滚。

## 7. 面试官追问清单（24 问）

| # | 追问 | 回答要点 |
|---|---|---|
| 1 | 为什么 MQTT 不用 HTTP 上报？ | MQTT 长连接、头部 2 字节、原生支持 QoS 和 LWT；HTTP 每次握手，弱网下掉线感知要自己做心跳。 |
| 2 | QoS1 和 QoS2 区别？ | QoS1 at-least-once 可能重复，QoS2 exactly-once 四次握手。我用 QoS1 + seq 去重换低延迟，不买 QoS2 的单据。 |
| 3 | 保留消息和 LWT 怎么配合判定在线？ | 设备订阅 status Topic 并设 retain=true、遗嘱为 offline；异常掉线时 Broker 自动发遗嘱，5s 内影子转 offline。 |
| 4 | Topic 为什么四级？设备多了怎么分片？ | tenant/device 隔离多租户和权限；规模上来后按 tenant 分 Broker 实例，deviceId 做哈希分片，避免单 Topic 过热。 |
| 5 | desired/reported 不一致怎么处理？ | 以 reported 为事实源，desired 是期望态；Operator 持续 reconcile，差异超过 30s 未收敛就产生 drift 告警。 |
| 6 | 指令没回 ACK 怎么办？ | 15s 超时置 failed，记录 command_id 和失败原因；重试 2 次仍失败转人工，不无限重试。 |
| 7 | 指令幂等怎么保证？ | command_id 由服务端生成，设备侧存最近 100 个已执行 id；Redis 里 SETNX 做服务端幂等，TTL 5 分钟。 |
| 8 | 为什么 gRPC 不用 REST？ | deadline 能跨服务传播、protobuf 强类型、支持流式；REST 的超时语义要在业务层重写。 |
| 9 | WebSocket 断了期间的告警怎么补？ | 告警持久化在 PG，前端重连后带 last_alert_id 增量拉取；WS 只做实时推送，不做唯一数据源。 |
| 10 | 为什么 VictoriaMetrics 不用 InfluxDB？ | 单二进制、PromQL 兼容、压缩比高；InfluxDB 单机内存占用大，且我整套指标已经走 Prometheus 生态。 |
| 11 | 时序数据保留策略怎么定？ | 原始遥测 7 天，5 分钟降采样留 90 天，冷数据导 MinIO。依据：告警回溯看 7 天足够，趋势分析用降采样。 |
| 12 | 告警阈值怎么定的？会不会误报？ | 单点毛刺是噪声，用连续 6 个采样点（30s）超 70℃ 才判定；阈值来自设备规格书，不是拍脑袋。 |
| 13 | 告警风暴怎么抑制？ | Alertmanager 按 fingerprint 分组 + 5 分钟静默窗口；同一设备同类型告警 5 分钟内只发一次并累计计数。 |
| 14 | Prometheus 拉模式适合设备遥测吗？ | 设备不直接暴露端点，Go 接入服务聚合后暴露 /metrics，Prometheus 拉服务而非拉设备，这是标准 IoT 网关模式。 |
| 15 | 为什么 Loki 不用 ELK？ | 只索引标签不索引全文，单机资源占用低；机器日志查询基本都是按 device_id / trace_id 过滤，全文索引用不上。 |
| 16 | trace_id 怎么贯穿 MQTT 异步链路？ | 在遥测 payload 里带 trace_id，接入服务从消息头提取并注入 OTel context；异步场景靠消息携带而非 HTTP header 传递。 |
| 17 | Operator 解决了 Helm 解决不了的问题？ | 设备是动态 CR，需要持续 reconcile：上线自动注册影子、配置漂移自动纠正。Helm 只做一次性模板渲染，没有对账循环。 |
| 18 | reconcile 什么时候触发？冲突怎么办？ | watch CR 变更 + 定时 30s 全量对账 + 设备事件触发；用 resourceVersion 做乐观锁，冲突重试三次退避。 |
| 19 | OTA 灰度阈值怎么定？回滚怎么一致？ | 5% 批次失败率 > 10% 自动暂停；回滚时把 desired 版本改回旧值，设备重启后上报 reported，收敛不一致就告警。 |
| 20 | 200 台到 2000 台瓶颈在哪？ | 先测：Broker 连接数、批量写吞吐、Redis pipeline、PG 连接池。2000 台约 400 msg/s，单机瓶颈先出现在批量写和 PosgtreSQL 连接数。 |
| 21 | 云边断连时本地怎么自治？ | 模拟器侧缓存最近 100 条遥测和待执行指令，重连后补传；关键指令本地立即执行、事后补 ACK。 |
| 22 | 这个项目和你工作里的大屏有什么区别？ | 工作里我做业务侧的状态监控和异常发现，这个项目是我从设备接入层往上自建全链路，把异构系统数据对接、告警阈值、稳定性验收这些经验沉淀成可复用的平台能力。 |
| 23 | 代码是 AI 写的吗？你怎么证明自己懂？ | 不回避：AI 做初稿，我逐模块读源码、画时序图、写 ADR 和故障复盘。能讲清每个数字的依据和三次故障的定位过程。 |
| 24 | 重做会改什么？ | 一开始就把 trace_id 和 device_id 设计进所有消息头，不用第 6 周再补；先把压测脚本写进 CI，而不是第 10 周手工跑。 |

## 8. 五个最容易半途而废的坑

| 坑 | 表现 | 规避方式 |
|---|---|---|
| **完美主义拖死 MVP** | 第 3 周还在调 Grafana 配色，核心闭环没跑通 | 2 周内只交付 P0 五个模块，任何新想法写进 `docs/later.md` 冻结，不许插队 |
| **模拟器太假，讲不出真实问题** | 面试一问"出过什么故障"就卡壳 | 第 3、7、11 周刻意注入故障：掉线、延迟、假 ACK、固件失败，每次写复盘（现象→定位→修复→改进） |
| **堆技术但讲不出决策** | 能列一堆组件，问"为什么"就沉默 | 每个选型写一页 ADR，模板固定：背景 / 备选项 / 选择 / 依据 / 后果 |
| **中途想加 ROS2 又想做算法** | 第 6 周突然想学 Nav2，项目烂尾 | 范围冻结令：ROS2 只用到 `ros2 topic echo` 看懂通信模型，不写 C++ 节点；写在 README 第一行提醒自己 |
| **数字编不出来被追问穿帮** | 简历写 P95<800ms，一问怎么测的答不上 | 所有数字必须来自 `docs/benchmark.md`，里面存压测命令、原始输出、截图；没有实测就不写进简历 |

---

第 4–8 部分到此结束。整套 1–8 加起来就是一份完整的作战地图。
