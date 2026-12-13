package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math"
	"math/rand"
	"net"
	"net/url"
	"strconv"
	"sync"
	"time"

	paho "github.com/eclipse/paho.mqtt.golang"

	"github.com/hind3ight/robops-cloud/internal/mqtt"
)

const maxExecutedCommandHistory = 100

// RobotConfig 定义单台虚拟机器人的运行配置。
type RobotConfig struct {
	BrokerURL    string
	TenantID     string
	DeviceID     string
	DeviceSecret string
	Interval     time.Duration
	KeepAlive    time.Duration
	Firmware     string
	Seed         int64
}

// RobotSnapshot 表示机器人的线程安全运行时快照（用于状态查询与测试断言）。
type RobotSnapshot struct {
	DeviceID         string    `json:"device_id"`
	TenantID         string    `json:"tenant_id"`
	Online           bool      `json:"online"`
	Killed           bool      `json:"killed"`
	Seq              uint64    `json:"seq"`
	Battery          float64   `json:"battery"`
	Pose             mqtt.Pose `json:"pose"`
	Temp             float64   `json:"temp"`
	OverheatInjected bool      `json:"overheat_injected"`
	NetRTTMs         float64   `json:"net_rtt_ms"`
	Firmware         string    `json:"firmware"`
	ExecutedCmds     int       `json:"executed_cmds"`
	LastTelemetryAt  int64     `json:"last_telemetry_at"`
}

// SimRobot 模拟单台接入 MQTT 的机器人设备。
type SimRobot struct {
	cfg RobotConfig

	mu              sync.Mutex
	rng             *rand.Rand
	client          paho.Client
	rawConn         net.Conn
	online          bool
	killed          bool
	seq             uint64
	battery         float64
	pose            mqtt.Pose
	temp            float64
	overheatTemp    *float64
	netRTTMs        float64
	firmware        string
	lastTelemetryAt int64

	// 设备侧最近 100 条已执行 command_id 环形缓存（保障断网重传时的指令幂等）。
	cmdHistory []string
	cmdSet     map[string]struct{}
	execCount  int

	stopCh   chan struct{}
	wg       sync.WaitGroup
	stopOnce sync.Once
}

// NewSimRobot 初始化一台带随机游走初值的虚拟机器人。
func NewSimRobot(cfg RobotConfig) *SimRobot {
	if cfg.Interval <= 0 {
		cfg.Interval = 5 * time.Second
	}
	if cfg.KeepAlive < 2*time.Second {
		cfg.KeepAlive = 3 * time.Second
	}
	if cfg.Firmware == "" {
		cfg.Firmware = "v1.0.0"
	}
	if cfg.Seed == 0 {
		cfg.Seed = time.Now().UnixNano()
	}

	rng := rand.New(rand.NewSource(cfg.Seed))
	return &SimRobot{
		cfg:        cfg,
		rng:        rng,
		battery:    round2(70 + rng.Float64()*30),
		pose:       mqtt.Pose{X: round2((rng.Float64() - 0.5) * 20), Y: round2((rng.Float64() - 0.5) * 20), Yaw: round2((rng.Float64() - 0.5) * 2 * math.Pi)},
		temp:       round2(42 + rng.Float64()*8),
		netRTTMs:   round2(10 + rng.Float64()*15),
		firmware:   cfg.Firmware,
		cmdHistory: make([]string, 0, maxExecutedCommandHistory),
		cmdSet:     make(map[string]struct{}, maxExecutedCommandHistory),
		stopCh:     make(chan struct{}),
	}
}

// Start 建立 MQTT 连接（携带一机一密 Token 与 LWT 遗嘱消息）并启动周期遥测协程。
func (r *SimRobot) Start(ctx context.Context) error {
	if err := r.connectClient(); err != nil {
		return err
	}

	r.wg.Add(1)
	go r.telemetryLoop(ctx)
	return nil
}

func (r *SimRobot) connectClient() error {
	lwtPayload, err := json.Marshal(mqtt.StatusMessage{
		TraceID:   mqtt.NewTraceID(),
		TenantID:  r.cfg.TenantID,
		DeviceID:  r.cfg.DeviceID,
		Status:    mqtt.StateOffline,
		Reason:    "lwt_unexpected_disconnect",
		Firmware:  r.currentFirmware(),
		Timestamp: time.Now().UnixMilli(),
	})
	if err != nil {
		return fmt.Errorf("marshal lwt payload: %w", err)
	}

	opts := paho.NewClientOptions().
		AddBroker(r.cfg.BrokerURL).
		SetClientID(mqtt.ClientID(r.cfg.TenantID, r.cfg.DeviceID)).
		SetCleanSession(true).
		SetKeepAlive(r.cfg.KeepAlive).
		SetPingTimeout(2 * time.Second).
		SetConnectTimeout(5 * time.Second).
		SetAutoReconnect(true).
		SetMaxReconnectInterval(5 * time.Second).
		SetWill(
			mqtt.StatusTopic(r.cfg.TenantID, r.cfg.DeviceID),
			string(lwtPayload),
			mqtt.QoSStatus,
			true,
		)

	if token := mqtt.SignDeviceToken(r.cfg.TenantID, r.cfg.DeviceID, r.cfg.DeviceSecret); token != "" {
		opts.SetUsername(r.cfg.DeviceID)
		opts.SetPassword(token)
	}

	// 捕获底层 TCP 连接，用于 ForceKill 时直接掐断 Socket（不发 MQTT DISCONNECT），真实触发 Broker LWT。
	opts.SetCustomOpenConnectionFn(func(uri *url.URL, options paho.ClientOptions) (net.Conn, error) {
		r.mu.Lock()
		killed := r.killed
		r.mu.Unlock()
		if killed {
			return nil, errors.New("simulated robot is killed")
		}

		timeout := options.ConnectTimeout
		if timeout <= 0 {
			timeout = 5 * time.Second
		}
		conn, err := net.DialTimeout("tcp", uri.Host, timeout)
		if err != nil {
			return nil, err
		}

		r.mu.Lock()
		if r.killed {
			r.mu.Unlock()
			_ = conn.Close()
			return nil, errors.New("simulated robot was killed during dial")
		}
		r.rawConn = conn
		r.mu.Unlock()
		return conn, nil
	})

	opts.SetOnConnectHandler(func(c paho.Client) {
		r.mu.Lock()
		if r.killed {
			r.mu.Unlock()
			return
		}
		r.online = true
		fw := r.firmware
		r.mu.Unlock()

		// 1. 订阅下行指令 Topic (QoS1)
		cmdTopic := mqtt.CommandTopic(r.cfg.TenantID, r.cfg.DeviceID)
		c.Subscribe(cmdTopic, mqtt.QoSCommand, r.handleCommand)

		// 2. 发布 retain=true 的 online 状态，覆盖上次遗留的 LWT offline
		r.publishJSON(
			c,
			mqtt.StatusTopic(r.cfg.TenantID, r.cfg.DeviceID),
			mqtt.QoSStatus,
			true,
			mqtt.StatusMessage{
				TraceID:   mqtt.NewTraceID(),
				TenantID:  r.cfg.TenantID,
				DeviceID:  r.cfg.DeviceID,
				Status:    mqtt.StateOnline,
				Reason:    "connected",
				Firmware:  fw,
				Timestamp: time.Now().UnixMilli(),
			},
		)

		// 3. 发布设备上线事件 (QoS0)
		r.publishJSON(
			c,
			mqtt.EventTopic(r.cfg.TenantID, r.cfg.DeviceID),
			mqtt.QoSEvent,
			false,
			mqtt.EventMessage{
				TraceID:   mqtt.NewTraceID(),
				TenantID:  r.cfg.TenantID,
				DeviceID:  r.cfg.DeviceID,
				EventType: "boot",
				Severity:  "info",
				Detail:    "robot connected and online",
				Timestamp: time.Now().UnixMilli(),
			},
		)
	})

	opts.SetConnectionLostHandler(func(_ paho.Client, _ error) {
		r.mu.Lock()
		r.online = false
		r.mu.Unlock()
	})

	client := paho.NewClient(opts)
	tok := client.Connect()
	if !tok.WaitTimeout(5 * time.Second) {
		return fmt.Errorf("connect robot %s timeout", r.cfg.DeviceID)
	}
	if err := tok.Error(); err != nil {
		return fmt.Errorf("connect robot %s: %w", r.cfg.DeviceID, err)
	}

	r.mu.Lock()
	r.client = client
	r.mu.Unlock()
	return nil
}

func (r *SimRobot) telemetryLoop(ctx context.Context) {
	defer r.wg.Done()

	// 上线后立即上报首帧遥测，方便启动即观测
	r.publishTelemetryTick()

	ticker := time.NewTicker(r.cfg.Interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-r.stopCh:
			return
		case <-ticker.C:
			r.publishTelemetryTick()
		}
	}
}

func (r *SimRobot) publishTelemetryTick() {
	r.mu.Lock()
	if r.killed || !r.online || r.client == nil || !r.client.IsConnectionOpen() {
		r.mu.Unlock()
		return
	}

	r.seq++
	// Battery 随机缓慢消耗，低于 5% 时模拟回充至 100%
	r.battery -= 0.05 + r.rng.Float64()*0.15
	lowBattery := false
	if r.battery < 5.0 {
		r.battery = 100.0
	} else if r.battery < 15.0 {
		lowBattery = true
	}
	r.battery = round2(r.battery)

	// Pose 二维随机游走（限制在 [-50, 50] 厂区坐标内）
	r.pose.Yaw = normalizeAngle(r.pose.Yaw + (r.rng.Float64()-0.5)*0.4)
	step := 0.2 + r.rng.Float64()*0.6
	r.pose.X = clamp(round2(r.pose.X+math.Cos(r.pose.Yaw)*step), -50, 50)
	r.pose.Y = clamp(round2(r.pose.Y+math.Sin(r.pose.Yaw)*step), -50, 50)
	r.pose.Yaw = round2(r.pose.Yaw)

	// Temp：正常围绕 46℃ 均值回归；若注入了高温故障则维持在目标高温附近
	overheated := false
	if r.overheatTemp != nil {
		r.temp = round2(*r.overheatTemp + (r.rng.Float64()-0.5)*1.0)
		overheated = r.temp > 70.0
	} else {
		drift := (46.0-r.temp)*0.2 + (r.rng.Float64()-0.5)*2.0
		r.temp = clamp(round2(r.temp+drift), 35.0, 62.0)
	}

	// NetRTT：8~35ms 正常抖动
	r.netRTTMs = clamp(round2(r.netRTTMs+(16.0-r.netRTTMs)*0.3+(r.rng.Float64()-0.5)*6.0), 4.0, 120.0)
	nowMs := time.Now().UnixMilli()
	r.lastTelemetryAt = nowMs

	msg := mqtt.TelemetryMessage{
		TraceID:   mqtt.NewTraceID(),
		TenantID:  r.cfg.TenantID,
		DeviceID:  r.cfg.DeviceID,
		Seq:       r.seq,
		Timestamp: nowMs,
		Battery:   r.battery,
		Pose:      r.pose,
		Temp:      r.temp,
		NetRTTMs:  r.netRTTMs,
		Firmware:  r.firmware,
	}
	client := r.client
	currentTemp := r.temp
	currentBattery := r.battery
	r.mu.Unlock()

	r.publishJSON(client, mqtt.TelemetryTopic(r.cfg.TenantID, r.cfg.DeviceID), mqtt.QoSTelemetry, false, msg)

	if overheated {
		r.publishJSON(client, mqtt.EventTopic(r.cfg.TenantID, r.cfg.DeviceID), mqtt.QoSEvent, false, mqtt.EventMessage{
			TraceID:   msg.TraceID,
			TenantID:  r.cfg.TenantID,
			DeviceID:  r.cfg.DeviceID,
			EventType: "overheat",
			Severity:  "critical",
			Detail:    fmt.Sprintf("motor temperature %.2fC exceeds 70C threshold", currentTemp),
			Timestamp: nowMs,
		})
	} else if lowBattery {
		r.publishJSON(client, mqtt.EventTopic(r.cfg.TenantID, r.cfg.DeviceID), mqtt.QoSEvent, false, mqtt.EventMessage{
			TraceID:   msg.TraceID,
			TenantID:  r.cfg.TenantID,
			DeviceID:  r.cfg.DeviceID,
			EventType: "low_battery",
			Severity:  "warn",
			Detail:    fmt.Sprintf("battery low at %.2f%%", currentBattery),
			Timestamp: nowMs,
		})
	}
}

func (r *SimRobot) handleCommand(c paho.Client, m paho.Message) {
	var cmd mqtt.CommandMessage
	if err := json.Unmarshal(m.Payload(), &cmd); err != nil {
		log.Printf("[sim][%s] invalid command payload: %v", r.cfg.DeviceID, err)
		return
	}
	if cmd.TraceID == "" {
		cmd.TraceID = mqtt.NewTraceID()
	}
	ackTopic := mqtt.CommandAckTopic(r.cfg.TenantID, r.cfg.DeviceID)

	// 设备侧幂等校验（最近 100 个已执行 command_id）
	r.mu.Lock()
	if cmd.CommandID != "" {
		if _, exists := r.cmdSet[cmd.CommandID]; exists {
			r.mu.Unlock()
			r.publishJSON(c, ackTopic, mqtt.QoSCommandAck, false, mqtt.CommandAckMessage{
				CommandID: cmd.CommandID,
				TraceID:   cmd.TraceID,
				TenantID:  r.cfg.TenantID,
				DeviceID:  r.cfg.DeviceID,
				Status:    mqtt.CmdStatusDone,
				Duplicate: true,
				Message:   "duplicate command ignored by device idempotency cache",
				Timestamp: time.Now().UnixMilli(),
			})
			return
		}
	}
	r.mu.Unlock()

	// 1. 收到指令立即回传 acked
	r.publishJSON(c, ackTopic, mqtt.QoSCommandAck, false, mqtt.CommandAckMessage{
		CommandID: cmd.CommandID,
		TraceID:   cmd.TraceID,
		TenantID:  r.cfg.TenantID,
		DeviceID:  r.cfg.DeviceID,
		Status:    mqtt.CmdStatusAcked,
		Message:   "command received",
		Timestamp: time.Now().UnixMilli(),
	})

	// 2. 执行模拟动作
	resultMsg := r.executeSimulatedCommand(cmd)

	// 3. 记录幂等缓存并回传 done
	r.mu.Lock()
	r.recordExecutedCommandLocked(cmd.CommandID)
	r.execCount++
	r.mu.Unlock()

	r.publishJSON(c, ackTopic, mqtt.QoSCommandAck, false, mqtt.CommandAckMessage{
		CommandID: cmd.CommandID,
		TraceID:   cmd.TraceID,
		TenantID:  r.cfg.TenantID,
		DeviceID:  r.cfg.DeviceID,
		Status:    mqtt.CmdStatusDone,
		Message:   resultMsg,
		Timestamp: time.Now().UnixMilli(),
	})
}

func (r *SimRobot) executeSimulatedCommand(cmd mqtt.CommandMessage) string {
	switch cmd.Type {
	case "ping":
		return "pong"
	case "reboot":
		return "simulated reboot completed"
	case "inject_overheat":
		target := 78.5
		if v, ok := cmd.Params["temp"]; ok {
			if parsed, err := strconv.ParseFloat(v, 64); err == nil {
				target = parsed
			}
		}
		r.SetOverheat(target)
		return fmt.Sprintf("overheat injected at %.1fC", target)
	case "clear_overheat":
		r.ClearOverheat()
		return "overheat cleared"
	case "ota_upgrade":
		if ver := cmd.Params["version"]; ver != "" {
			r.mu.Lock()
			r.firmware = ver
			r.mu.Unlock()
			return fmt.Sprintf("upgraded firmware to %s", ver)
		}
		return "ota_upgrade missing version param"
	default:
		return fmt.Sprintf("executed %s", cmd.Type)
	}
}

func (r *SimRobot) recordExecutedCommandLocked(cmdID string) {
	if cmdID == "" {
		return
	}
	if len(r.cmdHistory) >= maxExecutedCommandHistory {
		oldest := r.cmdHistory[0]
		r.cmdHistory = r.cmdHistory[1:]
		delete(r.cmdSet, oldest)
	}
	r.cmdHistory = append(r.cmdHistory, cmdID)
	r.cmdSet[cmdID] = struct{}{}
}

// ForceKill 模拟单台机器人意外掉电 / kill -9：
// 直接关闭底层 TCP 连接且不发送 MQTT DISCONNECT 报文，使 Broker 立即触发 LWT 离线遗嘱。
func (r *SimRobot) ForceKill() error {
	r.mu.Lock()
	r.killed = true
	r.online = false
	conn := r.rawConn
	r.rawConn = nil
	r.mu.Unlock()

	if conn != nil {
		return conn.Close()
	}
	return nil
}

// Revive 恢复一台被 ForceKill 的虚拟机器人重新上线。
func (r *SimRobot) Revive() error {
	r.mu.Lock()
	wasKilled := r.killed
	oldClient := r.client
	r.killed = false
	r.client = nil
	r.mu.Unlock()

	if !wasKilled {
		return nil
	}
	if oldClient != nil {
		oldClient.Disconnect(10)
	}
	return r.connectClient()
}

// SetOverheat 注入高温故障（例如 78.5℃，用于第 3 周告警闭环验证）。
func (r *SimRobot) SetOverheat(temp float64) {
	r.mu.Lock()
	t := temp
	r.overheatTemp = &t
	r.temp = round2(temp)
	r.mu.Unlock()
}

// ClearOverheat 解除高温故障注入，恢复正常温度随机游走。
func (r *SimRobot) ClearOverheat() {
	r.mu.Lock()
	r.overheatTemp = nil
	r.mu.Unlock()
}

// Snapshot 获取当前机器人状态快照。
func (r *SimRobot) Snapshot() RobotSnapshot {
	r.mu.Lock()
	defer r.mu.Unlock()
	return RobotSnapshot{
		DeviceID:         r.cfg.DeviceID,
		TenantID:         r.cfg.TenantID,
		Online:           r.online,
		Killed:           r.killed,
		Seq:              r.seq,
		Battery:          r.battery,
		Pose:             r.pose,
		Temp:             r.temp,
		OverheatInjected: r.overheatTemp != nil,
		NetRTTMs:         r.netRTTMs,
		Firmware:         r.firmware,
		ExecutedCmds:     r.execCount,
		LastTelemetryAt:  r.lastTelemetryAt,
	}
}

// Stop 优雅关闭机器人模拟器并主动上报正常离线状态。
func (r *SimRobot) Stop() {
	r.stopOnce.Do(func() {
		close(r.stopCh)
	})
	r.wg.Wait()

	r.mu.Lock()
	client := r.client
	killed := r.killed
	fw := r.firmware
	r.online = false
	r.mu.Unlock()

	if client != nil && !killed && client.IsConnectionOpen() {
		r.publishJSON(
			client,
			mqtt.StatusTopic(r.cfg.TenantID, r.cfg.DeviceID),
			mqtt.QoSStatus,
			true,
			mqtt.StatusMessage{
				TraceID:   mqtt.NewTraceID(),
				TenantID:  r.cfg.TenantID,
				DeviceID:  r.cfg.DeviceID,
				Status:    mqtt.StateOffline,
				Reason:    "graceful_shutdown",
				Firmware:  fw,
				Timestamp: time.Now().UnixMilli(),
			},
		)
		client.Disconnect(100)
	}
}

func (r *SimRobot) currentFirmware() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.firmware
}

func (r *SimRobot) publishJSON(c paho.Client, topic string, qos byte, retain bool, payload any) {
	if c == nil || !c.IsConnectionOpen() {
		return
	}
	data, err := json.Marshal(payload)
	if err != nil {
		log.Printf("[sim][%s] marshal payload for %s failed: %v", r.cfg.DeviceID, topic, err)
		return
	}
	tok := c.Publish(topic, qos, retain, data)
	tok.WaitTimeout(2 * time.Second)
}

func round2(v float64) float64 {
	return math.Round(v*100) / 100
}

func clamp(v, lo, hi float64) float64 {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}

func normalizeAngle(rad float64) float64 {
	for rad > math.Pi {
		rad -= 2 * math.Pi
	}
	for rad < -math.Pi {
		rad += 2 * math.Pi
	}
	return rad
}
