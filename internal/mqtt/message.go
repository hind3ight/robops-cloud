package mqtt

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"time"
)

// 设备状态枚举（对应设备影子状态机 online / offline / fault）。
const (
	StateOnline  = "online"
	StateOffline = "offline"
	StateFault   = "fault"
)

// 指令回执状态枚举。
const (
	CmdStatusAcked  = "acked"
	CmdStatusDone   = "done"
	CmdStatusFailed = "failed"
)

// Pose 表示机器人在二维平面上的位姿。
type Pose struct {
	X   float64 `json:"x"`
	Y   float64 `json:"y"`
	Yaw float64 `json:"yaw"`
}

// TelemetryMessage 对应 robots/{tenantId}/{deviceId}/telemetry 消息体。
// 从第 1 周起内置 trace_id、device_id 与单调递增 seq（用于 QoS1 去重与 OTel 链路追踪）。
type TelemetryMessage struct {
	TraceID   string  `json:"trace_id"`
	TenantID  string  `json:"tenant_id"`
	DeviceID  string  `json:"device_id"`
	Seq       uint64  `json:"seq"`
	Timestamp int64   `json:"timestamp"`
	Battery   float64 `json:"battery"`
	Pose      Pose    `json:"pose"`
	Temp      float64 `json:"temp"`
	NetRTTMs  float64 `json:"net_rtt_ms"`
	Firmware  string  `json:"firmware"`
}

// StatusMessage 对应 robots/{tenantId}/{deviceId}/status (QoS1, retain=true) 与 LWT 遗嘱消息。
type StatusMessage struct {
	TraceID   string `json:"trace_id"`
	TenantID  string `json:"tenant_id"`
	DeviceID  string `json:"device_id"`
	Status    string `json:"status"`
	Reason    string `json:"reason,omitempty"`
	Firmware  string `json:"firmware,omitempty"`
	Timestamp int64  `json:"timestamp"`
}

// EventMessage 对应 robots/{tenantId}/{deviceId}/event (QoS0, retain=false)。
type EventMessage struct {
	TraceID   string `json:"trace_id"`
	TenantID  string `json:"tenant_id"`
	DeviceID  string `json:"device_id"`
	EventType string `json:"event_type"`
	Severity  string `json:"severity"`
	Detail    string `json:"detail,omitempty"`
	Timestamp int64  `json:"timestamp"`
}

// CommandMessage 对应 robots/{tenantId}/{deviceId}/cmd (QoS1)。
type CommandMessage struct {
	CommandID string            `json:"command_id"`
	TraceID   string            `json:"trace_id"`
	TenantID  string            `json:"tenant_id"`
	DeviceID  string            `json:"device_id"`
	Type      string            `json:"type"`
	Params    map[string]string `json:"params,omitempty"`
	Timestamp int64             `json:"timestamp"`
}

// CommandAckMessage 对应 robots/{tenantId}/{deviceId}/cmd/ack (QoS1)。
type CommandAckMessage struct {
	CommandID string `json:"command_id"`
	TraceID   string `json:"trace_id"`
	TenantID  string `json:"tenant_id"`
	DeviceID  string `json:"device_id"`
	Status    string `json:"status"`
	Duplicate bool   `json:"duplicate,omitempty"`
	Message   string `json:"message,omitempty"`
	Timestamp int64  `json:"timestamp"`
}

// NewTraceID 生成 32 位十六进制 trace_id（兼容 W3C TraceContext / OpenTelemetry）。
func NewTraceID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("%032x", time.Now().UnixNano())
	}
	return hex.EncodeToString(b[:])
}
