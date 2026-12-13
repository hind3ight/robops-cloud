package mqtt

import (
	"fmt"
	"strings"
)

// MQTT QoS 分级策略（对应 docs/plan.md 第 3、4 节）。
const (
	QoSEvent      byte = 0 // 日志类事件尽力而为，真正的状态变化走 retain + LWT
	QoSTelemetry  byte = 1 // 遥测至少一次，消费端配合 deviceId + seq 去重
	QoSCommand    byte = 1 // 下行指令至少一次，配合业务层 cmd/ack 确认执行
	QoSCommandAck byte = 1 // 指令回执至少一次
	QoSStatus     byte = 1 // 在线状态与 LWT 遗嘱消息，配合 retain=true
	QoSOTA        byte = 1 // OTA 灰度批次广播
)

// Channel 表示设备四级/五级 Topic 的通道类型。
type Channel string

const (
	ChannelTelemetry  Channel = "telemetry"
	ChannelEvent      Channel = "event"
	ChannelCommand    Channel = "cmd"
	ChannelCommandAck Channel = "cmd/ack"
	ChannelStatus     Channel = "status"
)

// TelemetryTopic: robots/{tenantId}/{deviceId}/telemetry (QoS1, retain=false)
func TelemetryTopic(tenantID, deviceID string) string {
	return fmt.Sprintf("robots/%s/%s/telemetry", tenantID, deviceID)
}

// EventTopic: robots/{tenantId}/{deviceId}/event (QoS0, retain=false)
func EventTopic(tenantID, deviceID string) string {
	return fmt.Sprintf("robots/%s/%s/event", tenantID, deviceID)
}

// CommandTopic: robots/{tenantId}/{deviceId}/cmd (QoS1, retain=false)
func CommandTopic(tenantID, deviceID string) string {
	return fmt.Sprintf("robots/%s/%s/cmd", tenantID, deviceID)
}

// CommandAckTopic: robots/{tenantId}/{deviceId}/cmd/ack (QoS1, retain=false)
func CommandAckTopic(tenantID, deviceID string) string {
	return fmt.Sprintf("robots/%s/%s/cmd/ack", tenantID, deviceID)
}

// StatusTopic: robots/{tenantId}/{deviceId}/status (QoS1, retain=true, LWT)
func StatusTopic(tenantID, deviceID string) string {
	return fmt.Sprintf("robots/%s/%s/status", tenantID, deviceID)
}

// OTABatchTopic: robots/{tenantId}/ota/{batchId} (QoS1, retain=false)
func OTABatchTopic(tenantID, batchID string) string {
	return fmt.Sprintf("robots/%s/ota/%s", tenantID, batchID)
}

// WildcardTopic 生成服务端订阅用的通配 Topic；tenantID 为空时订阅全部租户。
func WildcardTopic(tenantID string, ch Channel) string {
	if tenantID == "" {
		tenantID = "+"
	}
	return fmt.Sprintf("robots/%s/+/%s", tenantID, ch)
}

// ParsedTopic 表示从设备 Topic 解析出的租户、设备与通道。
type ParsedTopic struct {
	TenantID string
	DeviceID string
	Channel  Channel
}

// ParseDeviceTopic 解析形如 robots/{tenantId}/{deviceId}/{channel...} 的 Topic。
func ParseDeviceTopic(topic string) (ParsedTopic, error) {
	parts := strings.Split(topic, "/")
	if len(parts) < 4 || parts[0] != "robots" {
		return ParsedTopic{}, fmt.Errorf("invalid robot topic %q", topic)
	}
	tenantID := parts[1]
	deviceID := parts[2]
	if tenantID == "" || deviceID == "" || tenantID == "ota" || deviceID == "ota" {
		return ParsedTopic{}, fmt.Errorf("invalid tenant or device in topic %q", topic)
	}

	rawChannel := strings.Join(parts[3:], "/")
	switch Channel(rawChannel) {
	case ChannelTelemetry, ChannelEvent, ChannelCommand, ChannelCommandAck, ChannelStatus:
		return ParsedTopic{
			TenantID: tenantID,
			DeviceID: deviceID,
			Channel:  Channel(rawChannel),
		}, nil
	default:
		return ParsedTopic{}, fmt.Errorf("unsupported topic channel %q in %q", rawChannel, topic)
	}
}
