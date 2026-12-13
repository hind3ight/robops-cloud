package main

import (
	"context"
	"encoding/json"
	"net/http"
	"sync"
	"testing"
	"time"

	paho "github.com/eclipse/paho.mqtt.golang"

	"github.com/hind3ight/robops-cloud/internal/mqtt"
)

func TestFleet50RobotsLWTAndCommandIdempotency(t *testing.T) {
	broker, err := StartEmbeddedBroker("127.0.0.1:0")
	if err != nil {
		t.Fatalf("StartEmbeddedBroker: %v", err)
	}
	defer func() { _ = broker.Close() }()

	// 启动观测端订阅 telemetry / status / event / cmd/ack
	var (
		mu             sync.Mutex
		telemetryByDev = make(map[string]mqtt.TelemetryMessage)
		statusCh       = make(chan mqtt.StatusMessage, 256)
		ackCh          = make(chan mqtt.CommandAckMessage, 32)
		overheatEvents = make(chan mqtt.EventMessage, 32)
	)

	obsOpts := paho.NewClientOptions().
		AddBroker(broker.BrokerURL()).
		SetClientID("test-observer").
		SetCleanSession(true)
	obs := paho.NewClient(obsOpts)
	if tok := obs.Connect(); !tok.WaitTimeout(3*time.Second) || tok.Error() != nil {
		t.Fatalf("connect observer: %v", tok.Error())
	}
	defer obs.Disconnect(50)

	subOrFail(t, obs, mqtt.WildcardTopic("default", mqtt.ChannelTelemetry), mqtt.QoSTelemetry, func(_ paho.Client, m paho.Message) {
		var msg mqtt.TelemetryMessage
		if json.Unmarshal(m.Payload(), &msg) == nil {
			mu.Lock()
			telemetryByDev[msg.DeviceID] = msg
			mu.Unlock()
		}
	})
	subOrFail(t, obs, mqtt.WildcardTopic("default", mqtt.ChannelStatus), mqtt.QoSStatus, func(_ paho.Client, m paho.Message) {
		var msg mqtt.StatusMessage
		if json.Unmarshal(m.Payload(), &msg) == nil {
			select {
			case statusCh <- msg:
			default:
			}
		}
	})
	subOrFail(t, obs, mqtt.WildcardTopic("default", mqtt.ChannelCommandAck), mqtt.QoSCommandAck, func(_ paho.Client, m paho.Message) {
		var msg mqtt.CommandAckMessage
		if json.Unmarshal(m.Payload(), &msg) == nil {
			ackCh <- msg
		}
	})
	subOrFail(t, obs, mqtt.WildcardTopic("default", mqtt.ChannelEvent), mqtt.QoSEvent, func(_ paho.Client, m paho.Message) {
		var msg mqtt.EventMessage
		if json.Unmarshal(m.Payload(), &msg) == nil && msg.EventType == "overheat" {
			select {
			case overheatEvents <- msg:
			default:
			}
		}
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// 1. P0-1 验收标准：启动 50 台虚拟机器人接入 Broker
	fleet, err := NewFleet(FleetConfig{
		Count:        50,
		DevicePrefix: "robot",
		BrokerURL:    broker.BrokerURL(),
		TenantID:     "default",
		DeviceSecret: "unit-test-secret",
		Interval:     120 * time.Millisecond,
		KeepAlive:    2 * time.Second,
		Firmware:     "v1.0.0",
		BaseSeed:     20261213,
	})
	if err != nil {
		t.Fatalf("NewFleet: %v", err)
	}
	if err := fleet.Start(ctx); err != nil {
		t.Fatalf("fleet.Start: %v", err)
	}
	defer fleet.Stop()

	ctrl, err := StartControlServer("127.0.0.1:0", fleet)
	if err != nil {
		t.Fatalf("StartControlServer: %v", err)
	}
	defer func() { _ = ctrl.Close() }()

	if got := fleet.OnlineCount(); got != 50 {
		t.Fatalf("expected 50 online robots, got %d", got)
	}

	// 等待 50 台机器人全部上报至少 1 条遥测
	waitUntil(t, 3*time.Second, "all 50 robots publish telemetry", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(telemetryByDev) == 50
	})

	mu.Lock()
	sample := telemetryByDev["robot-001"]
	mu.Unlock()
	if len(sample.TraceID) != 32 || sample.Seq < 1 || sample.Battery <= 0 {
		t.Fatalf("unexpected telemetry sample for robot-001: %+v", sample)
	}

	// 2. P0-1 验收标准：手动 kill 一台（通过控制接口掐断底层连接），5s 内触发 LWT 离线事件
	killStart := time.Now()
	resp, err := http.Post("http://"+ctrl.Addr()+"/robots/robot-007/kill", "application/json", nil)
	if err != nil {
		t.Fatalf("POST /robots/robot-007/kill: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("kill status code = %d, want 200", resp.StatusCode)
	}

	lwtDeadline := time.After(5 * time.Second)
	gotLWT := false
	for !gotLWT {
		select {
		case st := <-statusCh:
			if st.DeviceID == "robot-007" && st.Status == mqtt.StateOffline && st.Reason == "lwt_unexpected_disconnect" {
				gotLWT = true
				elapsed := time.Since(killStart)
				if elapsed >= 5*time.Second {
					t.Fatalf("LWT took %s, expected < 5s", elapsed)
				}
			}
		case <-lwtDeadline:
			t.Fatal("timed out (>5s) waiting for LWT offline message for robot-007")
		}
	}

	// 恢复 robot-007 并确认重新上线
	revResp, err := http.Post("http://"+ctrl.Addr()+"/robots/robot-007/revive", "application/json", nil)
	if err != nil {
		t.Fatalf("POST /robots/robot-007/revive: %v", err)
	}
	_ = revResp.Body.Close()
	waitUntil(t, 3*time.Second, "robot-007 revived online", func() bool {
		return fleet.OnlineCount() == 50
	})

	// 3. 验证指令下发 ACK 回调 + 设备侧幂等（重复 command_id 不重复执行）
	cmd := mqtt.CommandMessage{
		CommandID: "cmd-ota-001",
		TraceID:   mqtt.NewTraceID(),
		TenantID:  "default",
		DeviceID:  "robot-001",
		Type:      "ota_upgrade",
		Params:    map[string]string{"version": "v1.1.0"},
		Timestamp: time.Now().UnixMilli(),
	}
	cmdBytes, _ := json.Marshal(cmd)
	pubTok := obs.Publish(mqtt.CommandTopic("default", "robot-001"), mqtt.QoSCommand, false, cmdBytes)
	pubTok.WaitTimeout(2 * time.Second)

	ack1 := recvAck(t, ackCh)
	ack2 := recvAck(t, ackCh)
	if ack1.Status != mqtt.CmdStatusAcked || ack2.Status != mqtt.CmdStatusDone || ack2.Duplicate {
		t.Fatalf("unexpected first command acks: %+v, %+v", ack1, ack2)
	}

	// 重发同一 command_id，验证幂等拦截
	dupTok := obs.Publish(mqtt.CommandTopic("default", "robot-001"), mqtt.QoSCommand, false, cmdBytes)
	dupTok.WaitTimeout(2 * time.Second)
	dupAck := recvAck(t, ackCh)
	if !dupAck.Duplicate || dupAck.Status != mqtt.CmdStatusDone {
		t.Fatalf("expected duplicate command ack, got %+v", dupAck)
	}
	if snap := fleet.robots["robot-001"].Snapshot(); snap.ExecutedCmds != 1 || snap.Firmware != "v1.1.0" {
		t.Fatalf("expected ExecutedCmds=1 and Firmware=v1.1.0, got %+v", snap)
	}

	// 4. 验证高温故障注入（>70℃）触发高温遥测与告警事件
	ohResp, err := http.Post("http://"+ctrl.Addr()+"/robots/robot-002/overheat?temp=79.5", "application/json", nil)
	if err != nil {
		t.Fatalf("POST overheat: %v", err)
	}
	_ = ohResp.Body.Close()

	select {
	case ev := <-overheatEvents:
		if ev.DeviceID != "robot-002" {
			t.Fatalf("unexpected overheat device: %+v", ev)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for overheat critical event")
	}
}

func subOrFail(t *testing.T, c paho.Client, topic string, qos byte, cb paho.MessageHandler) {
	t.Helper()
	tok := c.Subscribe(topic, qos, cb)
	if !tok.WaitTimeout(3*time.Second) || tok.Error() != nil {
		t.Fatalf("subscribe %s: %v", topic, tok.Error())
	}
}

func recvAck(t *testing.T, ch <-chan mqtt.CommandAckMessage) mqtt.CommandAckMessage {
	t.Helper()
	select {
	case msg := <-ch:
		return msg
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for command ack")
		return mqtt.CommandAckMessage{}
	}
}

func waitUntil(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}
