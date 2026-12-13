package mqtt

import "testing"

func TestTopicBuildAndParse(t *testing.T) {
	cases := []struct {
		topic   string
		channel Channel
	}{
		{TelemetryTopic("default", "robot-001"), ChannelTelemetry},
		{EventTopic("default", "robot-001"), ChannelEvent},
		{CommandTopic("default", "robot-001"), ChannelCommand},
		{CommandAckTopic("default", "robot-001"), ChannelCommandAck},
		{StatusTopic("default", "robot-001"), ChannelStatus},
	}

	for _, tc := range cases {
		parsed, err := ParseDeviceTopic(tc.topic)
		if err != nil {
			t.Fatalf("ParseDeviceTopic(%q) unexpected error: %v", tc.topic, err)
		}
		if parsed.TenantID != "default" || parsed.DeviceID != "robot-001" || parsed.Channel != tc.channel {
			t.Fatalf("ParseDeviceTopic(%q) = %+v, want tenant=default device=robot-001 channel=%s", tc.topic, parsed, tc.channel)
		}
	}

	if got := OTABatchTopic("default", "batch-20261213"); got != "robots/default/ota/batch-20261213" {
		t.Fatalf("OTABatchTopic = %q", got)
	}
	if _, err := ParseDeviceTopic("robots/default/ota/batch-1"); err == nil {
		t.Fatal("expected error when parsing OTA topic as device topic")
	}
}

func TestDeviceTokenSignAndVerify(t *testing.T) {
	secret := "robops-dev-secret"
	token := SignDeviceToken("tenant-a", "robot-042", secret)
	if token == "" {
		t.Fatal("expected non-empty HMAC token")
	}
	if !VerifyDeviceToken("tenant-a", "robot-042", token, secret) {
		t.Fatal("expected valid token to pass verification")
	}
	if VerifyDeviceToken("tenant-a", "robot-043", token, secret) {
		t.Fatal("expected token for another device to fail verification")
	}
	if VerifyDeviceToken("tenant-a", "robot-042", "tampered", secret) {
		t.Fatal("expected tampered token to fail verification")
	}
}

func TestNewTraceID(t *testing.T) {
	id1 := NewTraceID()
	id2 := NewTraceID()
	if len(id1) != 32 || len(id2) != 32 {
		t.Fatalf("expected 32-char trace_id, got %q and %q", id1, id2)
	}
	if id1 == id2 {
		t.Fatalf("expected distinct trace_ids, got %q", id1)
	}
}
