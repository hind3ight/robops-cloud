package mqtt

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
)

// ClientID 生成设备唯一 MQTT ClientID：{tenantId}:{deviceId}。
func ClientID(tenantID, deviceID string) string {
	return fmt.Sprintf("%s:%s", tenantID, deviceID)
}

// SignDeviceToken 基于主密钥生成一机一密 HMAC-SHA256 Token。
// 当 secret 为空时返回空字符串，兼容本地免密开发模式。
func SignDeviceToken(tenantID, deviceID, secret string) string {
	if secret == "" {
		return ""
	}
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write([]byte(ClientID(tenantID, deviceID)))
	return hex.EncodeToString(mac.Sum(nil))
}

// VerifyDeviceToken 常量时间校验设备一机一密 Token。
func VerifyDeviceToken(tenantID, deviceID, token, secret string) bool {
	if secret == "" {
		return true
	}
	expected := SignDeviceToken(tenantID, deviceID, secret)
	return hmac.Equal([]byte(expected), []byte(token))
}
