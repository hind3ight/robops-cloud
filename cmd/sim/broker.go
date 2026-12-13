package main

import (
	"fmt"
	"io"
	"log/slog"
	"net"

	mochi "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/hooks/auth"
	"github.com/mochi-mqtt/server/v2/listeners"
)

// EmbeddedBroker 封装进程内轻量级 MQTT v3.1.1/v5 Broker，
// 用于无 Docker 设备本地开发（--embedded-broker）与自动化联调测试。
type EmbeddedBroker struct {
	server *mochi.Server
	addr   string
}

// StartEmbeddedBroker 在 listenAddr（例如 "127.0.0.1:1883" 或 "127.0.0.1:0"）启动内置 MQTT Broker。
func StartEmbeddedBroker(listenAddr string) (*EmbeddedBroker, error) {
	resolvedAddr, err := resolveListenAddr(listenAddr)
	if err != nil {
		return nil, err
	}

	quietLogger := slog.New(slog.NewTextHandler(io.Discard, nil))
	srv := mochi.New(&mochi.Options{
		InlineClient: true,
		Logger:       quietLogger,
	})

	if err := srv.AddHook(new(auth.AllowHook), nil); err != nil {
		return nil, fmt.Errorf("add allow hook: %w", err)
	}

	tcp := listeners.NewTCP(listeners.Config{
		ID:      "tcp-main",
		Address: resolvedAddr,
	})
	if err := srv.AddListener(tcp); err != nil {
		return nil, fmt.Errorf("add tcp listener on %s: %w", resolvedAddr, err)
	}

	go func() {
		_ = srv.Serve()
	}()

	return &EmbeddedBroker{
		server: srv,
		addr:   resolvedAddr,
	}, nil
}

// BrokerURL 返回可供 Paho 客户端连接的 tcp:// 地址。
func (b *EmbeddedBroker) BrokerURL() string {
	return "tcp://" + b.addr
}

// Server 返回底层 Mochi MQTT Server 实例（便于测试检查在线 Client 数量）。
func (b *EmbeddedBroker) Server() *mochi.Server {
	return b.server
}

// Close 关闭内置 MQTT Broker。
func (b *EmbeddedBroker) Close() error {
	if b == nil || b.server == nil {
		return nil
	}
	return b.server.Close()
}

func resolveListenAddr(addr string) (string, error) {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return "", fmt.Errorf("invalid listen address %q: %w", addr, err)
	}
	if port != "0" {
		return addr, nil
	}
	ln, err := net.Listen("tcp", net.JoinHostPort(host, "0"))
	if err != nil {
		return "", fmt.Errorf("allocate ephemeral port: %w", err)
	}
	actual := ln.Addr().String()
	_ = ln.Close()
	return actual, nil
}
