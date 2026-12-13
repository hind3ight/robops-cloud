package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net/url"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	var (
		count          = flag.Int("n", 50, "虚拟机器人数量")
		brokerURL      = flag.String("broker", envOrDefault("MQTT_BROKER_URL", "tcp://127.0.0.1:1883"), "MQTT Broker 地址")
		tenantID       = flag.String("tenant", envOrDefault("MQTT_TENANT_ID", "default"), "租户 ID")
		deviceSecret   = flag.String("secret", envOrDefault("MQTT_DEVICE_SECRET", "robops-dev-hmac-secret"), "一机一密 HMAC 主密钥")
		devicePrefix   = flag.String("prefix", "robot", "设备 ID 前缀（生成 robot-001 ...）")
		interval       = flag.Duration("interval", 5*time.Second, "遥测上报周期")
		keepAlive      = flag.Duration("keepalive", 3*time.Second, "MQTT KeepAlive（保障异常掉线 <5s 触发 LWT）")
		firmware       = flag.String("firmware", "v1.0.0", "初始固件版本号")
		controlAddr    = flag.String("control-addr", "127.0.0.1:18080", "本地故障注入与状态查询 HTTP 地址（留空禁用）")
		embeddedBroker = flag.Bool("embedded-broker", false, "在进程内启动轻量 MQTT Broker（适合未安装 Docker 的设备本地调试）")
		duration       = flag.Duration("duration", 0, "可选运行时长（0 表示持续运行直到 Ctrl+C）")
	)
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if *duration > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, *duration)
		defer cancel()
	}

	targetBroker := *brokerURL
	var devBroker *EmbeddedBroker
	if *embeddedBroker {
		listenAddr := extractHostPort(targetBroker, "127.0.0.1:1883")
		var err error
		devBroker, err = StartEmbeddedBroker(listenAddr)
		if err != nil {
			log.Fatalf("[sim] 启动内置 MQTT Broker 失败: %v", err)
		}
		defer func() { _ = devBroker.Close() }()
		targetBroker = devBroker.BrokerURL()
		log.Printf("[sim] 内置开发 MQTT Broker 已就绪: %s", targetBroker)
	}

	fleet, err := NewFleet(FleetConfig{
		Count:        *count,
		DevicePrefix: *devicePrefix,
		BrokerURL:    targetBroker,
		TenantID:     *tenantID,
		DeviceSecret: *deviceSecret,
		Interval:     *interval,
		KeepAlive:    *keepAlive,
		Firmware:     *firmware,
	})
	if err != nil {
		log.Fatalf("[sim] 初始化集群失败: %v", err)
	}

	log.Printf("[sim] 正在连接 %d 台虚拟机器人 -> %s (tenant=%s, interval=%s)...", *count, targetBroker, *tenantID, *interval)
	if err := fleet.Start(ctx); err != nil {
		log.Fatalf("[sim] 启动机器人集群失败（若本机未起 EMQX/Docker，可附加 --embedded-broker 参数本地运行）: %v", err)
	}
	defer fleet.Stop()

	ctrl, err := StartControlServer(*controlAddr, fleet)
	if err != nil {
		log.Printf("[sim] 警告：控制端口 %s 绑定失败（已跳过 HTTP 控制接口）: %v", *controlAddr, err)
	} else if ctrl != nil {
		defer func() { _ = ctrl.Close() }()
		log.Printf("[sim] 故障注入与状态接口已启动: http://%s/robots", ctrl.Addr())
		log.Printf("[sim]   - 模拟单台掉线(触发 LWT): curl -X POST http://%s/robots/%s-001/kill", ctrl.Addr(), *devicePrefix)
		log.Printf("[sim]   - 模拟高温故障(>70℃):    curl -X POST \"http://%s/robots/%s-001/overheat?temp=78.5\"", ctrl.Addr(), *devicePrefix)
	}

	log.Printf("[sim] 启动完成：当前在线 %d/%d 台机器人（按 Ctrl+C 停止）", fleet.OnlineCount(), *count)

	statusTicker := time.NewTicker(15 * time.Second)
	defer statusTicker.Stop()

	for {
		select {
		case <-ctx.Done():
			fmt.Println()
			log.Printf("[sim] 收到退出信号，正在优雅断开 %d 台机器人...", *count)
			return
		case <-statusTicker.C:
			snaps := fleet.Snapshots()
			var totalSeq uint64
			for _, s := range snaps {
				totalSeq += s.Seq
			}
			log.Printf("[sim] 心跳摘要：在线 %d/%d 台，累计上报遥测 %d 条", fleet.OnlineCount(), len(snaps), totalSeq)
		}
	}
}

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func extractHostPort(rawURL, fallback string) string {
	u, err := url.Parse(rawURL)
	if err != nil || u.Host == "" {
		return fallback
	}
	return u.Host
}
