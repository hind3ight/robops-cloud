package main

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"
)

// FleetConfig 定义机器人集群模拟器的整体参数。
type FleetConfig struct {
	Count        int
	DevicePrefix string
	BrokerURL    string
	TenantID     string
	DeviceSecret string
	Interval     time.Duration
	KeepAlive    time.Duration
	Firmware     string
	BaseSeed     int64
}

// Fleet 管理 N 台虚拟机器人的生命周期与故障注入。
type Fleet struct {
	cfg    FleetConfig
	robots map[string]*SimRobot
	order  []string
}

// NewFleet 创建包含 Count 台虚拟机器人（如 robot-001 ~ robot-050）的集群。
func NewFleet(cfg FleetConfig) (*Fleet, error) {
	if cfg.Count <= 0 {
		return nil, fmt.Errorf("robot count must be > 0, got %d", cfg.Count)
	}
	if cfg.DevicePrefix == "" {
		cfg.DevicePrefix = "robot"
	}
	if cfg.TenantID == "" {
		cfg.TenantID = "default"
	}
	if cfg.BaseSeed == 0 {
		cfg.BaseSeed = time.Now().UnixNano()
	}

	robots := make(map[string]*SimRobot, cfg.Count)
	order := make([]string, 0, cfg.Count)
	for i := 1; i <= cfg.Count; i++ {
		deviceID := fmt.Sprintf("%s-%03d", cfg.DevicePrefix, i)
		bot := NewSimRobot(RobotConfig{
			BrokerURL:    cfg.BrokerURL,
			TenantID:     cfg.TenantID,
			DeviceID:     deviceID,
			DeviceSecret: cfg.DeviceSecret,
			Interval:     cfg.Interval,
			KeepAlive:    cfg.KeepAlive,
			Firmware:     cfg.Firmware,
			Seed:         cfg.BaseSeed + int64(i)*7919,
		})
		robots[deviceID] = bot
		order = append(order, deviceID)
	}

	return &Fleet{
		cfg:    cfg,
		robots: robots,
		order:  order,
	}, nil
}

// Start 并发启动全部虚拟机器人（限制并发度避免瞬时连接风暴）。
func (f *Fleet) Start(ctx context.Context) error {
	const maxConcurrency = 16
	sem := make(chan struct{}, maxConcurrency)
	errCh := make(chan error, len(f.order))
	var wg sync.WaitGroup

	for _, id := range f.order {
		bot := f.robots[id]
		wg.Add(1)
		go func(b *SimRobot) {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
			case <-ctx.Done():
				errCh <- ctx.Err()
				return
			}
			defer func() { <-sem }()

			if err := b.Start(ctx); err != nil {
				errCh <- err
			}
		}(bot)
	}

	wg.Wait()
	close(errCh)

	for err := range errCh {
		if err != nil {
			f.Stop()
			return err
		}
	}
	return nil
}

// Stop 优雅停止集群内所有机器人。
func (f *Fleet) Stop() {
	var wg sync.WaitGroup
	for _, id := range f.order {
		bot := f.robots[id]
		wg.Add(1)
		go func(b *SimRobot) {
			defer wg.Done()
			b.Stop()
		}(bot)
	}
	wg.Wait()
}

// KillRobot 强制掐断指定机器人的 TCP 连接以触发 Broker LWT 离线遗嘱。
func (f *Fleet) KillRobot(deviceID string) error {
	bot, ok := f.robots[deviceID]
	if !ok {
		return fmt.Errorf("robot %q not found", deviceID)
	}
	return bot.ForceKill()
}

// ReviveRobot 恢复一台被掐断的机器人重新上线。
func (f *Fleet) ReviveRobot(deviceID string) error {
	bot, ok := f.robots[deviceID]
	if !ok {
		return fmt.Errorf("robot %q not found", deviceID)
	}
	return bot.Revive()
}

// SetOverheat 向指定机器人注入高温故障（默认 >70℃）。
func (f *Fleet) SetOverheat(deviceID string, temp float64) error {
	bot, ok := f.robots[deviceID]
	if !ok {
		return fmt.Errorf("robot %q not found", deviceID)
	}
	bot.SetOverheat(temp)
	return nil
}

// ClearOverheat 清除指定机器人的高温故障。
func (f *Fleet) ClearOverheat(deviceID string) error {
	bot, ok := f.robots[deviceID]
	if !ok {
		return fmt.Errorf("robot %q not found", deviceID)
	}
	bot.ClearOverheat()
	return nil
}

// Snapshots 按设备编号排序返回全部机器人的实时快照。
func (f *Fleet) Snapshots() []RobotSnapshot {
	out := make([]RobotSnapshot, 0, len(f.order))
	for _, id := range f.order {
		out = append(out, f.robots[id].Snapshot())
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].DeviceID < out[j].DeviceID
	})
	return out
}

// OnlineCount 返回当前在线机器人数量。
func (f *Fleet) OnlineCount() int {
	online := 0
	for _, id := range f.order {
		if f.robots[id].Snapshot().Online {
			online++
		}
	}
	return online
}
