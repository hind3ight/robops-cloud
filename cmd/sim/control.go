package main

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"strconv"
	"time"
)

// ControlServer 暴露本地 HTTP 控制接口，支持在单进程模拟 50~200 台机器人时：
// - 查看在线状态：GET  /robots
// - 掐断单台设备：POST /robots/{deviceId}/kill     （触发 LWT 离线）
// - 恢复单台设备：POST /robots/{deviceId}/revive
// - 注入高温故障：POST /robots/{deviceId}/overheat?temp=78.5
type ControlServer struct {
	srv  *http.Server
	addr string
}

func StartControlServer(listenAddr string, fleet *Fleet) (*ControlServer, error) {
	if listenAddr == "" {
		return nil, nil
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{
			"status": "ok",
			"online": fleet.OnlineCount(),
			"total":  len(fleet.order),
		})
	})

	mux.HandleFunc("GET /robots", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{
			"online": fleet.OnlineCount(),
			"total":  len(fleet.order),
			"robots": fleet.Snapshots(),
		})
	})

	mux.HandleFunc("POST /robots/{deviceId}/kill", func(w http.ResponseWriter, r *http.Request) {
		deviceID := r.PathValue("deviceId")
		if err := fleet.KillRobot(deviceID); err != nil {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{
			"device_id": deviceID,
			"action":    "killed_without_disconnect",
			"note":      "broker will publish LWT offline status",
		})
	})

	mux.HandleFunc("POST /robots/{deviceId}/revive", func(w http.ResponseWriter, r *http.Request) {
		deviceID := r.PathValue("deviceId")
		if err := fleet.ReviveRobot(deviceID); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{
			"device_id": deviceID,
			"action":    "revived",
		})
	})

	mux.HandleFunc("POST /robots/{deviceId}/overheat", func(w http.ResponseWriter, r *http.Request) {
		deviceID := r.PathValue("deviceId")
		if r.URL.Query().Get("clear") == "1" {
			if err := fleet.ClearOverheat(deviceID); err != nil {
				writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
				return
			}
			writeJSON(w, http.StatusOK, map[string]any{"device_id": deviceID, "overheat": false})
			return
		}

		targetTemp := 78.5
		if raw := r.URL.Query().Get("temp"); raw != "" {
			if parsed, err := strconv.ParseFloat(raw, 64); err == nil {
				targetTemp = parsed
			}
		}
		if err := fleet.SetOverheat(deviceID, targetTemp); err != nil {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"device_id": deviceID,
			"overheat":  true,
			"temp":      targetTemp,
		})
	})

	ln, err := net.Listen("tcp", listenAddr)
	if err != nil {
		return nil, err
	}

	srv := &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 3 * time.Second,
	}
	go func() {
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			// ignore background server shutdown errors
		}
	}()

	return &ControlServer{
		srv:  srv,
		addr: ln.Addr().String(),
	}, nil
}

func (c *ControlServer) Addr() string {
	if c == nil {
		return ""
	}
	return c.addr
}

func (c *ControlServer) Close() error {
	if c == nil || c.srv == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	return c.srv.Shutdown(ctx)
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}
