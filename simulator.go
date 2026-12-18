package main

import (
	"encoding/json"
	"log"
	"math"
	mrand "math/rand"
	"os"
	"strings"
	"sync"
	"time"

	mqtt "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/packets"
)

func startSimulator() {
	if os.Getenv("ENABLE_SIMULATOR") != "true" {
		return
	}
	log.Println("[SIMULATOR] Đã bật chế độ giả lập vườn lan (có nhận lệnh Manual/Auto)")

	rng := mrand.New(mrand.NewSource(time.Now().UnixNano()))
	cfg := loadConfig()

	// 1. Bơm sẵn 24h dữ liệu (360 mẫu, mỗi 4 phút) nếu bảng telemetry đang trống
	var count int
	if err := db.QueryRow("SELECT COUNT(*) FROM telemetry").Scan(&count); err == nil && count == 0 {
		tx, err := db.Begin()
		if err == nil {
			stmt, _ := tx.Prepare("INSERT INTO telemetry (ts, temperature, humidity, light, status, mist, fan) VALUES (?, ?, ?, ?, ?, ?, ?)")
			now := time.Now()
			for i := 360; i >= 1; i-- {
				ts := now.Add(-time.Duration(i*4) * time.Minute)
				hour := float64(ts.Hour()) + float64(ts.Minute())/60.0
				dayWave := math.Sin((hour - 8.0) * math.Pi / 12.0)

				temp := math.Round((27.0+3.0*dayWave+(rng.Float64()-0.5)*0.6)*10) / 10
				hum := math.Round((72.0-8.0*dayWave+(rng.Float64()-0.5)*2.0)*10) / 10
				light := 5.0
				if hour >= 6 && hour <= 18 {
					light = math.Round(math.Max(10, 45+35*dayWave+(rng.Float64()-0.5)*6)*10) / 10
				}

				mist, fan := 0, 0
				if hum < cfg.HumidMin+12 {
					mist = 1
				}
				if temp > cfg.TempMax-5 {
					fan = 1
				}
				status := 1
				if temp > cfg.TempMax || temp < cfg.TempMin || hum < cfg.HumidMin || hum > cfg.HumidMax {
					status = 0
				}

				_, _ = stmt.Exec(ts.UnixMilli(), temp, hum, light, status, mist, fan)
			}
			_ = stmt.Close()
			_ = tx.Commit()
			log.Println("[SIMULATOR] Đã bơm sẵn 360 mẫu dữ liệu 24h vào bảng telemetry")
		}
	}

	// Trạng thái thiết bị ảo dùng chung giữa MQTT callback và vòng lặp 5 giây
	var simMu sync.Mutex
	simTemp := 27.2
	simHum := 72.5
	simLight := 5.0
	if time.Now().Hour() >= 6 && time.Now().Hour() <= 18 {
		simLight = 55.0
	}
	simManual := false
	simMist := false
	simFan := false

	// Đóng gói, lưu DB và phát WebSocket (gọi khi đang giữ simMu)
	publishLocked := func(now time.Time, curCfg Config) {
		status := 1
		if simTemp > curCfg.TempMax || simTemp < curCfg.TempMin || simHum < curCfg.HumidMin || simHum > curCfg.HumidMax {
			status = 0
		}

		t := Telemetry{
			Timestamp:   now.UnixMilli(),
			Temperature: simTemp,
			Humidity:    simHum,
			Light:       simLight,
			Status:      status,
			IsManual:    simManual,
			Mist:        simMist,
			Fan:         simFan,
			VPD:         calculateVPD(simTemp, simHum),
		}

		stateMu.Lock()
		latestState = t
		stateMu.Unlock()

		mistInt, fanInt := 0, 0
		if simMist {
			mistInt = 1
		}
		if simFan {
			fanInt = 1
		}

		_, _ = db.Exec(
			"INSERT INTO telemetry (ts, temperature, humidity, light, status, mist, fan) VALUES (?, ?, ?, ?, ?, ?, ?)",
			t.Timestamp, t.Temperature, t.Humidity, t.Light, t.Status, mistInt, fanInt,
		)
		_, _ = db.Exec("DELETE FROM telemetry WHERE id NOT IN (SELECT id FROM telemetry ORDER BY id DESC LIMIT 30000)")

		broadcastWS("telemetry", t)
	}

	// 2. Lắng nghe lệnh từ web qua MQTT topic orchid/cmd để phản hồi tức thì
	err := mqttServer.Subscribe("orchid/cmd", 1, func(cl *mqtt.Client, sub packets.Subscription, pk packets.Packet) {
		var cmd Command
		if err := json.Unmarshal(pk.Payload, &cmd); err != nil {
			log.Printf("[SIMULATOR] Bỏ qua lệnh lỗi JSON: %s", string(pk.Payload))
			return
		}

		simMu.Lock()
		defer simMu.Unlock()

		log.Printf("[SIMULATOR] Nhận lệnh orchid/cmd: method=%q params=%v", cmd.Method, cmd.Params)

		switch strings.ToLower(strings.TrimSpace(cmd.Method)) {
		case "setmanual", "set_manual", "manual", "setmode", "set_mode", "mode", "setmanualmode":
			simManual = cmd.Params
		case "setauto", "set_auto", "auto", "setautomode":
			simManual = !cmd.Params
		case "setmist", "set_mist", "mist", "setpump", "set_pump", "pump", "setrelay1":
			simMist = cmd.Params
		case "setfan", "set_fan", "fan", "setrelay2":
			simFan = cmd.Params
		default:
			log.Printf("[SIMULATOR] Chưa nhận diện method=%q, gửi tên này để bổ sung khớp với index.html", cmd.Method)
			return
		}

		// Phản hồi trạng thái mới lên web ngay lập tức
		publishLocked(time.Now(), loadConfig())
	})
	if err != nil {
		log.Printf("[SIMULATOR] Lỗi đăng ký lắng nghe orchid/cmd: %v", err)
	}

	// Đẩy ngay 1 mẫu ban đầu để web có số liệu ngay khi mở trang
	simMu.Lock()
	publishLocked(time.Now(), cfg)
	simMu.Unlock()

	// 3. Vòng lặp chạy ngầm cập nhật cảm biến mỗi 5 giây
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	for now := range ticker.C {
		curCfg := loadConfig()

		simMu.Lock()
		// Dao động tự nhiên + tác động nhẹ khi phun sương/quạt đang bật
		dTemp := (rng.Float64() - 0.5) * 0.4
		dHum := (rng.Float64() - 0.5) * 1.4
		if simMist {
			dHum += 0.3
			dTemp -= 0.1
		}
		if simFan {
			dTemp -= 0.2
			dHum -= 0.2
		}

		simTemp = math.Round(math.Max(22.0, math.Min(35.0, simTemp+dTemp))*10) / 10
		simHum = math.Round(math.Max(55.0, math.Min(88.0, simHum+dHum))*10) / 10

		if now.Hour() >= 6 && now.Hour() <= 18 {
			simLight = math.Round((55.0+(rng.Float64()-0.5)*12.0)*10) / 10
		} else {
			simLight = 5.0
		}

		// Chỉ tự bật/tắt theo ngưỡng khi đang ở chế độ Auto
		if !simManual {
			simMist = simHum < curCfg.HumidMin+10
			simFan = simTemp > curCfg.TempMax-5
		}

		publishLocked(now, curCfg)
		simMu.Unlock()
	}
}
