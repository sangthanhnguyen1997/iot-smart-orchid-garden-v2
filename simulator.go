package main

import (
	"log"
	"math"
	mrand "math/rand"
	"os"
	"time"
)

func startSimulator() {
	if os.Getenv("ENABLE_SIMULATOR") != "true" {
		return
	}
	log.Println("[SIMULATOR] Đã bật chế độ giả lập số liệu vườn lan")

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

	// 2. Vòng lặp chạy ngầm cập nhật live mỗi 5 giây
	temp, hum := 27.2, 72.5
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	for now := range ticker.C {
		cfg = loadConfig()

		temp = math.Max(22.0, math.Min(35.0, temp+(rng.Float64()-0.5)*0.4))
		hum = math.Max(55.0, math.Min(88.0, hum+(rng.Float64()-0.5)*1.4))
		temp = math.Round(temp*10) / 10
		hum = math.Round(hum*10) / 10

		light := 5.0
		if now.Hour() >= 6 && now.Hour() <= 18 {
			light = math.Round((55.0+(rng.Float64()-0.5)*12.0)*10) / 10
		}

		mist := hum < cfg.HumidMin+10
		fan := temp > cfg.TempMax-5
		status := 1
		if temp > cfg.TempMax || temp < cfg.TempMin || hum < cfg.HumidMin || hum > cfg.HumidMax {
			status = 0
		}

		t := Telemetry{
			Timestamp:   now.UnixMilli(),
			Temperature: temp,
			Humidity:    hum,
			Light:       light,
			Status:      status,
			IsManual:    false,
			Mist:        mist,
			Fan:         fan,
			VPD:         calculateVPD(temp, hum),
		}

		stateMu.Lock()
		latestState = t
		stateMu.Unlock()

		mistInt, fanInt := 0, 0
		if mist {
			mistInt = 1
		}
		if fan {
			fanInt = 1
		}

		_, _ = db.Exec(
			"INSERT INTO telemetry (ts, temperature, humidity, light, status, mist, fan) VALUES (?, ?, ?, ?, ?, ?, ?)",
			t.Timestamp, t.Temperature, t.Humidity, t.Light, t.Status, mistInt, fanInt,
		)
		_, _ = db.Exec("DELETE FROM telemetry WHERE id NOT IN (SELECT id FROM telemetry ORDER BY id DESC LIMIT 30000)")

		broadcastWS("telemetry", t)
	}
}
