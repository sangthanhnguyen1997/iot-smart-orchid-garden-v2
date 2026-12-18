/**
 * ============================================================================
 * DỰ ÁN: HỆ THỐNG GIÁM SÁT VÀ ĐIỀU KHIỂN VI KHÍ HẬU VƯỜN LAN THÔNG MINH (v2)
 * THÀNH PHẦN : Backend Cloud Server (Ngôn ngữ Go)
 * KIẾN TRÚC  : Monolithic Microservice đóng gói Docker (https://iotptit.site)
 * TÍNH NĂNG v2:
 *   1. Xác thực người dùng (đăng nhập/đăng xuất, mật khẩu băm SHA-256 + salt, phiên có thời hạn).
 *   2. Phân quyền 03 vai trò (admin: Quản trị viên, operator: Người vận hành, viewer: Người giám sát).
 *   3. Bảo vệ REST API, kiểm tra Origin & phiên cho WebSocket (/ws), đọc thông tin MQTT qua biến môi trường.
 *   4. Ghi nhật ký truy vết thao tác (audit_logs) vào SQLite.
 *   5. Nhúng MQTT Broker mochi-mqtt (:1883), SQLite (xoay vòng 30.000 mẫu), VPD Tetens, thống kê 24h & index.html.
 * ============================================================================
 */

package main

import (
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"database/sql"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log"
	"math"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/gorilla/websocket"
	mqtt "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/hooks/auth"
	"github.com/mochi-mqtt/server/v2/listeners"
	"github.com/mochi-mqtt/server/v2/packets"
	_ "modernc.org/sqlite"
)

//go:embed index.html
var indexHTML []byte

const sessionCookieName = "orchid_session"

// ==================== 1. ĐỊNH NGHĨA CÁC CẤU TRÚC DỮ LIỆU ====================

type Telemetry struct {
	Timestamp   int64   `json:"ts"`
	Temperature float64 `json:"temperature"`
	Humidity    float64 `json:"humidity"`
	Light       float64 `json:"light"`
	Status      int     `json:"status"`
	IsManual    bool    `json:"isManual"`
	Mist        bool    `json:"mist"`
	Fan         bool    `json:"fan"`
	VPD         float64 `json:"vpd"`
}

type Config struct {
	TempMin        float64 `json:"temp_min"`
	TempMax        float64 `json:"temp_max"`
	HumidMin       float64 `json:"humid_min"`
	HumidMax       float64 `json:"humid_max"`
	LightMin       float64 `json:"light_min"`
	LightMax       float64 `json:"light_max"`
	FanTimer       int     `json:"fan_timer"`
	MistTimer      int     `json:"mist_timer"`
	ReportInterval int     `json:"report_interval"`
}

type Command struct {
	Method string `json:"method"`
	Params bool   `json:"params"`
}

type StatsSummary struct {
	SampleCount    int     `json:"sample_count"`
	TempMin        float64 `json:"temp_min"`
	TempMax        float64 `json:"temp_max"`
	TempAvg        float64 `json:"temp_avg"`
	HumidMin       float64 `json:"humid_min"`
	HumidMax       float64 `json:"humid_max"`
	HumidAvg       float64 `json:"humid_avg"`
	LightAvg       float64 `json:"light_avg"`
	CurrentVPD     float64 `json:"current_vpd"`
	VPDStatus      string  `json:"vpd_status"`
	ComplianceRate float64 `json:"compliance_rate"`
	MistOnCount    int     `json:"mist_on_count"`
	FanOnCount     int     `json:"fan_on_count"`
	MistMinutes    float64 `json:"mist_minutes"`
	FanMinutes     float64 `json:"fan_minutes"`
}

type User struct {
	ID        int64  `json:"id"`
	Username  string `json:"username"`
	Role      string `json:"role"` // "admin" | "operator" | "viewer"
	CreatedAt int64  `json:"created_at"`
}

type SessionInfo struct {
	Token     string `json:"token,omitempty"`
	Username  string `json:"username"`
	Role      string `json:"role"`
	ExpiresAt int64  `json:"expires_at"`
}

type AuditLog struct {
	ID       int64  `json:"id"`
	TS       int64  `json:"ts"`
	Username string `json:"username"`
	Role     string `json:"role"`
	Action   string `json:"action"`
	Detail   string `json:"detail"`
}

// ==================== 2. BIẾN TOÀN CỤC & CẤU HÌNH BẢO MẬT ====================

var (
	db             *sql.DB
	mqttServer     *mqtt.Server
	latestState    = Telemetry{Timestamp: time.Now().UnixMilli(), Status: 1}
	stateMu        sync.RWMutex
	sessionTTL     = 24 * time.Hour
	allowedOrigins []string

	wsClients = make(map[*websocket.Conn]bool)
	wsMu      sync.Mutex
)

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func parseSessionTTL() time.Duration {
	raw := getEnv("SESSION_TTL_HOURS", "24")
	hrs, err := strconv.Atoi(raw)
	if err != nil || hrs <= 0 {
		return 24 * time.Hour
	}
	return time.Duration(hrs) * time.Hour
}

func parseAllowedOrigins() []string {
	raw := getEnv("ALLOWED_ORIGINS", "https://iotptit.site,http://iotptit.site,http://localhost:8080,http://localhost:8081")
	parts := strings.Split(raw, ",")
	var out []string
	for _, p := range parts {
		trimmed := strings.TrimSpace(strings.ToLower(p))
		if trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}

func isOriginAllowed(r *http.Request) bool {
	origin := strings.TrimSpace(strings.ToLower(r.Header.Get("Origin")))
	if origin == "" {
		return false
	}
	for _, allowed := range allowedOrigins {
		if origin == allowed {
			return true
		}
	}
	// Cho phép khớp theo host nếu cấu hình ALLOWED_ORIGINS=*
	for _, allowed := range allowedOrigins {
		if allowed == "*" {
			if _, err := url.ParseRequestURI(origin); err == nil {
				return true
			}
		}
	}
	return false
}

// ==================== 3. BĂM MẬT KHẨU & QUẢN LÝ PHIÊN / PHÂN QUYỀN ====================

func hashPassword(password string) (string, error) {
	salt := make([]byte, 16)
	if _, err := rand.Read(salt); err != nil {
		return "", err
	}
	sum := sha256.Sum256(append(salt, []byte(password)...))
	return hex.EncodeToString(salt) + ":" + hex.EncodeToString(sum[:]), nil
}

func verifyPassword(password, storedHash string) bool {
	parts := strings.Split(storedHash, ":")
	if len(parts) != 2 {
		return false
	}
	salt, err := hex.DecodeString(parts[0])
	if err != nil {
		return false
	}
	expected, err := hex.DecodeString(parts[1])
	if err != nil {
		return false
	}
	actual := sha256.Sum256(append(salt, []byte(password)...))
	return subtle.ConstantTimeCompare(actual[:], expected) == 1
}

func generateToken() (string, error) {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

func isValidRole(role string) bool {
	switch role {
	case "admin", "operator", "viewer":
		return true
	default:
		return false
	}
}

func writeJSON(w http.ResponseWriter, status int, data any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(data)
}

func recordAudit(username, role, action, detail string) {
	if db == nil {
		return
	}
	if username == "" {
		username = "anonymous"
	}
	if role == "" {
		role = "none"
	}
	_, _ = db.Exec(
		`INSERT INTO audit_logs (ts, username, role, action, detail) VALUES (?, ?, ?, ?, ?)`,
		time.Now().UnixMilli(), username, role, action, detail,
	)
}

func createSession(userID int64) (SessionInfo, error) {
	token, err := generateToken()
	if err != nil {
		return SessionInfo{}, err
	}
	nowMs := time.Now().UnixMilli()
	expMs := time.Now().Add(sessionTTL).UnixMilli()

	_, err = db.Exec(
		`INSERT INTO sessions (token, user_id, expires_at, created_at) VALUES (?, ?, ?, ?)`,
		token, userID, expMs, nowMs,
	)
	if err != nil {
		return SessionInfo{}, err
	}

	var username, role string
	err = db.QueryRow(`SELECT username, role FROM users WHERE id = ?`, userID).Scan(&username, &role)
	if err != nil {
		return SessionInfo{}, err
	}

	return SessionInfo{
		Token:     token,
		Username:  username,
		Role:      role,
		ExpiresAt: expMs,
	}, nil
}

func extractSessionToken(r *http.Request) string {
	if c, err := r.Cookie(sessionCookieName); err == nil && c.Value != "" {
		return c.Value
	}
	authHdr := r.Header.Get("Authorization")
	if strings.HasPrefix(strings.ToLower(authHdr), "bearer ") {
		return strings.TrimSpace(authHdr[7:])
	}
	return ""
}

func authenticateRequest(r *http.Request) (SessionInfo, error) {
	token := extractSessionToken(r)
	if token == "" {
		return SessionInfo{}, errors.New("missing token")
	}

	nowMs := time.Now().UnixMilli()
	var username, role string
	var expiresAt int64

	err := db.QueryRow(`
		SELECT u.username, u.role, s.expires_at
		FROM sessions s
		JOIN users u ON s.user_id = u.id
		WHERE s.token = ?`, token,
	).Scan(&username, &role, &expiresAt)

	if err != nil {
		return SessionInfo{}, errors.New("invalid session")
	}
	if nowMs >= expiresAt {
		_, _ = db.Exec(`DELETE FROM sessions WHERE token = ?`, token)
		return SessionInfo{}, errors.New("session expired")
	}

	return SessionInfo{
		Token:     token,
		Username:  username,
		Role:      role,
		ExpiresAt: expiresAt,
	}, nil
}

func requireAuth(roles ...string) func(http.HandlerFunc) http.HandlerFunc {
	allowedSet := make(map[string]bool)
	for _, r := range roles {
		allowedSet[r] = true
	}
	return func(next http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			sess, err := authenticateRequest(r)
			if err != nil {
				writeJSON(w, http.StatusUnauthorized, map[string]string{
					"error": "Chưa đăng nhập hoặc phiên làm việc đã hết hạn",
					"code":  "UNAUTHORIZED",
				})
				return
			}
			if len(allowedSet) > 0 && !allowedSet[sess.Role] {
				recordAudit(sess.Username, sess.Role, "ACCESS_DENIED", r.Method+" "+r.URL.Path)
				writeJSON(w, http.StatusForbidden, map[string]string{
					"error": "Tài khoản không có quyền thực hiện thao tác này",
					"code":  "FORBIDDEN",
				})
				return
			}
			// Gắn thông tin phiên qua header nội bộ an toàn bằng context/request
			r.Header.Set("X-Auth-User", sess.Username)
			r.Header.Set("X-Auth-Role", sess.Role)
			r.Header.Set("X-Auth-Token", sess.Token)
			next(w, r)
		}
	}
}

// ==================== 4. MODULE TÍNH TOÁN CHỈ SỐ NÔNG HỌC (VPD) ====================

func calculateVPD(tempC, rhPercent float64) float64 {
	if rhPercent < 0 {
		rhPercent = 0
	}
	if rhPercent > 100 {
		rhPercent = 100
	}
	svp := 0.61078 * math.Exp((17.27*tempC)/(tempC+237.3))
	avp := svp * (rhPercent / 100.0)
	vpd := svp - avp
	return math.Round(vpd*100) / 100
}

func classifyVPD(vpd float64) string {
	switch {
	case vpd < 0.4:
		return "Ẩm cao (Nguy cơ nấm mốc)"
	case vpd <= 0.8:
		return "Tối ưu cho lan con / giâm mô"
	case vpd <= 1.2:
		return "Lý tưởng cho lan trưởng thành"
	case vpd <= 1.5:
		return "Hơi khô (Cần theo dõi)"
	default:
		return "Khô hạn (Cần phun sương ngay)"
	}
}

// ==================== 5. MODULE CƠ SỞ DỮ LIỆU SQLITE ====================

func ensureUserSeed(username, password, role string) {
	if username == "" || password == "" {
		return
	}
	var exists int
	_ = db.QueryRow(`SELECT COUNT(*) FROM users WHERE username = ?`, username).Scan(&exists)
	if exists > 0 {
		return
	}
	hashed, err := hashPassword(password)
	if err != nil {
		log.Printf("[AUTH] Lỗi băm mật khẩu khởi tạo cho %s: %v", username, err)
		return
	}
	_, _ = db.Exec(
		`INSERT INTO users (username, password_hash, role, created_at) VALUES (?, ?, ?, ?)`,
		username, hashed, role, time.Now().UnixMilli(),
	)
}

func initDB(dbPath string) {
	var err error
	db, err = sql.Open("sqlite", dbPath)
	if err != nil {
		log.Fatal("Lỗi mở SQLite:", err)
	}

	schema := `
	CREATE TABLE IF NOT EXISTS telemetry (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		ts INTEGER,
		temperature REAL,
		humidity REAL,
		light REAL,
		status INTEGER,
		mist INTEGER DEFAULT 0,
		fan INTEGER DEFAULT 0
	);
	CREATE INDEX IF NOT EXISTS idx_telemetry_ts ON telemetry(ts);

	CREATE TABLE IF NOT EXISTS config (
		id INTEGER PRIMARY KEY CHECK (id = 1),
		data TEXT
	);

	CREATE TABLE IF NOT EXISTS users (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		username TEXT UNIQUE NOT NULL,
		password_hash TEXT NOT NULL,
		role TEXT NOT NULL CHECK (role IN ('admin', 'operator', 'viewer')),
		created_at INTEGER NOT NULL
	);

	CREATE TABLE IF NOT EXISTS sessions (
		token TEXT PRIMARY KEY,
		user_id INTEGER NOT NULL,
		expires_at INTEGER NOT NULL,
		created_at INTEGER NOT NULL,
		FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE
	);
	CREATE INDEX IF NOT EXISTS idx_sessions_exp ON sessions(expires_at);

	CREATE TABLE IF NOT EXISTS audit_logs (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		ts INTEGER NOT NULL,
		username TEXT NOT NULL,
		role TEXT NOT NULL,
		action TEXT NOT NULL,
		detail TEXT
	);
	CREATE INDEX IF NOT EXISTS idx_audit_ts ON audit_logs(ts);`

	if _, err := db.Exec(schema); err != nil {
		log.Fatal("Lỗi tạo bảng SQLite:", err)
	}

	var count int
	_ = db.QueryRow("SELECT COUNT(*) FROM config WHERE id = 1").Scan(&count)
	if count == 0 {
		defCfg := Config{
			TempMin: 20, TempMax: 34,
			HumidMin: 50, HumidMax: 90,
			LightMin: 20, LightMax: 80,
			FanTimer: 10, MistTimer: 10,
			ReportInterval: 3000,
		}
		b, _ := json.Marshal(defCfg)
		_, _ = db.Exec("INSERT INTO config (id, data) VALUES (1, ?)", string(b))
	}

	// Khởi tạo tài khoản mẫu qua biến môi trường (nếu chưa cấu hình, dùng giá trị mặc định cho môi trường demo)
	ensureUserSeed(
		getEnv("ADMIN_USER", "admin"),
		getEnv("ADMIN_PASS", "Admin@2026"),
		"admin",
	)
	ensureUserSeed(
		getEnv("OPERATOR_USER", "operator"),
		getEnv("OPERATOR_PASS", "Operator@2026"),
		"operator",
	)
	ensureUserSeed(
		getEnv("VIEWER_USER", "viewer"),
		getEnv("VIEWER_PASS", "Viewer@2026"),
		"viewer",
	)
}

func loadConfig() Config {
	var raw string
	var cfg Config
	if err := db.QueryRow("SELECT data FROM config WHERE id = 1").Scan(&raw); err == nil {
		_ = json.Unmarshal([]byte(raw), &cfg)
	}
	return cfg
}

func saveConfig(cfg Config) {
	b, _ := json.Marshal(cfg)
	_, _ = db.Exec("UPDATE config SET data = ? WHERE id = 1", string(b))
}

// ==================== 6. MODULE PHÂN TÍCH THỐNG KÊ DỮ LIỆU 24 GIỜ ====================

func computeStats() StatsSummary {
	sinceMs := time.Now().Add(-24 * time.Hour).UnixMilli()
	rows, err := db.Query(`
		SELECT ts, temperature, humidity, light, status, mist, fan
		FROM telemetry WHERE ts >= ? ORDER BY ts ASC`, sinceMs)

	stateMu.RLock()
	curVPD := latestState.VPD
	stateMu.RUnlock()

	summary := StatsSummary{
		CurrentVPD: curVPD,
		VPDStatus:  classifyVPD(curVPD),
	}
	if err != nil {
		return summary
	}
	defer rows.Close()

	var sumT, sumH, sumL float64
	var okCount int
	var prevTs int64
	var prevMist, prevFan int
	first := true

	for rows.Next() {
		var ts int64
		var t, h, l float64
		var st, mist, fan int
		_ = rows.Scan(&ts, &t, &h, &l, &st, &mist, &fan)

		if first {
			summary.TempMin, summary.TempMax = t, t
			summary.HumidMin, summary.HumidMax = h, h
			first = false
		} else {
			if t < summary.TempMin {
				summary.TempMin = t
			}
			if t > summary.TempMax {
				summary.TempMax = t
			}
			if h < summary.HumidMin {
				summary.HumidMin = h
			}
			if h > summary.HumidMax {
				summary.HumidMax = h
			}
			dtMin := float64(ts-prevTs) / 60000.0
			if dtMin > 0 && dtMin < 5 {
				if prevMist == 1 {
					summary.MistMinutes += dtMin
				}
				if prevFan == 1 {
					summary.FanMinutes += dtMin
				}
			}
		}

		if mist == 1 && prevMist == 0 {
			summary.MistOnCount++
		}
		if fan == 1 && prevFan == 0 {
			summary.FanOnCount++
		}

		sumT += t
		sumH += h
		sumL += l
		if st == 1 {
			okCount++
		}
		summary.SampleCount++
		prevTs, prevMist, prevFan = ts, mist, fan
	}

	if summary.SampleCount > 0 {
		n := float64(summary.SampleCount)
		summary.TempAvg = math.Round((sumT/n)*10) / 10
		summary.HumidAvg = math.Round((sumH/n)*10) / 10
		summary.LightAvg = math.Round((sumL/n)*10) / 10
		summary.ComplianceRate = math.Round((float64(okCount)/n)*1000) / 10
		summary.MistMinutes = math.Round(summary.MistMinutes*10) / 10
		summary.FanMinutes = math.Round(summary.FanMinutes*10) / 10
	}
	return summary
}

// ==================== 7. MODULE GIAO TIẾP WEBSOCKET & MQTT BROKER ====================

func broadcastWS(msgType string, payload any) {
	msg, _ := json.Marshal(map[string]any{
		"type":    msgType,
		"payload": payload,
	})
	wsMu.Lock()
	defer wsMu.Unlock()
	for client := range wsClients {
		if err := client.WriteMessage(websocket.TextMessage, msg); err != nil {
			_ = client.Close()
			delete(wsClients, client)
		}
	}
}

func initMQTT(mqttUser, mqttPass string) {
	mqttServer = mqtt.New(&mqtt.Options{InlineClient: true})

	if mqttUser == "" || mqttPass == "" {
		log.Println("[MQTT] CẢNH BÁO: Chưa thiết lập đầy đủ MQTT_USER / MQTT_PASS qua biến môi trường!")
	}

	_ = mqttServer.AddHook(new(auth.Hook), &auth.Options{
		Ledger: &auth.Ledger{
			Auth: auth.AuthRules{
				{Username: auth.RString(mqttUser), Password: auth.RString(mqttPass), Allow: true},
			},
		},
	})

	tcp := listeners.NewTCP(listeners.Config{ID: "t1", Address: ":1883"})
	if err := mqttServer.AddListener(tcp); err != nil {
		log.Fatal("Lỗi mở cổng MQTT 1883:", err)
	}

	_ = mqttServer.Subscribe("orchid/telemetry", 1, func(cl *mqtt.Client, sub packets.Subscription, pk packets.Packet) {
		var t Telemetry
		if err := json.Unmarshal(pk.Payload, &t); err != nil {
			return
		}
		if t.Timestamp == 0 {
			t.Timestamp = time.Now().UnixMilli()
		}
		t.VPD = calculateVPD(t.Temperature, t.Humidity)

		stateMu.Lock()
		latestState = t
		stateMu.Unlock()

		mistInt, fanInt := 0, 0
		if t.Mist {
			mistInt = 1
		}
		if t.Fan {
			fanInt = 1
		}

		_, _ = db.Exec("INSERT INTO telemetry (ts, temperature, humidity, light, status, mist, fan) VALUES (?, ?, ?, ?, ?, ?, ?)",
			t.Timestamp, t.Temperature, t.Humidity, t.Light, t.Status, mistInt, fanInt)
		_, _ = db.Exec("DELETE FROM telemetry WHERE id NOT IN (SELECT id FROM telemetry ORDER BY id DESC LIMIT 30000)")

		broadcastWS("telemetry", t)
	})

	_ = mqttServer.Subscribe("orchid/config/get", 1, func(cl *mqtt.Client, sub packets.Subscription, pk packets.Packet) {
		cfg := loadConfig()
		b, _ := json.Marshal(cfg)
		_ = mqttServer.Publish("orchid/config", b, false, 1)
	})

	go func() {
		if err := mqttServer.Serve(); err != nil {
			log.Fatal("Lỗi chạy MQTT Server:", err)
		}
	}()
	log.Println("[MQTT] Broker đang chạy trên cổng :1883")
}

// ==================== 8. CÁC HTTP HANDLER AUTH, RBAC, AUDIT & TELEMETRY ====================

func handleLogin(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "Method not allowed"})
		return
	}
	var req struct {
		Username string `json:"username"`
		Password string `json:"password"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "Dữ liệu đăng nhập không hợp lệ"})
		return
	}
	req.Username = strings.TrimSpace(req.Username)

	var userID int64
	var passwordHash, role string
	err := db.QueryRow(
		`SELECT id, password_hash, role FROM users WHERE username = ?`, req.Username,
	).Scan(&userID, &passwordHash, &role)

	if err != nil || !verifyPassword(req.Password, passwordHash) {
		recordAudit(req.Username, "unknown", "LOGIN_FAILED", "Sai tên đăng nhập hoặc mật khẩu")
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "Tên đăng nhập hoặc mật khẩu không đúng"})
		return
	}

	sess, err := createSession(userID)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Không thể tạo phiên đăng nhập"})
		return
	}

	http.SetCookie(w, &http.Cookie{
		Name:     sessionCookieName,
		Value:    sess.Token,
		Path:     "/",
		HttpOnly: true,
		SameSite: http.SameSiteLaxMode,
		MaxAge:   int(sessionTTL.Seconds()),
	})

	recordAudit(sess.Username, sess.Role, "LOGIN", "Đăng nhập thành công")
	writeJSON(w, http.StatusOK, sess)
}

func handleLogout(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "Method not allowed"})
		return
	}
	token := r.Header.Get("X-Auth-Token")
	user := r.Header.Get("X-Auth-User")
	role := r.Header.Get("X-Auth-Role")
	if token != "" {
		_, _ = db.Exec(`DELETE FROM sessions WHERE token = ?`, token)
	}
	http.SetCookie(w, &http.Cookie{
		Name:     sessionCookieName,
		Value:    "",
		Path:     "/",
		HttpOnly: true,
		MaxAge:   -1,
	})
	recordAudit(user, role, "LOGOUT", "Đăng xuất khỏi hệ thống")
	writeJSON(w, http.StatusOK, map[string]string{"status": "logged_out"})
}

func handleMe(w http.ResponseWriter, r *http.Request) {
	sess, err := authenticateRequest(r)
	if err != nil {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "Chưa đăng nhập hoặc hết phiên"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"username":   sess.Username,
		"role":       sess.Role,
		"expires_at": sess.ExpiresAt,
	})
}

func handleUsers(w http.ResponseWriter, r *http.Request) {
	actorUser := r.Header.Get("X-Auth-User")
	actorRole := r.Header.Get("X-Auth-Role")

	switch r.Method {
	case http.MethodGet:
		rows, err := db.Query(`SELECT id, username, role, created_at FROM users ORDER BY id ASC`)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		defer rows.Close()
		var list []User
		for rows.Next() {
			var u User
			_ = rows.Scan(&u.ID, &u.Username, &u.Role, &u.CreatedAt)
			list = append(list, u)
		}
		writeJSON(w, http.StatusOK, list)

	case http.MethodPost:
		var req struct {
			Username string `json:"username"`
			Password string `json:"password"`
			Role     string `json:"role"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "Dữ liệu không hợp lệ"})
			return
		}
		req.Username = strings.TrimSpace(req.Username)
		if len(req.Username) < 3 || len(req.Password) < 6 || !isValidRole(req.Role) {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "Username >= 3 ký tự, mật khẩu >= 6 ký tự, role thuộc admin/operator/viewer"})
			return
		}
		hashed, err := hashPassword(req.Password)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Lỗi băm mật khẩu"})
			return
		}
		res, err := db.Exec(
			`INSERT INTO users (username, password_hash, role, created_at) VALUES (?, ?, ?, ?)`,
			req.Username, hashed, req.Role, time.Now().UnixMilli(),
		)
		if err != nil {
			writeJSON(w, http.StatusConflict, map[string]string{"error": "Tên đăng nhập đã tồn tại"})
			return
		}
		id, _ := res.LastInsertId()
		recordAudit(actorUser, actorRole, "USER_CREATE", "Tạo tài khoản "+req.Username+" (role="+req.Role+")")
		writeJSON(w, http.StatusCreated, User{ID: id, Username: req.Username, Role: req.Role})

	case http.MethodDelete:
		idStr := r.URL.Query().Get("id")
		id, err := strconv.ParseInt(idStr, 10, 64)
		if err != nil || id <= 0 {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "ID người dùng không hợp lệ"})
			return
		}
		var targetName string
		_ = db.QueryRow(`SELECT username FROM users WHERE id = ?`, id).Scan(&targetName)
		if targetName == actorUser {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "Không thể tự xóa tài khoản đang đăng nhập"})
			return
		}
		_, _ = db.Exec(`DELETE FROM users WHERE id = ?`, id)
		recordAudit(actorUser, actorRole, "USER_DELETE", "Xóa tài khoản "+targetName)
		writeJSON(w, http.StatusOK, map[string]string{"status": "deleted"})

	default:
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "Method not allowed"})
	}
}

func handleAuditLogs(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "Method not allowed"})
		return
	}
	rows, err := db.Query(`SELECT id, ts, username, role, action, detail FROM audit_logs ORDER BY id DESC LIMIT 100`)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	defer rows.Close()
	var logs []AuditLog
	for rows.Next() {
		var item AuditLog
		_ = rows.Scan(&item.ID, &item.TS, &item.Username, &item.Role, &item.Action, &item.Detail)
		logs = append(logs, item)
	}
	writeJSON(w, http.StatusOK, logs)
}

func handleWS(w http.ResponseWriter, r *http.Request) {
	if !isOriginAllowed(r) {
		recordAudit("unknown", "none", "WS_REJECTED_ORIGIN", "Origin không hợp lệ: "+r.Header.Get("Origin"))
		http.Error(w, "Forbidden origin", http.StatusForbidden)
		return
	}
	sess, err := authenticateRequest(r)
	if err != nil {
		http.Error(w, "Unauthorized WebSocket", http.StatusUnauthorized)
		return
	}

	upgrader := websocket.Upgrader{
		CheckOrigin: func(req *http.Request) bool {
			return isOriginAllowed(req)
		},
	}

	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	wsMu.Lock()
	wsClients[conn] = true
	wsMu.Unlock()

	recordAudit(sess.Username, sess.Role, "WS_CONNECT", "Kết nối WebSocket hợp lệ")

	stateMu.RLock()
	st := latestState
	stateMu.RUnlock()
	initMsg, _ := json.Marshal(map[string]any{"type": "telemetry", "payload": st})
	_ = conn.WriteMessage(websocket.TextMessage, initMsg)

	for {
		if _, _, err := conn.ReadMessage(); err != nil {
			wsMu.Lock()
			delete(wsClients, conn)
			wsMu.Unlock()
			_ = conn.Close()
			break
		}
	}
}

func handleHistory(w http.ResponseWriter, r *http.Request) {
	rows, err := db.Query("SELECT ts, temperature, humidity, light, status FROM telemetry ORDER BY id DESC LIMIT 60")
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	defer rows.Close()

	var list []Telemetry
	for rows.Next() {
		var t Telemetry
		_ = rows.Scan(&t.Timestamp, &t.Temperature, &t.Humidity, &t.Light, &t.Status)
		t.VPD = calculateVPD(t.Temperature, t.Humidity)
		list = append(list, t)
	}
	for i, j := 0, len(list)-1; i < j; i, j = i+1, j-1 {
		list[i], list[j] = list[j], list[i]
	}
	writeJSON(w, http.StatusOK, list)
}

func handleStats(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, computeStats())
}

func handleConfig(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet {
		writeJSON(w, http.StatusOK, loadConfig())
		return
	}
	if r.Method == http.MethodPost {
		// Chỉ role admin được phép cập nhật cấu hình ngưỡng & Timer
		requireAuth("admin")(func(w http.ResponseWriter, r *http.Request) {
			var cfg Config
			if err := json.NewDecoder(r.Body).Decode(&cfg); err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
				return
			}
			saveConfig(cfg)
			b, _ := json.Marshal(cfg)
			_ = mqttServer.Publish("orchid/config", b, true, 1)
			broadcastWS("config", cfg)

			user := r.Header.Get("X-Auth-User")
			role := r.Header.Get("X-Auth-Role")
			recordAudit(user, role, "CONFIG_UPDATE", string(b))
			writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
		})(w, r)
		return
	}
	writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "Method not allowed"})
}

func handleControl(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "Method not allowed"})
		return
	}
	var cmd Command
	if err := json.NewDecoder(r.Body).Decode(&cmd); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	b, _ := json.Marshal(cmd)
	_ = mqttServer.Publish("orchid/cmd", b, false, 1)

	user := r.Header.Get("X-Auth-User")
	role := r.Header.Get("X-Auth-Role")
	recordAudit(user, role, "DEVICE_CONTROL", string(b))
	writeJSON(w, http.StatusOK, map[string]string{"status": "sent"})
}

// ==================== 9. KHỞI TẠO CHÍNH ====================

func main() {
	sessionTTL = parseSessionTTL()
	allowedOrigins = parseAllowedOrigins()

	_ = os.MkdirAll("/data", 0755)
	dbPath := getEnv("DB_PATH", "/data/orchid.db")
	mqttUser := getEnv("MQTT_USER", "")
	mqttPass := getEnv("MQTT_PASS", "")

	initDB(dbPath)
	initMQTT(mqttUser, mqttPass)
	go startSimulator()

	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write(indexHTML)
	})

	// Endpoints xác thực & phiên
	mux.HandleFunc("/api/login", handleLogin)
	mux.HandleFunc("/api/logout", requireAuth()(handleLogout))
	mux.HandleFunc("/api/me", handleMe)

	// Endpoints dữ liệu & cấu hình (yêu cầu đăng nhập; POST /api/config yêu cầu admin)
	mux.HandleFunc("/api/history", requireAuth("admin", "operator", "viewer")(handleHistory))
	mux.HandleFunc("/api/stats", requireAuth("admin", "operator", "viewer")(handleStats))
	mux.HandleFunc("/api/config", func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			requireAuth("admin", "operator", "viewer")(handleConfig)(w, r)
			return
		}
		handleConfig(w, r)
	})

	// Endpoint điều khiển thiết bị (yêu cầu operator hoặc admin; viewer bị 403)
	mux.HandleFunc("/api/control", requireAuth("admin", "operator")(handleControl))

	// Endpoints quản trị người dùng & nhật ký thao tác (chỉ admin)
	mux.HandleFunc("/api/users", requireAuth("admin")(handleUsers))
	mux.HandleFunc("/api/audit-logs", requireAuth("admin")(handleAuditLogs))

	// WebSocket bảo vệ Origin & phiên đăng nhập
	mux.HandleFunc("/ws", handleWS)

	srv := &http.Server{Addr: ":8080", Handler: mux}
	go func() {
		log.Println("[HTTP] Web Dashboard v2 đang chạy trên cổng :8080")
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatal(err)
		}
	}()

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig
	log.Println("Đang tắt server an toàn...")
	_ = mqttServer.Close()
}
