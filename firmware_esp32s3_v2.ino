/**
 * ============================================================================
 * DỰ ÁN: HỆ THỐNG GIÁM SÁT VÀ ĐIỀU KHIỂN VI KHÍ HẬU VƯỜN LAN THÔNG MINH (v2)
 * NỀN TẢNG PHẦN CỨNG : Vi điều khiển ESP32-S3 (Edge Node)
 * MÁY CHỦ CLOUD     : Go Backend + Nhúng MQTT Broker + SQLite (https://iotptit.site)
 * CẬP NHẬT v2:
 *   - Tách thông tin kết nối Wi-Fi & MQTT ra tệp cấu hình riêng "config.h".
 *   - Giữ trọn lọc nhiễu Median 9 mẫu (LDR) & Moving Average 5 mẫu (DHT11),
 *     cảnh báo TFT chữ đỏ + nhãn "(!) CAO" / "(!) THAP" (%-9s), chống dội 60ms
 *     + khóa nhiễu xung Relay 500ms, Auto (300s) / Manual (Timer), LittleFS Offline.
 * ============================================================================
 */

#include <WiFi.h>
#include <PubSubClient.h>
#include <ArduinoJson.h>
#include <DHT.h>
#include <TFT_eSPI.h>
#include <LittleFS.h>
using fs::File;
#include <time.h>
#include <algorithm>
#include "config.h"

WiFiClient espClient;
PubSubClient mqtt(espClient);
TFT_eSPI tft = TFT_eSPI();

// ==================== 1. SƠ ĐỒ CHÂN PHẦN CỨNG (GPIO) ====================
#define DHT_PIN       1
#define DHT_TYPE      DHT11
DHT dht(DHT_PIN, DHT_TYPE);

#define LDR_PIN       2
#define RELAY_MIST    41
#define RELAY_FAN     42

#define BTN_MODE      19
#define BTN_MIST      20
#define BTN_FAN       40

// ==================== 2. NGƯỠNG, TIMER & TRẠNG THÁI ====================
float tempMin  = 20.0, tempMax  = 34.0;
float humidMin = 50.0, humidMax = 90.0;
float lightMin = 20.0, lightMax = 80.0;

unsigned long fanTimerSec    = 10;
unsigned long mistTimerSec   = 10;
unsigned long reportInterval = 3000;

bool isManualMode = false;
bool mistState    = false;
bool fanState     = false;
bool isAlert      = false;

unsigned long fanStartTime       = 0;
unsigned long mistStartTime      = 0;
unsigned long fanDurationMs      = 0;
unsigned long mistDurationMs     = 0;
unsigned long lastRelaySwitch    = 0;
unsigned long lastCountdownPrint = 0;

float curTemp = 0.0, curHumid = 0.0, curLight = 0.0;

unsigned long lastSensorRead = 0;
unsigned long lastCloudSend  = 0;
unsigned long lastMqttRetry  = 0;
unsigned long lastBtnPress   = 0;

const char* OFFLINE_FILE      = "/offline_log.jsonl";
const int MAX_OFFLINE_RECORDS = 100;

// ==================== 3. CHẤP HÀNH & ĐỒNG BỘ CLOUD ====================

void applyRelayStates() {
  lastRelaySwitch = millis();
  digitalWrite(RELAY_MIST, mistState ? HIGH : LOW);
  digitalWrite(RELAY_FAN,  fanState  ? HIGH : LOW);
}

void publishStateToCloud() {
  if (!mqtt.connected()) return;
  int sysStatus = isAlert ? 0 : 1;

  time_t now;
  time(&now);
  uint64_t tsMs = (now > 1700000000) ? ((uint64_t)now * 1000ULL) : 0;

  JsonDocument doc;
  if (tsMs > 0) doc["ts"] = tsMs;
  doc["temperature"] = curTemp;
  doc["humidity"]    = curHumid;
  doc["light"]       = curLight;
  doc["status"]      = sysStatus;
  doc["isManual"]    = isManualMode;
  doc["mist"]        = mistState;
  doc["fan"]         = fanState;

  char buffer[256];
  serializeJson(doc, buffer);
  mqtt.publish("orchid/telemetry", buffer);
}

void setFan(bool state, unsigned long durationSec, const char* source) {
  fanState = state;
  if (state && durationSec > 0) {
    fanStartTime  = millis();
    fanDurationMs = durationSec * 1000UL;
    Serial.printf("[FAN - %s] BAT trong %lu giay\n", source, durationSec);
  } else {
    fanDurationMs = 0;
    Serial.printf("[FAN - %s] TAT\n", source);
  }
  applyRelayStates();
}

void setMist(bool state, unsigned long durationSec, const char* source) {
  mistState = state;
  if (state && durationSec > 0) {
    mistStartTime  = millis();
    mistDurationMs = durationSec * 1000UL;
    Serial.printf("[MIST - %s] BAT trong %lu giay\n", source, durationSec);
  } else {
    mistDurationMs = 0;
    Serial.printf("[MIST - %s] TAT\n", source);
  }
  applyRelayStates();
}

// ==================== 4. LỌC NHIỄU CẢM BIẾN ====================

float readMedianLight() {
  const int N = 9;
  int samples[N];
  for (int i = 0; i < N; i++) {
    samples[i] = analogRead(LDR_PIN);
    delayMicroseconds(500);
  }
  std::sort(samples, samples + N);
  int medianRaw = samples[N / 2];
  return (float)(4095 - medianRaw) / 4095.0f * 100.0f;
}

bool readMovingAverageDHT(float &tOut, float &hOut) {
  float tSum = 0, hSum = 0;
  int valid = 0;
  for (int i = 0; i < 10 && valid < 5; i++) {
    float t = dht.readTemperature();
    float h = dht.readHumidity();
    if (!isnan(t) && !isnan(h)) {
      tSum += t;
      hSum += h;
      valid++;
    }
    delay(25);
  }
  if (valid == 0) return false;
  tOut = tSum / valid;
  hOut = hSum / valid;
  return true;
}

// ==================== 5. GIAO DIỆN MÀN HÌNH TFT ====================

void initStaticUI() {
  tft.fillScreen(TFT_WHITE);
  tft.fillRect(0, 0, 320, 34, TFT_LIGHTGREY);
  tft.drawFastHLine(0, 34, 320, TFT_BLACK);
  tft.drawFastHLine(0, 130, 320, TFT_DARKGREY);
}

void updateUI() {
  bool isWifiOk  = (WiFi.status() == WL_CONNECTED);
  bool isCloudOk = (isWifiOk && mqtt.connected());

  tft.setTextSize(2);
  tft.setCursor(8, 9);
  if (isCloudOk) {
    tft.setTextColor(TFT_DARKGREEN, TFT_LIGHTGREY);
    tft.print("CLOUD: OK      ");
  } else if (isWifiOk) {
    tft.setTextColor(TFT_MAROON, TFT_LIGHTGREY);
    tft.print("WIFI: WAIT...  ");
  } else {
    tft.setTextColor(TFT_RED, TFT_LIGHTGREY);
    tft.print("WIFI: OFFLINE  ");
  }

  time_t now;
  struct tm timeinfo;
  time(&now);
  localtime_r(&now, &timeinfo);
  char timeStr[12];
  strftime(timeStr, sizeof(timeStr), "%H:%M:%S", &timeinfo);
  tft.setTextColor(TFT_BLACK, TFT_LIGHTGREY);
  tft.setCursor(215, 9);
  tft.print(timeStr);

  const char* tempTag = "";
  uint16_t tempColor  = TFT_BLACK;
  if (curTemp > tempMax) {
    tempTag   = " (!) CAO ";
    tempColor = TFT_RED;
  } else if (curTemp < tempMin) {
    tempTag   = " (!) THAP";
    tempColor = TFT_RED;
  }
  tft.setCursor(10, 44);
  tft.setTextColor(tempColor, TFT_WHITE);
  tft.printf("Nhiet do:%.1fC%-9s", curTemp, tempTag);

  const char* humidTag = "";
  uint16_t humidColor  = TFT_NAVY;
  if (curHumid > humidMax) {
    humidTag   = " (!) CAO ";
    humidColor = TFT_RED;
  } else if (curHumid < humidMin) {
    humidTag   = " (!) THAP";
    humidColor = TFT_RED;
  }
  tft.setCursor(10, 74);
  tft.setTextColor(humidColor, TFT_WHITE);
  tft.printf("Do am   :%.1f%%%-9s", curHumid, humidTag);

  const char* lightTag = "";
  uint16_t lightColor  = TFT_BLACK;
  if (curLight > lightMax) {
    lightTag   = " (!) CAO ";
    lightColor = TFT_RED;
  } else if (curLight < lightMin) {
    lightTag   = " (!) THAP";
    lightColor = TFT_RED;
  }
  tft.setCursor(10, 104);
  tft.setTextColor(lightColor, TFT_WHITE);
  tft.printf("Anh sang:%.1f%%%-9s", curLight, lightTag);

  if (isManualMode) {
    tft.fillRoundRect(10, 138, 300, 36, 6, TFT_ORANGE);
    tft.setTextColor(TFT_BLACK, TFT_ORANGE);
    tft.setCursor(65, 148);
    tft.print("CHE DO: MANUAL");
  } else {
    tft.fillRoundRect(10, 138, 300, 36, 6, TFT_DARKGREEN);
    tft.setTextColor(TFT_WHITE, TFT_DARKGREEN);
    tft.setCursor(55, 148);
    tft.print("CHE DO: AUTOMATIC");
  }

  if (mistState) {
    tft.fillRoundRect(10, 184, 145, 46, 6, TFT_BLUE);
    tft.setTextColor(TFT_WHITE, TFT_BLUE);
    tft.setCursor(32, 199);
    tft.print("AM: BAT");
  } else {
    tft.fillRoundRect(10, 184, 145, 46, 6, TFT_LIGHTGREY);
    tft.setTextColor(TFT_BLACK, TFT_LIGHTGREY);
    tft.setCursor(32, 199);
    tft.print("AM: TAT");
  }

  if (fanState) {
    tft.fillRoundRect(165, 184, 145, 46, 6, TFT_BLUE);
    tft.setTextColor(TFT_WHITE, TFT_BLUE);
    tft.setCursor(178, 199);
    tft.print("QUAT: BAT");
  } else {
    tft.fillRoundRect(165, 184, 145, 46, 6, TFT_LIGHTGREY);
    tft.setTextColor(TFT_BLACK, TFT_LIGHTGREY);
    tft.setCursor(178, 199);
    tft.print("QUAT: TAT");
  }
}

// ==================== 6. NÚT NHẤN, CHỐNG DỘI 60MS & KHÓA RELAY 500MS ====================

bool isButtonPressedClean(int pin) {
  if (digitalRead(pin) == LOW) {
    delay(60);
    if (digitalRead(pin) == LOW) {
      return true;
    }
  }
  return false;
}

void handleButtons() {
  unsigned long now = millis();
  if (now - lastBtnPress < 350 || now - lastRelaySwitch < 500) return;

  if (isButtonPressedClean(BTN_MODE)) {
    lastBtnPress = millis();
    isManualMode = !isManualMode;
    setFan(false, 0, "NUT_MODE");
    setMist(false, 0, "NUT_MODE");
    updateUI();
    publishStateToCloud();
  }
  else if (isButtonPressedClean(BTN_MIST)) {
    lastBtnPress = millis();
    if (isManualMode) {
      bool nextState = !mistState;
      setMist(nextState, nextState ? mistTimerSec : 0, "NUT_MIST");
      updateUI();
      publishStateToCloud();
    }
  }
  else if (isButtonPressedClean(BTN_FAN)) {
    lastBtnPress = millis();
    if (isManualMode) {
      bool nextState = !fanState;
      setFan(nextState, nextState ? fanTimerSec : 0, "NUT_FAN");
      updateUI();
      publishStateToCloud();
    }
  }
}

// ==================== 7. LƯU ĐỆM OFFLINE LITTLEFS & MQTT ====================

void saveOfflineRecord(float t, float h, float l, int status) {
  File fRead = LittleFS.open(OFFLINE_FILE, "r");
  int lines = 0;
  if (fRead) {
    while (fRead.available()) {
      if (fRead.read() == '\n') lines++;
    }
    fRead.close();
  }
  if (lines >= MAX_OFFLINE_RECORDS) {
    LittleFS.remove(OFFLINE_FILE);
  }

  File fAppend = LittleFS.open(OFFLINE_FILE, "a");
  if (fAppend) {
    time_t now;
    time(&now);
    uint64_t tsMs = (now > 1700000000) ? ((uint64_t)now * 1000ULL) : 0;
    JsonDocument doc;
    if (tsMs > 0) doc["ts"] = tsMs;
    doc["temperature"] = t;
    doc["humidity"]    = h;
    doc["light"]       = l;
    doc["status"]      = status;
    doc["isManual"]    = isManualMode;
    doc["mist"]        = mistState;
    doc["fan"]         = fanState;
    serializeJson(doc, fAppend);
    fAppend.println();
    fAppend.close();
  }
}

void flushOfflineDataToCloud() {
  if (!LittleFS.exists(OFFLINE_FILE) || !mqtt.connected()) return;
  File f = LittleFS.open(OFFLINE_FILE, "r");
  if (!f) return;

  while (f.available()) {
    String line = f.readStringUntil('\n');
    line.trim();
    if (line.length() > 0) {
      mqtt.publish("orchid/telemetry", line.c_str());
      delay(50);
    }
  }
  f.close();
  LittleFS.remove(OFFLINE_FILE);
}

bool parseRpcBool(JsonVariant val) {
  if (val.is<bool>()) return val.as<bool>();
  if (val.is<int>()) return val.as<int>() != 0;
  if (val.is<const char*>()) {
    String s = val.as<String>();
    s.toLowerCase();
    return (s == "true" || s == "1" || s == "on");
  }
  return false;
}

void mqttCallback(char* topic, byte* payload, unsigned int length) {
  String topicStr = String(topic);
  JsonDocument doc;
  if (deserializeJson(doc, payload, length)) return;

  if (topicStr == "orchid/config") {
    if (doc.containsKey("temp_min"))  tempMin  = doc["temp_min"].as<float>();
    if (doc.containsKey("temp_max"))  tempMax  = doc["temp_max"].as<float>();
    if (doc.containsKey("humid_min")) humidMin = doc["humid_min"].as<float>();
    if (doc.containsKey("humid_max")) humidMax = doc["humid_max"].as<float>();
    if (doc.containsKey("light_min")) lightMin = doc["light_min"].as<float>();
    if (doc.containsKey("light_max")) lightMax = doc["light_max"].as<float>();

    if (doc.containsKey("fan_timer") && doc["fan_timer"].as<unsigned long>() > 0) {
      fanTimerSec = doc["fan_timer"].as<unsigned long>();
    }
    if (doc.containsKey("mist_timer") && doc["mist_timer"].as<unsigned long>() > 0) {
      mistTimerSec = doc["mist_timer"].as<unsigned long>();
    }
    if (doc.containsKey("report_interval") && doc["report_interval"].as<unsigned long>() >= 1000) {
      reportInterval = doc["report_interval"].as<unsigned long>();
    }
  }
  else if (topicStr == "orchid/cmd") {
    const char* method = doc["method"] | "";
    bool params = parseRpcBool(doc["params"]);

    if (strcmp(method, "setMode") == 0) {
      if (isManualMode != params) {
        isManualMode = params;
        setFan(false, 0, "CLOUD_MODE");
        setMist(false, 0, "CLOUD_MODE");
      }
    }
    else if (strcmp(method, "setFan") == 0 && isManualMode) {
      setFan(params, params ? fanTimerSec : 0, "CLOUD_RPC");
    }
    else if (strcmp(method, "setMist") == 0 && isManualMode) {
      setMist(params, params ? mistTimerSec : 0, "CLOUD_RPC");
    }

    updateUI();
    publishStateToCloud();
  }
}

void reconnectMQTT() {
  if (WiFi.status() != WL_CONNECTED) {
    WiFi.begin(WIFI_SSID, WIFI_PASS);
    return;
  }
  if (mqtt.connect(MQTT_CLIENT_ID, MQTT_USER, MQTT_PASS)) {
    mqtt.subscribe("orchid/cmd");
    mqtt.subscribe("orchid/config");
    mqtt.publish("orchid/config/get", "{}");
    flushOfflineDataToCloud();
    publishStateToCloud();
  }
}

// ==================== 8. SETUP & LOOP ====================

void setup() {
  Serial.begin(115200);

  neopixelWrite(48, 0, 0, 0);
  pinMode(48, OUTPUT);
  digitalWrite(48, LOW);

  digitalWrite(RELAY_MIST, LOW);
  digitalWrite(RELAY_FAN, LOW);
  pinMode(RELAY_MIST, OUTPUT);
  pinMode(RELAY_FAN, OUTPUT);

  pinMode(BTN_MODE, INPUT_PULLUP);
  pinMode(BTN_MIST, INPUT_PULLUP);
  pinMode(BTN_FAN,  INPUT_PULLUP);

  LittleFS.begin(true);
  dht.begin();
  tft.init();
  tft.setRotation(1);
  initStaticUI();

  WiFi.begin(WIFI_SSID, WIFI_PASS);
  configTime(7 * 3600, 0, "pool.ntp.org", "time.nist.gov");

  mqtt.setServer(MQTT_SERVER, MQTT_PORT);
  mqtt.setCallback(mqttCallback);
  mqtt.setBufferSize(1024);

  updateUI();
}

void loop() {
  unsigned long now = millis();

  if (!mqtt.connected()) {
    if (now - lastMqttRetry >= 5000) {
      lastMqttRetry = now;
      reconnectMQTT();
    }
  } else {
    mqtt.loop();
  }

  now = millis();

  if ((fanState || mistState) && (now - lastCountdownPrint >= 1000)) {
    lastCountdownPrint = now;
    if (fanState && fanDurationMs > 0 && now >= fanStartTime) {
      long remFan = (long)(fanDurationMs - (now - fanStartTime)) / 1000;
      Serial.printf("[TIMER] Quat gio con lai: %ld giay\n", remFan > 0 ? remFan : 0);
    }
    if (mistState && mistDurationMs > 0 && now >= mistStartTime) {
      long remMist = (long)(mistDurationMs - (now - mistStartTime)) / 1000;
      Serial.printf("[TIMER] Phun am con lai: %ld giay\n", remMist > 0 ? remMist : 0);
    }
  }

  if (fanState && fanDurationMs > 0 && (now >= fanStartTime) && (now - fanStartTime >= fanDurationMs)) {
    setFan(false, 0, "HET_TIMER");
    updateUI();
    publishStateToCloud();
  }
  if (mistState && mistDurationMs > 0 && (now >= mistStartTime) && (now - mistStartTime >= mistDurationMs)) {
    setMist(false, 0, "HET_TIMER");
    updateUI();
    publishStateToCloud();
  }

  handleButtons();

  if (now - lastSensorRead >= 2000) {
    lastSensorRead = now;
    float t, h;
    if (readMovingAverageDHT(t, h)) {
      curTemp  = t;
      curHumid = h;
    }
    curLight = readMedianLight();

    bool tempErr  = (curTemp < tempMin || curTemp > tempMax);
    bool humidErr = (curHumid < humidMin || curHumid > humidMax);
    bool lightErr = (curLight < lightMin || curLight > lightMax);
    isAlert = (tempErr || humidErr || lightErr);

    if (!isManualMode) {
      if (curTemp > tempMax && !fanState) {
        setFan(true, 300, "AUTO_TEMP");
      }
      if (curHumid < humidMin && !mistState) {
        setMist(true, 300, "AUTO_HUMID");
      }
    }
    updateUI();
  }

  if (now - lastCloudSend >= reportInterval) {
    lastCloudSend = now;
    if (mqtt.connected()) {
      publishStateToCloud();
    } else {
      saveOfflineRecord(curTemp, curHumid, curLight, isAlert ? 0 : 1);
    }
  }
}

