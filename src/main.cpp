#include <Arduino.h>
#include <HTTPClient.h>
#include <Preferences.h>
#include <PubSubClient.h>
#include <SPIFFS.h>
#include <WebServer.h>
#include <WiFi.h>
#include <WiFiClientSecure.h>
#include <ctype.h>
#include <string.h>
#include <time.h>
#include <DNSServer.h>
#include <freertos/FreeRTOS.h>
#include <freertos/queue.h>
#include <freertos/task.h>
#include "hivemq_ca.h"

// -------------------- User Configuration --------------------
static const char* DEFAULT_WIFI_SSID = "IEGONE";
static const char* DEFAULT_WIFI_PASSWORD = "@iegone@310";

// --- Integration Configurations (Hardcoded) ---
static const char* N8N_WEBHOOK_URL = "https://n8n.iegone.com/webhook/78f90371-6199-4db6-b644-e5f0fae74b2e";
static const char* N8N_WEBHOOK_TEST_URL = "https://n8n.iegone.com/webhook-test/78f90371-6199-4db6-b644-e5f0fae74b2e";

// MQTT (HiveMQ Cloud example) - set these values before flashing
// This firmware uses native MQTT over TLS (8883), not MQTT over WebSocket (8884).
static const char* MQTT_BROKER_HOST = "ccae1e0c17fa4e71a32101b15025d1b4.s1.eu.hivemq.cloud";
static constexpr uint16_t MQTT_BROKER_PORT = 8883;
static const char* MQTT_USERNAME = "Ahmed";
static const char* MQTT_PASSWORD = "Aa3310Aa";
static const char* MQTT_TOPIC_ROOT = "esp32";

static const char* NTP_TZ = "GST-4";  // Asia/Muscat
static const char* DEFAULT_DEVICE_LABEL = "gate-a";

static const char* EVENT_LOG_FILE = "/events.log";
static constexpr size_t EVENT_LOG_MAX_BYTES = 120 * 1024;

static constexpr bool USE_STATIC_IP = false;
static const IPAddress STATIC_IP(192, 168, 1, 120);
static const IPAddress GATEWAY_IP(192, 168, 1, 1);
static const IPAddress SUBNET_MASK(255, 255, 255, 0);
static const IPAddress DNS1_IP(8, 8, 8, 8);
static const IPAddress DNS2_IP(1, 1, 1, 1);

// Dashboard fallback AP (for local testing even if STA is offline)
static const char* TEST_AP_SSID = "ESP32-Wiegand-Test";
static const char* TEST_AP_PASSWORD = "12345678";
static constexpr bool DEFAULT_AP_ENABLED = true;
static constexpr uint8_t TEST_AP_CHANNEL = 1;
static constexpr bool TEST_AP_HIDDEN = true;
static constexpr uint8_t TEST_AP_MAX_CONNECTIONS = 4;

// Wiegand wiring Reader 1 (OUT)
static constexpr uint8_t WIEGAND1_D0_PIN = 26;
static constexpr uint8_t WIEGAND1_D1_PIN = 27;

// Wiegand wiring Reader 2 (IN)
static constexpr uint8_t WIEGAND2_D0_PIN = 32;
static constexpr uint8_t WIEGAND2_D1_PIN = 33;

// Timing and reliability
static constexpr uint32_t WIEGAND_FRAME_GAP_US = 12000;
static constexpr uint32_t WIEGAND_STALE_GAP_US = 35000;
static constexpr uint32_t WIEGAND_MIN_PULSE_INTERVAL_US = 120;
static constexpr uint32_t WIFI_RECONNECT_MS = 10000;
static constexpr uint32_t HTTP_CONNECT_TIMEOUT_MS = 1500;
static constexpr uint32_t HTTP_READ_TIMEOUT_MS = 2000;
static constexpr uint32_t POST_RETRY_DELAY_MS = 2500;
static constexpr uint8_t MAX_POST_RETRIES = 4;
static constexpr uint32_t MQTT_RECONNECT_MS = 5000;
static constexpr uint32_t MQTT_STATUS_INTERVAL_MS = 30000;
static constexpr uint16_t MQTT_PACKET_BUFFER_SIZE = 1024;
static constexpr uint32_t MQTT_NTP_WAIT_MAX_MS = 60000;
static constexpr uint32_t MQTT_NTP_WAIT_LOG_MS = 10000;
static constexpr bool MQTT_ALLOW_INSECURE_IF_NTP_UNSYNC = true;

// For 26-bit cards: user_id = low 16 bits
static constexpr bool USE_26BIT_CARD_NUMBER_AS_USER_ID = true;

static constexpr uint8_t EVENT_QUEUE_LENGTH = 20;

struct AccessEvent {
  uint32_t userId;
  uint32_t payload;
  uint8_t bits;
  uint32_t receivedAtMs;
  uint8_t readerId; // 1 = OUT, 2 = IN
};

struct Stats {
  uint32_t decodedAccepted;
  uint32_t queuedEvents;
  uint32_t postedOk;
  uint32_t postFailed;
  uint32_t localLogOk;
  uint32_t localLogFailed;
  uint32_t queueDropped;
  uint32_t unsupportedFrames;
  uint32_t parityFailed;
  uint32_t duplicateSuppressed;
  int32_t lastHttpStatus;
  bool lastPostOk;
  uint32_t lastPostMs;
  bool hasLastEvent;
  AccessEvent lastEvent;
};

QueueHandle_t g_eventQueue = nullptr;
WebServer g_server(80);
DNSServer g_dnsServer;
Preferences g_prefs;
WiFiClientSecure g_mqttSecureClient;
PubSubClient g_mqttClient(g_mqttSecureClient);

volatile uint64_t g_wiegand1Frame = 0;
volatile uint8_t g_wiegand1BitCount = 0;
volatile uint32_t g_lastPulse1Us = 0;
portMUX_TYPE g_wiegand1Mux = portMUX_INITIALIZER_UNLOCKED;

volatile uint64_t g_wiegand2Frame = 0;
volatile uint8_t g_wiegand2BitCount = 0;
volatile uint32_t g_lastPulse2Us = 0;
portMUX_TYPE g_wiegand2Mux = portMUX_INITIALIZER_UNLOCKED;

Stats g_stats = {};
portMUX_TYPE g_statsMux = portMUX_INITIALIZER_UNLOCKED;

unsigned long g_lastWifiAttemptMs = 0;
unsigned long g_wifiConnectedAtMs = 0;
unsigned long g_lastMqttAttemptMs = 0;
unsigned long g_lastMqttStatusMs = 0;
unsigned long g_lastMqttNtpWaitLogMs = 0;
uint32_t g_lastAcceptedUserId = 0;
unsigned long g_lastAcceptedMs = 0;
unsigned long g_lastUnsupportedLogMs = 0;
uint32_t g_unsupportedLogCounter = 0;
unsigned long g_lastNtpCheckMs = 0;
bool g_ntpSynced = false;
bool g_mqttConfigLogged = false;
bool g_mqttUsingInsecureTls = false;
String g_wifiSsid = DEFAULT_WIFI_SSID;
String g_wifiPassword = DEFAULT_WIFI_PASSWORD;
String g_deviceLabel = DEFAULT_DEVICE_LABEL;
bool g_apEnabled = DEFAULT_AP_ENABLED;
bool g_apRunning = false;
volatile bool g_mqttStatusPublishPending = true;

// Switch this to false when pushing to production to use N8N_WEBHOOK_URL
bool g_useTestWebhook = true;

struct DispatchResult {
  bool tried;
  bool ok;
  int32_t status;
};

static inline uint8_t bitAtMsbIndex(uint64_t value, uint8_t totalBits, uint8_t idxFromMsb) {
  return (value >> (totalBits - 1 - idxFromMsb)) & 0x1;
}

static String jsonEscape(const String& input) {
  String out;
  out.reserve(input.length() + 8);

  for (size_t i = 0; i < input.length(); ++i) {
    const char c = input.charAt(i);
    if (c == '"') out += "\\\"";
    else if (c == '\\') out += "\\\\";
    else if (c == '\n') out += "\\n";
    else if (c == '\r') out += "\\r";
    else if (c == '\t') out += "\\t";
    else out += c;
  }

  return out;
}

static String extractJsonField(const String& body, const char* key) {
  const String token = "\"" + String(key) + "\"";
  const int keyPos = body.indexOf(token);
  if (keyPos < 0) return "";

  const int colon = body.indexOf(':', keyPos + token.length());
  if (colon < 0) return "";

  int i = colon + 1;
  while (i < static_cast<int>(body.length()) && isspace(static_cast<unsigned char>(body[i]))) {
    i++;
  }
  if (i >= static_cast<int>(body.length())) return "";

  if (body[i] == '"') {
    i++;
    String out;
    while (i < static_cast<int>(body.length())) {
      const char c = body[i++];
      if (c == '\\' && i < static_cast<int>(body.length())) {
        out += body[i++];
        continue;
      }
      if (c == '"') break;
      out += c;
    }
    return out;
  }

  int end = i;
  while (end < static_cast<int>(body.length()) && body[end] != ',' && body[end] != '}') {
    end++;
  }
  String out = body.substring(i, end);
  out.trim();
  return out;
}

static bool parseBoolLike(const String& value, bool fallbackValue) {
  if (value.length() == 0) return fallbackValue;
  String v = value;
  v.toLowerCase();
  v.trim();
  if (v == "1" || v == "true" || v == "on" || v == "yes") return true;
  if (v == "0" || v == "false" || v == "off" || v == "no") return false;
  return fallbackValue;
}

static void saveRuntimeConfig() {
  g_prefs.begin("bridge", false);
  g_prefs.putString("wifi_ssid", g_wifiSsid);
  g_prefs.putString("wifi_pass", g_wifiPassword);
  g_prefs.putString("device_label", g_deviceLabel);
  g_prefs.putBool("use_test", g_useTestWebhook);
  g_prefs.putBool("ap_enabled", g_apEnabled);
  g_prefs.end();
}

static void loadRuntimeConfig() {
  g_prefs.begin("bridge", true);
  const String ssid = g_prefs.getString("wifi_ssid", DEFAULT_WIFI_SSID);
  const String pass = g_prefs.getString("wifi_pass", DEFAULT_WIFI_PASSWORD);
  const String deviceLabel = g_prefs.getString("device_label", DEFAULT_DEVICE_LABEL);
  const bool useTest = g_prefs.getBool("use_test", true);
  const bool apEnabled = g_prefs.getBool("ap_enabled", DEFAULT_AP_ENABLED);
  g_prefs.end();

  g_wifiSsid = ssid;
  g_wifiSsid.trim();
  g_wifiPassword = pass;
  g_deviceLabel = deviceLabel;
  g_deviceLabel.trim();
  g_useTestWebhook = useTest;
  g_apEnabled = apEnabled;

  if (g_wifiSsid.isEmpty()) {
    g_wifiSsid = DEFAULT_WIFI_SSID;
  }
  if (g_deviceLabel.isEmpty()) {
    g_deviceLabel = DEFAULT_DEVICE_LABEL;
  }

  Serial.printf("Configured WiFi SSID: %s\n", g_wifiSsid.c_str());
  Serial.printf("Configured webhook environment: %s\n", g_useTestWebhook ? "test" : "production");
  Serial.printf("Configured AP enabled: %s (hidden=%s)\n", g_apEnabled ? "true" : "false", TEST_AP_HIDDEN ? "true" : "false");
}

static bool applyWiFiConfig(const String& ssid, const String& password, bool keepOldPasswordIfEmpty) {
  String newSsid = ssid;
  newSsid.trim();
  if (newSsid.isEmpty()) {
    return false;
  }

  String newPassword = password;
  if (keepOldPasswordIfEmpty && newPassword.isEmpty()) {
    newPassword = g_wifiPassword;
  }

  g_wifiSsid = newSsid;
  g_wifiPassword = newPassword;
  saveRuntimeConfig();

  WiFi.disconnect(false, false);
  g_lastWifiAttemptMs = millis() - WIFI_RECONNECT_MS;
  WiFi.begin(g_wifiSsid.c_str(), g_wifiPassword.c_str());

  return true;
}

static bool startAccessPoint() {
  if (g_apRunning) {
    return true;
  }

  const bool started = WiFi.softAP(TEST_AP_SSID,
                                   TEST_AP_PASSWORD,
                                   TEST_AP_CHANNEL,
                                   TEST_AP_HIDDEN ? 1 : 0,
                                   TEST_AP_MAX_CONNECTIONS);
  if (!started) {
    Serial.println("Failed to start AP");
    g_apRunning = false;
    return false;
  }

  g_dnsServer.start(53, "*", WiFi.softAPIP());
  g_apRunning = true;
  Serial.printf("AP started. hidden=%s SSID=%s IP=%s\n",
                TEST_AP_HIDDEN ? "true" : "false",
                TEST_AP_SSID,
                WiFi.softAPIP().toString().c_str());
  return true;
}

static void stopAccessPoint() {
  if (!g_apRunning) {
    return;
  }
  g_dnsServer.stop();
  WiFi.softAPdisconnect(true);
  g_apRunning = false;
  Serial.println("AP stopped");
}

static bool applyAccessPointEnabled(bool enabled, bool requireStaConnectedToDisable, String& message) {
  if (!enabled && requireStaConnectedToDisable && WiFi.status() != WL_CONNECTED) {
    message = "Cannot disable AP while WiFi STA is offline";
    return false;
  }

  if (enabled) {
    if (!startAccessPoint()) {
      message = "Failed to enable AP";
      return false;
    }
    g_apEnabled = true;
    saveRuntimeConfig();
    message = "AP enabled (hidden)";
    return true;
  }

  stopAccessPoint();
  g_apEnabled = false;
  saveRuntimeConfig();
  message = "AP disabled";
  return true;
}

// Event modes normalizer removed

static void syncTimeIfNeeded(bool force = false) {
  if (WiFi.status() != WL_CONNECTED) return;

  const unsigned long nowMs = millis();
  if (!force && (nowMs - g_lastNtpCheckMs) < 30000) return;
  g_lastNtpCheckMs = nowMs;

  if (force || !g_ntpSynced) {
    configTzTime(NTP_TZ, "pool.ntp.org", "time.nist.gov", "time.google.com");
  }

  time_t now = time(nullptr);
  if (now > 1700000000) {
    if (!g_ntpSynced) {
      Serial.println("Time synced via NTP");
    }
    g_ntpSynced = true;
  }
}

static String formatEventTime() {
  time_t now = time(nullptr);
  if (now <= 1700000000) {
    return String("unsynced-") + String(millis() / 1000);
  }

  struct tm tmInfo;
  localtime_r(&now, &tmInfo);
  char buf[32];
  strftime(buf, sizeof(buf), "%Y-%m-%d %H:%M:%S", &tmInfo);
  return String(buf);
}

static String resolveEmployeeName(uint32_t userId) {
  return String("user-") + String(userId);
}

static Stats snapshotStats() {
  Stats copy;
  portENTER_CRITICAL(&g_statsMux);
  copy = g_stats;
  portEXIT_CRITICAL(&g_statsMux);
  return copy;
}

static void setLastEvent(const AccessEvent& event) {
  portENTER_CRITICAL(&g_statsMux);
  g_stats.hasLastEvent = true;
  g_stats.lastEvent = event;
  portEXIT_CRITICAL(&g_statsMux);
}

static void bumpCounter(uint32_t Stats::*field) {
  portENTER_CRITICAL(&g_statsMux);
  g_stats.*field += 1;
  portEXIT_CRITICAL(&g_statsMux);
}

static void setPostResult(bool ok, int32_t statusCode) {
  portENTER_CRITICAL(&g_statsMux);
  g_stats.lastPostOk = ok;
  g_stats.lastHttpStatus = statusCode;
  g_stats.lastPostMs = millis();
  if (ok) {
    g_stats.postedOk += 1;
  } else {
    g_stats.postFailed += 1;
  }
  portEXIT_CRITICAL(&g_statsMux);
  g_mqttStatusPublishPending = true;
}

static bool mqttConfigured() {
  return (MQTT_BROKER_HOST != nullptr && strlen(MQTT_BROKER_HOST) > 0);
}

static String mqttTopic(const char* leaf) {
  String t;
  t.reserve(64);
  t += MQTT_TOPIC_ROOT;
  t += "/";
  t += g_deviceLabel;
  t += "/";
  t += leaf;
  return t;
}

static bool mqttPublish(const String& topic, const String& payload, bool retained) {
  if (!g_mqttClient.connected()) return false;
  const bool ok = g_mqttClient.publish(topic.c_str(), payload.c_str(), retained);
  if (!ok) {
    Serial.printf("MQTT publish failed topic=%s state=%d\n", topic.c_str(), g_mqttClient.state());
  }
  return ok;
}

static void publishMqttStatus(const char* reason) {
  if (!g_mqttClient.connected()) return;
  const Stats stats = snapshotStats();

  String payload;
  payload.reserve(360);
  payload += "{\"online\":true,\"reason\":\"";
  payload += jsonEscape(String(reason));
  payload += "\",\"device\":\"";
  payload += jsonEscape(g_deviceLabel);
  payload += "\",\"wifi_connected\":";
  payload += (WiFi.status() == WL_CONNECTED ? "true" : "false");
  payload += ",\"wifi_ip\":\"";
  payload += WiFi.localIP().toString();
  payload += "\",\"use_test\":";
  payload += (g_useTestWebhook ? "true" : "false");
  payload += ",\"last_http_status\":";
  payload += String(stats.lastHttpStatus);
  payload += ",\"posted_ok\":";
  payload += String(stats.postedOk);
  payload += ",\"post_failed\":";
  payload += String(stats.postFailed);
  payload += ",\"queue_waiting\":";
  payload += String(uxQueueMessagesWaiting(g_eventQueue));
  payload += ",\"uptime_s\":";
  payload += String(millis() / 1000);
  payload += "}";

  mqttPublish(mqttTopic("status"), payload, true);
  g_lastMqttStatusMs = millis();
}

static void publishMqttAccessEvent(const AccessEvent& event, const char* stage) {
  if (!g_mqttClient.connected()) return;

  String payload;
  payload.reserve(320);
  payload += "{\"stage\":\"";
  payload += jsonEscape(String(stage));
  payload += "\",\"device\":\"";
  payload += jsonEscape(g_deviceLabel);
  payload += "\",\"event_type\":\"";
  payload += jsonEscape(event.readerId == 1 ? "out" : "in");
  payload += "\",\"user_id\":";
  payload += String(event.userId);
  payload += ",\"bits\":";
  payload += String(event.bits);
  payload += ",\"payload\":";
  payload += String(event.payload);
  payload += ",\"received_at_ms\":";
  payload += String(event.receivedAtMs);
  payload += ",\"timestamp\":\"";
  payload += jsonEscape(formatEventTime());
  payload += "\"}";

  mqttPublish(mqttTopic("events"), payload, false);
}

static void publishMqttAck(bool ok, const String& cmd, const String& message) {
  if (!g_mqttClient.connected()) return;
  String payload;
  payload.reserve(220);
  payload += "{\"ok\":";
  payload += (ok ? "true" : "false");
  payload += ",\"cmd\":\"";
  payload += jsonEscape(cmd);
  payload += "\",\"message\":\"";
  payload += jsonEscape(message);
  payload += "\",\"timestamp\":\"";
  payload += jsonEscape(formatEventTime());
  payload += "\"}";
  mqttPublish(mqttTopic("ack"), payload, false);
}

static void handleMqttCommand(const String& body) {
  String cmd = extractJsonField(body, "cmd");
  cmd.toLowerCase();
  cmd.trim();

  if (cmd.length() == 0) {
    publishMqttAck(false, "unknown", "Missing cmd");
    return;
  }

  if (cmd == "ping" || cmd == "status") {
    publishMqttAck(true, cmd, "Status published");
    publishMqttStatus("cmd_status");
    return;
  }

  if (cmd == "set_env") {
    const bool newUseTest = parseBoolLike(extractJsonField(body, "use_test"), g_useTestWebhook);
    g_useTestWebhook = newUseTest;
    saveRuntimeConfig();
    g_mqttStatusPublishPending = true;
    publishMqttAck(true, cmd, String("Environment set to ") + (g_useTestWebhook ? "test" : "production"));
    return;
  }

  if (cmd == "set_wifi") {
    const String ssid = extractJsonField(body, "ssid");
    const String pass = extractJsonField(body, "password");
    if (!applyWiFiConfig(ssid, pass, true)) {
      publishMqttAck(false, cmd, "SSID required");
      return;
    }
    publishMqttAck(true, cmd, "WiFi update accepted");
    return;
  }

  if (cmd == "reboot") {
    publishMqttAck(true, cmd, "Restarting");
    delay(250);
    ESP.restart();
    return;
  }

  publishMqttAck(false, cmd, "Unsupported cmd");
}

static void onMqttMessage(char* topic, byte* payload, unsigned int length) {
  String body;
  body.reserve(length + 1);
  for (unsigned int i = 0; i < length; ++i) {
    body += static_cast<char>(payload[i]);
  }

  Serial.printf("MQTT message topic=%s payload=%s\n", topic, body.c_str());
  handleMqttCommand(body);
}

static void connectMqttIfNeeded() {
  if (!mqttConfigured()) {
    if (!g_mqttConfigLogged) {
      Serial.println("MQTT disabled: configure MQTT_BROKER_HOST in main.cpp");
      g_mqttConfigLogged = true;
    }
    return;
  }

  if (WiFi.status() != WL_CONNECTED) return;
  if (g_mqttClient.connected()) return;

  // TLS certificate validation needs a sane device clock.
  syncTimeIfNeeded(true);
  const unsigned long now = millis();
  if (!g_ntpSynced) {
    if ((now - g_lastMqttNtpWaitLogMs) >= MQTT_NTP_WAIT_LOG_MS) {
      g_lastMqttNtpWaitLogMs = now;
      Serial.println("MQTT waiting for NTP sync before TLS connect");
    }

    if (!(MQTT_ALLOW_INSECURE_IF_NTP_UNSYNC && g_wifiConnectedAtMs > 0 && (now - g_wifiConnectedAtMs) >= MQTT_NTP_WAIT_MAX_MS)) {
      return;
    }

    if (!g_mqttUsingInsecureTls) {
      Serial.println("MQTT fallback: NTP sync timeout, using insecure TLS mode");
      g_mqttSecureClient.setInsecure();
      g_mqttUsingInsecureTls = true;
    }
  } else if (g_mqttUsingInsecureTls) {
    // Time is available again: return to CA-validated TLS.
    setupHiveMQTLS(g_mqttSecureClient);
    g_mqttUsingInsecureTls = false;
    Serial.println("MQTT TLS mode restored to CA validation");
  }

  if ((now - g_lastMqttAttemptMs) < MQTT_RECONNECT_MS) return;
  g_lastMqttAttemptMs = now;

  IPAddress brokerIp;
  if (!WiFi.hostByName(MQTT_BROKER_HOST, brokerIp)) {
    Serial.printf("MQTT DNS lookup failed for host=%s\n", MQTT_BROKER_HOST);
    return;
  }
  Serial.printf("MQTT broker resolved host=%s ip=%s\n", MQTT_BROKER_HOST, brokerIp.toString().c_str());

  uint64_t chipId = ESP.getEfuseMac();
  char clientId[40];
  snprintf(clientId, sizeof(clientId), "esp32-%04X%08X", static_cast<uint16_t>(chipId >> 32), static_cast<uint32_t>(chipId));

  const String statusTopic = mqttTopic("status");
  const char* offlinePayload = "{\"online\":false}";
  bool connected = false;

  Serial.printf("MQTT connecting to %s:%u\n", MQTT_BROKER_HOST, MQTT_BROKER_PORT);
  if (strlen(MQTT_USERNAME) > 0) {
    connected = g_mqttClient.connect(clientId,
                                     MQTT_USERNAME,
                                     MQTT_PASSWORD,
                                     statusTopic.c_str(),
                                     1,
                                     true,
                                     offlinePayload);
  } else {
    connected = g_mqttClient.connect(clientId,
                                     statusTopic.c_str(),
                                     1,
                                     true,
                                     offlinePayload);
  }

  if (!connected) {
    Serial.printf("MQTT connect failed state=%d\n", g_mqttClient.state());
    char tlsErr[160];
    const int tlsCode = g_mqttSecureClient.lastError(tlsErr, sizeof(tlsErr));
    if (tlsCode != 0) {
      Serial.printf("MQTT TLS lastError=%d (%s)\n", tlsCode, tlsErr);
    }
    return;
  }

  const String cmdTopic = mqttTopic("cmd");
  g_mqttClient.subscribe(cmdTopic.c_str());
  Serial.printf("MQTT connected. Subscribed to %s\n", cmdTopic.c_str());
  g_mqttStatusPublishPending = true;
  publishMqttStatus("mqtt_connected");
}

static void serviceMqtt() {
  connectMqttIfNeeded();
  if (!g_mqttClient.connected()) return;

  g_mqttClient.loop();

  const unsigned long now = millis();
  if (g_mqttStatusPublishPending || (now - g_lastMqttStatusMs) >= MQTT_STATUS_INTERVAL_MS) {
    g_mqttStatusPublishPending = false;
    publishMqttStatus("periodic");
  }
}

uint8_t countOnesInRange(uint64_t frame, uint8_t totalBits, uint8_t startIdx, uint8_t endIdx) {
  uint8_t ones = 0;
  for (uint8_t i = startIdx; i <= endIdx; ++i) {
    ones += bitAtMsbIndex(frame, totalBits, i);
  }
  return ones;
}

bool checkParity26(uint64_t frame) {
  const uint8_t leadingParity = bitAtMsbIndex(frame, 26, 0);
  const uint8_t trailingParity = bitAtMsbIndex(frame, 26, 25);

  const uint8_t firstHalfOnes = countOnesInRange(frame, 26, 1, 12);
  const uint8_t secondHalfOnes = countOnesInRange(frame, 26, 13, 24);

  const bool firstHalfEvenOk = (leadingParity == (firstHalfOnes % 2));
  const bool secondHalfOddOk = (trailingParity == ((secondHalfOnes % 2) == 0 ? 1 : 0));

  return firstHalfEvenOk && secondHalfOddOk;
}

bool checkParity34(uint64_t frame) {
  const uint8_t leadingParity = bitAtMsbIndex(frame, 34, 0);
  const uint8_t trailingParity = bitAtMsbIndex(frame, 34, 33);

  const uint8_t firstHalfOnes = countOnesInRange(frame, 34, 1, 16);
  const uint8_t secondHalfOnes = countOnesInRange(frame, 34, 17, 32);

  const bool firstHalfEvenOk = (leadingParity == (firstHalfOnes % 2));
  const bool secondHalfOddOk = (trailingParity == ((secondHalfOnes % 2) == 0 ? 1 : 0));

  return firstHalfEvenOk && secondHalfOddOk;
}

bool isParityValid(uint64_t frame, uint8_t bits) {
  if (bits == 26) return checkParity26(frame);
  if (bits == 34) return checkParity34(frame);
  return false;
}

uint32_t extractPayload(uint64_t frame, uint8_t bits) {
  const uint8_t payloadBits = bits - 2;
  const uint64_t mask = ((1ULL << payloadBits) - 1ULL);
  const uint64_t payload = (frame >> 1) & mask;
  return static_cast<uint32_t>(payload);
}

uint32_t deriveUserId(uint32_t payload, uint8_t bits) {
  if (bits == 26 && USE_26BIT_CARD_NUMBER_AS_USER_ID) {
    return payload & 0xFFFF;
  }
  return payload;
}

static void appendLocalEventLog(const AccessEvent& event, const char* stage, const DispatchResult* dispatchResult) {
  String line;
  line.reserve(380);
  line += "{\"time\":\"";
  line += jsonEscape(formatEventTime());
  line += "\",\"stage\":\"";
  line += jsonEscape(stage);
  line += "\",\"event_type\":\"";
  line += jsonEscape(event.readerId == 1 ? "out" : "in");
  line += "\",\"device\":\"";
  line += jsonEscape(g_deviceLabel);
  line += "\",\"user_id\":";
  line += String(event.userId);
  line += ",\"employee\":\"";
  line += jsonEscape(resolveEmployeeName(event.userId));
  line += "\",\"bits\":";
  line += String(event.bits);
  line += ",\"payload\":";
  line += String(event.payload);

  if (dispatchResult != nullptr) {
    line += ",\"delivery_ok\":";
    line += dispatchResult->ok ? "true" : "false";
  }

  line += "}\n";

  File existing = SPIFFS.open(EVENT_LOG_FILE, FILE_READ);
  if (existing) {
    const size_t currentSize = existing.size();
    existing.close();
    if (currentSize > EVENT_LOG_MAX_BYTES) {
      SPIFFS.remove(EVENT_LOG_FILE);
    }
  }

  File f = SPIFFS.open(EVENT_LOG_FILE, FILE_APPEND);
  if (!f) {
    bumpCounter(&Stats::localLogFailed);
    return;
  }

  const size_t written = f.print(line);
  f.close();
  if (written > 0) {
    bumpCounter(&Stats::localLogOk);
  } else {
    bumpCounter(&Stats::localLogFailed);
  }
}

static String buildEventPayloadJson(const AccessEvent& event) {
  String payload;
  payload.reserve(420);
  payload += "{\"device\":\"";
  payload += jsonEscape(g_deviceLabel);
  payload += "\",\"event_type\":\"";
  payload += jsonEscape(event.readerId == 1 ? "out" : "in");
  payload += "\",\"user_id\":";
  payload += String(event.userId);
  payload += ",\"employee_name\":\"";
  payload += jsonEscape(resolveEmployeeName(event.userId));
  payload += "\",\"timestamp\":\"";
  payload += jsonEscape(formatEventTime());
  payload += "\",\"wiegand_bits\":";
  payload += String(event.bits);
  payload += ",\"wiegand_payload\":";
  payload += String(event.payload);
  payload += ",\"received_at_ms\":";
  payload += String(event.receivedAtMs);
  payload += "}";
  return payload;
}

static bool postJsonToUrl(const String& url, const String& apiKey, const String& body, int32_t& statusCodeOut) {
  statusCodeOut = -1;
  if (WiFi.status() != WL_CONNECTED) return false;
  if (url.length() == 0) return false;

  HTTPClient http;
  WiFiClient client;
  WiFiClientSecure clientSecure;
  http.setConnectTimeout(HTTP_CONNECT_TIMEOUT_MS);
  http.setTimeout(HTTP_READ_TIMEOUT_MS);

  bool beginOk = false;
  if (url.startsWith("https://")) {
    clientSecure.setInsecure();
    beginOk = http.begin(clientSecure, url);
  } else {
    beginOk = http.begin(client, url);
  }

  if (!beginOk) {
    statusCodeOut = -2;
    return false;
  }

  http.addHeader("Content-Type", "application/json");
  if (apiKey.length() > 0) {
    http.addHeader("x-api-key", apiKey);
  }

  statusCodeOut = http.POST(body);
  const bool ok = (statusCodeOut >= 200 && statusCodeOut < 300);
  http.end();
  return ok;
}

static DispatchResult dispatchEvent(const AccessEvent& event) {
  DispatchResult result = {};
  const String payload = buildEventPayloadJson(event);
  const bool primaryUseTest = g_useTestWebhook;
  const String primaryUrl = primaryUseTest ? String(N8N_WEBHOOK_TEST_URL) : String(N8N_WEBHOOK_URL);

  result.tried = true;
  result.ok = postJsonToUrl(primaryUrl, "", payload, result.status);

  if (!result.ok) {
    String errText = (result.status < 0) ? HTTPClient::errorToString(result.status) : String("HTTP_") + String(result.status);
    Serial.printf("Webhook (%s) failed status=%ld err=%s\n",
                  primaryUseTest ? "test" : "prod",
                  static_cast<long>(result.status),
                  errText.c_str());

    const bool shouldFallback = (result.status < 0 || result.status == 404 || result.status >= 500);
    if (shouldFallback) {
      const bool fallbackUseTest = !primaryUseTest;
      const String fallbackUrl = fallbackUseTest ? String(N8N_WEBHOOK_TEST_URL) : String(N8N_WEBHOOK_URL);
      int32_t fallbackStatus = -1;
      const bool fallbackOk = postJsonToUrl(fallbackUrl, "", payload, fallbackStatus);

      if (fallbackOk) {
        result.ok = true;
        result.status = fallbackStatus;
        g_useTestWebhook = fallbackUseTest;
        saveRuntimeConfig();
        Serial.printf("Webhook fallback OK on %s status=%ld (environment switched)\n",
                      fallbackUseTest ? "test" : "prod",
                      static_cast<long>(fallbackStatus));
      } else {
        result.status = fallbackStatus;
        String fbErrText = (fallbackStatus < 0) ? HTTPClient::errorToString(fallbackStatus) : String("HTTP_") + String(fallbackStatus);
        Serial.printf("Webhook fallback (%s) failed status=%ld err=%s\n",
                      fallbackUseTest ? "test" : "prod",
                      static_cast<long>(fallbackStatus),
                      fbErrText.c_str());
      }
    }
  } else {
    Serial.printf("Webhook (%s) OK status=%ld\n",
                  primaryUseTest ? "test" : "prod",
                  static_cast<long>(result.status));
  }

  return result;
}

void senderTask(void* /*pvParameters*/) {
  AccessEvent event;

  for (;;) {
    if (xQueueReceive(g_eventQueue, &event, pdMS_TO_TICKS(200)) != pdTRUE) {
      vTaskDelay(pdMS_TO_TICKS(30));
      continue;
    }

    while (WiFi.status() != WL_CONNECTED) {
      vTaskDelay(pdMS_TO_TICKS(400));
    }

    bool delivered = false;
    int32_t statusCode = -1;
    DispatchResult result = {};

    for (uint8_t attempt = 1; attempt <= MAX_POST_RETRIES; ++attempt) {
      result = dispatchEvent(event);
      if (result.ok) {
        delivered = true;
        statusCode = result.status;
        break;
      }
      statusCode = result.status;
      vTaskDelay(pdMS_TO_TICKS(POST_RETRY_DELAY_MS));
    }

    appendLocalEventLog(event, delivered ? "sent" : "failed", &result);
    setPostResult(delivered, statusCode);

    if (!delivered) {
      Serial.printf("Dropped event user_id=%lu after retries\n", static_cast<unsigned long>(event.userId));
    }
  }
}

void IRAM_ATTR wiegand1D0ISR() {
  const uint32_t nowUs = micros();
  portENTER_CRITICAL_ISR(&g_wiegand1Mux);
  const uint32_t deltaUs = (g_lastPulse1Us == 0) ? 0 : (nowUs - g_lastPulse1Us);

  if (g_lastPulse1Us != 0 && deltaUs < WIEGAND_MIN_PULSE_INTERVAL_US) {
    portEXIT_CRITICAL_ISR(&g_wiegand1Mux);
    return;
  }

  if (g_lastPulse1Us != 0 && deltaUs > WIEGAND_STALE_GAP_US) {
    g_wiegand1Frame = 0;
    g_wiegand1BitCount = 0;
  }

  if (g_wiegand1BitCount < 64) {
    g_wiegand1Frame <<= 1;
    g_wiegand1BitCount++;
  } else {
    g_wiegand1Frame = 0;
    g_wiegand1BitCount = 0;
  }
  g_lastPulse1Us = nowUs;
  portEXIT_CRITICAL_ISR(&g_wiegand1Mux);
}

void IRAM_ATTR wiegand1D1ISR() {
  const uint32_t nowUs = micros();
  portENTER_CRITICAL_ISR(&g_wiegand1Mux);
  const uint32_t deltaUs = (g_lastPulse1Us == 0) ? 0 : (nowUs - g_lastPulse1Us);

  if (g_lastPulse1Us != 0 && deltaUs < WIEGAND_MIN_PULSE_INTERVAL_US) {
    portEXIT_CRITICAL_ISR(&g_wiegand1Mux);
    return;
  }

  if (g_lastPulse1Us != 0 && deltaUs > WIEGAND_STALE_GAP_US) {
    g_wiegand1Frame = 0;
    g_wiegand1BitCount = 0;
  }

  if (g_wiegand1BitCount < 64) {
    g_wiegand1Frame = (g_wiegand1Frame << 1) | 0x1;
    g_wiegand1BitCount++;
  } else {
    g_wiegand1Frame = 0;
    g_wiegand1BitCount = 0;
  }
  g_lastPulse1Us = nowUs;
  portEXIT_CRITICAL_ISR(&g_wiegand1Mux);
}

void IRAM_ATTR wiegand2D0ISR() {
  const uint32_t nowUs = micros();
  portENTER_CRITICAL_ISR(&g_wiegand2Mux);
  const uint32_t deltaUs = (g_lastPulse2Us == 0) ? 0 : (nowUs - g_lastPulse2Us);

  if (g_lastPulse2Us != 0 && deltaUs < WIEGAND_MIN_PULSE_INTERVAL_US) {
    portEXIT_CRITICAL_ISR(&g_wiegand2Mux);
    return;
  }

  if (g_lastPulse2Us != 0 && deltaUs > WIEGAND_STALE_GAP_US) {
    g_wiegand2Frame = 0;
    g_wiegand2BitCount = 0;
  }

  if (g_wiegand2BitCount < 64) {
    g_wiegand2Frame <<= 1;
    g_wiegand2BitCount++;
  } else {
    g_wiegand2Frame = 0;
    g_wiegand2BitCount = 0;
  }
  g_lastPulse2Us = nowUs;
  portEXIT_CRITICAL_ISR(&g_wiegand2Mux);
}

void IRAM_ATTR wiegand2D1ISR() {
  const uint32_t nowUs = micros();
  portENTER_CRITICAL_ISR(&g_wiegand2Mux);
  const uint32_t deltaUs = (g_lastPulse2Us == 0) ? 0 : (nowUs - g_lastPulse2Us);

  if (g_lastPulse2Us != 0 && deltaUs < WIEGAND_MIN_PULSE_INTERVAL_US) {
    portEXIT_CRITICAL_ISR(&g_wiegand2Mux);
    return;
  }

  if (g_lastPulse2Us != 0 && deltaUs > WIEGAND_STALE_GAP_US) {
    g_wiegand2Frame = 0;
    g_wiegand2BitCount = 0;
  }

  if (g_wiegand2BitCount < 64) {
    g_wiegand2Frame = (g_wiegand2Frame << 1) | 0x1;
    g_wiegand2BitCount++;
  } else {
    g_wiegand2Frame = 0;
    g_wiegand2BitCount = 0;
  }
  g_lastPulse2Us = nowUs;
  portEXIT_CRITICAL_ISR(&g_wiegand2Mux);
}

bool popCompletedFrame(uint8_t readerId, uint64_t& frame, uint8_t& bits) {
  uint32_t lastPulse;
  uint8_t currentCount;

  portMUX_TYPE* mux = (readerId == 1) ? &g_wiegand1Mux : &g_wiegand2Mux;
  volatile uint32_t* pLastPulse = (readerId == 1) ? &g_lastPulse1Us : &g_lastPulse2Us;
  volatile uint8_t* pBitCount = (readerId == 1) ? &g_wiegand1BitCount : &g_wiegand2BitCount;
  volatile uint64_t* pFrame = (readerId == 1) ? &g_wiegand1Frame : &g_wiegand2Frame;

  portENTER_CRITICAL(mux);
  lastPulse = *pLastPulse;
  currentCount = *pBitCount;
  portEXIT_CRITICAL(mux);

  if (currentCount == 0) return false;

  if (static_cast<uint32_t>(micros() - lastPulse) < WIEGAND_FRAME_GAP_US) {
    return false;
  }

  portENTER_CRITICAL(mux);
  frame = *pFrame;
  bits = *pBitCount;
  *pFrame = 0;
  *pBitCount = 0;
  *pLastPulse = 0;
  portEXIT_CRITICAL(mux);

  return (bits > 0);
}

void queueEvent(const AccessEvent& event) {
  if (xQueueSend(g_eventQueue, &event, 0) != pdTRUE) {
    bumpCounter(&Stats::queueDropped);
    Serial.printf("Event queue full, dropping user_id=%lu\n", static_cast<unsigned long>(event.userId));
    appendLocalEventLog(event, "queue_drop", nullptr);
    return;
  }

  bumpCounter(&Stats::queuedEvents);
  setLastEvent(event);
  appendLocalEventLog(event, "queued", nullptr);
  publishMqttAccessEvent(event, "queued");
  g_mqttStatusPublishPending = true;

  Serial.printf("Queued event: user_id=%lu bits=%u payload=%lu\n",
                static_cast<unsigned long>(event.userId),
                event.bits,
                static_cast<unsigned long>(event.payload));
}

void reportUnsupportedLength(uint8_t bits) {
  g_unsupportedLogCounter++;
  const unsigned long now = millis();
  if ((now - g_lastUnsupportedLogMs) >= 3000) {
    Serial.printf("Unsupported Wiegand frames in last 3s: %lu (latest=%u)\n",
                  static_cast<unsigned long>(g_unsupportedLogCounter),
                  bits);
    g_unsupportedLogCounter = 0;
    g_lastUnsupportedLogMs = now;
  }
}

void queueDecodedFrame(uint8_t readerId, uint64_t frame, uint8_t bits) {
  if (bits != 26 && bits != 34) {
    bumpCounter(&Stats::unsupportedFrames);
    reportUnsupportedLength(bits);
    return;
  }

  if (!isParityValid(frame, bits)) {
    bumpCounter(&Stats::parityFailed);
    Serial.printf("Parity check failed for %u-bit frame\n", bits);
    return;
  }

  const uint32_t payload = extractPayload(frame, bits);
  const uint32_t userId = deriveUserId(payload, bits);

  const unsigned long now = millis();
  if (userId == g_lastAcceptedUserId && (now - g_lastAcceptedMs) < 800) {
    bumpCounter(&Stats::duplicateSuppressed);
    return;
  }

  g_lastAcceptedUserId = userId;
  g_lastAcceptedMs = now;

  AccessEvent event;
  event.userId = userId;
  event.payload = payload;
  event.bits = bits;
  event.receivedAtMs = now;
  event.readerId = readerId;

  bumpCounter(&Stats::decodedAccepted);
  queueEvent(event);
}

void connectWifiIfNeeded() {
  if (g_wifiSsid.isEmpty()) {
    return;
  }

  if (WiFi.status() == WL_CONNECTED) {
    return;
  }

  const unsigned long now = millis();
  if ((now - g_lastWifiAttemptMs) < WIFI_RECONNECT_MS) {
    return;
  }

  g_lastWifiAttemptMs = now;
  Serial.printf("WiFi reconnect attempt to SSID '%s'\n", g_wifiSsid.c_str());
  WiFi.disconnect(false, false);
  WiFi.begin(g_wifiSsid.c_str(), g_wifiPassword.c_str());
}

String buildDashboardHtml() {
  String html;
  html.reserve(15000); // Increased reserve for more CSS/HTML
  html += "<!doctype html><html lang='en'><head><meta charset='utf-8'>";
  html += "<meta name='viewport' content='width=device-width,initial-scale=1'>";
  html += "<title>ESP32 Dashboard</title>";
  html += "<style>";
  html += ":root { --primary: #2563eb; --primary-hover: #1d4ed8; --bg: #f8fafc; --surface: #ffffff; --text: #0f172a; --text-muted: #64748b; --border: #e2e8f0; --success: #10b981; --error: #ef4444; --card-shadow: 0 4px 6px -1px rgb(0 0 0 / 0.1), 0 2px 4px -2px rgb(0 0 0 / 0.1); }";
  html += "*, *::before, *::after { box-sizing: border-box; }";
  html += "body { font-family: system-ui, -apple-system, sans-serif; background: var(--bg); margin: 0; padding: 20px; color: var(--text); line-height: 1.5; }";
  html += ".wrap { max-width: 1000px; margin: 0 auto; }";
  html += "h1 { margin: 0 0 24px; font-size: 1.75rem; color: var(--text); font-weight: 700; text-align: center; }";
  html += ".section-title { font-size: 1.1rem; font-weight: 600; margin-bottom: 12px; border-bottom: 2px solid var(--border); padding-bottom: 4px; display: inline-block; }";
  html += ".card { background: var(--surface); border-radius: 12px; padding: 20px; box-shadow: var(--card-shadow); border: 1px solid var(--border); margin-bottom: 20px; }";
  html += ".grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(280px, 1fr)); gap: 20px; }";
  html += ".stats-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(140px, 1fr)); gap: 12px; }";
  html += ".stat-box { background: var(--bg); border-radius: 8px; padding: 12px; text-align: center; border: 1px solid var(--border); }";
  html += ".stat-box .v { font-size: 1.5rem; font-weight: 700; margin: 4px 0; }";
  html += ".stat-box .k { font-size: 0.8rem; color: var(--text-muted); text-transform: uppercase; letter-spacing: 0.5px; }";
  html += ".form-group { margin-bottom: 16px; }";
  html += ".form-group label { display: block; font-size: 0.9rem; font-weight: 500; margin-bottom: 6px; color: var(--text); }";
  html += "input[type='text'], input[type='password'], select { width: 100%; padding: 10px 12px; border: 1px solid var(--border); border-radius: 6px; font-size: 0.95rem; transition: border-color 0.15s; }";
  html += "input:focus, select:focus { outline: none; border-color: var(--primary); box-shadow: 0 0 0 3px rgba(37,99,235,0.1); }";
  html += "button { background: var(--primary); color: white; border: none; padding: 10px 16px; border-radius: 6px; font-weight: 600; cursor: pointer; transition: background 0.15s; font-size: 0.95rem; }";
  html += "button:hover { background: var(--primary-hover); }";
  html += "button:disabled { opacity: 0.6; cursor: not-allowed; }";
  html += ".btn-secondary { background: var(--surface); color: var(--text); border: 1px solid var(--border); }";
  html += ".btn-secondary:hover { background: var(--bg); }";
  html += ".flex-gap { display: flex; gap: 12px; align-items: center; flex-wrap: wrap; }";
  html += ".notice { font-size: 0.85rem; color: var(--text-muted); margin-top: 6px; display: block; }";
  html += ".ok { color: var(--success); } .bad { color: var(--error); }";
  html += ".mono { font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace; font-size: 0.85rem; word-break: break-all; }";
  html += ".checkbox-label { display: flex; align-items: center; gap: 8px; cursor: pointer; font-weight: normal; }";
  html += ".checkbox-label input { width: auto; transform: scale(1.1); }";
  html += "#msg { padding: 10px; border-radius: 6px; background: var(--bg); border: 1px solid var(--border); font-size: 0.9rem; min-height: 42px; display: flex; align-items: center; }";
  html += "</style></head><body><div class='wrap'>";
  html += "<h1>ESP32 Thin Client</h1>";
  html += "<div class='card' style='padding:12px; display:flex; gap:12px; align-items:center; flex-wrap:wrap;'>";
  html += "<button id='btnLogs' class='btn-secondary'>View Local Logs</button>";
  html += "<div id='msg' style='flex:1; margin:0;'>Welcome. System ready.</div>";
  html += "</div>";

  html += "<div class='grid'>";
  html += "<div>";
  html += "<div class='card'>";
  html += "<div class='section-title'>Wi-Fi Configuration</div>";
  html += "<div class='form-group'><label>SSID</label><input id='ssid' type='text' placeholder='Enter network name'></div>";
  html += "<div class='form-group'><label>Password</label><input id='pass' type='password' placeholder='Leave empty to keep current'></div>";
  html += "<button id='btnSaveWifi' style='width:100%'>Connect / Save Wi-Fi</button>";
  html += "<span class='notice'>Device will attempt to reconnect immediately.</span>";
  html += "</div>";

  html += "<div class='card'>";
  html += "<div class='section-title'>Environment</div>";
  html += "<div class='form-group'><label class='checkbox-label'><input type='checkbox' id='testEnv' checked> Use n8n Test Webhook</label></div>";
  html += "<button id='btnSaveEnv' style='width:100%'>Save Environment</button>";
  html += "</div>";

  html += "<div class='card'>";
  html += "<div class='section-title'>AP Security</div>";
  html += "<div class='form-group'><label class='checkbox-label'><input type='checkbox' id='apEnabled' checked> Enable local AP (Hidden SSID)</label></div>";
  html += "<button id='btnSaveAp' style='width:100%'>Apply AP Security</button>";
  html += "<span class='notice'>For safety, AP can be disabled only when Wi-Fi is connected.</span>";
  html += "</div>";
  html += "</div>";

  html += "<div class='card'><div class='section-title' style='margin-bottom:20px;'>Live Status Update</div>";
  html += "<div class='stats-grid' style='margin-bottom:20px;'>";
  html += "<div class='stat-box'><div class='k'>WiFi Status</div><div id='wifi' class='v'>-</div><div id='ssidLabel' class='mono'>-</div></div>";
  html += "<div class='stat-box'><div class='k'>Local IPs (AP/STA)</div><div class='v' style='font-size:1.1rem; line-height:2.6rem'><span id='ap_ip'>-</span> / <span id='sta_ip'>-</span></div></div>";
  html += "<div class='stat-box'><div class='k'>Last HTTP POST</div><div id='post' class='v'>-</div><div id='postCode' class='mono'>-</div></div>";
  html += "</div>";
  
  html += "<div class='stats-grid'>";
  html += "<div class='stat-box'><div class='k'>Decoded Events</div><div id='decoded' class='v'>0</div></div>";
  html += "<div class='stat-box'><div class='k'>Queued</div><div id='queued' class='v'>0</div></div>";
  html += "<div class='stat-box'><div class='k'>Hook Delivered</div><div id='ok' class='v ok'>0</div></div>";
  html += "<div class='stat-box'><div class='k'>Hook Failed</div><div id='fail' class='v bad'>0</div></div>";
  html += "<div class='stat-box'><div class='k'>Local Log OK</div><div id='logOk' class='v ok'>0</div></div>";
  html += "<div class='stat-box'><div class='k'>Unsupported</div><div id='unsupported' class='v'>0</div></div>";
  html += "</div>";
  html += "<div style='margin-top:16px; padding:12px; background:var(--bg); border:1px solid var(--border); border-radius:6px;'><span class='k' style='font-size:0.8rem;color:var(--text-muted);text-transform:uppercase'>Last Event Raw Data</span><div id='lastEvent' class='mono' style='margin-top:4px'>-</div></div>";
  html += "</div>";

  html += "</div><script>";
  html += "const $=id=>document.getElementById(id);";
  html += "const showMsg=(txt,isErr=false)=> { const m=$('msg'); m.textContent=txt; m.style.color=isErr?'var(--error)':'var(--text)'; };";
  html += "async function loadConfig(){try{const r=await fetch('/api/config');const c=await r.json();$('ssid').value=c.ssid||'';$('testEnv').checked=c.use_test;$('apEnabled').checked=c.ap_enabled;}catch(e){showMsg('Config read failed',true);}}";
  html += "async function refresh(){try{const r=await fetch('/api/status');const d=await r.json();";
  html += "$('wifi').textContent=d.wifi_connected?'Connected':'Offline';";
  html += "$('wifi').className='v '+(d.wifi_connected?'ok':'bad');";
  html += "$('ssidLabel').textContent = d.wifi_ssid ? d.wifi_ssid : 'N/A';";
  html += "$('ap_ip').textContent = d.ap_ip; $('sta_ip').textContent = d.wifi_ip;";
  html += "$('post').textContent=d.last_post_ok?'Success':'Fail';";
  html += "$('post').className='v '+(d.last_post_ok?'ok':(d.last_post_ms===0?'':'bad'));";
  html += "$('postCode').textContent='HTTP: '+d.last_http_status+' (Queue: '+d.queue_waiting+'/'+d.queue_capacity+') AP: '+(d.ap_running?'On':'Off');";
  html += "$('decoded').textContent=d.decoded_accepted;$('queued').textContent=d.queued_events;";
  html += "$('ok').textContent=d.posted_ok;$('fail').textContent=d.post_failed;";
  html += "$('unsupported').textContent=d.unsupported_frames;";
  html += "$('logOk').textContent=d.local_log_ok;";
  html += "if(d.last_event) $('lastEvent').textContent=JSON.stringify(d.last_event);";
  html += "}catch(e){}}";
  html += "$('btnLogs').addEventListener('click',()=>{window.open('/api/logs','_blank');});";
  html += "$('btnSaveWifi').addEventListener('click',async()=>{";
  html += "try{$('btnSaveWifi').disabled=true; showMsg('Connecting...');";
  html += "const body={ssid:$('ssid').value.trim(),password:$('pass').value};";
  html += "const r=await fetch('/api/config',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)});";
  html += "const d=await r.json();showMsg(d.message||'Saved');$('pass').value='';";
  html += "await loadConfig();await refresh();";
  html += "}catch(e){showMsg('Save failed',true);}";
  html += "finally{$('btnSaveWifi').disabled=false;}});";
  html += "$('btnSaveEnv').addEventListener('click',async()=>{";
  html += "try{$('btnSaveEnv').disabled=true; showMsg('Saving...');";
  html += "const body={use_test:$('testEnv').checked};";
  html += "const r=await fetch('/api/env',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)});";
  html += "const d=await r.json();showMsg(d.message||'Saved');";
  html += "}catch(e){showMsg('Save failed',true);}";
  html += "finally{$('btnSaveEnv').disabled=false;}});";
  html += "$('btnSaveAp').addEventListener('click',async()=>{";
  html += "try{$('btnSaveAp').disabled=true; showMsg('Applying AP security...');";
  html += "const body={ap_enabled:$('apEnabled').checked};";
  html += "const r=await fetch('/api/ap',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)});";
  html += "const d=await r.json();showMsg(d.message||'Saved',!r.ok);";
  html += "if(!r.ok){await loadConfig();}";
  html += "await refresh();";
  html += "}catch(e){showMsg('Save failed',true);}";
  html += "finally{$('btnSaveAp').disabled=false;}});";
  html += "setInterval(refresh,2000);loadConfig();refresh();";
  html += "</script></body></html>";
  return html;
}

void handleDashboard() {
  g_server.send(200, "text/html", buildDashboardHtml());
}

void handleApiStatus() {
  const Stats stats = snapshotStats();

  String json;
  json.reserve(1180);
  json += "{";
  json += "\"wifi_connected\":";
  json += (WiFi.status() == WL_CONNECTED ? "true" : "false");
  json += ",\"wifi_ssid\":\"";
  json += jsonEscape(WiFi.SSID());
  json += "\",\"configured_ssid\":\"";
  json += jsonEscape(g_wifiSsid);
  json += "\",\"wifi_ip\":\"";
  json += WiFi.localIP().toString();
  json += "\",\"ap_ip\":\"";
  json += WiFi.softAPIP().toString();
  json += "\",\"ap_enabled\":";
  json += (g_apEnabled ? "true" : "false");
  json += ",\"ap_running\":";
  json += (g_apRunning ? "true" : "false");
  json += ",\"ap_hidden\":";
  json += (TEST_AP_HIDDEN ? "true" : "false");
  json += ",\"ap_clients\":";
  json += String(g_apRunning ? WiFi.softAPgetStationNum() : 0);
  json += ",\"wifi_rssi\":";
  json += String(WiFi.RSSI());
  json += ",\"ntp_synced\":";
  json += (g_ntpSynced ? "true" : "false");
  json += ",\"queue_waiting\":";
  json += String(uxQueueMessagesWaiting(g_eventQueue));
  json += ",\"queue_capacity\":";
  json += String(EVENT_QUEUE_LENGTH);
  json += ",\"device_label\":\"";
  json += jsonEscape(g_deviceLabel);
  json += "\"";
  json += ",\"mqtt_connected\":";
  json += (g_mqttClient.connected() ? "true" : "false");
  json += ",\"mqtt_state\":";
  json += String(g_mqttClient.state());
  json += ",\"mqtt_tls_insecure\":";
  json += (g_mqttUsingInsecureTls ? "true" : "false");
  json += ",\"mqtt_cmd_topic\":\"";
  json += jsonEscape(mqttTopic("cmd"));
  json += "\"";

  json += ",\"decoded_accepted\":";
  json += String(stats.decodedAccepted);
  json += ",\"queued_events\":";
  json += String(stats.queuedEvents);
  json += ",\"posted_ok\":";
  json += String(stats.postedOk);
  json += ",\"post_failed\":";
  json += String(stats.postFailed);
  json += ",\"local_log_ok\":";
  json += String(stats.localLogOk);
  json += ",\"local_log_failed\":";
  json += String(stats.localLogFailed);
  json += ",\"queue_dropped\":";
  json += String(stats.queueDropped);
  json += ",\"unsupported_frames\":";
  json += String(stats.unsupportedFrames);
  json += ",\"parity_failed\":";
  json += String(stats.parityFailed);
  json += ",\"duplicate_suppressed\":";
  json += String(stats.duplicateSuppressed);

  json += ",\"last_http_status\":";
  json += String(stats.lastHttpStatus);
  json += ",\"last_post_ok\":";
  json += (stats.lastPostOk ? "true" : "false");
  json += ",\"last_post_ms\":";
  json += String(stats.lastPostMs);

  json += ",\"last_event\":";
  if (stats.hasLastEvent) {
    json += "{";
    json += "\"user_id\":" + String(stats.lastEvent.userId);
    json += ",\"payload\":" + String(stats.lastEvent.payload);
    json += ",\"bits\":" + String(stats.lastEvent.bits);
    json += ",\"received_at_ms\":" + String(stats.lastEvent.receivedAtMs);
    json += "}";
  } else {
    json += "null";
  }

  json += "}";

  g_server.send(200, "application/json", json);
}

void handleApiConfig() {
  if (g_server.method() == HTTP_GET) {
    String json = "{\"ssid\":\"" + jsonEscape(g_wifiSsid) + "\",\"has_password\":";
    json += (g_wifiPassword.isEmpty() ? "false" : "true");
    json += ",\"use_test\":";
    json += (g_useTestWebhook ? "true" : "false");
    json += ",\"ap_enabled\":";
    json += (g_apEnabled ? "true" : "false");
    json += ",\"ap_hidden\":";
    json += (TEST_AP_HIDDEN ? "true" : "false");
    json += "}";
    g_server.send(200, "application/json", json);
    return;
  }

  if (g_server.method() == HTTP_POST) {
    const String body = g_server.arg("plain");
    String ssid = extractJsonField(body, "ssid");
    String pass = extractJsonField(body, "password");

    if (ssid.isEmpty()) {
      ssid = g_wifiSsid;
    }

    if (!applyWiFiConfig(ssid, pass, true)) {
      g_server.send(400, "application/json", "{\"ok\":false,\"message\":\"SSID required\"}");
      return;
    }

    String json = "{\"ok\":true,\"message\":\"WiFi saved and reconnecting\",\"ssid\":\"";
    json += jsonEscape(g_wifiSsid);
    json += "\"}";
    g_mqttStatusPublishPending = true;
    g_server.send(200, "application/json", json);
    return;
  }

  g_server.send(405, "application/json", "{\"ok\":false,\"message\":\"Method not allowed\"}");
}

void handleApiEnv() {
  if (g_server.method() == HTTP_POST) {
    const String body = g_server.arg("plain");
    g_useTestWebhook = parseBoolLike(extractJsonField(body, "use_test"), g_useTestWebhook);
    saveRuntimeConfig();
    g_mqttStatusPublishPending = true;
    g_server.send(200, "application/json", "{\"ok\":true,\"message\":\"Environment saved\"}");
    return;
  }
  g_server.send(405, "application/json", "{\"ok\":false,\"message\":\"Method not allowed\"}");
}

void handleApiAp() {
  if (g_server.method() == HTTP_POST) {
    const String body = g_server.arg("plain");
    const bool requestedEnabled = parseBoolLike(extractJsonField(body, "ap_enabled"), g_apEnabled);
    String message;
    if (!applyAccessPointEnabled(requestedEnabled, true, message)) {
      const int code = (WiFi.status() != WL_CONNECTED && !requestedEnabled) ? 409 : 500;
      String json = "{\"ok\":false,\"message\":\"" + jsonEscape(message) + "\"}";
      g_server.send(code, "application/json", json);
      return;
    }

    g_mqttStatusPublishPending = true;
    String json = "{\"ok\":true,\"ap_enabled\":";
    json += (g_apEnabled ? "true" : "false");
    json += ",\"ap_running\":";
    json += (g_apRunning ? "true" : "false");
    json += ",\"message\":\"";
    json += jsonEscape(message);
    json += "\"}";
    g_server.send(200, "application/json", json);
    return;
  }
  g_server.send(405, "application/json", "{\"ok\":false,\"message\":\"Method not allowed\"}");
}

void setupWebServer() {
  auto redirectToPortal = []() {
    String targetIp = g_apRunning ? WiFi.softAPIP().toString() : WiFi.localIP().toString();
    if (targetIp == "0.0.0.0") {
      targetIp = WiFi.softAPIP().toString();
    }
    g_server.sendHeader("Location", "http://" + targetIp, true);
    g_server.send(302, "text/plain", "");
  };

  g_server.on("/", HTTP_GET, handleDashboard);
  g_server.on("/api/status", HTTP_GET, handleApiStatus);
  g_server.on("/api/config", HTTP_GET, handleApiConfig);
  g_server.on("/api/config", HTTP_POST, handleApiConfig);
  g_server.on("/api/env", HTTP_POST, handleApiEnv);
  g_server.on("/api/ap", HTTP_POST, handleApiAp);
  g_server.on("/generate_204", HTTP_ANY, redirectToPortal);
  g_server.on("/hotspot-detect.html", HTTP_ANY, redirectToPortal);
  g_server.on("/ncsi.txt", HTTP_ANY, redirectToPortal);
  g_server.on("/connecttest.txt", HTTP_ANY, redirectToPortal);
  g_server.on("/favicon.ico", HTTP_ANY, []() { g_server.send(204); });

  g_server.onNotFound([redirectToPortal]() {
    if (g_server.method() == HTTP_OPTIONS) {
      g_server.send(204);
      return;
    }
    redirectToPortal();
  });

  g_server.begin();
  Serial.println("Dashboard ready:");
  if (g_apRunning) {
    Serial.printf("- AP:  http://%s\n", WiFi.softAPIP().toString().c_str());
  } else {
    Serial.println("- AP:  disabled");
  }
  Serial.printf("- STA: http://%s\n", WiFi.localIP().toString().c_str());
}

void onWiFiEvent(WiFiEvent_t event, WiFiEventInfo_t /*info*/) {
  if (event == ARDUINO_EVENT_WIFI_STA_GOT_IP) {
    Serial.printf("WiFi connected. IP=%s\n", WiFi.localIP().toString().c_str());
    g_wifiConnectedAtMs = millis();
    g_lastMqttNtpWaitLogMs = 0;
    syncTimeIfNeeded(true);
    g_lastMqttAttemptMs = millis() - MQTT_RECONNECT_MS;
    g_mqttStatusPublishPending = true;
  } else if (event == ARDUINO_EVENT_WIFI_STA_DISCONNECTED) {
    Serial.println("WiFi disconnected");
    g_wifiConnectedAtMs = 0;
    g_lastMqttNtpWaitLogMs = 0;
    g_ntpSynced = false;
    g_mqttStatusPublishPending = true;
  }
}

void setup() {
  Serial.begin(115200);
  delay(300);

  Serial.println("ESP32 Wiegand -> ERP bridge starting");

  pinMode(WIEGAND1_D0_PIN, INPUT_PULLUP);
  pinMode(WIEGAND1_D1_PIN, INPUT_PULLUP);
  attachInterrupt(digitalPinToInterrupt(WIEGAND1_D0_PIN), wiegand1D0ISR, FALLING);
  attachInterrupt(digitalPinToInterrupt(WIEGAND1_D1_PIN), wiegand1D1ISR, FALLING);

  pinMode(WIEGAND2_D0_PIN, INPUT_PULLUP);
  pinMode(WIEGAND2_D1_PIN, INPUT_PULLUP);
  attachInterrupt(digitalPinToInterrupt(WIEGAND2_D0_PIN), wiegand2D0ISR, FALLING);
  attachInterrupt(digitalPinToInterrupt(WIEGAND2_D1_PIN), wiegand2D1ISR, FALLING);

  g_eventQueue = xQueueCreate(EVENT_QUEUE_LENGTH, sizeof(AccessEvent));
  if (g_eventQueue == nullptr) {
    Serial.println("Failed to create event queue");
    while (true) {
      delay(1000);
    }
  }

  loadRuntimeConfig();

  if (!SPIFFS.begin(true)) {
    Serial.println("SPIFFS init failed");
  } else {
    Serial.println("SPIFFS ready for local event logs");
  }

  WiFi.mode(WIFI_AP_STA);
  WiFi.setSleep(false);
  WiFi.onEvent(onWiFiEvent);

  setupHiveMQTLS(g_mqttSecureClient);
  g_mqttClient.setServer(MQTT_BROKER_HOST, MQTT_BROKER_PORT);
  g_mqttClient.setCallback(onMqttMessage);
  g_mqttClient.setBufferSize(MQTT_PACKET_BUFFER_SIZE);

  if (g_apEnabled) {
    startAccessPoint();
  } else {
    g_apRunning = false;
    Serial.println("AP disabled by configuration");
  }

  if (USE_STATIC_IP) {
    if (!WiFi.config(STATIC_IP, GATEWAY_IP, SUBNET_MASK, DNS1_IP, DNS2_IP)) {
      Serial.println("Static IP configuration failed; continuing with DHCP");
    }
  }

  g_lastWifiAttemptMs = millis() - WIFI_RECONNECT_MS;
  connectWifiIfNeeded();
  syncTimeIfNeeded(true);

  setupWebServer();

  BaseType_t taskOk = xTaskCreatePinnedToCore(
      senderTask,
      "erp_sender",
      6144,
      nullptr,
      1,
      nullptr,
      1);

  if (taskOk != pdPASS) {
    Serial.println("Failed to start sender task");
    while (true) {
      delay(1000);
    }
  }

  Serial.println("Setup completed. Waiting for Wiegand data...");
}

void loop() {
  connectWifiIfNeeded();
  syncTimeIfNeeded();
  serviceMqtt();
  if (g_apRunning) {
    g_dnsServer.processNextRequest();
  }

  uint64_t frame1 = 0;
  uint8_t bits1 = 0;
  if (popCompletedFrame(1, frame1, bits1)) {
    queueDecodedFrame(1, frame1, bits1);
  }

  uint64_t frame2 = 0;
  uint8_t bits2 = 0;
  if (popCompletedFrame(2, frame2, bits2)) {
    queueDecodedFrame(2, frame2, bits2);
  }

  g_server.handleClient();

  delay(1);
}
