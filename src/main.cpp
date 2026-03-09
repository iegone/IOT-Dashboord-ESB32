#include <Arduino.h>
#include <HTTPClient.h>
#include <Preferences.h>
#include <WebServer.h>
#include <WiFi.h>
#include <ctype.h>
#include <freertos/FreeRTOS.h>
#include <freertos/queue.h>
#include <freertos/task.h>

// -------------------- User Configuration --------------------
static const char* DEFAULT_WIFI_SSID = "IEGONE";
static const char* DEFAULT_WIFI_PASSWORD = "@iegone@310";

static const char* ERP_API_URL = "http://192.168.1.50:8080/api/attendance";
static const char* ERP_API_KEY = "";  // Optional header: X-API-Key

static constexpr bool USE_STATIC_IP = false;
static const IPAddress STATIC_IP(192, 168, 1, 120);
static const IPAddress GATEWAY_IP(192, 168, 1, 1);
static const IPAddress SUBNET_MASK(255, 255, 255, 0);
static const IPAddress DNS1_IP(8, 8, 8, 8);
static const IPAddress DNS2_IP(1, 1, 1, 1);

// Dashboard fallback AP (for local testing even if STA is offline)
static const char* TEST_AP_SSID = "ESP32-Wiegand-Test";
static const char* TEST_AP_PASSWORD = "12345678";

// Wiegand wiring
static constexpr uint8_t WIEGAND_D0_PIN = 26;
static constexpr uint8_t WIEGAND_D1_PIN = 27;

// Timing and reliability
static constexpr uint32_t WIEGAND_FRAME_GAP_US = 12000;
static constexpr uint32_t WIEGAND_STALE_GAP_US = 35000;
static constexpr uint32_t WIEGAND_MIN_PULSE_INTERVAL_US = 120;
static constexpr uint32_t WIFI_RECONNECT_MS = 10000;
static constexpr uint32_t HTTP_CONNECT_TIMEOUT_MS = 1500;
static constexpr uint32_t HTTP_READ_TIMEOUT_MS = 2000;
static constexpr uint32_t POST_RETRY_DELAY_MS = 2500;
static constexpr uint8_t MAX_POST_RETRIES = 4;

// For 26-bit cards: user_id = low 16 bits
static constexpr bool USE_26BIT_CARD_NUMBER_AS_USER_ID = true;

static constexpr uint8_t EVENT_QUEUE_LENGTH = 20;

struct AccessEvent {
  uint32_t userId;
  uint32_t payload;
  uint8_t bits;
  uint32_t receivedAtMs;
};

struct Stats {
  uint32_t decodedAccepted;
  uint32_t queuedEvents;
  uint32_t postedOk;
  uint32_t postFailed;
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
Preferences g_prefs;

volatile uint64_t g_wiegandFrame = 0;
volatile uint8_t g_wiegandBitCount = 0;
volatile uint32_t g_lastPulseUs = 0;
portMUX_TYPE g_wiegandMux = portMUX_INITIALIZER_UNLOCKED;

Stats g_stats = {};
portMUX_TYPE g_statsMux = portMUX_INITIALIZER_UNLOCKED;

unsigned long g_lastWifiAttemptMs = 0;
uint32_t g_lastAcceptedUserId = 0;
unsigned long g_lastAcceptedMs = 0;
unsigned long g_lastUnsupportedLogMs = 0;
uint32_t g_unsupportedLogCounter = 0;
String g_wifiSsid = DEFAULT_WIFI_SSID;
String g_wifiPassword = DEFAULT_WIFI_PASSWORD;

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

static void saveRuntimeConfig() {
  g_prefs.begin("bridge", false);
  g_prefs.putString("wifi_ssid", g_wifiSsid);
  g_prefs.putString("wifi_pass", g_wifiPassword);
  g_prefs.end();
}

static void loadRuntimeConfig() {
  g_prefs.begin("bridge", true);
  const String ssid = g_prefs.getString("wifi_ssid", DEFAULT_WIFI_SSID);
  const String pass = g_prefs.getString("wifi_pass", DEFAULT_WIFI_PASSWORD);
  g_prefs.end();

  g_wifiSsid = ssid;
  g_wifiSsid.trim();
  g_wifiPassword = pass;

  if (g_wifiSsid.isEmpty()) {
    g_wifiSsid = DEFAULT_WIFI_SSID;
  }

  Serial.printf("Configured WiFi SSID: %s\n", g_wifiSsid.c_str());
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

bool postEventToErp(const AccessEvent& event, int32_t& statusCodeOut) {
  statusCodeOut = -1;

  if (WiFi.status() != WL_CONNECTED) {
    return false;
  }

  WiFiClient client;
  HTTPClient http;

  http.setConnectTimeout(HTTP_CONNECT_TIMEOUT_MS);
  http.setTimeout(HTTP_READ_TIMEOUT_MS);

  if (!http.begin(client, ERP_API_URL)) {
    statusCodeOut = -2;
    Serial.println("HTTP begin failed");
    return false;
  }

  http.addHeader("Content-Type", "application/json");
  if (strlen(ERP_API_KEY) > 0) {
    http.addHeader("X-API-Key", ERP_API_KEY);
  }

  String body;
  body.reserve(220);
  body += "{\"user_id\":";
  body += String(event.userId);
  body += ",\"wiegand_bits\":";
  body += String(event.bits);
  body += ",\"wiegand_payload\":";
  body += String(event.payload);
  body += ",\"received_at_ms\":";
  body += String(event.receivedAtMs);

  if (event.bits == 26) {
    const uint16_t facilityCode = (event.payload >> 16) & 0xFF;
    const uint16_t cardNumber = event.payload & 0xFFFF;
    body += ",\"facility_code\":";
    body += String(facilityCode);
    body += ",\"card_number\":";
    body += String(cardNumber);
  }

  body += "}";

  statusCodeOut = http.POST(body);
  const bool ok = (statusCodeOut >= 200 && statusCodeOut < 300);

  if (ok) {
    Serial.printf("POST success: user_id=%lu status=%ld\n", static_cast<unsigned long>(event.userId), static_cast<long>(statusCodeOut));
  } else {
    String errText = (statusCodeOut < 0) ? HTTPClient::errorToString(statusCodeOut) : String("HTTP_") + String(statusCodeOut);
    Serial.printf("POST failed: user_id=%lu status=%ld err=%s\n",
                  static_cast<unsigned long>(event.userId),
                  static_cast<long>(statusCodeOut),
                  errText.c_str());
  }

  http.end();
  return ok;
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

    for (uint8_t attempt = 1; attempt <= MAX_POST_RETRIES; ++attempt) {
      if (postEventToErp(event, statusCode)) {
        delivered = true;
        break;
      }
      vTaskDelay(pdMS_TO_TICKS(POST_RETRY_DELAY_MS));
    }

    setPostResult(delivered, statusCode);

    if (!delivered) {
      Serial.printf("Dropped event user_id=%lu after retries\n", static_cast<unsigned long>(event.userId));
    }
  }
}

void IRAM_ATTR wiegandD0ISR() {
  const uint32_t nowUs = micros();
  portENTER_CRITICAL_ISR(&g_wiegandMux);
  const uint32_t deltaUs = (g_lastPulseUs == 0) ? 0 : (nowUs - g_lastPulseUs);

  if (g_lastPulseUs != 0 && deltaUs < WIEGAND_MIN_PULSE_INTERVAL_US) {
    portEXIT_CRITICAL_ISR(&g_wiegandMux);
    return;
  }

  if (g_lastPulseUs != 0 && deltaUs > WIEGAND_STALE_GAP_US) {
    g_wiegandFrame = 0;
    g_wiegandBitCount = 0;
  }

  if (g_wiegandBitCount < 64) {
    g_wiegandFrame <<= 1;
    g_wiegandBitCount++;
  } else {
    g_wiegandFrame = 0;
    g_wiegandBitCount = 0;
  }
  g_lastPulseUs = nowUs;
  portEXIT_CRITICAL_ISR(&g_wiegandMux);
}

void IRAM_ATTR wiegandD1ISR() {
  const uint32_t nowUs = micros();
  portENTER_CRITICAL_ISR(&g_wiegandMux);
  const uint32_t deltaUs = (g_lastPulseUs == 0) ? 0 : (nowUs - g_lastPulseUs);

  if (g_lastPulseUs != 0 && deltaUs < WIEGAND_MIN_PULSE_INTERVAL_US) {
    portEXIT_CRITICAL_ISR(&g_wiegandMux);
    return;
  }

  if (g_lastPulseUs != 0 && deltaUs > WIEGAND_STALE_GAP_US) {
    g_wiegandFrame = 0;
    g_wiegandBitCount = 0;
  }

  if (g_wiegandBitCount < 64) {
    g_wiegandFrame = (g_wiegandFrame << 1) | 0x1;
    g_wiegandBitCount++;
  } else {
    g_wiegandFrame = 0;
    g_wiegandBitCount = 0;
  }
  g_lastPulseUs = nowUs;
  portEXIT_CRITICAL_ISR(&g_wiegandMux);
}

bool popCompletedFrame(uint64_t& frame, uint8_t& bits) {
  uint32_t lastPulse;
  uint8_t currentCount;

  portENTER_CRITICAL(&g_wiegandMux);
  lastPulse = g_lastPulseUs;
  currentCount = g_wiegandBitCount;
  portEXIT_CRITICAL(&g_wiegandMux);

  if (currentCount == 0) return false;

  if (static_cast<uint32_t>(micros() - lastPulse) < WIEGAND_FRAME_GAP_US) {
    return false;
  }

  portENTER_CRITICAL(&g_wiegandMux);
  frame = g_wiegandFrame;
  bits = g_wiegandBitCount;
  g_wiegandFrame = 0;
  g_wiegandBitCount = 0;
  g_lastPulseUs = 0;
  portEXIT_CRITICAL(&g_wiegandMux);

  return (bits > 0);
}

void queueEvent(const AccessEvent& event) {
  if (xQueueSend(g_eventQueue, &event, 0) != pdTRUE) {
    bumpCounter(&Stats::queueDropped);
    Serial.printf("Event queue full, dropping user_id=%lu\n", static_cast<unsigned long>(event.userId));
    return;
  }

  bumpCounter(&Stats::queuedEvents);
  setLastEvent(event);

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

void queueDecodedFrame(uint64_t frame, uint8_t bits) {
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
  html.reserve(7600);
  html += "<!doctype html><html><head><meta charset='utf-8'>";
  html += "<meta name='viewport' content='width=device-width,initial-scale=1'>";
  html += "<title>ESP32 Wiegand Dashboard</title>";
  html += "<style>";
  html += "body{font-family:Arial,sans-serif;background:#f1f5f9;margin:0;padding:16px;color:#0f172a}";
  html += ".wrap{max-width:980px;margin:0 auto}";
  html += ".grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(240px,1fr));gap:12px}";
  html += ".card{background:#fff;border-radius:12px;padding:12px;box-shadow:0 2px 8px rgba(0,0,0,.08)}";
  html += "h1{margin:0 0 12px;font-size:1.35rem}.k{font-size:.84rem;color:#475569}.v{font-size:1.1rem;font-weight:700}";
  html += "input{width:100%;padding:9px;border:1px solid #cbd5e1;border-radius:8px;font-size:.95rem}";
  html += "button{border:0;background:#0ea5e9;color:#fff;padding:10px 14px;border-radius:8px;cursor:pointer;font-weight:700}";
  html += "button:disabled{background:#94a3b8;cursor:not-allowed}";
  html += ".row{display:grid;grid-template-columns:1fr 1fr auto;gap:8px}";
  html += ".ok{color:#16a34a}.bad{color:#dc2626}.mono{font-family:monospace;word-break:break-all}";
  html += "small{color:#64748b}";
  html += "@media(max-width:780px){.row{grid-template-columns:1fr}}";
  html += "</style></head><body><div class='wrap'>";
  html += "<h1>ESP32 Wiegand Dashboard</h1>";
  html += "<div class='card'><button id='btnTest'>Send Test Event</button> <small id='msg'></small></div>";
  html += "<div class='card' style='margin-top:12px'><div class='k'>WiFi Settings (Dashboard)</div>";
  html += "<div class='row' style='margin-top:8px'>";
  html += "<input id='ssid' placeholder='SSID'>";
  html += "<input id='pass' type='password' placeholder='Password (leave empty to keep old)'>";
  html += "<button id='btnSaveWifi'>Save WiFi</button>";
  html += "</div><small>After save, device reconnects automatically.</small></div>";
  html += "<div class='grid'>";
  html += "<div class='card'><div class='k'>WiFi Status</div><div id='wifi' class='v'>-</div><div id='ip' class='k mono'>-</div></div>";
  html += "<div class='card'><div class='k'>Queue</div><div id='queue' class='v'>-</div><div id='rssi' class='k'>RSSI: -</div></div>";
  html += "<div class='card'><div class='k'>Last POST</div><div id='post' class='v'>-</div><div id='postCode' class='k'>HTTP: -</div></div>";
  html += "</div>";
  html += "<div class='grid' style='margin-top:12px'>";
  html += "<div class='card'><div class='k'>Decoded</div><div id='decoded' class='v'>0</div></div>";
  html += "<div class='card'><div class='k'>Queued</div><div id='queued' class='v'>0</div></div>";
  html += "<div class='card'><div class='k'>POST OK</div><div id='ok' class='v'>0</div></div>";
  html += "<div class='card'><div class='k'>POST Failed</div><div id='fail' class='v'>0</div></div>";
  html += "<div class='card'><div class='k'>Parity Failed</div><div id='parity' class='v'>0</div></div>";
  html += "<div class='card'><div class='k'>Unsupported</div><div id='unsupported' class='v'>0</div></div>";
  html += "</div>";
  html += "<div class='card' style='margin-top:12px'><div class='k'>Last Event</div><div id='lastEvent' class='mono'>-</div></div>";
  html += "</div><script>";
  html += "const $=id=>document.getElementById(id);";
  html += "async function loadConfig(){try{const r=await fetch('/api/config');const c=await r.json();$('ssid').value=c.ssid||'';}catch(e){$('msg').textContent='Config read failed';}}";
  html += "async function refresh(){try{const r=await fetch('/api/status');const d=await r.json();";
  html += "$('wifi').textContent=d.wifi_connected?'Connected':'Disconnected';";
  html += "$('wifi').className='v '+(d.wifi_connected?'ok':'bad');";
  html += "$('ip').textContent='STA '+d.wifi_ip+' | AP '+d.ap_ip+' | Connected '+d.wifi_ssid+' | Target '+d.configured_ssid;";
  html += "$('queue').textContent=d.queue_waiting+' / '+d.queue_capacity;";
  html += "$('rssi').textContent='RSSI: '+d.wifi_rssi;";
  html += "$('post').textContent=d.last_post_ok?'Success':'Fail';";
  html += "$('post').className='v '+(d.last_post_ok?'ok':'bad');";
  html += "$('postCode').textContent='HTTP: '+d.last_http_status+' | at ms '+d.last_post_ms;";
  html += "$('decoded').textContent=d.decoded_accepted;$('queued').textContent=d.queued_events;";
  html += "$('ok').textContent=d.posted_ok;$('fail').textContent=d.post_failed;";
  html += "$('parity').textContent=d.parity_failed;$('unsupported').textContent=d.unsupported_frames;";
  html += "$('lastEvent').textContent=d.last_event?JSON.stringify(d.last_event):'-';";
  html += "}catch(e){$('msg').textContent='Status read failed';}}";
  html += "$('btnTest').addEventListener('click',async()=>{try{$('btnTest').disabled=true;const r=await fetch('/api/test',{method:'POST'});const d=await r.json();$('msg').textContent=d.message+' user_id='+d.user_id;await refresh();}catch(e){$('msg').textContent='Test request failed';}finally{$('btnTest').disabled=false;}});";
  html += "$('btnSaveWifi').addEventListener('click',async()=>{";
  html += "try{$('btnSaveWifi').disabled=true;";
  html += "const body={ssid:$('ssid').value.trim(),password:$('pass').value};";
  html += "const r=await fetch('/api/config',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)});";
  html += "const d=await r.json();$('msg').textContent=d.message||'Saved';$('pass').value='';";
  html += "await loadConfig();await refresh();";
  html += "}catch(e){$('msg').textContent='Save WiFi failed';}";
  html += "finally{$('btnSaveWifi').disabled=false;}});";
  html += "setInterval(refresh,1500);loadConfig();refresh();";
  html += "</script></body></html>";
  return html;
}

void handleDashboard() {
  g_server.send(200, "text/html", buildDashboardHtml());
}

void handleApiStatus() {
  const Stats stats = snapshotStats();

  String json;
  json.reserve(720);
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
  json += "\",\"wifi_rssi\":";
  json += String(WiFi.RSSI());
  json += ",\"queue_waiting\":";
  json += String(uxQueueMessagesWaiting(g_eventQueue));
  json += ",\"queue_capacity\":";
  json += String(EVENT_QUEUE_LENGTH);

  json += ",\"decoded_accepted\":";
  json += String(stats.decodedAccepted);
  json += ",\"queued_events\":";
  json += String(stats.queuedEvents);
  json += ",\"posted_ok\":";
  json += String(stats.postedOk);
  json += ",\"post_failed\":";
  json += String(stats.postFailed);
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
    g_server.send(200, "application/json", json);
    return;
  }

  g_server.send(405, "application/json", "{\"ok\":false,\"message\":\"Method not allowed\"}");
}

void handleApiTest() {
  AccessEvent event;
  event.userId = 900000 + (millis() % 100000);
  event.payload = event.userId;
  event.bits = 34;
  event.receivedAtMs = millis();

  if (xQueueSend(g_eventQueue, &event, 0) == pdTRUE) {
    bumpCounter(&Stats::queuedEvents);
    setLastEvent(event);

    String json = "{\"ok\":true,\"message\":\"Test event queued\",\"user_id\":" + String(event.userId) + "}";
    g_server.send(200, "application/json", json);
  } else {
    bumpCounter(&Stats::queueDropped);
    g_server.send(503, "application/json", "{\"ok\":false,\"message\":\"Queue full\"}");
  }
}

void setupWebServer() {
  g_server.on("/", HTTP_GET, handleDashboard);
  g_server.on("/api/status", HTTP_GET, handleApiStatus);
  g_server.on("/api/config", HTTP_GET, handleApiConfig);
  g_server.on("/api/config", HTTP_POST, handleApiConfig);
  g_server.on("/api/test", HTTP_POST, handleApiTest);

  g_server.onNotFound([]() {
    g_server.send(404, "application/json", "{\"error\":\"not_found\"}");
  });

  g_server.begin();
  Serial.println("Dashboard ready:");
  Serial.printf("- AP:  http://%s\n", WiFi.softAPIP().toString().c_str());
  Serial.printf("- STA: http://%s\n", WiFi.localIP().toString().c_str());
}

void onWiFiEvent(WiFiEvent_t event, WiFiEventInfo_t /*info*/) {
  if (event == ARDUINO_EVENT_WIFI_STA_GOT_IP) {
    Serial.printf("WiFi connected. IP=%s\n", WiFi.localIP().toString().c_str());
  } else if (event == ARDUINO_EVENT_WIFI_STA_DISCONNECTED) {
    Serial.println("WiFi disconnected");
  }
}

void setup() {
  Serial.begin(115200);
  delay(300);

  Serial.println("ESP32 Wiegand -> ERP bridge starting");

  pinMode(WIEGAND_D0_PIN, INPUT_PULLUP);
  pinMode(WIEGAND_D1_PIN, INPUT_PULLUP);
  attachInterrupt(digitalPinToInterrupt(WIEGAND_D0_PIN), wiegandD0ISR, FALLING);
  attachInterrupt(digitalPinToInterrupt(WIEGAND_D1_PIN), wiegandD1ISR, FALLING);

  g_eventQueue = xQueueCreate(EVENT_QUEUE_LENGTH, sizeof(AccessEvent));
  if (g_eventQueue == nullptr) {
    Serial.println("Failed to create event queue");
    while (true) {
      delay(1000);
    }
  }

  loadRuntimeConfig();

  WiFi.mode(WIFI_AP_STA);
  WiFi.setSleep(false);
  WiFi.onEvent(onWiFiEvent);

  if (WiFi.softAP(TEST_AP_SSID, TEST_AP_PASSWORD)) {
    Serial.printf("AP started. SSID=%s IP=%s\n", TEST_AP_SSID, WiFi.softAPIP().toString().c_str());
  } else {
    Serial.println("Failed to start AP");
  }

  if (USE_STATIC_IP) {
    if (!WiFi.config(STATIC_IP, GATEWAY_IP, SUBNET_MASK, DNS1_IP, DNS2_IP)) {
      Serial.println("Static IP configuration failed; continuing with DHCP");
    }
  }

  g_lastWifiAttemptMs = millis() - WIFI_RECONNECT_MS;
  connectWifiIfNeeded();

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

  uint64_t frame = 0;
  uint8_t bits = 0;
  if (popCompletedFrame(frame, bits)) {
    queueDecodedFrame(frame, bits);
  }

  g_server.handleClient();

  delay(1);
}
