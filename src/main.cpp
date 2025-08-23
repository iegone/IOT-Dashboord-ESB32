#include <Arduino.h>
#include <WiFi.h>
#include <WebServer.h>
#include <ESPmDNS.h>
#include <Preferences.h>
#include <ArduinoOTA.h>
#include <PubSubClient.h>   
#include <WiFiClientSecure.h>
#include <time.h>          
#include "hivemq_ca.h"

#define OUT1 2
#define OUT2 5
#define IN_BTN 27
#define MAX_NETWORKS 10

WebServer server(80);
Preferences prefs;

bool stateOut1 = false;
bool stateOut2 = false;

// Enhanced WiFi management
struct WiFiNetwork {
  String ssid;
  String password;
  int rssi;
  bool saved;
};

WiFiNetwork savedNetworks[MAX_NETWORKS];
int savedNetworkCount = 0;
String currentSSID = "";

// Device settings
String deviceName = "ESP32-Scooter";
bool arabicUI = false;

// ---------- MQTT config ----------
String   mqtt_host   = "";
uint16_t mqtt_port   = 8883;   
String   mqtt_user   = "";
String   mqtt_pass   = "";
String   mqtt_base   = "scooter";
bool     mqtt_enable = false;
bool     mqtt_clean  = true;
bool     mqtt_lwt    = true;

WiFiClientSecure wifiClient;    
PubSubClient mqtt(wifiClient);

String chipIdStr;

// MQTT Connection variables
unsigned long lastMqttAttempt = 0;
uint8_t mqttBackoff = 1;

// ---------- Utils ----------
String getChipId() {
  uint64_t mac = ESP.getEfuseMac();
  char buf[17];
  snprintf(buf, sizeof(buf), "%04X%08X", (uint16_t)(mac>>32), (uint32_t)mac);
  return String(buf);
}

// ---------- Outputs ----------
void applyOutputs(){
  digitalWrite(OUT1, stateOut1 ? HIGH : LOW);
  digitalWrite(OUT2, stateOut2 ? HIGH : LOW);
}

// ---------- MQTT topics ----------
String topicLWT()   { return mqtt_base + "/" + chipIdStr + "/lwt"; }
String topicState() { return mqtt_base + "/" + chipIdStr + "/state"; }
String topicCmd()   { return mqtt_base + "/" + chipIdStr + "/cmd"; }

// ---------- MQTT publish state ----------
void publishState(const char* reason="update"){
  if (!mqtt.connected()) return;
  String payload = "{";
  payload += "\"out1\":"; payload += (stateOut1?"1":"0"); payload += ",";
  payload += "\"out2\":"; payload += (stateOut2?"1":"0"); payload += ",";
  payload += "\"ip\":\""; payload += WiFi.localIP().toString(); payload += "\",";
  payload += "\"ssid\":\""; payload += currentSSID; payload += "\",";
  payload += "\"uptime\":"; payload += millis()/1000; payload += ",";
  payload += "\"heap\":"; payload += ESP.getFreeHeap(); payload += ",";
  payload += "\"reason\":\""; payload += reason; payload += "\"";
  payload += "}";
  
  bool published = mqtt.publish(topicState().c_str(), payload.c_str(), true);
  if (published) {
    Serial.printf("📤 State: %s\n", reason);
  }
}

// ---------- MQTT handlers ----------
void handleCmdJSON(const String& json){
  // Parse simple JSON commands
  bool changed = false;
  
  if (json.indexOf("\"out1\":1") >= 0 || json.indexOf("\"out1\": 1") >= 0) {
    stateOut1 = true; changed = true;
  } else if (json.indexOf("\"out1\":0") >= 0 || json.indexOf("\"out1\": 0") >= 0) {
    stateOut1 = false; changed = true;
  }
  
  if (json.indexOf("\"out2\":1") >= 0 || json.indexOf("\"out2\": 1") >= 0) {
    stateOut2 = true; changed = true;
  } else if (json.indexOf("\"out2\":0") >= 0 || json.indexOf("\"out2\": 0") >= 0) {
    stateOut2 = false; changed = true;
  }
  
  if (changed) {
    applyOutputs();
    publishState("mqtt");
    Serial.println("🔄 MQTT command executed");
  }
}

void mqttCallback(char* topic, byte* payload, unsigned int len){
  String msg;
  for (unsigned int i = 0; i < len; i++) {
    msg += (char)payload[i];
  }
  msg.trim();
  
  Serial.printf("📥 MQTT: %s\n", msg.c_str());
  
  if (msg.startsWith("{")) {
    handleCmdJSON(msg);
  } else {
    // Simple key=value commands
    if (msg == "out1=1" || msg == "out1=on") { stateOut1 = true; applyOutputs(); publishState("cmd"); }
    else if (msg == "out1=0" || msg == "out1=off") { stateOut1 = false; applyOutputs(); publishState("cmd"); }
    else if (msg == "out2=1" || msg == "out2=on") { stateOut2 = true; applyOutputs(); publishState("cmd"); }
    else if (msg == "out2=0" || msg == "out2=off") { stateOut2 = false; applyOutputs(); publishState("cmd"); }
    else if (msg == "status") { publishState("request"); }
  }
}

// ---------- MQTT save/load ----------
void loadMQTT(){
  prefs.begin("mqtt", true);
  mqtt_host   = prefs.getString("host", "");
  mqtt_port   = prefs.getUShort("port", 8883);
  mqtt_user   = prefs.getString("user", "");
  mqtt_pass   = prefs.getString("pass", "");
  mqtt_base   = prefs.getString("base", "scooter");
  mqtt_enable = prefs.getBool("enable", false);
  mqtt_clean  = prefs.getBool("clean", true);
  mqtt_lwt    = prefs.getBool("lwt", true);
  prefs.end();
}

void saveMQTT(){
  prefs.begin("mqtt", false);
  prefs.putString("host", mqtt_host);
  prefs.putUShort("port", mqtt_port);
  prefs.putString("user", mqtt_user);
  prefs.putString("pass", mqtt_pass);
  prefs.putString("base", mqtt_base);
  prefs.putBool("enable", mqtt_enable);
  prefs.putBool("clean", mqtt_clean);
  prefs.putBool("lwt", mqtt_lwt);
  prefs.end();
}

// ---------- MQTT Connection ----------
void connectMQTT() {
  if (!mqtt_enable || mqtt_host.length() == 0) return;
  if (WiFi.status() != WL_CONNECTED) return;
  if (mqtt.connected()) return;
  
  unsigned long now = millis();
  if (now - lastMqttAttempt < (mqttBackoff * 1000)) return;
  lastMqttAttempt = now;
  
  mqtt.setServer(mqtt_host.c_str(), mqtt_port);
  mqtt.setCallback(mqttCallback);
  mqtt.setKeepAlive(60);
  mqtt.setSocketTimeout(15);
  mqtt.setBufferSize(512);
  
  String clientId = deviceName + "-" + chipIdStr + "-" + String(random(1000, 9999));
  
  bool connected = false;
  if (mqtt_user.length() > 0) {
    connected = mqtt.connect(clientId.c_str(), mqtt_user.c_str(), mqtt_pass.c_str());
  } else {
    connected = mqtt.connect(clientId.c_str());
  }
  
  if (connected) {
    Serial.println("✅ MQTT connected");
    mqtt.subscribe(topicCmd().c_str());
    publishState("connected");
    mqttBackoff = 1;
  } else {
    Serial.printf("❌ MQTT failed: %d\n", mqtt.state());
    mqttBackoff = min(mqttBackoff * 2, 30);
  }
}

// ---------- Enhanced WiFi Management ----------
void saveNetworks() {
  prefs.begin("networks", false);
  prefs.putInt("count", savedNetworkCount);
  
  for (int i = 0; i < savedNetworkCount; i++) {
    String ssidKey = "ssid_" + String(i);
    String passKey = "pass_" + String(i);
    prefs.putString(ssidKey.c_str(), savedNetworks[i].ssid);
    prefs.putString(passKey.c_str(), savedNetworks[i].password);
  }
  prefs.end();
  Serial.printf("💾 Saved %d networks\n", savedNetworkCount);
}

void loadNetworks() {
  prefs.begin("networks", true);
  savedNetworkCount = prefs.getInt("count", 0);
  
  for (int i = 0; i < savedNetworkCount && i < MAX_NETWORKS; i++) {
    String ssidKey = "ssid_" + String(i);
    String passKey = "pass_" + String(i);
    savedNetworks[i].ssid = prefs.getString(ssidKey.c_str(), "");
    savedNetworks[i].password = prefs.getString(passKey.c_str(), "");
    savedNetworks[i].saved = true;
  }
  prefs.end();
  Serial.printf("📱 Loaded %d saved networks\n", savedNetworkCount);
}

bool addNetwork(const String& ssid, const String& password) {
  // Check if network already exists
  for (int i = 0; i < savedNetworkCount; i++) {
    if (savedNetworks[i].ssid == ssid) {
      savedNetworks[i].password = password; // Update password
      saveNetworks();
      return true;
    }
  }
  
  // Add new network if space available
  if (savedNetworkCount < MAX_NETWORKS) {
    savedNetworks[savedNetworkCount].ssid = ssid;
    savedNetworks[savedNetworkCount].password = password;
    savedNetworks[savedNetworkCount].saved = true;
    savedNetworkCount++;
    saveNetworks();
    return true;
  }
  return false;
}

bool removeNetwork(const String& ssid) {
  for (int i = 0; i < savedNetworkCount; i++) {
    if (savedNetworks[i].ssid == ssid) {
      // Shift remaining networks
      for (int j = i; j < savedNetworkCount - 1; j++) {
        savedNetworks[j] = savedNetworks[j + 1];
      }
      savedNetworkCount--;
      saveNetworks();
      return true;
    }
  }
  return false;
}

void scanAndMergeNetworks() {
  WiFi.scanDelete();
  int n = WiFi.scanNetworks();
  
  // Reset scan results
  for (int i = 0; i < MAX_NETWORKS; i++) {
    if (!savedNetworks[i].saved) {
      savedNetworks[i].ssid = "";
      savedNetworks[i].rssi = 0;
    }
  }
  
  // Add scanned networks
  for (int i = 0; i < n && i < MAX_NETWORKS; i++) {
    String ssid = WiFi.SSID(i);
    int rssi = WiFi.RSSI(i);
    
    // Check if already in saved list
    bool found = false;
    for (int j = 0; j < savedNetworkCount; j++) {
      if (savedNetworks[j].ssid == ssid) {
        savedNetworks[j].rssi = rssi;
        found = true;
        break;
      }
    }
    
    // Add to available networks if not saved
    if (!found) {
      // Find empty slot
      for (int j = savedNetworkCount; j < MAX_NETWORKS; j++) {
        if (savedNetworks[j].ssid == "") {
          savedNetworks[j].ssid = ssid;
          savedNetworks[j].rssi = rssi;
          savedNetworks[j].saved = false;
          break;
        }
      }
    }
  }
}

void setupTimeAndTLS() {
  if (WiFi.status() != WL_CONNECTED) return;
  
  Serial.println("🕒 Syncing time for TLS...");
  configTzTime("UTC0", "pool.ntp.org", "time.nist.gov", "time.cloudflare.com");
  
  time_t now = 0;
  int attempts = 0;
  while (now < 1700000000 && attempts < 40) { 
    delay(1000); 
    time(&now); 
    if (attempts % 10 == 0) Serial.print(".");
    attempts++;
  }
  Serial.println();
  
  if (now > 1700000000) {
    Serial.println("✅ Time synced successfully");
    wifiClient.setInsecure(); // Using insecure mode for stability
    wifiClient.setHandshakeTimeout(30);
    wifiClient.setTimeout(30000);
  } else {
    Serial.println("⚠️ Time sync failed");
  }
}

bool connectToNetwork(const String& ssid, const String& password = "") {
  String usePassword = password;
  
  // Find password if not provided
  if (usePassword == "") {
    for (int i = 0; i < savedNetworkCount; i++) {
      if (savedNetworks[i].ssid == ssid) {
        usePassword = savedNetworks[i].password;
        break;
      }
    }
  }
  
  Serial.printf("🔄 Connecting to '%s'...\n", ssid.c_str());
  WiFi.begin(ssid.c_str(), usePassword.c_str());
  
  unsigned long startTime = millis();
  while (WiFi.status() != WL_CONNECTED && millis() - startTime < 15000) {
    delay(500);
    Serial.print(".");
  }
  Serial.println();
  
  if (WiFi.status() == WL_CONNECTED) {
    currentSSID = ssid;
    Serial.printf("✅ Connected to '%s' - IP: %s\n", ssid.c_str(), WiFi.localIP().toString().c_str());
    setupTimeAndTLS();
    return true;
  } else {
    Serial.printf("❌ Failed to connect to '%s'\n", ssid.c_str());
    return false;
  }
}

void autoConnectToSavedNetworks() {
  if (WiFi.status() == WL_CONNECTED) return;
  
  Serial.println("🔍 Auto-connecting to saved networks...");
  scanAndMergeNetworks();
  
  // Try to connect to saved networks in order of signal strength
  for (int attempt = 0; attempt < 3; attempt++) {
    int bestRSSI = -100;
    int bestIndex = -1;
    
    for (int i = 0; i < savedNetworkCount; i++) {
      if (savedNetworks[i].rssi > bestRSSI) {
        bestRSSI = savedNetworks[i].rssi;
        bestIndex = i;
      }
    }
    
    if (bestIndex >= 0) {
      if (connectToNetwork(savedNetworks[bestIndex].ssid)) {
        return; // Successfully connected
      }
      savedNetworks[bestIndex].rssi = -200; // Mark as tried
    } else {
      break; // No more networks to try
    }
  }
  
  Serial.println("⚠️ Could not auto-connect to any saved network");
}

// ---------- Device Settings ----------
void loadDeviceSettings() {
  prefs.begin("device", true);
  deviceName = prefs.getString("name", "ESP32-Scooter");
  arabicUI = prefs.getBool("arabic", false);
  prefs.end();
}

void saveDeviceSettings() {
  prefs.begin("device", false);
  prefs.putString("name", deviceName);
  prefs.putBool("arabic", arabicUI);
  prefs.end();
}

// ---------- Enhanced Web Interface ----------
String getLanguageStrings(const String& key) {
  if (!arabicUI) {
    // English strings
    if (key == "title") return "ESP32 Smart Controller";
    if (key == "dashboard") return "Dashboard";
    if (key == "networks") return "WiFi Networks"; 
    if (key == "settings") return "Settings";
    if (key == "outputs") return "Control Outputs";
    if (key == "connected") return "Connected";
    if (key == "disconnected") return "Disconnected";
    if (key == "connect") return "Connect";
    if (key == "forget") return "Forget";
    if (key == "scan") return "Scan Networks";
    if (key == "device_name") return "Device Name";
    if (key == "language") return "Language";
    if (key == "english") return "English";
    if (key == "arabic") return "العربية";
    if (key == "save") return "Save";
    if (key == "mqtt_config") return "MQTT Configuration";
    if (key == "system_info") return "System Information";
    return key;
  } else {
    // Arabic strings
    if (key == "title") return "متحكم ESP32 الذكي";
    if (key == "dashboard") return "لوحة التحكم";
    if (key == "networks") return "شبكات الواي فاي";
    if (key == "settings") return "الإعدادات";
    if (key == "outputs") return "التحكم في المخارج";
    if (key == "connected") return "متصل";
    if (key == "disconnected") return "غير متصل";
    if (key == "connect") return "اتصال";
    if (key == "forget") return "نسيان";
    if (key == "scan") return "بحث عن الشبكات";
    if (key == "device_name") return "اسم الجهاز";
    if (key == "language") return "اللغة";
    if (key == "english") return "English";
    if (key == "arabic") return "العربية";
    if (key == "save") return "حفظ";
    if (key == "mqtt_config") return "إعدادات MQTT";
    if (key == "system_info") return "معلومات النظام";
    return key;
  }
}

String getEnhancedCSS() {
  return F(R"CSS(
:root{
  --bg:#0a0e1a;--surface:#111827;--surface-2:#1f2937;--primary:#3b82f6;
  --primary-dark:#2563eb;--success:#10b981;--warning:#f59e0b;--error:#ef4444;
  --text:#f9fafb;--text-muted:#9ca3af;--border:#374151;--shadow:rgba(0,0,0,0.25)
}
*{box-sizing:border-box;margin:0;padding:0}
body{
  font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,sans-serif;
  background:linear-gradient(135deg,var(--bg) 0%,#1e293b 100%);
  color:var(--text);min-height:100vh
}
.container{max-width:1200px;margin:0 auto;padding:1rem}
.header{
  background:rgba(17,24,39,0.8);backdrop-filter:blur(10px);
  border-bottom:1px solid var(--border);padding:1rem 0;margin-bottom:2rem;
  position:sticky;top:0;z-index:100
}
.nav{display:flex;align-items:center;justify-content:space-between;flex-wrap:wrap}
.logo{display:flex;align-items:center;gap:0.5rem;font-size:1.25rem;font-weight:bold}
.nav-links{display:flex;gap:1rem}
.nav-link{
  color:var(--text-muted);text-decoration:none;padding:0.5rem 1rem;
  border-radius:0.5rem;transition:all 0.2s;font-weight:500
}
.nav-link:hover,.nav-link.active{color:var(--primary);background:rgba(59,130,246,0.1)}
.card{
  background:var(--surface);border:1px solid var(--border);border-radius:1rem;
  padding:1.5rem;margin-bottom:1.5rem;box-shadow:0 4px 6px var(--shadow)
}
.card-header{display:flex;align-items:center;justify-content:space-between;margin-bottom:1rem}
.card-title{font-size:1.1rem;font-weight:600;display:flex;align-items:center;gap:0.5rem}
.grid{display:grid;gap:1.5rem}
.grid-2{grid-template-columns:repeat(auto-fit,minmax(300px,1fr))}
.grid-3{grid-template-columns:repeat(auto-fit,minmax(250px,1fr))}
.form-group{margin-bottom:1rem}
.form-group label{display:block;margin-bottom:0.5rem;font-weight:500;color:var(--text)}
.form-control{
  width:100%;padding:0.75rem;background:var(--surface-2);border:1px solid var(--border);
  border-radius:0.5rem;color:var(--text);font-size:1rem;transition:border-color 0.2s
}
.form-control:focus{outline:none;border-color:var(--primary);box-shadow:0 0 0 3px rgba(59,130,246,0.1)}
.btn{
  padding:0.75rem 1.5rem;border:none;border-radius:0.5rem;font-weight:500;
  cursor:pointer;transition:all 0.2s;display:inline-flex;align-items:center;gap:0.5rem;
  text-decoration:none;font-size:0.9rem
}
.btn-primary{background:var(--primary);color:white}
.btn-primary:hover{background:var(--primary-dark);transform:translateY(-1px)}
.btn-success{background:var(--success);color:white}
.btn-warning{background:var(--warning);color:white}
.btn-danger{background:var(--error);color:white}
.btn-secondary{background:var(--surface-2);color:var(--text);border:1px solid var(--border)}
.btn-sm{padding:0.5rem 1rem;font-size:0.8rem}
.badge{
  padding:0.25rem 0.75rem;border-radius:999px;font-size:0.75rem;font-weight:600;
  display:inline-flex;align-items:center;gap:0.25rem
}
.badge-success{background:rgba(16,185,129,0.2);color:var(--success);border:1px solid rgba(16,185,129,0.3)}
.badge-warning{background:rgba(245,158,11,0.2);color:var(--warning);border:1px solid rgba(245,158,11,0.3)}
.badge-error{background:rgba(239,68,68,0.2);color:var(--error);border:1px solid rgba(239,68,68,0.3)}
.toggle{
  position:relative;width:3.5rem;height:1.75rem;background:var(--surface-2);
  border:2px solid var(--border);border-radius:999px;cursor:pointer;transition:all 0.3s
}
.toggle.on{background:var(--primary);border-color:var(--primary)}
.toggle-knob{
  position:absolute;top:0.125rem;left:0.125rem;width:1.25rem;height:1.25rem;
  background:white;border-radius:999px;transition:transform 0.3s;
  box-shadow:0 2px 4px rgba(0,0,0,0.2)
}
.toggle.on .toggle-knob{transform:translateX(1.75rem)}
.network-item{
  display:flex;align-items:center;justify-content:space-between;
  padding:1rem;background:var(--surface-2);border-radius:0.5rem;margin-bottom:0.5rem
}
.network-info{flex:1}
.network-name{font-weight:500;margin-bottom:0.25rem}
.network-details{color:var(--text-muted);font-size:0.8rem}
.network-actions{display:flex;gap:0.5rem}
.signal-strength{display:flex;align-items:center;gap:0.25rem;color:var(--text-muted)}
.hidden{display:none}
.loading{opacity:0.6;pointer-events:none}
.status-indicator{
  width:0.75rem;height:0.75rem;border-radius:999px;
  display:inline-block;margin-right:0.5rem
}
.status-online{background:var(--success)}
.status-offline{background:var(--error)}
@media(max-width:768px){
  .container{padding:0.5rem}
  .nav{flex-direction:column;gap:1rem}
  .grid-2,.grid-3{grid-template-columns:1fr}
  .network-item{flex-direction:column;align-items:stretch;gap:1rem}
  .network-actions{justify-content:center}
}
.rtl{direction:rtl;text-align:right}
.rtl .nav-links{flex-direction:row-reverse}
.rtl .toggle-knob{left:auto;right:0.125rem}
.rtl .toggle.on .toggle-knob{transform:translateX(-1.75rem)}
)CSS");
}

String buildPage(const String& title, const String& content, const String& activeNav = "") {
  String page = "<!DOCTYPE html><html" + String(arabicUI ? " class='rtl'" : "") + "><head>";
  page += "<meta charset='utf-8'><meta name='viewport' content='width=device-width,initial-scale=1'>";
  page += "<title>" + getLanguageStrings("title") + "</title>";
  page += "<style>" + getEnhancedCSS() + "</style></head><body>";
  
  // Header
  page += "<header class='header'><div class='container'><nav class='nav'>";
  page += "<div class='logo'>⚡ " + deviceName + "</div>";
  page += "<div class='nav-links'>";
  page += "<a href='/' class='nav-link";
  if (activeNav == "dashboard") page += " active";
  page += "'>" + getLanguageStrings("dashboard") + "</a>";
  page += "<a href='/networks' class='nav-link";
  if (activeNav == "networks") page += " active";
  page += "'>" + getLanguageStrings("networks") + "</a>";
  page += "<a href='/settings' class='nav-link";
  if (activeNav == "settings") page += " active";
  page += "'>" + getLanguageStrings("settings") + "</a>";
  page += "</div></nav></div></header>";
  
  // Content
  page += "<main class='container'>" + content + "</main>";
  
  // Scripts
  page += "<script>";
  page += "async function api(endpoint,data){";
  page += "const opt={method:data?'POST':'GET'};";
  page += "if(data){opt.headers={'Content-Type':'application/json'};opt.body=JSON.stringify(data);}";
  page += "const r=await fetch('/api/'+endpoint,opt);";
  page += "return r.json();}";
  page += "function updateStatus(){api('status').then(d=>{";
  page += "const t1=document.getElementById('toggle1');";
  page += "const t2=document.getElementById('toggle2');";
  page += "if(t1){t1.className='toggle'+(d.out1?' on':'');}";
  page += "if(t2){t2.className='toggle'+(d.out2?' on':'');}";
  page += "}).catch(e=>console.log('Status update failed'));}";
  page += "async function toggleOutput(n){";
  page += "try{await api('toggle',{output:n});updateStatus();}catch(e){console.log('Toggle failed');}}";
  page += "setInterval(updateStatus,3000);updateStatus();";
  page += "</script></body></html>";
  
  return page;
}

// ---------- Page Handlers ----------
void handleDashboard() {
  String content = "<div class='grid grid-2'>";
  
  // Status Card
  content += "<div class='card'><div class='card-header'><h3 class='card-title'>📊 Status</h3></div>";
  if (WiFi.status() == WL_CONNECTED) {
    content += "<div style='margin-bottom:1rem'><span class='status-indicator status-online'></span>" + getLanguageStrings("connected") + " to <strong>" + currentSSID + "</strong></div>";
    content += "<div style='color:var(--text-muted);font-size:0.9rem'>IP: " + WiFi.localIP().toString() + " | Signal: " + String(WiFi.RSSI()) + " dBm</div>";
  } else {
    content += "<div><span class='status-indicator status-offline'></span>" + getLanguageStrings("disconnected") + "</div>";
  }
  
  // MQTT Status
  if (mqtt_enable) {
    if (mqtt.connected()) {
      content += "<div style='margin-top:1rem'><span class='badge badge-success'>MQTT Connected</span></div>";
    } else {
      content += "<div style='margin-top:1rem'><span class='badge badge-warning'>MQTT Disconnected</span></div>";
    }
  }
  
  content += "</div>";
  
  // Controls Card
  content += "<div class='card'><div class='card-header'><h3 class='card-title'>🎛️ " + getLanguageStrings("outputs") + "</h3></div>";
  
  content += "<div class='form-group'>";
  content += "<div style='display:flex;align-items:center;justify-content:space-between;margin-bottom:1rem'>";
  content += "<label>OUT1 (GPIO 2)</label>";
  content += "<div id='toggle1' class='toggle' onclick='toggleOutput(1)'><div class='toggle-knob'></div></div>";
  content += "</div>";
  
  content += "<div style='display:flex;align-items:center;justify-content:space-between'>";
  content += "<label>OUT2 (GPIO 5)</label>";
  content += "<div id='toggle2' class='toggle' onclick='toggleOutput(2)'><div class='toggle-knob'></div></div>";
  content += "</div>";
  content += "</div></div>";
  
  content += "</div>";
  
  // System Info Card
  content += "<div class='card'><div class='card-header'><h3 class='card-title'>ℹ️ " + getLanguageStrings("system_info") + "</h3></div>";
  content += "<div style='display:grid;gap:0.5rem;font-size:0.9rem'>";
  content += "<div style='display:flex;justify-content:space-between'><span>Device ID:</span><code>" + chipIdStr + "</code></div>";
  content += "<div style='display:flex;justify-content:space-between'><span>Uptime:</span><span>" + String(millis()/1000/60) + "min</span></div>";
  content += "<div style='display:flex;justify-content:space-between'><span>Free Memory:</span><span>" + String(ESP.getFreeHeap()/1024) + "KB</span></div>";
  content += "<div style='display:flex;justify-content:space-between'><span>Flash Size:</span><span>" + String(ESP.getFlashChipSize()/1024/1024) + "MB</span></div>";
  content += "</div></div>";
  
  server.send(200, "text/html", buildPage("Dashboard", content, "dashboard"));
}

void handleNetworks() {
  // Trigger network scan
  scanAndMergeNetworks();
  
  String content = "<div class='card'>";
  content += "<div class='card-header'>";
  content += "<h3 class='card-title'>📡 " + getLanguageStrings("networks") + "</h3>";
  content += "<button class='btn btn-primary btn-sm' onclick='window.location.reload()'>" + getLanguageStrings("scan") + "</button>";
  content += "</div>";
  
  // Current connection
  if (WiFi.status() == WL_CONNECTED) {
    content += "<div class='network-item' style='border:2px solid var(--success)'>";
    content += "<div class='network-info'>";
    content += "<div class='network-name'>📶 " + currentSSID + "</div>";
    content += "<div class='network-details'>" + getLanguageStrings("connected") + " • " + WiFi.localIP().toString() + " • " + String(WiFi.RSSI()) + " dBm</div>";
    content += "</div></div>";
  }
  
  // Saved networks
  content += "<h4 style='margin:1.5rem 0 1rem 0;color:var(--text-muted)'>Saved Networks</h4>";
  
  bool foundSaved = false;
  for (int i = 0; i < savedNetworkCount; i++) {
    if (savedNetworks[i].ssid == currentSSID) continue; // Skip current connection
    
    foundSaved = true;
    content += "<div class='network-item'>";
    content += "<div class='network-info'>";
    content += "<div class='network-name'>💾 " + savedNetworks[i].ssid + "</div>";
    
    String status = "Saved";
    if (savedNetworks[i].rssi > -100) {
      status += " • " + String(savedNetworks[i].rssi) + " dBm";
      if (savedNetworks[i].rssi > -50) status += " 📶📶📶📶";
      else if (savedNetworks[i].rssi > -60) status += " 📶📶📶";
      else if (savedNetworks[i].rssi > -70) status += " 📶📶";
      else status += " 📶";
    }
    
    content += "<div class='network-details'>" + status + "</div>";
    content += "</div>";
    content += "<div class='network-actions'>";
    content += "<button class='btn btn-success btn-sm' onclick='connectToNetwork(\"" + savedNetworks[i].ssid + "\")'>" + getLanguageStrings("connect") + "</button>";
    content += "<button class='btn btn-danger btn-sm' onclick='forgetNetwork(\"" + savedNetworks[i].ssid + "\")'>" + getLanguageStrings("forget") + "</button>";
    content += "</div></div>";
  }
  
  if (!foundSaved) {
    content += "<div style='text-align:center;color:var(--text-muted);padding:2rem'>No saved networks</div>";
  }
  
  // Available networks
  content += "<h4 style='margin:1.5rem 0 1rem 0;color:var(--text-muted)'>Available Networks</h4>";
  
  bool foundAvailable = false;
  for (int i = savedNetworkCount; i < MAX_NETWORKS; i++) {
    if (savedNetworks[i].ssid == "" || savedNetworks[i].ssid == currentSSID) continue;
    
    // Skip if already saved
    bool isSaved = false;
    for (int j = 0; j < savedNetworkCount; j++) {
      if (savedNetworks[j].ssid == savedNetworks[i].ssid) {
        isSaved = true;
        break;
      }
    }
    if (isSaved) continue;
    
    foundAvailable = true;
    content += "<div class='network-item'>";
    content += "<div class='network-info'>";
    content += "<div class='network-name'>📡 " + savedNetworks[i].ssid + "</div>";
    
    String signalStr = String(savedNetworks[i].rssi) + " dBm ";
    if (savedNetworks[i].rssi > -50) signalStr += "📶📶📶📶";
    else if (savedNetworks[i].rssi > -60) signalStr += "📶📶📶";
    else if (savedNetworks[i].rssi > -70) signalStr += "📶📶";
    else signalStr += "📶";
    
    content += "<div class='network-details'>" + signalStr + "</div>";
    content += "</div>";
    content += "<div class='network-actions'>";
    content += "<button class='btn btn-primary btn-sm' onclick='promptConnect(\"" + savedNetworks[i].ssid + "\")'>" + getLanguageStrings("connect") + "</button>";
    content += "</div></div>";
  }
  
  if (!foundAvailable) {
    content += "<div style='text-align:center;color:var(--text-muted);padding:2rem'>No new networks found</div>";
  }
  
  content += "</div>";
  
  // Add JavaScript for network operations
  content += "<script>";
  content += "async function connectToNetwork(ssid){";
  content += "try{";
  content += "const response = await fetch('/api/connect', {method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({ssid:ssid})});";
  content += "const result = await response.json();";
  content += "if(result.success) window.location.reload(); else alert('Connection failed');";
  content += "}catch(e){alert('Error connecting');}}";
  
  content += "async function forgetNetwork(ssid){";
  content += "if(!confirm('Forget network: '+ssid+'?')) return;";
  content += "try{";
  content += "await fetch('/api/forget', {method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({ssid:ssid})});";
  content += "window.location.reload();";
  content += "}catch(e){alert('Error forgetting network');}}";
  
  content += "function promptConnect(ssid){";
  content += "const password = prompt('Enter password for: '+ssid);";
  content += "if(password !== null) connectWithPassword(ssid, password);}";
  
  content += "async function connectWithPassword(ssid, password){";
  content += "try{";
  content += "const response = await fetch('/api/connect', {method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({ssid:ssid,password:password})});";
  content += "const result = await response.json();";
  content += "if(result.success) window.location.reload(); else alert('Connection failed: Wrong password?');";
  content += "}catch(e){alert('Error connecting');}}";
  content += "</script>";
  
  server.send(200, "text/html", buildPage("Networks", content, "networks"));
}

void handleSettings() {
  String content = "<div class='grid grid-2'>";
  
  // Device Settings
  content += "<div class='card'>";
  content += "<div class='card-header'><h3 class='card-title'>⚙️ Device Settings</h3></div>";
  content += "<form action='/api/device-settings' method='post'>";
  
  content += "<div class='form-group'>";
  content += "<label for='deviceName'>" + getLanguageStrings("device_name") + "</label>";
  content += "<input type='text' id='deviceName' name='deviceName' class='form-control' value='" + deviceName + "' maxlength='30'>";
  content += "</div>";
  
  content += "<div class='form-group'>";
  content += "<label for='language'>" + getLanguageStrings("language") + "</label>";
  content += "<select id='language' name='language' class='form-control'>";
  content += "<option value='0'" + String(!arabicUI ? " selected" : "") + ">" + getLanguageStrings("english") + "</option>";
  content += "<option value='1'" + String(arabicUI ? " selected" : "") + ">" + getLanguageStrings("arabic") + "</option>";
  content += "</select></div>";
  
  content += "<button type='submit' class='btn btn-primary'>" + getLanguageStrings("save") + "</button>";
  content += "</form></div>";
  
  // MQTT Settings
  content += "<div class='card'>";
  content += "<div class='card-header'><h3 class='card-title'>📡 " + getLanguageStrings("mqtt_config") + "</h3></div>";
  content += "<form action='/api/mqtt-settings' method='post'>";
  
  content += "<div class='form-group'>";
  content += "<label style='display:flex;align-items:center;gap:0.5rem'>";
  content += "<input type='checkbox' name='enabled'" + String(mqtt_enable ? " checked" : "") + "> Enable MQTT";
  content += "</label></div>";
  
  content += "<div class='grid grid-2'>";
  content += "<div class='form-group'>";
  content += "<label for='mqttHost'>Broker Host</label>";
  content += "<input type='text' id='mqttHost' name='host' class='form-control' value='" + mqtt_host + "' placeholder='xxx.s1.eu.hivemq.cloud'>";
  content += "</div>";
  
  content += "<div class='form-group'>";
  content += "<label for='mqttPort'>Port</label>";
  content += "<input type='number' id='mqttPort' name='port' class='form-control' value='" + String(mqtt_port) + "' min='1' max='65535'>";
  content += "</div>";
  
  content += "<div class='form-group'>";
  content += "<label for='mqttUser'>Username</label>";
  content += "<input type='text' id='mqttUser' name='username' class='form-control' value='" + mqtt_user + "'>";
  content += "</div>";
  
  content += "<div class='form-group'>";
  content += "<label for='mqttPass'>Password</label>";
  content += "<input type='password' id='mqttPass' name='password' class='form-control' placeholder='Enter new password'>";
  content += "</div></div>";
  
  content += "<div class='form-group'>";
  content += "<label for='mqttTopic'>Topic Base</label>";
  content += "<input type='text' id='mqttTopic' name='topic' class='form-control' value='" + mqtt_base + "'>";
  content += "</div>";
  
  if (mqtt_base.length() > 0) {
    content += "<div style='background:var(--surface-2);padding:1rem;border-radius:0.5rem;margin-bottom:1rem'>";
    content += "<div style='color:var(--text-muted);font-size:0.8rem;margin-bottom:0.5rem'>Topics:</div>";
    content += "<div style='font-family:monospace;font-size:0.8rem'>";
    content += "📤 State: " + mqtt_base + "/" + chipIdStr + "/state<br>";
    content += "📥 Commands: " + mqtt_base + "/" + chipIdStr + "/cmd";
    content += "</div></div>";
  }
  
  content += "<button type='submit' class='btn btn-primary'>" + getLanguageStrings("save") + "</button>";
  content += "</form></div>";
  
  content += "</div>";
  
  // Factory Reset
  content += "<div class='card' style='border-color:var(--error)'>";
  content += "<div class='card-header'><h3 class='card-title'>⚠️ Danger Zone</h3></div>";
  content += "<p style='color:var(--text-muted);margin-bottom:1rem'>Reset all settings to factory defaults. This will remove all saved networks and configurations.</p>";
  content += "<button class='btn btn-danger' onclick='factoryReset()'>Factory Reset</button>";
  content += "</div>";
  
  content += "<script>";
  content += "function factoryReset(){";
  content += "if(confirm('Are you sure? This will reset ALL settings and restart the device.')){";
  content += "fetch('/api/factory-reset',{method:'POST'}).then(()=>{";
  content += "alert('Device will restart in 3 seconds...');";
  content += "setTimeout(()=>window.location.href='/',3000);";
  content += "});}}";
  content += "</script>";
  
  server.send(200, "text/html", buildPage("Settings", content, "settings"));
}

// ---------- API Handlers ----------
void handleAPIStatus() {
  String json = "{";
  json += "\"out1\":" + String(stateOut1 ? "true" : "false") + ",";
  json += "\"out2\":" + String(stateOut2 ? "true" : "false") + ",";
  json += "\"wifi_connected\":" + String(WiFi.status() == WL_CONNECTED ? "true" : "false") + ",";
  json += "\"ssid\":\"" + currentSSID + "\",";
  json += "\"ip\":\"" + WiFi.localIP().toString() + "\",";
  json += "\"mqtt_connected\":" + String(mqtt.connected() ? "true" : "false") + ",";
  json += "\"uptime\":" + String(millis() / 1000) + ",";
  json += "\"heap\":" + String(ESP.getFreeHeap());
  json += "}";
  server.send(200, "application/json", json);
}

void handleAPIToggle() {
  if (!server.hasArg("plain")) {
    server.send(400, "application/json", "{\"error\":\"No data\"}");
    return;
  }
  
  String body = server.arg("plain");
  int output = 0;
  
  if (body.indexOf("\"output\":1") >= 0) output = 1;
  else if (body.indexOf("\"output\":2") >= 0) output = 2;
  
  if (output == 1) {
    stateOut1 = !stateOut1;
    applyOutputs();
    publishState("web");
    server.send(200, "application/json", "{\"success\":true,\"out1\":" + String(stateOut1 ? "true" : "false") + "}");
  } else if (output == 2) {
    stateOut2 = !stateOut2;
    applyOutputs();
    publishState("web");
    server.send(200, "application/json", "{\"success\":true,\"out2\":" + String(stateOut2 ? "true" : "false") + "}");
  } else {
    server.send(400, "application/json", "{\"error\":\"Invalid output\"}");
  }
}

void handleAPIConnect() {
  if (!server.hasArg("plain")) {
    server.send(400, "application/json", "{\"error\":\"No data\"}");
    return;
  }
  
  String body = server.arg("plain");
  
  // Simple JSON parsing for SSID and password
  int ssidStart = body.indexOf("\"ssid\":\"") + 8;
  int ssidEnd = body.indexOf("\"", ssidStart);
  String ssid = body.substring(ssidStart, ssidEnd);
  
  String password = "";
  int passStart = body.indexOf("\"password\":\"");
  if (passStart >= 0) {
    passStart += 12;
    int passEnd = body.indexOf("\"", passStart);
    password = body.substring(passStart, passEnd);
  }
  
  if (ssid.length() == 0) {
    server.send(400, "application/json", "{\"error\":\"Invalid SSID\"}");
    return;
  }
  
  // Try to connect
  bool success = connectToNetwork(ssid, password);
  
  if (success && password.length() > 0) {
    addNetwork(ssid, password); // Save the network if connection successful
  }
  
  server.send(200, "application/json", "{\"success\":" + String(success ? "true" : "false") + "}");
}

void handleAPIForget() {
  if (!server.hasArg("plain")) {
    server.send(400, "application/json", "{\"error\":\"No data\"}");
    return;
  }
  
  String body = server.arg("plain");
  int ssidStart = body.indexOf("\"ssid\":\"") + 8;
  int ssidEnd = body.indexOf("\"", ssidStart);
  String ssid = body.substring(ssidStart, ssidEnd);
  
  bool success = removeNetwork(ssid);
  server.send(200, "application/json", "{\"success\":" + String(success ? "true" : "false") + "}");
}

void handleAPIDeviceSettings() {
  String newName = server.arg("deviceName");
  String langStr = server.arg("language");
  
  if (newName.length() > 0 && newName.length() <= 30) {
    deviceName = newName;
  }
  
  arabicUI = (langStr == "1");
  
  saveDeviceSettings();
  server.sendHeader("Location", "/settings");
  server.send(303);
}

void handleAPIMQTTSettings() {
  mqtt_enable = server.hasArg("enabled");
  
  if (server.arg("host").length() > 0) mqtt_host = server.arg("host");
  if (server.arg("port").length() > 0) mqtt_port = server.arg("port").toInt();
  if (server.arg("username").length() > 0) mqtt_user = server.arg("username");
  if (server.arg("password").length() > 0) mqtt_pass = server.arg("password");
  if (server.arg("topic").length() > 0) mqtt_base = server.arg("topic");
  
  saveMQTT();
  
  // Reconnect MQTT
  if (mqtt.connected()) mqtt.disconnect();
  lastMqttAttempt = 0;
  mqttBackoff = 1;
  
  server.sendHeader("Location", "/settings");
  server.send(303);
}

void handleAPIFactoryReset() {
  Serial.println("🔄 Factory reset initiated");
  
  // Clear all preferences
  prefs.begin("networks", false);
  prefs.clear();
  prefs.end();
  
  prefs.begin("mqtt", false);
  prefs.clear();
  prefs.end();
  
  prefs.begin("device", false);
  prefs.clear();
  prefs.end();
  
  server.send(200, "application/json", "{\"success\":true}");
  
  delay(1000);
  ESP.restart();
}

// ---------- Web Server Setup ----------
void setupWebServer() {
  // Main pages
  server.on("/", handleDashboard);
  server.on("/networks", handleNetworks);
  server.on("/settings", handleSettings);
  
  // API endpoints
  server.on("/api/status", HTTP_GET, handleAPIStatus);
  server.on("/api/toggle", HTTP_POST, handleAPIToggle);
  server.on("/api/connect", HTTP_POST, handleAPIConnect);
  server.on("/api/forget", HTTP_POST, handleAPIForget);
  server.on("/api/device-settings", HTTP_POST, handleAPIDeviceSettings);
  server.on("/api/mqtt-settings", HTTP_POST, handleAPIMQTTSettings);
  server.on("/api/factory-reset", HTTP_POST, handleAPIFactoryReset);
  
  // 404 handler
  server.onNotFound([]() {
    server.send(404, "text/plain", "404: Page not found");
  });
  
  server.begin();
  Serial.println("✅ Web server started");
}

// ---------- Setup AP Mode ----------
void setupAP() {
  WiFi.mode(WIFI_AP_STA);
  String apName = deviceName + "-Setup";
  bool success = WiFi.softAP(apName.c_str(), "12345678");
  
  if (success) {
    Serial.printf("✅ AP Mode: %s (192.168.4.1)\n", apName.c_str());
  } else {
    Serial.println("❌ Failed to start AP");
  }
}

// ---------- OTA Setup ----------
void setupOTA() {
  ArduinoOTA.setHostname(deviceName.c_str());
  ArduinoOTA.setPassword("update123");
  
  ArduinoOTA.onStart([]() {
    Serial.println("🔄 OTA Update starting...");
    if (mqtt.connected()) mqtt.disconnect();
  });
  
  ArduinoOTA.onEnd([]() {
    Serial.println("\n✅ OTA Update completed");
  });
  
  ArduinoOTA.onError([](ota_error_t error) {
    Serial.printf("❌ OTA Error: %u\n", error);
  });
  
  ArduinoOTA.begin();
  
  if (MDNS.begin(deviceName.c_str())) {
    Serial.printf("✅ mDNS: http://%s.local\n", deviceName.c_str());
  }
}

// ---------- Main Setup ----------
void setup() {
  Serial.begin(115200);
  delay(1000);
  
  Serial.println("\n🚀 Enhanced ESP32 Controller Starting...");
  Serial.println("=========================================");
  
  chipIdStr = getChipId();
  Serial.printf("🆔 Chip ID: %s\n", chipIdStr.c_str());
  
  // GPIO Setup
  pinMode(OUT1, OUTPUT);
  pinMode(OUT2, OUTPUT);
  pinMode(IN_BTN, INPUT_PULLUP);
  applyOutputs();
  Serial.println("✅ GPIO configured");
  
  // Load settings
  loadDeviceSettings();
  loadNetworks();
  loadMQTT();
  Serial.println("✅ Settings loaded");
  
  // Setup networking
  setupAP();
  autoConnectToSavedNetworks();
  
  // Setup services
  setupWebServer();
  setupOTA();
  
  Serial.println("🎉 Setup completed!");
  Serial.println("=========================================");
  Serial.printf("🌐 Web Interface: http://%s.local\n", deviceName.c_str());
  Serial.printf("📱 AP Setup: %s-Setup (192.168.4.1)\n", deviceName.c_str());
  Serial.println("=========================================\n");
}

// ---------- Main Loop ----------
void loop() {
  server.handleClient();
  ArduinoOTA.handle();
  
  // Handle MQTT
  if (mqtt_enable && WiFi.status() == WL_CONNECTED) {
    if (!mqtt.connected()) {
      connectMQTT();
    } else {
      mqtt.loop();
    }
  }
  
  // Handle physical button
  static bool buttonPressed = false;
  static unsigned long buttonPressTime = 0;
  
  if (digitalRead(IN_BTN) == LOW && !buttonPressed) {
    buttonPressed = true;
    buttonPressTime = millis();
    stateOut2 = true;
    applyOutputs();
    publishState("button");
    Serial.println("🔘 Button pressed");
  }
  
  if (buttonPressed && millis() - buttonPressTime > 200) {
    stateOut2 = false;
    applyOutputs();
    buttonPressed = false;
  }
  
  // Reconnect WiFi if disconnected
  static unsigned long lastWiFiCheck = 0;
  if (millis() - lastWiFiCheck > 30000) {
    lastWiFiCheck = millis();
    if (WiFi.status() != WL_CONNECTED && savedNetworkCount > 0) {
      Serial.println("🔄 WiFi disconnected, attempting reconnection...");
      autoConnectToSavedNetworks();
    }
  }
  
  // Status report
  static unsigned long lastStatusReport = 0;
  if (millis() - lastStatusReport > 60000) {
    lastStatusReport = millis();
    Serial.printf("📊 Status: WiFi=%s, MQTT=%s, Heap=%dKB\n", 
                  WiFi.status() == WL_CONNECTED ? "OK" : "Disconnected",
                  mqtt.connected() ? "Connected" : "Disconnected",
                  ESP.getFreeHeap() / 1024);
  }
  
  delay(10);
}