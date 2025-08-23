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

WebServer server(80);
Preferences prefs;

bool stateOut1 = false;
bool stateOut2 = false;

String ssid_saved, pass_saved;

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

// ---------- Utils ----------
String getChipId() {
  uint64_t mac = ESP.getEfuseMac();
  char buf[17];
  snprintf(buf, sizeof(buf), "%04X%08X", (uint16_t)(mac>>32), (uint32_t)mac);
  return String(buf);
}

// ---------- WiFi save/load ----------
void saveWiFi(const String& ssid, const String& pass){
  prefs.begin("wifi", false);
  prefs.putString("ssid", ssid);
  prefs.putString("pass", pass);
  prefs.end();
}

void loadWiFi(){
  prefs.begin("wifi", true);
  ssid_saved = prefs.getString("ssid", "");
  pass_saved = prefs.getString("pass", "");
  prefs.end();
}

// ---------- تحسين إعدادات TLS ----------

void setupSecureWiFi() {
  wifiClient.setCACert(HIVEMQ_CA_PEM);  // استخدام الشهادة الآمنة
  wifiClient.setHandshakeTimeout(30);
  wifiClient.setTimeout(30000);
  Serial.println("✅ Secure WiFi client configured with long-term certificate");
}

// ---------- اختبار الاتصال ----------
void testMQTTConnection() {
  if (!mqtt_enable || mqtt_host.length() == 0) return;
  
  Serial.println("\n=== MQTT Connection Test ===");
  Serial.printf("Host: %s\n", mqtt_host.c_str());
  Serial.printf("Port: %d\n", mqtt_port);
  Serial.printf("Username: %s\n", mqtt_user.length() ? mqtt_user.c_str() : "(none)");
  
  // اختبار TLS
  Serial.println("Testing TLS connection...");
  WiFiClientSecure testClient;
  testClient.setInsecure(); // استخدام نفس الإعدادات
  testClient.setHandshakeTimeout(15);
  
  if (testClient.connect(mqtt_host.c_str(), mqtt_port)) {
    Serial.println("✅ TLS connection successful");
    testClient.stop();
  } else {
    Serial.println("❌ TLS connection failed");
    // Get SSL error using proper method for ESP32
    char errorBuf[100];
    int error = testClient.lastError(errorBuf, sizeof(errorBuf));
    Serial.printf("SSL Error code: %d, Details: %s\n", error, errorBuf);
  }
}

void connectSTAIfSaved(){
  if (ssid_saved.length()){
    Serial.printf("Connecting to '%s' ...\n", ssid_saved.c_str());
    WiFi.begin(ssid_saved.c_str(), pass_saved.c_str());
    unsigned long t0 = millis();
    while (WiFi.status()!=WL_CONNECTED && millis()-t0<15000){
      delay(500);
      Serial.print(".");
    }
    Serial.println();
    
    if (WiFi.status()==WL_CONNECTED){
      Serial.print("✅ WiFi Connected, IP: "); 
      Serial.println(WiFi.localIP());
      
      // تزامن الوقت مع محاولات أكثر
      Serial.println("🕒 Syncing time for TLS...");
      configTzTime("UTC0", "pool.ntp.org", "time.nist.gov", "time.cloudflare.com");
      
      time_t now = 0;
      int attempts = 0;
      while (now < 1700000000 && attempts < 40) { 
        delay(1000); 
        time(&now); 
        Serial.print(".");
        attempts++;
      }
      Serial.println();
      
      if (now > 1700000000) {
        Serial.println("✅ Time synced successfully");
        struct tm timeinfo;
        localtime_r(&now, &timeinfo);
        Serial.printf("📅 Current time: %04d-%02d-%02d %02d:%02d:%02d\n", 
                      timeinfo.tm_year + 1900, timeinfo.tm_mon + 1, timeinfo.tm_mday,
                      timeinfo.tm_hour, timeinfo.tm_min, timeinfo.tm_sec);
      } else {
        Serial.println("⚠️ Time sync failed - MQTT TLS may not work properly");
      }

      // إعداد الـ TLS بعد تزامن الوقت
      setupSecureWiFi();
      
      // اختبار الاتصال
      delay(2000); // انتظار قليل بعد تزامن الوقت
      testMQTTConnection();
      
    } else {
      Serial.println("❌ Failed to connect to WiFi (STA mode)");
    }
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
  payload += "\"ssid\":\""; payload += ssid_saved; payload += "\",";
  payload += "\"uptime\":"; payload += millis()/1000; payload += ",";
  payload += "\"reason\":\""; payload += reason; payload += "\"";
  payload += "}";
  
  bool published = mqtt.publish(topicState().c_str(), payload.c_str(), true);
  Serial.printf("📤 State published: %s (success: %s)\n", 
                reason, published ? "✅" : "❌");
}

// ---------- MQTT handle cmd ----------
void handleCmdKV(const String& cmd){
  int eq = cmd.indexOf('=');
  String k = eq>0 ? cmd.substring(0,eq) : cmd;
  String v = eq>0 ? cmd.substring(eq+1) : "";
  k.trim(); v.trim();

  bool changed=false;
  if (k.equalsIgnoreCase("out1")){
    stateOut1 = (v=="1" || v.equalsIgnoreCase("on") || v.equalsIgnoreCase("true"));
    changed=true;
  } else if (k.equalsIgnoreCase("out2")){
    stateOut2 = (v=="1" || v.equalsIgnoreCase("on") || v.equalsIgnoreCase("true"));
    changed=true;
  } else if (k.equalsIgnoreCase("toggle")){
    if (v=="1" || v.equalsIgnoreCase("out1")) { stateOut1 = !stateOut1; changed=true; }
    if (v=="2" || v.equalsIgnoreCase("out2")) { stateOut2 = !stateOut2; changed=true; }
  }
  if (changed){ 
    applyOutputs(); 
    publishState("cmd"); 
    Serial.printf("🔄 Command executed: %s=%s\n", k.c_str(), v.c_str());
  }
}

void handleCmdJSON(const String& json){
  String s = json; s.toLowerCase();
  int p1 = s.indexOf("\"out1\"");
  int p2 = s.indexOf("\"out2\"");
  bool changed=false;
  if (p1>=0){
    int c = s.indexOf(':', p1);
    if (c>0){ int val = s.substring(c+1).toInt(); stateOut1 = (val!=0); changed=true; }
  }
  if (p2>=0){
    int c = s.indexOf(':', p2);
    if (c>0){ int val = s.substring(c+1).toInt(); stateOut2 = (val!=0); changed=true; }
  }
  if (changed){ 
    applyOutputs(); 
    publishState("json"); 
    Serial.println("🔄 JSON command executed");
  }
}

void mqttCallback(char* topic, byte* payload, unsigned int len){
  String msg; msg.reserve(len+1);
  for (unsigned int i=0;i<len;i++) msg += (char)payload[i];
  msg.trim();
  Serial.printf("📥 MQTT <- [%s] %s\n", topic, msg.c_str());

  if (msg.length() && msg[0]=='{') handleCmdJSON(msg);
  else handleCmdKV(msg);
}

// ---------- MQTT connect w/ enhanced error handling ----------
unsigned long lastMqttAttempt = 0;
uint8_t backoff = 1;

void mqttConnectIfNeeded(bool force=false){
  if (!mqtt_enable) return;
  if (mqtt.connected() && !force) return;
  
  unsigned long now = millis();
  if (!force && (now - lastMqttAttempt < (unsigned long)(backoff*1000))) return;
  lastMqttAttempt = now;

  // التأكد من وجود اتصال واي فاي
  if (WiFi.status() != WL_CONNECTED) {
    Serial.println("⚠️ WiFi not connected, skipping MQTT");
    return;
  }

  // التأكد من صحة الإعدادات
  if (mqtt_host.length() == 0) {
    Serial.println("⚠️ MQTT host not configured");
    return;
  }

  // تحسينات إضافية للاتصال
  mqtt.setServer(mqtt_host.c_str(), mqtt_port);
  mqtt.setCallback(mqttCallback);
  mqtt.setKeepAlive(60);           
  mqtt.setSocketTimeout(30);       
  mqtt.setBufferSize(1024);        

  // إعدادات TLS محسنة
  wifiClient.setInsecure(); // استخدام نفس الإعدادات المؤقتة
  wifiClient.setHandshakeTimeout(30);      
  wifiClient.setTimeout(30000);            
  
  // تحقق من الوقت قبل الاتصال
  time_t now_time;
  time(&now_time);
  if (now_time < 1700000000) {
    Serial.println("⚠️ Time not synced, retrying time sync...");
    configTzTime("UTC0", "time.cloudflare.com");
    delay(3000);
    time(&now_time);
    if (now_time < 1700000000) {
      Serial.println("❌ Time sync failed, cannot establish TLS connection");
      if (backoff < 60) backoff *= 2;
      return;
    }
  }

  String clientId = "ESP32-" + chipIdStr + "-" + String(random(1000, 9999));
  Serial.printf("🔄 Attempting MQTT connection...\n");
  Serial.printf("   Host: %s:%d\n", mqtt_host.c_str(), mqtt_port);
  Serial.printf("   Client ID: %s\n", clientId.c_str());
  Serial.printf("   Username: %s\n", mqtt_user.length() ? mqtt_user.c_str() : "(anonymous)");

  bool ok = false;
  if (mqtt_lwt){
    if (mqtt_user.length()){
      ok = mqtt.connect(clientId.c_str(), mqtt_user.c_str(), mqtt_pass.c_str(),
                        topicLWT().c_str(), 1, true, "offline", mqtt_clean);
    } else {
      ok = mqtt.connect(clientId.c_str(), nullptr, nullptr,
                        topicLWT().c_str(), 1, true, "offline", mqtt_clean);
    }
  } else {
    if (mqtt_user.length()){
      ok = mqtt.connect(clientId.c_str(), mqtt_user.c_str(), mqtt_pass.c_str());
    } else {
      ok = mqtt.connect(clientId.c_str());
    }
  }

  if (ok){
    Serial.println("✅ MQTT connected successfully!");
    Serial.printf("   📡 Subscribed to: %s\n", topicCmd().c_str());
    Serial.printf("   📤 Publishing to: %s\n", topicState().c_str());
    
    backoff = 1;
    if (mqtt_lwt) mqtt.publish(topicLWT().c_str(), "online", true);
    mqtt.subscribe(topicCmd().c_str(), 1);
    publishState("connected");
  } else {
    int state = mqtt.state();
    Serial.printf("❌ MQTT connection failed, error code: %d", state);
    
    // رسائل خطأ مفصلة
    switch(state) {
      case -4: Serial.println(" (Connection timeout)"); break;
      case -3: Serial.println(" (Connection lost)"); break;
      case -2: Serial.println(" (Connect failed - Network issue)"); break;
      case -1: Serial.println(" (Disconnected)"); break;
      case 1:  Serial.println(" (Bad protocol version)"); break;
      case 2:  Serial.println(" (Bad client ID)"); break;
      case 3:  Serial.println(" (Server unavailable)"); break;
      case 4:  Serial.println(" (Bad username/password)"); break;
      case 5:  Serial.println(" (Not authorized)"); break;
      default: Serial.printf(" (Unknown error: %d)\n", state); break;
    }
    
    // إرشادات استكشاف الأخطاء
    if (state == 4) {
      Serial.println("💡 Check your username and password in HiveMQ console");
    } else if (state == 5) {
      Serial.println("💡 Check client permissions in HiveMQ console");
    } else if (state == -2 || state == -4) {
      Serial.println("💡 Check network connection and broker address");
    }
    
    if (backoff < 60) backoff *= 2;
  }
}

// ---------- HTML helpers ----------
String htmlHeader(){
  return F(
    "<!doctype html><html><head>"
    "<meta name='viewport' content='width=device-width,initial-scale=1'/>"
    "<meta charset='utf-8'/>"
    "<title>ESP32 Scooter Control</title>"
    "<style>"
    ":root{--bg:#0b1020;--card:#121a2e;--accent:#4da3ff;--ok:#27c93f;--warn:#ffbd2e;--text:#e6eefc}"
    "body{margin:0;background:var(--bg);font-family:system-ui,-apple-system,Segoe UI,Roboto;color:var(--text)}"
    "header{padding:16px 20px;border-bottom:1px solid #1f2a44;display:flex;align-items:center;gap:10px}"
    "header h2{margin:0;font-weight:700;letter-spacing:.2px}"
    ".container{padding:20px;display:grid;gap:16px;grid-template-columns:repeat(auto-fit,minmax(280px,1fr))}"
    ".card{background:var(--card);border:1px solid #1c2740;border-radius:16px;padding:16px;box-shadow:0 10px 24px rgba(0,0,0,.2)}"
    ".muted{opacity:.8;font-size:.95rem}"
    ".row{display:flex;align-items:center;justify-content:space-between;gap:12px;margin:10px 0}"
    ".badge{padding:4px 8px;border-radius:999px;font-size:.85rem;border:1px solid #253357}"
    ".ok{color:#caffd2;border-color:#214a2c;background:rgba(39,201,63,.12)}"
    ".warn{color:#ffe6b3;border-color:#5b4615;background:rgba(255,189,46,.12)}"
    ".error{color:#ffb3b3;border-color:#5b1515;background:rgba(255,46,46,.12)}"
    ".copy{cursor:pointer;border:1px dashed #2a3a66;padding:2px 6px;border-radius:6px;font-size:.8rem}"
    ".toggle{position:relative;width:64px;height:34px;border-radius:999px;background:#2a3964;cursor:pointer;transition:.2s;border:1px solid #24345c}"
    ".toggle.on{background:linear-gradient(180deg,#2e6af0,#2b8fff)}"
    ".knob{position:absolute;top:3px;left:3px;width:28px;height:28px;border-radius:999px;background:#e8f0ff;box-shadow:0 2px 6px rgba(0,0,0,.3);transition:.2s}"
    ".toggle.on .knob{left:33px}"
    ".labels{display:flex;align-items:center;gap:8px}"
    "input[type=text],input[type=password],input[type=number]{width:100%;max-width:260px;background:#0f162b;border:1px solid #203058;color:#e6eefc;border-radius:10px;padding:10px}"
    "button{background:#2e6af0;border:none;color:white;padding:10px 14px;border-radius:10px;cursor:pointer}"
    "button:active{transform:translateY(1px)}"
    "a{color:var(--accent)}"
    "code{background:#0f162b;padding:2px 6px;border-radius:4px;font-size:.9rem}"
    "</style>"
    "</head><body>"
    "<header><svg width='24' height='24' viewBox='0 0 24 24' fill='none' "
    "xmlns='http://www.w3.org/2000/svg'><path d='M4 17h12a4 4 0 0 0 0-8H8' stroke='#4da3ff' stroke-width='2'/>"
    "<circle cx='7' cy='17' r='3' stroke='#4da3ff' stroke-width='2'/><circle cx='18' cy='17' r='3' stroke='#4da3ff' stroke-width='2'/></svg>"
    "<h2>ESP32 Scooter Control</h2></header>"
    "<div class='container'>"
  );
}

String htmlFooter(){ return F("</div></body></html>"); }

// ---------- Pages ----------
void handleRoot(){
  String html = htmlHeader();

  // WiFi card
  html += F("<div class='card'><h3>🌐 Wi-Fi Status</h3>");
  html += F("<div class='row'><div class='muted'>Mode</div><div class='badge warn'>AP+STA</div></div>");
  
  if (WiFi.status()==WL_CONNECTED){
    html += F("<div class='row'><div>Connected to <b>");
    html += ssid_saved;
    html += F("</b></div><div class='badge ok'>Online</div></div>");

    html += F("<div class='row'><div>IP Address</div><div><span id='ip' class='copy' onclick='copyIP()' title='Click to copy'>");
    html += WiFi.localIP().toString();
    html += F("</span></div></div>");
    
    html += F("<div class='row'><div>Signal Strength</div><div>");
    html += String(WiFi.RSSI());
    html += F(" dBm</div></div>");
  } else {
    html += F("<div class='row'><div>STA Status</div><div class='badge error'>Disconnected</div></div>");
  }

  html += F("<div class='row'><div>AP IP</div><div>");
  html += WiFi.softAPIP().toString();
  html += F("</div></div>");

  html += F("<hr style='border-color:#1c2740;margin:16px 0'>");
  html += F("<div class='muted'>Wi-Fi Setup</div>");
  html += F("<form action='/wifi' method='get' style='display:flex;flex-direction:column;gap:10px;margin-top:10px'>");
  html += F("<input name='ssid' type='text' placeholder='Network Name (SSID)' value='");
  html += ssid_saved;
  html += F("'/><input name='pass' type='password' placeholder='Password' value=''/>");
  html += F("<button type='submit'>💾 Save & Connect</button></form>");
  html += F("<div class='muted' style='margin-top:10px'>Access via: <a href='http://scooter.local'>http://scooter.local</a></div>");
  html += F("</div>"); // end WiFi card

  // Outputs card
  html += F("<div class='card'><h3>🔌 Control Outputs</h3>");
  html += F("<div class='row'><div class='labels'><strong>OUT1</strong><span class='muted'>(GPIO 2)</span></div>"
            "<div id='t1' class='toggle'><div class='knob'></div></div></div>");
  html += F("<div class='row'><div class='labels'><strong>OUT2</strong><span class='muted'>(GPIO 5)</span></div>"
            "<div id='t2' class='toggle'><div class='knob'></div></div></div>");
  html += F("<div class='muted'>💡 Toggles update in real-time</div></div>");

  // MQTT card
  html += F("<div class='card'><h3>📡 MQTT Configuration</h3>");
  
  // MQTT Status
  html += F("<div class='row'><div>MQTT Status</div><div class='badge ");
  if (mqtt_enable) {
    if (mqtt.connected()) {
      html += F("ok'>Connected");
    } else {
      html += F("warn'>Enabled but Disconnected");
    }
  } else {
    html += F("muted' style='opacity:0.6'>Disabled");
  }
  html += F("</div></div>");
  
  if (mqtt_enable && mqtt_host.length() > 0) {
    html += F("<div class='row'><div>Broker</div><div><code>");
    html += mqtt_host + ":" + String(mqtt_port);
    html += F("</code></div></div>");
  }

  html += F("<form action='/saveMqtt' method='get' style='display:flex;flex-direction:column;gap:12px;margin-top:16px'>");

  // Enable checkbox
  html += F("<label style='display:flex;align-items:center;gap:8px'>");
  html += F("<input type='checkbox' name='enable' value='1'");
  if (mqtt_enable) html += F(" checked");
  html += F("> Enable MQTT Connection</label>");

  html += F("<div style='display:grid;grid-template-columns:1fr 1fr;gap:10px'>");

  // Host & Port
  html += F("<input name='host' type='text' placeholder='Broker (e.g., xxx.s1.eu.hivemq.cloud)' value='");
  html += mqtt_host;
  html += F("'/>");

  html += F("<input name='port' type='number' min='1' max='65535' placeholder='8883' value='");
  html += String(mqtt_port);
  html += F("'/>");

  // Username & Password
  html += F("<input name='user' type='text' placeholder='Username' value='");
  html += mqtt_user;
  html += F("'/>");

  html += F("<input name='pass' type='password' placeholder='Password'/>");

  // Topic base
  html += F("<input name='base' type='text' placeholder='Topic prefix' value='");
  html += mqtt_base;
  html += F("'/>");

  html += F("</div>"); // end grid

  // Options
  html += F("<div style='display:flex;gap:20px;flex-wrap:wrap'>");
  
  html += F("<label style='display:flex;align-items:center;gap:6px'>");
  html += F("<input type='checkbox' name='clean' value='1'");
  if (mqtt_clean) html += F(" checked");
  html += F("> Clean Session</label>");

  html += F("<label style='display:flex;align-items:center;gap:6px'>");
  html += F("<input type='checkbox' name='lwt' value='1'");
  if (mqtt_lwt) html += F(" checked");
  html += F("> Last Will</label>");

  html += F("</div>");

  // Device info
  html += F("<div class='muted'>Device ID: <code>");
  html += chipIdStr;
  html += F("</code></div>");

  // Topic examples
  if (mqtt_base.length() > 0) {
    html += F("<div class='muted' style='margin-top:8px;line-height:1.4'>");
    html += F("📤 State: <code>");
    html += mqtt_base + "/" + chipIdStr + "/state";
    html += F("</code><br>📥 Commands: <code>");
    html += mqtt_base + "/" + chipIdStr + "/cmd";
    html += F("</code></div>");
  }

  html += F("<button type='submit' style='margin-top:10px'>💾 Save MQTT Settings</button>");
  html += F("</form></div>"); // end MQTT card

  // System info card
  html += F("<div class='card'><h3>ℹ️ System Info</h3>");
  html += F("<div class='row'><div>Chip ID</div><div><code>");
  html += chipIdStr;
  html += F("</code></div></div>");
  
  html += F("<div class='row'><div>Uptime</div><div>");
  unsigned long uptime = millis() / 1000;
  html += String(uptime / 3600) + "h " + String((uptime % 3600) / 60) + "m";
  html += F("</div></div>");
  
  html += F("<div class='row'><div>Free Heap</div><div>");
  html += String(ESP.getFreeHeap() / 1024);
  html += F(" KB</div></div>");
  
  html += F("<div class='row'><div>Flash Size</div><div>");
  html += String(ESP.getFlashChipSize() / (1024*1024));
  html += F(" MB</div></div>");
  
  html += F("</div>"); // end system info card

  html += htmlFooter();

  // Enhanced JavaScript
  html.replace("</div></body></html>",
    F(
      "</div>"
      "<script>"
      "const t1=document.getElementById('t1');"
      "const t2=document.getElementById('t2');"
      "let isOnline=true;"
      
      "function applyStates(s){"
      " if(s.out1)t1.classList.add('on'); else t1.classList.remove('on');"
      " if(s.out2)t2.classList.add('on'); else t2.classList.remove('on');"
      "}"
      
      "async function fetchState(){"
      " try{"
      "  const r=await fetch('/api/state',{timeout:3000});"
      "  if(r.ok){"
      "   const s=await r.json();"
      "   applyStates(s);"
      "   if(!isOnline){isOnline=true;console.log('Connection restored');}"
      "  }"
      " }catch(e){"
      "  if(isOnline){isOnline=false;console.log('Connection lost');}"
      " }"
      "}"
      
      "async function setOut(out,val){"
      " try{"
      "  const r=await fetch(`/api/set?out=${out}&val=${val}`,{timeout:2000});"
      "  if(r.ok) fetchState();"
      " }catch(e){console.log('Failed to set output');}"
      "}"
      
      "t1.addEventListener('click',()=>{const on=t1.classList.contains('on'); setOut(1,on?0:1);});"
      "t2.addEventListener('click',()=>{const on=t2.classList.contains('on'); setOut(2,on?0:1);});"
      
      "function copyIP(){"
      " const el=document.getElementById('ip');"
      " if(!el) return;"
      " navigator.clipboard.writeText(el.textContent).then(()=>{"
      "  el.style.background='#27c93f22';"
      "  setTimeout(()=>el.style.background='',1000);"
      " }).catch(()=>console.log('Copy failed'));"
      "}"
      
      "fetchState();"
      "setInterval(fetchState, 3000);"
      "</script></body></html>"
    )
  );

  server.send(200, "text/html", html);
}

// ---------- APIs ----------
void handleWiFi(){
  String s = server.arg("ssid");
  String p = server.arg("pass");
  if (s.length()){
    saveWiFi(s, p);
    loadWiFi();
    delay(1000);
    connectSTAIfSaved();
  }
  server.sendHeader("Location", "/");
  server.send(303);
}

void handleAPIState(){
  String json = "{";
  json += "\"out1\":"; json += (stateOut1 ? "true":"false"); json += ",";
  json += "\"out2\":"; json += (stateOut2 ? "true":"false"); json += ",";
  json += "\"wifi\":\""; json += (WiFi.status()==WL_CONNECTED ? "connected":"disconnected"); json += "\",";
  json += "\"mqtt_enabled\":"; json += (mqtt_enable ? "true":"false"); json += ",";
  json += "\"mqtt_connected\":"; json += (mqtt.connected() ? "true":"false"); json += ",";
  json += "\"uptime\":"; json += millis()/1000; json += ",";
  json += "\"free_heap\":"; json += ESP.getFreeHeap();
  json += "}";
  server.send(200, "application/json", json);
}

void handleAPISet(){
  int out = server.hasArg("out") ? server.arg("out").toInt() : 0;
  int val = server.hasArg("val") ? server.arg("val").toInt() : -1;
  bool ok=false;
  
  if (out==1 && (val==0 || val==1)){ 
    stateOut1 = (val==1); 
    ok=true; 
    Serial.printf("🎛️ OUT1 set to %s via web\n", val==1?"ON":"OFF");
  }
  if (out==2 && (val==0 || val==1)){ 
    stateOut2 = (val==1); 
    ok=true; 
    Serial.printf("🎛️ OUT2 set to %s via web\n", val==1?"ON":"OFF");
  }
  
  if (ok){
    applyOutputs();
    publishState("web");
    handleAPIState();
  } else {
    server.send(400, "application/json", "{\"error\":\"Invalid parameters. Use out=1|2 and val=0|1\"}");
  }
}

void handleSaveMqtt(){
  mqtt_enable = server.hasArg("enable");
  mqtt_host   = server.arg("host");
  
  long p = server.hasArg("port") ? server.arg("port").toInt() : 8883;
  if (p < 1) p = 1;
  if (p > 65535) p = 65535;
  mqtt_port   = (uint16_t)p;
  
  mqtt_user   = server.arg("user");
  String new_pass = server.arg("pass");
  if (new_pass.length() > 0) {
    mqtt_pass = new_pass;  // Only update password if provided
  }
  
  mqtt_base   = server.arg("base").length() ? server.arg("base") : "scooter";
  mqtt_clean  = server.hasArg("clean");
  mqtt_lwt    = server.hasArg("lwt");
  
  saveMQTT();
  
  Serial.println("💾 MQTT settings saved:");
  Serial.printf("   Enable: %s\n", mqtt_enable ? "Yes" : "No");
  Serial.printf("   Host: %s:%d\n", mqtt_host.c_str(), mqtt_port);
  Serial.printf("   User: %s\n", mqtt_user.length() ? mqtt_user.c_str() : "(anonymous)");
  Serial.printf("   Base: %s\n", mqtt_base.c_str());

  // Reconnect MQTT if enabled and WiFi is connected
  if (mqtt_enable && WiFi.status()==WL_CONNECTED && mqtt_host.length() > 0){
    Serial.println("🔄 Reconnecting MQTT with new settings...");
    mqtt.disconnect();
    delay(1000);
    lastMqttAttempt = 0; // Reset backoff
    backoff = 1;
    mqttConnectIfNeeded(true);
  } else {
    mqtt.disconnect();
  }

  server.sendHeader("Location", "/");
  server.send(303);
}

// ---------- Legacy endpoints for backward compatibility ----------
void handleLegacyOut1(){
  if (server.hasArg("set")){ 
    stateOut1 = server.arg("set")=="1"; 
    applyOutputs(); 
    publishState("legacy"); 
    Serial.printf("🔄 OUT1 set to %s (legacy endpoint)\n", stateOut1?"ON":"OFF");
  }
  server.sendHeader("Location", "/"); 
  server.send(303);
}

void handleLegacyOut2(){
  if (server.hasArg("set")){ 
    stateOut2 = server.arg("set")=="1"; 
    applyOutputs(); 
    publishState("legacy"); 
    Serial.printf("🔄 OUT2 set to %s (legacy endpoint)\n", stateOut2?"ON":"OFF");
  }
  server.sendHeader("Location", "/"); 
  server.send(303);
}

// ---------- Debug/Info endpoint ----------
void handleDebugInfo(){
  String info = "ESP32 Scooter Debug Info\n";
  info += "========================\n\n";
  
  info += "System:\n";
  info += "- Chip ID: " + chipIdStr + "\n";
  info += "- Uptime: " + String(millis()/1000) + " seconds\n";
  info += "- Free Heap: " + String(ESP.getFreeHeap()) + " bytes\n";
  info += "- Flash Size: " + String(ESP.getFlashChipSize()) + " bytes\n\n";
  
  info += "WiFi:\n";
  info += "- Status: " + String(WiFi.status() == WL_CONNECTED ? "Connected" : "Disconnected") + "\n";
  if (WiFi.status() == WL_CONNECTED) {
    info += "- SSID: " + ssid_saved + "\n";
    info += "- IP: " + WiFi.localIP().toString() + "\n";
    info += "- RSSI: " + String(WiFi.RSSI()) + " dBm\n";
  }
  info += "- AP IP: " + WiFi.softAPIP().toString() + "\n\n";
  
  info += "MQTT:\n";
  info += "- Enabled: " + String(mqtt_enable ? "Yes" : "No") + "\n";
  if (mqtt_enable) {
    info += "- Host: " + mqtt_host + ":" + String(mqtt_port) + "\n";
    info += "- Connected: " + String(mqtt.connected() ? "Yes" : "No") + "\n";
    info += "- Username: " + (mqtt_user.length() ? mqtt_user : "(anonymous)") + "\n";
    info += "- Topics:\n";
    info += "  * State: " + topicState() + "\n";
    info += "  * Command: " + topicCmd() + "\n";
    info += "  * LWT: " + topicLWT() + "\n";
  }
  info += "\n";
  
  info += "Outputs:\n";
  info += "- OUT1 (GPIO2): " + String(stateOut1 ? "ON" : "OFF") + "\n";
  info += "- OUT2 (GPIO5): " + String(stateOut2 ? "ON" : "OFF") + "\n";
  
  time_t now;
  time(&now);
  if (now > 1700000000) {
    info += "\nTime: " + String(ctime(&now));
  }
  
  server.send(200, "text/plain", info);
}

// ---------- Web & OTA Setup ----------
void setupAP(){
  WiFi.mode(WIFI_AP_STA);
  bool apStarted = WiFi.softAP("Scooter-Setup", "12345678");
  if (apStarted) {
    Serial.printf("✅ AP started: Scooter-Setup (password: 12345678)\n");
    Serial.printf("   AP IP: %s\n", WiFi.softAPIP().toString().c_str());
  } else {
    Serial.println("❌ Failed to start AP");
  }
}

void setupWeb(){
  // Main pages
  server.on("/", handleRoot);
  server.on("/wifi", handleWiFi);
  server.on("/saveMqtt", handleSaveMqtt);
  
  // API endpoints
  server.on("/api/state", handleAPIState);
  server.on("/api/set", handleAPISet);
  server.on("/debug", handleDebugInfo);
  
  // Legacy endpoints (backward compatibility)
  server.on("/out1", handleLegacyOut1);
  server.on("/out2", handleLegacyOut2);
  
  // 404 handler
  server.onNotFound([](){
    String message = "404 - Path not found\n\n";
    message += "Available endpoints:\n";
    message += "- /           (Main interface)\n";
    message += "- /api/state  (JSON status)\n";
    message += "- /api/set    (Control outputs)\n";
    message += "- /debug      (Debug info)\n";
    server.send(404, "text/plain", message);
  });
  
  server.begin();
  Serial.println("✅ HTTP server started on port 80");
}

void setupOTA(){
  if (MDNS.begin("scooter")){
    Serial.println("✅ mDNS responder started: http://scooter.local");
    // Add service to mDNS
    MDNS.addService("http", "tcp", 80);
  } else {
    Serial.println("⚠️ mDNS setup failed");
  }
  
  ArduinoOTA.setHostname("scooter");
  ArduinoOTA.setPassword("scooter123"); // Set OTA password for security
  
  ArduinoOTA.onStart([]() {
    String type = (ArduinoOTA.getCommand() == U_FLASH) ? "sketch" : "filesystem";
    Serial.println("🔄 OTA Update started: " + type);
    mqtt.disconnect(); // Disconnect MQTT during update
  });
  
  ArduinoOTA.onEnd([]() {
    Serial.println("\n✅ OTA Update completed");
  });
  
  ArduinoOTA.onProgress([](unsigned int progress, unsigned int total) {
    Serial.printf("OTA Progress: %u%%\r", (progress / (total / 100)));
  });
  
  ArduinoOTA.onError([](ota_error_t error) {
    Serial.printf("❌ OTA Error[%u]: ", error);
    if (error == OTA_AUTH_ERROR) Serial.println("Auth Failed");
    else if (error == OTA_BEGIN_ERROR) Serial.println("Begin Failed");
    else if (error == OTA_CONNECT_ERROR) Serial.println("Connect Failed");
    else if (error == OTA_RECEIVE_ERROR) Serial.println("Receive Failed");
    else if (error == OTA_END_ERROR) Serial.println("End Failed");
  });
  
  ArduinoOTA.begin();
  Serial.println("✅ OTA ready");
}

// ---------- Status monitoring ----------
void printSystemStatus() {
  static unsigned long lastStatusPrint = 0;
  if (millis() - lastStatusPrint > 30000) { // Every 30 seconds
    lastStatusPrint = millis();
    
    Serial.println("\n📊 === System Status ===");
    Serial.printf("⏱️  Uptime: %lu seconds\n", millis()/1000);
    Serial.printf("💾 Free Heap: %u bytes\n", ESP.getFreeHeap());
    Serial.printf("📶 WiFi: %s", WiFi.status()==WL_CONNECTED ? "Connected" : "Disconnected");
    if (WiFi.status()==WL_CONNECTED) {
      Serial.printf(" (%s, %d dBm)", WiFi.localIP().toString().c_str(), WiFi.RSSI());
    }
    Serial.println();
    Serial.printf("📡 MQTT: %s", mqtt_enable ? (mqtt.connected() ? "Connected" : "Enabled but disconnected") : "Disabled");
    Serial.println();
    Serial.printf("🔌 Outputs: OUT1=%s, OUT2=%s\n", stateOut1?"ON":"OFF", stateOut2?"ON":"OFF");
    Serial.println("========================\n");
  }
}

// ---------- Main Setup & Loop ----------
void setup(){
  Serial.begin(115200); 
  delay(1000);
  
  Serial.println("\n🚀 ESP32 Scooter Controller Starting...");
  Serial.println("========================================");
  
  chipIdStr = getChipId();
  Serial.printf("🆔 Chip ID: %s\n", chipIdStr.c_str());

  // Configure GPIO
  pinMode(OUT1, OUTPUT);
  pinMode(OUT2, OUTPUT);
  pinMode(IN_BTN, INPUT_PULLUP);
  applyOutputs();
  Serial.println("✅ GPIO configured");

  // Load settings
  loadWiFi();
  loadMQTT();
  Serial.println("✅ Settings loaded from flash");

  // Setup networking
  setupAP();
  connectSTAIfSaved();
  
  // Setup services
  setupWeb();
  setupOTA();
  
  Serial.println("🎉 Setup completed!");
  Serial.println("========================================");
  Serial.printf("🌐 Web Interface: http://%s or http://scooter.local\n", WiFi.localIP().toString().c_str());
  Serial.printf("📡 AP: Scooter-Setup (192.168.4.1)\n");
  if (mqtt_enable && mqtt_host.length() > 0) {
    Serial.printf("📨 MQTT: %s:%d\n", mqtt_host.c_str(), mqtt_port);
  }
  Serial.println("========================================\n");
}

void loop(){
  // Handle web requests
  server.handleClient();
  
  // Handle OTA updates
  ArduinoOTA.handle();

  // Handle MQTT
  if (mqtt_enable && WiFi.status() == WL_CONNECTED){
    if (!mqtt.connected()) {
      mqttConnectIfNeeded();
    } else {
      mqtt.loop();
    }
  }

  // Handle physical button (pulse OUT2 for 200ms when pressed)
  static bool pulsing = false; 
  static unsigned long pulseStartTime = 0;
  
  if (digitalRead(IN_BTN) == LOW && !pulsing) { 
    pulsing = true; 
    pulseStartTime = millis(); 
    digitalWrite(OUT2, HIGH);
    Serial.println("🔘 Button pressed - pulsing OUT2");
  }
  
  if (pulsing && millis() - pulseStartTime > 200) { 
    digitalWrite(OUT2, LOW); 
    pulsing = false; 
  }

  // Periodic status monitoring
  printSystemStatus();
  
  // Small delay to prevent watchdog issues
  delay(10);
}