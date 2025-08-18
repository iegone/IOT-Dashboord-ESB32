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
void connectSTAIfSaved(){
  if (ssid_saved.length()){
    Serial.printf("Connecting to '%s' ...\n", ssid_saved.c_str());
    WiFi.begin(ssid_saved.c_str(), pass_saved.c_str());
    unsigned long t0 = millis();
    while (WiFi.status()!=WL_CONNECTED && millis()-t0<10000){
      delay(200);
      Serial.print(".");
    }
    Serial.println();
    if (WiFi.status()==WL_CONNECTED){
      Serial.print("Connected, IP: "); Serial.println(WiFi.localIP());
      
      configTzTime("UTC0", "time.cloudflare.com", "pool.ntp.org", "time.nist.gov");
      time_t now = 0;
      for (int i = 0; i < 60; ++i) { delay(250); time(&now); if (now > 1700000000) break; }
      if (now > 1700000000) Serial.println("Time synced ✅");
      else Serial.println("Time sync timed out ⚠️");

      wifiClient.setCACert(HIVEMQ_CA_PEM);  // سلسلة شهادات HiveMQ
    } else {
      Serial.println("Failed to connect (STA).");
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
  payload += "\"reason\":\""; payload += reason; payload += "\"";
  payload += "}";
  mqtt.publish(topicState().c_str(), payload.c_str(), true);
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
  if (changed){ applyOutputs(); publishState("cmd"); }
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
  if (changed){ applyOutputs(); publishState("json"); }
}
void mqttCallback(char* topic, byte* payload, unsigned int len){
  String msg; msg.reserve(len+1);
  for (unsigned int i=0;i<len;i++) msg += (char)payload[i];
  msg.trim();
  Serial.printf("MQTT <- [%s] %s\n", topic, msg.c_str());

  if (msg.length() && msg[0]=='{') handleCmdJSON(msg);
  else handleCmdKV(msg);
}

// ---------- MQTT connect w/ backoff ----------
unsigned long lastMqttAttempt = 0;
uint8_t backoff = 1;

void mqttConnectIfNeeded(bool force=false){
  if (!mqtt_enable) return;
  if (mqtt.connected() && !force) return;
  unsigned long now = millis();
  if (!force && (now - lastMqttAttempt < (unsigned long)(backoff*1000))) return;
  lastMqttAttempt = now;

  mqtt.setServer(mqtt_host.c_str(), mqtt_port);
  mqtt.setCallback(mqttCallback);

  String clientId = "ESP32-" + chipIdStr;

  bool ok=false;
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
    Serial.println("MQTT connected");
    backoff = 1;
    if (mqtt_lwt) mqtt.publish(topicLWT().c_str(), "online", true);
    mqtt.subscribe(topicCmd().c_str(), 1);
    publishState("boot");
  } else {
    Serial.printf("MQTT connect failed, rc=%d\n", mqtt.state());
    if (backoff < 30) backoff *= 2; // up to 30s
  }
}

// ---------- HTML helpers ----------
String htmlHeader(){
  return F(
    "<!doctype html><html><head>"
    "<meta name='viewport' content='width=device-width,initial-scale=1'/>"
    "<meta charset='utf-8'/>"
    "<title>ESP32 Scooter</title>"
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
  html += F("<div class='card'><h3>Wi-Fi</h3>");
  html += F("<div class='row'><div class='muted'>Mode</div><div class='badge warn'>AP+STA</div></div>");
  if (WiFi.status()==WL_CONNECTED){
    html += F("<div class='row'><div>Connected to <b>");
    html += ssid_saved;
    html += F("</b></div><div class='badge ok'>Online</div></div>");

    html += F("<div class='row'><div>IP (STA)</div><div><span id='ip' class='copy' onclick='copyIP()'>");
    html += WiFi.localIP().toString();
    html += F("</span></div></div>");
  } else {
    html += F("<div class='row'><div>STA Status</div><div class='badge warn'>Not connected</div></div>");
  }

  html += F("<div class='row'><div>AP IP</div><div>");
  html += WiFi.softAPIP().toString();
  html += F("</div></div>");

  html += F("<hr style='border-color:#1c2740'><div class='muted'>Wi-Fi Setup</div>");
  html += F("<form action='/wifi' method='get' class='row' style='flex-wrap:wrap;gap:10px'>");
  html += F("<input name='ssid' type='text' placeholder='SSID' value='");
  html += ssid_saved;
  html += F("'/><input name='pass' type='password' placeholder='Password' value=''/>");
  html += F("<button type='submit'>Save & Connect</button></form>");
  html += F("<div class='muted'>mDNS: <a href='http://scooter.local'>http://scooter.local</a></div>");
  html += F("</div>"); // end WiFi card

  // Outputs (toggles)
  html += F("<div class='card'><h3>Outputs</h3>");
  html += F("<div class='row'><div class='labels'><strong>OUT1</strong><span class='muted'>(GPIO2)</span></div>"
            "<div id='t1' class='toggle'><div class='knob'></div></div></div>");
  html += F("<div class='row'><div class='labels'><strong>OUT2</strong><span class='muted'>(GPIO5)</span></div>"
            "<div id='t2' class='toggle'><div class='knob'></div></div></div>");
  html += F("<div class='muted'>Tip: toggles sync instantly without reloading.</div></div>");

  // MQTT card
  html += F("<div class='card'><h3>MQTT</h3>");
  html += F("<form action='/saveMqtt' method='get' class='row' style='flex-direction:column;align-items:stretch'>");

  // enable checkbox
  html += F("<label><input type='checkbox' name='enable' value='1'");
  if (mqtt_enable) html += F(" checked");
  html += F("> Enable MQTT</label>");

  html += F("<div style='display:grid;grid-template-columns:1fr 1fr;gap:10px'>");

  // host
  html += F("<input name='host' type='text' placeholder='Broker host (e.g., your-domain.s1.eu.hivemq.cloud)' value='");
  html += mqtt_host;
  html += F("'/>");

  // port
  html += F("<input name='port' type='number' min='1' max='65535' placeholder='8883' value='");
  html += String(mqtt_port);
  html += F("'/>");

  // user
  html += F("<input name='user' type='text' placeholder='Username (optional)' value='");
  html += mqtt_user;
  html += F("'/>");

  // pass (ما بنرجعهوش من الذاكرة لأمان أكبر)
  html += F("<input name='pass' type='password' placeholder='Password (optional)' value=''/>");

  // base
  html += F("<input name='base' type='text' placeholder='Topic base (e.g., scooter)' value='");
  html += mqtt_base;
  html += F("'/>");

  html += F("</div>"); // end grid

  // clean & lwt
  html += F("<div style='display:flex;gap:16px;align-items:center;margin-top:8px'>");

  html += F("<label><input type='checkbox' name='clean' value='1'");
  if (mqtt_clean) html += F(" checked");
  html += F("> Clean Session</label>");

  html += F("<label><input type='checkbox' name='lwt' value='1'");
  if (mqtt_lwt) html += F(" checked");
  html += F("> LWT</label>");

  html += F("<div class='muted'>Device ID: <code>");
  html += chipIdStr;
  html += F("</code></div></div>");

  // topics preview
  html += F("<div class='muted' style='margin-top:8px'>Cmd topic: <code>");
  html += mqtt_base + "/" + chipIdStr + "/cmd";
  html += F("</code> | State topic: <code>");
  html += mqtt_base + "/" + chipIdStr + "/state";
  html += F("</code></div>");

  html += F("<div class='row' style='margin-top:8px'><div></div><button type='submit'>Save MQTT</button></div>");
  html += F("</form></div>"); // end MQTT card

  html += htmlFooter();

  // Inject JS (toggles only)
  html.replace("</div></body></html>",
    F(
      "</div>"
      "<script>"
      "const t1=document.getElementById('t1');"
      "const t2=document.getElementById('t2');"
      "function applyStates(s){"
      " if(s.out1)t1.classList.add('on'); else t1.classList.remove('on');"
      " if(s.out2)t2.classList.add('on'); else t2.classList.remove('on');"
      "}"
      "async function fetchState(){"
      " try{const r=await fetch('/api/state'); const s=await r.json(); applyStates(s);}catch(e){}"
      "}"
      "async function setOut(out,val){"
      " try{await fetch(`/api/set?out=${out}&val=${val}`); fetchState();}catch(e){}"
      "}"
      "t1.addEventListener('click',()=>{const on=t1.classList.contains('on'); setOut(1,on?0:1)});"
      "t2.addEventListener('click',()=>{const on=t2.classList.contains('on'); setOut(2,on?0:1)});"
      "function copyIP(){const el=document.getElementById('ip'); if(!el) return; navigator.clipboard.writeText(el.textContent);} "
      "fetchState(); setInterval(fetchState, 2000);"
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
  json += "\"mqtt_connected\":"; json += (mqtt.connected() ? "true":"false");
  json += "}";
  server.send(200, "application/json", json);
}

void handleAPISet(){
  int out = server.hasArg("out") ? server.arg("out").toInt() : 0;
  int val = server.hasArg("val") ? server.arg("val").toInt() : -1;
  bool ok=false;
  if (out==1 && (val==0 || val==1)){ stateOut1 = (val==1); ok=true; }
  if (out==2 && (val==0 || val==1)){ stateOut2 = (val==1); ok=true; }
  if (ok){
    applyOutputs();
    publishState("ui");
    handleAPIState();
  } else {
    server.send(400, "application/json", "{\"error\":\"bad params\"}");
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
  mqtt_pass   = server.arg("pass");
  mqtt_base   = server.arg("base").length() ? server.arg("base") : "scooter";
  mqtt_clean  = server.hasArg("clean");
  mqtt_lwt    = server.hasArg("lwt");
  saveMQTT();

  if (mqtt_enable && WiFi.status()==WL_CONNECTED){
    mqtt.disconnect();
    delay(100);
    mqttConnectIfNeeded(true);
  } else {
    mqtt.disconnect();
  }

  server.sendHeader("Location", "/");
  server.send(303);
}

// ---------- Web & OTA ----------
void setupAP(){
  WiFi.mode(WIFI_AP_STA);
  WiFi.softAP("Scooter-Setup", "12345678");
  Serial.print("AP IP: "); Serial.println(WiFi.softAPIP());
}
void setupWeb(){
  server.on("/", handleRoot);
  server.on("/wifi", handleWiFi);
  server.on("/api/state", handleAPIState);
  server.on("/api/set", handleAPISet);
  server.on("/saveMqtt", handleSaveMqtt);
  server.on("/out1", [](){
    if (server.hasArg("set")){ stateOut1 = server.arg("set")=="1"; applyOutputs(); publishState("legacy"); }
    server.sendHeader("Location", "/"); server.send(303);
  });
  server.on("/out2", [](){
    if (server.hasArg("set")){ stateOut2 = server.arg("set")=="1"; applyOutputs(); publishState("legacy"); }
    server.sendHeader("Location", "/"); server.send(303);
  });
  server.begin();
  Serial.println("HTTP server started");
}
void setupOTA(){
  if (MDNS.begin("scooter")){
    Serial.println("mDNS OK: http://scooter.local");
  }
  ArduinoOTA.setHostname("scooter");
  ArduinoOTA.begin();
}

// ---------- Setup/Loop ----------
void setup(){
  Serial.begin(115200); delay(200);
  chipIdStr = getChipId();

  pinMode(OUT1, OUTPUT);
  pinMode(OUT2, OUTPUT);
  pinMode(IN_BTN, INPUT_PULLUP);
  applyOutputs();

  loadWiFi();
  loadMQTT();
  setupAP();
  connectSTAIfSaved();
  setupWeb();
  setupOTA();
}

void loop(){
  server.handleClient();
  ArduinoOTA.handle();

  if (mqtt_enable){
    if (!mqtt.connected()) mqttConnectIfNeeded();
    else mqtt.loop();
  }

  static bool pulsing=false; static unsigned long t=0;
  if (digitalRead(IN_BTN)==LOW && !pulsing){ pulsing=true; t=millis(); digitalWrite(OUT2, HIGH); }
  if (pulsing && millis()-t>200){ digitalWrite(OUT2, LOW); pulsing=false; }
}
