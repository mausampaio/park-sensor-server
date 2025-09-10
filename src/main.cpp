#include <Arduino.h>
#include <WiFi.h>
#include <vector>

#define WIFI_SSID     "Wokwi-GUEST"
#define WIFI_PASSWORD ""
#define WIFI_CHANNEL  6

enum : uint8_t { GROUP_REAR = 0, GROUP_FRONT = 1 };

// ===== payload compartilhado com o sender =====
typedef struct {
  uint32_t seq;
  uint32_t millis_ts;
  int16_t  cm[4];      // -1 = timeout
  uint8_t  group;      // <- NOVO: 0=rear, 1=front
  uint8_t  _pad;    // alinhamento (mantém múltiplo de 4)
  uint32_t sender_id;  // <- NOVO: opcional (ex.: últimos 4 bytes do MAC)
} Msg;

static Msg lastRear, lastFront, lastPkt;
static bool     hasPkt = false;

// ===== HTTP/SSE =====
WiFiServer server(80);
std::vector<WiFiClient> sseClients;
uint32_t lastKeepAliveMs = 0;

// ---- helpers SSE ----
static void sendSSETo(WiFiClient &c, const Msg& pkt) {
  // Formata um JSON compacto. Ex.: {"seq":12,"age":37,"cm":[12,34,-1,88]}
  const char* side = pkt.group == GROUP_FRONT ? "front":"rear";
  char line[192];
  unsigned long age = millis() - pkt.millis_ts;
  int n = snprintf(
    line, sizeof(line),
    "data: {\"seq\":%lu,\"side\":\"%s\",\"age\":%lu,\"cm\":[%d,%d,%d,%d]}\n\n",
    (unsigned long)pkt.seq, side, age,
    pkt.cm[0], pkt.cm[1], pkt.cm[2], pkt.cm[3]
  );
  if (n > 0) {
    // se write falhar (0), o cliente provavelmente caiu
    if (c.write((const uint8_t*)line, n) == 0) {
      c.stop();
    }
  }
}

static void broadcastSSE(const Msg& pkt) {
  if (pkt.group == GROUP_REAR) {
    lastRear = pkt;
  } else {
    lastFront = pkt;
  }

  for (size_t i = 0; i < sseClients.size(); ) {
    if (!sseClients[i].connected()) {
      sseClients[i].stop();
      sseClients.erase(sseClients.begin() + i);
      continue;
    }
    sendSSETo(sseClients[i], pkt);
    ++i;
  }
}

static void sendKeepAliveIfNeeded() {
  if (millis() - lastKeepAliveMs < 10000) return; // a cada ~10s
  lastKeepAliveMs = millis();
  const char* ka = ": keep-alive\n\n"; // comentário SSE
  for (size_t i = 0; i < sseClients.size(); ) {
    if (!sseClients[i].connected() || sseClients[i].write((const uint8_t*)ka, strlen(ka)) == 0) {
      sseClients[i].stop();
      sseClients.erase(sseClients.begin() + i);
      continue;
    }
    ++i;
  }
}

static void handleHTTP() {
  WiFiClient client = server.available();
  if (!client) return;

  // Aguarda dados do request
  uint32_t t0 = millis();
  while (client.connected() && !client.available() && (millis() - t0) < 1000) {
    delay(1);
  }
  if (!client.available()) { client.stop(); return; }

  String reqLine = client.readStringUntil('\r'); client.readStringUntil('\n');
  // Consumir cabeçalhos até linha em branco
  while (client.connected()) {
    String h = client.readStringUntil('\r'); client.readStringUntil('\n');
    if (h.length() == 0) break;
  }

  if (reqLine.startsWith("GET /stream")) {
    // Resposta SSE (conexão fica aberta)
    client.print(
      "HTTP/1.1 200 OK\r\n"
      "Content-Type: text/event-stream\r\n"
      "Cache-Control: no-cache\r\n"
      "Connection: keep-alive\r\n"
      "Access-Control-Allow-Origin: *\r\n"
      "\r\n"
    );
    // Opcional: envia um "hello" inicial
    client.print("retry: 2000\n");
    client.print(": connected\n\n");

    // Se já temos um pacote recente, manda logo o primeiro
    if (hasPkt) {
      sendSSETo(client, lastFront);
      sendSSETo(client, lastRear);
    }

    sseClients.push_back(client); // mantém conexão aberta na lista
  } else if (reqLine.startsWith("GET / ")) {
    // Página simples para teste rápido no browser
    client.print(
      "HTTP/1.1 200 OK\r\n"
      "Content-Type: text/html; charset=utf-8\r\n"
      "Connection: close\r\n\r\n"
      "<!doctype html><html><body>"
      "<h3>Receiver SSE</h3>"
      "<p>Abra <code>/stream</code> para o fluxo SSE.</p>"
      "<pre id=log></pre>"
      "<script>"
      "var es=new EventSource('/stream');"
      "es.onmessage=e=>{document.getElementById('log').textContent+=e.data+'\\n';};"
      "</script>"
      "</body></html>"
    );
    client.stop();
  } else {
    client.print("HTTP/1.1 404 Not Found\r\nConnection: close\r\n\r\n");
    client.stop();
  }
}

// =================== MODO WOKWI (UDP shim) ===================
#ifdef WOKWI
  #include <WiFiUdp.h>

  const IPAddress kLocalIP(10,13,37,3);
  const IPAddress kGateway(10,13,37,1);
  const IPAddress kMask(255,255,255,0);
  const uint16_t  kPort = 3333;

  WiFiUDP udp;
  static uint8_t buf[256];

  void setup() {
    Serial.begin(115200);

    WiFi.config(kLocalIP, kGateway, kMask);
    WiFi.mode(WIFI_STA);
    WiFi.begin(WIFI_SSID, WIFI_PASSWORD, WIFI_CHANNEL);
    while (WiFi.status() != WL_CONNECTED) { delay(50); }

    udp.begin(kPort);
    server.begin();

    Serial.printf("UDP receiver + SSE server. IP=%s, UDP=%u, HTTP=80\n",
                  WiFi.localIP().toString().c_str(), kPort);
    Serial.println("Abra http://localhost:8182/stream para receber os dados.");
  }

  void loop() {
    // recebe pacotes do sender (shim UDP)
    int p = udp.parsePacket();
    if (p > 0) {
      int n = udp.read(buf, min(p, (int)sizeof(buf)));
      if (n == (int)sizeof(Msg)) {
        memcpy(&lastPkt, buf, sizeof(Msg));
        hasPkt = true;
        // transmite via SSE para todos conectados
        broadcastSSE(lastPkt);
      } else {
        Serial.printf("UDP: pkt %d bytes (ignorado)\n", n);
      }
    }

    // atende conexões HTTP/SSE
    handleHTTP();
    sendKeepAliveIfNeeded();
    delay(2);
  }

// =================== MODO HARDWARE (ESP-NOW real) ===================
#else
  #include <esp_now.h>
  #include <esp_wifi.h>

  void onRecvNow(const uint8_t* mac, const uint8_t* incoming, int len) {
    if (len == (int)sizeof(Msg)) {
      memcpy(&lastPkt, incoming, sizeof(Msg));
      hasPkt = true;
      broadcastSSE(lastPkt); // envia aos clientes SSE conectados
    } else {
      Serial.printf("NOW: pkt %d bytes (ignorado)\n", len);
    }
  }

  void setup() {
    Serial.begin(115200);

    // Wi-Fi STA no canal do sender (ESP-NOW puro)
    WiFi.mode(WIFI_STA);
    esp_wifi_set_channel(WIFI_CHANNEL, WIFI_SECOND_CHAN_NONE);

    // Inicia ESP-NOW
    if (esp_now_init() != ESP_OK) {
      Serial.println("ESP-NOW init error");
      return;
    }
    esp_now_register_recv_cb(onRecvNow);

    // Inicia HTTP p/ SSE (sem IP não rola; aqui não estamos conectando em AP,
    // então, se quiser SSE no hardware real, conecte a um AP ANTES e remova a
    // linha esp_wifi_set_channel(...) ou use canal=0 no sender).
    // Para demo, vamos conectar num AP (opcional) só para abrir HTTP:
    // --> Se não quiser HTTP no hardware, comente o bloco abaixo.
    WiFi.begin(WIFI_SSID, WIFI_PASSWORD, WIFI_CHANNEL);
    uint32_t t0 = millis();
    while (WiFi.status() != WL_CONNECTED && (millis() - t0) < 5000) delay(50);

    if (WiFi.status() == WL_CONNECTED) {
      server.begin();
      Serial.printf("HTTP SSE em %s\n", WiFi.localIP().toString().c_str());
    } else {
      Serial.println("AVISO: sem IP (HTTP/SSE indisponível). Apenas ESP-NOW ativo.");
    }
  }

  void loop() {
    handleHTTP();
    sendKeepAliveIfNeeded();
    delay(2);
  }
#endif
