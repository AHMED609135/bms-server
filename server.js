const express = require('express');
const http = require('http');
const WebSocket = require('ws');
const cors = require('cors');
const aedes = require('aedes')();

const app = express();
app.use(cors());
app.use(express.json());

const server = http.createServer(app);

// ===== STATE =====
let latestBmsData = {
  timestamp: null,
  points: {},
  alarms: [],
  status: 'offline'
};

const mobileClients = new Set();

// ===== BROADCAST TO MOBILE =====
function broadcast(data) {
  const msg = JSON.stringify(data);
  mobileClients.forEach(ws => {
    if (ws.readyState === WebSocket.OPEN) ws.send(msg);
  });
}

// ===== WEBSOCKET ROUTING =====
// Two separate WS servers (noServer mode) - route by path
const mobileWss = new WebSocket.Server({ noServer: true });
const mqttWss   = new WebSocket.Server({ noServer: true });

server.on('upgrade', (request, socket, head) => {
  const url      = new URL(request.url, 'http://localhost');
  const pathname = url.pathname;

  if (pathname === '/mqtt') {
    // NIAGARA MQTT over WebSocket
    mqttWss.handleUpgrade(request, socket, head, (ws) => {
      console.log('[MQTT] Niagara client connecting via WS-MQTT');
      const duplex = WebSocket.createWebSocketStream(ws);
      aedes.handle(duplex);
    });
  } else {
    // MOBILE or legacy WORKSTATION WebSocket
    mobileWss.handleUpgrade(request, socket, head, (ws) => {
      mobileWss.emit('connection', ws, request);
    });
  }
});

// ===== MOBILE WEBSOCKET HANDLER =====
mobileWss.on('connection', (ws, req) => {
  const url        = new URL(req.url, 'http://localhost');
  const clientType = url.searchParams.get('type') || 'mobile';

  if (clientType === 'mobile') {
    mobileClients.add(ws);
    console.log(`[WS] Mobile connected. Total: ${mobileClients.size}`);

    // Send current state immediately
    ws.send(JSON.stringify({
      type:      'init',
      status:    latestBmsData.status,
      points:    latestBmsData.points,
      alarms:    latestBmsData.alarms,
      timestamp: latestBmsData.timestamp
    }));

    ws.on('message', (raw) => {
      try {
        const data = JSON.parse(raw.toString());
        if (data.type === 'ping') ws.send(JSON.stringify({ type: 'pong' }));
      } catch (e) {}
    });

    ws.on('close', () => {
      mobileClients.delete(ws);
      console.log(`[WS] Mobile disconnected. Total: ${mobileClients.size}`);
    });

  } else if (clientType === 'workstation') {
    // Legacy Python connector support (kept for compatibility)
    console.log('[WS] Legacy workstation connector connected');
    latestBmsData.status = 'online';
    broadcast({ type: 'status', status: 'online' });

    ws.on('message', (raw) => {
      try {
        const data = JSON.parse(raw.toString());
        if (data.type === 'points') {
          latestBmsData.points    = { ...latestBmsData.points, ...data.points };
          latestBmsData.timestamp = new Date().toISOString();
          latestBmsData.status    = 'online';
          broadcast({ type: 'points', points: latestBmsData.points, timestamp: latestBmsData.timestamp });
        }
        if (data.type === 'clear') {
          // Page navigation — clear old points
          latestBmsData.points = {};
          broadcast({ type: 'points', points: {}, timestamp: new Date().toISOString() });
          console.log('[WS] Points cleared (page navigation)');
        }
        if (data.type === 'alarms') {
          latestBmsData.alarms = data.alarms;
          broadcast({ type: 'alarms', alarms: data.alarms });
        }
        if (data.type === 'ping') {
          // Keep status online while workstation pings
          latestBmsData.status = 'online';
          ws.send(JSON.stringify({ type: 'pong' }));
        }
      } catch (e) {}
    });

    ws.on('close', () => {
      latestBmsData.status = 'offline';
      broadcast({ type: 'status', status: 'offline' });
      console.log('[WS] Legacy workstation disconnected');
    });
  }
});

// ===== MQTT BROKER EVENTS (Niagara) =====
aedes.on('client', (client) => {
  console.log(`[MQTT] Niagara connected: ${client.id}`);
  latestBmsData.status = 'online';
  broadcast({ type: 'status', status: 'online' });
});

aedes.on('clientDisconnect', (client) => {
  console.log(`[MQTT] Niagara disconnected: ${client.id}`);
  if (aedes.connectedClients === 0) {
    latestBmsData.status = 'offline';
    broadcast({ type: 'status', status: 'offline' });
  }
});

aedes.on('publish', (packet, client) => {
  if (!client) return; // ignore internal/broker messages

  const topic      = packet.topic;
  const payloadStr = packet.payload.toString();

  console.log(`[MQTT] Topic: ${topic} | Payload: ${payloadStr.substring(0, 120)}`);

  try {
    const payload = JSON.parse(payloadStr);

    // ── Bulk data: topic = "bms/data"  payload = { points:{}, alarms:[] }
    if (topic === 'bms/data' || topic === 'niagara/data') {
      if (payload.points) {
        latestBmsData.points    = { ...latestBmsData.points, ...payload.points };
        latestBmsData.timestamp = new Date().toISOString();
        broadcast({ type: 'points', points: latestBmsData.points, timestamp: latestBmsData.timestamp });
      }
      if (payload.alarms) {
        latestBmsData.alarms = payload.alarms;
        broadcast({ type: 'alarms', alarms: payload.alarms });
      }
      return;
    }

    // ── Single point: topic = "bms/points/ZoneTemp" payload = { value:23.5 }
    if (topic.startsWith('bms/points/') || topic.startsWith('niagara/points/')) {
      const parts     = topic.split('/');
      const pointName = parts.slice(2).join('_');
      latestBmsData.points[pointName] = {
        value:     payload.value !== undefined ? payload.value : payload,
        timestamp: payload.timestamp || new Date().toISOString(),
        status:    payload.status || 'ok'
      };
      latestBmsData.timestamp = new Date().toISOString();
      latestBmsData.status    = 'online';
      broadcast({ type: 'points', points: latestBmsData.points, timestamp: latestBmsData.timestamp });
      return;
    }

    // ── Alarms: topic = "bms/alarms"  payload = [{...}]
    if (topic === 'bms/alarms' || topic === 'niagara/alarms') {
      const alarms = Array.isArray(payload) ? payload : [payload];
      latestBmsData.alarms = alarms;
      broadcast({ type: 'alarms', alarms });
      return;
    }

    // ── Any other topic: treat as a single point named after the topic
    const pointName = topic.replace(/\//g, '_');
    latestBmsData.points[pointName] = {
      value:     payload.value !== undefined ? payload.value : payloadStr,
      timestamp: new Date().toISOString()
    };
    latestBmsData.timestamp = new Date().toISOString();
    broadcast({ type: 'points', points: latestBmsData.points, timestamp: latestBmsData.timestamp });

  } catch (e) {
    // Payload is plain text (not JSON)
    const pointName = topic.replace(/\//g, '_');
    latestBmsData.points[pointName] = { value: payloadStr, timestamp: new Date().toISOString() };
    latestBmsData.timestamp = new Date().toISOString();
    broadcast({ type: 'points', points: latestBmsData.points, timestamp: latestBmsData.timestamp });
  }
});

aedes.on('subscribe', (subscriptions, client) => {
  console.log(`[MQTT] ${client.id} subscribed to: ${subscriptions.map(s => s.topic).join(', ')}`);
});

// ===== REST API =====
app.get('/', (req, res) => {
  res.json({
    name:            'BMS Server v2.0 — MQTT + WebSocket',
    status:          latestBmsData.status,
    mobileClients:   mobileClients.size,
    niagaraClients:  aedes.connectedClients,
    timestamp:       new Date().toISOString(),
    endpoints: {
      mobile_ws:    'wss://YOUR-SERVER/?type=mobile',
      niagara_mqtt: 'wss://YOUR-SERVER/mqtt  (MQTT over WebSocket)',
      mqtt_topics: {
        single_point: 'bms/points/<PointName>',
        bulk_data:    'bms/data',
        alarms:       'bms/alarms'
      }
    }
  });
});

app.get('/api/data',   (req, res) => res.json(latestBmsData));
app.get('/api/health', (req, res) => res.json({ ok: true, uptime: process.uptime() }));

// ===== START =====
const PORT = process.env.PORT || 3001;
server.listen(PORT, () => {
  console.log(`\n================================================`);
  console.log(`  BMS Server v2.0`);
  console.log(`  Port        : ${PORT}`);
  console.log(`  Mobile WS   : wss://server/?type=mobile`);
  console.log(`  Niagara MQTT: wss://server/mqtt`);
  console.log(`================================================\n`);
});
