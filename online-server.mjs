/**
 * Standalone Zero-Dependency WebSocket Relay Server for Desktop Cat Companion Online Mode.
 * Ready for free deployment on Render.com, Railway, Fly.io, or any Node.js v18+ host.
 * Run locally: `node server/online-server.mjs`
 * Default port: 47890 (override automatically with process.env.PORT).
 */
import crypto from 'node:crypto';
import http from 'node:http';
import os from 'node:os';

const PORT = Number(process.env.PORT || 47890);
const MAX_PEERS_PER_ROOM = 8;
const WS_MAGIC = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';

const clients = new Map();
const rooms = new Map();
const roomMeta = new Map();

function encodeWsText(text) {
  const payload = Buffer.from(text, 'utf8');
  const len = payload.length;
  let header;
  if (len < 126) {
    header = Buffer.from([0x81, len]);
  } else if (len < 65536) {
    header = Buffer.alloc(4);
    header[0] = 0x81;
    header[1] = 126;
    header.writeUInt16BE(len, 2);
  } else {
    header = Buffer.alloc(10);
    header[0] = 0x81;
    header[1] = 127;
    header.writeBigUInt64BE(BigInt(len), 2);
  }
  return Buffer.concat([header, payload]);
}

function broadcast(roomCode, obj, excludeId) {
  const members = rooms.get(roomCode);
  if (!members) return;
  const frame = encodeWsText(JSON.stringify(obj));
  for (const m of members) {
    if (excludeId && m.id === excludeId) continue;
    if (!m.socket.destroyed) {
      try {
        m.socket.write(frame);
      } catch {
        // ignore broken pipe
      }
    }
  }
}

const server = http.createServer((req, res) => {
  if (req.url === '/health') {
    res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
    res.end(JSON.stringify({ ok: true, rooms: rooms.size, clients: clients.size }));
    return;
  }
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('Desktop Cat Companion Online Relay Server OK\n');
});

server.on('upgrade', (req, socket) => {
  const key = req.headers['sec-websocket-key'];
  if (!key || Array.isArray(key)) return socket.destroy();
  const accept = crypto.createHash('sha1').update(key + WS_MAGIC).digest('base64');
  socket.write(
    [
      'HTTP/1.1 101 Switching Protocols',
      'Upgrade: websocket',
      'Connection: Upgrade',
      `Sec-WebSocket-Accept: ${accept}`,
      '',
      '',
    ].join('\r\n')
  );

  const client = {
    id: crypto.randomBytes(4).toString('hex'),
    socket,
    roomCode: null,
    state: null,
    lastChatAt: 0,
    lastSeenAt: Date.now(),
    buf: Buffer.alloc(0),
  };
  clients.set(client.id, client);

  socket.on('data', (chunk) => {
    client.buf = Buffer.concat([client.buf, chunk]);
    let offset = 0;
    while (offset + 2 <= client.buf.length) {
      const opcode = client.buf[offset] & 0x0f;
      const masked = (client.buf[offset + 1] & 0x80) !== 0;
      let len = client.buf[offset + 1] & 0x7f;
      let hLen = 2;
      if (len === 126) {
        if (offset + 4 > client.buf.length) break;
        len = client.buf.readUInt16BE(offset + 2);
        hLen = 4;
      } else if (len === 127) {
        if (offset + 10 > client.buf.length) break;
        const bigLen = client.buf.readBigUInt64BE(offset + 2);
        if (bigLen > BigInt(1024 * 64)) return socket.end();
        len = Number(bigLen);
        hLen = 10;
      }
      const mLen = masked ? 4 : 0;
      if (offset + hLen + mLen + len > client.buf.length) break;
      const payload = Buffer.from(client.buf.subarray(offset + hLen + mLen, offset + hLen + mLen + len));
      if (masked) {
        for (let i = 0; i < payload.length; i++) payload[i] ^= client.buf[offset + hLen + (i % 4)];
      }
      offset += hLen + mLen + len;
      if (opcode === 0x8) {
        try {
          socket.write(Buffer.from([0x88, 0x00]));
        } catch {
          // ignore
        }
        return socket.end();
      }
      if (opcode === 0x9) {
        try {
          socket.write(Buffer.concat([Buffer.from([0x8a, payload.length]), payload]));
        } catch {
          // ignore
        }
        continue;
      }
      if (opcode === 0x1) handleMsg(client, payload.toString('utf8'));
    }
    client.buf = client.buf.subarray(offset);
  });

  const cleanup = () => {
    if (!clients.has(client.id)) return;
    clients.delete(client.id);
    if (client.roomCode && rooms.has(client.roomCode)) {
      const code = client.roomCode;
      const set = rooms.get(code);
      set.delete(client);
      broadcast(code, { type: 'peer_left', peerId: client.id });
      if (set.size === 0) {
        rooms.delete(code);
        roomMeta.delete(code);
      } else {
        const meta = roomMeta.get(code);
        if (meta && meta.hostId === client.id) {
          const nextHost = set.values().next().value;
          if (nextHost) {
            meta.hostId = nextHost.id;
            broadcast(code, { type: 'room_settings', hostId: meta.hostId, roomRenderMode: meta.renderMode });
          }
        }
      }
    }
  };
  socket.on('close', cleanup);
  socket.on('error', cleanup);
});

function handleMsg(client, raw) {
  client.lastSeenAt = Date.now();
  let msg;
  try {
    msg = JSON.parse(raw);
  } catch {
    return;
  }
  if (msg.type === 'join_room') {
    const code = String(msg.roomCode || 'WIFI01').toUpperCase().replace(/[^A-Z0-9]/g, '').slice(0, 8) || 'WIFI01';
    if (client.roomCode && client.roomCode !== code) {
      const prev = rooms.get(client.roomCode);
      if (prev) {
        prev.delete(client);
        broadcast(client.roomCode, { type: 'peer_left', peerId: client.id });
      }
    }
    let set = rooms.get(code);
    if (!set) {
      set = new Set();
      rooms.set(code, set);
    }
    if (!set.has(client) && set.size >= MAX_PEERS_PER_ROOM) {
      client.socket.write(encodeWsText(JSON.stringify({ type: 'error', message: `Room full (max ${MAX_PEERS_PER_ROOM}).` })));
      return;
    }
    const requestedMode = msg.roomRenderMode === '3d' ? '3d' : '2d';
    let meta = roomMeta.get(code);
    if (!meta || set.size === 0) {
      meta = { hostId: client.id, renderMode: requestedMode };
      roomMeta.set(code, meta);
    }
    client.roomCode = code;
    client.state = {
      id: client.id,
      displayName: String(msg.displayName || 'Pet').slice(0, 18),
      species: msg.species || 'cat',
      skin: msg.skin || 'default',
      personality: msg.personality || 'feisty',
      xNorm: typeof msg.xNorm === 'number' ? msg.xNorm : 0.5,
      yNorm: typeof msg.yNorm === 'number' ? msg.yNorm : 0.9,
      direction: msg.direction === 'left' ? 'left' : 'right',
      state: msg.state || 'IDLE',
      animation: msg.animation || 'idle',
    };
    set.add(client);
    const peers = Array.from(set).filter((m) => m.id !== client.id).map((m) => m.state);
    client.socket.write(
      encodeWsText(
        JSON.stringify({
          type: 'room_snapshot',
          selfId: client.id,
          roomCode: code,
          hostId: meta.hostId,
          isHost: meta.hostId === client.id,
          roomRenderMode: meta.renderMode,
          peers,
        })
      )
    );
    broadcast(code, { type: 'peer_joined', peer: client.state }, client.id);
    return;
  }
  if (!client.roomCode || !client.state) return;
  if (msg.type === 'set_room_mode') {
    const meta = roomMeta.get(client.roomCode);
    if (!meta || meta.hostId !== client.id) return;
    meta.renderMode = msg.renderMode === '3d' ? '3d' : '2d';
    broadcast(client.roomCode, { type: 'room_settings', hostId: meta.hostId, roomRenderMode: meta.renderMode });
  } else if (msg.type === 'state_update') {
    Object.assign(client.state, {
      xNorm: typeof msg.xNorm === 'number' ? msg.xNorm : client.state.xNorm,
      yNorm: typeof msg.yNorm === 'number' ? msg.yNorm : client.state.yNorm,
      direction: msg.direction === 'left' ? 'left' : 'right',
      state: msg.state || client.state.state,
      animation: msg.animation || client.state.animation,
      species: msg.species || client.state.species,
      skin: msg.skin || client.state.skin,
      displayName: typeof msg.displayName === 'string' ? msg.displayName.slice(0, 18) : client.state.displayName,
      bubbleText:
        msg.bubbleText === null
          ? null
          : typeof msg.bubbleText === 'string'
            ? msg.bubbleText.slice(0, 90)
            : client.state.bubbleText,
      isDragging: typeof msg.isDragging === 'boolean' ? msg.isDragging : client.state.isDragging,
      isStunned: typeof msg.isStunned === 'boolean' ? msg.isStunned : client.state.isStunned,
      feedPhase:
        msg.feedPhase === 'none' || msg.feedPhase === 'eating' || msg.feedPhase === 'burp'
          ? msg.feedPhase
          : client.state.feedPhase,
    });
    broadcast(client.roomCode, { type: 'peer_state', peer: client.state }, client.id);
  } else if (msg.type === 'action') {
    broadcast(client.roomCode, { type: 'peer_action', peerId: client.id, kind: msg.kind, bubble: msg.bubble }, client.id);
  } else if (msg.type === 'chat') {
    const now = Date.now();
    if (now - client.lastChatAt < 800) return;
    const text = String(msg.text || '').trim().slice(0, 120);
    if (!text) return;
    client.lastChatAt = now;
    broadcast(client.roomCode, { type: 'peer_chat', peerId: client.id, displayName: client.state.displayName, text, timestamp: now });
  }
}

setInterval(() => {
  const now = Date.now();
  for (const c of Array.from(clients.values())) {
    if (now - c.lastSeenAt > 10_000) {
      try {
        c.socket.destroy();
      } catch {
        // ignore
      }
      clients.delete(c.id);
      if (c.roomCode && rooms.has(c.roomCode)) {
        const set = rooms.get(c.roomCode);
        set.delete(c);
        broadcast(c.roomCode, { type: 'peer_left', peerId: c.id });
        if (set.size === 0) {
          rooms.delete(c.roomCode);
          roomMeta.delete(c.roomCode);
        }
      }
    }
  }
}, 5000);

server.listen(PORT, '0.0.0.0', () => {
  console.log(`Desktop Cat Companion Online Relay Server listening on port ${PORT}`);
  for (const list of Object.values(os.networkInterfaces())) {
    for (const info of list || []) {
      if (info.family === 'IPv4' && !info.internal) {
        console.log(`  LAN URL: ws://${info.address}:${PORT}`);
      }
    }
  }
});
