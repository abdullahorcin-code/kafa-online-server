/**
 * Kafa Sporları Online Sunucusu (Kafa Voleybolu + Kafa Basketbolu)
 * Sıfır harici bağımlılık — saf Node.js HTTP + RFC 6455 WebSocket sunucusu.
 * Hem yerel Wi-Fi'da (node server.js) hem de Render/Railway/Fly.io üzerinde doğrudan çalışır.
 */
const http = require('node:http');
const crypto = require('node:crypto');
const os = require('node:os');

const PORT = Number(process.env.PORT) || 8765;
const WS_GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';

// ============================================================================
// Hafif & Hızlı RFC 6455 WebSocket Yardımcısı
// ============================================================================
function encodeWsFrame(opcode, payloadBuf) {
  const len = payloadBuf.length;
  let header;
  if (len < 126) {
    header = Buffer.alloc(2);
    header[0] = 0x80 | opcode;
    header[1] = len;
  } else if (len < 65536) {
    header = Buffer.alloc(4);
    header[0] = 0x80 | opcode;
    header[1] = 126;
    header.writeUInt16BE(len, 2);
  } else {
    header = Buffer.alloc(10);
    header[0] = 0x80 | opcode;
    header[1] = 127;
    header.writeBigUInt64BE(BigInt(len), 2);
  }
  return Buffer.concat([header, payloadBuf]);
}

class WsClient {
  constructor(socket) {
    this.id = crypto.randomBytes(6).toString('hex');
    this.socket = socket;
    this.closed = false;
    this.buf = Buffer.alloc(0);
    this.fragChunks = [];
    this.game = 'volleyball';
    this.roomId = null;
    this.role = null; // 'host' | 'guest'
    this.charId = 'efe';
    this.lastSeen = Date.now();

    socket.setNoDelay(true);
    socket.on('data', (chunk) => this._onData(chunk));
    socket.on('close', () => this._handleClose());
    socket.on('error', () => this._handleClose());
  }

  send(obj) {
    if (this.closed || this.socket.destroyed) return;
    try {
      const payload = Buffer.from(JSON.stringify(obj), 'utf8');
      this.socket.write(encodeWsFrame(0x1, payload));
    } catch (_) {
      this._handleClose();
    }
  }

  sendPong(payloadBuf) {
    if (this.closed || this.socket.destroyed) return;
    try {
      this.socket.write(encodeWsFrame(0xA, payloadBuf));
    } catch (_) {}
  }

  close() {
    if (this.closed) return;
    try {
      this.socket.write(encodeWsFrame(0x8, Buffer.alloc(0)));
    } catch (_) {}
    this.socket.destroy();
    this._handleClose();
  }

  _onData(chunk) {
    this.lastSeen = Date.now();
    this.buf = Buffer.concat([this.buf, chunk]);
    while (this.buf.length >= 2) {
      const b0 = this.buf[0];
      const b1 = this.buf[1];
      const fin = (b0 & 0x80) !== 0;
      const opcode = b0 & 0x0f;
      const masked = (b1 & 0x80) !== 0;
      let len = b1 & 0x7f;
      let offset = 2;

      if (len === 126) {
        if (this.buf.length < 4) return;
        len = this.buf.readUInt16BE(2);
        offset = 4;
      } else if (len === 127) {
        if (this.buf.length < 10) return;
        len = Number(this.buf.readBigUInt64BE(2));
        offset = 10;
      }

      if (len > 256 * 1024) {
        this.close();
        return;
      }

      const maskLen = masked ? 4 : 0;
      if (this.buf.length < offset + maskLen + len) return;

      const mask = masked ? this.buf.subarray(offset, offset + 4) : null;
      const dataStart = offset + maskLen;
      const payload = Buffer.from(this.buf.subarray(dataStart, dataStart + len));
      if (mask) {
        for (let i = 0; i < payload.length; i++) payload[i] ^= mask[i & 3];
      }
      this.buf = this.buf.subarray(dataStart + len);

      if (opcode === 0x8) {
        this.close();
        return;
      } else if (opcode === 0x9) {
        this.sendPong(payload);
      } else if (opcode === 0xA) {
        // pong
      } else if (opcode === 0x1 || opcode === 0x0) {
        if (opcode === 0x1) this.fragChunks = [payload];
        else this.fragChunks.push(payload);
        if (fin) {
          const text = Buffer.concat(this.fragChunks).toString('utf8');
          this.fragChunks = [];
          try {
            const msg = JSON.parse(text);
            handleMessage(this, msg);
          } catch (_) {}
        }
      }
    }
  }

  _handleClose() {
    if (this.closed) return;
    this.closed = true;
    leaveRoom(this);
    clients.delete(this);
  }
}

// ============================================================================
// Oda & Eşleşme Yönetimi (Oda Adı + Şifre + Canlı Oda Listesi)
// ============================================================================
const clients = new Set();
const rooms = new Map(); // key: `${game}:${roomNameLower}` -> room

function roomKey(game, name) {
  return `${game}:${String(name || '').trim().toLowerCase()}`;
}

function getRoomList(game) {
  const list = [];
  for (const r of rooms.values()) {
    if (r.game !== game) continue;
    list.push({
      name: r.name,
      hasPassword: r.password.length > 0,
      hostChar: r.host.charId,
      theme: r.theme,
      players: r.guest ? 2 : 1,
      status: r.guest ? 'playing' : 'waiting'
    });
  }
  return list;
}

function broadcastRoomList(game) {
  const list = getRoomList(game);
  for (const c of clients) {
    if (c.game === game && !c.roomId) {
      c.send({ type: 'room_list', rooms: list });
    }
  }
}

function leaveRoom(client) {
  if (!client.roomId) return;
  const r = rooms.get(client.roomId);
  const game = client.game;
  client.roomId = null;
  client.role = null;
  if (!r) return;

  if (r.host === client) {
    if (r.guest && !r.guest.closed) {
      r.guest.roomId = null;
      r.guest.role = null;
      r.guest.send({ type: 'opponent_left', reason: 'Oda kurucusu ayrıldı.' });
    }
    rooms.delete(r.key);
  } else if (r.guest === client) {
    r.guest = null;
    if (r.host && !r.host.closed) {
      r.host.send({ type: 'opponent_left', reason: 'Rakip odadan ayrıldı.' });
    }
  }
  broadcastRoomList(game);
}

function handleMessage(client, msg) {
  if (!msg || typeof msg.type !== 'string') return;

  switch (msg.type) {
    case 'hello': {
      client.game = msg.game === 'basketball' ? 'basketball' : 'volleyball';
      client.charId = String(msg.charId || 'efe').slice(0, 20);
      client.send({ type: 'welcome', id: client.id, rooms: getRoomList(client.game) });
      break;
    }

    case 'list_rooms': {
      if (msg.game) client.game = msg.game === 'basketball' ? 'basketball' : 'volleyball';
      client.send({ type: 'room_list', rooms: getRoomList(client.game) });
      break;
    }

    case 'create_room': {
      leaveRoom(client);
      const game = msg.game === 'basketball' ? 'basketball' : 'volleyball';
      const name = String(msg.name || '').trim().slice(0, 24);
      const password = String(msg.password || '').trim().slice(0, 24);
      if (name.length < 2) {
        client.send({ type: 'error', message: 'Oda adı en az 2 karakter olmalı.' });
        return;
      }
      const key = roomKey(game, name);
      if (rooms.has(key)) {
        client.send({ type: 'error', message: 'Bu isimde aktif bir oda zaten var.' });
        return;
      }
      client.game = game;
      client.charId = String(msg.charId || 'efe').slice(0, 20);
      client.roomId = key;
      client.role = 'host';

      const room = {
        key,
        game,
        name,
        password,
        theme: String(msg.theme || (game === 'basketball' ? 'street' : 'beach')).slice(0, 20),
        host: client,
        guest: null,
        createdAt: Date.now()
      };
      rooms.set(key, room);
      client.send({
        type: 'room_created',
        name: room.name,
        hasPassword: room.password.length > 0,
        theme: room.theme
      });
      broadcastRoomList(game);
      break;
    }

    case 'join_room': {
      leaveRoom(client);
      const game = msg.game === 'basketball' ? 'basketball' : 'volleyball';
      const name = String(msg.name || '').trim().slice(0, 24);
      const password = String(msg.password || '').trim().slice(0, 24);
      const key = roomKey(game, name);
      const room = rooms.get(key);
      if (!room) {
        client.send({ type: 'error', message: 'Oda bulunamadı. Oda adını kontrol et.' });
        return;
      }
      if (room.guest) {
        client.send({ type: 'error', message: 'Bu oda dolu (2/2 oyuncu).' });
        return;
      }
      if (room.password.length > 0 && room.password !== password) {
        client.send({ type: 'error', message: '❌ Oda şifresi hatalı!' });
        return;
      }

      client.game = game;
      client.charId = String(msg.charId || 'alev').slice(0, 20);
      client.roomId = key;
      client.role = 'guest';
      room.guest = client;

      const startPayload = {
        type: 'match_start',
        roomName: room.name,
        theme: room.theme,
        hostChar: room.host.charId,
        guestChar: room.guest.charId
      };
      room.host.send({ ...startPayload, role: 'host' });
      room.guest.send({ ...startPayload, role: 'guest' });
      broadcastRoomList(game);
      break;
    }

    case 'leave_room': {
      leaveRoom(client);
      client.send({ type: 'room_list', rooms: getRoomList(client.game) });
      break;
    }

    case 'input': {
      // Guest -> Host canlı kontrol aktarımı
      const r = client.roomId ? rooms.get(client.roomId) : null;
      if (!r || r.guest !== client || !r.host) return;
      r.host.send({ type: 'input', data: msg.data });
      break;
    }

    case 'state': {
      // Host -> Guest canlı oyun durumu senkronu
      const r = client.roomId ? rooms.get(client.roomId) : null;
      if (!r || r.host !== client || !r.guest) return;
      r.guest.send({ type: 'state', data: msg.data });
      break;
    }

    case 'rematch_req': {
      const r = client.roomId ? rooms.get(client.roomId) : null;
      if (!r || !r.host || !r.guest) return;
      if (client === r.host) r.hostRematch = true;
      if (client === r.guest) r.guestRematch = true;
      const other = client === r.host ? r.guest : r.host;
      other.send({ type: 'rematch_offer' });
      if (r.hostRematch && r.guestRematch) {
        r.hostRematch = false;
        r.guestRematch = false;
        const payload = {
          type: 'match_start',
          roomName: r.name,
          theme: r.theme,
          hostChar: r.host.charId,
          guestChar: r.guest.charId
        };
        r.host.send({ ...payload, role: 'host' });
        r.guest.send({ ...payload, role: 'guest' });
      }
      break;
    }

    case 'ping': {
      client.send({ type: 'pong', t: msg.t });
      break;
    }
  }
}

// ============================================================================
// HTTP + WebSocket Upgrade Sunucusu
// ============================================================================
const server = http.createServer((req, res) => {
  res.writeHead(200, {
    'Content-Type': 'application/json; charset=utf-8',
    'Access-Control-Allow-Origin': '*'
  });
  res.end(JSON.stringify({
    ok: true,
    service: 'Kafa Sporlari Online Server',
    clients: clients.size,
    rooms: rooms.size,
    volleyballRooms: getRoomList('volleyball').length,
    basketballRooms: getRoomList('basketball').length
  }));
});

server.on('upgrade', (req, socket) => {
  const key = req.headers['sec-websocket-key'];
  if (!key) {
    socket.destroy();
    return;
  }
  const accept = crypto.createHash('sha1').update(key + WS_GUID).digest('base64');
  socket.write(
    'HTTP/1.1 101 Switching Protocols\r\n' +
    'Upgrade: websocket\r\n' +
    'Connection: Upgrade\r\n' +
    `Sec-WebSocket-Accept: ${accept}\r\n\r\n`
  );
  const client = new WsClient(socket);
  clients.add(client);
});

// Boşta kopmuş bağlantıları temizle
setInterval(() => {
  const now = Date.now();
  for (const c of clients) {
    if (now - c.lastSeen > 45000) c.close();
  }
}, 15000);

server.listen(PORT, '0.0.0.0', () => {
  const ips = [];
  const nets = os.networkInterfaces();
  for (const list of Object.values(nets)) {
    for (const net of list || []) {
      if (net.family === 'IPv4' && !net.internal) ips.push(net.address);
    }
  }
  console.log(`Kafa Sporlari Online Server calisiyor -> port ${PORT}`);
  console.log(`Yerel adres : ws://127.0.0.1:${PORT}`);
  for (const ip of ips) console.log(`Wi-Fi adres : ws://${ip}:${PORT}`);
});
