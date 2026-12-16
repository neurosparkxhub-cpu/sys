const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const cors = require('cors');
const crypto = require('crypto');

const app = express();
app.use(cors());

app.get('/', (req, res) => {
  res.send('GhostChat v2 Ephemeral Server is Running 100% Online!');
});

const server = http.createServer(app);
const io = new Server(server, {
  cors: { origin: '*', methods: ['GET', 'POST'] },
  maxHttpBufferSize: 25 * 1024 * 1024, // 25 MB for images, voice notes & files
  pingTimeout: 60000,
  pingInterval: 25000,
});

let redis = null;
if (process.env.REDIS_URL) {
  const Redis = require('ioredis');
  redis = new Redis(process.env.REDIS_URL);
  console.log('Connected to Redis');
} else {
  console.log('Running with fast in-memory dual-timer store');
}

// roomId -> { timerMs, messages: Map<msgId, msgObj>, sockets: Map<socketId, { name, deviceId, isBackground }> }
const rooms = new Map();

function getRoomId(username, password) {
  const raw = `${String(username).trim().toLowerCase()}::${String(password)}`;
  return crypto.createHash('sha256').update(raw).digest('hex');
}

function getOrCreateRoom(roomId) {
  if (!rooms.has(roomId)) {
    rooms.set(roomId, {
      timerMs: 10000, // default 10s
      messages: new Map(),
      sockets: new Map(),
    });
  }
  return rooms.get(roomId);
}

function getOnlineForegroundUsers(room) {
  const names = new Set();
  for (const info of room.sockets.values()) {
    if (!info.isBackground && info.name) {
      names.add(info.name);
    }
  }
  return Array.from(names);
}

// Dual-timer sweep every 500ms:
// 1) Sender's copy expires at senderExpiresAt (starts immediately on send)
// 2) Receiver's copy expires at receiverExpiresAt (starts ONLY after receiver sees the message)
setInterval(() => {
  const now = Date.now();
  for (const [roomId, room] of rooms.entries()) {
    const senderExpiredIds = [];
    const receiverExpiredIds = [];

    for (const [msgId, msg] of room.messages.entries()) {
      if (!msg.senderDeleted && msg.senderExpiresAt <= now) {
        msg.senderDeleted = true;
        senderExpiredIds.push(msgId);
      }
      if (!msg.receiverDeleted && msg.receiverExpiresAt !== null && msg.receiverExpiresAt <= now) {
        msg.receiverDeleted = true;
        receiverExpiredIds.push(msgId);
      }

      // Permanently wipe from server once both sides expired (or after 7 days max safety TTL)
      const maxSafetyAge = 7 * 24 * 60 * 60 * 1000;
      if ((msg.senderDeleted && msg.receiverDeleted) || (now - msg.createdAt > maxSafetyAge)) {
        room.messages.delete(msgId);
      }
    }

    if (senderExpiredIds.length > 0 || receiverExpiredIds.length > 0) {
      for (const [sockId, info] of room.sockets.entries()) {
        if (senderExpiredIds.length > 0) {
          io.to(sockId).emit('messages_expired_for_sender', { ids: senderExpiredIds, deviceId: info.deviceId });
        }
        if (receiverExpiredIds.length > 0) {
          io.to(sockId).emit('messages_expired_for_receiver', { ids: receiverExpiredIds, deviceId: info.deviceId });
        }
      }
    }
  }
}, 500);

io.on('connection', (socket) => {
  let currentRoomId = null;
  let currentName = 'User';
  let currentDeviceId = socket.id;
  let isBg = false;

  socket.on('join_room', ({ name, username, password, deviceId, isBackground }) => {
    if (!name || !username || !password) return;
    currentName = String(name).trim();
    currentDeviceId = deviceId ? String(deviceId) : socket.id;
    isBg = Boolean(isBackground);
    currentRoomId = getRoomId(username, password);
    const room = getOrCreateRoom(currentRoomId);

    socket.join(currentRoomId);
    room.sockets.set(socket.id, {
      name: currentName,
      deviceId: currentDeviceId,
      isBackground: isBg,
    });

    const now = Date.now();
    // Filter messages visible to this device (sender vs receiver)
    const visibleMsgs = [];
    for (const msg of room.messages.values()) {
      const isMine = msg.senderDeviceId === currentDeviceId || msg.senderName === currentName;
      if (isMine && !msg.senderDeleted && msg.senderExpiresAt > now) {
        visibleMsgs.push(msg);
      } else if (!isMine && !msg.receiverDeleted && (msg.receiverExpiresAt === null || msg.receiverExpiresAt > now)) {
        visibleMsgs.push(msg);
      }
    }

    socket.emit('room_state', {
      timerMs: room.timerMs,
      messages: visibleMsgs,
      onlineUsers: getOnlineForegroundUsers(room),
    });

    io.to(currentRoomId).emit('online_users', {
      onlineUsers: getOnlineForegroundUsers(room),
    });
  });

  socket.on('typing', ({ isTyping }) => {
    if (!currentRoomId || isBg) return;
    socket.to(currentRoomId).emit('partner_typing', {
      name: currentName,
      isTyping: Boolean(isTyping),
    });
  });

  socket.on('set_timer', ({ timerMs }) => {
    if (!currentRoomId) return;
    const room = getOrCreateRoom(currentRoomId);
    room.timerMs = Number(timerMs) || 10000;
    io.to(currentRoomId).emit('timer_updated', {
      timerMs: room.timerMs,
      by: currentName,
    });
  });

  socket.on('send_message', async (payload, ackCallback) => {
    if (!currentRoomId) return;
    const room = getOrCreateRoom(currentRoomId);
    const now = Date.now();
    const msgTimerMs = Number(payload.timerMs) || room.timerMs;
    const clientMsgId = payload.clientMsgId || `m_${now}_${Math.random().toString(36).slice(2, 8)}`;

    const msg = {
      id: clientMsgId,
      senderName: currentName,
      senderDeviceId: currentDeviceId,
      kind: payload.kind || 'text', // text | image | audio | file | call
      text: payload.text || '',
      mediaBase64: payload.mediaBase64 || '',
      fileName: payload.fileName || '',
      durationSec: payload.durationSec || 0,
      timerMs: msgTimerMs,
      createdAt: now,
      senderExpiresAt: now + msgTimerMs, // Sender timer starts immediately on send
      receiverExpiresAt: null, // Receiver timer starts ONLY when seen!
      seenAt: null,
      status: 'sent', // sent (1 tick) -> delivered (2 grey ticks) -> seen (2 blue ticks)
      senderDeleted: false,
      receiverDeleted: false,
    };

    room.messages.set(msg.id, msg);

    if (typeof ackCallback === 'function') {
      ackCallback({ ok: true, id: msg.id, createdAt: now, senderExpiresAt: msg.senderExpiresAt });
    }

    // Emit to all sockets in room
    io.to(currentRoomId).emit('new_message', msg);
  });

  // Partner's device (UI or background service) confirms message arrived -> 2 grey ticks
  socket.on('message_delivered', ({ messageId }) => {
    if (!currentRoomId || !messageId) return;
    const room = rooms.get(currentRoomId);
    if (!room) return;
    const msg = room.messages.get(messageId);
    if (!msg) return;
    if (msg.senderDeviceId === currentDeviceId) return;

    if (msg.status === 'sent') {
      msg.status = 'delivered';
      io.to(currentRoomId).emit('message_status', {
        id: msg.id,
        status: 'delivered',
        receiverExpiresAt: msg.receiverExpiresAt,
      });
    }
  });

  // Partner opened chat & actually saw the message -> 2 blue ticks + START receiver delete timer!
  socket.on('message_seen', ({ messageId }) => {
    if (!currentRoomId || !messageId) return;
    const room = rooms.get(currentRoomId);
    if (!room) return;
    const msg = room.messages.get(messageId);
    if (!msg) return;
    if (msg.senderDeviceId === currentDeviceId) return;

    const now = Date.now();
    if (msg.status !== 'seen') {
      msg.status = 'seen';
      msg.seenAt = now;
      msg.receiverExpiresAt = now + (msg.timerMs || room.timerMs);

      io.to(currentRoomId).emit('message_status', {
        id: msg.id,
        status: 'seen',
        seenAt: msg.seenAt,
        receiverExpiresAt: msg.receiverExpiresAt,
      });
    }
  });

  socket.on('wipe_all', () => {
    if (!currentRoomId) return;
    const room = getOrCreateRoom(currentRoomId);
    room.messages.clear();
    io.to(currentRoomId).emit('wiped');
  });

  // WebRTC Signaling (Audio Call, Video Call, Screen Share)
  socket.on('rtc_offer', (data) => {
    if (!currentRoomId) return;
    socket.to(currentRoomId).emit('rtc_offer', {
      ...data,
      fromName: currentName,
      fromDeviceId: currentDeviceId,
    });
  });

  socket.on('rtc_answer', (data) => {
    if (!currentRoomId) return;
    socket.to(currentRoomId).emit('rtc_answer', data);
  });

  socket.on('rtc_ice', (data) => {
    if (!currentRoomId) return;
    socket.to(currentRoomId).emit('rtc_ice', data);
  });

  socket.on('rtc_end', () => {
    if (!currentRoomId) return;
    socket.to(currentRoomId).emit('rtc_end', { fromName: currentName });
  });

  socket.on('rtc_reject', () => {
    if (!currentRoomId) return;
    socket.to(currentRoomId).emit('rtc_reject', { fromName: currentName });
  });

  socket.on('disconnect', () => {
    if (!currentRoomId) return;
    const room = rooms.get(currentRoomId);
    if (room) {
      room.sockets.delete(socket.id);
      io.to(currentRoomId).emit('online_users', {
        onlineUsers: getOnlineForegroundUsers(room),
      });
    }
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`GhostChat v2 server listening on port ${PORT}`);
});
