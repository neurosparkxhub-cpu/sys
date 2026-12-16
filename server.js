const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const cors = require('cors');
const crypto = require('crypto');

const app = express();
app.use(cors());

app.get('/', (req, res) => {
  res.send('Ghost E2EE Ephemeral Server is Running 100% Online (Zero Disk Storage)');
});

const server = http.createServer(app);
const io = new Server(server, {
  cors: { origin: '*', methods: ['GET', 'POST'] },
  maxHttpBufferSize: 50 * 1024 * 1024, // 50 MB for encrypted videos/images/voice/files
  pingTimeout: 60000,
  pingInterval: 25000,
});

// Pure in-memory store ONLY (zero database, zero disk storage)
// roomId -> {
//   timerMs: number,
//   messages: Map<msgId, msgObj>,
//   sockets: Map<socketId, { name, deviceId, isBackground }>,
//   profiles: Map<deviceId, { name, deviceId, isOnline, lastSeenAt, battery, networkType, wifiName }>
// }
const rooms = new Map();

function getRoomId(username, password) {
  const raw = `${String(username).trim().toLowerCase()}::${String(password)}`;
  return crypto.createHash('sha256').update(raw).digest('hex');
}

function getOrCreateRoom(roomId) {
  if (!rooms.has(roomId)) {
    rooms.set(roomId, {
      timerMs: 10000,
      messages: new Map(),
      sockets: new Map(),
      profiles: new Map(),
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

function getProfilesList(room) {
  return Array.from(room.profiles.values());
}

// Dual-timer + 24-hour max RAM wipe sweep every 500ms:
// 1) Sender's copy expires at senderExpiresAt (starts immediately on send)
// 2) Receiver's copy expires at receiverExpiresAt (starts ONLY after receiver sees the message)
// 3) If NOT seen within 24 hours, permanently delete from server RAM!
const MAX_UNSEEN_TTL_MS = 24 * 60 * 60 * 1000;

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

      // Hard 24-hour wipe if unseen, OR wipe immediately once both sides expired
      const expired24h = (now - msg.createdAt) >= MAX_UNSEEN_TTL_MS;
      if ((msg.senderDeleted && msg.receiverDeleted) || expired24h) {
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

    const existing = room.profiles.get(currentDeviceId) || {};
    room.profiles.set(currentDeviceId, {
      name: currentName,
      deviceId: currentDeviceId,
      isOnline: !isBg ? true : (existing.isOnline || false),
      lastSeenAt: !isBg ? Date.now() : (existing.lastSeenAt || Date.now()),
      battery: existing.battery ?? null,
      networkType: existing.networkType ?? 'Unknown',
      wifiName: existing.wifiName ?? '',
    });

    const now = Date.now();
    const visibleMsgs = [];
    for (const msg of room.messages.values()) {
      if ((now - msg.createdAt) >= MAX_UNSEEN_TTL_MS) continue;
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
      profiles: getProfilesList(room),
    });

    io.to(currentRoomId).emit('online_users', {
      onlineUsers: getOnlineForegroundUsers(room),
      profiles: getProfilesList(room),
    });
  });

  socket.on('device_telemetry', ({ battery, networkType, wifiName }) => {
    if (!currentRoomId) return;
    const room = rooms.get(currentRoomId);
    if (!room) return;
    const existing = room.profiles.get(currentDeviceId) || { name: currentName, deviceId: currentDeviceId };
    room.profiles.set(currentDeviceId, {
      ...existing,
      name: currentName,
      battery: battery ?? existing.battery,
      networkType: networkType || existing.networkType,
      wifiName: wifiName ?? existing.wifiName,
    });
    io.to(currentRoomId).emit('profiles_updated', {
      profiles: getProfilesList(room),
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

  // Server stores ONLY E2EE ciphertext blob (encryptedBlob), never plaintext!
  socket.on('send_message', (payload, ackCallback) => {
    if (!currentRoomId) return;
    const room = getOrCreateRoom(currentRoomId);
    const now = Date.now();
    const msgTimerMs = Number(payload.timerMs) || room.timerMs;
    const clientMsgId = payload.clientMsgId || `m_${now}_${Math.random().toString(36).slice(2, 8)}`;

    const msg = {
      id: clientMsgId,
      senderName: currentName,
      senderDeviceId: currentDeviceId,
      encryptedBlob: payload.encryptedBlob || '', // End-to-End Encrypted payload
      timerMs: msgTimerMs,
      createdAt: now,
      senderExpiresAt: now + msgTimerMs,
      receiverExpiresAt: null,
      seenAt: null,
      status: 'sent',
      senderDeleted: false,
      receiverDeleted: false,
    };

    room.messages.set(msg.id, msg);

    if (typeof ackCallback === 'function') {
      ackCallback({ ok: true, id: msg.id, createdAt: now, senderExpiresAt: msg.senderExpiresAt });
    }

    io.to(currentRoomId).emit('new_message', msg);
  });

  socket.on('message_delivered', ({ messageId }) => {
    if (!currentRoomId || !messageId) return;
    const room = rooms.get(currentRoomId);
    if (!room) return;
    const msg = room.messages.get(messageId);
    if (!msg || msg.senderDeviceId === currentDeviceId) return;

    if (msg.status === 'sent') {
      msg.status = 'delivered';
      io.to(currentRoomId).emit('message_status', {
        id: msg.id,
        status: 'delivered',
        receiverExpiresAt: msg.receiverExpiresAt,
      });
    }
  });

  socket.on('message_seen', ({ messageId }) => {
    if (!currentRoomId || !messageId) return;
    const room = rooms.get(currentRoomId);
    if (!room) return;
    const msg = room.messages.get(messageId);
    if (!msg || msg.senderDeviceId === currentDeviceId) return;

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

  // WebRTC Signaling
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
      if (!isBg) {
        // Check if another foreground socket for this deviceId exists
        let stillFg = false;
        for (const info of room.sockets.values()) {
          if (info.deviceId === currentDeviceId && !info.isBackground) {
            stillFg = true;
            break;
          }
        }
        if (!stillFg) {
          const prof = room.profiles.get(currentDeviceId);
          if (prof) {
            prof.isOnline = false;
            prof.lastSeenAt = Date.now();
          }
        }
      }
      io.to(currentRoomId).emit('online_users', {
        onlineUsers: getOnlineForegroundUsers(room),
        profiles: getProfilesList(room),
      });
    }
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`Ghost E2EE server listening on port ${PORT}`);
});
