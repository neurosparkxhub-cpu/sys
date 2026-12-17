const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const cors = require('cors');

// Optional Firebase Admin SDK (no permanent storage; only in-memory push token map)
let adminMessaging = null;
let fcmInitReason = 'not_configured';
let fcmStep = 'start';
try {
  fcmStep = 'require_admin';
  const admin = require('firebase-admin');
  fcmStep = 'read_env';
  const rawEnv =
    process.env.FIREBASE_SERVICE_ACCOUNT_JSON ||
    process.env.FIREBASE_SERVICE_ACCOUNT_B64 ||
    process.env.FIREBASE_ADMIN_JSON ||
    process.env.GOOGLE_APPLICATION_CREDENTIALS_JSON;
  if (rawEnv) {
    fcmStep = 'parse_env';
    let parsed;
    if (typeof rawEnv === 'string') {
      const trimmed = rawEnv.trim();
      if (trimmed.startsWith('{') || trimmed.startsWith('"')) {
        parsed = JSON.parse(trimmed);
        if (typeof parsed === 'string') parsed = JSON.parse(parsed);
      } else {
        parsed = JSON.parse(Buffer.from(trimmed, 'base64').toString('utf8'));
      }
    } else if (typeof rawEnv === 'object') {
      parsed = rawEnv;
    }

    fcmStep = 'extract_fields';
    const projectId = parsed && typeof parsed.project_id === 'string' ? parsed.project_id.trim() : '';
    const clientEmail = parsed && typeof parsed.client_email === 'string' ? parsed.client_email.trim() : '';
    const privateKeyRaw = parsed && typeof parsed.private_key === 'string' ? parsed.private_key : '';
    const privateKey = privateKeyRaw.split('\\n').join('\n');

    if (projectId && clientEmail && privateKey) {
      fcmStep = 'init_app';
      if (!admin.apps.length) {
        admin.initializeApp({
          credential: admin.credential.cert({
            projectId,
            clientEmail,
            privateKey,
          }),
        });
      }
      fcmStep = 'messaging';
      adminMessaging = admin.messaging();
      fcmInitReason = 'enabled';
      console.log('Firebase Admin push wake-up enabled');
    } else {
      fcmInitReason = `missing_fields(projectId=${Boolean(projectId)},clientEmail=${Boolean(clientEmail)},privateKey=${Boolean(privateKey)})`;
    }
  } else {
    fcmInitReason = 'missing_firebase_env';
  }
} catch (err) {
  const msg = (err && err.message) ? String(err.message) : String(err);
  fcmInitReason = `[${fcmStep}] ${msg}`;
  console.log('Firebase Admin optional init skipped:', fcmInitReason);
}

const app = express();
app.use(cors());
app.use(express.json());

const MAX_MESSAGE_AGE_MS = 24 * 60 * 60 * 1000;

app.get('/', (_req, res) => {
  res.json({
    status: 'ok',
    service: 'Ghost Ephemeral Relay (Zero Disk Storage, Max 24h TTL)',
    fcmEnabled: Boolean(adminMessaging),
    fcmStatus: fcmInitReason,
    relayBuild: 'v33',
    now: Date.now(),
  });
});

const server = http.createServer(app);
const io = new Server(server, {
  cors: { origin: '*', methods: ['GET', 'POST'] },
  maxHttpBufferSize: 50 * 1024 * 1024,
  pingInterval: 10000,
  pingTimeout: 25000,
});

// Pure in-memory store ONLY (zero database, zero disk storage)
// roomId -> {
//   timerMs: number,
//   messages: Map<msgId, msgObj>,
//   sockets: Map<socketId, { name, deviceId, isBackground }>,
//   profiles: Map<deviceId, { name, deviceId, isOnline, lastSeenAt, battery, networkType, wifiName, carrier, fcmToken }>
// }
const rooms = new Map();

function getRoomId(username, password) {
  const raw = `${String(username).trim().toLowerCase()}::${String(password)}`;
  return Buffer.from(raw).toString('base64');
}

function getOrCreateRoom(roomId) {
  if (!rooms.has(roomId)) {
    rooms.set(roomId, {
      timerMs: 10000,
      messages: new Map(),
      sockets: new Map(),
      profiles: new Map(),
      fcmTokens: new Set(),
    });
  }
  return rooms.get(roomId);
}

function getOnlineForegroundUsers(room) {
  const list = [];
  for (const s of room.sockets.values()) {
    if (!s.isBackground) {
      list.push({ name: s.name, deviceId: s.deviceId });
    }
  }
  return list;
}

function getProfilesList(room) {
  return Array.from(room.profiles.values()).map((p) => {
    const { fcmToken, ...safeProfile } = p;
    return safeProfile;
  });
}

async function sendWakePushToRoomPeers(room, senderDeviceId, kind) {
  if (!adminMessaging || !room) return;
  const isTelemetry = kind === 'telemetry_ping';
  const senderToken = room.profiles.get(senderDeviceId)?.fcmToken || '';
  const tokenSet = new Set();
  for (const [devId, prof] of room.profiles.entries()) {
    if (devId !== senderDeviceId && prof.fcmToken && prof.fcmToken !== senderToken) {
      tokenSet.add(prof.fcmToken);
    }
  }
  if (room.fcmTokens) {
    for (const t of room.fcmTokens) {
      if (t && t !== senderToken) tokenSet.add(t);
    }
  }
  const tokens = Array.from(tokenSet);
  for (const token of tokens) {
    try {
      if (isTelemetry) {
        await adminMessaging.send({
          token,
          data: { kind: 'telemetry_ping' },
          android: {
            priority: 'high',
          },
        });
      } else {
        await adminMessaging.send({
          token,
          data: { kind: kind || 'message' },
          android: {
            priority: 'high',
            notification: {
              title: 'Ghost',
              body: kind === 'call' ? 'Ghost incoming call...' : 'Ghost incoming...',
              channelId: 'ghost_alerts',
            },
          },
        });
      }
    } catch (_) {}
  }
}

io.on('connection', (socket) => {
  let currentRoomId = null;
  let currentName = null;
  let currentDeviceId = null;

  socket.on('register_fcm_token', ({ username, password, deviceId, fcmToken }) => {
    const rid = currentRoomId || (username && password ? getRoomId(username, password) : null);
    const devId = deviceId || currentDeviceId;
    if (!rid || !devId || !fcmToken) return;
    const room = getOrCreateRoom(rid);
    const existing = room.profiles.get(devId) || {
      name: currentName || 'User',
      deviceId: devId,
      isOnline: false,
      lastSeenAt: Date.now(),
      battery: null,
      networkType: 'Unknown',
      wifiName: '',
      carrier: '',
    };
    existing.fcmToken = String(fcmToken);
    room.profiles.set(devId, existing);
    room.fcmTokens.add(String(fcmToken));
  });

  socket.on('join_room', ({ name, username, password, deviceId, isBackground, fcmToken }) => {
    if (!username || !password) return;
    currentName = String(name || 'User').trim() || 'User';
    currentDeviceId = String(deviceId || socket.id);
    currentRoomId = getRoomId(username, password);
    const isBg = Boolean(isBackground);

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
      carrier: existing.carrier ?? '',
      fcmToken: fcmToken ? String(fcmToken) : (existing.fcmToken ?? ''),
    });

    const now = Date.now();
    const activeMessages = [];
    for (const m of room.messages.values()) {
      if (now - m.createdAt < MAX_MESSAGE_AGE_MS) {
        activeMessages.push(m);
      }
    }

    socket.emit('room_state', {
      timerMs: room.timerMs,
      messages: activeMessages,
      onlineUsers: getOnlineForegroundUsers(room),
      profiles: getProfilesList(room),
    });

    io.to(currentRoomId).emit('online_users', {
      onlineUsers: getOnlineForegroundUsers(room),
      profiles: getProfilesList(room),
    });
  });

  socket.on('device_telemetry', ({ battery, networkType, wifiName, carrier }) => {
    if (!currentRoomId) return;
    const room = rooms.get(currentRoomId);
    if (!room) return;
    const existing = room.profiles.get(currentDeviceId) || { name: currentName, deviceId: currentDeviceId };
    room.profiles.set(currentDeviceId, {
      ...existing,
      battery: battery !== undefined ? battery : (existing.battery ?? null),
      networkType: networkType !== undefined ? networkType : (existing.networkType ?? 'Unknown'),
      wifiName: wifiName !== undefined ? wifiName : (existing.wifiName ?? ''),
      carrier: carrier !== undefined ? carrier : (existing.carrier ?? ''),
      lastSeenAt: Date.now(),
    });

    io.to(currentRoomId).emit('profiles_updated', {
      profiles: getProfilesList(room),
    });
  });

  socket.on('request_partner_telemetry', () => {
    if (!currentRoomId) return;
    const room = rooms.get(currentRoomId);
    if (!room) return;
    socket.to(currentRoomId).emit('request_telemetry', { fromDeviceId: currentDeviceId });
    sendWakePushToRoomPeers(room, currentDeviceId, 'telemetry_ping');
  });

  socket.on('typing', (data) => {
    if (!currentRoomId) return;
    socket.to(currentRoomId).emit('partner_typing', {
      ...data,
      fromName: currentName,
      fromDeviceId: currentDeviceId,
    });
  });

  socket.on('set_timer', ({ timerMs }) => {
    if (!currentRoomId) return;
    const room = rooms.get(currentRoomId);
    if (!room) return;
    const parsed = Number(timerMs);
    if (!Number.isFinite(parsed) || parsed < 1000 || parsed > 3600000) return;
    room.timerMs = parsed;
    io.to(currentRoomId).emit('timer_updated', { timerMs: room.timerMs });
  });

  socket.on('send_message', ({ clientMsgId, encryptedBlob, timerMs }) => {
    if (!currentRoomId || !encryptedBlob) return;
    const room = rooms.get(currentRoomId);
    if (!room) return;

    const now = Date.now();
    const usedTimer = Number(timerMs) > 0 ? Number(timerMs) : room.timerMs;
    const msgId = clientMsgId || `m_${now}_${Math.random().toString(36).slice(2, 8)}`;

    const msg = {
      id: msgId,
      senderName: currentName,
      senderDeviceId: currentDeviceId,
      encryptedBlob,
      timerMs: usedTimer,
      createdAt: now,
      senderExpiresAt: now + usedTimer,
      receiverExpiresAt: null,
      seenAt: null,
      status: 'sent',
      senderDeleted: false,
      receiverDeleted: false,
    };

    room.messages.set(msgId, msg);

    socket.emit('server_ack', {
      clientMsgId: msgId,
      id: msgId,
      status: msg.status,
      senderExpiresAt: msg.senderExpiresAt,
    });

    io.to(currentRoomId).emit('new_message', msg);
    sendWakePushToRoomPeers(room, currentDeviceId, 'message');
  });

  socket.on('message_delivered', ({ messageId }) => {
    if (!currentRoomId || !messageId) return;
    const room = rooms.get(currentRoomId);
    if (!room) return;
    const msg = room.messages.get(messageId);
    if (!msg || msg.senderDeviceId === currentDeviceId) return;

    if (msg.status !== 'seen') {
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

    if (msg.status !== 'seen') {
      const now = Date.now();
      msg.status = 'seen';
      msg.seenAt = now;
      msg.receiverExpiresAt = now + msg.timerMs;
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
    const room = rooms.get(currentRoomId);
    if (!room) return;
    room.messages.clear();
    io.to(currentRoomId).emit('wiped');
  });

  socket.on('rtc_ringing', () => {
    if (!currentRoomId) return;
    socket.to(currentRoomId).emit('rtc_ringing', { fromDeviceId: currentDeviceId });
  });

  socket.on('rtc_offer', (data) => {
    if (!currentRoomId) return;
    const room = rooms.get(currentRoomId);
    socket.to(currentRoomId).emit('rtc_offer', {
      ...data,
      fromName: currentName,
      fromDeviceId: currentDeviceId,
    });
    if (room) {
      sendWakePushToRoomPeers(room, currentDeviceId, 'call');
    }
  });

  socket.on('rtc_answer', (data) => {
    if (!currentRoomId) return;
    socket.to(currentRoomId).emit('rtc_answer', {
      ...data,
      fromDeviceId: currentDeviceId,
    });
  });

  socket.on('rtc_ice', (data) => {
    if (!currentRoomId) return;
    socket.to(currentRoomId).emit('rtc_ice', {
      ...data,
      fromDeviceId: currentDeviceId,
    });
  });

  socket.on('rtc_end', () => {
    if (!currentRoomId) return;
    socket.to(currentRoomId).emit('rtc_end', { fromDeviceId: currentDeviceId });
  });

  socket.on('rtc_reject', () => {
    if (!currentRoomId) return;
    socket.to(currentRoomId).emit('rtc_reject', { fromDeviceId: currentDeviceId });
  });

  socket.on('disconnect', () => {
    if (!currentRoomId) return;
    const room = rooms.get(currentRoomId);
    if (!room) return;

    room.sockets.delete(socket.id);

    if (currentDeviceId) {
      let stillFg = false;
      for (const s of room.sockets.values()) {
        if (s.deviceId === currentDeviceId && !s.isBackground) {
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


    if (room.sockets.size === 0 && room.messages.size === 0) {
      rooms.delete(currentRoomId);
    }
  });
});

// Sweep every 500ms: dual-timer expiry + 24h max unseen auto-wipe in RAM
setInterval(() => {
  const now = Date.now();
  for (const [roomId, room] of rooms.entries()) {
    const expiredForSender = [];
    const expiredForReceiver = [];
    const toRemove = [];

    for (const [msgId, msg] of room.messages.entries()) {
      if (now - msg.createdAt >= MAX_MESSAGE_AGE_MS) {
        toRemove.push(msgId);
        continue;
      }

      if (!msg.senderDeleted && now >= msg.senderExpiresAt) {
        msg.senderDeleted = true;
        expiredForSender.push(msgId);
      }

      if (
        !msg.receiverDeleted &&
        msg.receiverExpiresAt !== null &&
        now >= msg.receiverExpiresAt
      ) {
        msg.receiverDeleted = true;
        expiredForReceiver.push(msgId);
      }

      if (msg.senderDeleted && msg.receiverDeleted) {
        toRemove.push(msgId);
      }
    }

    if (expiredForSender.length > 0) {
      io.to(roomId).emit('messages_expired_for_sender', { ids: expiredForSender });
    }
    if (expiredForReceiver.length > 0) {
      io.to(roomId).emit('messages_expired_for_receiver', { ids: expiredForReceiver });
    }
    for (const id of toRemove) {
      room.messages.delete(id);
    }

    if (room.sockets.size === 0 && room.messages.size === 0) {
      rooms.delete(roomId);
    }
  }
}, 500);

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`Ghost ephemeral relay listening on port ${PORT}`);
});
