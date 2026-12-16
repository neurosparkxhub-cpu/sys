const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const cors = require('cors');
const crypto = require('crypto');

const app = express();
app.use(cors());

app.get('/', (req, res) => {
  res.send('GhostChat Ephemeral Server is Running 100% Online!');
});

const server = http.createServer(app);
const io = new Server(server, {
  cors: { origin: '*', methods: ['GET', 'POST'] },
  maxHttpBufferSize: 15 * 1024 * 1024 // 15 MB for media/voice notes
});

// Optional Redis support for distributed TTL storage; falls back to fast in-memory store
let redis = null;
if (process.env.REDIS_URL) {
  const Redis = require('ioredis');
  redis = new Redis(process.env.REDIS_URL);
  console.log('Connected to Redis for TTL auto-delete');
} else {
  console.log('Running with fast in-memory TTL auto-delete');
}

// In-memory store: roomId -> { timerMs, messages: Map<msgId, msgObj>, users: Map<socketId, name> }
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
      users: new Map()
    });
  }
  return rooms.get(roomId);
}

// Fast sweep every 500ms to permanently wipe expired data from server & notify both sides
setInterval(() => {
  const now = Date.now();
  for (const [roomId, room] of rooms.entries()) {
    const expiredIds = [];
    for (const [msgId, msg] of room.messages.entries()) {
      if (msg.expiresAt <= now) {
        room.messages.delete(msgId);
        expiredIds.push(msgId);
      }
    }
    if (expiredIds.length > 0) {
      io.to(roomId).emit('messages_expired', { ids: expiredIds });
    }
  }
}, 500);

io.on('connection', (socket) => {
  let currentRoomId = null;
  let currentName = 'User';

  socket.on('join_room', ({ name, username, password }) => {
    if (!name || !username || !password) return;
    currentName = String(name).trim();
    currentRoomId = getRoomId(username, password);
    const room = getOrCreateRoom(currentRoomId);

    socket.join(currentRoomId);
    room.users.set(socket.id, currentName);

    // Send active non-expired messages & current timer
    const now = Date.now();
    const activeMsgs = Array.from(room.messages.values()).filter(m => m.expiresAt > now);
    socket.emit('room_state', {
      timerMs: room.timerMs,
      messages: activeMsgs,
      onlineUsers: Array.from(room.users.values())
    });

    io.to(currentRoomId).emit('online_users', {
      onlineUsers: Array.from(room.users.values())
    });
  });

  socket.on('typing', ({ isTyping }) => {
    if (!currentRoomId) return;
    socket.to(currentRoomId).emit('partner_typing', {
      name: currentName,
      isTyping: Boolean(isTyping)
    });
  });

  socket.on('set_timer', ({ timerMs }) => {
    if (!currentRoomId) return;
    const room = getOrCreateRoom(currentRoomId);
    room.timerMs = Number(timerMs) || 10000;
    io.to(currentRoomId).emit('timer_updated', {
      timerMs: room.timerMs,
      by: currentName
    });
  });

  socket.on('send_message', async (payload) => {
    if (!currentRoomId) return;
    const room = getOrCreateRoom(currentRoomId);
    const now = Date.now();
    const msg = {
      id: `m_${now}_${Math.random().toString(36).slice(2, 8)}`,
      senderName: currentName,
      senderSocket: socket.id,
      kind: payload.kind || 'text', // text | image | audio | file | call
      text: payload.text || '',
      mediaBase64: payload.mediaBase64 || '',
      fileName: payload.fileName || '',
      createdAt: now,
      expiresAt: now + room.timerMs
    };

    room.messages.set(msg.id, msg);
    if (redis) {
      const ttlSec = Math.max(1, Math.ceil(room.timerMs / 1000));
      await redis.set(`msg:${currentRoomId}:${msg.id}`, JSON.stringify(msg), 'EX', ttlSec);
    }

    io.to(currentRoomId).emit('new_message', msg);
  });

  socket.on('wipe_all', async () => {
    if (!currentRoomId) return;
    const room = getOrCreateRoom(currentRoomId);
    room.messages.clear();
    io.to(currentRoomId).emit('wiped');
  });

  // WebRTC Signaling for Audio Call, Video Call & Screen Share
  socket.on('rtc_offer', (data) => {
    if (!currentRoomId) return;
    socket.to(currentRoomId).emit('rtc_offer', { ...data, fromName: currentName, fromSocket: socket.id });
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

  socket.on('disconnect', () => {
    if (!currentRoomId) return;
    const room = rooms.get(currentRoomId);
    if (room) {
      room.users.delete(socket.id);
      io.to(currentRoomId).emit('online_users', {
        onlineUsers: Array.from(room.users.values())
      });
    }
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`GhostChat server listening on port ${PORT}`);
});
