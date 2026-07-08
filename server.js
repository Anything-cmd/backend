const express = require('express');
const http = require('http');
const { Server } = require('socket.io');

const app = express();
const server = http.createServer(app);
const io = new Server(server, {
  cors: {
    origin: '*',
    methods: ['GET', 'POST']
  },
  pingTimeout: 10000,
  pingInterval: 5000
});

const PORT = process.env.PORT || 3000;

// Store rooms in-memory: roomCode -> room details
const rooms = new Map();
// Map socketId -> { roomCode, nickname }
const socketToUser = new Map();
// Save last watch progress for Continue Watching: videoUrl -> { positionMs, updatedAt }
const roomProgressCache = new Map();

// Helper for structured logging
function log(level, message, details = '') {
  const timestamp = new Date().toISOString();
  const detailsStr = details ? ` | Details: ${JSON.stringify(details)}` : '';
  console.log(`[${timestamp}] [${level}] ${message}${detailsStr}`);
}

app.get('/', (req, res) => {
  res.send({
    status: 'SyncPlay Server is running!',
    activeRooms: rooms.size,
    cachedVideos: roomProgressCache.size,
    timestamp: new Date().toISOString()
  });
});

io.on('connection', (socket) => {
  log('INFO', `User connected: ${socket.id}`);

  // Ping-pong for latency measurement and connection monitoring
  socket.on('heartbeat', (data) => {
    socket.emit('heartbeat_response', {
      serverTime: Date.now(),
      clientTime: data ? data.clientTime : null
    });
  });

  // Helper to generate a unique 6-digit room code
  function generateRoomCode() {
    let code;
    let attempts = 0;
    do {
      code = Math.floor(100000 + Math.random() * 900000).toString();
      attempts++;
      if (attempts > 100) return Date.now().toString().slice(-6); // Fallback
    } while (rooms.has(code));
    return code;
  }

  // Helper to start the room countdown
  function startCountdown(roomCode) {
    const room = rooms.get(roomCode);
    if (!room || room.countdownInterval) return;

    let secondsLeft = 3;
    log('INFO', `Starting countdown for room ${roomCode}`);
    io.to(roomCode).emit('countdownTick', secondsLeft);

    room.countdownInterval = setInterval(() => {
      secondsLeft -= 1;
      io.to(roomCode).emit('countdownTick', secondsLeft);

      if (secondsLeft <= 0) {
        log('INFO', `Countdown finished for room ${roomCode}. Starting video playback.`);
        clearInterval(room.countdownInterval);
        room.countdownInterval = null;
      }
    }, 1000);
  }

  // Create room handler
  socket.on('createRoom', (data) => {
    try {
      if (!data) throw new Error('No data provided');
      const { nickname, isYoutube, videoUrl, videoTitle } = data;
      const roomCode = generateRoomCode();

      // Continue Watching: restore previous playback timestamp if available
      let savedPosition = 0;
      if (videoUrl) {
        const cached = roomProgressCache.get(videoUrl);
        if (cached) {
          savedPosition = cached.positionMs;
          log('INFO', `Restoring saved position: ${savedPosition}ms for video: ${videoTitle || videoUrl}`);
        }
      }

      const newRoom = {
        roomCode,
        isYoutube,
        videoUrl: videoUrl || 'https://commondatastorage.googleapis.com/gtv-videos-bucket/sample/BigBuckBunny.mp4',
        videoTitle: videoTitle || 'Big Buck Bunny',
        hostId: socket.id,
        savedPosition,
        lastPositionMs: savedPosition,
        isPlaying: false,
        createdAt: Date.now(),
        lastUpdatedTime: Date.now(),
        players: [
          {
            id: socket.id,
            name: nickname || 'Host',
            isReady: false,
            isConnected: true
          }
        ],
        countdownInterval: null
      };

      rooms.set(roomCode, newRoom);
      socketToUser.set(socket.id, { roomCode, nickname });

      socket.join(roomCode);
      
      const responseRoom = { ...newRoom };
      delete responseRoom.countdownInterval;

      socket.emit('roomJoined', responseRoom);
      log('INFO', `Room created successfully`, { roomCode, host: nickname, socketId: socket.id, savedPosition });
    } catch (err) {
      log('ERROR', 'Error creating room', err.message);
      socket.emit('error', 'Failed to create room. Please try again.');
    }
  });

  // Join room handler
  socket.on('joinRoom', (data) => {
    try {
      if (!data || !data.roomCode) {
        socket.emit('error', 'Invalid room details.');
        return;
      }
      const { roomCode, nickname } = data;
      
      if (!rooms.has(roomCode)) {
        socket.emit('error', 'Room not found. Check the 6-digit code.');
        return;
      }

      const room = rooms.get(roomCode);
      
      // Limit to max 3 players
      const playerExists = room.players.find(p => p.id === socket.id);
      if (!playerExists) {
        const activePlayersCount = room.players.length;
        if (activePlayersCount >= 3) {
          log('WARN', `Rejecting user ${nickname || socket.id} - Room ${roomCode} is full (3/3)`);
          socket.emit('error', 'Room is full (Maximum 3 players allowed).');
          return;
        }
        room.players.push({
          id: socket.id,
          name: nickname || `Player_${socket.id.substring(0, 4)}`,
          isReady: false,
          isConnected: true
        });
      } else {
        playerExists.isConnected = true;
      }

      socketToUser.set(socket.id, { roomCode, nickname });
      socket.join(roomCode);
      room.lastUpdatedTime = Date.now();

      const responseRoom = { ...room };
      delete responseRoom.countdownInterval;

      socket.emit('roomJoined', responseRoom);
      socket.to(roomCode).emit('roomUpdated', responseRoom);
      
      log('INFO', `Player joined room`, { roomCode, nickname, socketId: socket.id, totalPlayers: room.players.length });
    } catch (err) {
      log('ERROR', 'Error joining room', err.message);
      socket.emit('error', 'Failed to join room. Please try again.');
    }
  });

  // Toggle ready status
  socket.on('toggleReady', (isReady) => {
    try {
      const user = socketToUser.get(socket.id);
      if (!user) return;

      const { roomCode } = user;
      const room = rooms.get(roomCode);
      if (!room) return;

      const player = room.players.find(p => p.id === socket.id);
      if (player) {
        player.isReady = isReady;
      }
      room.lastUpdatedTime = Date.now();

      const responseRoom = { ...room };
      delete responseRoom.countdownInterval;

      io.to(roomCode).emit('roomUpdated', responseRoom);
      log('INFO', `Ready status updated`, { roomCode, player: player?.name, isReady });

      // Check if all players are ready to start countdown (minimum 2 players)
      const allReady = room.players.length >= 2 && room.players.every(p => p.isReady);
      if (allReady) {
        startCountdown(roomCode);
      }
    } catch (err) {
      log('ERROR', 'Error toggling ready status', err.message);
    }
  });

  // Synchronize media playback events (PLAY, PAUSE, SEEK, SPEED, AUTO_SYNC)
  socket.on('mediaEvent', (data) => {
    try {
      if (!data) return;
      const user = socketToUser.get(socket.id);
      if (!user) return;

      const { roomCode } = user;
      const room = rooms.get(roomCode);
      if (!room) return;

      // Update server state if the sender is the host
      if (room.hostId === socket.id) {
        if (typeof data.positionMs === 'number') {
          room.lastPositionMs = data.positionMs;
          
          // Save watch progress for Continue Watching
          if (data.positionMs > 0 && room.videoUrl) {
            roomProgressCache.set(room.videoUrl, {
              positionMs: data.positionMs,
              updatedAt: Date.now()
            });
          }
        }
        if (data.action === 'PLAY') {
          room.isPlaying = true;
        } else if (data.action === 'PAUSE') {
          room.isPlaying = false;
        }
      }
      room.lastUpdatedTime = Date.now();

      const payload = {
        action: data.action,
        positionMs: data.positionMs,
        speed: data.speed || 1.0,
        senderId: socket.id,
        timestamp: data.timestamp || Date.now()
      };

      // Broadcast to other players in the room
      socket.to(roomCode).emit('syncMedia', payload);
      
      // Prevent flood logs for periodic AUTO_SYNC
      if (data.action !== 'AUTO_SYNC') {
        log('DEBUG', `Media Event`, { roomCode, action: data.action, position: data.positionMs, sender: socket.id });
      }
    } catch (err) {
      log('ERROR', 'Error in media event synchronization', err.message);
    }
  });

  // Disconnection handler
  socket.on('disconnect', () => {
    try {
      log('INFO', `User disconnected: ${socket.id}`);
      const user = socketToUser.get(socket.id);
      if (!user) return;

      const { roomCode } = user;
      socketToUser.delete(socket.id);

      const room = rooms.get(roomCode);
      if (!room) return;

      // Keep last watch position in cache before removing the user/room
      if (room.hostId === socket.id && room.lastPositionMs > 0 && room.videoUrl) {
        roomProgressCache.set(room.videoUrl, {
          positionMs: room.lastPositionMs,
          updatedAt: Date.now()
        });
      }

      // Remove player
      room.players = room.players.filter(p => p.id !== socket.id);
      room.lastUpdatedTime = Date.now();

      if (room.players.length === 0) {
        // Clear countdown interval if exists
        if (room.countdownInterval) {
          clearInterval(room.countdownInterval);
        }
        rooms.delete(roomCode);
        log('INFO', `Room deleted (no active players left)`, { roomCode });
      } else {
        // If host disconnected, assign new host
        if (room.hostId === socket.id) {
          room.hostId = room.players[0].id;
          log('INFO', `Host disconnected. New host assigned`, { roomCode, newHost: room.players[0].name });
        }

        const responseRoom = { ...room };
        delete responseRoom.countdownInterval;

        io.to(roomCode).emit('roomUpdated', responseRoom);
        log('INFO', `Updated room state on player disconnect`, { roomCode, remainingPlayers: room.players.length });
      }
    } catch (err) {
      log('ERROR', 'Error handling disconnect', err.message);
    }
  });
});

// Periodic automated sweep to clean up dead or idle rooms
setInterval(() => {
  try {
    const now = Date.now();
    for (const [roomCode, room] of rooms.entries()) {
      // 1. Clean up empty rooms
      if (!room.players || room.players.length === 0) {
        log('INFO', `[Cleanup] Empty room ${roomCode} found. Deleting.`);
        if (room.countdownInterval) clearInterval(room.countdownInterval);
        rooms.delete(roomCode);
        continue;
      }

      // 2. Clean up extremely idle rooms (e.g. 2 hours with no user interaction or media sync)
      const idleDuration = now - (room.lastUpdatedTime || room.createdAt || now);
      if (idleDuration > 2 * 60 * 60 * 1000) {
        log('INFO', `[Cleanup] Room ${roomCode} has been idle for more than 2 hours. Deleting.`);
        if (room.countdownInterval) clearInterval(room.countdownInterval);
        io.to(roomCode).emit('error', 'Room closed due to prolonged inactivity.');
        rooms.delete(roomCode);
      }
    }
  } catch (err) {
    console.error('Error during room cleanup sweeps:', err);
  }
}, 60000); // Run sweep every 60 seconds

server.listen(PORT, () => {
  console.log(`=================================================`);
  console.log(`🚀 Production SyncPlay Server running on port ${PORT}`);
  console.log(`🔗 Local Access: http://localhost:${PORT}`);
  console.log(`🧹 Periodic Automated Cleanup Active (60s)`);
  console.log(`💾 Continue Watching Cache Active`);
  console.log(`=================================================`);
});
