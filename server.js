// ═══════════════════════════════════════════════════════════════
// IPL MEGA AUCTION SIMULATOR — Node.js + Socket.io Server
// ═══════════════════════════════════════════════════════════════
// Run: node server.js
// Then open: http://localhost:3000
// ═══════════════════════════════════════════════════════════════

const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const path = require('path');
const fs = require('fs');

const app = express();
const server = http.createServer(app);
const io = new Server(server, { cors: { origin: '*' } });

app.use(express.static(path.join(__dirname, 'public')));
app.get('/', (req, res) => res.sendFile(path.join(__dirname, 'public', 'index.html')));

// ═══════════════════════════════════════════════════════════════
// GAME STATE (Server is Truth)
// ═══════════════════════════════════════════════════════════════
const BASE_PRICES = { A: 50, B: 30, C: 15 };
const BID_INCREMENT = 20;
const STARTING_PURSE = 2000;
const TIMER_DURATION = 15;
const MAX_PLAYERS = 11;

let gameState = createFreshState();
let timerInterval = null;
let bidQueue = []; // Request queue for concurrency
let processingBid = false;

function createFreshState() {
  return {
    phase: 'waiting', // waiting | auction | ended
    teams: {},
    playerQueue: [],
    currentIdx: 0,
    currentBid: 0,
    currentBidder: null,
    timerValue: TIMER_DURATION,
    paused: false,
    lastSoldRecord: null,
    soldCount: 0,
    unsoldCount: 0,
    bidLog: [],
    adminId: null,
  };
}

// Full player pool (same as HTML version)
const PLAYER_POOL = require('./players.js');

function shufflePlayers(pool) {
  const catOrder = { A: 0, B: 1, C: 2 };
  return [...pool].sort((a, b) => {
    const ca = catOrder[a.c], cb = catOrder[b.c];
    if (ca !== cb) return ca - cb;
    return Math.random() - 0.5;
  });
}

// ═══════════════════════════════════════════════════════════════
// TIMER (Server-Authoritative)
// ═══════════════════════════════════════════════════════════════
function startServerTimer() {
  clearInterval(timerInterval);
  gameState.timerValue = TIMER_DURATION;
  io.emit('TIMER_TICK', { value: gameState.timerValue });

  timerInterval = setInterval(() => {
    if (gameState.paused || gameState.phase !== 'auction') return;
    gameState.timerValue--;
    io.emit('TIMER_TICK', { value: gameState.timerValue });

    if (gameState.timerValue <= 0) {
      clearInterval(timerInterval);
      handleTimerEnd();
    }
  }, 1000);
}

function handleTimerEnd() {
  const player = gameState.playerQueue[gameState.currentIdx];
  if (!player) return;

  if (gameState.currentBidder) {
    soldPlayer(player, gameState.currentBidder, gameState.currentBid);
  } else {
    unsoldPlayer(player);
  }
}

function soldPlayer(player, bidder, price) {
  const team = gameState.teams[bidder];
  if (team) {
    team.purse -= price;
    team.players.push({ ...player, soldPrice: price });
  }
  gameState.lastSoldRecord = { player, bidder, price, idx: gameState.currentIdx };
  gameState.soldCount++;
  addLog(`🔨 SOLD: ${player.n} → ${team?.name} for ₹${price}`, 'sold');
  io.emit('PLAYER_SOLD', { player, bidder, price, teams: gameState.teams });
  setTimeout(() => moveToNext(), 3000);
}

function unsoldPlayer(player) {
  gameState.unsoldCount++;
  addLog(`❌ UNSOLD: ${player.n}`, 'unsold');
  io.emit('PLAYER_UNSOLD', { player, teams: gameState.teams });
  setTimeout(() => moveToNext(), 2000);
}

function moveToNext() {
  gameState.currentIdx++;
  gameState.currentBid = 0;
  gameState.currentBidder = null;

  if (gameState.currentIdx >= gameState.playerQueue.length) {
    gameState.phase = 'ended';
    io.emit('AUCTION_END', { teams: gameState.teams, soldCount: gameState.soldCount, unsoldCount: gameState.unsoldCount });
    return;
  }

  io.emit('NEXT_PLAYER', {
    idx: gameState.currentIdx,
    player: gameState.playerQueue[gameState.currentIdx],
    soldCount: gameState.soldCount,
    unsoldCount: gameState.unsoldCount,
  });
  startServerTimer();
}

// ═══════════════════════════════════════════════════════════════
// BID QUEUE (Concurrency Handler)
// ═══════════════════════════════════════════════════════════════
function enqueueBid(bidRequest) {
  bidQueue.push(bidRequest);
  if (!processingBid) processBidQueue();
}

function processBidQueue() {
  if (bidQueue.length === 0) { processingBid = false; return; }
  processingBid = true;
  const bid = bidQueue.shift();

  // Validate
  if (bid.playerIdx !== gameState.currentIdx) {
    io.to(bid.socketId).emit('BID_REJECTED', { reason: 'Player changed' });
    processBidQueue(); return;
  }

  const team = gameState.teams[bid.teamId];
  if (!team) { processBidQueue(); return; }

  const player = gameState.playerQueue[gameState.currentIdx];
  const basePrice = BASE_PRICES[player.c];
  const expectedBid = gameState.currentBid === 0 ? basePrice : gameState.currentBid + BID_INCREMENT;

  if (bid.amount < expectedBid) {
    io.to(bid.socketId).emit('BID_REJECTED', { reason: 'Bid too low (someone was faster)' });
    processBidQueue(); return;
  }
  if (team.purse < expectedBid) {
    io.to(bid.socketId).emit('BID_REJECTED', { reason: 'Insufficient purse' });
    processBidQueue(); return;
  }
  if (team.players.length >= MAX_PLAYERS) {
    io.to(bid.socketId).emit('BID_REJECTED', { reason: 'Squad full' });
    processBidQueue(); return;
  }
  if (gameState.currentBidder === bid.teamId) {
    io.to(bid.socketId).emit('BID_REJECTED', { reason: 'Already highest bidder' });
    processBidQueue(); return;
  }
  if (gameState.paused) {
    io.to(bid.socketId).emit('BID_REJECTED', { reason: 'Auction paused' });
    processBidQueue(); return;
  }

  // Accept bid
  gameState.currentBid = expectedBid;
  gameState.currentBidder = bid.teamId;
  addLog(`${team.name} bid ₹${expectedBid}`, 'bid');

  io.emit('BID_CONFIRMED', {
    teamId: bid.teamId,
    amount: expectedBid,
    playerIdx: gameState.currentIdx,
    teams: gameState.teams,
  });

  // Reset timer
  startServerTimer();
  processBidQueue();
}

function addLog(text, type) {
  gameState.bidLog.unshift({ text, type, time: new Date().toLocaleTimeString() });
  if (gameState.bidLog.length > 50) gameState.bidLog.pop();
  io.emit('BID_LOG_UPDATE', gameState.bidLog.slice(0, 20));
}

// ═══════════════════════════════════════════════════════════════
// SOCKET EVENTS
// ═══════════════════════════════════════════════════════════════
io.on('connection', (socket) => {
  console.log(`[CONNECT] ${socket.id}`);

  // Send current state on connect (reconnection support)
  socket.emit('FULL_STATE', {
    phase: gameState.phase,
    teams: gameState.teams,
    playerQueue: gameState.playerQueue,
    currentIdx: gameState.currentIdx,
    currentBid: gameState.currentBid,
    currentBidder: gameState.currentBidder,
    timerValue: gameState.timerValue,
    paused: gameState.paused,
    soldCount: gameState.soldCount,
    unsoldCount: gameState.unsoldCount,
    bidLog: gameState.bidLog,
    adminId: gameState.adminId,
  });

  socket.on('TEAM_JOIN', ({ teamName, wantsAdmin }) => {
    const teamId = 'team_' + socket.id;
    const colorIdx = Object.keys(gameState.teams).length;
    const colors = ['#00d4ff','#ff3b5c','#ffd700','#00ff87','#ff6b00','#a855f7','#f97316','#06b6d4'];

    gameState.teams[teamId] = {
      name: teamName,
      purse: STARTING_PURSE,
      players: [],
      rtmUsed: false,
      color: colors[colorIdx % colors.length],
      socketId: socket.id,
    };

    if (!gameState.adminId || wantsAdmin) {
      gameState.adminId = teamId;
      socket.emit('YOU_ARE_ADMIN', { teamId });
    }

    socket.teamId = teamId;
    io.emit('TEAM_LIST_UPDATE', { teams: gameState.teams, adminId: gameState.adminId });
    socket.emit('YOUR_TEAM_ID', { teamId });
    console.log(`[JOIN] ${teamName} (${teamId})`);
  });

  socket.on('START_AUCTION', () => {
    if (socket.teamId !== gameState.adminId) return;
    if (Object.keys(gameState.teams).length < 1) return;

    gameState.playerQueue = shufflePlayers(PLAYER_POOL);
    gameState.phase = 'auction';
    gameState.currentIdx = 0;
    gameState.currentBid = 0;
    gameState.currentBidder = null;

    io.emit('AUCTION_STARTED', {
      playerQueue: gameState.playerQueue,
      currentPlayer: gameState.playerQueue[0],
      teams: gameState.teams,
    });
    startServerTimer();
  });

  socket.on('PLACE_BID', ({ amount, playerIdx }) => {
    if (!socket.teamId) return;
    enqueueBid({ socketId: socket.id, teamId: socket.teamId, amount, playerIdx });
  });

  socket.on('USE_RTM', () => {
    if (!socket.teamId || !gameState.lastSoldRecord) return;
    const { player, bidder, price } = gameState.lastSoldRecord;
    const team = gameState.teams[socket.teamId];
    if (!team || team.rtmUsed || bidder === socket.teamId || team.purse < price) return;
    if (team.players.length >= MAX_PLAYERS) return;

    team.rtmUsed = true;
    team.purse -= price;
    team.players.push({ ...player, soldPrice: price, rtm: true });

    const prevTeam = gameState.teams[bidder];
    if (prevTeam) {
      prevTeam.purse += price;
      prevTeam.players = prevTeam.players.filter(p => p.n !== player.n);
    }

    addLog(`⚡ RTM: ${team.name} used RTM on ${player.n} for ₹${price}`, 'rtm');
    io.emit('RTM_CONFIRMED', { byTeam: socket.teamId, player, price, fromTeam: bidder, teams: gameState.teams });
  });

  socket.on('ADMIN_PAUSE', () => {
    if (socket.teamId !== gameState.adminId) return;
    gameState.paused = !gameState.paused;
    io.emit('PAUSED', { paused: gameState.paused });
  });

  socket.on('ADMIN_UNDO', () => {
    if (socket.teamId !== gameState.adminId || !gameState.lastSoldRecord) return;
    const { player, bidder, price } = gameState.lastSoldRecord;
    const team = gameState.teams[bidder];
    if (team) {
      team.purse += price;
      team.players = team.players.filter(p => p.n !== player.n);
    }
    gameState.soldCount = Math.max(0, gameState.soldCount - 1);
    gameState.currentIdx = Math.max(0, gameState.currentIdx - 1);
    gameState.currentBid = 0;
    gameState.currentBidder = null;
    gameState.lastSoldRecord = null;

    addLog(`↩ UNDO: ${player.n} returned to pool`, 'unsold');
    io.emit('UNDO_CONFIRMED', { player, teams: gameState.teams, idx: gameState.currentIdx });
    startServerTimer();
  });

  socket.on('ADMIN_SKIP', () => {
    if (socket.teamId !== gameState.adminId) return;
    clearInterval(timerInterval);
    unsoldPlayer(gameState.playerQueue[gameState.currentIdx]);
  });

  socket.on('ADMIN_END', () => {
    if (socket.teamId !== gameState.adminId) return;
    clearInterval(timerInterval);
    gameState.phase = 'ended';
    io.emit('AUCTION_END', { teams: gameState.teams, soldCount: gameState.soldCount, unsoldCount: gameState.unsoldCount });
  });

  socket.on('ADMIN_RESET', () => {
    if (socket.teamId !== gameState.adminId) return;
    clearInterval(timerInterval);
    gameState = createFreshState();
    bidQueue = [];
    io.emit('GAME_RESET');
  });

  socket.on('disconnect', () => {
    console.log(`[DISCONNECT] ${socket.id}`);
    // Team stays in state — allows reconnection
  });
});

// ═══════════════════════════════════════════════════════════════
// START SERVER
// ═══════════════════════════════════════════════════════════════
const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`\n🏏 IPL Mega Auction Server running on http://localhost:${PORT}\n`);
  console.log(`📡 Share this URL with all players on your network!`);
  console.log(`\nFor LAN play, share: http://<your-ip>:${PORT}`);
});