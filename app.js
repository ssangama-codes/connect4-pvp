'use strict';

/* Connect 4 — public PvP over an anonymous MQTT relay.
   No custom server: one peer is the host and is authoritative for the
   rules (same logic as game.js), the other peer sends requests. The
   relay only forwards messages. */

const COLS = 7;
const ROWS = 6;
const CODE_ALPHABET = 'ABCDEFGHJKMNPQRSTUVWXYZ23456789';
const TOPIC_PREFIX = 'c4v2';
// HiveMQ first: unlike EMQX's anonymous broker it delivers retained
// messages, which we rely on for presence and state snapshots. Mosquitto
// is the retained-capable fallback, EMQX is last (no retained).
const BROKERS = [
  'wss://broker.hivemq.com:8884/mqtt',
  'wss://test.mosquitto.org:8081/mqtt',
  'wss://broker.emqx.io:8084/mqtt',
];
const HEARTBEAT_MS = 5000;
const STALE_MS = 12000;
const JOIN_TIMEOUT_MS = 6000;

function uuid() {
  if (window.crypto && window.crypto.randomUUID) return window.crypto.randomUUID();
  return 'x-' + Math.random().toString(36).slice(2) + Date.now().toString(36);
}
function genCode() {
  let s = '';
  for (let i = 0; i < 6; i += 1) s += CODE_ALPHABET[Math.floor(Math.random() * CODE_ALPHABET.length)];
  return s;
}
function topic(room, kind, peerId) {
  return `${TOPIC_PREFIX}/${room}/${kind}${peerId ? '/' + peerId : ''}`;
}

// ------------------------------------------------------------------ DOM
const $ = (id) => document.getElementById(id);
const lobbyEl = $('lobby'), gameEl = $('game');
const nameInput = $('name-input'), codeInput = $('code-input'), lobbyError = $('lobby-error');
const boardEl = $('board'), previewRowEl = $('preview-row'), statusEl = $('status');
const playersEl = $('players'), connEl = $('conn-status'), toastEl = $('toast');
const rematchBtn = $('rematch-btn'), rematchNote = $('rematch-note');
const lobbyRoomEl = $('room-code');

let client = null;
let brokerIdx = 0;
let peerId = null; // per-room, persisted
let role = null; // 'host' | 'guest'
let mySeat = 0;
let myName = null;
let myConnId = uuid(); // per page load, pairs with seq for dedupe
let seq = 0;
let state = null; // latest authoritative state
let game = null; // host-only authoritative game object
let rematchRequests = new Set();
let wins = [0, 0];
let players = [null, null]; // [{name, peerId, connected, seqs} per seat]
let lastHostMsgAt = 0;
let lastGuestBeatAt = 0;
let hostPeerId = null;
let guestPeerId = null;
let joined = false;
let creating = false;
let claimNames = new Map(); // peerId -> presence payload (retained claims)
let seenIncoming = new Set();
let outboundPending = {};
let heartTimer = null;
let guardTimer = null;
let selectedCol = 3, hoverCol = null, prevBoardKey = '';

function tokenKey(roomCode) { return `connect4-peer:${roomCode}`; }
function sessionKey() { return 'connect4-public-session'; }

function showToast(msg) {
  toastEl.textContent = msg; toastEl.hidden = false;
  clearTimeout(showToast.timer);
  showToast.timer = setTimeout(() => { toastEl.hidden = true; }, 4000);
}
function setConn(text, cls) { connEl.textContent = text; connEl.className = `conn ${cls || ''}`; }
function now() { return Date.now(); }

// ------------------------------------------------------------------ MQTT
function mqttOptions(room) {
  return {
    clientId: peerId,
    username: '',
    password: '',
    clean: true,
    keepAlive: 15,
    reconnectPeriod: 1500,
    connectTimeout: 7000,
    will: {
      topic: topic(room, 'presence', peerId),
      payload: JSON.stringify({ senderId: peerId, seat: mySeat, name: myName, connected: false, status: 'offline', at: now() }),
      retain: true, qos: 1,
    },
  };
}

function subscribeToRoom() {
  if (!client) return;
  const room = client._room;
  if (!room) return;
  client.subscribe(topic(room, 'presence', '+'), { qos: 1 }, (err) => { if (window.__dbg) console.log('[c4] sub presence', room, err && err.message); });
  client.subscribe(topic(room, 'direct', peerId), { qos: 1 }, (err) => { if (window.__dbg) console.log('[c4] sub direct', peerId, err && err.message); });
  if (role === 'host') {
    client.subscribe(topic(room, 'control'), { qos: 1 }, (err) => { if (window.__dbg) console.log('[c4] sub control', err && err.message); });
  } else if (role === 'guest') {
    client.subscribe(topic(room, 'host'), { qos: 1 }, (err) => { if (window.__dbg) console.log('[c4] sub host', err && err.message); });
  } else {
    client.subscribe(topic(room, 'control'), { qos: 1 }, (err) => { if (window.__dbg) console.log('[c4] sub control2', err && err.message); });
    client.subscribe(topic(room, 'host'), { qos: 1 }, (err) => { if (window.__dbg) console.log('[c4] sub host2', err && err.message); });
  }
}

function publish(topicStr, payload, retain) {
  if (!client || !client.connected) return false;
  try {
    client.publish(topicStr, JSON.stringify(payload), { qos: 1, retain: !!retain }, () => {});
    return true;
  } catch { return false; }
}
function publishRaw(topicStr, raw, retain) {
  if (!client || !client.connected) return false;
  try { client.publish(topicStr, raw, { qos: 1, retain: !!retain }, () => {}); return true; } catch { return false; }
}

function publishPresence() {
  if (!state) return;
  if (window.__dbg) console.log('[c4] publishPresence', state.roomCode, mySeat, peerId);
  publish(topic(state.roomCode, 'presence', peerId), {
    senderId: peerId, seat: mySeat, name: myName, connected: true, status: 'online', at: now(),
  }, true);
}

function connectBroker(room) {
  return new Promise((resolve, reject) => {
    let tried = brokerIdx;
    const url = BROKERS[tried];
    if (!url) return reject(new Error('relay unavailable'));
    const next = window.mqtt.connect(url, mqttOptions(room));
    next._room = room;
    let done = false;
    next.on('connect', () => {
      if (window.__dbg) console.log('[c4] connected broker', url, 'room', room);
      if (done) return;
      done = true;
      if (client && client !== next) { try { client.end(true); } catch {} }
      client = next;
      brokerIdx = tried;
      // rewire handlers
      next.on('message', onMqttMessage);
      next.on('offline', () => setConn('Reconnecting…', 'bad'));
      next.on('reconnect', () => setConn('Reconnecting…', 'bad'));
      next.on('close', () => { if (state && !gameEl.hidden) setConn('Reconnecting…', 'bad'); });
      subscribeToRoom();
      onReconnectLive(next);
      resolve(next);
    });
    next.on('error', (err) => {
      if (!done) {
        done = true;
        brokerIdx = tried + 1;
        connectBroker(room).then(resolve, reject);
      } else {
        // leave connect error to the MQTT reconnect cycle
      }
    });
  });
}

function onReconnectLive(next) {
  // MQTT's connect event fires on first connect and reconnect alike —
  // only re-announce on actual reconnects (the join/create flows do the
  // first announcement themselves).
  const was = !!next._hasConnectedBefore;
  next._hasConnectedBefore = true;
  if (!was) return;
  if (state) {
    setTimeout(() => {
      publishPresence();
      if (role === 'host') publishHostState();
      else if (role === 'guest') sendHello();
    }, 100);
  }
}

// ------------------------------------------------------------------ State
function publicState() {
  const gamePayload = game ? {
    board: game.board.map((r) => [...r]),
    currentPlayer: game.currentPlayer,
    status: game.status,
    winner: game.winner,
    draw: game.draw,
    winningCells: [...game.winningCells],
    lastMove: game.lastMove ? { ...game.lastMove } : null,
  } : null;
  return {
    roomCode: state.roomCode, hostId: hostPeerId, guestId: guestPeerId, ...gamePayload,
    players: players.map((p, i) => p ? { seat: i + 1, name: p.name, connected: p.connected, wins: wins[i] } : null),
    rematchRequestedBy: [...rematchRequests],
  };
}

function applyState(newState) {
  state = newState;
  if (mySeat === 0) mySeat = newState.you || mySeat;
  lastHostMsgAt = now();
  saveSession();
  render();
}

function publishHostState() {
  if (!client || !state) return null;
  const st = publicState();
  st.msgSeq = (publishHostState.seq = (publishHostState.seq || 0) + 1);
  st.hostStateSeq = st.msgSeq;
  state = st;
  publish(topic(state.roomCode, 'host'), { type: 'state', state: st, senderId: peerId }, true);
  // host does not render via its own broadcast (it ignores it by role)
  render();
  return st;
}

function saveSession() {
  try {
    if (!state) return;
    const session = {
      roomCode: state.roomCode, role, peerId, myName, mySeat,
      hostPeerId, guestId: guestPeerId, wins, hostSeq: publishHostState.seq || (state.hostStateSeq || 0), game: game ? { board: game.board, currentPlayer: game.currentPlayer, firstPlayer: game.firstPlayer, status: game.status, winner: game.winner, draw: game.draw, winningCells: game.winningCells, moves: game.moves, lastMove: game.lastMove } : null,
      players: players.map((p) => p ? { name: p.name, peerId: p.peerId, connected: p.connected } : null),
      rematchRequestedBy: [...rematchRequests],
    };
    window.localStorage.setItem(sessionKey(), JSON.stringify(session));
    window.localStorage.setItem(tokenKey(state.roomCode), peerId);
    window.localStorage.setItem('connect4-name', myName || '');
  } catch {}
}
function loadSession() {
  try {
    const raw = window.localStorage.getItem(sessionKey());
    return raw ? JSON.parse(raw) : null;
  } catch { return null; }
}
function clearSession() {
  try { window.localStorage.removeItem(sessionKey()); } catch {}
}
function removePeerToken(room) {
  try { window.localStorage.removeItem(tokenKey(room)); } catch {}
}

// ------------------------------------------------------------------ Host logic
function hostInitRoom(room) {
  role = 'host';
  state = { roomCode: room };
  hostPeerId = peerId; guestPeerId = null;
  mySeat = 1; game = Connect4.createGame(1);
  game.lastMove = null;
  wins = [0, 0]; players = [{ name: myName, peerId, connected: true }, null];
  rematchRequests = new Set();
  // host must resubscribe to control now that role is known
  subscribeToRoom();
  publishHostState();
  paintInitialAfterCreate();
}

function guestSeesPresence(presence) {
  // presence handling is shared below
}

function handleGuestJoin(hello) {
  if (guestPeerId && guestPeerId !== hello.senderId) {
    publish(topic(state.roomCode, 'direct', hello.senderId), { type: 'error', message: 'Room is full.', seq: hello.seq, connId: hello.connId, from: peerId }, false);
    return;
  }
  if (game.status === 'finished' || game.status === 'playing') {
    // Re-joining guest keeps seat
    guestPeerId = hello.senderId;
    players[1] = { name: hello.name, peerId: hello.senderId, connected: true };
  } else {
    guestPeerId = hello.senderId;
    players[1] = { name: hello.name, peerId: hello.senderId, connected: true };
  }
  // If guest reconnects mid-game, they retain their own wins
  saveSession();
  publish(topic(state.roomCode, 'direct', hello.senderId), { type: 'joined', seat: 2, hostId: peerId, name: hello.name }, false);
  publishHostState();
}

function hostHandleMove(msg) {
  if (!guestPeerId || msg.senderId !== guestPeerId && msg.senderId !== peerId) {
    publish(topic(state.roomCode, 'direct', msg.senderId), { type: 'error', message: 'Room is full or seat not assigned.', seq: msg.seq, connId: msg.connId }, false); return;
  }
  const player = msg.senderId === peerId ? 1 : 2;
  let row;
  try {
    row = Connect4.dropDisc(game, msg.column, player);
  } catch (err) {
    publish(topic(state.roomCode, 'direct', msg.senderId), { type: 'error', message: err.message, seq: msg.seq, connId: msg.connId }, false);
    publishHostState();
    return;
  }
  game.lastMove = { row, col: msg.column, player };
  if (game.winner) wins[player - 1] += 1;
  saveSession();
  publishHostState();
}

function hostHandleRematch(msg) {
  if (game.status !== 'finished') {
    publish(topic(state.roomCode, 'direct', msg.senderId), { type: 'error', message: 'The game is not over yet.', seq: msg.seq, connId: msg.connId }, false); return;
  }
  rematchRequests.add(msg.senderId === peerId ? 1 : 2);
  if (rematchRequests.size >= 2) {
    const nextFirst = game.firstPlayer === 1 ? 2 : 1;
    game = Connect4.createGame(nextFirst);
    game.lastMove = null;
    rematchRequests = new Set();
  }
  saveSession();
  publishHostState();
}

function handleControlMessage(payload) {
  if (role !== 'host') return;
  const key = `${payload.connId || ''}:${payload.senderId}:${payload.seq}`;
  if (seenIncoming.has(key)) return; seenIncoming.add(key);
  if (seenIncoming.size > 500) seenIncoming.clear();
  if (payload.type === 'hello') {
    handleGuestJoin(payload);
  } else if (payload.type === 'move') {
    hostHandleMove(payload);
  } else if (payload.type === 'rematch') {
    hostHandleRematch(payload);
  } else if (payload.type === 'leave') {
    if (guestPeerId && payload.senderId === guestPeerId) {
      // free the guest seat, fresh board for the host
      guestPeerId = null; players[1] = null;
      if (game.status !== 'finished') {
        game = Connect4.createGame(1);
        game.lastMove = null; rematchRequests = new Set();
      }
      publishHostState();
    }
  } else if (payload.type === 'guest-heartbeat') {
    lastGuestBeatAt = now();
    if (players[1]) players[1].connected = true;
    // do not republish state on every beat; host's own heartbeat does it
  }
}

function hostDroppedItsGuest() {
  // guest vanished — watch flag only
  if (players[1]) players[1].connected = false;
}

// ------------------------------------------------------------------ Guest logic
let joinTimer = null;
let claimCheck = null;
let hostClaimedAt = 0;

function sendHello() {
  if (!client) return;
  publish(topic(state.roomCode, 'control'), {
    type: 'hello', senderId: peerId, name: myName, seq: nextSeq(), connId: myConnId,
  }, false);
}
function nextSeq() { seq += 1; return seq; }

function sendControl(obj) {
  if (!client) return;
  const msg = { ...obj, senderId: peerId, seq: nextSeq(), connId: myConnId };
  publish(topic(state.roomCode, 'control'), msg, false);
  return msg;
}

// ------------------------------------------------------------------ MQTT inbound
function onMqttMessage(t, payloadBuf, packet) {
  // never let one handler's exception poison the broker message loop
  try {
    onMqttMessageInner(t, payloadBuf, packet);
  } catch (err) {
    if (window.__dbg) console.log('[c4] handler error', err && err.message);
  }
}
function onMqttMessageInner(t, payloadBuf, packet) {
  if (window.__dbg) console.log('[c4] msg', t, payloadBuf.toString().slice(0, 120));
  let msg;
  try { msg = JSON.parse(payloadBuf.toString('utf8')); } catch { return; }
  lastHostMsgAt = now();
  const isRetained = !!(packet && packet.retain);
  const room = state ? state.roomCode : (client ? client._room : null);
  if (room && t.startsWith(`${TOPIC_PREFIX}/${room}/presence/`)) {
    // presence: retained per-peer
    if (msg && msg.senderId) claimNames.set(msg.senderId, msg);
    onPresence(msg);
    return;
  }
  // topic matching with + handling
  if (t === topic(room, 'host')) {
    if (msg.type === 'state' && msg.state) onHostState(msg.state, msg.senderId, isRetained);
    return;
  }
  if (t === topic(room, 'control') && role === 'host') {
    if (msg.type === 'guest-heartbeat') { lastGuestBeatAt = now(); return; }
    handleControlMessage(msg); return;
  }
  if (t === topic(room, 'direct', peerId)) {
    if (msg.type === 'error') {
      if (gameEl.hidden) {
        lobbyError.textContent = msg.message; lobbyError.hidden = false;
      } else {
        showToast(msg.message);
      }
    } else if (msg.type === 'joined') {
      mySeat = msg.seat; joined = true;
      saveSession();
      render();
    }
    return;
  }
}

function onPresence(p) {
  if (!state) return;
  if (p.seat === 1 && p.senderId !== peerId) {
    hostPeerId = p.senderId;
  }
  if (p.seat === 2 && (!guestPeerId || p.senderId === guestPeerId)) guestPeerId = p.senderId;
  // presence layers for players
  const seat = p.seat;
  if (seat === 1 || seat === 2) {
    if (p.connected === false) {
      if (!players[seat - 1]) players[seat - 1] = { name: p.name, peerId: p.senderId, connected: false };
      else players[seat - 1].connected = false;
      if (seat === 1 && role === 'guest') {
        // host offline
        render();
      }
      if (seat === 2 && role === 'host') publishHostState();
    } else {
      if (!players[seat - 1]) players[seat - 1] = { name: p.name, peerId: p.senderId, connected: true };
      else { players[seat - 1].name = p.name || players[seat - 1].name; players[seat - 1].connected = true; }
    }
  }
  if (state) render();
}

function onHostState(newState, senderId, isRetained) {
  if (role !== 'guest') return;
  const prevSeq = state && state.hostStateSeq ? state.hostStateSeq : 0;
  const newSeq = newState.hostStateSeq || newState.msgSeq || 0;
  if (isRetained) {
    // a retained state is just the room's last snapshot — render it, but
    // do not count it as a join: the host must answer our hello live.
    state = { ...state, ...newState };
    render();
    return;
  }
  if (newSeq <= prevSeq && joined) {
    state = { ...state, ...newState };
    render();
    return;
  }
  // fresh (non-retained) state — joins are accepted
  joined = true;
  applyState(newState);
  if (joinTimer) { clearTimeout(joinTimer); joinTimer = null; }
  lobbyEl.hidden = true; gameEl.hidden = false; lobbyError.hidden = true;
  setConn('Connected', 'ok');
  startTimers(); publishPresence();
}

// heartbeat loops
function startTimers() {
  if (heartTimer) return;
  heartTimer = setInterval(() => {
    if (!state || !client || !client.connected) return;
    if (role === 'host') {
      // publish current state (heartbeat) with fresh seq
      publishHostState();
    } else {
      publish(topic(state.roomCode, 'control'), { type: 'guest-heartbeat', senderId: peerId, seq: nextSeq(), connId: myConnId }, false);
    }
  }, HEARTBEAT_MS);
  guardTimer = setInterval(() => {
    if (!client || !state) return;
    if (role === 'guest' && lastHostMsgAt && now() - lastHostMsgAt > STALE_MS) {
      setConn('Reconnecting…', 'bad');
      // force MQTT client to try reconnecting in case it stuck
      try { if (client.connected) client.end(true); } catch {}
    }
    if (role === 'host' && lastGuestBeatAt && now() - lastGuestBeatAt > STALE_MS) {
      if (players[1]) players[1].connected = false;
      render();
    }
  }, 2000);
}

// ------------------------------------------------------------------ UI rendering
function discName(v) { return v === 1 ? 'Red' : v === 2 ? 'Yellow' : 'empty'; }
function boardKey(b) { return b.map((r) => r.join('')).join('/'); }
function playerName(n) { return state && state.players[n - 1] ? state.players[n - 1].name : `Player ${n}`; }
function isMyTurn() {
  return state && state.status === 'playing' && state.currentPlayer === mySeat
    && state.players.every((p) => p && p.connected);
}
function inviteLink(roomCode) {
  const url = new URL(window.location.protocol + '//' + window.location.host + window.location.pathname);
  url.searchParams.set('room', roomCode);
  return url.toString();
}
function updateShareLinks() {
  const link = $('share-link');
  const addr = $('share-address-link');
  const origin = window.location.origin + window.location.pathname;
  if (addr) { addr.textContent = origin; addr.href = origin; }
  if (link) {
    const l = state ? inviteLink(state.roomCode) : origin;
    link.textContent = l; link.href = l;
  }
  const notice = $('localhost-notice');
  if (notice) notice.hidden = !['localhost', '127.0.0.1', '::1'].includes(window.location.hostname);
}
function render() {
  if (!state || !state.board || !state.players) return;
  lobbyRoomEl.textContent = state.roomCode;
  updateShareLinks();
  playersEl.innerHTML = '';
  state.players.forEach((p, i) => {
    const num = i + 1;
    const card = document.createElement('div');
    card.className = 'player' + (state.status === 'playing' && state.currentPlayer === num ? ' turn' : '');
    const name = p ? p.name : 'Waiting for player…';
    const meta = p ? `${num === mySeat ? 'You · ' : ''}${p.wins} win${p.wins === 1 ? '' : 's'}${p.connected ? '' : ' · disconnected'}` : 'Share the room code';
    const dot = document.createElement('span'); dot.className = `dot p${num}`;
    const nameEl = document.createElement('span'); nameEl.className = 'p-name'; nameEl.textContent = name;
    const metaEl = document.createElement('div'); metaEl.className = 'p-meta'; metaEl.textContent = meta;
    card.append(dot, nameEl, metaEl); playersEl.append(card);
  });
  const opponent = state.players[mySeat === 1 ? 1 : 0];
  if (state.status === 'finished') {
    statusEl.textContent = state.draw ? 'Draw — the board is full.' : state.winner === mySeat ? 'You win!' : `${playerName(state.winner)} wins.`;
  } else if (state.status === 'waiting') {
    statusEl.textContent = 'Waiting for opponent… Share the room code or invite link.';
  } else if (state.status === 'host-left') {
    statusEl.textContent = 'Host left the game.';
  } else if (!opponent) {
    statusEl.textContent = 'Waiting for opponent… Share the room code or invite link.';
  } else if (!opponent.connected) {
    statusEl.textContent = 'Opponent disconnected. Waiting for them to reconnect…';
  } else if (isMyTurn()) {
    statusEl.textContent = 'Your turn — drop a disc.';
  } else {
    statusEl.textContent = `Waiting for ${playerName(state.currentPlayer)}…`;
  }
  renderBoard(); renderPreview();
  const finished = state.status === 'finished';
  rematchBtn.hidden = !finished; rematchNote.hidden = !finished;
  if (finished) {
    const iRequested = state.rematchRequestedBy && state.rematchRequestedBy.includes(mySeat);
    const oppRequested = state.rematchRequestedBy && state.rematchRequestedBy.some((n) => n !== mySeat);
    rematchBtn.disabled = !!iRequested; rematchBtn.textContent = iRequested ? 'Waiting for opponent…' : 'Rematch';
    rematchNote.textContent = oppRequested && !iRequested ? 'Your opponent wants a rematch.' : iRequested ? 'Rematch requested. The next game swaps who starts.' : 'Start a new game. The player who went second starts next.';
  }
}
function renderPreview() {
  previewRowEl.innerHTML = '';
  const showCol = hoverCol !== null ? hoverCol : selectedCol;
  for (let col = 0; col < COLS; col += 1) {
    const slot = document.createElement('div'); slot.className = 'preview-slot';
    const disc = document.createElement('div');
    const colFull = state && state.board[0][col] !== 0;
    disc.className = `preview-disc p${mySeat || 1}` + (isMyTurn() && col === showCol && !colFull ? ' show' : '');
    slot.append(disc); previewRowEl.append(slot);
  }
}
function renderBoard() {
  const key = boardKey(state.board);
  const isNewBoard = key !== prevBoardKey; prevBoardKey = key;
  const winSet = new Set((state.winningCells || []).map((c) => `${c.row},${c.col}`));
  boardEl.innerHTML = '';
  for (let row = 0; row < ROWS; row += 1) for (let col = 0; col < COLS; col += 1) {
    const value = state.board[row][col];
    const cell = document.createElement('button');
    cell.type = 'button'; cell.className = 'cell'; cell.dataset.col = String(col);
    cell.setAttribute('role', 'gridcell');
    cell.setAttribute('aria-label', `Column ${col + 1}, row ${row + 1}, ${discName(value)}`);
    cell.disabled = !isMyTurn();
    if (value !== 0) {
      const disc = document.createElement('div');
      const justDropped = isNewBoard && state.lastMove && state.lastMove.row === row && state.lastMove.col === col;
      disc.className = `disc p${value}` + (winSet.has(`${row},${col}`) ? ' win' : '');
      if (justDropped) { disc.classList.add('drop'); disc.style.setProperty('--drop', `${-(row + 1) * 120}%`); }
      cell.append(disc);
    }
    cell.addEventListener('click', () => drop(col));
    cell.addEventListener('mouseenter', () => { hoverCol = col; highlightColumn(col); renderPreview(); });
    cell.addEventListener('mouseleave', () => { hoverCol = null; highlightColumn(null); renderPreview(); });
    cell.addEventListener('focus', () => { selectedCol = col; renderPreview(); });
    boardEl.append(cell);
  }
  highlightColumn(hoverCol);
}
function highlightColumn(col) {
  boardEl.querySelectorAll('.cell').forEach((cell) => {
    cell.classList.toggle('col-hover', col !== null && Number(cell.dataset.col) === col && isMyTurn());
  });
}
function drop(col) {
  if (!state || !isMyTurn()) return;
  if (state.board[0][col] !== 0) return;
  if (role === 'host') {
    // local authoritative drop
    handleControlMessage({ type: 'move', senderId: peerId, seq: nextSeq(), connId: myConnId, column: col });
  } else {
    sendControl({ type: 'move', column: col });
  }
}

// ------------------------------------------------------------------ Lobby flows
function paintInitialAfterCreate() {
  lobbyEl.hidden = true; gameEl.hidden = false; lobbyError.hidden = true;
  setConn('Connected', 'ok');
  render(); startTimers(); publishPresence();
}
function clearRetained(room) {
  publishRaw(topic(room, 'presence', peerId), '', true);
  publishRaw(topic(room, 'host'), '', true);
}
function leaveGame() {
  if (state && role === 'host') {
    // tell guest the host left, then clear retained
    try { publish(topic(state.roomCode, 'host'), { type: 'state', state: { ...state, status: 'host-left', players: state.players }, senderId: peerId }, false); } catch {}
    clearRetained(state.roomCode);
  } else if (state && role === 'guest') {
    try { sendControl({ type: 'leave', senderId: peerId }); } catch {}
    publishRaw(topic(state.roomCode, 'presence', peerId), '', true);
  }
  const room = state ? state.roomCode : null;
  if (room) removePeerToken(room);
  clearSession();
  state = null; role = null; mySeat = 0; joined = false;
  if (client) { try { client.end(false); } catch {} client = null; }
  gameEl.hidden = true; lobbyEl.hidden = false;
  window.history.replaceState(null, '', window.location.pathname);
}

async function joinRoom(mode) {
  const name = nameInput.value.trim();
  const roomCodeRaw = codeInput.value.trim().toUpperCase();
  if (!name) { lobbyError.textContent = 'Enter a display name.'; lobbyError.hidden = false; nameInput.focus(); return; }
  if (mode === 'join' && !roomCodeRaw) { lobbyError.textContent = 'Enter a room code to join.'; lobbyError.hidden = false; codeInput.focus(); return; }
  lobbyError.hidden = true;
  myName = name;
  const room = mode === 'join' ? roomCodeRaw : '';
  // resolve persistent peerId per room (or fresh for a new host)
  if (mode === 'join') {
    peerId = window.localStorage.getItem(tokenKey(room)) || uuid();
  } else {
    peerId = uuid();
  }
  setConn('Connecting…', '');
  if (mode === 'create') {
    await createRoom();
  } else {
    await joinAsGuest(room);
  }
}

async function createRoom() {
  creating = true;
  let tries = 0;
  while (tries < 12) {
    tries += 1;
    const code = genCode();
    peerId = uuid();
    claimNames.clear();
    try {
      await connectBroker(code);
    } catch (e) {
      lobbyError.textContent = 'Relay unavailable — try again.'; lobbyError.hidden = false; setConn('Offline', 'bad'); creating = false; return;
    }
    subscribeToRoom();
    await new Promise((r) => setTimeout(r, 700));
    const claim = claimNames.get(peerId);
    const otherClaim = [...claimNames.values()].find((c) => c.senderId !== peerId && c.connected && c.seat === 1);
    if (otherClaim) {
      // code collision — pick another (graceful end so no will is sent)
      try { client.end(false); } catch {}
      continue;
    }
    // no live host claim — win this code
    hostInitRoom(code);
    creating = false;
    return;
  }
  lobbyError.textContent = 'Could not pick a room code — try again.'; lobbyError.hidden = false;
  creating = false;
}

async function joinAsGuest(room) {
  peerId = window.localStorage.getItem(tokenKey(room)) || uuid();
  role = 'guest';
  state = { roomCode: room };
  mySeat = 0;
  claimNames.clear();
  try {
    await connectBroker(room);
  } catch (e) {
    lobbyError.textContent = 'Relay unavailable — try again.'; lobbyError.hidden = false; return;
  }
  subscribeToRoom();
  // wait for a host claim (retained, or the host's 5s heartbeat if the
  // broker doesn't deliver retained messages)
  const start = now();
  while (now() - start < 6000) {
    if ([...claimNames.values()].some((c) => c.seat === 1 && c.connected)) break;
    await new Promise((r) => setTimeout(r, 200));
  }
  if (![...claimNames.values()].some((c) => c.seat === 1)) {
    lobbyError.textContent = 'Room not found. Check the code.'; lobbyError.hidden = false;
    try { client.end(false); } catch {} client = null; state = null; role = null; return;
  }
  // send hello and wait for fresh state
  setConn('Connecting…', '');
  sendHello();
  joined = false;
  joinTimer = setTimeout(() => {
    if (!joined) {
      lobbyError.textContent = 'Room not found — the host did not answer.'; lobbyError.hidden = false;
      try { client.end(false); } catch {} client = null; state = null; role = null;
    }
  }, JOIN_TIMEOUT_MS);
  // if joined, game will be painted by publishHostState -> onHostState -> render
}

// ------------------------------------------------------------------ Init/resume
function setupButtons() {
  $('create-btn').addEventListener('click', () => joinRoom('create'));
  $('join-btn').addEventListener('click', () => joinRoom('join'));
  codeInput.addEventListener('input', () => { codeInput.value = codeInput.value.toUpperCase().replace(/[^A-Z0-9]/g, ''); });
  codeInput.addEventListener('keydown', (e) => { if (e.key === 'Enter') joinRoom('join'); });
  nameInput.addEventListener('keydown', (e) => { if (e.key === 'Enter') joinRoom('create'); });
  $('copy-btn').addEventListener('click', async () => {
    if (!state) return;
    const link = inviteLink(state.roomCode);
    try { await navigator.clipboard.writeText(link); showToast('Invite link copied.'); } catch { window.prompt('Copy this invite link:', link); }
  });
  $('leave-btn').addEventListener('click', leaveGame);
  rematchBtn.addEventListener('click', () => {
    if (role === 'host') {
      const msg = { type: 'rematch', senderId: peerId, seq: nextSeq(), connId: myConnId };
      handleControlMessage(msg);
    } else if (role === 'guest') {
      sendControl({ type: 'rematch' });
    }
  });
  document.addEventListener('keydown', (e) => {
    if (gameEl.hidden || !state) return;
    if (e.target instanceof HTMLInputElement) return;
    if (/^[1-7]$/.test(e.key)) { selectedCol = Number(e.key) - 1; drop(selectedCol); }
    else if (e.key === 'ArrowLeft') { selectedCol = (selectedCol + COLS - 1) % COLS; renderPreview(); }
    else if (e.key === 'ArrowRight') { selectedCol = (selectedCol + 1) % COLS; renderPreview(); }
    else if ((e.key === 'Enter' || e.key === ' ') && isMyTurn()) { e.preventDefault(); drop(selectedCol); }
  });
}

(function init() {
  setupButtons();
  updateShareLinks();
  const params = new URLSearchParams(window.location.search);
  const room = params.get('room');
  if (room) codeInput.value = room.toUpperCase().replace(/[^A-Z0-9]/g, '').slice(0, 6);
  const savedName = window.localStorage.getItem('connect4-name');
  if (savedName) nameInput.value = savedName;
  nameInput.addEventListener('change', () => { window.localStorage.setItem('connect4-name', nameInput.value.trim()); });
  // resume (same-tab refresh or a returned browser) — only if a game was in progress
  const session = loadSession();
  if (session && session.roomCode && session.myName) {
    // if invite link with a different room, do not auto-resume
    if (!room || room === session.roomCode) {
      nameInput.value = session.myName;
      codeInput.value = session.roomCode;
      peerId = session.peerId;
      myName = session.myName; mySeat = session.mySeat; role = session.role;
      hostPeerId = session.hostPeerId; guestPeerId = session.guestId;
      wins = session.wins || [0, 0];
      publishHostState.seq = session.hostSeq || 0;
      players = session.players && session.players.length ? session.players : [null, null];
      if (session.game) {
        game = { ...session.game, board: session.game.board.map((r) => [...r]) };
      }
      state = { roomCode: session.roomCode, board: game ? game.board : Connect4.createBoard(), currentPlayer: game ? game.currentPlayer : 1, status: game ? game.status : 'playing', winner: game ? game.winner : null, draw: game ? game.draw : false, winningCells: game ? game.winningCells : [], lastMove: game ? game.lastMove : null, players, rematchRequestedBy: session.rematchRequestedBy || [] };
      // connect and answer/resume
      (async () => {
        try {
          await connectBroker(session.roomCode);
          subscribeToRoom();
          publishPresence();
          if (role === 'host') publishHostState();
          else sendHello();
          lobbyEl.hidden = true; gameEl.hidden = false; joined = role !== 'guest';
          startTimers(); render();
        } catch {
          // resume failed — stay in lobby
          state = null; role = null;
        }
      })();
    }
  }
})();
