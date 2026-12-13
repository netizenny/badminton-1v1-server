'use strict';

const http = require('http');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = parseInt(process.env.PORT, 10) || 8080;
const NET_VERSION = 4;
const PARTY_CHARS = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';

let nextPlayerNum = 1;
let nextMatchNum = 1;

/** @type {Map<string, any>} */
const players = new Map();
/** @type {Array<any>} */
const queue = [];
/** @type {Map<string, any>} */
const parties = new Map();
/** @type {Map<string, any>} */
const matches = new Map();

function sanitizeName(raw, fallbackNum) {
  const s = typeof raw === 'string' ? raw.replace(/[\r\n\t]+/g, ' ').trim() : '';
  if (!s) return `Player${String(fallbackNum).padStart(3, '0')}`;
  return s.slice(0, 16);
}

function sendJson(player, obj) {
  if (!player || !player.ws || player.ws.readyState !== WebSocket.OPEN) return;
  try {
    player.ws.send(JSON.stringify(obj));
  } catch (_) {}
}

function broadcastLobby() {
  const online = [];
  for (const p of players.values()) {
    if (!p.authed) continue;
    online.push({ id: p.id, name: p.name, status: p.status });
  }
  const msg = JSON.stringify({ t: 'lobby', online, queued: queue.length });
  for (const p of players.values()) {
    if (!p.authed || p.ws.readyState !== WebSocket.OPEN) continue;
    try { p.ws.send(msg); } catch (_) {}
  }
}

function generatePartyCode() {
  for (let attempt = 0; attempt < 100; attempt++) {
    let code = '';
    for (let i = 0; i < 4; i++) {
      code += PARTY_CHARS[Math.floor(Math.random() * PARTY_CHARS.length)];
    }
    if (!parties.has(code)) return code;
  }
  return null;
}

function sendPartyState(party) {
  if (!party) return;
  const payload = {
    t: 'party',
    code: party.code,
    hostId: party.hostId,
    format: party.format,
    members: party.members.map(m => ({
      id: m.id,
      name: m.name,
      isHost: m.id === party.hostId
    }))
  };
  for (const m of party.members) {
    sendJson(m, payload);
  }
}

function removeFromQueue(player, notify) {
  const idx = queue.findIndex(e => e.player.id === player.id);
  if (idx !== -1) {
    queue.splice(idx, 1);
    if (player.status === 'queue') player.status = 'idle';
    if (notify) sendJson(player, { t: 'unqueued' });
    return true;
  }
  return false;
}

function removeFromParty(player, notifyLeaver) {
  if (!player.partyCode) return false;
  const party = parties.get(player.partyCode);
  player.partyCode = null;
  if (player.status === 'party') player.status = 'idle';

  if (!party) {
    if (notifyLeaver) sendJson(player, { t: 'party_left' });
    return true;
  }

  party.members = party.members.filter(m => m.id !== player.id);
  if (notifyLeaver) sendJson(player, { t: 'party_left' });

  if (party.members.length === 0) {
    parties.delete(party.code);
  } else {
    if (party.hostId === player.id) {
      party.hostId = party.members[0].id;
    }
    sendPartyState(party);
    sendJson(party.members[0], { t: 'info', msg: `${player.name} left the party.` });
  }
  return true;
}

function teardownMatch(player, notifyOpponent) {
  if (!player.matchId) return false;
  const match = matches.get(player.matchId);
  player.matchId = null;
  if (player.status === 'match') player.status = 'idle';
  if (!match) return true;

  matches.delete(match.id);
  const opp = match.p0.id === player.id ? match.p1 : match.p0;
  if (opp) {
    opp.matchId = null;
    if (opp.status === 'match') opp.status = 'idle';
    if (notifyOpponent) sendJson(opp, { t: 'opp_left' });
  }
  return true;
}

function createMatch(p0, p1, format) {
  const id = `m${nextMatchNum++}`;
  const match = { id, p0, p1, format };
  matches.set(id, match);

  p0.matchId = id;
  p1.matchId = id;
  p0.status = 'match';
  p1.status = 'match';

  sendJson(p0, { t: 'matched', isHost: true, format, oppName: p1.name });
  sendJson(p1, { t: 'matched', isHost: false, format, oppName: p0.name });
  broadcastLobby();
}

function createPartyFor(player) {
  removeFromQueue(player, false);
  removeFromParty(player, false);
  const code = generatePartyCode();
  if (!code) {
    sendJson(player, { t: 'error', msg: 'Server busy, try again.' });
    return null;
  }
  const party = {
    code,
    hostId: player.id,
    format: 1,
    members: [player]
  };
  parties.set(code, party);
  player.partyCode = code;
  player.status = 'party';
  sendPartyState(party);
  broadcastLobby();
  return party;
}

function handleJson(player, data) {
  let msg;
  try {
    msg = JSON.parse(data);
  } catch (_) {
    return;
  }
  if (!msg || typeof msg.t !== 'string') return;

  if (msg.t === 'ping') {
    sendJson(player, { t: 'pong' });
    return;
  }

  if (msg.t === 'hello') {
    const ver = Number(msg.version);
    if (ver !== NET_VERSION) {
      sendJson(player, { t: 'error', msg: 'Version mismatch — update your game to play online.' });
      try { player.ws.close(1008, 'Version mismatch'); } catch (_) {}
      return;
    }
    player.name = sanitizeName(msg.name, player.num);
    player.authed = true;
    sendJson(player, { t: 'welcome', id: player.id, name: player.name });
    broadcastLobby();
    return;
  }

  if (!player.authed) {
    sendJson(player, { t: 'error', msg: 'Send hello first.' });
    return;
  }

  switch (msg.t) {
    case 'name': {
      player.name = sanitizeName(msg.name, player.num);
      sendJson(player, { t: 'welcome', id: player.id, name: player.name });
      if (player.partyCode) {
        const party = parties.get(player.partyCode);
        if (party) sendPartyState(party);
      }
      broadcastLobby();
      break;
    }

    case 'queue': {
      if (player.matchId) teardownMatch(player, true);
      removeFromParty(player, true);
      removeFromQueue(player, false);

      const fmt = [-1, 0, 1, 2].includes(msg.format) ? msg.format : -1;

      const idx = queue.findIndex(e =>
        e.player.id !== player.id &&
        (e.format === -1 || fmt === -1 || e.format === fmt)
      );

      if (idx !== -1) {
        const other = queue.splice(idx, 1)[0];
        let resolvedFmt = 1;
        if (other.format !== -1) resolvedFmt = other.format;
        else if (fmt !== -1) resolvedFmt = fmt;
        createMatch(other.player, player, resolvedFmt);
      } else {
        queue.push({ player, format: fmt });
        player.status = 'queue';
        sendJson(player, { t: 'queued', format: fmt });
        broadcastLobby();
      }
      break;
    }

    case 'unqueue': {
      if (removeFromQueue(player, true)) {
        broadcastLobby();
      }
      break;
    }

    case 'party_create': {
      if (player.matchId) teardownMatch(player, true);
      createPartyFor(player);
      break;
    }

    case 'party_join': {
      const code = typeof msg.code === 'string' ? msg.code.trim().toUpperCase() : '';
      if (!code) {
        sendJson(player, { t: 'error', msg: 'Enter a 4-letter party code.' });
        return;
      }
      const party = parties.get(code);
      if (!party) {
        sendJson(player, { t: 'error', msg: `Party "${code}" not found.` });
        return;
      }
      if (party.members.some(m => m.id === player.id)) {
        sendPartyState(party);
        return;
      }
      if (party.members.length >= 2) {
        sendJson(player, { t: 'error', msg: `Party "${code}" is full.` });
        return;
      }
      if (player.matchId) teardownMatch(player, true);
      removeFromQueue(player, false);
      removeFromParty(player, false);

      party.members.push(player);
      player.partyCode = code;
      player.status = 'party';
      sendPartyState(party);
      broadcastLobby();
      break;
    }

    case 'party_invite': {
      const targetId = typeof msg.targetId === 'string' ? msg.targetId : '';
      const target = players.get(targetId);
      if (!target || !target.authed) {
        sendJson(player, { t: 'error', msg: 'Player is no longer online.' });
        return;
      }
      if (target.id === player.id) return;
      if (target.status === 'match') {
        sendJson(player, { t: 'error', msg: `${target.name} is currently in a match.` });
        return;
      }

      let party = player.partyCode ? parties.get(player.partyCode) : null;
      if (!party) {
        party = createPartyFor(player);
        if (!party) return;
      }
      if (party.members.length >= 2) {
        sendJson(player, { t: 'error', msg: 'Party already has 2 players.' });
        return;
      }

      sendJson(target, {
        t: 'invite',
        code: party.code,
        fromId: player.id,
        fromName: player.name
      });
      sendJson(player, { t: 'info', msg: `Invite sent to ${target.name}` });
      break;
    }

    case 'party_format': {
      const party = player.partyCode ? parties.get(player.partyCode) : null;
      if (!party) return;
      if (party.hostId !== player.id) {
        sendJson(player, { t: 'error', msg: 'Only the party host can change the format.' });
        return;
      }
      const f = Number(msg.format);
      party.format = Math.max(0, Math.min(2, Number.isFinite(f) ? Math.round(f) : 1));
      sendPartyState(party);
      break;
    }

    case 'party_start': {
      const party = player.partyCode ? parties.get(player.partyCode) : null;
      if (!party) {
        sendJson(player, { t: 'error', msg: 'You are not in a party.' });
        return;
      }
      if (party.hostId !== player.id) {
        sendJson(player, { t: 'error', msg: 'Only the party host can start the match.' });
        return;
      }
      if (party.members.length < 2) {
        sendJson(player, { t: 'error', msg: 'Need 2 players in the party to start.' });
        return;
      }
      const host = party.members.find(m => m.id === party.hostId) || party.members[0];
      const guest = party.members.find(m => m.id !== host.id) || party.members[1];
      parties.delete(party.code);
      host.partyCode = null;
      guest.partyCode = null;
      createMatch(host, guest, party.format);
      break;
    }

    case 'party_leave': {
      if (removeFromParty(player, true)) {
        broadcastLobby();
      }
      break;
    }

    case 'leave_match': {
      if (teardownMatch(player, true)) {
        broadcastLobby();
      }
      break;
    }
  }
}

const server = http.createServer((req, res) => {
  if (req.url === '/' || req.url === '/health') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({
      ok: true,
      online: Array.from(players.values()).filter(p => p.authed).length,
      queued: queue.length,
      parties: parties.size,
      matches: matches.size
    }));
    return;
  }
  res.writeHead(404);
  res.end('Not found');
});

const wss = new WebSocketServer({ server, maxPayload: 4096 });

wss.on('connection', (ws) => {
  const num = nextPlayerNum++;
  const player = {
    id: `p${num}`,
    num,
    name: `Player${String(num).padStart(3, '0')}`,
    ws,
    authed: false,
    alive: true,
    status: 'idle',
    partyCode: null,
    matchId: null,
    rateWindowAt: Date.now(),
    jsonCount: 0,
    binCount: 0
  };
  players.set(player.id, player);

  ws.on('pong', () => {
    player.alive = true;
  });

  ws.on('message', (data, isBinary) => {
    player.alive = true;
    const now = Date.now();
    if (now - player.rateWindowAt >= 1000) {
      player.rateWindowAt = now;
      player.jsonCount = 0;
      player.binCount = 0;
    }
    if (isBinary) {
      player.binCount++;
      if (player.binCount > 200) {
        try { ws.close(1008, 'Rate limit exceeded'); } catch (_) {}
        return;
      }
      if (player.binCount > 90) return;
      if (!player.matchId) return;
      const match = matches.get(player.matchId);
      if (!match) return;
      const opp = match.p0.id === player.id ? match.p1 : match.p0;
      if (opp && opp.ws.readyState === WebSocket.OPEN) {
        try { opp.ws.send(data, { binary: true }); } catch (_) {}
      }
      return;
    }
    player.jsonCount++;
    if (player.jsonCount > 40) {
      try { ws.close(1008, 'Rate limit exceeded'); } catch (_) {}
      return;
    }
    if (player.jsonCount > 25) return;
    handleJson(player, data.toString('utf8'));
  });

  ws.on('close', () => {
    players.delete(player.id);
    removeFromQueue(player, false);
    removeFromParty(player, false);
    teardownMatch(player, true);
    broadcastLobby();
  });

  ws.on('error', () => {});
});

const heartbeat = setInterval(() => {
  for (const p of players.values()) {
    if (!p.alive) {
      try { p.ws.terminate(); } catch (_) {}
      continue;
    }
    p.alive = false;
    try { p.ws.ping(); } catch (_) {}
  }
}, 25000);

wss.on('close', () => clearInterval(heartbeat));

server.listen(PORT, () => {
  console.log(`Badminton 1v1 server listening on port ${PORT}`);
});
