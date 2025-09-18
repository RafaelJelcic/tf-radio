// server.js
// minimal signaling server with room support and single-emitter enforcement
const http = require('http');
const WebSocket = require('ws');
const { v4: uuidv4 } = require('uuid');

const server = http.createServer();
const wss = new WebSocket.Server({ server });

/*
 data structures:
  clients: id -> ws
  rooms: roomId -> { peers: Set(clientId), emitter: clientId|null }
  clientRooms: clientId -> roomId
*/
const clients = new Map();
const rooms = new Map();
const clientRooms = new Map();

function send(ws, obj) {
  try { ws.send(JSON.stringify(obj)); } catch(e) {}
}

function broadcastToRoom(roomId, obj) {
  const room = rooms.get(roomId);
  if (!room) return;
  room.peers.forEach(pid => {
    const ws = clients.get(pid);
    if (ws && ws.readyState === WebSocket.OPEN) {
      send(ws, obj);
    }
  });
}

wss.on('connection', (ws) => {
  const id = uuidv4();
  clients.set(id, ws);
  console.log('Client connected', id);

  // tell client its id
  send(ws, { type: 'registered', id });

  ws.on('message', (raw) => {
    let msg;
    try { msg = JSON.parse(raw); } catch(e){ return; }
    switch(msg.type) {
      case 'register':
        // already registered
        break;
      case 'join':
        {
          const room = msg.room;
          const prev = clientRooms.get(id);
          if (prev && prev !== room) {
            // leave previous
            leaveRoom(id, prev);
          }
          joinRoom(id, room);
        }
        break;
      case 'offer':
        {
          const to = msg.to;
          const target = clients.get(to);
          if (target) send(target, { type:'offer', from: id, offer: msg.offer });
        }
        break;
      case 'answer':
        {
          const to = msg.to;
          const target = clients.get(to);
          if (target) send(target, { type:'answer', from: id, answer: msg.answer });
        }
        break;
      case 'ice':
        {
          const to = msg.to;
          const target = clients.get(to);
          if (target) send(target, { type:'ice', from: id, candidate: msg.candidate });
        }
        break;
      case 'start-emit':
        {
          const roomId = msg.room;
          const room = rooms.get(roomId);
          if (!room) {
            // no peers -> still set emitter
            ensureRoom(roomId);
          }
          const r = rooms.get(roomId);
          if (r.emitter && r.emitter !== id) {
            // someone else emits - we ignore (client will remain blocked)
            // respond with current emitter update
            const me = clients.get(id);
            if (me) send(me, { type: 'emitter-update', emitter: r.emitter });
          } else {
            r.emitter = id;
            // broadcast emitter update
            broadcastToRoom(roomId, { type: 'emitter-update', emitter: id });
          }
        }
        break;
      case 'stop-emit':
        {
          const roomId = msg.room;
          const r = rooms.get(roomId);
          if (!r) break;
          if (r.emitter === id) {
            r.emitter = null;
            broadcastToRoom(roomId, { type: 'emitter-update', emitter: null });
          }
        }
        break;
      default:
        console.warn('Unknown msg', msg);
    }
  });

  ws.on('close', () => {
    console.log('Client disconnected', id);
    // remove from rooms
    const roomId = clientRooms.get(id);
    if (roomId) {
      leaveRoom(id, roomId);
    }
    clients.delete(id);
  });
});

function ensureRoom(roomId) {
  if (!rooms.has(roomId)) {
    rooms.set(roomId, { peers: new Set(), emitter: null });
  }
}

function joinRoom(clientId, roomId) {
  ensureRoom(roomId);
  const room = rooms.get(roomId);
  room.peers.add(clientId);
  clientRooms.set(clientId, roomId);
  // inform the joining client about peers and current emitter
  const peers = Array.from(room.peers).filter(p => p !== clientId);
  const ws = clients.get(clientId);
  if (ws) {
    send(ws, { type: 'joined', peers, emitter: room.emitter });
  }
  // let other peers know about new peer
  broadcastToRoom(roomId, { type: 'new-peer', peerId: clientId });
}

function leaveRoom(clientId, roomId) {
  const room = rooms.get(roomId);
  if (!room) return;
  room.peers.delete(clientId);
  clientRooms.delete(clientId);
  broadcastToRoom(roomId, { type: 'peer-left', peerId: clientId });
  if (room.emitter === clientId) {
    room.emitter = null;
    broadcastToRoom(roomId, { type: 'emitter-update', emitter: null });
  }
  if (room.peers.size === 0) {
    rooms.delete(roomId);
  }
}

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`Signaling server listening on ${PORT}`);
});
