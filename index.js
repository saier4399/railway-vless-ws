// Personal VLESS over WebSocket node. Zero dependencies.
// Listens on $PORT (default 8080). GET / -> ok, WS /ws -> VLESS,
// GET /sub -> base64 subscription.
// UUID and node hosts come from environment variables, never from this repo:
//   UUID          (required, same value on both services)
//   NODE_US_HOST  public domain of the US service
//   NODE_SG_HOST  public domain of the Singapore service
//   NODE_US_NAME  display name of the US node (optional)
//   NODE_SG_NAME  display name of the Singapore node (optional)
'use strict';
const http = require('http');
const net = require('net');
const crypto = require('crypto');

const PORT = parseInt(process.env.PORT || '8080', 10);
const UUID = (process.env.UUID || '').toLowerCase();
const UUID_HEX = UUID.replace(/-/g, '');
const EXPECTED_UUID = /^[0-9a-f]{32}$/.test(UUID_HEX) ? Buffer.from(UUID_HEX, 'hex') : null;

function log(...a) { console.log(new Date().toISOString(), ...a); }

function nodeLink(host, name) {
  const q = new URLSearchParams({
    encryption: 'none',
    security: 'tls',
    sni: host,
    type: 'ws',
    host: host,
    path: '/ws',
  });
  return 'vless://' + UUID + '@' + host + ':443?' + q.toString() + '#' + encodeURIComponent(name);
}

function subscription(req) {
  const us = (process.env.NODE_US_HOST || '').trim();
  const sg = (process.env.NODE_SG_HOST || '').trim();
  const links = [];
  if (us) links.push(nodeLink(us, process.env.NODE_US_NAME || '美国机房'));
  if (sg) links.push(nodeLink(sg, process.env.NODE_SG_NAME || '新加坡机房'));
  if (links.length === 0) {
    const host = (req.headers.host || '').split(':')[0];
    if (host) links.push(nodeLink(host, 'Railway节点'));
  }
  return Buffer.from(links.join('\n'), 'utf8').toString('base64');
}

// ---- WebSocket framing (server -> client, never masked) ----
function encodeFrame(payload, opcode = 0x2) {
  const len = payload.length;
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
  return Buffer.concat([header, payload]);
}

function wsAcceptKey(key) {
  return crypto.createHash('sha1')
    .update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11')
    .digest('base64');
}

// Early data: some clients put the first VLESS packet base64url-encoded
// in Sec-WebSocket-Protocol when the path carries ?ed=<n>.
function tryEarlyData(req) {
  const h = req.headers['sec-websocket-protocol'];
  if (!h) return null;
  for (const t of h.split(',').map(s => s.trim()).filter(Boolean)) {
    if (!/^[A-Za-z0-9\-_]+={0,2}$/.test(t)) continue;
    try {
      const b = Buffer.from(t.replace(/-/g, '+').replace(/_/g, '/'), 'base64');
      if (b.length >= 22 && b[0] === 0x00) return b;
    } catch (_) {}
  }
  return null;
}

const server = http.createServer((req, res) => {
  const pathname = (req.url || '/').split('?')[0];
  if (pathname === '/') {
    res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
    res.end('ok');
  } else if (pathname === '/sub') {
    if (!EXPECTED_UUID) {
      res.writeHead(503, { 'Content-Type': 'text/plain; charset=utf-8' });
      res.end('UUID not configured');
      return;
    }
    res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
    res.end(subscription(req));
  } else {
    res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
    res.end('not found');
  }
});

server.on('upgrade', (req, socket, head) => {
  const pathname = (req.url || '').split('?')[0];
  const key = req.headers['sec-websocket-key'];
  if (pathname !== '/ws' || !key || (req.headers.upgrade || '').toLowerCase() !== 'websocket' || !EXPECTED_UUID) {
    socket.destroy();
    return;
  }
  socket.write(
    'HTTP/1.1 101 Switching Protocols\r\n' +
    'Upgrade: websocket\r\n' +
    'Connection: Upgrade\r\n' +
    'Sec-WebSocket-Accept: ' + wsAcceptKey(key) + '\r\n\r\n'
  );

  let frameBuf = Buffer.from(head || Buffer.alloc(0));
  let msgBufs = [];
  let msgOpcode = 0x2;
  let headerParsed = false;
  let pending = Buffer.alloc(0); // VLESS bytes waiting for a complete header
  let target = null;
  let targetReady = false;
  let queued = [];
  let closed = false;

  function closeAll() {
    if (closed) return;
    closed = true;
    try { if (target) target.destroy(); } catch (_) {}
    try { socket.destroy(); } catch (_) {}
  }
  socket.on('error', closeAll);
  socket.on('close', closeAll);

  function sendBinary(payload) {
    if (closed || !payload || payload.length === 0) return;
    try { socket.write(encodeFrame(payload, 0x2)); } catch (_) { closeAll(); }
  }
  function sendControl(opcode, payload) {
    if (closed) return;
    try { socket.write(encodeFrame(payload || Buffer.alloc(0), opcode)); } catch (_) {}
  }

  // Returns false when more bytes are needed to finish the VLESS header.
  function tryParseHeader(data) {
    if (data.length < 18) return false;
    if (data[0] !== 0x00) { log('VLESS bad version', data[0]); closeAll(); return true; }
    if (!data.subarray(1, 17).equals(EXPECTED_UUID)) { log('VLESS UUID mismatch'); closeAll(); return true; }
    let off = 17;
    const addonLen = data[off];
    off += 1 + addonLen;
    if (data.length < off + 4) return false;
    const cmd = data[off]; off += 1;
    if (cmd !== 0x01) { log('VLESS non-TCP cmd', cmd); closeAll(); return true; }
    const port = data.readUInt16BE(off); off += 2;
    const atype = data[off]; off += 1;
    let host;
    if (atype === 0x01) {
      if (data.length < off + 4) return false;
      host = Array.from(data.subarray(off, off + 4)).join('.'); off += 4;
    } else if (atype === 0x02) {
      if (data.length < off + 1) return false;
      const n = data[off]; off += 1;
      if (data.length < off + n) return false;
      host = data.subarray(off, off + n).toString('utf8'); off += n;
    } else if (atype === 0x03) {
      if (data.length < off + 16) return false;
      const parts = [];
      for (let i = 0; i < 16; i += 2) parts.push(data.readUInt16BE(off + i).toString(16));
      host = parts.join(':'); off += 16;
    } else { log('VLESS bad atype', atype); closeAll(); return true; }

    const initial = data.subarray(off);
    headerParsed = true;
    log('VLESS TCP', host + ':' + port);
    target = net.connect(port, host);
    target.on('connect', () => {
      targetReady = true;
      sendBinary(Buffer.from([0x00, 0x00])); // VLESS response header
      if (initial.length) target.write(initial);
      for (const chunk of queued) target.write(chunk);
      queued = [];
    });
    target.on('data', sendBinary);
    target.on('error', (e) => { log('target error', host, e.message); closeAll(); });
    target.on('close', closeAll);
    return true;
  }

  function handleVlessData(data) {
    if (closed) return;
    if (!headerParsed) {
      pending = Buffer.concat([pending, data]);
      if (pending.length > 65536) { closeAll(); return; }
      if (tryParseHeader(pending)) pending = Buffer.alloc(0);
    } else if (target && !target.destroyed) {
      if (targetReady) target.write(data);
      else queued.push(data);
    }
  }

  function handleMessage(opcode, payload) {
    if (opcode === 0x9) { sendControl(0xA, payload); return; }
    if (opcode === 0xA) return;
    if (opcode === 0x8) { closeAll(); return; }
    if (opcode === 0x1 || opcode === 0x2) handleVlessData(payload);
  }

  function parseFrames() {
    while (!closed) {
      if (frameBuf.length < 2) return;
      const b0 = frameBuf[0], b1 = frameBuf[1];
      const fin = (b0 & 0x80) !== 0;
      const opcode = b0 & 0x0f;
      const masked = (b1 & 0x80) !== 0;
      let len = b1 & 0x7f;
      let off = 2;
      if (len === 126) {
        if (frameBuf.length < 4) return;
        len = frameBuf.readUInt16BE(2); off = 4;
      } else if (len === 127) {
        if (frameBuf.length < 10) return;
        const big = frameBuf.readBigUInt64BE(2);
        if (big > BigInt(64 * 1024 * 1024)) { closeAll(); return; }
        len = Number(big); off = 10;
      }
      const maskLen = masked ? 4 : 0;
      if (frameBuf.length < off + maskLen + len) return;
      let payload = frameBuf.subarray(off + maskLen, off + maskLen + len);
      if (masked) {
        const mask = frameBuf.subarray(off, off + 4);
        const unmasked = Buffer.alloc(len);
        for (let i = 0; i < len; i++) unmasked[i] = payload[i] ^ mask[i % 4];
        payload = unmasked;
      }
      frameBuf = frameBuf.subarray(off + maskLen + len);
      if (opcode === 0x0) {
        msgBufs.push(payload);
        if (fin) { const full = Buffer.concat(msgBufs); msgBufs = []; handleMessage(msgOpcode, full); }
      } else if (opcode === 0x1 || opcode === 0x2) {
        if (fin) handleMessage(opcode, payload);
        else { msgOpcode = opcode; msgBufs = [payload]; }
      } else {
        handleMessage(opcode, payload);
      }
    }
  }

  const early = tryEarlyData(req);
  if (early) handleVlessData(early);
  if (frameBuf.length) parseFrames();

  socket.on('data', (chunk) => {
    frameBuf = Buffer.concat([frameBuf, chunk]);
    parseFrames();
  });
});

server.listen(PORT, '0.0.0.0', () => {
  log('listening on 0.0.0.0:' + PORT, 'uuid configured:', !!EXPECTED_UUID);
});
