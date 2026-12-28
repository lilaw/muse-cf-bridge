const http = require('http');
const net = require('net');
const fs = require('fs');
const crypto = require('crypto');
const { spawn } = require('child_process');
const { WebSocketServer } = require('ws');

const PORT = parseInt(process.env.PORT || '10000', 10);
const LOCAL_SSH_PORT = parseInt(process.env.LOCAL_SSH_PORT || '2222', 10);
const WS_CUTLERY = process.env.WS_CUTLERY || '';
const CF_TUNNEL_TOKEN = process.env.CF_TUNNEL_TOKEN || '';
const CLOUDFLARED_PATH = '/tmp/cloudflared';
const CLOUDFLARED_URL =
  'https://github.com/cloudflare/cloudflared/releases/latest/download/cloudflared-linux-amd64';

function safeEqual(a, b) {
  if (!a || !b) return false;
  const bufA = Buffer.from(a);
  const bufB = Buffer.from(b);
  if (bufA.length !== bufB.length) return false;
  return crypto.timingSafeEqual(bufA, bufB);
}

async function ensureCloudflared() {
  if (!CF_TUNNEL_TOKEN) {
    console.warn('[cloudflared] CF_TUNNEL_TOKEN not set; skipping tunnel startup.');
    return;
  }
  if (!fs.existsSync(CLOUDFLARED_PATH)) {
    console.log('[cloudflared] Downloading cloudflared binary...');
    const res = await fetch(CLOUDFLARED_URL);
    if (!res.ok) {
      throw new Error(`Failed to download cloudflared: HTTP ${res.status}`);
    }
    const buf = Buffer.from(await res.arrayBuffer());
    fs.writeFileSync(CLOUDFLARED_PATH, buf);
    fs.chmodSync(CLOUDFLARED_PATH, 0o755);
    console.log('[cloudflared] Download complete.');
  }
  startCloudflared();
}

function startCloudflared() {
  console.log('[cloudflared] Starting tunnel connector...');
  const proc = spawn(
    CLOUDFLARED_PATH,
    ['tunnel', '--no-autoupdate', 'run', '--token', CF_TUNNEL_TOKEN],
    { stdio: 'inherit' }
  );
  proc.on('exit', (code, signal) => {
    console.error(`[cloudflared] Exited (code=${code}, signal=${signal}); restarting in 3s...`);
    setTimeout(startCloudflared, 3000);
  });
}

let controlWs = null;
const pending = new Map(); // id -> { sock, timer }

const server = http.createServer((req, res) => {
  if (req.url === '/' || req.url === '/health') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(
      JSON.stringify({
        ok: true,
        controlConnected: Boolean(controlWs && controlWs.readyState === 1),
        pending: pending.size,
      })
    );
    return;
  }
  res.writeHead(404);
  res.end('Not Found');
});

const wss = new WebSocketServer({ noServer: true });

server.on('upgrade', (req, socket, head) => {
  const token = req.headers['x-ws-cutlery'];
  if (!WS_CUTLERY || !safeEqual(String(token || ''), WS_CUTLERY)) {
    socket.write('HTTP/1.1 401 Unauthorized\r\n\r\n');
    socket.destroy();
    return;
  }

  const url = new URL(req.url, `http://${req.headers.host || 'localhost'}`);

  if (url.pathname === '/control') {
    wss.handleUpgrade(req, socket, head, (ws) => {
      if (controlWs && controlWs.readyState === 1) {
        try {
          controlWs.close(1000, 'replaced');
        } catch {}
      }
      controlWs = ws;
      ws.isAlive = true;
      ws.on('pong', () => {
        ws.isAlive = true;
      });
      ws.on('close', () => {
        if (controlWs === ws) controlWs = null;
        console.log('[control] Disconnected.');
      });
      ws.on('error', (err) => {
        console.error('[control] Error:', err.message);
      });
      console.log('[control] Muse VM connected.');
    });
    return;
  }

  if (url.pathname === '/stream') {
    const id = url.searchParams.get('id');
    const entry = id ? pending.get(id) : null;
    if (!entry) {
      socket.write('HTTP/1.1 404 Not Found\r\n\r\n');
      socket.destroy();
      return;
    }
    pending.delete(id);
    clearTimeout(entry.timer);

    wss.handleUpgrade(req, socket, head, (ws) => {
      const tcpSock = entry.sock;

      ws.on('message', (data, isBinary) => {
        if (!tcpSock.destroyed) {
          tcpSock.write(isBinary ? data : Buffer.from(data));
        }
      });
      ws.on('close', () => {
        if (!tcpSock.destroyed) tcpSock.end();
      });
      ws.on('error', () => {
        if (!tcpSock.destroyed) tcpSock.destroy();
      });

      tcpSock.on('data', (chunk) => {
        if (ws.readyState === 1) {
          ws.send(chunk, { binary: true });
        }
      });
      tcpSock.on('end', () => {
        if (ws.readyState === 1) ws.close();
      });
      tcpSock.on('close', () => {
        if (ws.readyState === 1) ws.close();
      });
      tcpSock.on('error', () => {
        if (ws.readyState === 1) ws.terminate();
      });

      tcpSock.resume();
    });
    return;
  }

  socket.write('HTTP/1.1 404 Not Found\r\n\r\n');
  socket.destroy();
});

setInterval(() => {
  if (controlWs && controlWs.readyState === 1) {
    if (!controlWs.isAlive) {
      controlWs.terminate();
      controlWs = null;
      return;
    }
    controlWs.isAlive = false;
    controlWs.ping();
  }
}, 25000);

const tcpServer = net.createServer((sock) => {
  if (!controlWs || controlWs.readyState !== 1) {
    console.warn('[tcp] Incoming SSH rejected: Muse VM /control not connected.');
    sock.destroy();
    return;
  }

  sock.pause();
  const id = crypto.randomUUID();
  const timer = setTimeout(() => {
    pending.delete(id);
    if (!sock.destroyed) sock.destroy();
  }, 15000);

  pending.set(id, { sock, timer });
  sock.on('close', () => {
    if (pending.has(id)) {
      clearTimeout(timer);
      pending.delete(id);
    }
  });

  controlWs.send(JSON.stringify({ type: 'connect', id }));
});

tcpServer.listen(LOCAL_SSH_PORT, '127.0.0.1', () => {
  console.log(`[tcp] Listening for cloudflared SSH on 127.0.0.1:${LOCAL_SSH_PORT}`);
});

server.listen(PORT, '0.0.0.0', () => {
  console.log(`[http] Render bridge listening on 0.0.0.0:${PORT}`);
  ensureCloudflared().catch((err) => {
    console.error('[cloudflared] Fatal startup error:', err);
  });
});
