
const http = require('http');
const { WebSocketServer, WebSocket } = require('ws');
const { spawn } = require('child_process');
const { timingSafeEqual } = require('crypto');

const SECRET = process.env.RELAY_SECRET || '';

const origins = new Set(
  (
    process.env.ALLOWED_ORIGINS ||
    'https://subtle-taiyaki-1a758c.netlify.app,https://rococo-bonbon-62060a.netlify.app,https://tubular-gumption-aa181d.netlify.app,https://donaldfamilly101-bot.github.io'
  ).split(',').map(s => s.trim())
);

const hosts = {
  Facebook: /^live-api-s\.facebook\.com$/,
  YouTube: /^(?:[ab]\.rtmp\.youtube\.com|[ab]\.rtmps\.youtube\.com|[a-z0-9-]+\.rtmp\.youtube\.com)$/,
  TikTok: /^[a-z0-9.-]+\.(?:tiktok\.com|tiktokv\.com|tiktokcdn\.com)$/,
  Instagram: /^(?:live-upload\.instagram\.com|[a-z0-9.-]+\.instagram\.com)$/
};

let active = false;

const server = http.createServer((req, res) => {
  res.setHeader('Content-Type', 'application/json');
  res.end(JSON.stringify({
    service: 'GT-LIVE RTMP',
    version: '1.2A',
    status: 'online',
    configured: !!SECRET,
    streaming: active
  }));
});

const wss = new WebSocketServer({
  noServer: true,
  maxPayload: 4 * 1024 * 1024
});

server.on('upgrade', (req, socket, head) => {
  if (
    req.url !== '/live' ||
    !origins.has(req.headers.origin)
  ) {
    console.log('Rejected origin/path:', req.headers.origin);
    socket.end('HTTP/1.1 403 Forbidden\r\n\r\n');
    return;
  }

  wss.handleUpgrade(req, socket, head, ws => {
    wss.emit('connection', ws);
  });
});

wss.on('connection', ws => {
  let authorized = false;
  let alive = true;
  let owns = false;

  const outputs = new Map();

  const send = o => {
    if (ws.readyState === WebSocket.OPEN) {
      ws.send(JSON.stringify(o));
    }
  };

  const fail = message => {
    send({ status: 'error', message });
    ws.close(1008);
  };

  const timeout = setTimeout(() => {
    fail('Authentification expirée');
  }, 15000);

  const heartbeat = setInterval(() => {
    if (!alive) return ws.terminate();
    alive = false;
    ws.ping();
  }, 20000);

  ws.on('pong', () => {
    alive = true;
  });

  function drop(name, reason) {
    const p = outputs.get(name);
    if (!p) return;

    outputs.delete(name);
    p.kill('SIGTERM');

    send({
      status: 'destination',
      name,
      state: 'error',
      message: reason
    });

    console.log(name, reason);

    if (!outputs.size) {
      fail('Tous les flux sont arrêtés');
    }
  }

  ws.on('message', (data, binary) => {
    if (!authorized) {
      try {
        if (binary || !SECRET || active) {
          return fail('Relais indisponible');
        }

        const c = JSON.parse(data.toString());

        const a = Buffer.from(String(c.secret || ''));
        const b = Buffer.from(SECRET);

        if (
          a.length !== b.length ||
          !timingSafeEqual(a, b)
        ) {
          return fail('RELAY_SECRET incorrect');
        }

        if (
          !Array.isArray(c.targets) ||
          !c.targets.length ||
          c.targets.length > 4
        ) {
          throw Error();
        }

        const names = new Set();

        const targets = c.targets.map(t => {
          if (
            !Object.hasOwn(hosts, t.name) ||
            names.has(t.name)
          ) {
            throw Error();
          }

          names.add(t.name);

          const u = new URL(t.url);

          if (
            !['rtmp:', 'rtmps:'].includes(u.protocol) ||
            !hosts[t.name].test(u.hostname) ||
            u.username ||
            u.password ||
            u.hash ||
            u.search ||
            !['', '443', '1935', '80'].includes(u.port)
          ) {
            throw Error();
          }

          const key = String(t.key || '').trim();

          if (
            !/^[A-Za-z0-9_?&=.%+~:-]{5,2048}$/.test(key)
          ) {
            throw Error();
          }

          return [
            t.name,
            u.href.replace(/\/$/, '') + '/' + key
          ];
        });

        authorized = true;
        owns = true;
        active = true;

        clearTimeout(timeout);

        for (const [name, target] of targets) {
          const p = spawn('ffmpeg', [
            '-hide_banner',
            '-loglevel', 'error',
            '-progress', 'pipe:1',
            '-i', 'pipe:0',
            '-c:v', 'libx264',
            '-preset', 'ultrafast',
            '-pix_fmt', 'yuv420p',
            '-vf', 'scale=640:360',
            '-r', '25',
            '-g', '50',
            '-b:v', '800k',
            '-c:a', 'aac',
            '-b:a', '96k',
            '-f', 'flv',
            target
          ], {
            stdio: ['pipe', 'pipe', 'pipe']
          });

          outputs.set(name, p);

          let confirmed = false;

          p.stdout.on('data', d => {
            if (
              !confirmed &&
              /out_time_us=[1-9]/.test(d.toString())
            ) {
              confirmed = true;

              send({
                status: 'destination',
                name,
                state: 'sending'
              });
            }
          });

          p.stderr.on('data', d => {
            const t = d.toString();

            console.log(
              name,
              'FFmpeg:',
              /auth|denied|403/i.test(t)
                ? 'authentication'
                : /connect|network|timeout/i.test(t)
                  ? 'network'
                  : 'encoding/output'
            );
          });

          p.on('error', () => {
            drop(name, 'Encodeur indisponible');
          });

          p.stdin.on('error', () => {
            drop(name, 'Flux interrompu');
          });

          p.on('close', code => {
            drop(name, 'FFmpeg arrêté ' + code);
          });

          send({
            status: 'destination',
            name,
            state: 'connecting'
          });
        }

        send({ status: 'relay_started' });

      } catch {
        return fail(
          'Configuration des destinations invalide'
        );
      }

      return;
    }

    if (binary) {
      for (const [name, p] of outputs) {
        if (
          !p.stdin.writable ||
          p.stdin.writableLength > 4 * 1024 * 1024
        ) {
          drop(name, 'Destination trop lente');
          continue;
        }

        p.stdin.write(data);
      }
    }
  });

  ws.on('error', () => ws.close());

  ws.on('close', () => {
    clearTimeout(timeout);
    clearInterval(heartbeat);

    for (const p of outputs.values()) {
      p.kill('SIGTERM');
    }

    outputs.clear();

    if (owns) active = false;
  });
});

server.listen(
  process.env.PORT || 10000,
  '0.0.0.0',
  () => console.log('GT-LIVE 1.2A relay online')
);
