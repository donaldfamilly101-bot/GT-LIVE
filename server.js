const express = require("express");
const http = require("http");
const { WebSocketServer } = require("ws");
const { spawn } = require("child_process");
const { timingSafeEqual } = require("crypto");

const app = express();
const server = http.createServer(app);

const wss = new WebSocketServer({
  noServer: true,
  maxPayload: 4 * 1024 * 1024
});

const PORT = process.env.PORT || 10000;
const SECRET = process.env.RELAY_SECRET;

const allowedOrigins = new Set([
  "https://donaldfamilly101-bot.github.io",
  "https://tubular-gumption-aa181d.netlify.app"
]);

let active = false;

app.get("/", (req, res) => {
  res.json({
    service: "GT-LIVE RTMP",
    status: "online",
    configured: Boolean(SECRET),
    streaming: active
  });
});

server.on("upgrade", (req, socket, head) => {
  if (
    req.url !== "/live" ||
    !allowedOrigins.has(req.headers.origin)
  ) {
    socket.destroy();
    return;
  }

  wss.handleUpgrade(req, socket, head, ws => {
    wss.emit("connection", ws);
  });
});

wss.on("connection", ws => {
  let ffmpeg;
  let authorized = false;

  const timeout = setTimeout(() => {
    if (!authorized) ws.close();
  }, 10000);

  ws.on("message", (data, binary) => {
    if (!authorized) {
      try {
        if (binary || !SECRET || active) {
          return ws.close();
        }

        const config = JSON.parse(data.toString());
        const a = Buffer.from(String(config.secret || ""));
        const b = Buffer.from(SECRET);

        if (
          a.length !== b.length ||
          !timingSafeEqual(a, b)
        ) {
          return ws.close();
        }

        const key = String(config.streamKey || "");

        if (!/^[A-Za-z0-9_-]{5,512}$/.test(key)) {
          return ws.close();
        }

        const target =
          "rtmps://live-api-s.facebook.com:443/rtmp/" +
          key;

        ffmpeg = spawn("ffmpeg", [
          "-hide_banner",
          "-loglevel", "error",
          "-i", "pipe:0",
          "-c:v", "libx264",
          "-preset", "ultrafast",
          "-pix_fmt", "yuv420p",
          "-vf", "scale=640:360",
          "-r", "25",
          "-g", "50",
          "-b:v", "800k",
          "-c:a", "aac",
          "-b:a", "96k",
          "-f", "flv",
          target
        ], {
          stdio: ["pipe", "ignore", "pipe"]
        });

        authorized = true;
        active = true;
        clearTimeout(timeout);

        ffmpeg.stderr.resume();

        ffmpeg.stdin.on("error", () => ws.close());
        ffmpeg.on("error", () => ws.close());

        ffmpeg.on("close", () => {
          active = false;
          ws.close();
        });

        ws.send(JSON.stringify({
          status: "relay_started"
        }));

      } catch {
        ws.close();
      }

      return;
    }

    if (binary && ffmpeg && ffmpeg.stdin.writable) {
      if (!ffmpeg.stdin.write(data)) {
        ws.pause();
        ffmpeg.stdin.once("drain", () => ws.resume());
      }
    }
  });

  ws.on("error", () => ws.close());

  ws.on("close", () => {
    clearTimeout(timeout);
    if (ffmpeg) ffmpeg.kill("SIGTERM");
  });
});

server.listen(PORT, "0.0.0.0", () => {
  console.log("GT-LIVE relay online");
});
