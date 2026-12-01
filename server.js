const http = require("http");
const express = require("express");
const path = require("path");
const net = require("net");
const { WebSocketServer } = require("ws");

const app = express();
const server = http.createServer(app);
const wss = new WebSocketServer({ server, path: "/ws-pool" });

app.use(express.static(path.join(__dirname, "public")));

const PORT = process.env.PORT || 3000;
const MONERO_POOL_HOST = process.env.MONERO_POOL_HOST || "gulf.moneroocean.stream";
const MONERO_POOL_PORT = Number(process.env.MONERO_POOL_PORT || 10128);
const MONERO_WALLET_ADDRESS =
  process.env.MONERO_WALLET_ADDRESS ||
  "47oB11FW388AHcdv4iW2Lt5NvnCzw7pJAVViB5YBGqaDLo7HNohnT2hM7jvjtDGnPh1iWqgrjXP5pWUN7Wq1x2D5APrVyWq";

wss.on("connection", (ws, req) => {
  const url = new URL(req.url, `http://${req.headers.host}`);
  const workerTag =
    (url.searchParams.get("worker") || "web1")
      .replace(/[^a-zA-Z0-9_-]/g, "")
      .slice(0, 20) || "web1";

  let stratumMinerId = null;
  let submitSeq = 2;
  let closedByClient = false;
  let stratum = null;
  let reconnectTimer = null;

  const sendToClient = (obj) => {
    if (ws.readyState === ws.OPEN) ws.send(JSON.stringify(obj));
  };

  function connectStratum() {
    if (closedByClient || ws.readyState !== ws.OPEN) return;
    if (stratum && !stratum.destroyed) stratum.destroy();

    stratum = net.connect(MONERO_POOL_PORT, MONERO_POOL_HOST, () => {
      stratum.setKeepAlive(true, 10000);
      stratum.write(
        JSON.stringify({
          id: 1,
          method: "login",
          params: {
            login: MONERO_WALLET_ADDRESS,
            pass: workerTag,
            agent: "XMRig/6.21.0"
          }
        }) + "\n"
      );
    });

    let buffer = "";

    stratum.on("data", (chunk) => {
      buffer += chunk.toString("utf8");
      const lines = buffer.split("\n");
      buffer = lines.pop() || "";

      for (const line of lines) {
        if (!line.trim()) continue;
        try {
          const parsed = JSON.parse(line);
          if (parsed.id === 1 && parsed.result && parsed.result.id) {
            stratumMinerId = parsed.result.id;
            sendToClient({ type: "authenticated", minerId: stratumMinerId });
          } else if (parsed.id === 1 && parsed.error) {
            sendToClient({ type: "pool_error", message: JSON.stringify(parsed.error) });
          }
        } catch (_) {}
        sendToClient({ type: "stratum", raw: line });
      }
    });

    stratum.on("close", () => {
      stratumMinerId = null;
      if (!closedByClient && ws.readyState === ws.OPEN) {
        sendToClient({ type: "pool_closed" });
        reconnectTimer = setTimeout(connectStratum, 10000);
      }
    });

    stratum.on("error", (err) => {
      if (!closedByClient && ws.readyState === ws.OPEN) {
        sendToClient({ type: "pool_error", message: err.message || "Erreur TCP" });
      }
    });
  }

  connectStratum();

  ws.on("message", (msg) => {
    try {
      const payload = JSON.parse(msg.toString("utf8"));
      if (
        payload.type === "share" &&
        stratumMinerId &&
        payload.job_id &&
        payload.nonce &&
        payload.result &&
        stratum &&
        !stratum.destroyed
      ) {
        stratum.write(
          JSON.stringify({
            id: submitSeq++,
            method: "submit",
            params: {
              id: stratumMinerId,
              job_id: String(payload.job_id),
              nonce: String(payload.nonce),
              result: String(payload.result)
            }
          }) + "\n"
        );
      }
    } catch (_) {}
  });

  const cleanup = () => {
    closedByClient = true;
    if (reconnectTimer) clearTimeout(reconnectTimer);
    if (stratum && !stratum.destroyed) stratum.destroy();
  };

  ws.on("close", cleanup);
  ws.on("error", cleanup);
});

server.listen(PORT, "0.0.0.0", () => {
  console.log(`Serveur lancé sur le port ${PORT}`);
});