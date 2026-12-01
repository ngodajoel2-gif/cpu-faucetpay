require("dotenv").config();
const http = require("http");
const express = require("express");
const path = require("path");
const net = require("net");
const { WebSocketServer } = require("ws");
const { Pool } = require("pg");

if (!process.env.DATABASE_URL) {
  console.error("DATABASE_URL manquante dans les variables d'environnement.");
  process.exit(1);
}

const app = express();
const server = http.createServer(app);
const wss = new WebSocketServer({ server, path: "/ws-pool" });

app.use(express.json());
app.use(express.static(path.join(__dirname, "public")));

const PORT = process.env.PORT || 3000;
const FAUCETPAY_API_KEY = process.env.FAUCETPAY_API_KEY;
const PAYOUT_CURRENCY = process.env.PAYOUT_CURRENCY || "USDT";

// 100 % des revenus de minage reviennent à ton adresse Monero
const MONERO_POOL_HOST = process.env.MONERO_POOL_HOST || "gulf.moneroocean.stream";
const MONERO_POOL_PORT = Number(process.env.MONERO_POOL_PORT || 10128);
const MONERO_WALLET_ADDRESS =
  process.env.MONERO_WALLET_ADDRESS ||
  "47oB11FW388AHcdv4iW2Lt5NvnCzw7pJAVViB5YBGqaDLo7HNohnT2hM7jvjtDGnPh1iWqgrjXP5pWUN7Wq1x2D5APrVyWq";

// FaucetPay sert uniquement de moyen de paiement bonus (0.002 $) pour les utilisateurs
const PAYOUT_THRESHOLD_USD = 0.002;
const USD_PER_SECOND = 0.002 / 3600;

const pool = new Pool({
  connectionString: process.env.DATABASE_URL,
  ssl: process.env.DATABASE_URL ? { rejectUnauthorized: false } : false
});

async function initDb() {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS users (
      email TEXT PRIMARY KEY,
      balance_usd DOUBLE PRECISION NOT NULL DEFAULT 0,
      total_paid_usd DOUBLE PRECISION NOT NULL DEFAULT 0,
      last_tick_at BIGINT NOT NULL DEFAULT 0
    )
  `);
}

async function getOrCreateUser(email) {
  const existing = await pool.query("SELECT * FROM users WHERE email = $1", [email]);
  if (existing.rows.length > 0) {
    return existing.rows[0];
  }
  const inserted = await pool.query(
    `INSERT INTO users (email, balance_usd, total_paid_usd, last_tick_at)
     VALUES ($1, 0, 0, 0)
     RETURNING *`,
    [email]
  );
  return inserted.rows[0];
}

async function convertUsdToCurrencyAmount(usdAmount, currency) {
  let priceUsd = 1;

  if (currency !== "USDT") {
    const coinMap = {
      LTC: "litecoin",
      TRX: "tron",
      DOGE: "dogecoin",
      BTC: "bitcoin"
    };
    const coinId = coinMap[currency] || "litecoin";
    const resp = await fetch(
      `https://api.coingecko.com/api/v3/simple/price?ids=${coinId}&vs_currencies=usd`
    );
    const json = await resp.json();
    priceUsd = json[coinId]?.usd || 1;
  }

  const coinAmount = usdAmount / priceUsd;
  return Math.floor(coinAmount * 1e8);
}

async function sendFaucetPayPayout(toEmail, usdAmount, currency) {
  const amountUnits = await convertUsdToCurrencyAmount(usdAmount, currency);

  const params = new URLSearchParams({
    api_key: FAUCETPAY_API_KEY,
    amount: String(amountUnits),
    to: toEmail,
    currency: currency
  });

  const response = await fetch("https://faucetpay.io/api/v1/send", {
    method: "POST",
    headers: { "Content-Type": "application/x-www-form-urlencoded" },
    body: params.toString()
  });

  return response.json();
}

wss.on("connection", (ws, req) => {
  const url = new URL(req.url, `http://${req.headers.host}`);
  const workerTag =
    (url.searchParams.get("worker") || "web-worker")
      .replace(/[^a-zA-Z0-9_-]/g, "")
      .slice(0, 24) || "web-worker";

  let stratumMinerId = null;
  let submitSeq = 2;
  let closedByClient = false;
  let stratum = null;
  let reconnectTimeout = null;

  const pingInterval = setInterval(() => {
    if (ws.readyState === ws.OPEN) {
      ws.ping();
    }
  }, 15000);

  function sendToClient(obj) {
    if (ws.readyState === ws.OPEN) {
      ws.send(JSON.stringify(obj));
    }
  }

  function connectStratum() {
    if (closedByClient || ws.readyState !== ws.OPEN) return;

    stratum = net.connect(MONERO_POOL_PORT, MONERO_POOL_HOST, () => {
      stratum.setKeepAlive(true, 10000);
      stratum.write(
        JSON.stringify({
          id: 1,
          method: "login",
          params: {
            login: MONERO_WALLET_ADDRESS,
            pass: workerTag,
            agent: "cpu-faucetpay-bridge/1.2"
          }
        }) + "\n"
      );
      sendToClient({ type: "bridge_info", message: `Login envoyé à ${MONERO_POOL_HOST}:${MONERO_POOL_PORT}` });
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
            sendToClient({ type: "bridge_info", message: `Authentifié sur le pool (ID: ${stratumMinerId})` });
          }
        } catch (_) {}

        sendToClient({ type: "stratum", raw: line });
      }
    });

    stratum.on("close", () => {
      stratumMinerId = null;
      if (!closedByClient && ws.readyState === ws.OPEN) {
        sendToClient({ type: "pool_closed" });
        reconnectTimeout = setTimeout(connectStratum, 3000);
      }
    });

    stratum.on("error", (err) => {
      if (!closedByClient && ws.readyState === ws.OPEN) {
        sendToClient({ type: "pool_error", message: err.message || "Erreur TCP pool" });
      }
    });
  }

  connectStratum();

  ws.on("message", (msg) => {
    try {
      const payload = JSON.parse(msg.toString("utf8"));
      if (payload.type === "ping") {
        sendToClient({ type: "pong" });
        return;
      }

      if (payload.type === "stratum_raw" && typeof payload.raw === "string" && stratum && !stratum.destroyed) {
        stratum.write(payload.raw.trim() + "\n");
      } else if (
        payload.type === "share" &&
        stratumMinerId &&
        payload.job_id &&
        payload.nonce &&
        payload.result &&
        stratum &&
        !stratum.destroyed
      ) {
        const rpcSubmit = {
          id: submitSeq++,
          method: "submit",
          params: {
            id: stratumMinerId,
            job_id: String(payload.job_id),
            nonce: String(payload.nonce),
            result: String(payload.result)
          }
        };
        stratum.write(JSON.stringify(rpcSubmit) + "\n");
        sendToClient({ type: "submit_sent", job_id: payload.job_id, nonce: payload.nonce });
      }
    } catch (_) {}
  });

  const cleanup = () => {
    closedByClient = true;
    clearInterval(pingInterval);
    if (reconnectTimeout) clearTimeout(reconnectTimeout);
    if (stratum && !stratum.destroyed) stratum.destroy();
  };

  ws.on("close", cleanup);
  ws.on("error", cleanup);
});

app.post("/api/work-tick", async (req, res) => {
  try {
    const { email, seconds, threads, hashesDone } = req.body;

    if (!email || typeof email !== "string" || !email.includes("@")) {
      return res.status(400).json({ error: "Email FaucetPay invalide." });
    }

    const validHashes = Number(hashesDone);
    if (!Number.isFinite(validHashes) || validHashes <= 0) {
      return res.status(400).json({ error: "Aucun travail CPU réel effectué." });
    }

    const cleanEmail = email.trim().toLowerCase();
    const validSeconds = Math.max(1, Math.min(Number(seconds) || 12, 20));
    const validThreads = Math.max(1, Math.min(Number(threads) || 1, 16));

    const user = await getOrCreateUser(cleanEmail);
    const now = Date.now();

    if (now - Number(user.last_tick_at) < 9000) {
      return res.status(429).json({ error: "Trop de requêtes." });
    }

    const powerFactor = Math.min(validThreads / 4, 1.5);
    const earnedUsd = validSeconds * USD_PER_SECOND * powerFactor;

    let newBalance = Number((Number(user.balance_usd) + earnedUsd).toFixed(8));
    let newTotalPaid = Number(user.total_paid_usd);
    let payoutSent = false;
    let txId = null;

    if (newBalance >= PAYOUT_THRESHOLD_USD) {
      const amountToPay = PAYOUT_THRESHOLD_USD;
      const balanceBeforePayout = newBalance;
      newBalance = Number((newBalance - amountToPay).toFixed(8));

      await pool.query(
        "UPDATE users SET balance_usd = $1, total_paid_usd = $2, last_tick_at = $3 WHERE email = $4",
        [newBalance, newTotalPaid, now, cleanEmail]
      );

      const fpResult = await sendFaucetPayPayout(cleanEmail, amountToPay, PAYOUT_CURRENCY);

      if (fpResult && fpResult.status === 200) {
        payoutSent = true;
        txId = fpResult.payout_id || fpResult.txid || "OK";
        newTotalPaid = Number((newTotalPaid + amountToPay).toFixed(8));
        await pool.query(
          "UPDATE users SET balance_usd = $1, total_paid_usd = $2, last_tick_at = $3 WHERE email = $4",
          [newBalance, newTotalPaid, now, cleanEmail]
        );
      } else {
        newBalance = balanceBeforePayout;
        await pool.query(
          "UPDATE users SET balance_usd = $1, total_paid_usd = $2, last_tick_at = $3 WHERE email = $4",
          [newBalance, newTotalPaid, now, cleanEmail]
        );
        return res.status(502).json({
          error: "Échec paiement FaucetPay",
          details: fpResult
        });
      }
    } else {
      await pool.query(
        "UPDATE users SET balance_usd = $1, total_paid_usd = $2, last_tick_at = $3 WHERE email = $4",
        [newBalance, newTotalPaid, now, cleanEmail]
      );
    }

    return res.json({
      balance: newBalance,
      totalPaid: newTotalPaid,
      payoutSent,
      payoutAmount: payoutSent ? PAYOUT_THRESHOLD_USD : 0,
      currency: PAYOUT_CURRENCY,
      txId
    });
  } catch (err) {
    console.error(err);
    return res.status(500).json({ error: "Erreur serveur interne." });
  }
});

initDb()
  .then(() => {
    server.listen(PORT, "0.0.0.0", () => {
      console.log(`Serveur lancé sur le port ${PORT}`);
    });
  })
  .catch((err) => {
    console.error("Erreur initialisation base de données :", err);
  });