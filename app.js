require("dotenv").config();
const http = require("http");
const { MongoClient } = require("mongodb");

const PORT = Number(process.env.PORT) || 3000;
const POLL_INTERVAL_MS = Number(process.env.POLL_INTERVAL_MS) || 1500;
const MAX_WORDS = 100;

const SUMMARY_MONGO_URI = process.env.SUMMARY_MONGO_URI;
const SUMMARY_DB_NAME = process.env.SUMMARY_DB_NAME;
const SUMMARY_COLLECTION_NAME = process.env.SUMMARY_COLLECTION_NAME || "words";
const SUMMARY_ID = process.env.SUMMARY_ID || "summary";

const WORDS_MONGO_URI = process.env.WORDS_MONGO_URI;
const WORDS_DB_NAME = process.env.WORDS_DB_NAME;
const WORDS_COLLECTION_NAME = process.env.WORDS_COLLECTION_NAME || "word";

if (!SUMMARY_MONGO_URI || !SUMMARY_DB_NAME || !WORDS_MONGO_URI || !WORDS_DB_NAME) {
  console.error(".env ফাইলে দুটি ডেটাবেজের URI এবং DB_NAME সঠিকভাবে বসান।");
  process.exit(1);
}

const clients = new Set();

let latestSummary = {
  passed_words: 0,
  rejected_words: 0,
  remaining_words: 0,
  total_words: 0,
  updated_at: new Date().toISOString(),
};

let recentWords = []; // সর্বোচ্চ ১০০টা আইটেম
let lastWordId = null;
let lastWordsCount = 0;

function cleanText(raw) {
  return String(raw ?? "")
    .trim()
    .replace(/^['"‘’“”`]+/, "")
    .trim();
}

function toSmartTitleCase(raw) {
  const cleaned = cleanText(raw);
  if (!cleaned) return "";
  return cleaned
    .toLowerCase()
    .replace(/(^|[\s\-\/])([a-z])/g, (_, sep, ch) => sep + ch.toUpperCase());
}

function extractEntry(doc) {
  if (!doc || !doc.word) return null;

  const rawWord = doc.word;
  const en = toSmartTitleCase(rawWord.en);
  if (!en) return null;

  // word অবজেক্টের সব ভাষা (_id বাদে)
  const word = { en };
  for (const [lang, val] of Object.entries(rawWord)) {
    if (lang === "en") continue;
    const cleaned = cleanText(val);
    if (cleaned) word[lang] = cleaned;
  }

  const rawMeta = doc.meta || {};
  const pos = Array.isArray(rawMeta.pos)
    ? rawMeta.pos.map((p) => String(p).trim()).filter(Boolean)
    : rawMeta.pos
      ? [String(rawMeta.pos).trim()]
      : [];

  const meta = {
    pos,
    level: rawMeta.level ?? null,
    profanityScore: rawMeta.profanityScore ?? null,
  };

  return {
    key: String(doc._id), // শুধু ডুপ্লিকেট এড়ানোর জন্য; UI-তে দেখানো হবে না
    word,
    meta,
  };
}

function pushToMemory(entry) {
  if (recentWords.some((item) => item.key === entry.key)) return false;
  recentWords.unshift(entry);
  if (recentWords.length > MAX_WORDS) {
    recentWords.length = MAX_WORDS; // ১০০টার বাইরেরগুলো RAM থেকে ক্লিয়ার
  }
  return true;
}

function broadcast(eventName, payload) {
  const msg = `event: ${eventName}\ndata: ${JSON.stringify(payload)}\n\n`;
  for (const res of clients) {
    res.write(msg);
  }
}

const HTML_PAGE = `<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Word Monitor</title>
  <link rel="preconnect" href="https://fonts.googleapis.com" />
  <link rel="preconnect" href="https://fonts.gstatic.com" crossorigin />
  <link href="https://fonts.googleapis.com/css2?family=JetBrains+Mono:wght@400;500&family=Noto+Sans+Bengali:wght@400;500;600&family=Plus+Jakarta+Sans:wght@400;500;600;700&display=swap" rel="stylesheet" />
  <style>
    *, *::before, *::after {
      box-sizing: border-box;
      margin: 0;
      padding: 0;
    }

    :root {
      --bg: #000000;
      --surface: #0a0a0a;
      --surface-hover: #0f0f0f;
      --border: #1f1f1f;
      --border-strong: #333333;
      --text: #fafafa;
      --text-secondary: #c4c4cc;
      --text-muted: #666666;
    }

    html, body {
      background: var(--bg);
      color: var(--text);
      font-family: "Plus Jakarta Sans", "Noto Sans Bengali", -apple-system, BlinkMacSystemFont, sans-serif;
      -webkit-font-smoothing: antialiased;
      -moz-osx-font-smoothing: grayscale;
      min-height: 100vh;
    }

    .page {
      max-width: 1020px;
      margin: 0 auto;
      padding: 36px 20px 64px;
    }

    /* Top bar */
    .topbar {
      display: flex;
      justify-content: space-between;
      align-items: center;
      margin-bottom: 26px;
      gap: 16px;
      flex-wrap: wrap;
    }

    .brand {
      font-size: 1rem;
      font-weight: 700;
      letter-spacing: -0.02em;
      color: var(--text);
    }

    .brand span {
      color: var(--text-muted);
      font-weight: 400;
      margin-left: 8px;
      font-size: 0.88rem;
    }

    .top-right {
      display: flex;
      align-items: center;
      gap: 10px;
    }

    .db-count {
      font-family: "JetBrains Mono", monospace;
      font-size: 0.7rem;
      color: var(--text-muted);
      padding: 5px 10px;
      border: 1px solid var(--border);
      border-radius: 999px;
      background: var(--surface);
    }

    .live-pill {
      display: inline-flex;
      align-items: center;
      gap: 8px;
      padding: 5px 12px;
      border: 1px solid var(--border-strong);
      border-radius: 999px;
      background: var(--surface);
      font-family: "JetBrains Mono", monospace;
      font-size: 0.7rem;
      font-weight: 500;
      letter-spacing: 0.06em;
      color: var(--text);
      text-transform: uppercase;
    }

    .pulse-dot {
      position: relative;
      width: 6px;
      height: 6px;
      border-radius: 50%;
      background: #ffffff;
    }

    .pulse-dot::after {
      content: "";
      position: absolute;
      inset: -4px;
      border-radius: 50%;
      border: 1px solid rgba(255, 255, 255, 0.55);
      animation: ping 1.6s cubic-bezier(0, 0, 0.2, 1) infinite;
    }

    @keyframes ping {
      0% { transform: scale(0.7); opacity: 0.9; }
      100% { transform: scale(1.9); opacity: 0; }
    }

    /* Metrics strip */
    .metrics {
      display: grid;
      grid-template-columns: repeat(4, 1fr);
      border: 1px solid var(--border);
      border-radius: 12px;
      overflow: hidden;
      background: var(--surface);
    }

    @media (max-width: 680px) {
      .metrics { grid-template-columns: repeat(2, 1fr); }
      .metric:nth-child(2) { border-right: none; }
      .metric:nth-child(1),
      .metric:nth-child(2) { border-bottom: 1px solid var(--border); }
    }

    .metric {
      padding: 20px 24px;
      border-right: 1px solid var(--border);
    }

    .metric:last-child { border-right: none; }

    .metric-label {
      font-size: 0.68rem;
      font-weight: 600;
      text-transform: uppercase;
      letter-spacing: 0.1em;
      color: var(--text-muted);
      margin-bottom: 8px;
    }

    .metric-value {
      font-size: 1.7rem;
      font-weight: 700;
      letter-spacing: -0.03em;
      font-variant-numeric: tabular-nums;
      color: var(--text);
      line-height: 1.1;
    }

    .metric-value.muted { color: var(--text-secondary); }

    /* Progress bar */
    .progress-section { margin: 16px 0 32px; }

    .progress-track {
      width: 100%;
      height: 2px;
      background: #1a1a1a;
      overflow: hidden;
    }

    .progress-fill {
      height: 100%;
      width: 0%;
      background: #ffffff;
      transition: width 0.5s ease;
    }

    .progress-meta {
      display: flex;
      justify-content: space-between;
      align-items: center;
      margin-top: 8px;
      font-family: "JetBrains Mono", monospace;
      font-size: 0.7rem;
      color: var(--text-muted);
    }

    /* Feed panel */
    .feed-panel {
      border: 1px solid var(--border);
      border-radius: 12px;
      background: var(--surface);
      overflow: hidden;
    }

    .feed-header {
      display: flex;
      justify-content: space-between;
      align-items: center;
      padding: 13px 22px;
      border-bottom: 1px solid var(--border);
      font-size: 0.68rem;
      font-weight: 600;
      letter-spacing: 0.1em;
      text-transform: uppercase;
      color: var(--text-muted);
    }

    .feed-count {
      font-family: "JetBrains Mono", monospace;
      font-size: 0.7rem;
      font-weight: 400;
      letter-spacing: 0.02em;
      text-transform: none;
    }

    .word-list {
      max-height: 68vh;
      overflow-y: auto;
    }

    .word-list::-webkit-scrollbar { width: 6px; }
    .word-list::-webkit-scrollbar-track { background: transparent; }
    .word-list::-webkit-scrollbar-thumb {
      background: #222222;
      border-radius: 999px;
    }

    .word-card {
      padding: 18px 22px;
      border-bottom: 1px solid #151515;
      transition: background 0.15s ease;
    }

    .word-card:last-child { border-bottom: none; }
    .word-card:hover { background: var(--surface-hover); }

    .word-card.incoming {
      animation: cardReveal 1.2s ease;
    }

    @keyframes cardReveal {
      0% {
        background: rgba(255, 255, 255, 0.12);
        transform: translateY(-6px);
        opacity: 0;
      }
      30% {
        transform: translateY(0);
        opacity: 1;
      }
      100% {
        background: transparent;
      }
    }

    .card-top {
      display: flex;
      justify-content: space-between;
      align-items: flex-start;
      gap: 12px;
      flex-wrap: wrap;
      margin-bottom: 6px;
    }

    .word-en {
      font-family: "Plus Jakarta Sans", sans-serif;
      font-size: 1.12rem;
      font-weight: 700;
      letter-spacing: -0.02em;
      color: var(--text);
    }

    .meta-badges {
      display: flex;
      align-items: center;
      gap: 6px;
      flex-wrap: wrap;
    }

    .badge {
      font-family: "JetBrains Mono", monospace;
      font-size: 0.64rem;
      font-weight: 500;
      letter-spacing: 0.06em;
      text-transform: uppercase;
      padding: 3px 8px;
      border-radius: 6px;
      border: 1px solid #262626;
      background: #050505;
      color: var(--text-secondary);
    }

    .badge.pos {
      border-color: #3a3a3a;
      color: var(--text);
    }

    .badge.live {
      background: #ffffff;
      border-color: #ffffff;
      color: #000000;
    }

    .word-bn {
      font-family: "Noto Sans Bengali", "Plus Jakarta Sans", sans-serif;
      font-size: 1rem;
      font-weight: 500;
      color: var(--text-secondary);
      margin-bottom: 12px;
      line-height: 1.5;
    }

    .lang-grid {
      display: grid;
      grid-template-columns: repeat(auto-fill, minmax(170px, 1fr));
      gap: 8px;
    }

    .lang-item {
      display: flex;
      align-items: baseline;
      gap: 8px;
      padding: 7px 10px;
      border: 1px solid #181818;
      border-radius: 7px;
      background: #050505;
    }

    .lang-code {
      font-family: "JetBrains Mono", monospace;
      font-size: 0.62rem;
      font-weight: 500;
      text-transform: uppercase;
      color: var(--text-muted);
      flex-shrink: 0;
    }

    .lang-val {
      font-size: 0.84rem;
      color: #d4d4d8;
      word-break: break-word;
      line-height: 1.4;
    }

    .empty {
      padding: 52px 20px;
      text-align: center;
      font-size: 0.85rem;
      color: var(--text-muted);
    }
  </style>
</head>
<body>
  <div class="page">
    <div class="topbar">
      <div class="brand">Word Monitor <span>Live Stream</span></div>
      <div class="top-right">
        <div class="db-count" id="db-count">DB: 0</div>
        <div class="live-pill">
          <span class="pulse-dot"></span>
          <span id="status">LIVE</span>
        </div>
      </div>
    </div>

    <div class="metrics">
      <div class="metric">
        <div class="metric-label">Total</div>
        <div class="metric-value" id="total">0</div>
      </div>
      <div class="metric">
        <div class="metric-label">Valid</div>
        <div class="metric-value" id="passed">0</div>
      </div>
      <div class="metric">
        <div class="metric-label">Rejected</div>
        <div class="metric-value muted" id="rejected">0</div>
      </div>
      <div class="metric">
        <div class="metric-label">Remaining</div>
        <div class="metric-value muted" id="remaining">0</div>
      </div>
    </div>

    <div class="progress-section">
      <div class="progress-track">
        <div class="progress-fill" id="progress-fill"></div>
      </div>
      <div class="progress-meta">
        <span id="progress-text">0.0000% processed</span>
        <span id="updated-at">Waiting for stream...</span>
      </div>
    </div>

    <div class="feed-panel">
      <div class="feed-header">
        <span>Live Feed (Latest 100 Words)</span>
        <span class="feed-count" id="loaded-count">0 / 100</span>
      </div>
      <div class="word-list" id="word-list">
        <div class="empty" id="empty-msg">Waiting for words...</div>
      </div>
    </div>
  </div>

  <script>
    const MAX_WORDS = ${MAX_WORDS};
    const fmt = (n) => Number(n || 0).toLocaleString("en-US");
    const listEl = document.getElementById("word-list");
    const emptyEl = document.getElementById("empty-msg");
    const loadedCountEl = document.getElementById("loaded-count");
    const dbCountEl = document.getElementById("db-count");

    const seenKeys = new Set();

    function updateCounts() {
      const count = listEl.querySelectorAll(".word-card").length;
      loadedCountEl.textContent = count + " / " + MAX_WORDS;
      if (emptyEl) emptyEl.style.display = count === 0 ? "block" : "none";
    }

    function updateSummary(s) {
      const total = Number(s.total_words || 0);
      const passed = Number(s.passed_words || 0);
      const rejected = Number(s.rejected_words || 0);
      const remaining = Number(s.remaining_words || 0);
      const processed = passed + rejected;
      const pct = total > 0 ? (processed / total) * 100 : 0;

      document.getElementById("total").textContent = fmt(total);
      document.getElementById("passed").textContent = fmt(passed);
      document.getElementById("rejected").textContent = fmt(rejected);
      document.getElementById("remaining").textContent = fmt(remaining);
      document.getElementById("progress-fill").style.width = Math.min(100, Math.max(0, pct)) + "%";
      document.getElementById("progress-text").textContent = pct.toFixed(4) + "% processed";
      document.getElementById("updated-at").textContent = "Updated " + new Date(s.updated_at || Date.now()).toLocaleTimeString();
    }

    function createCard(entry, isLive) {
      const card = document.createElement("div");
      card.className = isLive ? "word-card incoming" : "word-card";
      card.dataset.key = entry.key;

      // Top row: EN + Meta badges
      const top = document.createElement("div");
      top.className = "card-top";

      const enEl = document.createElement("div");
      enEl.className = "word-en";
      enEl.textContent = entry.word.en;

      const badges = document.createElement("div");
      badges.className = "meta-badges";

      if (Array.isArray(entry.meta?.pos)) {
        entry.meta.pos.forEach((p) => {
          const b = document.createElement("span");
          b.className = "badge pos";
          b.textContent = p;
          badges.appendChild(b);
        });
      }

      if (entry.meta?.level !== null && entry.meta?.level !== undefined) {
        const b = document.createElement("span");
        b.className = "badge";
        b.textContent = "LVL " + entry.meta.level;
        badges.appendChild(b);
      }

      if (entry.meta?.profanityScore !== null && entry.meta?.profanityScore !== undefined) {
        const b = document.createElement("span");
        b.className = "badge";
        b.textContent = "SCORE " + entry.meta.profanityScore;
        badges.appendChild(b);
      }

      if (isLive) {
        const liveB = document.createElement("span");
        liveB.className = "badge live";
        liveB.textContent = "LIVE";
        badges.appendChild(liveB);
      }

      top.appendChild(enEl);
      top.appendChild(badges);
      card.appendChild(top);

      // Bengali meaning
      if (entry.word.bn) {
        const bnEl = document.createElement("div");
        bnEl.className = "word-bn";
        bnEl.textContent = entry.word.bn;
        card.appendChild(bnEl);
      }

      // All other languages (hi, zh, th, ne, ur, etc.)
      const otherLangs = Object.entries(entry.word).filter(([k]) => k !== "en" && k !== "bn");
      if (otherLangs.length > 0) {
        const grid = document.createElement("div");
        grid.className = "lang-grid";

        otherLangs.forEach(([lang, val]) => {
          const item = document.createElement("div");
          item.className = "lang-item";

          const code = document.createElement("span");
          code.className = "lang-code";
          code.textContent = lang;

          const text = document.createElement("span");
          text.className = "lang-val";
          text.textContent = val;
          if (lang === "ur" || lang === "ar" || lang === "fa") {
            text.dir = "rtl";
          }

          item.appendChild(code);
          item.appendChild(text);
          grid.appendChild(item);
        });

        card.appendChild(grid);
      }

      return card;
    }

    function addEntry(entry, toTop = true, isLive = false) {
      if (!entry || !entry.key || seenKeys.has(entry.key)) return;
      seenKeys.add(entry.key);

      const card = createCard(entry, isLive);
      if (toTop) {
        listEl.prepend(card);
      } else {
        listEl.appendChild(card);
      }

      // DOM-এ সর্বোচ্চ ১০০টাই রাখা
      const cards = listEl.querySelectorAll(".word-card");
      if (cards.length > MAX_WORDS) {
        for (let i = MAX_WORDS; i < cards.length; i++) {
          const oldKey = cards[i].dataset.key;
          if (oldKey) seenKeys.delete(oldKey);
          cards[i].remove();
        }
      }

      updateCounts();
    }

    const es = new EventSource("/events");
    es.addEventListener("summary", (e) => {
      updateSummary(JSON.parse(e.data));
    });
    es.addEventListener("db_count", (e) => {
      const data = JSON.parse(e.data);
      dbCountEl.textContent = "DB: " + fmt(data.count);
    });
    es.addEventListener("init_words", (e) => {
      const words = JSON.parse(e.data);
      listEl.querySelectorAll(".word-card").forEach((c) => c.remove());
      seenKeys.clear();
      words.forEach((w) => addEntry(w, false, false));
    });
    es.addEventListener("new_word", (e) => {
      addEntry(JSON.parse(e.data), true, true);
    });
    es.onerror = () => {
      document.getElementById("status").textContent = "SYNCING";
    };
    es.onopen = () => {
      document.getElementById("status").textContent = "LIVE";
    };
  </script>
</body>
</html>`;

async function start() {
  const summaryClient = new MongoClient(SUMMARY_MONGO_URI);
  const wordsClient = new MongoClient(WORDS_MONGO_URI);

  let summaryPoll = null;
  let wordsPoll = null;
  let summaryStream = null;
  let wordsStream = null;

  await Promise.all([summaryClient.connect(), wordsClient.connect()]);

  const summaryCol = summaryClient.db(SUMMARY_DB_NAME).collection(SUMMARY_COLLECTION_NAME);
  const wordsCol = wordsClient.db(WORDS_DB_NAME).collection(WORDS_COLLECTION_NAME);

  const wordProjection = { projection: { _id: 1, word: 1, meta: 1 } };

  const pushSummary = (doc) => {
    if (!doc) return;
    latestSummary = {
      passed_words: doc.passed_words ?? 0,
      rejected_words: doc.rejected_words ?? 0,
      remaining_words: doc.remaining_words ?? 0,
      total_words: doc.total_words ?? 0,
      updated_at: new Date().toISOString(),
    };
    broadcast("summary", latestSummary);
  };

  pushSummary(await summaryCol.findOne({ _id: SUMMARY_ID }));

  // প্রথমবার কাউন্ট চেক ও সর্বশেষ ১০০টা শব্দ লোড
  lastWordsCount = await wordsCol.estimatedDocumentCount();
  const initDocs = await wordsCol
    .find({ "word.en": { $exists: true, $ne: "" } }, wordProjection)
    .sort({ _id: -1 })
    .limit(MAX_WORDS)
    .toArray();

  recentWords = initDocs.map(extractEntry).filter(Boolean).slice(0, MAX_WORDS);
  if (initDocs.length > 0) {
    lastWordId = initDocs[0]._id;
  }

  const handleNewDoc = (doc, updatedCount) => {
    const entry = extractEntry(doc);
    if (!entry) return;
    if (!pushToMemory(entry)) return;
    lastWordId = doc._id;
    if (typeof updatedCount === "number") {
      lastWordsCount = updatedCount;
      broadcast("db_count", { count: lastWordsCount });
    }
    broadcast("new_word", entry);
  };

  // Summary লাইভ
  const startSummaryPolling = () => {
    if (summaryPoll) return;
    summaryPoll = setInterval(async () => {
      try {
        pushSummary(await summaryCol.findOne({ _id: SUMMARY_ID }));
      } catch (err) {
        console.error("Summary read error:", err.message);
      }
    }, POLL_INTERVAL_MS);
  };

  try {
    summaryStream = summaryCol.watch(
      [
        {
          $match: {
            "documentKey._id": SUMMARY_ID,
            operationType: { $in: ["insert", "update", "replace"] },
          },
        },
      ],
      { fullDocument: "updateLookup" }
    );
    summaryStream.on("change", (c) => pushSummary(c.fullDocument));
    summaryStream.on("error", () => {
      summaryStream?.close().catch(() => {});
      startSummaryPolling();
    });
  } catch {
    startSummaryPolling();
  }

  // Words লাইভ (আগে কাউন্ট চেক করবে -> বাড়লে নতুনগুলো লোড করবে)
  const startWordsPolling = () => {
    if (wordsPoll) return;
    wordsPoll = setInterval(async () => {
      try {
        const currentCount = await wordsCol.estimatedDocumentCount();
        if (currentCount <= lastWordsCount) return;

        lastWordsCount = currentCount;
        broadcast("db_count", { count: currentCount });

        const filter = { "word.en": { $exists: true, $ne: "" } };
        if (lastWordId) filter._id = { $gt: lastWordId };

        const docs = await wordsCol
          .find(filter, wordProjection)
          .sort({ _id: 1 })
          .limit(MAX_WORDS)
          .toArray();

        for (const doc of docs) {
          handleNewDoc(doc);
        }
      } catch (err) {
        console.error("Words read error:", err.message);
      }
    }, POLL_INTERVAL_MS);
  };

  try {
    wordsStream = wordsCol.watch(
      [{ $match: { operationType: "insert" } }],
      { fullDocument: "updateLookup" }
    );
    wordsStream.on("change", async (c) => {
      const nextCount = lastWordsCount + 1;
      handleNewDoc(c.fullDocument, nextCount);
    });
    wordsStream.on("error", () => {
      wordsStream?.close().catch(() => {});
      startWordsPolling();
    });
  } catch {
    startWordsPolling();
  }

  const server = http.createServer((req, res) => {
    const url = new URL(req.url, `http://localhost:${PORT}`);

    if (url.pathname === "/events") {
      res.writeHead(200, {
        "Content-Type": "text/event-stream",
        "Cache-Control": "no-cache",
        Connection: "keep-alive",
      });
      res.write(`event: summary\ndata: ${JSON.stringify(latestSummary)}\n\n`);
      res.write(`event: db_count\ndata: ${JSON.stringify({ count: lastWordsCount })}\n\n`);
      res.write(`event: init_words\ndata: ${JSON.stringify(recentWords)}\n\n`);
      clients.add(res);
      req.on("close", () => clients.delete(res));
      return;
    }

    res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" });
    res.end(HTML_PAGE);
  });

  const cleanup = async () => {
    console.log("\nStopping server...");
    if (summaryPoll) clearInterval(summaryPoll);
    if (wordsPoll) clearInterval(wordsPoll);

    for (const res of clients) {
      res.end();
    }
    clients.clear();

    if (typeof server.closeAllConnections === "function") {
      server.closeAllConnections();
    }

    const forceExit = setTimeout(() => process.exit(0), 1000);
    forceExit.unref();

    await Promise.allSettled([
      summaryStream?.close(),
      wordsStream?.close(),
      summaryClient.close(),
      wordsClient.close(),
    ]);

    server.close(() => process.exit(0));
    process.exit(0);
  };

  process.on("SIGINT", cleanup);
  process.on("SIGTERM", cleanup);

  server.listen(PORT, () => {
    console.log(`Live monitor running at http://localhost:${PORT}`);
  });
}

start().catch((err) => {
  console.error("Start failed:", err.message);
  process.exit(1);
});
