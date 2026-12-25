require("dotenv").config();
const path = require("path");
const express = require("express");
const { MongoClient } = require("mongodb");

const app = express();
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

// EJS setup
app.set("view engine", "ejs");
app.set("views", path.join(__dirname, "views"));

const clients = new Set();

let latestSummary = {
  passed_words: 0,
  rejected_words: 0,
  remaining_words: 0,
  total_words: 0,
  updated_at: new Date().toISOString(),
};

let recentWords = [];
let lastWordId = null;
let lastWordsCount = 0;

let summaryClient = null;
let wordsClient = null;
let summaryPoll = null;
let wordsPoll = null;
let summaryStream = null;
let wordsStream = null;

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

  return {
    key: String(doc._id),
    word,
    meta: {
      pos,
      level: rawMeta.level ?? null,
      profanityScore: rawMeta.profanityScore ?? null,
    },
  };
}

function pushToMemory(entry) {
  if (recentWords.some((item) => item.key === entry.key)) return false;
  recentWords.unshift(entry);
  if (recentWords.length > MAX_WORDS) {
    recentWords.length = MAX_WORDS;
  }
  return true;
}

function broadcast(eventName, payload) {
  const msg = `event: ${eventName}\ndata: ${JSON.stringify(payload)}\n\n`;
  for (const res of clients) {
    res.write(msg);
  }
}

// Health check for Render
app.get("/health", (_req, res) => {
  res.status(200).json({ ok: true, db_count: lastWordsCount });
});

// Main EJS page
app.get("/", (_req, res) => {
  res.render("index", {
    maxWords: MAX_WORDS,
    initialSummary: latestSummary,
    initialWords: recentWords,
    initialDbCount: lastWordsCount,
  });
});

// Live SSE stream
app.get("/events", (req, res) => {
  res.writeHead(200, {
    "Content-Type": "text/event-stream",
    "Cache-Control": "no-cache, no-transform",
    Connection: "keep-alive",
    "X-Accel-Buffering": "no",
  });
  res.flushHeaders?.();

  res.write(`event: summary\ndata: ${JSON.stringify(latestSummary)}\n\n`);
  res.write(`event: db_count\ndata: ${JSON.stringify({ count: lastWordsCount })}\n\n`);
  res.write(`event: init_words\ndata: ${JSON.stringify(recentWords)}\n\n`);

  clients.add(res);
  req.on("close", () => clients.delete(res));
});

// Keep SSE alive on Render proxies
setInterval(() => {
  for (const res of clients) {
    res.write(": ping\n\n");
  }
}, 25000).unref();

async function connectDatabases() {
  if (!SUMMARY_MONGO_URI || !SUMMARY_DB_NAME || !WORDS_MONGO_URI || !WORDS_DB_NAME) {
    console.error("Missing MongoDB environment variables. Set them in .env or Render.");
    return;
  }

  try {
    summaryClient = new MongoClient(SUMMARY_MONGO_URI);
    wordsClient = new MongoClient(WORDS_MONGO_URI);

    await Promise.all([summaryClient.connect(), wordsClient.connect()]);
    console.log("Both MongoDB databases connected.");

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

    lastWordsCount = await wordsCol.estimatedDocumentCount();
    broadcast("db_count", { count: lastWordsCount });

    const initDocs = await wordsCol
      .find({ "word.en": { $exists: true, $ne: "" } }, wordProjection)
      .sort({ _id: -1 })
      .limit(MAX_WORDS)
      .toArray();

    recentWords = initDocs.map(extractEntry).filter(Boolean).slice(0, MAX_WORDS);
    if (initDocs.length > 0) {
      lastWordId = initDocs[0]._id;
    }
    broadcast("init_words", recentWords);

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

    // Summary live sync
    const startSummaryPolling = () => {
      if (summaryPoll) return;
      summaryPoll = setInterval(async () => {
        try {
          pushSummary(await summaryCol.findOne({ _id: SUMMARY_ID }));
        } catch (err) {
          console.error("Summary poll error:", err.message);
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

    // Words live sync (count check first -> load new docs)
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
          console.error("Words poll error:", err.message);
        }
      }, POLL_INTERVAL_MS);
    };

    try {
      wordsStream = wordsCol.watch(
        [{ $match: { operationType: "insert" } }],
        { fullDocument: "updateLookup" }
      );
      wordsStream.on("change", (c) => {
        handleNewDoc(c.fullDocument, lastWordsCount + 1);
      });
      wordsStream.on("error", () => {
        wordsStream?.close().catch(() => {});
        startWordsPolling();
      });
    } catch {
      startWordsPolling();
    }
  } catch (err) {
    console.error("MongoDB connection error:", err.message);
  }
}

// Start HTTP server FIRST so Render binds port immediately
const server = app.listen(PORT, "0.0.0.0", () => {
  console.log(`Server running on http://localhost:${PORT}`);
  connectDatabases();
});

const cleanup = async () => {
  console.log("\nStopping server...");
  if (summaryPoll) clearInterval(summaryPoll);
  if (wordsPoll) clearInterval(wordsPoll);

  for (const res of clients) res.end();
  clients.clear();

  if (typeof server.closeAllConnections === "function") {
    server.closeAllConnections();
  }

  const forceExit = setTimeout(() => process.exit(0), 1000);
  forceExit.unref();

  await Promise.allSettled([
    summaryStream?.close(),
    wordsStream?.close(),
    summaryClient?.close(),
    wordsClient?.close(),
  ]);

  server.close(() => process.exit(0));
  process.exit(0);
};

process.on("SIGINT", cleanup);
process.on("SIGTERM", cleanup);
