# Word Monitor — Live MongoDB Dashboard

A lightweight, real-time Node.js dashboard for monitoring MongoDB word processing progress and live multilingual word entries (`en`, `bn`, `hi`, `zh`, `th`, `ne`, `ur`) with metadata (`pos`, `level`, `profanityScore`) in a minimal monochrome UI.

## Features

- **Dual MongoDB Connections** — Reads summary counts and live word documents from two separate MongoDB databases.
- **Count-Checked Real-Time Sync** — Uses Change Streams (MongoDB Atlas / Replica Set) with automatic `estimatedDocumentCount()` polling fallback.
- **Memory-Safe Live Feed** — Keeps only the latest **100** words in both server RAM and the browser DOM; older entries are automatically cleared.
- **Clean Typography & Metadata** — Displays English words in smart title case (stripping stray leading quotes), Bengali meaning, all additional translations (with RTL support for Urdu), and metadata badges (`pos`, `level`, `profanityScore`).
- **Zero Heavy Frameworks** — Built with Node's native `http` module, Server-Sent Events (SSE), `mongodb`, and `dotenv`.
- **Clean Shutdown** — Immediately closes active SSE connections and database clients on `Ctrl + C`.

## Requirements

- Node.js 18+
- MongoDB (Atlas or local/remote instance)

## Setup

1. Install dependencies:

```bash
npm install
