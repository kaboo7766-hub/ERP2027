const express = require('express');
const sqlite3 = require('sqlite3').verbose();
const fs = require('fs');
const os = require('os');
const path = require('path');

const app = express();
const PORT = process.env.PORT || 3000;
const DATA_DIR = path.join(__dirname, 'data');
const DB_PATH = path.join(DATA_DIR, 'nawah_erp.db');

if (!fs.existsSync(DATA_DIR)) fs.mkdirSync(DATA_DIR, { recursive: true });

const db = new sqlite3.Database(DB_PATH);
db.serialize(() => {
  db.run('PRAGMA journal_mode = WAL;');
  db.run(`CREATE TABLE IF NOT EXISTS kv_collections (
    key TEXT PRIMARY KEY,
    json_data TEXT NOT NULL,
    updated_at TEXT NOT NULL
  )`);
  db.run(`CREATE TABLE IF NOT EXISTS movements_log (
    id TEXT PRIMARY KEY,
    time TEXT NOT NULL,
    module TEXT NOT NULL,
    dept_id TEXT,
    entity TEXT,
    title TEXT NOT NULL,
    details TEXT,
    amount REAL,
    user_name TEXT
  )`);
  db.run(`CREATE TABLE IF NOT EXISTS owner_messages (
    id TEXT PRIMARY KEY,
    date TEXT NOT NULL,
    title TEXT NOT NULL,
    body TEXT NOT NULL,
    audience TEXT NOT NULL,
    priority TEXT NOT NULL,
    entity TEXT NOT NULL,
    reads INTEGER DEFAULT 1
  )`);
});

function dbGet(sql, params = []) {
  return new Promise((resolve, reject) => {
    db.get(sql, params, (err, row) => (err ? reject(err) : resolve(row)));
  });
}

function dbAll(sql, params = []) {
  return new Promise((resolve, reject) => {
    db.all(sql, params, (err, rows) => (err ? reject(err) : resolve(rows)));
  });
}

function dbRun(sql, params = []) {
  return new Promise((resolve, reject) => {
    db.run(sql, params, function (err) {
      if (err) reject(err);
      else resolve(this);
    });
  });
}

app.use(express.json({ limit: '15mb' }));
app.use(express.static(path.join(__dirname, 'public')));

// Get full synchronized state from SQLite
app.get('/api/state', async (req, res) => {
  try {
    const rows = await dbAll('SELECT key, json_data FROM kv_collections');
    if (rows.length === 0) return res.json({ empty: true });

    const state = {};
    for (const r of rows) {
      state[r.key] = JSON.parse(r.json_data);
    }
    const movs = await dbAll('SELECT id, time, module, dept_id AS deptId, entity, title, details, amount, user_name AS user FROM movements_log ORDER BY rowid DESC LIMIT 200');
    const msgs = await dbAll('SELECT id, date, title, body, audience, priority, entity, reads FROM owner_messages ORDER BY rowid DESC');
    if (movs.length > 0) state.movements = movs;
    if (msgs.length > 0) state.ownerMessages = msgs;
    res.json(state);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Save full state (initial seed or restore)
app.post('/api/state', async (req, res) => {
  try {
    const state = req.body;
    const now = new Date().toISOString();
    const skipKeys = new Set(['movements', 'ownerMessages']);
    await dbRun('BEGIN TRANSACTION');
    for (const [key, val] of Object.entries(state)) {
      if (skipKeys.has(key)) continue;
      await dbRun(
        'INSERT INTO kv_collections (key, json_data, updated_at) VALUES (?, ?, ?) ON CONFLICT(key) DO UPDATE SET json_data=excluded.json_data, updated_at=excluded.updated_at',
        [key, JSON.stringify(val), now]
      );
    }
    if (Array.isArray(state.movements)) {
      for (const m of state.movements) {
        await dbRun(
          'INSERT OR IGNORE INTO movements_log (id, time, module, dept_id, entity, title, details, amount, user_name) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)',
          [m.id, m.time, m.module, m.deptId, m.entity, m.title, m.details, m.amount, m.user]
        );
      }
    }
    if (Array.isArray(state.ownerMessages)) {
      for (const msg of state.ownerMessages) {
        await dbRun(
          'INSERT INTO owner_messages (id, date, title, body, audience, priority, entity, reads) VALUES (?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(id) DO UPDATE SET reads=excluded.reads',
          [msg.id, msg.date, msg.title, msg.body, msg.audience, msg.priority, msg.entity, msg.reads || 1]
        );
      }
    }
    await dbRun('COMMIT');
    res.json({ ok: true, savedAt: now });
  } catch (err) {
    await dbRun('ROLLBACK').catch(() => {});
    res.status(500).json({ error: err.message });
  }
});

// Atomic endpoint: Append a single movement without overwriting other users
app.post('/api/movements', async (req, res) => {
  try {
    const m = req.body;
    await dbRun(
      'INSERT OR REPLACE INTO movements_log (id, time, module, dept_id, entity, title, details, amount, user_name) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)',
      [m.id, m.time, m.module, m.deptId, m.entity, m.title, m.details, m.amount, m.user]
    );
    res.json({ ok: true });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// Atomic endpoint: Publish or acknowledge owner message
app.post('/api/messages', async (req, res) => {
  try {
    const msg = req.body;
    await dbRun(
      'INSERT INTO owner_messages (id, date, title, body, audience, priority, entity, reads) VALUES (?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(id) DO UPDATE SET reads=excluded.reads',
      [msg.id, msg.date, msg.title, msg.body, msg.audience, msg.priority, msg.entity, msg.reads || 1]
    );
    res.json({ ok: true });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

function getLocalIP() {
  const nets = os.networkInterfaces();
  for (const name of Object.keys(nets)) {
    for (const net of nets[name]) {
      if (net.family === 'IPv4' && !net.internal) return net.address;
    }
  }
  return 'localhost';
}

app.listen(PORT, '0.0.0.0', () => {
  const ip = getLocalIP();
  console.log('====================================================');
  console.log('  Nawah ERP Network Server (SQLite WAL Mode) Ready  ');
  console.log(`  Local PC:      http://localhost:${PORT}`);
  console.log(`  Company LAN:   http://${ip}:${PORT}`);
  console.log('====================================================');
});
