const dotenv = require('dotenv');
const path = require('path');
const fs = require('fs');
const express = require('express');
const { Pool } = require('pg');
const { createClient } = require('redis');
const { randomUUID } = require('crypto');
const { WebSocketServer } = require('ws');

dotenv.config();

const PORT = Number(process.env.PORT || 8080);
const DATABASE_URL = process.env.DATABASE_URL;
const REDIS_URL = process.env.REDIS_URL;
const EXPORT_BATCH_SIZE = Number(process.env.EXPORT_BATCH_SIZE || 2000);
const EXPORTS_DIR = process.env.EXPORTS_DIR || 'exports';

if (!DATABASE_URL || !REDIS_URL) {
  throw new Error('Missing required env vars: DATABASE_URL and REDIS_URL');
}

const exportsAbsoluteDir = path.resolve(process.cwd(), EXPORTS_DIR);
fs.mkdirSync(exportsAbsoluteDir, { recursive: true });

const pool = new Pool({ connectionString: DATABASE_URL });
const redisPub = createClient({ url: REDIS_URL });
const redisSub = createClient({ url: REDIS_URL });

pool.on('error', (error) => {
  console.error('PostgreSQL pool error:', error.message);
});

redisPub.on('error', (error) => {
  console.error('Redis publisher error:', error.message);
});

redisSub.on('error', (error) => {
  console.error('Redis subscriber error:', error.message);
});

const app = express();
app.use(express.json());
app.use(express.static(path.join(process.cwd(), 'public')));

const queuedJobs = [];
let workerBusy = false;
const cancellationRequested = new Set();

const wsGroups = new Map();

function nowIso() {
  return new Date().toISOString();
}

function exportChannel(exportId) {
  return `export-progress:${exportId}`;
}

function parseDateToIso(value) {
  return value ? new Date(value).toISOString() : null;
}

function mapExportListRow(row) {
  return {
    exportId: row.export_id,
    status: row.status,
    createdAt: new Date(row.created_at).toISOString(),
    completedAt: parseDateToIso(row.completed_at)
  };
}

function csvEscape(value) {
  const str = String(value ?? '');
  if (str.includes('"') || str.includes(',') || str.includes('\n')) {
    return `"${str.replace(/"/g, '""')}"`;
  }
  return str;
}

async function publishExportMessage(exportId, payload) {
  await redisPub.publish(exportChannel(exportId), JSON.stringify(payload));
}

function getOrCreateWsGroup(exportId) {
  const existing = wsGroups.get(exportId);
  if (existing) {
    return existing;
  }

  const group = {
    clients: new Set(),
    subscribed: false
  };
  wsGroups.set(exportId, group);
  return group;
}

function broadcastRaw(exportId, rawMessage) {
  const group = wsGroups.get(exportId);
  if (!group) {
    return;
  }

  for (const client of group.clients) {
    if (client.readyState === client.OPEN) {
      client.send(rawMessage);
    }
  }
}

async function ensureSubscribed(exportId) {
  const group = getOrCreateWsGroup(exportId);
  if (group.subscribed) {
    return;
  }

  await redisSub.subscribe(exportChannel(exportId), (message) => {
    broadcastRaw(exportId, message);
  });

  group.subscribed = true;
}

async function maybeUnsubscribe(exportId) {
  const group = wsGroups.get(exportId);
  if (!group || group.clients.size > 0 || !group.subscribed) {
    return;
  }

  await redisSub.unsubscribe(exportChannel(exportId));
  wsGroups.delete(exportId);
}

function enqueueExport(exportId) {
  queuedJobs.push(exportId);
  processQueue().catch((error) => {
    console.error('Queue processor failed:', error);
  });
}

async function updateExportStatus(exportId, values) {
  const setClauses = [];
  const params = [];
  let paramIndex = 1;

  for (const [key, value] of Object.entries(values)) {
    setClauses.push(`${key} = $${paramIndex}`);
    params.push(value);
    paramIndex += 1;
  }

  if (setClauses.length === 0) {
    return;
  }

  params.push(exportId);
  await pool.query(`UPDATE exports SET ${setClauses.join(', ')} WHERE export_id = $${paramIndex}`, params);
}

async function markCancelled(exportId) {
  cancellationRequested.add(exportId);

  const rowRes = await pool.query('SELECT status FROM exports WHERE export_id = $1', [exportId]);
  if (rowRes.rowCount === 0) {
    return false;
  }

  const currentStatus = rowRes.rows[0].status;
  if (['completed', 'failed', 'cancelled'].includes(currentStatus)) {
    return false;
  }

  await updateExportStatus(exportId, {
    status: 'cancelled',
    completed_at: new Date()
  });

  await publishExportMessage(exportId, {
    exportId,
    status: 'cancelled',
    timestamp: nowIso()
  });

  return true;
}

async function processQueue() {
  if (workerBusy) {
    return;
  }

  workerBusy = true;
  try {
    while (queuedJobs.length > 0) {
      const exportId = queuedJobs.shift();
      await processExportJob(exportId);
    }
  } finally {
    workerBusy = false;
  }
}

async function processExportJob(exportId) {
  const startedAt = Date.now();
  const startedDate = new Date();

  try {
    if (cancellationRequested.has(exportId)) {
      return;
    }

    const totalResult = await pool.query('SELECT COUNT(*)::int AS total FROM users');
    const total = totalResult.rows[0].total;

    await updateExportStatus(exportId, {
      status: 'processing',
      started_at: startedDate,
      total_rows: total,
      processed_rows: 0,
      error_message: null
    });

    await publishExportMessage(exportId, {
      exportId,
      status: 'processing',
      progress: {
        total,
        processed: 0,
        percentage: 0,
        etaSeconds: null
      },
      timestamp: nowIso()
    });

    const filePath = path.join(exportsAbsoluteDir, `export-${exportId}.csv`);
    const writeStream = fs.createWriteStream(filePath, { encoding: 'utf8' });

    writeStream.write('id,name,email,created_at\n');

    let processed = 0;
    let offset = 0;

    while (offset < total) {
      if (cancellationRequested.has(exportId)) {
        writeStream.end();
        try {
          fs.unlinkSync(filePath);
        } catch (error) {
        }
        return;
      }

      const batch = await pool.query(
        `SELECT id, name, email, created_at
         FROM users
         ORDER BY id
         LIMIT $1 OFFSET $2`,
        [EXPORT_BATCH_SIZE, offset]
      );

      for (const row of batch.rows) {
        const line = `${row.id},${csvEscape(row.name)},${csvEscape(row.email)},${new Date(row.created_at).toISOString()}\n`;
        writeStream.write(line);
      }

      processed += batch.rowCount;
      offset += batch.rowCount;

      if (cancellationRequested.has(exportId)) {
        writeStream.end();
        try {
          fs.unlinkSync(filePath);
        } catch (error) {
        }
        return;
      }

      const elapsedSeconds = Math.max((Date.now() - startedAt) / 1000, 0.001);
      const speed = processed / elapsedSeconds;
      const remainingRows = Math.max(total - processed, 0);
      const etaSeconds = speed > 0 ? Math.ceil(remainingRows / speed) : null;
      const percentage = total > 0 ? Number(((processed / total) * 100).toFixed(2)) : 100;

      await updateExportStatus(exportId, {
        status: 'processing',
        processed_rows: processed,
        total_rows: total
      });

      await publishExportMessage(exportId, {
        exportId,
        status: 'processing',
        progress: {
          total,
          processed,
          percentage,
          etaSeconds
        },
        timestamp: nowIso()
      });

      if (batch.rowCount === 0) {
        break;
      }
    }

    writeStream.end();

    const stats = fs.statSync(filePath);
    const durationSeconds = Number(((Date.now() - startedAt) / 1000).toFixed(2));

    await updateExportStatus(exportId, {
      status: 'completed',
      processed_rows: total,
      total_rows: total,
      file_path: filePath,
      file_size: stats.size,
      completed_at: new Date()
    });

    await publishExportMessage(exportId, {
      exportId,
      status: 'completed',
      downloadUrl: `/api/exports/${exportId}/download`,
      fileSize: Number(stats.size),
      durationSeconds
    });
  } catch (error) {
    console.error(`Export ${exportId} failed:`, error);

    try {
      await updateExportStatus(exportId, {
        status: 'failed',
        completed_at: new Date(),
        error_message: error.message
      });
    } catch (updateError) {
      console.error(`Failed to persist failed state for ${exportId}:`, updateError.message);
    }

    try {
      await publishExportMessage(exportId, {
        exportId,
        status: 'failed',
        error: error.message,
        timestamp: nowIso()
      });
    } catch (publishError) {
      console.error(`Failed to publish failed message for ${exportId}:`, publishError.message);
    }
  } finally {
    cancellationRequested.delete(exportId);
  }
}

async function sendCurrentState(ws, exportId) {
  const result = await pool.query(
    `SELECT export_id, status, total_rows, processed_rows, file_size, started_at, completed_at, error_message
     FROM exports
     WHERE export_id = $1`,
    [exportId]
  );

  if (result.rowCount === 0) {
    ws.send(JSON.stringify({
      exportId,
      status: 'failed',
      error: 'Export not found',
      timestamp: nowIso()
    }));
    return;
  }

  const row = result.rows[0];

  if (row.status === 'completed') {
    const durationSeconds = row.started_at && row.completed_at
      ? Math.max((new Date(row.completed_at) - new Date(row.started_at)) / 1000, 0)
      : 0;

    ws.send(JSON.stringify({
      exportId,
      status: 'completed',
      downloadUrl: `/api/exports/${exportId}/download`,
      fileSize: Number(row.file_size || 0),
      durationSeconds: Number(durationSeconds.toFixed(2))
    }));
    return;
  }

  if (row.status === 'failed') {
    ws.send(JSON.stringify({
      exportId,
      status: 'failed',
      error: row.error_message || 'Export failed',
      timestamp: nowIso()
    }));
    return;
  }

  if (row.status === 'cancelled') {
    ws.send(JSON.stringify({
      exportId,
      status: 'cancelled',
      timestamp: nowIso()
    }));
    return;
  }

  const total = Number(row.total_rows || 0);
  const processed = Number(row.processed_rows || 0);
  const percentage = total > 0 ? Number(((processed / total) * 100).toFixed(2)) : 0;

  ws.send(JSON.stringify({
    exportId,
    status: row.status,
    progress: {
      total,
      processed,
      percentage,
      etaSeconds: null
    },
    timestamp: nowIso()
  }));
}

app.post('/api/exports', async (_req, res) => {
  try {
    const exportId = randomUUID();

    await pool.query(
      'INSERT INTO exports (export_id, status, created_at) VALUES ($1, $2, NOW())',
      [exportId, 'queued']
    );

    enqueueExport(exportId);

    res.status(202).json({ exportId });
  } catch (error) {
    res.status(500).json({ error: 'Unable to create export job' });
  }
});

app.get('/api/exports', async (_req, res) => {
  try {
    const result = await pool.query(
      `SELECT export_id, status, created_at, completed_at
       FROM exports
       ORDER BY created_at DESC
       LIMIT 20`
    );

    res.json({ exports: result.rows.map(mapExportListRow) });
  } catch (error) {
    res.status(500).json({ error: 'Unable to fetch exports' });
  }
});

app.get('/api/exports/:exportId/download', async (req, res) => {
  try {
    const { exportId } = req.params;

    const result = await pool.query(
      'SELECT status, file_path FROM exports WHERE export_id = $1',
      [exportId]
    );

    if (result.rowCount === 0) {
      return res.status(404).json({ error: 'Export not found' });
    }

    const row = result.rows[0];

    if (row.status !== 'completed' || !row.file_path) {
      return res.status(409).json({ error: 'Export is not completed yet' });
    }

    if (!fs.existsSync(row.file_path)) {
      return res.status(404).json({ error: 'Export file not found' });
    }

    res.setHeader('Content-Type', 'text/csv');
    res.setHeader('Content-Disposition', `attachment; filename="export-${exportId}.csv"`);

    return fs.createReadStream(row.file_path).pipe(res);
  } catch (error) {
    return res.status(500).json({ error: 'Unable to download export file' });
  }
});

app.get('/health', async (_req, res) => {
  try {
    await pool.query('SELECT 1');
    await redisPub.ping();
    return res.status(200).json({ ok: true });
  } catch (error) {
    return res.status(500).json({ ok: false });
  }
});

const wss = new WebSocketServer({ noServer: true });

function attachWebSocketHandlers(server) {
server.on('upgrade', async (request, socket, head) => {
  const pathname = new URL(request.url, `http://${request.headers.host}`).pathname;
  const match = pathname.match(/^\/ws\/exports\/([A-Za-z0-9-]+)$/);

  if (!match) {
    socket.write('HTTP/1.1 404 Not Found\r\n\r\n');
    socket.destroy();
    return;
  }

  const exportId = match[1];

  wss.handleUpgrade(request, socket, head, async (ws) => {
    ws.exportId = exportId;
    ws.isAlive = true;

    ws.on('pong', () => {
      ws.isAlive = true;
    });

    ws.on('ping', () => {
      ws.pong();
      ws.isAlive = true;
    });

    ws.on('message', async (messageBuffer) => {
      let payload;
      try {
        payload = JSON.parse(messageBuffer.toString('utf8'));
      } catch {
        return;
      }

      if (payload.action === 'cancel') {
        await markCancelled(exportId);
        return;
      }

      if (payload.action === 'ping') {
        ws.send(JSON.stringify({ action: 'pong', timestamp: nowIso() }));
      }
    });

    ws.on('close', async () => {
      const group = wsGroups.get(exportId);
      if (group) {
        group.clients.delete(ws);
      }

      await maybeUnsubscribe(exportId);
    });

    const group = getOrCreateWsGroup(exportId);
    group.clients.add(ws);

    try {
      await ensureSubscribed(exportId);
      await sendCurrentState(ws, exportId);
    } catch (error) {
      ws.send(JSON.stringify({
        exportId,
        status: 'failed',
        error: 'Unable to subscribe to progress updates',
        timestamp: nowIso()
      }));
    }
  });
});
}

setInterval(() => {
  for (const group of wsGroups.values()) {
    for (const ws of group.clients) {
      if (ws.isAlive === false) {
        ws.terminate();
        continue;
      }

      ws.isAlive = false;
      ws.ping();
    }
  }
}, 15000);

async function bootstrap() {
  await redisPub.connect();
  await redisSub.connect();
  await pool.query('SELECT 1');
  console.log('Connected to PostgreSQL and Redis');

  const server = app.listen(PORT, () => {
    console.log(`Server listening on port ${PORT}`);
  });

  attachWebSocketHandlers(server);
}

bootstrap().catch((error) => {
  console.error('Failed to bootstrap application:', error);
  process.exit(1);
});

process.on('SIGTERM', async () => {
  await redisSub.quit();
  await redisPub.quit();
  await pool.end();
  process.exit(0);
});
