const { WebSocket } = require('ws');

const BASE = 'http://localhost:8080';
const WS_BASE = 'ws://localhost:8080';

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function postExport() {
  const res = await fetch(`${BASE}/api/exports`, { method: 'POST' });
  if (res.status !== 202) {
    throw new Error(`POST /api/exports expected 202, got ${res.status}`);
  }
  const body = await res.json();
  if (!body.exportId || typeof body.exportId !== 'string') {
    throw new Error('POST /api/exports missing exportId');
  }
  return body.exportId;
}

async function getExportsExpect(exportId) {
  const res = await fetch(`${BASE}/api/exports`);
  if (res.status !== 200) {
    throw new Error(`GET /api/exports expected 200, got ${res.status}`);
  }
  const body = await res.json();
  if (!Array.isArray(body.exports)) {
    throw new Error('GET /api/exports missing exports array');
  }
  const found = body.exports.find((x) => x.exportId === exportId);
  if (!found) {
    throw new Error('GET /api/exports did not include created export');
  }
}

function connectExportWs(exportId) {
  return new Promise((resolve, reject) => {
    const ws = new WebSocket(`${WS_BASE}/ws/exports/${exportId}`);
    ws.once('open', () => resolve(ws));
    ws.once('error', reject);
  });
}

function waitForMessage(ws, predicate, timeoutMs, label) {
  return new Promise((resolve, reject) => {
    const timeout = setTimeout(() => {
      cleanup();
      reject(new Error(`Timed out waiting for ${label} (${timeoutMs}ms)`));
    }, timeoutMs);

    const onMessage = (data) => {
      let msg;
      try {
        msg = JSON.parse(data.toString());
      } catch {
        return;
      }
      if (predicate(msg)) {
        cleanup();
        resolve(msg);
      }
    };

    const onClose = () => {
      cleanup();
      reject(new Error(`WebSocket closed while waiting for ${label}`));
    };

    const onError = (err) => {
      cleanup();
      reject(err);
    };

    function cleanup() {
      clearTimeout(timeout);
      ws.off('message', onMessage);
      ws.off('close', onClose);
      ws.off('error', onError);
    }

    ws.on('message', onMessage);
    ws.on('close', onClose);
    ws.on('error', onError);
  });
}

async function testHeartbeat(ws) {
  const pongPromise = new Promise((resolve, reject) => {
    const timeout = setTimeout(() => reject(new Error('No pong received within 2s')), 2000);
    ws.once('pong', () => {
      clearTimeout(timeout);
      resolve();
    });
  });

  ws.ping();
  await pongPromise;
}

async function testCompletionAndDownload() {
  const exportId = await postExport();
  await getExportsExpect(exportId);

  const ws = await connectExportWs(exportId);
  await testHeartbeat(ws);

  const firstProcessing = await waitForMessage(
    ws,
    (m) => m.exportId === exportId && m.status === 'processing' && m.progress && typeof m.progress.processed === 'number',
    10000,
    'first processing message'
  );

  const secondProcessing = await waitForMessage(
    ws,
    (m) => m.exportId === exportId && m.status === 'processing' && m.progress && typeof m.progress.processed === 'number' && m.progress.processed > firstProcessing.progress.processed,
    10000,
    'increasing processing message'
  );

  if (secondProcessing.progress.percentage < 0 || secondProcessing.progress.percentage > 100) {
    throw new Error('Processing percentage out of range');
  }

  const completed = await waitForMessage(
    ws,
    (m) => m.exportId === exportId && m.status === 'completed' && typeof m.downloadUrl === 'string',
    180000,
    'completed message'
  );

  const downloadRes = await fetch(`${BASE}${completed.downloadUrl}`);
  if (downloadRes.status !== 200) {
    throw new Error(`Download expected 200, got ${downloadRes.status}`);
  }

  const contentType = downloadRes.headers.get('content-type') || '';
  const contentDisposition = downloadRes.headers.get('content-disposition') || '';

  if (!contentType.includes('text/csv')) {
    throw new Error(`Unexpected content-type: ${contentType}`);
  }

  if (!contentDisposition.includes(`export-${exportId}.csv`)) {
    throw new Error(`Unexpected content-disposition: ${contentDisposition}`);
  }

  const text = await downloadRes.text();
  if (!text || !text.includes('id,name,email,created_at')) {
    throw new Error('Downloaded CSV is empty or invalid');
  }

  ws.close();
}

async function testCancel() {
  const exportId = await postExport();
  const ws = await connectExportWs(exportId);

  await waitForMessage(
    ws,
    (m) => m.exportId === exportId && (m.status === 'processing' || m.status === 'queued'),
    10000,
    'pre-cancel status'
  );

  ws.send(JSON.stringify({ action: 'cancel' }));

  await waitForMessage(
    ws,
    (m) => m.exportId === exportId && m.status === 'cancelled',
    2000,
    'cancelled message'
  );

  let sawProcessingAfterCancel = false;
  const messageHandler = (data) => {
    try {
      const m = JSON.parse(data.toString());
      if (m.exportId === exportId && m.status === 'processing') {
        sawProcessingAfterCancel = true;
      }
    } catch {
    }
  };

  ws.on('message', messageHandler);
  await sleep(3000);
  ws.off('message', messageHandler);
  ws.close();

  if (sawProcessingAfterCancel) {
    throw new Error('Received processing message after cancellation');
  }
}

async function stopDbContainer() {
  const { execFile } = require('child_process');
  await new Promise((resolve, reject) => {
    execFile('docker', ['stop', 'csv-export-live-dashboard-db-1'], (error) => {
      if (error) {
        reject(error);
        return;
      }
      resolve();
    });
  });
}

async function startDbContainer() {
  const { execFile } = require('child_process');
  await new Promise((resolve, reject) => {
    execFile('docker', ['start', 'csv-export-live-dashboard-db-1'], (error) => {
      if (error) {
        reject(error);
        return;
      }
      resolve();
    });
  });
  await sleep(5000);
}

async function testFailureByDbStop() {
  const exportId = await postExport();
  await stopDbContainer();

  const ws = await connectExportWs(exportId);

  await waitForMessage(
    ws,
    (m) => m.exportId === exportId && m.status === 'failed' && typeof m.error === 'string',
    60000,
    'failed message'
  );

  ws.close();
  await startDbContainer();
}

(async () => {
  try {
    const health = await fetch(`${BASE}/health`);
    if (health.status !== 200) {
      throw new Error(`/health expected 200, got ${health.status}`);
    }

    await testCompletionAndDownload();
    await testCancel();
    await testFailureByDbStop();

    console.log('ALL CHECKS PASSED');
    process.exit(0);
  } catch (error) {
    console.error('VERIFY FAILED:', error.message);
    process.exit(1);
  }
})();
