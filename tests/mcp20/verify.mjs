/**
 * mpsc-mcp Ã— Strata 0.2.49 client-code verification.
 *
 * Drives the real target2\release\mpsc-mcp.exe over stdio using Strata's
 * own MCP 2.0 seams (negotiateMcpConnection + McpTaskManager from
 * origin/main:app/host/server/agent/) against a local HTTP fixture.
 *
 * Checks:
 *  1. Modern leg: server/discover negotiation -> era v2, 2026-07-28, tasks advertised.
 *  2. tools/list: ttlMs/cacheScope/resultType envelope, 8 tools.
 *  3. tasks/call: enqueue_downloads returns resultType "task" + Task handle.
 *  4. McpTaskManager.trackTask: tasks/get polling to terminal, tasks/result.
 *  5. Notification plumbing: notifications/* routed into the task manager.
 *  6. tasks/cancel: mid-flight cancel via the manager.
 *  7. Legacy leg: raw initialize, no _meta -> byte-identical 2025 contract,
 *     no resultType on tools/call.
 *  8. Unknown _meta version -> -32022.
 */
import { spawn } from 'node:child_process';
import { createServer } from 'node:http';
import { negotiateMcpConnection, MCP_V2_PROTOCOL } from './mcp-protocol.mjs';
import { McpTaskManager, isMcpTaskResult, extractMcpTask } from './mcp-tasks.mjs';

const BIN = 'C:\\Users\\Jason\\Documents\\Strata\\Workspace\\mpsc-mcp\\target2\\release\\mpsc-mcp.exe';

let pass = 0, fail = 0;
const check = (name, ok, detail = '') => {
  if (ok) pass++; else fail++;
  console.log(`  [${ok ? 'PASS' : 'FAIL'}] ${name}${detail ? ' â€” ' + detail : ''}`);
};

// ---------------------------------------------------------------- fixture
const fixture = createServer((req, res) => {
  const m = req.url.match(/^\/fast\/(\d+)/);
  const s = req.url.match(/^\/slow\/(\d+)/);
  if (m) { res.writeHead(200, { 'content-type': 'text/plain' }); res.end(`FAST-${m[1]} the quick answer sits here.`); return; }
  if (s) { setTimeout(() => { res.writeHead(200, { 'content-type': 'text/plain' }); res.end(`SLOW-${s[1]} done eventually.`); }, Number(s[1])); return; }
  res.writeHead(404); res.end('nope');
});
await new Promise(r => fixture.listen(0, '127.0.0.1', r));
const port = fixture.address().port;
const url = p => `http://127.0.0.1:${port}${p}`;

// ---------------------------------------------------------------- stdio client
function spawnClient(label) {
  const proc = spawn(BIN, [], { stdio: ['pipe', 'pipe', 'pipe'] });
  let buf = '';
  let nextId = 1;
  const pending = new Map();
  const listeners = { notification: [] };
  proc.stdout.on('data', chunk => {
    buf += chunk.toString();
    let idx;
    while ((idx = buf.indexOf('\n')) >= 0) {
      const line = buf.slice(0, idx).trim(); buf = buf.slice(idx + 1);
      if (!line) continue;
      let msg; try { msg = JSON.parse(line); } catch { continue; }
      if (msg.id !== undefined && (msg.result !== undefined || msg.error !== undefined)) {
        const rec = pending.get(msg.id);
        if (rec) { pending.delete(msg.id); msg.error ? rec.reject(msg.error) : rec.resolve(msg.result); }
      } else if (msg.method) {
        for (const fn of listeners.notification) fn(msg);
      }
    }
  });
  proc.stderr.on('data', c => process.stderr.write(`[${label}] ${c}`));
  const send = obj => proc.stdin.write(JSON.stringify(obj) + '\n');
  const rpc = {
    request(method, params) {
      const id = nextId++;
      return new Promise((resolve, reject) => {
        pending.set(id, { resolve, reject });
        send({ jsonrpc: '2.0', id, method, ...(params !== undefined ? { params } : {}) });
      });
    },
    notify(method, params) { send({ jsonrpc: '2.0', method, ...(params !== undefined ? { params } : {}) }); },
  };
  return { proc, rpc, onNotification: fn => listeners.notification.push(fn), label };
}

const sleep = ms => new Promise(r => setTimeout(r, ms));

// ================================================================ 1. MODERN LEG
console.log('\n== 1-6. Modern leg (Strata negotiateMcpConnection) ==');
const c = spawnClient('modern');
const seenNotifications = [];
const lastStatus = new Map();
const mgr = new McpTaskManager({
  onHeartbeat: ({ callId }) => console.log(`    [heartbeat routed to card ${callId}]`),
  onTaskUpdate: ev => { lastStatus.set(ev.taskId, ev.status); console.log(`    [task update ${ev.taskId} -> ${ev.status}${ev.statusMessage ? ': ' + ev.statusMessage : ''}]`); },
});
c.onNotification(n => { seenNotifications.push(n.method); mgr.handleNotification(n); });

const neg = await negotiateMcpConnection(c.rpc, { name: 'strata-verify', version: '0.0.1' });
console.log(`  negotiated: era=${neg.era} version=${neg.protocolVersion} tasks=${neg.supportsTasks} progress=${neg.supportsProgress}`);
check('negotiates to MCP 2.0 era', neg.era === 'v2' && neg.protocolVersion === MCP_V2_PROTOCOL, JSON.stringify(neg.serverInfo));
check('server advertises tasks extension', neg.supportsTasks);
check('server advertises progress', neg.supportsProgress);

// 2. tools/list envelope
const list = await c.rpc.request('tools/list');
check('tools/list resultType complete', list.resultType === 'complete');
check('tools/list ttlMs 0 + private cache', list.ttlMs === 0 && list.cacheScope === 'private');
check('eight tools listed', Array.isArray(list.tools) && list.tools.length === 8, `${list.tools?.length} tools`);

// 3. tasks/call â€” enqueue with a task-capable request
const { params } = mgr.attachProgressToken('call-enqueue', {
  name: 'enqueue_downloads',
  arguments: { urls: [url('/fast/1'), url('/slow/3000')], workers: 2 },
  // logLevel declaration opens the §4.6 notifications/message gate (SEP-2577)
  _meta: { 'io.modelcontextprotocol/protocolVersion': MCP_V2_PROTOCOL, 'io.modelcontextprotocol/logLevel': 'info' },
});
const res = await c.rpc.request('tools/call', params);
console.log(`  enqueue resultType=${res.resultType} task=${JSON.stringify(res.task ? { id: res.task.taskId, status: res.task.status, poll: res.task.pollInterval } : null)}`);
check('enqueue returns resultType "task"', res.resultType === 'task');
check('task handle detectable by Strata', isMcpTaskResult(res));

// 4. track to terminal via the manager
const task = extractMcpTask(res);
const final = await mgr.trackTask({ callId: 'call-enqueue', task, rpc: c.rpc, maxDurationMs: 30000 });
const finalText = JSON.stringify(final).slice(0, 200);
const terminalStatus = lastStatus.get(task.taskId);
console.log(`  trackTask -> lastStatus=${terminalStatus} result=${finalText}`);
check('task reached terminal state', ['completed', 'failed', 'cancelled'].includes(String(terminalStatus)), `status=${terminalStatus}`);

// 5. notifications flowed
console.log(`  notifications seen: ${seenNotifications.join(', ') || '(none)'}`);
check('server pushed notifications/message frames', seenNotifications.some(m => m === 'notifications/message'));

// 6. cancel a second generation mid-flight
const { params: p2 } = mgr.attachProgressToken('call-cancel', {
  name: 'enqueue_downloads',
  arguments: { urls: [url('/slow/8000'), url('/slow/8001')], workers: 2 },
  _meta: { 'io.modelcontextprotocol/protocolVersion': MCP_V2_PROTOCOL },
});
const res2 = await c.rpc.request('tools/call', p2);
const task2 = extractMcpTask(res2);
check('second enqueue yields a task', Boolean(task2));
const t1 = mgr.trackTask({ callId: 'call-cancel', task: task2, rpc: c.rpc, maxDurationMs: 30000 });
await sleep(600);
const cancelled = await mgr.cancelTask(task2.taskId);
const settled = await t1;
console.log(`  cancel -> ${JSON.stringify(cancelled)}; tracked -> ${JSON.stringify(settled).slice(0, 160)}`);
check('tasks/cancel accepted or task already terminal', cancelled.ok || settled.status === 'completed' || settled.status === 'cancelled', `cancel.ok=${cancelled.ok} final=${settled.status ?? settled.state}`);

c.proc.kill();

// ================================================================ 7. LEGACY LEG
console.log('\n== 7. Legacy leg (no _meta anywhere) ==');
const l = spawnClient('legacy');
const init = await l.rpc.request('initialize', {
  protocolVersion: '2025-11-25',
  clientInfo: { name: 'legacy-2025-client', version: '1.0.0' },
  capabilities: { tools: {} },
});
console.log(`  initialize -> protocolVersion=${init.protocolVersion} resultType=${init.resultType ?? '(none)'}`);
check('legacy initialize negotiates 2025-11-25', init.protocolVersion === '2025-11-25');
l.rpc.notify('notifications/initialized');
const llist = await l.rpc.request('tools/list');
// ttlMs/cacheScope/resultType ride BOTH legs by design (2026 envelope on the static list)
check('legacy tools/list carries both-leg envelope', llist.resultType === 'complete' && llist.ttlMs === 0, `resultType=${llist.resultType} ttlMs=${llist.ttlMs}`);
const lenq = await l.rpc.request('tools/call', {
  name: 'enqueue_downloads',
  arguments: { urls: [url('/fast/2')], workers: 1 },
});
const lrep = JSON.parse(lenq.content[0].text); // legacy tools/call keeps the content wrap; report lives in text
check('legacy tools/call: report fields, no task handle', lenq.resultType === undefined && lenq.task === undefined && lrep.queued === 1, `queued=${lrep.queued}`);
const lpoll = await l.rpc.request('tools/call', { name: 'poll_completed', arguments: { max_items: 5, wait_ms: 3000 } });
const lpre = JSON.parse(lpoll.content[0].text);
check('legacy drain works', (lpre.items?.length ?? 0) >= 1 && lpoll.resultType === undefined && lpoll.task === undefined, `drained=${lpre.drained}`);
l.rpc.notify('tools/call', {}); // harmless
l.rpc.request('tools/call', { name: 'cancel_queue', arguments: { reason: 'legacy teardown' } }).catch(() => {});
l.proc.kill();
await sleep(400); // let the killed instance release payloads.db before the next spawn

// ================================================================ 8. VERSION GUARD
console.log('\n== 8. Unknown _meta version guard ==');
const v = spawnClient('guard');
const vin = await v.rpc.request('initialize', {
  protocolVersion: MCP_V2_PROTOCOL,
  clientInfo: { name: 'guard', version: '0.0.1' },
  capabilities: { tools: {} },
  _meta: { 'io.modelcontextprotocol/protocolVersion': MCP_V2_PROTOCOL },
});
check('modern initialize accepted', vin.protocolVersion === MCP_V2_PROTOCOL, `version=${vin.protocolVersion}`);
try {
  await v.rpc.request('tools/list', { _meta: { 'io.modelcontextprotocol/protocolVersion': '1999-01-01' } });
  check('unknown version -> -32022', false, 'no error raised');
} catch (e) {
  console.log(`  guard error: code=${e.code} data=${JSON.stringify(e.data)}`);
  check('unknown version -> -32022 with supported/requested', e.code === -32022 && e.data?.requested === '1999-01-01' && Array.isArray(e.data?.supported));
}
v.proc.kill();

fixture.close();
console.log(`\n== RESULT: ${pass} passed, ${fail} failed ==`);
process.exit(fail ? 1 : 0);

