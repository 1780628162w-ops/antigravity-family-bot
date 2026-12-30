// Counts your Antigravity use, so the family bot can show your own share, and
// pauses Antigravity when your share is used up.
//
// It reads the model name, timestamp and token numbers from Antigravity's local
// conversation databases (gen_metadata) with transcript_full.jsonl fallback. It
// sends only those numbers and a random computer ID, OS, version and health
// state. What you write never leaves your computer.
//
// Every 5 minutes it scans locally for missed turns (sending nothing when idle)
// and once an hour checks for signed updates approved by the plan owner.
//
// The family bot sends you this file with the one line that sets it up. To take
// it off again, run it with the word "remove".

const CONFIG = {}; // The family bot fills this in for each person.
const RELAY = null; // Filled in before signing when the family runs its own relay.

const fs = require('fs'), os = require('os'), path = require('path'), crypto = require('crypto');
const zlib = require('zlib');
const { spawn, spawnSync } = require('child_process');

const DIR = path.join(os.homedir(), '.family-counter');
const file = (name) => path.join(DIR, name);
const COUNTER = file('family-counter.js');
const GEMINI = path.join(os.homedir(), '.gemini');
const HOOKS = path.join(GEMINI, 'config', 'hooks.json');
const TASK = 'family-counter'; // The background check, in the computer's own list of tasks.
const PLIST = path.join(os.homedir(), 'Library', 'LaunchAgents', TASK + '.plist');
const EVENTS = ['PreInvocation', 'PostInvocation', 'Stop'];
const BATCH_MS = Number(process.env.FAMILY_COUNTER_BATCH_MS || 90000);
const FLUSH_MS = Number(process.env.FAMILY_COUNTER_FLUSH_MS || (process.env.FAMILY_COUNTER_BATCH_MS ? BATCH_MS : 15000));
const SLOW_MS = 600000; // Public ntfy.sh takes 250 messages a day from one home; on our own relay we cap at 2000/day to stay within free tier.
const CHECK_MS = 300000; // Background check runs every 5 minutes. If that fails, the next request triggers it after this time.
const RETRY_MS = 3600000; // Retry a failed self-update on the next hourly sync (transient AV/sleep/cold-start shouldn't lock out 24h).
const PAUSE_HOOK_MS = Number(process.env.FAMILY_COUNTER_PAUSE_MS || 7000); // Covers Starter Tier Cloud Run cold starts under the 15s hook limit.
const IDLE_MS = Number(process.env.FAMILY_COUNTER_IDLE_MS || 120000); // A chat that is at work may still be counted by hooks.
const ACTIVE_GRACE_MS = Number(process.env.FAMILY_COUNTER_ACTIVE_GRACE_MS ?? (process.env.FAMILY_COUNTER_IDLE_MS === '0' ? 0 : 60000));
const ENOUGH = 3; // Requests of a chat without a count before that is called a problem. One can be a canceled request.
const ROWS = 40; // Upper bound on rows per message; packBatch also caps total UTF-8 bytes below the 4096-byte relay limit.
const MAX_BODY_BYTES = 3600;
const MAX_QUEUE_LINES = 5000;
const MAX_QUEUE_AGE_MS = 7 * 86400000;
const MIN_VALID_TS = Date.UTC(2025, 0, 1);

const read = (f) => { try { return fs.readFileSync(f, 'utf8'); } catch { return ''; } };
const parse = (text) => { try { return JSON.parse(text); } catch { return null; } };
const load = (name) => parse(read(file(name))) || {};
const changed = (f) => { try { return fs.statSync(f).mtimeMs; } catch { return 0; } };
const list = (dir) => { try { return fs.readdirSync(dir, { withFileTypes: true }); } catch { return []; } };
const wait = (ms) => new Promise((done) => setTimeout(done, ms));
const SYSTEM = { darwin: 'Mac', win32: 'Windows' }[process.platform] || 'Linux';
const THIRD_PARTY = /(?:^|[^a-z0-9])(claude|gpt|openai|anthropic|sonnet|opus|haiku|o[134])(?:$|[^a-z0-9])/i;
const GEMINI_MODEL = /(?:^|[^a-z0-9])(gemini|neon|carbon|hydrogen|helium|argon|orchestrator|genie|antigravity|auto|pro|flash|flash[-_ ]?lite)(?:$|[^a-z0-9])/i;
const GENERIC_MODEL = /^(auto|default|unknown|orchestrator|gemini)$/i;
const kind = (model) => (THIRD_PARTY.test(String(model || '')) ? 'other' : GEMINI_MODEL.test(String(model || '')) ? 'gemini' : 'other');

// ------------------------------------------------------------ In Antigravity

// Antigravity describes the request on standard input, and may keep that open.
const input = () => new Promise((done) => {
  let text = '';
  process.stdin.setEncoding('utf8');
  process.stdin.on('data', (part) => {
    text += part;
    const data = parse(text);
    if (data) done(data);
  });
  process.stdin.on('end', () => done(parse(text) || {}));
  setTimeout(() => done(parse(text) || {}), 2000).unref();
});

// Runs before and after each model request, and when the work ends.
async function hook() {
  let reply = {};
  try {
    if (Date.now() - changed(file('checked')) > CHECK_MS) background('check');
  } catch {}
  try {
    const event = await input();
    const model = event.modelName || 'gemini';
    const added = count(event, model);
    if (event.hookEventName === 'Stop' && (added > 0 || read(file('waiting.txt')))) {
      try { fs.mkdirSync(DIR, { recursive: true }); fs.writeFileSync(file('flush'), ''); } catch {}
      background('flush'); // Flush quickly at turn end so closing a laptop never strands rows overnight.
    } else if (added > 0) {
      background('send'); // Antigravity never waits for the internet.
    }
    // Work that is already running may finish, with its helpers.
    const helper = event.rootConversationId && event.rootConversationId !== event.conversationId;
    if (event.hookEventName === 'PreInvocation' && !event.invocationNum && !helper) {
      // The owner may have given more Pros, or the last ones were used up since then.
      let reason = paused(model);
      if (reason || Date.now() - changed(file('pause.json')) > SLOW_MS) {
        await getPause(PAUSE_HOOK_MS).catch(() => {});
        reason = paused(model);
      }
      if (reason) {
        reply = { injectSteps: [{ errorMessage: { userMessage: reason } }], terminationBehavior: 'terminate' };
      }
    }
  } catch {
    // If anything goes wrong, let Antigravity carry on as normal.
  }
  process.stdout.write(JSON.stringify(reply), () => process.exit());
}

function background(task) {
  try {
    const child = spawn(process.execPath, [__filename, task], { detached: true, stdio: 'ignore', windowsHide: true });
    child.on('error', () => {});
    child.unref();
  } catch {}
}

const SLEEP = new Int32Array(new SharedArrayBuffer(4));
const RETRY_CODES = new Set(['EBUSY', 'EPERM', 'EACCES']);

function retryFs(fn, tries = 6, delayMs = 40) {
  for (let i = 0; ; i++) {
    try { return fn(); } catch (err) {
      if (i + 1 >= tries || !RETRY_CODES.has(err && err.code)) throw err;
      Atomics.wait(SLEEP, 0, 0, delayMs * (i + 1));
    }
  }
}

function writeAtomic(target, text) {
  fs.mkdirSync(path.dirname(target), { recursive: true });
  const tmp = target + '.' + process.pid + '.' + crypto.randomBytes(4).toString('hex') + '.tmp';
  try {
    fs.writeFileSync(tmp, text);
    retryFs(() => fs.renameSync(tmp, target));
  } catch (err) {
    try { fs.rmSync(tmp, { force: true }); } catch {}
    throw err;
  }
}

function rmSafe(target, opts = {}) {
  try { fs.rmSync(target, { force: true, maxRetries: 5, retryDelay: 50, ...opts }); } catch {}
}

// Takes a lock file, first moving aside one older than staleMs that a crashed run left behind.
// Returns the unique owner token so unlock() never deletes another active process's lock after laptop sleep.
function tryLock(lock, staleMs) {
  try { fs.mkdirSync(DIR, { recursive: true }); } catch {}
  try {
    if (Date.now() - fs.statSync(lock).mtimeMs > staleMs) {
      const stale = lock + '.stale.' + process.pid + '.' + crypto.randomBytes(3).toString('hex');
      try { fs.renameSync(lock, stale); rmSafe(stale); } catch {}
    }
  } catch {}
  const token = process.pid + ':' + crypto.randomBytes(6).toString('hex');
  try {
    const fd = fs.openSync(lock, 'wx');
    try { fs.writeSync(fd, token); } finally { fs.closeSync(fd); }
    return token;
  } catch {
    return '';
  }
}

function unlock(lock, token) {
  if (token && read(lock) !== token) return;
  rmSafe(lock);
}

// Short file lock so concurrent hooks (e.g. PostInvocation + Stop + background check) never double-count the same chat.
// Waiters give up after `ms`, but a lock is only broken after a minute, so a slow count() is never run twice at once.
function withLock(name, ms, fn, fallback) {
  const lock = file(name), end = Date.now() + ms;
  let token = '';
  while (!(token = tryLock(lock, 60000))) {
    if (Date.now() >= end) return fallback;
    Atomics.wait(SLEEP, 0, 0, 10);
  }
  try { return fn(); } finally { unlock(lock, token); }
}

// ------------------------------------------------------------ Protobuf / SQLite gen_metadata

function pbVarint(buf, pos) {
  let val = 0n, shift = 0n;
  while (pos < buf.length && shift < 64n) {
    const b = buf[pos++];
    val |= BigInt(b & 0x7f) << shift;
    if ((b & 0x80) === 0) return [val, pos];
    shift += 7n;
  }
  return null;
}

function pbFields(buf) {
  if (!Buffer.isBuffer(buf) || !buf.length) return null;
  const out = [];
  for (let pos = 0; pos < buf.length;) {
    const tag = pbVarint(buf, pos);
    if (!tag) return null;
    const field = Number(tag[0] >> 3n), wire = Number(tag[0] & 7n);
    if (field <= 0 || field > 536870911) return null;
    const num = wire === 0 || wire === 2 ? pbVarint(buf, tag[1]) : [0n, tag[1]];
    if (!num) return null;
    pos = num[1];
    if (wire === 0) { out.push([field, wire, num[0]]); continue; }
    const len = wire === 2 ? Number(num[0]) : { 1: 8, 5: 4 }[wire]; // Other wire types are unknown.
    if (len === undefined || pos + len > buf.length) return null;
    out.push([field, wire, buf.subarray(pos, pos + len)]);
    pos += len;
  }
  return out;
}

// The last value of a field, as protobuf reads a repeated singular field.
const pbLast = (fields, field, wire = 2) => fields?.findLast(([f, w]) => f === field && w === wire)?.[2];

const safeToken = (big) => (typeof big === 'bigint' && big >= 0n && big <= 1000000000n ? Number(big) : 0);
const safeStr = (buf) => {
  if (!Buffer.isBuffer(buf) || !buf.length || buf.length > 80) return '';
  const s = buf.toString('utf8').trim();
  return /^[\x20-\x7e]+$/.test(s) ? s : '';
};

// Decodes token counts, served model ID, timestamp and step indices from gen_metadata.data.
// Never reads prompt or message content; returns null on unknown/corrupt bytes so callers fall back safely.
function decodeGenMetadata(raw) {
  const top = pbFields(raw instanceof Uint8Array ? Buffer.from(raw.buffer, raw.byteOffset, raw.byteLength) : null);
  const chat = pbFields(pbLast(top, 1));
  if (!chat) return null;
  const text = (field) => chat.reduce((s, [f, w, v]) => (f === field && w === 2 && safeStr(v)) || s, '');
  const model = text(19) || text(21) || text(22);
  const usageBuf = pbLast(chat, 4);
  const usage = usageBuf ? (usageBuf.length ? pbFields(usageBuf) : []) : [];
  if (!usage || (!usageBuf && !model)) return null;
  let ms = 0;
  for (const [f, w, v] of chat) {
    if (f !== 9 || w !== 2 || !v.length) continue;
    const sub = pbFields(v);
    const time = pbFields(pbLast(sub, 4));
    if (!time) continue;
    const candidate = Number(pbLast(time, 1, 0) ?? 0n) * 1000 + Math.floor(Number(pbLast(time, 2, 0) ?? 0n) / 1e6);
    if (candidate >= MIN_VALID_TS && candidate <= Date.now() + 300000) ms = candidate;
  }
  const steps = [];
  const addStep = (big) => { const n = Number(big); if (Number.isSafeInteger(n)) steps.push(n); };
  for (const [f, w, v] of top) {
    if (f === 2 && w === 0) addStep(v);
    else if (f === 2 && w === 2) for (let p = 0, r; p < v.length && (r = pbVarint(v, p)); p = r[1]) addStep(r[0]); // Packed.
  }
  const token = (field) => safeToken(pbLast(usage, field, 0));
  const rawInput = token(2), input = rawInput + token(4), cached = token(5), output = token(3) || token(9);
  const ts = ms >= MIN_VALID_TS && ms <= Date.now() + 300000 ? ms : 0;
  return { model, input, rawInput, cached, output, ts, steps, hasUsage: input > 0 || cached > 0 || output > 0 };
}

function hasSqlite() {
  try { require('node:sqlite'); return true; } catch { return false; }
}

function withDb(db, fn, fallback = null) {
  if (!db || !changed(db)) return fallback;
  let base;
  try {
    const { DatabaseSync } = require('node:sqlite');
    base = new DatabaseSync(db, { readOnly: true, timeout: 1000 });
    try { base.exec('PRAGMA busy_timeout = 1000'); } catch {}
    return fn(base);
  } catch {
    return fallback;
  } finally {
    if (base) try { base.close(); } catch {}
  }
}

function readGenRows(db, afterIdx = -1) {
  return withDb(db, (base) => {
    const raw = base.prepare('SELECT idx, data FROM gen_metadata WHERE idx > ? ORDER BY idx').all(afterIdx);
    const decoded = [];
    let lastModel = '';
    if (afterIdx >= 0 && raw.length) {
      try {
        const prev = base.prepare('SELECT data FROM gen_metadata WHERE idx <= ? ORDER BY idx DESC LIMIT 3').all(afterIdx);
        for (const p of prev) {
          const d = decodeGenMetadata(p.data);
          if (d && d.model) { lastModel = d.model; break; }
        }
      } catch {}
    }
    for (const r of raw) {
      const d = decodeGenMetadata(r.data);
      if (!d) continue;
      if (d.model) lastModel = d.model;
      else if (lastModel) d.model = lastModel;
      decoded.push({ idx: Number(r.idx), ...d });
    }
    return { rows: decoded, lastModel };
  }, null);
}

function maxGenIdx(db) {
  return withDb(db, (base) => {
    const row = base.prepare('SELECT max(idx) AS m FROM gen_metadata').get();
    return row && Number.isFinite(Number(row.m)) && row.m !== null ? Number(row.m) : -1;
  }, -1);
}

// How far the file of a chat was read, and how many requests were counted with and without tokens.
const chatKey = (id) => String(id || 'none').replace(/[^\w-]/g, '') || 'none';
const place = (id) => file('chat-' + chatKey(id));
const CURSOR = { end: 0, line: null, step: -1, genIdx: -1, stepTs: [], genSigs: [], trSigs: [], sawTokens: false, file: '', since: 0, last: 0, counted: 0, blank: 0 };
const counts = (id) => ({ ...CURSOR, ...parse(read(place(id))) });
const SIG_WINDOW_MS = 600000;
const tokenSig = (inp, cached, out) => `${inp},${cached},${out}`;
function takeSig(bag, ts, a, b, matchSteps = null) {
  const i = bag.findIndex(([bt, ba, bb, steps]) => Math.abs(ts - bt) <= SIG_WINDOW_MS && [ba, bb].some((s) => s === a || s === b)
    && !(matchSteps && steps?.length && !matchSteps.some((s) => steps.includes(s))));
  return i >= 0 && bag.splice(i, 1).length > 0;
}
const tokenNums = (row) => [row.input_tokens, row.cache_read_tokens, row.output_tokens].filter(Number.isFinite);
const hasTokenFields = (row) => tokenNums(row).some((n) => n >= 0);
const hasTokens = (row) => tokenNums(row).some((n) => n > 0);
const parseRow = (line) => { const row = line.includes('_tokens"') && parse(line); return row && typeof row === 'object' ? row : null; };
// Lightweight step timestamp extractor that also captures non-token steps (TOOL_CALL/TOOL_RESULT) without JSON-parsing huge blobs.
function extractStepTs(line) {
  if (!line || !line.includes('"step_index"') || !line.includes('"created_at"')) return null;
  const sm = /"step_index"\s*:\s*(\d+)/.exec(line);
  const tm = /"created_at"\s*:\s*"([^"]+)"/.exec(line);
  const ts = tm && Date.parse(tm[1]);
  return sm && ts ? [Number(sm[1]), ts] : null;
}
const linesOf = (buf) => { const nl = buf.lastIndexOf(0x0a); return nl < 0 ? [] : buf.subarray(0, nl).toString('utf8').split('\n'); };
// The byte just after the first n lines, found in the raw bytes so that odd UTF-8 can't shift it.
const afterLine = (buf, n) => { let at = 0; while (n-- > 0) at = buf.indexOf(0x0a, at) + 1; return at; };
const jsonls = (dir) => list(dir).filter((f) => f.isFile() && f.name.endsWith('.jsonl'));
const size = (f) => { try { return fs.statSync(f).size; } catch { return 0; } };

const realPath = (p) => {
  if (!p) return '';
  try { return (fs.realpathSync.native || fs.realpathSync)(p); } catch {
    try { return fs.realpathSync(p); } catch { return p; }
  }
};
const pathKey = (p) => (process.platform === 'win32' ? String(p || '').toLowerCase() : String(p || ''));
const samePath = (a, b) => Boolean(a && b) && pathKey(a) === pathKey(b);

function fullTranscript(chat) {
  if (chat) {
    const dir = path.dirname(chat);
    const full = path.join(dir, 'transcript_full.jsonl');
    if (changed(full)) return realPath(full);
    const chunks = path.join(dir, 'chunks', 'transcript_full');
    if (!changed(chat) && jsonls(chunks).length) return realPath(chunks);
  }
  return realPath(chat);
}

function readFileSlice(fullPath, start, len) {
  if (len <= 0) return Buffer.alloc(0);
  let fd;
  try {
    fd = fs.openSync(fullPath, 'r');
    const buf = Buffer.allocUnsafe(len);
    let got = 0;
    while (got < len) {
      const n = fs.readSync(fd, buf, got, len - got, start + got);
      if (!n) break;
      got += n;
    }
    return buf.subarray(0, got);
  } catch {
    return Buffer.alloc(0);
  } finally {
    if (fd !== undefined) try { fs.closeSync(fd); } catch {}
  }
}

// Reads only [fromByte, min(total, limitByte)) of a transcript file or sorted chunk folder (a file is a folder of one).
function readTranscriptRange(chat, fromByte = 0, limitByte = Infinity) {
  let files = [];
  try {
    const st = fs.statSync(chat);
    files = st.isDirectory()
      ? jsonls(chat).map((f) => path.join(chat, f.name)).sort().map((p) => ({ p, size: size(p) }))
      : [{ p: chat, size: st.size }];
  } catch {}
  const total = files.reduce((s, f) => s + f.size, 0);
  const shrunk = total > 0 && fromByte > total;
  const startByte = shrunk || fromByte < 0 ? 0 : fromByte;
  const endByte = Math.min(total, limitByte);
  const parts = [];
  let offset = 0;
  for (const f of files) {
    const from = Math.max(startByte, offset), to = Math.min(endByte, offset + f.size);
    if (to > from) parts.push(readFileSlice(f.p, from - offset, to - from));
    offset += f.size;
  }
  return { total, startByte, buf: parts.length === 1 ? parts[0] : Buffer.concat(parts), shrunk };
}

function findDbForChat(chatPath, id) {
  if (!id) return '';
  if (chatPath) {
    const norm = path.resolve(chatPath);
    const needle = path.sep + 'brain' + path.sep + id + path.sep;
    const idx = pathKey(norm).lastIndexOf(pathKey(needle));
    const candidate = idx > 0 && path.join(norm.slice(0, idx), 'conversations', id + '.db');
    if (candidate && changed(candidate)) return candidate;
  }
  return conversationRoots().map((root) => path.join(root.dir, 'conversations', id + '.db')).find(changed) || '';
}

// Saves the numbers of new requests as [time, model, input, cached, output].
// Reads SQLite gen_metadata protobuf first when available (getting exact served model + billed tokens),
// and falls back to transcript_full.jsonl (including chunked logs) with strict cross-source dedup.
function count(event, model, opts = {}) {
  const id = event.conversationId, key = chatKey(id);
  return withLock('count-' + key + '.lock', 2000, () => {
    const chat = fullTranscript(event.transcriptPath);
    const db = opts.db || findDbForChat(chat, id);
    const saved = parse(read(place(id)));
    const known = { ...CURSOR, ...saved };
    let migrated = false;
    if (!saved || !Number.isInteger(saved.genIdx)) {
      const seen = load('chats.json');
      const entry = seen[id] || seen[key];
      if (entry && Number.isInteger(entry.genIdx)) known.genIdx = entry.genIdx;
      else if (saved || entry) known.genIdx = maxGenIdx(db);
      migrated = Boolean(saved || entry);
    }
    const installSince = Number(read(file('since'))) || 0;
    const maxTime = Number(opts.maxTime) || 0;
    const switched = Boolean(known.file && chat && !samePath(realPath(known.file), chat));
    // known.step is a monotonic high-water mark across turns; within a single gen_metadata batch, compare against prevStep.
    const see = (steps) => { for (const s of steps) if (s > known.step) known.step = s; };
    const stepTimes = new Map(known.stepTs);
    // Remembers when each step happened, and whether the transcript has token fields at all.
    const note = (row) => {
      const ts = Date.parse(row.created_at);
      if (Number.isFinite(row.step_index) && ts) stepTimes.set(row.step_index, ts);
      if (hasTokenFields(row) && (ts || Date.now()) >= installSince) known.sawTokens = true;
      return ts;
    };

    let baseLine = Number.isInteger(known.line) ? known.line : 0;
    const fromByte = switched ? 0 : Number(known.end) || 0;
    // One-time bootstrap for legacy cursors that saved byte `end` without `line`/`step`.
    if (!switched && known.line === null && fromByte > 0) {
      const probe = readTranscriptRange(chat, 0, fromByte);
      if (probe.total > 0 && fromByte <= probe.total) {
        const prefix = linesOf(probe.buf);
        baseLine = prefix.length;
        if (known.step < 0) {
          for (const row of prefix.map(parseRow).filter(Boolean)) {
            const ts = note(row);
            if (!hasTokens(row)) continue;
            see(Number.isFinite(row.step_index) ? [row.step_index] : []);
            if (ts) known.last = Math.max(known.last, ts);
          }
        }
      }
    }

    const tail = readTranscriptRange(chat, fromByte);
    const reset = switched || tail.shrunk;
    if (reset) {
      baseLine = 0;
      known.sawTokens = false;
      if (known.last) known.since = Math.max(known.since, known.last + 1);
    }
    const newLines = linesOf(tail.buf);
    const newRows = newLines.map((line) => {
      const st = extractStepTs(line);
      if (st) stepTimes.set(st[0], st[1]);
      return parseRow(line);
    });
    newRows.forEach((row) => row && note(row));

    const gen = db ? readGenRows(db, known.genIdx) : null;
    const genRows = gen ? gen.rows : [];
    // Only a gen row without its own time and no known step time needs the older part of the transcript.
    if (tail.startByte > 0 && genRows.some((g) => !g.ts && g.steps.length && !g.steps.some((s) => stepTimes.has(s)))) {
      for (const line of linesOf(readTranscriptRange(chat, 0, tail.startByte).buf)) {
        const st = extractStepTs(line);
        if (st) stepTimes.set(st[0], st[1]);
      }
    }
    const stepModel = new Map(genRows.flatMap((g) => (g.model ? g.steps.map((s) => [s, g.model]) : [])));
    const specific = (name) => (name && !GENERIC_MODEL.test(name) ? name : '');
    const genSigs = known.genSigs.slice(), trSigs = known.trSigs.slice();
    const rows = [];
    let genChanged = false;

    // 1. Primary source: SQLite gen_metadata protobuf rows (exact served model, retries, subagents, IDE).
    const dbAt = genRows.length ? Math.max(changed(db + '-wal'), changed(db)) || Date.now() : 0;
    const prevStep = known.step;
    const genSteps = new Set();
    for (const g of genRows) {
      const ts = g.ts || g.steps.map((s) => stepTimes.get(s)).find(Boolean) || dbAt;
      if (maxTime && ts > maxTime) break; // Leave fresh active-chat rows for hooks first.
      known.genIdx = Math.max(known.genIdx, g.idx);
      genChanged = true;
      if (!g.hasUsage) continue;
      if (ts < installSince) { see(g.steps); continue; }
      const rawSig = tokenSig(g.rawInput, g.cached, g.output);
      const fullSig = tokenSig(g.input, g.cached, g.output);
      if (g.steps.length && g.steps.every((s) => s <= prevStep)) {
        takeSig(trSigs, ts, rawSig, fullSig, g.steps);
        continue; // Already counted via transcript before SQLite flushed.
      }
      g.steps.forEach((s) => genSteps.add(s));
      see(g.steps);
      if (takeSig(trSigs, ts, rawSig, fullSig)) continue; // Already counted via transcript (missing or +1 shifted step_index).
      rows.push([ts, g.model || specific(model) || gen.lastModel || model, g.input, g.cached, g.output]);
      genSigs.push([ts, rawSig, fullSig, g.steps]);
    }

    // 2. Fallback / secondary source: newly appended transcript lines, skipping steps covered by gen_metadata.
    const minTime = Math.max(known.since, installSince);
    const trSeen = new Set();
    let done = newLines.length;
    for (let i = 0; i < newLines.length; i++) {
      const row = newRows[i];
      if (!row || !hasTokens(row)) continue;
      const ts = Date.parse(row.created_at);
      const effTs = ts || Date.now();
      if (maxTime && effTs > maxTime) { done = i; break; } // Stop advancing cursor so hooks or the next scan can process fresh lines.
      const rawIn = Math.max(0, Number(row.input_tokens) || 0);
      const fullIn = rawIn + Math.max(0, Number(row.cache_creation_input_tokens || row.cache_write_tokens) || 0);
      const cached = Math.max(0, Number(row.cache_read_tokens) || 0);
      const out = Math.max(0, Number(row.output_tokens) || 0);
      const rawSig = tokenSig(rawIn, cached, out), fullSig = tokenSig(fullIn, cached, out);
      const step = Number.isFinite(row.step_index) ? row.step_index : null;
      if (step !== null) {
        if (effTs < installSince) continue;
        if (step <= prevStep || genSteps.has(step) || trSeen.has(step)) { takeSig(genSigs, effTs, rawSig, fullSig, [step]); continue; }
        trSeen.add(step);
        see([step]);
      } else if (ts ? ts < minTime : reset || Date.now() < minTime) {
        continue;
      }
      if (takeSig(genSigs, effTs, rawSig, fullSig)) continue;
      const rawModel = String(row.model || '');
      const resolved = specific(rawModel) || stepModel.get(step) || (gen && gen.lastModel) || specific(model) || rawModel || model;
      rows.push([effTs, resolved, fullIn, cached, out]);
      trSigs.push([effTs, rawSig, fullSig, step === null ? [] : [step]]);
    }
    if (tail.total > 0) {
      known.end = tail.startByte + afterLine(tail.buf, done);
      known.line = baseLine + done;
      known.file = chat;
    }

    known.counted += rows.length;
    if (tail.total > 0 && (rows.length || (!reset && saved && saved.sawTokens === undefined && known.counted > 0))) known.sawTokens = true;
    for (const row of rows) known.last = Math.max(known.last, row[0]);
    known.stepTs = [...stepTimes].slice(-60);
    const sigCutoff = Math.max(Date.now(), known.last) - SIG_WINDOW_MS;
    known.genSigs = genSigs.filter((e) => e[0] >= sigCutoff).slice(-40);
    known.trSigs = trSigs.filter((e) => e[0] >= sigCutoff).slice(-40);

    // Without numbers in either source, count the request itself so the bot detects schema changes.
    if (event.hookEventName === 'PostInvocation' && !rows.length && !genRows.some((r) => r.hasUsage) && !(tail.total > 0 && known.sawTokens)) {
      rows.push([Date.now(), model, 0, 0, 0]);
      known.blank++;
    }
    if (rows.length && !withLock('queue.lock', 2000, () => {
      fs.appendFileSync(file('waiting.txt'), rows.map((row) => JSON.stringify([...row, crypto.randomBytes(4).toString('hex')]) + '\n').join(''));
      return true;
    }, false)) return -1;
    if (tail.total > 0 || rows.length || genChanged || migrated) writeAtomic(place(id), JSON.stringify(known));
    return rows.length;
  }, -1);
}

// Why these models are paused for this person, or nothing.
function paused(model) {
  const until = Number((load('pause.json')[kind(model)] || {}).until) * 1000;
  if (!(Date.now() < until)) return '';
  return 'You have used all of your share of the family plan for ' + (kind(model) === 'gemini' ? 'Gemini' : 'Claude and GPT')
    + '. It is paused for you until ' + new Date(until).toLocaleString('en', { weekday: 'short', day: 'numeric', month: 'short',
    hour: 'numeric', minute: '2-digit' }) + '. Ask the owner of the plan if you need more.';
}

// ------------------------------------------------------------ In the background

const relayBase = RELAY && typeof RELAY.base === 'string' ? RELAY.base.replace(/\/+$/, '') : '';
const relayToken = RELAY && typeof RELAY.token === 'string' ? RELAY.token : '';
const relayUrl = (url) => (relayBase && url
  ? String(url).replace(/^https?:\/\/.*\/([^/?]+(?:\/json(?:\?.*)?)?)$/, (_, tail) => relayBase + '/' + tail)
  : url);

async function ask(url, options = {}, ms) {
  const headers = { ...(options.headers || {}) };
  if (relayToken) headers.Authorization = 'Bearer ' + relayToken;
  const response = await fetch(relayUrl(url), { ...options, headers, signal: AbortSignal.timeout(ms) });
  if (!response.ok) throw new Error('error ' + response.status);
  return response.text();
}

function packBatch(lines, info = about(), nowMin = Date.now() / 60000) {
  const baseObj = parse(info) || {};
  const packed = [];
  let count = 0;
  for (const line of lines) {
    if (count >= ROWS) break;
    const row = Array.isArray(line) ? line : parse(line);
    if (!Array.isArray(row) || !Number.isFinite(row[0])) continue;
    const wire = [Math.max(0, Math.round((nowMin - row[0]) * 100) / 100), ...row.slice(1)];
    const candidate = JSON.stringify({ ...baseObj, use: [...packed, wire] });
    if (count > 0 && Buffer.byteLength(candidate, 'utf8') > MAX_BODY_BYTES) break;
    packed.push(wire);
    count++;
  }
  return { count, body: JSON.stringify({ ...baseObj, use: packed }) };
}

const send = (rows, info = about()) => ask(CONFIG.url, { method: 'POST', body: packBatch(rows, info).body }, 30000);

// The messages that wait on the relay, oldest first.
const receive = async (url, ms, since = '12h') => (await ask(url + '/json?poll=1&since=' + since, {}, ms)).split('\n').map(parse)
  .filter((line) => line && line.event === 'message').map((line) => line.message);

async function getPause(ms) {
  const last = (await receive(CONFIG.url + '-pause', ms, 'latest')).pop();
  if (last) {
    if (parse(last)) writeAtomic(file('pause.json'), last);
    return;
  }
  // If the relay returned nothing (e.g. 12h retention expired while the Mac mini slept), keep unexpired local pauses
  // until an explicit '{}' unpause message arrives or their 'until' timestamp expires.
  const cur = load('pause.json'), nowSec = Date.now() / 1000;
  const kept = Object.fromEntries(Object.entries(cur).filter(([, v]) => v && Number(v.until) > nowSec));
  writeAtomic(file('pause.json'), JSON.stringify(kept));
}

// ------------------------------------------------------------ Background scan (every 5 minutes)

const SYNC_MS = Number(process.env.FAMILY_COUNTER_SYNC_MS ?? (process.env.FAMILY_COUNTER_BATCH_MS ? 0 : 3600000));

function conversationRoots() {
  const dirs = [];
  const seen = new Set();
  const add = (root, dir) => {
    const real = realPath(dir);
    if (!real || !changed(real)) return;
    const key = pathKey(real);
    if (seen.has(key)) return;
    seen.add(key);
    dirs.push({ root, dir: real });
  };
  list(GEMINI)
    .filter((d) => /^antigravity[\w-]*$/.test(d.name) && !/backup/i.test(d.name))
    .forEach(({ name }) => add(name, path.join(GEMINI, name)));
  const xdg = process.env.XDG_CONFIG_HOME || path.join(os.homedir(), '.config');
  add('antigravity-config', path.join(xdg, 'antigravity'));
  if (xdg !== path.join(os.homedir(), '.config')) {
    add('antigravity-config', path.join(os.homedir(), '.config', 'antigravity'));
  }
  return dirs;
}

function changedPath(p) {
  if (!p) return 0;
  try {
    const st = fs.statSync(p);
    if (!st.isDirectory()) return st.mtimeMs;
    return jsonls(p).reduce((max, f) => Math.max(max, changed(path.join(p, f.name))), st.mtimeMs);
  } catch {
    return 0;
  }
}

// Every chat on this computer, with its database and with the file that has the tokens.
function chats(seen = {}, limit = 0) {
  const seenChats = new Set();
  const found = [];
  for (const { root, dir } of conversationRoots()) {
    for (const f of list(path.join(dir, 'conversations')).filter((e) => e.name.endsWith('.db'))) {
      const id = f.name.slice(0, -3);
      if (seenChats.has(id)) continue;
      seenChats.add(id);
      const db = path.join(dir, 'conversations', f.name);
      const folder = path.join(dir, 'brain', id);
      const cachedTr = seen[id] && typeof seen[id].tr === 'string' ? fullTranscript(seen[id].tr) : '';
      const tr = (cachedTr && changedPath(cachedTr)) ? cachedTr : transcript(folder);
      found.push({ root, id, db, tr, at: Math.max(changed(db), changed(db + '-wal'), changedPath(tr)), folder });
      if (limit && found.length >= limit) return found;
    }
  }
  return found;
}

function transcript(folder, depth = 0) {
  for (const name of ['transcript_full.jsonl', 'transcript.jsonl']) {
    const here = path.join(folder, name);
    if (changed(here)) return here;
  }
  for (const sub of [path.join('chunks', 'transcript_full'), path.join('chunks', 'transcript')]) {
    const dir = path.join(folder, sub);
    if (jsonls(dir).length) return dir;
  }
  if (depth < 4) {
    for (const dir of list(folder).filter((f) => f.isDirectory() && f.name !== 'chunks')) {
      const found = transcript(path.join(folder, dir.name), depth + 1);
      if (found) return found;
    }
  }
  return '';
}

// How many requests Antigravity itself has written down for a chat. Reads only their number.
const requests = (db) => withDb(db, (base) => base.prepare('SELECT count(*) AS n FROM gen_metadata').get().n, null);

// What can be wrong, the worst first: work was not counted at all, it was counted without tokens, or
// Antigravity did not run the counter, so that only the check counted it.
const PROBLEMS = ['broken', 'tokens', 'missed'];

// The app and the "agy" command have their own folders, and one can work while the other doesn't.
const state = () => {
  const states = Object.values(load('states.json'));
  return PROBLEMS.find((problem) => states.includes(problem)) || 'ok';
};

// Compares what Antigravity did in each chat since the last check with what was counted, and counts what was missed.
// Active chats are scanned incrementally for completed steps older than ACTIVE_GRACE_MS so hook-less IDE sessions report promptly.
function compare() {
  const seen = load('chats.json'), states = load('states.json');
  const since = Number(read(file('since'))) || 0;
  const now = Date.now();
  let late = 0;
  const allChats = chats(seen);
  const liveIds = new Set(allChats.map((c) => c.id));
  const liveKeys = new Set(allChats.map((c) => chatKey(c.id)));
  for (const chat of allChats) {
    if (chat.tr && seen[chat.id] && seen[chat.id].tr !== chat.tr) seen[chat.id].tr = chat.tr;
  }
  allChats.filter((chat) => chat.at > since && chat.at !== (seen[chat.id] || {}).at)
    .sort((a, b) => a.at - b.at)
    .forEach(({ root, id, db, tr, at }) => {
      const idle = now - at > IDLE_MS;
      const before = { made: 0, counted: 0, blank: 0, late: 0, ...seen[id], ...(tr ? { tr } : {}) };
      const { counted, blank } = counts(id);
      const missed = count(
        { conversationId: id, transcriptPath: tr },
        'gemini',
        { db, maxTime: idle ? 0 : now - ACTIVE_GRACE_MS },
      );
      if (missed < 0) return;
      late += missed;
      if (!idle) {
        if (missed > 0) {
          seen[id] = { ...before, counted: before.counted + missed, late: before.late + missed };
        }
        return;
      }
      const work = {
        counted: counted - before.counted, blank: blank - before.blank, late: before.late + missed,
        made: (requests(db) ?? before.made) - before.made,
      };
      const result = work.counted > 0 ? 'ok' : work.late >= ENOUGH ? 'missed' : work.blank >= ENOUGH ? 'tokens'
        : work.made - work.late - work.blank >= ENOUGH ? 'broken' : null;
      // Without enough work to judge, the next check looks at all of it again.
      seen[id] = result ? { ...before, at, made: before.made + work.made, counted: counted + missed, blank, late: 0 }
        : { ...before, at, counted: before.counted + missed, late: work.late };
      if (result) states[root] = result; // The newest chat decides.
    });
  // Prune stale cursor files / chats.json entries for deleted chats older than 7 days to avoid unbounded disk growth.
  const staleCutoff = now - MAX_QUEUE_AGE_MS;
  for (const id of Object.keys(seen)) {
    if (!liveIds.has(id) && (seen[id]?.at || 0) < staleCutoff) delete seen[id];
  }
  for (const entry of list(DIR)) {
    if (!entry.isFile() || !entry.name.startsWith('chat-')) continue;
    const key = entry.name.slice(5);
    if (!liveKeys.has(key) && changed(file(entry.name)) < staleCutoff) rmSafe(file(entry.name));
  }
  writeAtomic(file('chats.json'), JSON.stringify(seen));
  writeAtomic(file('states.json'), JSON.stringify(states));
  return late;
}

// Use or news that the relay has not got yet.
const pending = () => read(file('waiting.txt')) || read(file('sending.txt')) || fs.existsSync(file('moving.txt'))
  || read(file('reported')) !== about();

async function check() {
  const lock = file('check.lock');
  const token = tryLock(lock, 180000);
  if (!token) return;
  let needSend = false, fast = false, handoff = false;
  try {
    fs.writeFileSync(file('checked'), '');
    const dueSync = !SYNC_MS || (Date.now() - changed(file('synced')) >= SYNC_MS);
    if (dueSync) {
      if (await update().catch(() => {})) {
        unlock(lock, token);
        handoff = true;
        background('updated');
        return; // First, because an update can repair whatever is wrong below.
      }
      await getPause(30000).catch(() => {});
      fs.writeFileSync(file('synced'), '');
    }
    const late = compare();
    fast = late > 0;
    needSend = Boolean(late || pending());
  } finally {
    if (!handoff) unlock(lock, token);
  }
  if (needSend) await sendWaiting(fast);
}

let computer = '';
function computerId() {
  if (computer) return computer;
  const saved = read(file('computer')).trim();
  if (/^[0-9a-f]{8}$/i.test(saved)) return (computer = saved);
  computer = crypto.randomBytes(4).toString('hex');
  try {
    writeAtomic(file('computer'), computer);
  } catch {}
  return computer;
}

// What the owner of the plan should know about this counter.
const about = () => JSON.stringify({ computer: computerId(), system: SYSTEM, version: CONFIG.version, state: state() });

// ------------------------------------------------------------ Updates

// Takes the newest version that the family's computer has signed, if it is newer than this one and works.
async function update() {
  const found = {};
  (await receive(CONFIG.updates, 30000)).map(parse)
    .filter((piece) => piece && piece.version > CONFIG.version && Number.isInteger(piece.of) && piece.of > 0 && piece.of <= 20
      && Number.isInteger(piece.part) && piece.part >= 0 && piece.part < piece.of && typeof piece.data === 'string')
    .forEach((piece) => { (found[piece.version] = found[piece.version] || Array(piece.of).fill(''))[piece.part] = piece.data; });
  const next = file('next.js');
  for (const version of Object.keys(found).map(Number).sort((a, b) => b - a)) {
    if (found[version].includes('')) continue;
    if (read(file('failed')) === String(version) && Date.now() - changed(file('failed')) < RETRY_MS) return;
    let release = null;
    try {
      release = parse(zlib.gunzipSync(Buffer.from(found[version].join(''), 'base64'), { maxOutputLength: 1e6 }).toString());
    } catch {}
    if (!release || typeof release.program !== 'string' || typeof release.signature !== 'string' || !signed(version, release)) continue;
    const config = 'const CONFIG = ' + JSON.stringify({ ...CONFIG, version }) + ';';
    fs.writeFileSync(next, release.program.replace('const CONFIG = {};', () => config));
    if (works(next)) {
      retryFs(() => fs.copyFileSync(__filename, file('previous.js')));
      retryFs(() => fs.renameSync(next, __filename));
      return true;
    }
    writeAtomic(file('failed'), String(version));
    rmSafe(next);
    return;
  }
}

// The new version starts its work here. It can change how it runs, which may stop the check that installed it.
async function updated() {
  rmSafe(file('states.json')); // It may have repaired the problem.
  rmSafe(file('synced'));
  const reload = register({ deferReload: true });
  await check();
  if (reload) {
    const child = spawn('sh', ['-c', DARWIN_RELOAD, '_', TASK, PLIST, file('plist-loaded')], { detached: true, stdio: 'ignore' });
    child.on('error', () => {});
    child.unref();
  }
}

const signed = (version, { program, signature }) => {
  try {
    return crypto.verify('sha256', Buffer.from(version + '\n' + program), CONFIG.key, Buffer.from(signature, 'base64'));
  } catch {
    return false;
  }
};

// Tries a new version before it replaces this one: a made-up request in an empty home folder, and the connection.
function works(program) {
  const home = fs.mkdtempSync(path.join(os.tmpdir(), 'family-counter-'));
  const cleanEnv = Object.fromEntries(Object.entries(process.env).filter(([k]) => k.toLowerCase() !== 'userprofile'));
  const run = (task, env, text) => spawnSync(process.execPath, [program, task],
    { env: { ...cleanEnv, ...env }, input: text, timeout: 60000, encoding: 'utf8', windowsHide: true }).stdout;
  try {
    fs.mkdirSync(path.join(home, '.family-counter'));
    fs.writeFileSync(path.join(home, '.family-counter', 'checked'), '');
    fs.writeFileSync(path.join(home, '.family-counter', 'pause.json'), '{}');
    const event = JSON.stringify({ hookEventName: 'PreInvocation', modelName: 'gemini', invocationNum: 0 });
    return run('hook', { HOME: home, USERPROFILE: home }, event) === '{}' && /^works/.test(run('test', {}, ''));
  } finally {
    rmSafe(home, { recursive: true });
  }
}

// The old version runs this in a new one. It must be able to look for the next update, and to check itself.
async function test() {
  if (!hasSqlite()) {
    console.error('Warning: node:sqlite is unavailable on ' + process.version + ' (requires Node 22.13+ or Antigravity built-in runtime).');
  }
  await receive(CONFIG.updates, 30000);
  chats({}, 1).forEach(({ db, tr }) => [requests(db), tr]);
  console.log('works');
}

// ------------------------------------------------------------ Sending

// Adds up the waiting requests of each minute and model as [minute, model, requests, input, cached, output, id].
// Deterministic per-bucket IDs ensure a crash or Windows EBUSY before deleting moving.txt never double-counts rows.
function addUp() {
  const drain = () => {
    const sums = {}, rawBuckets = {};
    for (const line of read(file('moving.txt')).split('\n')) {
      const r = parse(line);
      if (!Array.isArray(r) || !Number.isFinite(r[0]) || typeof r[1] !== 'string') continue;
      const [time, model, ...tokens] = r;
      const bucket = Math.floor(time / 60000), exact = Math.round(time / 600) / 100, name = model.slice(0, 40);
      const key = bucket + '\n' + name;
      const sum = (sums[key] = sums[key] || [exact, name, 0, 0, 0, 0, '']);
      (rawBuckets[key] = rawBuckets[key] || []).push(line);
      sum[0] = Math.min(sum[0], exact);
      sum[2]++;
      tokens.slice(0, 3).forEach((number, i) => { sum[i + 3] += Number(number) || 0; });
    }
    const existingIds = new Set(read(file('sending.txt')).split('\n').map(parse)
      .filter((r) => Array.isArray(r) && typeof r[6] === 'string').map((r) => r[6]));
    const out = [];
    for (const [key, sum] of Object.entries(sums)) {
      sum[6] = crypto.createHash('sha256').update(rawBuckets[key].join('\n')).digest('hex').slice(0, 8);
      if (!existingIds.has(sum[6])) out.push(sum);
    }
    if (out.length) fs.appendFileSync(file('sending.txt'), out.map((sum) => JSON.stringify(sum) + '\n').join(''));
    rmSafe(file('moving.txt'));
    return out.length;
  };
  if (fs.existsSync(file('moving.txt'))) {
    drain();
    if (fs.existsSync(file('moving.txt'))) return;
  }
  const moved = withLock('queue.lock', 2000, () => {
    if (!read(file('waiting.txt'))) return false;
    try { retryFs(() => fs.renameSync(file('waiting.txt'), file('moving.txt'))); return true; } catch { return false; }
  }, false);
  if (moved) drain();
}

async function waitDelay(targetMs, flushMs) {
  const start = Date.now();
  while (true) {
    const fast = fs.existsSync(file('flush'));
    const limit = fast ? Math.min(targetMs, flushMs) : targetMs;
    const left = start + limit - Date.now();
    if (left <= 0) return;
    await wait(Math.min(left, 1000));
  }
}

// Waits briefly to coalesce rapid bursts, then sends all waiting use in one go (fast ~15s debounce on Stop/check).
async function sendWaiting(fast = false) {
  const lock = file('send.lock');
  if (fast) try { fs.mkdirSync(DIR, { recursive: true }); fs.writeFileSync(file('flush'), ''); } catch {}
  const token = tryLock(lock, SLOW_MS + 90000);
  if (!token) return; // Another one is already waiting (and will observe flush).
  const ownRelay = Boolean(relayBase && relayToken);
  const dailyCap = ownRelay ? 2000 : 180, fastCap = ownRelay ? 2000 : 220;
  try {
    do {
      const today = new Date().toISOString().slice(0, 10);
      const [day, sent] = read(file('sent')).split(' ');
      const already = day === today ? Number(sent) || 0 : 0;
      await getPause(30000).catch(() => {});
      const delay = already < dailyCap ? BATCH_MS : SLOW_MS;
      const fastDelay = already < fastCap ? FLUSH_MS : SLOW_MS;
      await waitDelay(delay, fastDelay);
      if (read(lock) !== token) return; // Another sender took over while the laptop was asleep.
      rmSafe(file('flush'));
      try { fs.utimesSync(lock, new Date(), new Date()); } catch { return; }
      addUp();
      const minMinute = (Date.now() - MAX_QUEUE_AGE_MS) / 60000;
      const rawNonEmpty = read(file('sending.txt')).split('\n').filter(Boolean);
      const rows = rawNonEmpty.filter((line) => {
        const r = parse(line);
        return Array.isArray(r) && Number.isFinite(r[0]) && r[0] >= minMinute;
      }).slice(-MAX_QUEUE_LINES);
      if (rows.length !== rawNonEmpty.length) {
        try { writeAtomic(file('sending.txt'), rows.map((row) => row + '\n').join('')); } catch {}
      }
      const now = about();
      if (!rows.length && read(file('reported')) === now) return;
      const batch = packBatch(rows, now);
      await ask(CONFIG.url, { method: 'POST', body: batch.body }, 30000);
      writeAtomic(file('reported'), now);
      writeAtomic(file('sending.txt'), rows.slice(batch.count).map((row) => row + '\n').join(''));
      writeAtomic(file('sent'), today + ' ' + (already + 1));
    } while (pending());
  } catch {
    // Not sent. The numbers stay in sending.txt and go with the next request.
  } finally {
    unlock(lock, token);
  }
}

// ------------------------------------------------------------ Setup

function readHooks() {
  const text = read(HOOKS).trim();
  const hooks = text ? parse(text) : {};
  if (hooks) return hooks;
  console.error('Nothing was changed. Fix the JSON in ' + HOOKS + ' and try again.');
  process.exit(1);
}

// Files that Antigravity or the computer may be using are written atomically and only when they change.
function write(f, text) {
  if (read(f) === text) return false;
  writeAtomic(f, text);
  return true;
}

const DARWIN_RELOAD = 'trap "" TERM; launchctl bootout "gui/$(id -u)/$1"; '
  + 'for i in 1 2 3 4 5 6 7 8 9 10; do if launchctl bootstrap "gui/$(id -u)" "$2"; then : > "$3"; exit 0; fi; sleep 1; done; rm -f "$3"; exit 1';

// Makes Antigravity run the counter, and the computer the 5-minute background check.
function register({ deferReload = false } = {}) {
  const hooks = readHooks();
  const run = [{ type: 'command', command: command(), timeout: 15 }];
  hooks['family-counter'] = Object.fromEntries(EVENTS.map((event) => [event, run]));
  write(HOOKS, JSON.stringify(hooks, null, 2) + '\n');
  const escape = (text) => text.replace(/&/g, '&amp;').replace(/</g, '&lt;');
  if (process.platform === 'darwin') {
    const xml = (text) => '<string>' + escape(text) + '</string>';
    const plistText = '<?xml version="1.0" encoding="UTF-8"?>\n<plist version="1.0"><dict>\n<key>Label</key>' + xml(TASK)
      + '\n<key>ProgramArguments</key><array>' + [node(), COUNTER, 'check'].map(xml).join('') + '</array>\n'
      + '<key>EnvironmentVariables</key><dict><key>ELECTRON_RUN_AS_NODE</key>' + xml('1') + '</dict>\n'
      + '<key>StartInterval</key><integer>300</integer>\n<key>AbandonProcessGroup</key><true/>\n</dict></plist>\n';
    const plistChanged = write(PLIST, plistText);
    const loadedMarker = file('plist-loaded');
    if (plistChanged || !fs.existsSync(loadedMarker)) {
      if (deferReload) return true;
      const res = spawnSync('sh', ['-c', DARWIN_RELOAD, '_', TASK, PLIST, loadedMarker]);
      if (res.status !== 0) {
        console.error('Warning: macOS launchctl could not load the 5-minute background check (status '
          + res.status + '). Re-run setup from a logged-in Mac Terminal session.');
      }
    }
  } else if (process.platform === 'win32') {
    // Windows would not run the task on battery without these settings, and without conhost, a black window would open.
    const minute = String((parseInt(computerId(), 16) || 0) % 5).padStart(2, '0');
    const task = '<?xml version="1.0" encoding="UTF-16"?>\r\n<Task version="1.2" xmlns="http://schemas.microsoft.com/windows/2004/02/mit/task">'
      + '<Triggers><TimeTrigger><Repetition><Interval>PT5M</Interval></Repetition><StartBoundary>2026-01-01T00:' + minute
      + ':00</StartBoundary></TimeTrigger></Triggers><Settings><DisallowStartIfOnBatteries>false</DisallowStartIfOnBatteries>'
      + '<StopIfGoingOnBatteries>false</StopIfGoingOnBatteries><StartWhenAvailable>true</StartWhenAvailable></Settings>'
      + '<Actions><Exec><Command>conhost.exe</Command><Arguments>'
      + escape('--headless cmd /c ""' + file('run.cmd') + '" check"') + '</Arguments></Exec></Actions></Task>';
    if (read(file('task')) !== task) {
      fs.writeFileSync(file('task.xml'), '\ufeff' + task, 'utf16le');
      const made = spawnSync('schtasks', ['/Create', '/F', '/TN', TASK, '/XML', file('task.xml')], { windowsHide: true });
      if (made.status === 0) writeAtomic(file('task'), task);
      else console.error('Warning: Windows Task Scheduler could not register the 5-minute background check (status ' + made.status + ').');
    }
  }
  return false;
}

function stopTask() {
  if (process.platform === 'darwin') spawnSync('launchctl', ['bootout', 'gui/' + process.getuid() + '/' + TASK]);
  if (process.platform === 'win32') spawnSync('schtasks', ['/Delete', '/F', '/TN', TASK], { windowsHide: true });
}

function cmdPath(target) {
  const norm = String(target).replace(/\//g, '\\'), lower = norm.toLowerCase();
  for (const name of ['LOCALAPPDATA', 'APPDATA', 'USERPROFILE']) {
    const val = process.env[name];
    if (!val) continue;
    const base = val.replace(/\//g, '\\').replace(/\\+$/, '');
    if (lower.startsWith(base.toLowerCase() + '\\')) return '%' + name + '%' + norm.slice(base.length).replace(/%/g, '%%');
  }
  return norm.replace(/%/g, '%%');
}

// Antigravity runs this. It has its own Node.js inside, so nobody has to install that.
function command() {
  const inside = process.versions.electron || process.env.ELECTRON_RUN_AS_NODE;
  if (process.platform === 'win32') {
    const run = file('run.cmd');
    // cmd.exe reads batch files in OEM codepage, so substitute env vars for user profile paths and escape '%'.
    const program = cmdPath(process.execPath);
    write(run, '@echo off\r\nsetlocal\r\n' + (inside ? 'set ELECTRON_RUN_AS_NODE=1\r\n' : '')
      + '"' + program + '" "%~dp0family-counter.js" %*\r\n');
    return '"' + run + '" hook';
  }
  return (inside ? 'ELECTRON_RUN_AS_NODE=1 ' : '') + '"' + node() + '" "' + COUNTER + '" hook';
}

// The program that runs this. A link like /opt/homebrew/bin/node stays the same when Node.js is updated, and the real place may not.
function node() {
  const real = (f) => { try { return fs.realpathSync(f); } catch { return ''; } };
  const target = real(process.execPath);
  return (target && [...(process.env.PATH || '').split(path.delimiter), '/opt/homebrew/bin', '/usr/local/bin']
    .map((dir) => path.join(dir, 'node')).find((link) => real(link) === target)) || process.execPath;
}

async function setUp() {
  if (!CONFIG.url) return console.error('Use the file that the family bot sent you.');
  if (!hasSqlite()) {
    console.error('Warning: Node.js ' + process.version + ' does not include node:sqlite (needs 22.13+ or Antigravity built-in runtime). '
      + 'Transcript counting still works, but Desktop IDE SQLite gen_metadata counting and health checks will be disabled.');
  }
  const hooks = readHooks();
  fs.mkdirSync(DIR, { recursive: true });
  try { fs.chmodSync(DIR, 0o700); } catch {} // The counter holds this person's code.
  computerId();
  try {
    await send([]);
  } catch (err) {
    console.error('The counter is not set up, because it could not connect: ' + err.message);
    process.exitCode = 1;
    return;
  }
  if (fs.existsSync(HOOKS) && !hooks['family-counter']) fs.copyFileSync(HOOKS, HOOKS + '.backup');
  const fromCopy = !samePath(path.resolve(__filename), path.resolve(COUNTER));
  if (fromCopy) retryFs(() => fs.copyFileSync(__filename, COUNTER));
  // Only work from now on counts.
  writeAtomic(file('since'), String(Date.now()));
  writeAtomic(file('chats.json'), JSON.stringify(Object.fromEntries(chats().map(({ id, db, tr, at }) =>
    [id, { at, made: requests(db) || 0, genIdx: maxGenIdx(db), counted: counts(id).counted, blank: counts(id).blank, ...(tr ? { tr } : {}) }]))));
  fs.writeFileSync(file('checked'), '');
  [file('states.json'), file('task'), file('synced'), file('plist-loaded'), PLIST].forEach((f) => rmSafe(f)); // Makes the check again.
  register();
  console.log('Done. Restart Antigravity, and the family bot shows your share from now on.');
  if (fromCopy) {
    console.log('You can now delete the downloaded copy at ' + __filename + ' (it contains your private counter token).');
  }
}

function remove() {
  const hooks = readHooks();
  delete hooks['family-counter'];
  if (Object.keys(hooks).length) write(HOOKS, JSON.stringify(hooks, null, 2) + '\n');
  stopTask();
  [Object.keys(hooks).length ? '' : HOOKS, HOOKS + '.backup', PLIST].filter(Boolean).forEach((f) => rmSafe(f));
  try {
    fs.rmSync(DIR, { recursive: true, force: true, maxRetries: 5, retryDelay: 100 });
  } catch {
    if (process.platform === 'win32') {
      // When invoked via %USERPROFILE%\.family-counter\run.cmd remove, cmd.exe holds run.cmd open until exit.
      const child = spawn('cmd.exe', ['/d', '/s', '/c', '"ping -n 3 127.0.0.1 >nul & rd /s /q "%FC_DIR%""'],
        { detached: true, stdio: 'ignore', windowsHide: true, windowsVerbatimArguments: true, env: { ...process.env, FC_DIR: DIR } });
      child.on('error', () => {});
      child.unref();
    }
  }
  console.log('Removed. Restart Antigravity.');
}

({ hook, send: () => sendWaiting(false), flush: () => sendWaiting(true), check, test, updated, remove }[process.argv[2]] || setUp)();
