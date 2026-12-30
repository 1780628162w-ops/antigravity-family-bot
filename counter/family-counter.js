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
const zlib = require('zlib'), { pathToFileURL } = require('url');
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
const RETRY_MS = 86400000; // A new version that didn't work is tried again the next day, because the connection can be the reason.
const IDLE_MS = Number(process.env.FAMILY_COUNTER_IDLE_MS || 120000); // A chat that is at work may still be counted by hooks.
const ACTIVE_GRACE_MS = Number(process.env.FAMILY_COUNTER_ACTIVE_GRACE_MS ?? (process.env.FAMILY_COUNTER_IDLE_MS === '0' ? 0 : 60000));
const ENOUGH = 3; // Requests of a chat without a count before that is called a problem. One can be a canceled request.
const ROWS = 40; // The relay takes up to 4096 letters in a message.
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
        await getPause(3000).catch(() => {});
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

const background = (task) => spawn(process.execPath, [__filename, task], { detached: true, stdio: 'ignore', windowsHide: true }).unref();

const SLEEP = new Int32Array(new SharedArrayBuffer(4));

// Short file lock so concurrent hooks (e.g. PostInvocation + Stop + background check) never double-count the same chat.
function withLock(name, ms, fn, fallback) {
  const lock = file(name), end = Date.now() + ms;
  try { fs.mkdirSync(DIR, { recursive: true }); } catch {}
  while (true) {
    try { if (Date.now() - fs.statSync(lock).mtimeMs > 10000) fs.unlinkSync(lock); } catch {}
    try { fs.closeSync(fs.openSync(lock, 'wx')); break; } catch {}
    if (Date.now() >= end) return fallback;
    Atomics.wait(SLEEP, 0, 0, 10);
  }
  try {
    return fn();
  } finally {
    try { fs.rmSync(lock, { force: true }); } catch {}
  }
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
  let pos = 0;
  while (pos < buf.length) {
    const tagRes = pbVarint(buf, pos);
    if (!tagRes) return null;
    const tag = tagRes[0];
    pos = tagRes[1];
    const field = Number(tag >> 3n), wire = Number(tag & 7n);
    if (field <= 0 || field > 536870911) return null;
    if (wire === 0) {
      const valRes = pbVarint(buf, pos);
      if (!valRes) return null;
      out.push([field, wire, valRes[0]]);
      pos = valRes[1];
    } else if (wire === 1) {
      if (pos + 8 > buf.length) return null;
      out.push([field, wire, buf.subarray(pos, pos + 8)]);
      pos += 8;
    } else if (wire === 2) {
      const lenRes = pbVarint(buf, pos);
      if (!lenRes) return null;
      const len = Number(lenRes[0]);
      pos = lenRes[1];
      if (!Number.isFinite(len) || len < 0 || pos + len > buf.length) return null;
      out.push([field, wire, buf.subarray(pos, pos + len)]);
      pos += len;
    } else if (wire === 5) {
      if (pos + 4 > buf.length) return null;
      out.push([field, wire, buf.subarray(pos, pos + 4)]);
      pos += 4;
    } else {
      return null;
    }
  }
  return out;
}

const safeToken = (big) => (typeof big === 'bigint' && big >= 0n && big <= 1000000000n ? Number(big) : 0);
const safeStr = (buf) => {
  if (!Buffer.isBuffer(buf) || !buf.length || buf.length > 80) return '';
  const s = buf.toString('utf8').trim();
  return /^[\x20-\x7e]+$/.test(s) ? s : '';
};

// Decodes token counts, served model ID, timestamp, step indices, and generation UUID from gen_metadata.data.
// Never reads prompt or message content; returns null on unknown/corrupt bytes so callers fall back safely.
function decodeGenMetadata(raw) {
  const buf = Buffer.isBuffer(raw) ? raw : raw instanceof Uint8Array ? Buffer.from(raw.buffer, raw.byteOffset, raw.byteLength) : null;
  const top = pbFields(buf);
  if (!top) return null;
  let chatBuf = null, genId = '';
  const steps = [];
  for (const [f, w, v] of top) {
    if (f === 1 && w === 2) chatBuf = v;
    else if (f === 2 && w === 0) {
      const s = safeToken(v);
      if (s >= 0) steps.push(s);
    } else if (f === 2 && w === 2) {
      let p = 0;
      while (p < v.length) {
        const r = pbVarint(v, p);
        if (!r) break;
        steps.push(Number(r[0]));
        p = r[1];
      }
    } else if (f === 4 && w === 2) {
      genId = safeStr(v);
    }
  }
  if (!chatBuf) return null;
  const chat = pbFields(chatBuf);
  if (!chat) return null;
  let usageBuf = null, m19 = '', m21 = '', m22 = '', tsMs = 0;
  for (const [f, w, v] of chat) {
    if (f === 4 && w === 2) usageBuf = v;
    else if (f === 19 && w === 2) m19 = safeStr(v) || m19;
    else if (f === 21 && w === 2) m21 = safeStr(v) || m21;
    else if (f === 22 && w === 2) m22 = safeStr(v) || m22;
    else if (f === 9 && w === 2) {
      const sub9 = pbFields(v);
      if (sub9) {
        for (const [sf, sw, sv] of sub9) {
          if (sf === 4 && sw === 2) {
            const tsFields = pbFields(sv);
            if (tsFields) {
              let sec = 0n, nanos = 0n;
              for (const [tf, tw, tv] of tsFields) {
                if (tf === 1 && tw === 0) sec = tv;
                else if (tf === 2 && tw === 0) nanos = tv;
              }
              const ms = Number(sec) * 1000 + Math.floor(Number(nanos) / 1e6);
              if (ms >= MIN_VALID_TS && ms <= Date.now() + 300000) tsMs = ms;
            }
          }
        }
      }
    }
  }
  const model = m19 || m21 || m22 || '';
  if (!usageBuf) return model ? { model, input: 0, rawInput: 0, cached: 0, output: 0, ts: tsMs, steps, genId, hasUsage: false } : null;
  const usage = pbFields(usageBuf);
  if (!usage) return null;
  let input = 0, output = 0, cacheWrite = 0, cached = 0, thinking = 0;
  for (const [f, w, v] of usage) {
    if (w !== 0) continue;
    if (f === 2) input = safeToken(v);
    else if (f === 3) output = safeToken(v);
    else if (f === 4) cacheWrite = safeToken(v);
    else if (f === 5) cached = safeToken(v);
    else if (f === 9) thinking = safeToken(v);
  }
  if (!output && thinking > 0) output = thinking;
  const rawInput = input;
  input += cacheWrite;
  const hasUsage = (input > 0 || cached > 0 || output > 0);
  return { model, input, rawInput, cached, output, ts: tsMs, steps, genId, hasUsage };
}

function withDb(db, fn, fallback = null) {
  if (!db || !changed(db)) return fallback;
  const address = changed(db + '-wal') ? db : pathToFileURL(db).href + '?immutable=1';
  let base;
  try {
    base = new (require('node:sqlite').DatabaseSync)(address, { readOnly: true });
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
const counts = (id) => ({
  end: 0, line: null, step: -1, genIdx: -1, genIds: [], steps: [], stepTs: [], genSigs: [], trSigs: [],
  sawTokens: false, file: '', since: 0, last: 0, counted: 0, blank: 0, ...parse(read(place(id))),
});
const SIG_WINDOW_MS = 600000;
const tokenSig = (inp, cached, out) => `${inp},${cached},${out}`;
function takeSig(bag, ts, a, b, matchSteps = null) {
  for (let i = 0; i < bag.length; i++) {
    const [bt, ba, bb, bSteps] = bag[i];
    if (Math.abs(ts - bt) > SIG_WINDOW_MS) continue;
    if (ba !== a && ba !== b && bb !== a && bb !== b) continue;
    if (matchSteps !== null) {
      const steps = Array.isArray(bSteps) ? bSteps : [];
      if (steps.length && !matchSteps.some((s) => steps.includes(s))) continue;
    }
    bag.splice(i, 1);
    return true;
  }
  return false;
}
const tokenNums = (row) => (row && typeof row === 'object' ? [row.input_tokens, row.cache_read_tokens, row.output_tokens] : []);
const hasTokenFields = (row) => tokenNums(row).some((n) => typeof n === 'number' && Number.isFinite(n) && n >= 0);
const hasTokens = (row) => tokenNums(row).some((n) => typeof n === 'number' && Number.isFinite(n) && n > 0);
const parseRow = (line) => (line.includes('_tokens"') ? parse(line) : null);
const hashId = (text) => crypto.createHash('sha256').update(String(text)).digest('hex').slice(0, 12);

function fullTranscript(chat) {
  if (chat) {
    const dir = path.dirname(chat);
    const full = path.join(dir, 'transcript_full.jsonl');
    if (changed(full)) return full;
    const chunks = path.join(dir, 'chunks', 'transcript_full');
    if (!changed(chat) && list(chunks).some((f) => f.isFile() && f.name.endsWith('.jsonl'))) return chunks;
  }
  return chat || '';
}

function readFileSlice(fullPath, start, len) {
  if (len <= 0) return Buffer.alloc(0);
  let fd;
  try {
    fd = fs.openSync(fullPath, 'r');
    const buf = Buffer.allocUnsafe(len);
    const got = fs.readSync(fd, buf, 0, len, start);
    return got === len ? buf : buf.subarray(0, got);
  } catch {
    return Buffer.alloc(0);
  } finally {
    if (fd !== undefined) try { fs.closeSync(fd); } catch {}
  }
}

// Reads only [fromByte, min(total, limitByte)) of a transcript file or sorted chunk folder.
function readTranscriptRange(chat, fromByte = 0, limitByte = Infinity) {
  if (!chat) return { total: 0, startByte: 0, buf: Buffer.alloc(0), shrunk: false };
  try {
    const st = fs.statSync(chat);
    if (!st.isDirectory()) {
      const total = st.size;
      const shrunk = total > 0 && fromByte > total;
      const startByte = shrunk || fromByte < 0 ? 0 : fromByte;
      const endByte = Math.min(total, limitByte);
      const buf = endByte > startByte ? readFileSlice(chat, startByte, endByte - startByte) : Buffer.alloc(0);
      return { total, startByte, buf, shrunk };
    }
    const files = list(chat).filter((f) => f.isFile() && f.name.endsWith('.jsonl')).map((f) => f.name).sort()
      .map((name) => {
        const fullPath = path.join(chat, name);
        try { return { fullPath, size: fs.statSync(fullPath).size }; } catch { return { fullPath, size: 0 }; }
      });
    const total = files.reduce((s, f) => s + f.size, 0);
    const shrunk = total > 0 && fromByte > total;
    const startByte = shrunk || fromByte < 0 ? 0 : fromByte;
    const endByte = Math.min(total, limitByte);
    if (endByte <= startByte) return { total, startByte, buf: Buffer.alloc(0), shrunk };
    const parts = [];
    let offset = 0;
    for (const f of files) {
      const next = offset + f.size;
      if (next > startByte && offset < endByte) {
        const relStart = Math.max(0, startByte - offset);
        const relEnd = Math.min(f.size, endByte - offset);
        parts.push(readFileSlice(f.fullPath, relStart, relEnd - relStart));
      }
      offset = next;
    }
    return { total, startByte, buf: parts.length === 1 ? parts[0] : Buffer.concat(parts), shrunk };
  } catch {
    return { total: 0, startByte: 0, buf: Buffer.alloc(0), shrunk: false };
  }
}

function findDbForChat(chatPath, id) {
  if (chatPath && id) {
    const norm = path.resolve(chatPath);
    const marker = path.sep + 'brain' + path.sep + id + path.sep;
    const idx = norm.lastIndexOf(marker);
    if (idx > 0) {
      const candidate = path.join(norm.slice(0, idx), 'conversations', id + '.db');
      if (changed(candidate)) return candidate;
    }
  }
  if (id) {
    for (const root of conversationRoots()) {
      const candidate = path.join(root.dir, 'conversations', id + '.db');
      if (changed(candidate)) return candidate;
    }
  }
  return '';
}

// Saves the numbers of new requests as [time, model, input, cached, output].
// Reads SQLite gen_metadata protobuf first when available (getting exact served model + billed tokens),
// and falls back to transcript_full.jsonl (including chunked logs) with strict cross-source dedup.
function count(event, model, opts = {}) {
  const key = chatKey(event.conversationId);
  return withLock('count-' + key + '.lock', 2000, () => {
    const chat = fullTranscript(event.transcriptPath);
    const db = opts.db || findDbForChat(chat, event.conversationId);
    const saved = parse(read(place(event.conversationId)));
    const known = counts(event.conversationId);
    let migrated = false;
    if (!saved || !Number.isInteger(saved.genIdx)) {
      const seen = load('chats.json');
      const entry = seen[event.conversationId] || seen[key];
      if (entry && Number.isInteger(entry.genIdx)) {
        known.genIdx = entry.genIdx;
        migrated = true;
      } else if (saved || entry) {
        known.genIdx = maxGenIdx(db);
        migrated = true;
      }
    }
    const installSince = Number(read(file('since'))) || 0;
    const maxTime = Number(opts.maxTime) || 0;
    const switched = Boolean(known.file && chat && known.file !== chat);

    let baseLine = Number.isInteger(known.line) ? known.line : 0;
    let fromByte = switched ? 0 : (Number(known.end) || 0);
    // One-time bootstrap for legacy cursors that saved byte `end` without `line`/`step`.
    if (!switched && known.line === null && fromByte > 0) {
      const probe = readTranscriptRange(chat, 0, fromByte);
      if (probe.total > 0 && fromByte <= probe.total) {
        const prefixText = probe.buf.toString('utf8');
        const prefixLines = prefixText.split('\n');
        baseLine = prefixLines.length - 1;
        if (known.step < 0) {
          for (let i = 0; i < baseLine; i++) {
            const row = parseRow(prefixLines[i]);
            if (!row) continue;
            if (hasTokenFields(row) && (Date.parse(row.created_at) || Date.now()) >= installSince) known.sawTokens = true;
            if (!hasTokens(row)) continue;
            if (Number.isFinite(row.step_index)) known.step = Math.max(known.step, row.step_index);
            const ts = Date.parse(row.created_at);
            if (ts) known.last = Math.max(known.last, ts);
          }
        }
      }
    }

    const tail = readTranscriptRange(chat, fromByte);
    const shrunk = tail.shrunk;
    if (switched || shrunk) {
      baseLine = 0;
      known.sawTokens = false;
      if (known.last) known.since = Math.max(known.since, known.last + 1);
    }
    const lastNl = tail.buf.lastIndexOf(0x0a);
    const complete = lastNl >= 0 ? tail.buf.subarray(0, lastNl).toString('utf8') : '';
    const newLines = lastNl >= 0 ? complete.split('\n') : [];

    // Seed step -> created_at map from persisted recent steps + new transcript lines; only read full file on a cache miss.
    const stepTimeMap = new Map(Array.isArray(known.stepTs) ? known.stepTs : []);
    for (const line of newLines) {
      const row = parseRow(line);
      if (!row) continue;
      const ts = Date.parse(row.created_at);
      if (Number.isFinite(row.step_index) && ts) stepTimeMap.set(row.step_index, ts);
      if (hasTokenFields(row) && (ts || Date.now()) >= installSince) known.sawTokens = true;
    }

    const gen = db ? readGenRows(db, known.genIdx) : null;
    if (gen && gen.rows.some((g) => !g.ts && g.steps.some((s) => !stepTimeMap.has(s))) && tail.startByte > 0) {
      const full = readTranscriptRange(chat, 0, tail.startByte);
      const nl = full.buf.lastIndexOf(0x0a);
      if (nl >= 0) {
        for (const line of full.buf.subarray(0, nl).toString('utf8').split('\n')) {
          const row = parseRow(line);
          const ts = row && Date.parse(row.created_at);
          if (row && Number.isFinite(row.step_index) && ts) stepTimeMap.set(row.step_index, ts);
        }
      }
    }
    const stepModelMap = new Map();
    if (gen && gen.rows.length) {
      for (const g of gen.rows) {
        if (g.model) for (const s of g.steps) stepModelMap.set(s, g.model);
      }
    }

    const seenGenIds = new Set(Array.isArray(known.genIds) ? known.genIds : []);
    const seenSteps = new Set(Array.isArray(known.steps) ? known.steps : []);
    const genSigs = Array.isArray(known.genSigs) ? known.genSigs.slice() : [];
    const trSigs = Array.isArray(known.trSigs) ? known.trSigs.slice() : [];
    const rows = [];
    let genChanged = false;

    // 1. Primary source: SQLite gen_metadata protobuf rows (exact served model, retries, subagents, IDE).
    if (gen && gen.rows.length) {
      const dbAt = Math.max(changed(db + '-wal'), changed(db)) || Date.now();
      let newGenIdx = known.genIdx;
      for (const g of gen.rows) {
        const stepTs = g.steps.map((s) => stepTimeMap.get(s)).find(Boolean);
        const ts = g.ts || stepTs || dbAt;
        if (maxTime && ts > maxTime) break; // Leave fresh active-chat rows for hooks first.
        newGenIdx = Math.max(newGenIdx, g.idx);
        genChanged = true;
        if (!g.hasUsage) continue;
        if (ts < installSince) {
          for (const s of g.steps) {
            seenSteps.add(s);
            if (s > known.step) known.step = s;
          }
          continue;
        }
        const gid = g.genId ? hashId(g.genId) : '';
        if (gid && seenGenIds.has(gid)) continue;
        const rawSig = tokenSig(g.rawInput, g.cached, g.output);
        const fullSig = tokenSig(g.input, g.cached, g.output);
        if (g.steps.length && g.steps.every((s) => seenSteps.has(s) || (known.step >= 0 && s <= known.step))) {
          takeSig(trSigs, ts, rawSig, fullSig, g.steps);
          if (gid) seenGenIds.add(gid);
          continue; // Already counted via transcript before SQLite flushed.
        }
        if (takeSig(trSigs, ts, rawSig, fullSig)) {
          if (gid) seenGenIds.add(gid);
          for (const s of g.steps) {
            seenSteps.add(s);
            if (s > known.step) known.step = s;
          }
          continue; // Already counted via transcript (missing or +1 shifted step_index).
        }
        const resolved = g.model || (!GENERIC_MODEL.test(model) ? model : '') || gen.lastModel || model;
        rows.push([ts, resolved, g.input, g.cached, g.output]);
        genSigs.push([ts, rawSig, fullSig, g.steps]);
        if (gid) seenGenIds.add(gid);
        for (const s of g.steps) {
          seenSteps.add(s);
          if (s > known.step) known.step = s;
        }
      }
      known.genIdx = newGenIdx;
    }

    // 2. Fallback / secondary source: newly appended transcript lines, skipping steps covered by gen_metadata.
    const minTime = Math.max(known.since, installSince);
    let processedNew = 0;
    let processedBytes = 0;
    let deferredFresh = false;
    for (let i = 0; i < newLines.length; i++) {
      const lineBytes = Buffer.byteLength(newLines[i], 'utf8') + 1;
      const row = parseRow(newLines[i]);
      if (!row || !hasTokens(row)) {
        processedNew = i + 1;
        processedBytes += lineBytes;
        continue;
      }
      const ts = Date.parse(row.created_at);
      const effTs = ts || Date.now();
      if (maxTime && effTs > maxTime) {
        deferredFresh = true;
        break; // Stop advancing cursor so hooks or the next scan can process fresh lines.
      }
      processedNew = i + 1;
      processedBytes += lineBytes;
      const rawIn = Math.max(0, Number(row.input_tokens) || 0);
      const cacheWrite = Math.max(0, Number(row.cache_creation_input_tokens || row.cache_write_tokens) || 0);
      const fullIn = rawIn + cacheWrite;
      const cached = Math.max(0, Number(row.cache_read_tokens) || 0);
      const out = Math.max(0, Number(row.output_tokens) || 0);
      const trRawSig = tokenSig(rawIn, cached, out);
      const trFullSig = tokenSig(fullIn, cached, out);
      if (Number.isFinite(row.step_index)) {
        if (effTs < installSince) continue;
        if (row.step_index <= known.step || seenSteps.has(row.step_index)) {
          takeSig(genSigs, effTs, trRawSig, trFullSig, [row.step_index]);
          continue;
        }
        known.step = row.step_index;
        seenSteps.add(row.step_index);
      } else {
        if (ts ? ts < minTime : (switched || shrunk) || Date.now() < minTime) continue;
      }
      if (takeSig(genSigs, effTs, trRawSig, trFullSig)) continue;
      const rawModel = String(row.model || '');
      const enriched = (!rawModel || GENERIC_MODEL.test(rawModel))
        ? ((Number.isFinite(row.step_index) && stepModelMap.get(row.step_index))
          || (gen && gen.lastModel) || (!GENERIC_MODEL.test(model) ? model : '') || rawModel || model)
        : rawModel;
      rows.push([effTs, enriched, fullIn, cached, out]);
      trSigs.push([effTs, trRawSig, trFullSig, Number.isFinite(row.step_index) ? [row.step_index] : []]);
    }
    if (tail.total > 0) {
      known.end = deferredFresh ? (tail.startByte + processedBytes) : (lastNl >= 0 ? tail.startByte + lastNl + 1 : tail.startByte);
      known.line = baseLine + processedNew;
      known.file = chat;
    }

    known.counted += rows.length;
    if (tail.total > 0 && (rows.length || (!switched && !shrunk && saved && saved.sawTokens === undefined && known.counted > 0))) {
      known.sawTokens = true;
    }
    for (const row of rows) if (row[0] > known.last) known.last = row[0];
    known.genIds = [...seenGenIds].slice(-200);
    known.steps = [...seenSteps].slice(-200);
    known.stepTs = [...stepTimeMap].slice(-60);
    const sigCutoff = Math.max(Date.now(), known.last) - SIG_WINDOW_MS;
    known.genSigs = genSigs.filter((e) => e[0] >= sigCutoff).slice(-40);
    known.trSigs = trSigs.filter((e) => e[0] >= sigCutoff).slice(-40);

    // Without numbers in either source, count the request itself so the bot detects schema changes.
    if (event.hookEventName === 'PostInvocation' && !rows.length && !(gen && gen.rows.some((r) => r.hasUsage))
        && !(tail.total > 0 && known.sawTokens)) {
      rows.push([Date.now(), model, 0, 0, 0]);
      known.blank++;
    }
    if (rows.length) {
      const queued = withLock('queue.lock', 2000, () => {
        fs.appendFileSync(file('waiting.txt'), rows.map((row) => JSON.stringify(row) + '\n').join(''));
        return true;
      }, false);
      if (!queued) return -1;
    }
    if (tail.total > 0 || rows.length || genChanged || migrated) fs.writeFileSync(place(event.conversationId), JSON.stringify(known));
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

const send = (rows, info = about()) => ask(CONFIG.url, {
  method: 'POST',
  body: JSON.stringify({
    ...parse(info),
    use: rows.map(([minute, ...rest]) => [Math.max(0, Math.round((Date.now() / 60000 - minute) * 100) / 100), ...rest]),
  }),
}, 30000);

// The messages that wait on the relay, oldest first.
const receive = async (url, ms, since = '12h') => (await ask(url + '/json?poll=1&since=' + since, {}, ms)).split('\n').map(parse)
  .filter((line) => line && line.event === 'message').map((line) => line.message);

async function getPause(ms) {
  const last = (await receive(CONFIG.url + '-pause', ms, 'latest')).pop();
  if (!last || parse(last)) fs.writeFileSync(file('pause.json'), last || '{}'); // The bot repeats a pause as long as it lasts.
}

// ------------------------------------------------------------ Background scan (every 5 minutes)

const SYNC_MS = Number(process.env.FAMILY_COUNTER_SYNC_MS ?? (process.env.FAMILY_COUNTER_BATCH_MS ? 0 : 3600000));

function conversationRoots() {
  const dirs = [];
  const seen = new Set();
  const add = (root, dir) => {
    let real;
    try { real = fs.realpathSync(dir); } catch { return; }
    if (seen.has(real)) return;
    seen.add(real);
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
    return list(p).filter((f) => f.isFile() && f.name.endsWith('.jsonl'))
      .reduce((max, f) => Math.max(max, changed(path.join(p, f.name))), st.mtimeMs);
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
    if (list(dir).some((f) => f.isFile() && f.name.endsWith('.jsonl'))) return dir;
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
  fs.writeFileSync(file('chats.json'), JSON.stringify(seen));
  fs.writeFileSync(file('states.json'), JSON.stringify(states));
  return late;
}

async function check() {
  const lock = file('check.lock');
  try { fs.mkdirSync(DIR, { recursive: true }); } catch {}
  try { if (Date.now() - fs.statSync(lock).mtimeMs > 180000) fs.unlinkSync(lock); } catch {}
  try { fs.closeSync(fs.openSync(lock, 'wx')); } catch { return; }
  let needSend = false, fast = false, handoff = false;
  try {
    fs.writeFileSync(file('checked'), '');
    const dueSync = !SYNC_MS || (Date.now() - changed(file('synced')) >= SYNC_MS);
    if (dueSync) {
      if (await update().catch(() => {})) {
        try { fs.rmSync(lock, { force: true }); } catch {}
        handoff = true;
        background('updated');
        return; // First, because an update can repair whatever is wrong below.
      }
      await getPause(30000).catch(() => {});
      fs.writeFileSync(file('synced'), '');
    }
    const late = compare();
    fast = late > 0;
    needSend = Boolean(late || read(file('waiting.txt')) || read(file('sending.txt'))
      || fs.existsSync(file('moving.txt')) || read(file('reported')) !== about());
  } finally {
    if (!handoff) try { fs.rmSync(lock, { force: true }); } catch {}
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
    fs.mkdirSync(DIR, { recursive: true });
    fs.writeFileSync(file('computer'), computer);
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
      fs.copyFileSync(__filename, file('previous.js'));
      fs.renameSync(next, __filename);
      return true;
    }
    fs.writeFileSync(file('failed'), String(version));
    fs.rmSync(next, { force: true });
    return;
  }
}

// The new version starts its work here. It can change how it runs, which may stop the check that installed it.
async function updated() {
  fs.rmSync(file('states.json'), { force: true }); // It may have repaired the problem.
  fs.rmSync(file('synced'), { force: true });
  register();
  await check();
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
  const run = (task, env, text) => spawnSync(process.execPath, [program, task],
    { env: { ...process.env, ...env }, input: text, timeout: 60000, encoding: 'utf8', windowsHide: true }).stdout;
  try {
    fs.mkdirSync(path.join(home, '.family-counter'));
    fs.writeFileSync(path.join(home, '.family-counter', 'checked'), '');
    fs.writeFileSync(path.join(home, '.family-counter', 'pause.json'), '{}');
    const event = JSON.stringify({ hookEventName: 'PreInvocation', modelName: 'gemini', invocationNum: 0 });
    return run('hook', { HOME: home, USERPROFILE: home }, event) === '{}' && /^works/.test(run('test', {}, ''));
  } finally {
    fs.rmSync(home, { recursive: true, force: true, maxRetries: 5, retryDelay: 100 });
  }
}

// The old version runs this in a new one. It must be able to look for the next update, and to check itself.
async function test() {
  await receive(CONFIG.updates, 30000);
  chats({}, 1).forEach(({ db, tr }) => [requests(db), tr]);
  console.log('works');
}

// ------------------------------------------------------------ Sending

// Adds up the waiting requests of each minute and model as [minute, model, requests, input, cached, output, number].
// The bot knows a row by its random number if it gets it twice.
function addUp() {
  const drain = () => {
    const sums = {};
    read(file('moving.txt')).split('\n').map(parse)
      .filter((r) => Array.isArray(r) && Number.isFinite(r[0]) && typeof r[1] === 'string')
      .forEach(([time, model, ...tokens]) => {
        const bucket = Math.floor(time / 60000), exact = Math.round(time / 600) / 100, name = model.slice(0, 40);
        const sum = (sums[bucket + '\n' + name] = sums[bucket + '\n' + name]
          || [exact, name, 0, 0, 0, 0, crypto.randomBytes(4).toString('hex')]);
        sum[0] = Math.min(sum[0], exact);
        sum[2]++;
        tokens.slice(0, 3).forEach((number, i) => { sum[i + 3] += Number(number) || 0; });
      });
    const out = Object.values(sums);
    if (out.length) fs.appendFileSync(file('sending.txt'), out.map((sum) => JSON.stringify(sum) + '\n').join(''));
    fs.rmSync(file('moving.txt'), { force: true });
    return out.length;
  };
  if (fs.existsSync(file('moving.txt')) && drain()) return;
  const moved = withLock('queue.lock', 2000, () => {
    if (!read(file('waiting.txt'))) return false;
    try { fs.renameSync(file('waiting.txt'), file('moving.txt')); return true; } catch { return false; }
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
  try { fs.mkdirSync(DIR, { recursive: true }); } catch {}
  if (fast) {
    try { fs.writeFileSync(file('flush'), ''); } catch {}
  }
  try { if (Date.now() - fs.statSync(lock).mtimeMs > SLOW_MS + 90000) fs.unlinkSync(lock); } catch {}
  try { fs.closeSync(fs.openSync(lock, 'wx')); } catch { return; } // Another one is already waiting (and will observe flush).
  try {
    do {
      const today = new Date().toISOString().slice(0, 10);
      const [day, sent] = read(file('sent')).split(' ');
      const already = day === today ? Number(sent) || 0 : 0;
      await getPause(30000).catch(() => {});
      const dailyCap = relayBase ? 2000 : 180;
      const fastCap = relayBase ? 2000 : 220;
      const delay = already < dailyCap ? BATCH_MS : SLOW_MS;
      const fastDelay = already < fastCap ? FLUSH_MS : SLOW_MS;
      await waitDelay(delay, fastDelay);
      try { fs.rmSync(file('flush'), { force: true }); } catch {}
      fs.utimesSync(lock, new Date(), new Date());
      addUp();
      const rows = read(file('sending.txt')).split('\n').filter((line) => {
        const r = parse(line);
        return Array.isArray(r) && Number.isFinite(r[0]);
      });
      if (!rows.length && read(file('sending.txt'))) try { fs.writeFileSync(file('sending.txt'), ''); } catch {}
      const now = about();
      if (!rows.length && read(file('reported')) === now) return;
      await send(rows.slice(0, ROWS).map(parse), now);
      fs.writeFileSync(file('reported'), now);
      fs.writeFileSync(file('sending.txt'), rows.slice(ROWS).map((row) => row + '\n').join(''));
      fs.writeFileSync(file('sent'), today + ' ' + (already + 1));
    } while (read(file('waiting.txt')) || read(file('sending.txt')) || fs.existsSync(file('moving.txt')) || read(file('reported')) !== about());
  } catch {
    // Not sent. The numbers stay in sending.txt and go with the next request.
  } finally {
    try { fs.rmSync(lock, { force: true }); } catch {}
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

// Files that Antigravity or the computer may be using are written only when they change.
function write(f, text) {
  if (read(f) === text) return false;
  fs.mkdirSync(path.dirname(f), { recursive: true });
  fs.writeFileSync(f, text);
  return true;
}

// Makes Antigravity run the counter, and the computer the 5-minute background check.
function register() {
  const hooks = readHooks();
  const run = [{ type: 'command', command: command(), timeout: 15 }];
  hooks['family-counter'] = Object.fromEntries(EVENTS.map((event) => [event, run]));
  write(HOOKS, JSON.stringify(hooks, null, 2) + '\n');
  const escape = (text) => text.replace(/&/g, '&amp;').replace(/</g, '&lt;');
  if (process.platform === 'darwin') {
    const xml = (text) => '<string>' + escape(text) + '</string>';
    if (write(PLIST, '<?xml version="1.0" encoding="UTF-8"?>\n<plist version="1.0"><dict>\n<key>Label</key>' + xml(TASK)
      + '\n<key>ProgramArguments</key><array>' + [node(), COUNTER, 'check'].map(xml).join('') + '</array>\n'
      + '<key>EnvironmentVariables</key><dict><key>ELECTRON_RUN_AS_NODE</key>' + xml('1') + '</dict>\n'
      + '<key>StartInterval</key><integer>300</integer>\n</dict></plist>\n')) {
      stopTask();
      // The old one can take a moment to stop.
      spawnSync('sh', ['-c', 'for i in 1 2 3 4 5; do launchctl bootstrap gui/$(id -u) "$0" && break; sleep 1; done', PLIST]);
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
      if (made.status === 0) fs.writeFileSync(file('task'), task);
    }
  }
}

function stopTask() {
  if (process.platform === 'darwin') spawnSync('launchctl', ['bootout', 'gui/' + process.getuid() + '/' + TASK]);
  if (process.platform === 'win32') spawnSync('schtasks', ['/Delete', '/F', '/TN', TASK], { windowsHide: true });
}

// Antigravity runs this. It has its own Node.js inside, so nobody has to install that.
function command() {
  const inside = process.versions.electron || process.env.ELECTRON_RUN_AS_NODE;
  if (process.platform === 'win32') {
    const run = file('run.cmd'), apps = process.env.LOCALAPPDATA;
    // This file can't hold the letters of every user name.
    const program = apps && process.execPath.toLowerCase().startsWith(apps.toLowerCase())
      ? '%LOCALAPPDATA%' + process.execPath.slice(apps.length) : process.execPath;
    write(run, '@echo off\r\n' + (inside ? 'set ELECTRON_RUN_AS_NODE=1\r\n' : '')
      + '"' + program + '" "%~dp0family-counter.js" %*\r\n');
    return (run.includes(' ') ? '"' + run + '"' : run) + ' hook';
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
  const hooks = readHooks();
  fs.mkdirSync(DIR, { recursive: true });
  fs.chmodSync(DIR, 0o700); // The counter holds this person's code.
  computerId();
  try {
    await send([]);
  } catch (err) {
    console.error('The counter is not set up, because it could not connect: ' + err.message);
    process.exitCode = 1;
    return;
  }
  if (fs.existsSync(HOOKS) && !hooks['family-counter']) fs.copyFileSync(HOOKS, HOOKS + '.backup');
  if (path.resolve(__filename) !== path.resolve(COUNTER)) fs.copyFileSync(__filename, COUNTER);
  // Only work from now on counts.
  fs.writeFileSync(file('since'), String(Date.now()));
  fs.writeFileSync(file('chats.json'), JSON.stringify(Object.fromEntries(chats().map(({ id, db, tr, at }) =>
    [id, { at, made: requests(db) || 0, genIdx: maxGenIdx(db), counted: counts(id).counted, blank: counts(id).blank, ...(tr ? { tr } : {}) }]))));
  fs.writeFileSync(file('checked'), '');
  [file('states.json'), file('task'), file('synced'), PLIST].forEach((f) => fs.rmSync(f, { force: true })); // Makes the check again.
  register();
  console.log('Done. Restart Antigravity, and the family bot shows your share from now on.');
}

function remove() {
  const hooks = readHooks();
  delete hooks['family-counter'];
  if (Object.keys(hooks).length) write(HOOKS, JSON.stringify(hooks, null, 2) + '\n');
  stopTask();
  [Object.keys(hooks).length ? '' : HOOKS, HOOKS + '.backup', PLIST].filter(Boolean).forEach((f) => fs.rmSync(f, { force: true }));
  fs.rmSync(DIR, { recursive: true, force: true, maxRetries: 5, retryDelay: 100 });
  console.log('Removed. Restart Antigravity.');
}

({ hook, send: () => sendWaiting(false), flush: () => sendWaiting(true), check, test, updated, remove }[process.argv[2]] || setUp)();
