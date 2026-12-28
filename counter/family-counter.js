// Counts your Antigravity use, so the family bot can show your own share, and
// pauses Antigravity when your share is used up.
//
// It reads the token numbers that Antigravity writes in its own chat files. It
// sends only the model's name, the time and those numbers, and about itself a
// random name for this computer, the system, its version and if it works. What
// you write never leaves your computer.
//
// Once an hour it checks itself: did Antigravity work on this computer, and was
// that counted? It updates itself, but only with a version that the owner of
// the plan has released and that the family's computer has signed.
//
// The family bot sends you this file with the one line that sets it up. To take
// it off again, run it with the word "remove".

const CONFIG = {}; // The family bot fills this in for each person.

const fs = require('fs'), os = require('os'), path = require('path'), crypto = require('crypto');
const zlib = require('zlib'), { pathToFileURL } = require('url');
const { spawn, spawnSync } = require('child_process');

const DIR = path.join(os.homedir(), '.family-counter');
const file = (name) => path.join(DIR, name);
const COUNTER = file('family-counter.js');
const GEMINI = path.join(os.homedir(), '.gemini');
const HOOKS = path.join(GEMINI, 'config', 'hooks.json');
const TASK = 'family-counter'; // The hourly check, in the computer's own list of tasks.
const PLIST = path.join(os.homedir(), 'Library', 'LaunchAgents', TASK + '.plist');
const EVENTS = ['PreInvocation', 'PostInvocation', 'Stop'];
const BATCH_MS = Number(process.env.FAMILY_COUNTER_BATCH_MS || 180000);
const SLOW_MS = 600000; // The relay takes 250 messages a day from one home, so a busy day gets slower.
const CHECK_MS = 5400000; // The computer runs the check every hour. If that fails, the next request does it after this time.
const RETRY_MS = 86400000; // A new version that didn't work is tried again the next day, because the connection can be the reason.
const IDLE_MS = Number(process.env.FAMILY_COUNTER_IDLE_MS || 120000); // A chat that is at work may still be counted.
const ENOUGH = 3; // Requests of a chat without a count before that is called a problem. One can be a canceled request.
const ROWS = 40; // The relay takes up to 4096 letters in a message.

const read = (f) => { try { return fs.readFileSync(f, 'utf8'); } catch { return ''; } };
const parse = (text) => { try { return JSON.parse(text); } catch { return null; } };
const load = (name) => parse(read(file(name))) || {};
const changed = (f) => { try { return fs.statSync(f).mtimeMs; } catch { return 0; } };
const list = (dir) => { try { return fs.readdirSync(dir, { withFileTypes: true }); } catch { return []; } };
const wait = (ms) => new Promise((done) => setTimeout(done, ms));
const SYSTEM = { darwin: 'Mac', win32: 'Windows' }[process.platform] || 'Linux';
const THIRD_PARTY = /(?:^|[^a-z0-9])(claude|gpt|openai|anthropic|sonnet|opus|haiku|o[134])(?:$|[^a-z0-9])/i;
const GEMINI_MODEL = /(?:^|[^a-z0-9])(gemini|neon|carbon|hydrogen|helium|argon|orchestrator|genie|auto|pro|flash|flash[-_ ]?lite)(?:$|[^a-z0-9])/i;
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
    if (count(event, model) > 0) {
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

// Short file lock so concurrent hooks (e.g. PostInvocation + Stop + hourly check) never double-count the same chat.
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

// How far the file of a chat was read, and how many requests were counted with and without tokens.
const chatKey = (id) => String(id || 'none').replace(/[^\w-]/g, '') || 'none';
const place = (id) => file('chat-' + chatKey(id));
const counts = (id) => ({ end: 0, line: null, step: -1, file: '', since: 0, last: 0, counted: 0, blank: 0, ...parse(read(place(id))) });
const tokenNums = (row) => (row && typeof row === 'object' ? [row.input_tokens, row.cache_read_tokens, row.output_tokens] : []);
const hasTokenFields = (row) => tokenNums(row).some((n) => typeof n === 'number' && Number.isFinite(n) && n >= 0);
const hasTokens = (row) => tokenNums(row).some((n) => typeof n === 'number' && Number.isFinite(n) && n > 0);
const parseRow = (line) => (line.includes('_tokens"') ? parse(line) : null);

function fullTranscript(chat) {
  if (chat) {
    const full = path.join(path.dirname(chat), 'transcript_full.jsonl');
    if (changed(full)) return full;
  }
  return chat || '';
}

// Saves the numbers of new requests as [time, model, input, cached, output].
function count(event, model) {
  const key = chatKey(event.conversationId);
  return withLock('count-' + key + '.lock', 2000, () => {
    const known = counts(event.conversationId);
    // Antigravity can name a shorter copy of the chat's file. Track full lines + step_index so nothing is counted twice.
    const chat = fullTranscript(event.transcriptPath);
    const installSince = Number(read(file('since'))) || 0;
    let text = Buffer.alloc(0);
    try { text = fs.readFileSync(chat); } catch {}
    const complete = text.length ? text.subarray(0, text.lastIndexOf('\n') + 1).toString('utf8') : '';
    const lines = complete ? complete.slice(0, -1).split('\n') : [];
    let start = known.line;
    if (start === null) {
      start = known.end > 0 && known.end <= text.length ? text.subarray(0, known.end).toString('utf8').split('\n').length - 1 : 0;
    }
    const switched = Boolean(known.file && chat && known.file !== chat);
    const shrunk = Boolean(text.length && (start > lines.length || (known.line === null && known.end > text.length)));
    if (switched || shrunk) {
      start = 0;
      if (known.last) known.since = Math.max(known.since, known.last + 1);
    }
    if (text.length) {
      known.end = text.lastIndexOf('\n') + 1;
      known.line = lines.length;
      known.file = chat;
    }
    if (start > 0 && known.step < 0) {
      lines.slice(0, start).forEach((line) => {
        const row = parseRow(line);
        if (!hasTokens(row)) return;
        if (Number.isFinite(row.step_index)) known.step = Math.max(known.step, row.step_index);
        const ts = Date.parse(row.created_at);
        if (ts) known.last = Math.max(known.last, ts);
      });
    }
    const minTime = Math.max(known.since, installSince);
    const rows = (text.length ? lines.slice(start) : [])
      .map(parseRow)
      .filter((row) => {
        if (!hasTokens(row)) return false;
        const ts = Date.parse(row.created_at);
        if (Number.isFinite(row.step_index)) {
          if ((ts || Date.now()) < installSince || row.step_index <= known.step) return false;
          known.step = row.step_index;
          return true;
        }
        if (ts) return ts >= minTime;
        return !(switched || shrunk) && Date.now() >= minTime;
      })
      .map((row) => [Date.parse(row.created_at) || Date.now(), String(row.model || model),
        Math.max(0, Number(row.input_tokens) || 0), Math.max(0, Number(row.cache_read_tokens) || 0),
        Math.max(0, Number(row.output_tokens) || 0)]);
    known.counted += rows.length;
    for (const row of rows) if (row[0] > known.last) known.last = row[0];
    // Without numbers in the file, count the request itself.
    if (event.hookEventName === 'PostInvocation' && !rows.length && !lines.some((line) => {
      const row = parseRow(line);
      return hasTokenFields(row) && (Date.parse(row.created_at) || Date.now()) >= installSince;
    })) {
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
    if (text.length || rows.length) fs.writeFileSync(place(event.conversationId), JSON.stringify(known));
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

async function ask(url, options, ms) {
  const response = await fetch(url, { ...options, signal: AbortSignal.timeout(ms) });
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
const receive = async (url, ms) => (await ask(url + '/json?poll=1&since=12h', {}, ms)).split('\n').map(parse)
  .filter((line) => line && line.event === 'message').map((line) => line.message);

async function getPause(ms) {
  const last = (await receive(CONFIG.url + '-pause', ms)).pop();
  if (!last || parse(last)) fs.writeFileSync(file('pause.json'), last || '{}'); // The bot repeats a pause as long as it lasts.
}

// ------------------------------------------------------------ Every hour

// Every chat on this computer, with its database and with the file that has the tokens.
function chats() {
  const roots = list(GEMINI).filter((dir) => /^antigravity[\w-]*$/.test(dir.name)); // Not a copy like "antigravity.backup".
  return roots.flatMap(({ name: root }) => list(path.join(GEMINI, root, 'conversations')).filter((f) => f.name.endsWith('.db'))
    .map((f) => {
      const id = f.name.slice(0, -3), db = path.join(GEMINI, root, 'conversations', f.name);
      return { root, id, db, at: Math.max(changed(db), changed(db + '-wal')), folder: path.join(GEMINI, root, 'brain', id) };
    }));
}

function transcript(folder, depth = 0) {
  for (const name of ['transcript_full.jsonl', 'transcript.jsonl']) {
    const here = path.join(folder, name);
    if (changed(here)) return here;
  }
  if (depth < 4) {
    for (const dir of list(folder).filter((f) => f.isDirectory())) {
      const found = transcript(path.join(folder, dir.name), depth + 1);
      if (found) return found;
    }
  }
  return '';
}

// How many requests Antigravity itself has written down for a chat. Reads only their number.
function requests(db) {
  // While Antigravity works on a chat, its newest part is in a second file. Without that, open the
  // chat as one that nobody changes, because SQLite would make that file and the chat would look new.
  const address = changed(db + '-wal') ? db : pathToFileURL(db).href + '?immutable=1';
  try {
    const base = new (require('node:sqlite').DatabaseSync)(address, { readOnly: true });
    try {
      return base.prepare('SELECT count(*) AS n FROM gen_metadata').get().n;
    } finally {
      base.close();
    }
  } catch {
    return null; // This version of Antigravity or Node.js can't tell.
  }
}

// What can be wrong, the worst first: work was not counted at all, it was counted without tokens, or
// Antigravity did not run the counter, so that only the check counted it.
const PROBLEMS = ['broken', 'tokens', 'missed'];

// The app and the "agy" command have their own folders, and one can work while the other doesn't.
const state = () => {
  const states = Object.values(load('states.json'));
  return PROBLEMS.find((problem) => states.includes(problem)) || 'ok';
};

// Compares what Antigravity did in each chat since the last check with what was counted, and counts what was missed.
function compare() {
  const seen = load('chats.json'), states = load('states.json');
  const since = Number(read(file('since'))) || 0;
  let late = 0;
  chats().filter((chat) => chat.at > since && Date.now() - chat.at > IDLE_MS && chat.at !== (seen[chat.id] || {}).at)
    .sort((a, b) => a.at - b.at)
    .forEach(({ root, id, db, at, folder }) => {
      const before = { made: 0, counted: 0, blank: 0, late: 0, ...seen[id] };
      const { counted, blank } = counts(id);
      const missed = count({ conversationId: id, transcriptPath: transcript(folder) }, 'gemini');
      if (missed < 0) return;
      late += missed;
      const work = {
        counted: counted - before.counted, blank: blank - before.blank, late: before.late + missed,
        made: (requests(db) ?? before.made) - before.made,
      };
      const result = work.counted > 0 ? 'ok' : work.late >= ENOUGH ? 'missed' : work.blank >= ENOUGH ? 'tokens'
        : work.made - work.late - work.blank >= ENOUGH ? 'broken' : null;
      // Without enough work to judge, the next check looks at all of it again.
      seen[id] = result ? { at, made: before.made + work.made, counted: counted + missed, blank, late: 0 }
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
  let needSend = false, handoff = false;
  try {
    fs.writeFileSync(file('checked'), '');
    if (await update().catch(() => {})) {
      try { fs.rmSync(lock, { force: true }); } catch {}
      handoff = true;
      background('updated');
      return; // First, because an update can repair whatever is wrong below.
    }
    await getPause(30000).catch(() => {});
    const late = compare();
    needSend = Boolean(late || read(file('waiting.txt')) || read(file('sending.txt'))
      || fs.existsSync(file('moving.txt')) || read(file('reported')) !== about());
  } finally {
    if (!handoff) try { fs.rmSync(lock, { force: true }); } catch {}
  }
  if (needSend) await sendWaiting();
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
  chats().slice(0, 1).forEach(({ db, folder }) => [requests(db), transcript(folder)]);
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

// Waits a little, then sends all the use of that time in one go.
async function sendWaiting() {
  const lock = file('send.lock');
  try { fs.mkdirSync(DIR, { recursive: true }); } catch {}
  try { if (Date.now() - fs.statSync(lock).mtimeMs > SLOW_MS + 90000) fs.unlinkSync(lock); } catch {}
  try { fs.closeSync(fs.openSync(lock, 'wx')); } catch { return; } // Another one is already waiting.
  try {
    do {
      const today = new Date().toISOString().slice(0, 10);
      const [day, sent] = read(file('sent')).split(' ');
      const already = day === today ? Number(sent) || 0 : 0;
      await getPause(30000).catch(() => {});
      await wait(already < 120 ? BATCH_MS : SLOW_MS);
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

// Makes Antigravity run the counter, and the computer the check.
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
      + '<key>StartInterval</key><integer>3600</integer>\n</dict></plist>\n')) {
      stopTask();
      // The old one can take a moment to stop.
      spawnSync('sh', ['-c', 'for i in 1 2 3 4 5; do launchctl bootstrap gui/$(id -u) "$0" && break; sleep 1; done', PLIST]);
    }
  } else if (process.platform === 'win32') {
    // Windows would not run the task on battery without these settings, and without conhost, a black window would open.
    const minute = String((parseInt(computerId(), 16) || 0) % 60).padStart(2, '0');
    const task = '<?xml version="1.0" encoding="UTF-16"?>\r\n<Task version="1.2" xmlns="http://schemas.microsoft.com/windows/2004/02/mit/task">'
      + '<Triggers><TimeTrigger><Repetition><Interval>PT1H</Interval></Repetition><StartBoundary>2026-01-01T00:' + minute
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
  fs.writeFileSync(file('chats.json'), JSON.stringify(Object.fromEntries(chats().map(({ id, db, at }) =>
    [id, { at, made: requests(db) || 0, counted: counts(id).counted, blank: counts(id).blank }]))));
  fs.writeFileSync(file('checked'), '');
  [file('states.json'), file('task'), PLIST].forEach((f) => fs.rmSync(f, { force: true })); // Makes the check again.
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

({ hook, send: sendWaiting, check, test, updated, remove }[process.argv[2]] || setUp)();
