#!/usr/bin/env node
// 도화 토큰 루팡 CLI 수집기. 의존성 없음, Node.js 22 이상.
// 로그를 이 PC에서 읽어 날짜·툴·모델별 숫자 합계만 만든다. 대화 원문·코드·경로는 보내지 않는다.
//   node sync.mjs --dry-run                       보낼 내용만 확인
//   node sync.mjs --sync-key dtl_... --server http://서버주소
import { createReadStream, existsSync, readFileSync, readdirSync, statSync, writeFileSync } from "node:fs";
import { homedir } from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";
import * as zlib from "node:zlib";

const HELP = `사용법: node sync.mjs [옵션]
  --dry-run          서버로 보내지 않고 합계만 출력
  --json             --dry-run 과 함께: 전송할 JSON 그대로 출력
  --sync-key <키>    동기화 키 (한 번 쓰면 ~/.dohwa-token-lupin.json 에 저장)
  --server <주소>    서버 주소 (기본 http://127.0.0.1:3000)
  --days <N>         최근 N일만 집계 (기본: 남아 있는 로그 전체)
  --home <경로>      로그를 찾을 홈 폴더 (기본: 내 홈)`;

const KST = 9 * 3600_000;
const kstDate = (ms) => new Date(ms + KST).toISOString().slice(0, 10);
const n = (v) => (Number.isFinite(v) && v > 0 ? Math.round(v) : 0);
const cleanModel = (m, fallback) =>
  (typeof m === "string" ? m : "").toLowerCase().replace(/[^a-z0-9._:\/-]+/g, "-").replace(/^[^a-z0-9]+/, "").slice(0, 64) || fallback;

export function createTotals(sinceDate) {
  const map = new Map();
  return {
    add(tool, time, model, u) {
      const ms = typeof time === "number" ? time : Date.parse(time);
      if (Number.isNaN(ms)) return;
      const date = kstDate(ms);
      if (date < sinceDate) return;
      const input = n(u.input), output = n(u.output), cr = n(u.cacheRead), cw = n(u.cacheWrite);
      if (!(input + output + cr + cw)) return;
      const m = cleanModel(model, tool);
      const key = `${date}|${tool}|${m}`;
      let e = map.get(key);
      if (!e) map.set(key, (e = { date, tool, model: m, input_tokens: 0, output_tokens: 0, cache_read_tokens: 0, cache_write_tokens: 0, cache_write_1h_tokens: 0, messages: 0 }));
      e.input_tokens += input;
      e.output_tokens += output;
      e.cache_read_tokens += cr;
      e.cache_write_tokens += cw;
      e.cache_write_1h_tokens += Math.min(cw, n(u.cacheWrite1h));
      e.messages++;
    },
    entries: () => [...map.values()].sort((a, b) => (a.date + a.tool + a.model < b.date + b.tool + b.model ? -1 : 1)),
  };
}

/** 줄 단위로 읽되, 표식이 있는 줄만 문자열로 바꾼다. 로그가 수십 GB여도 메모리는 일정하다. */
async function eachLine(file, needles, onLine) {
  let stream = createReadStream(file, { highWaterMark: 1 << 20 });
  if (file.endsWith(".zst")) {
    if (!zlib.createZstdDecompress) return;
    stream = stream.pipe(zlib.createZstdDecompress());
  }
  const marks = needles.map((s) => Buffer.from(s));
  const emit = (buf) => {
    if (!marks.some((m) => buf.includes(m))) return;
    let o;
    try { o = JSON.parse(buf.toString("utf8")); } catch { return; }
    if (o && typeof o === "object") onLine(o);
  };
  let rest = [];
  for await (const chunk of stream) {
    let start = 0, nl;
    while ((nl = chunk.indexOf(10, start)) !== -1) {
      const piece = chunk.subarray(start, nl);
      emit(rest.length ? Buffer.concat([...rest, piece]) : piece);
      rest = [];
      start = nl + 1;
    }
    if (start < chunk.length) rest.push(chunk.subarray(start));
  }
  if (rest.length) emit(Buffer.concat(rest));
}

/** root 아래에서 조건에 맞고 since 이후에 수정된 파일 */
function find(root, test, sinceMs) {
  if (!existsSync(root)) return [];
  const out = [];
  const walk = (dir) => {
    let items;
    try { items = readdirSync(dir, { withFileTypes: true }); } catch { return; }
    for (const it of items) {
      const p = path.join(dir, it.name);
      if (it.isDirectory()) walk(p);
      else if (it.isFile() && test(p.replaceAll("\\", "/"))) {
        try { if (statSync(p).mtimeMs >= sinceMs) out.push(p); } catch {}
      }
    }
  };
  walk(root);
  return out;
}

async function pool(files, size, fn) {
  let i = 0, failed = 0;
  await Promise.all(Array.from({ length: size }, async () => {
    while (i < files.length) {
      const f = files[i++];
      try { await fn(f); } catch { failed++; }
    }
  }));
  return failed;
}

// ── Claude Code ─────────────────────────────────────────
// 한 응답이 여러 줄로 나뉘어 같은 usage가 반복되고, 이어하기 세션은 기록을 복사한다. message.id + requestId 로 한 번만 센다.
async function claudeCode(home, totals, sinceMs) {
  const roots = process.env.CLAUDE_CONFIG_DIR && home === homedir()
    ? process.env.CLAUDE_CONFIG_DIR.split(",").map((d) => path.join(d.trim(), "projects"))
    : [path.join(home, ".claude", "projects"), path.join(home, ".config", "claude", "projects")];
  const files = roots.flatMap((r) => find(r, (p) => p.endsWith(".jsonl"), sinceMs));
  const best = new Map();
  const failed = await pool(files, 4, (f) => eachLine(f, ['"usage"'], (o) => {
    const m = o.message, u = m?.usage;
    if (o.type !== "assistant" || !u || m.model === "<synthetic>") return;
    const key = m.id ? `${m.id}|${o.requestId ?? ""}` : o.uuid;
    const old = best.get(key);
    if (old && old[2] >= n(u.output_tokens)) return; // 스트리밍 중간 기록이면 더 큰 쪽이 최종값
    best.set(key, [o.timestamp, m.model, n(u.output_tokens), n(u.input_tokens), n(u.cache_read_input_tokens), n(u.cache_creation_input_tokens), n(u.cache_creation?.ephemeral_1h_input_tokens)]);
  }));
  for (const [t, model, output, input, cacheRead, cacheWrite, cacheWrite1h] of best.values())
    totals.add("claude_code", t, model, { input, output, cacheRead, cacheWrite, cacheWrite1h });
  return { files: files.length, failed };
}

// ── Codex CLI ───────────────────────────────────────────
// token_count 이벤트의 누적값 차이를 쓴다. input_tokens 에 캐시가 포함되어 있어 빼 준다.
async function codex(home, totals, sinceMs) {
  const base = process.env.CODEX_HOME && home === homedir() ? process.env.CODEX_HOME : path.join(home, ".codex");
  const files = ["sessions", "archived_sessions"].flatMap((d) => find(path.join(base, d), (p) => /\/rollout-[^/]*\.jsonl(\.zst)?$/.test(p), sinceMs));
  const seen = new Set();
  const failed = await pool(files, 4, async (f) => {
    let model = "codex", prev = null;
    await eachLine(f, ['"token_count"', '"turn_context"'], (o) => {
      const p = o.payload;
      if (o.type === "turn_context") { model = p?.model ?? model; return; }
      const t = p?.type === "token_count" ? p.info?.total_token_usage : null;
      if (!t) return;
      const reset = !prev || n(t.total_tokens) < n(prev.total_tokens);
      const d = (k) => n(t[k]) - (reset ? 0 : n(prev[k]));
      const input = d("input_tokens"), cached = d("cached_input_tokens"), output = d("output_tokens");
      prev = t;
      const key = `${o.timestamp}|${t.total_tokens}`; // 분기한 세션에 복사된 과거 기록 제외
      if (seen.has(key)) return;
      seen.add(key);
      totals.add("codex", o.timestamp, model, { input: input - cached, output, cacheRead: cached });
    });
  });
  return { files: files.length, failed };
}

// ── Gemini CLI ──────────────────────────────────────────
async function geminiCli(home, totals, sinceMs) {
  const files = find(path.join(home, ".gemini", "tmp"), (p) => /\/chats\/.*session-[^/]*\.jsonl?$/.test(p), sinceMs);
  const best = new Map();
  const take = (m) => { if (m?.type === "gemini" && m.tokens) best.set(m.id ?? `${m.timestamp}`, m); };
  const failed = await pool(files, 4, async (f) => {
    if (f.endsWith(".jsonl")) await eachLine(f, ['"tokens"'], take);
    else for (const m of JSON.parse(readFileSync(f, "utf8")).messages ?? []) take(m);
  });
  for (const m of best.values()) {
    const t = m.tokens;
    totals.add("gemini_cli", m.timestamp, m.model, { input: n(t.input) - n(t.cached) + n(t.tool), output: n(t.output) + n(t.thoughts), cacheRead: t.cached });
  }
  return { files: files.length, failed };
}

// ── Antigravity ─────────────────────────────────────────
// 대화별 transcript.jsonl 의 모델 응답 줄에 실제 토큰 수가 있다. input_tokens 는 캐시를 뺀 값이다.
async function antigravity(home, totals, sinceMs) {
  const files = ["antigravity", "antigravity-cli", "antigravity-ide"].flatMap((d) =>
    find(path.join(home, ".gemini", d, "brain"), (p) => p.endsWith("/.system_generated/logs/transcript.jsonl"), sinceMs));
  const best = new Map();
  const failed = await pool(files, 4, (f) => eachLine(f, ['"output_tokens"'], (o) => {
    if (o.output_tokens == null) return;
    best.set(`${f}|${o.step_index}`, [o.created_at, o.model, o.input_tokens, o.output_tokens, o.cache_read_tokens]);
  }));
  for (const [t, model, input, output, cacheRead] of best.values()) totals.add("antigravity", t, model, { input, output, cacheRead });
  return { files: files.length, failed };
}

export const COLLECTORS = { "Claude Code": claudeCode, "Codex CLI": codex, "Gemini CLI": geminiCli, Antigravity: antigravity };

const FIRST_DAY = "2022-11-30"; // 서버가 받는 가장 이른 날짜

export async function collect({ home = homedir(), days, now = Date.now() } = {}) {
  const since = days ? kstDate(now - (days - 1) * 86_400_000) : FIRST_DAY;
  const sinceMs = Date.parse(`${since}T00:00:00+09:00`);
  const totals = createTotals(since);
  const found = {};
  for (const [name, fn] of Object.entries(COLLECTORS)) found[name] = await fn(home, totals, sinceMs);
  return { since, found, entries: totals.entries() };
}

// ── 실행 ────────────────────────────────────────────────
function parseArgs(argv) {
  const o = {};
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    const value = () => {
      const v = argv[++i];
      if (v === undefined || v.startsWith("--")) throw new Error(`${a} 뒤에 값이 필요합니다.`);
      return v;
    };
    if (a === "--dry-run") o.dryRun = true;
    else if (a === "--json") o.json = true;
    else if (a === "--help" || a === "-h") o.help = true;
    else if (a === "--sync-key") o.key = value();
    else if (a === "--server") o.server = value();
    else if (a === "--home") o.home = path.resolve(value());
    else if (a === "--days") {
      o.days = Number(value());
      if (!Number.isInteger(o.days) || o.days < 1) throw new Error("--days 는 1 이상의 정수입니다.");
    } else throw new Error(`알 수 없는 옵션: ${a}`);
  }
  return o;
}

async function ask(question) {
  if (!process.stdin.isTTY) return "";
  const { createInterface } = await import("node:readline/promises");
  const rl = createInterface({ input: process.stdin, output: process.stdout });
  const a = (await rl.question(question)).trim();
  rl.close();
  return a;
}

const CHUNK = 4000; // 서버는 한 번에 5,000건까지 받는다

async function main() {
  const args = parseArgs(process.argv.slice(2));
  if (args.help) return console.log(HELP);
  const log = args.json ? () => {} : console.log;

  const configFile = path.join(homedir(), ".dohwa-token-lupin.json");
  let saved = {};
  try { saved = JSON.parse(readFileSync(configFile, "utf8")); } catch {}
  const server = (args.server ?? process.env.LUPIN_SERVER ?? saved.server ?? "http://127.0.0.1:3000").replace(/\/+$/, "");
  let key = args.key ?? process.env.LUPIN_SYNC_KEY ?? saved.key;
  if (!args.dryRun && !key) key = await ask("동기화 키를 붙여넣으세요 (웹에서 등록하면 나옵니다): ");
  if (!args.dryRun && !/^dtl_[\w-]{20,}$/.test(key ?? "")) throw new Error("동기화 키가 없거나 형식이 다릅니다. 웹에서 등록한 뒤 --sync-key 로 넣어 주세요.");

  log(`${args.days ? `최근 ${args.days}일` : "남아 있는 전체"} 로그를 이 PC에서 읽습니다. 로그가 많으면 1분쯤 걸립니다.`);
  const { found, entries } = await collect(args);
  for (const [name, r] of Object.entries(found))
    log(`  ${name}: ${r.files ? `로그 ${r.files.toLocaleString()}개` : "로그 없음"}${r.failed ? ` (읽기 실패 ${r.failed}개)` : ""}`);

  const body = { source_type: "cli_verified", entries };
  if (args.json) console.log(JSON.stringify(body, null, 2));
  else {
    const sum = (e) => e.input_tokens + e.output_tokens + e.cache_read_tokens + e.cache_write_tokens;
    const byTool = {};
    for (const e of entries) byTool[e.tool] = (byTool[e.tool] ?? 0) + sum(e);
    log("\n툴            첫 기록                   토큰");
    for (const [tool, t] of Object.entries(byTool)) log(`${tool.padEnd(12)}  ${entries.find((e) => e.tool === tool).date}  ${t.toLocaleString().padStart(18)}`);
    log("\n날짜        툴            모델                             토큰");
    for (const e of entries.slice(-20)) log(`${e.date}  ${e.tool.padEnd(12)}  ${e.model.padEnd(28)}  ${sum(e).toLocaleString().padStart(15)}`);
    if (entries.length > 20) log(`(최근 20건만 표시, 전체 ${entries.length}건)`);
    log(`\n합계 ${entries.reduce((s, e) => s + sum(e), 0).toLocaleString()} 토큰 (${entries[0]?.date ?? "-"} 부터). 이미 지워진 로그는 셀 수 없습니다.`);
  }
  if (args.dryRun) return log("--dry-run: 서버로 아무것도 보내지 않았습니다. 전송할 JSON은 --json 으로 볼 수 있습니다.");
  if (!entries.length) return log("보낼 사용 기록이 없습니다.");

  for (let i = 0; i < entries.length; i += CHUNK) {
    let res;
    try {
      res = await fetch(`${server}/api/ingest`, {
        method: "POST",
        headers: { "Content-Type": "application/json", Authorization: `Bearer ${key}` },
        body: JSON.stringify({ ...body, entries: entries.slice(i, i + CHUNK) }),
      });
    } catch {
      throw new Error(`서버에 연결할 수 없습니다: ${server}`);
    }
    const r = await res.json().catch(() => ({}));
    if (!res.ok) throw new Error(`제출 실패 (${res.status}): ${r.error ?? "알 수 없는 오류"}`);
  }
  writeFileSync(configFile, JSON.stringify({ server, key }), { mode: 0o600 });
  log(`제출 완료: ${entries.length}건. ${server} 에서 순위를 확인하세요.`);
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href)
  main().catch((e) => {
    console.error(`오류: ${e.message}`);
    process.exitCode = 1;
  });
