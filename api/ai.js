/**
 * EduMaster AI OS — Gateway V5.3.3 (Vercel Edge SIN1)
 * Multi-Brain Adaptive Router • 2-Tier Cache (L1 LRU + L2 Redis) • Truncation Guard
 * Free-Tier Providers (No Credit Card): Gemini • Nvidia • Groq • Cloudflare Workers AI • OpenRouter
 */

export const config = {
  runtime: 'edge',
  regions: ['sin1'],
};

const VERSION = 'V5.3.5';
const CHANNEL = 'vercel-sin1-v5.3.5';
let laneRrCounter = Date.now() % 97;

const DEFAULT_ALLOWED_HOSTS = [
  'edtech.ducmp89.workers.dev',
  'edumaster-ai-sin1.vercel.app',
  'localhost',
  '127.0.0.1',
];

function buildCorsHeaders(origin) {
  return {
    'Access-Control-Allow-Origin': origin && origin !== 'null' ? origin : '*',
    'Access-Control-Allow-Methods': 'GET, POST, OPTIONS',
    'Access-Control-Allow-Headers': 'Content-Type, Authorization, X-Requested-With, X-Edu-Client, X-Edu-Task, X-Edu-Role',
    'Access-Control-Expose-Headers': 'X-Edu-Gateway, X-Edu-Provider, X-Edu-Model, X-Edu-Cache, X-Edu-Lane, X-Edu-RateLimit-Remaining',
  };
}

function isOriginAllowed(req) {
  const origin = req.headers.get('origin') || '';
  const strict = String(process.env.STRICT_ORIGIN || '').trim() === '1';
  if (!origin || origin === 'null') return !strict;

  let host = '';
  try {
    host = new URL(origin).hostname.toLowerCase();
  } catch {
    return false;
  }

  const extraHosts = String(process.env.ALLOWED_ORIGINS || '')
    .split(/[\s,;]+/)
    .map((s) => s.trim().toLowerCase().replace(/^https?:\/\//, '').replace(/\/.*$/, ''))
    .filter(Boolean);

  const allowList = DEFAULT_ALLOWED_HOSTS.concat(extraHosts);
  if (allowList.includes(host)) return true;
  if (host.endsWith('.pages.dev') || host.endsWith('.workers.dev')) return true;
  return false;
}

// ============================================================================
// 1. STATE IN-MEMORY (Isolate-level L1 Cache + Cooldown Mirror + EWMA)
// ============================================================================
const localCooldown = new Map();
const ewmaLatency = new Map();
const inFlightMap = new Map();
const l1Cache = new Map();
const L1_MAX_ITEMS = 80;
const L1_TTL_MS = 10 * 60 * 1000;
const CD_SYNC_INTERVAL_MS = 20 * 1000;
let lastCdSyncAt = 0;

const localStats = {
  startedAt: Date.now(),
  requests: 0,
  l1Hits: 0,
  cacheHits: 0,
  singleflightHits: 0,
  rateLimited: 0,
  blockedOrigins: 0,
  errors: 0,
  byProvider: {},
};
let rrCounter = 0;

function l1Get(key) {
  if (!key) return null;
  const item = l1Cache.get(key);
  if (!item) return null;
  if (Date.now() > item.exp) {
    l1Cache.delete(key);
    return null;
  }
  // Refresh LRU order
  l1Cache.delete(key);
  l1Cache.set(key, item);
  return item.val;
}

function l1Set(key, val) {
  if (!key || !val || !val.text || val.text.length > 32000) return;
  if (l1Cache.has(key)) l1Cache.delete(key);
  else if (l1Cache.size >= L1_MAX_ITEMS) {
    const oldest = l1Cache.keys().next().value;
    if (oldest) l1Cache.delete(oldest);
  }
  l1Cache.set(key, { val, exp: Date.now() + L1_TTL_MS });
}

function getTodayKey() {
  // VN timezone UTC+7
  const d = new Date(Date.now() + 7 * 3600 * 1000);
  return `edu:stats:${d.toISOString().slice(0, 10)}`;
}

// ============================================================================
// 2. PROVIDER & POOL CONFIG (Plug-and-Play Zero-Card Free Tier)
// ============================================================================
function parseKeys(raw) {
  if (!raw) return [];
  return String(raw)
    .split(/[\n,;]+/)
    .map((s) => s.trim())
    .filter((s) => s.length > 8);
}

function getPoolConfig() {
  const geminiKeys = parseKeys(process.env.GEMINI_API_KEY || process.env.GEMINI_API_KEYS);
  const nvidiaKeys = parseKeys(process.env.NVIDIA_API_KEY || process.env.NVIDIA_API_KEYS);
  const groqKeys = parseKeys(process.env.GROQ_API_KEY);
  const cerebrasKeys = parseKeys(process.env.CEREBRAS_API_KEY);
  const openrouterKeys = parseKeys(process.env.OPENROUTER_API_KEY);

  const cfTokens = parseKeys(process.env.CLOUDFLARE_API_TOKEN || process.env.CF_AI_TOKEN);
  const cfAccountId = String(process.env.CLOUDFLARE_ACCOUNT_ID || process.env.CF_ACCOUNT_ID || '').trim();
  const cfEnabled = Boolean(cfTokens.length > 0 && cfAccountId.length > 8);

  const redisUrl = (process.env.UPSTASH_REDIS_REST_URL || '').trim().replace(/\/+$/, '');
  const redisToken = (process.env.UPSTASH_REDIS_REST_TOKEN || '').trim();

  return {
    providers: {
      gemini: { keys: geminiKeys, enabled: geminiKeys.length > 0 },
      nvidia: {
        keys: nvidiaKeys,
        enabled: nvidiaKeys.length > 0,
        url: 'https://integrate.api.nvidia.com/v1/chat/completions',
      },
      groq: {
        keys: groqKeys,
        enabled: groqKeys.length > 0,
        url: 'https://api.groq.com/openai/v1/chat/completions',
      },
      cloudflare: {
        keys: cfTokens,
        enabled: cfEnabled,
        url: cfEnabled
          ? `https://api.cloudflare.com/client/v4/accounts/${encodeURIComponent(cfAccountId)}/ai/v1/chat/completions`
          : '',
      },
      openrouter: {
        keys: openrouterKeys,
        enabled: openrouterKeys.length > 0,
        url: 'https://openrouter.ai/api/v1/chat/completions',
      },
      cerebras: {
        keys: cerebrasKeys,
        enabled: cerebrasKeys.length > 0,
        url: 'https://api.cerebras.ai/v1/chat/completions',
      },
    },
    redis: {
      enabled: Boolean(redisUrl && redisToken),
      url: redisUrl,
      token: redisToken,
    },
  };
}

// ============================================================================
// 3. UPSTASH REDIS REST CLIENT (Batched Pipeline, Fail-Safe 1.8s)
// ============================================================================
async function redisCmd(redisCfg, args) {
  if (!redisCfg || !redisCfg.enabled) return null;
  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), 1800);
  try {
    const res = await fetch(redisCfg.url, {
      method: 'POST',
      headers: {
        Authorization: `Bearer ${redisCfg.token}`,
        'Content-Type': 'application/json',
      },
      body: JSON.stringify(args),
      signal: ctrl.signal,
    });
    if (!res.ok) return null;
    const data = await res.json();
    return data && 'result' in data ? data.result : null;
  } catch {
    return null;
  } finally {
    clearTimeout(timer);
  }
}

async function redisPipeline(redisCfg, commands) {
  if (!redisCfg || !redisCfg.enabled || !Array.isArray(commands) || !commands.length) return null;
  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), 1800);
  try {
    const res = await fetch(`${redisCfg.url}/pipeline`, {
      method: 'POST',
      headers: {
        Authorization: `Bearer ${redisCfg.token}`,
        'Content-Type': 'application/json',
      },
      body: JSON.stringify(commands),
      signal: ctrl.signal,
    });
    if (!res.ok) return null;
    return await res.json();
  } catch {
    return null;
  } finally {
    clearTimeout(timer);
  }
}

async function sha256Hex(text) {
  const buf = new TextEncoder().encode(text);
  const hash = await crypto.subtle.digest('SHA-256', buf);
  return Array.from(new Uint8Array(hash))
    .map((b) => b.toString(16).padStart(2, '0'))
    .join('');
}

// ============================================================================
// 3B. COMBINED ENTRY PIPELINE (Rate Limit + L2 Cache GET + Periodic CD Sync)
// ============================================================================
function getClientIp(req) {
  const xff = req.headers.get('x-forwarded-for') || '';
  if (xff) return xff.split(',')[0].trim();
  return req.headers.get('cf-connecting-ip') || req.headers.get('x-real-ip') || 'unknown';
}

function hydrateCooldownHash(rawList) {
  if (!Array.isArray(rawList)) return;
  const now = Date.now();
  for (let i = 0; i + 1 < rawList.length; i += 2) {
    const k = rawList[i];
    const vStr = rawList[i + 1];
    try {
      const parsed = JSON.parse(vStr);
      if (parsed && parsed.until > now) {
        localCooldown.set(k, parsed);
      }
    } catch {}
  }
}

async function runEntryPipeline(req, body, redisCfg, cacheKey, skipL2Get) {
  const ip = getClientIp(req);
  const rawUid = String(body.clientId || body.uid || req.headers.get('x-edu-client') || '').trim().slice(0, 48);
  const role = String(body.clientRole || req.headers.get('x-edu-role') || '').toLowerCase();
  const isAdmin = role === 'admin' || role === 'teacher';

  const ipLimit = 120;
  const userLimit = isAdmin ? 60 : 20;

  if (!redisCfg || !redisCfg.enabled) {
    return { allowed: true, remaining: userLimit, limit: userLimit, l2Cached: null, expireCmds: [] };
  }

  const ipKey = `edu:rl:ip:${ip}`;
  const userKey = rawUid ? `edu:rl:u:${rawUid}` : '';
  const cmds = [['INCR', ipKey]];
  let idxUser = -1;
  let idxCache = -1;
  let idxCd = -1;

  if (userKey) {
    idxUser = cmds.length;
    cmds.push(['INCR', userKey]);
  }
  if (cacheKey && !skipL2Get) {
    idxCache = cmds.length;
    cmds.push(['GET', cacheKey]);
  }
  const needCdSync = Date.now() - lastCdSyncAt > CD_SYNC_INTERVAL_MS;
  if (needCdSync) {
    idxCd = cmds.length;
    cmds.push(['HGETALL', 'edu:cd:map']);
    lastCdSyncAt = Date.now();
  }

  const pipeRes = await redisPipeline(redisCfg, cmds);
  if (!Array.isArray(pipeRes)) {
    return { allowed: true, remaining: userLimit, limit: userLimit, l2Cached: null, expireCmds: [] };
  }

  const expireCmds = [];
  const ipCount = Number((pipeRes[0] && pipeRes[0].result) || 0);
  if (ipCount === 1) expireCmds.push(['EXPIRE', ipKey, '60']);

  let uCount = 0;
  if (idxUser !== -1 && pipeRes[idxUser]) {
    uCount = Number(pipeRes[idxUser].result || 0);
    if (uCount === 1) expireCmds.push(['EXPIRE', userKey, '60']);
  }

  if (idxCd !== -1 && pipeRes[idxCd] && pipeRes[idxCd].result) {
    hydrateCooldownHash(pipeRes[idxCd].result);
  }

  if (ipCount > ipLimit) {
    if (expireCmds.length) await redisPipeline(redisCfg, expireCmds);
    return { allowed: false, remaining: 0, limit: ipLimit, scope: 'ip', l2Cached: null, expireCmds: [] };
  }
  if (userKey && uCount > userLimit) {
    if (expireCmds.length) await redisPipeline(redisCfg, expireCmds);
    return { allowed: false, remaining: 0, limit: userLimit, scope: 'user', l2Cached: null, expireCmds: [] };
  }

  let l2Cached = null;
  if (idxCache !== -1 && pipeRes[idxCache] && pipeRes[idxCache].result) {
    try {
      const parsed = JSON.parse(pipeRes[idxCache].result);
      if (parsed && parsed.text) l2Cached = parsed;
    } catch {}
  }

  const remaining = userKey ? Math.max(0, userLimit - uCount) : Math.max(0, ipLimit - ipCount);
  return { allowed: true, remaining, limit: userKey ? userLimit : ipLimit, l2Cached, expireCmds };
}

async function flushExitPipeline(redisCfg, { expireCmds, cacheWrite, statDeltas }) {
  if (!redisCfg || !redisCfg.enabled) return;
  const cmds = Array.isArray(expireCmds) ? expireCmds.slice() : [];

  if (cacheWrite && cacheWrite.key && cacheWrite.payload) {
    cmds.push(['SETEX', cacheWrite.key, String(cacheWrite.ttl), cacheWrite.payload]);
  }

  if (statDeltas && Object.keys(statDeltas).length > 0) {
    const dayKey = getTodayKey();
    for (const [field, delta] of Object.entries(statDeltas)) {
      if (delta) cmds.push(['HINCRBY', dayKey, field, String(delta)]);
    }
    cmds.push(['EXPIRE', dayKey, '172800', 'NX']); // Giữ số liệu 48h
  }

  if (cmds.length > 0) {
    await redisPipeline(redisCfg, cmds);
  }
}

// ============================================================================
// 4. COOLDOWN (0ms RAM + __BADKEY__ FIX) & HEADER-AWARE PREEMPTION
// ============================================================================
function cdKey(provider, model, keyIdx) {
  return `${provider}:${model}:k${keyIdx + 1}`;
}

function badKeySlot(provider, keyIdx) {
  return `${provider}:__BADKEY__:k${keyIdx + 1}`;
}

function isSlotCooledDownLocal(provider, model, keyIdx) {
  const now = Date.now();
  // Kiểm tra khóa hỏng (401/403) trước để chặn ngay trên mọi model
  const bk = badKeySlot(provider, keyIdx);
  const badItem = localCooldown.get(bk);
  if (badItem) {
    if (now < badItem.until) return badItem;
    localCooldown.delete(bk);
  }

  const k = cdKey(provider, model, keyIdx);
  const item = localCooldown.get(k);
  if (!item) return null;
  if (now >= item.until) {
    localCooldown.delete(k);
    return null;
  }
  return item;
}

function isProviderModelHealthyLocal(provider, model, pool) {
  const pCfg = pool && pool.providers && pool.providers[provider];
  if (!pCfg || !pCfg.enabled || !pCfg.keys.length) return false;
  for (let kIdx = 0; kIdx < pCfg.keys.length; kIdx++) {
    if (!isSlotCooledDownLocal(provider, model, kIdx)) return true;
  }
  return false;
}

function parseRetryAfterSec(rawHeader) {
  if (!rawHeader) return 0;
  const s = String(rawHeader).trim().toLowerCase();
  const num = parseFloat(s);
  if (!Number.isNaN(num) && num > 0) {
    if (s.endsWith('ms')) return Math.ceil(num / 1000);
    if (s.endsWith('m') && !s.endsWith('ms')) return Math.ceil(num * 60);
    return Math.ceil(num);
  }
  return 0;
}

function classifyFailure(status, errMsg, retryAfterSec) {
  const msg = String(errMsg || '').toLowerCase();
  if (status === 401 || status === 403) {
    return { reason: `AUTH_${status}`, sec: 1800, badKey: true };
  }
  if (status === 402) {
    return { reason: 'BILLING_402', sec: 3600, badKey: true };
  }
  if (status === 404 || (status === 400 && (msg.includes('api key') || msg.includes('invalid') || msg.includes('not found')))) {
    return { reason: `INVALID_${status}`, sec: 1800, badKey: msg.includes('api key') };
  }
  if (status === 429) {
    const isRpd =
      msg.includes('per day') ||
      msg.includes('perday') ||
      msg.includes('per_day') ||
      msg.includes('daily') ||
      msg.includes('rpd') ||
      msg.includes('limit: 20') ||
      msg.includes('limit: 500') ||
      msg.includes('tokens per day');
    if (isRpd) {
      const sec = Math.max(900, Math.min(1800, retryAfterSec || 900));
      return { reason: '429_RPD', sec, badKey: false };
    }
    const sec = retryAfterSec > 0 ? Math.min(180, Math.max(15, retryAfterSec)) : 35;
    return { reason: '429_RPM', sec, badKey: false };
  }
  if (status === 408 || msg.includes('timeout') || msg.includes('abort')) {
    return { reason: 'TIMEOUT', sec: 20, badKey: false };
  }
  if (status >= 500) {
    return { reason: `HTTP_${status}`, sec: 75, badKey: false };
  }
  return { reason: `ERR_${status || 0}`, sec: 45, badKey: false };
}

async function markSlotCooldown(redisCfg, provider, model, keyIdx, status, errMsg, retryAfterSec) {
  const info = classifyFailure(status, errMsg, retryAfterSec);
  const entry = {
    until: Date.now() + info.sec * 1000,
    reason: info.reason,
    code: status || 0,
    err: String(errMsg || '').replace(/\s+/g, ' ').trim().slice(0, 80),
  };
  const k = cdKey(provider, model, keyIdx);
  localCooldown.set(k, entry);

  const cmds = [];
  if (redisCfg && redisCfg.enabled) {
    cmds.push(['HSET', 'edu:cd:map', k, JSON.stringify(entry)]);
    cmds.push(['EXPIRE', 'edu:cd:map', '3600']);
  }

  if (info.badKey) {
    const bk = badKeySlot(provider, keyIdx);
    localCooldown.set(bk, entry);
    if (redisCfg && redisCfg.enabled) {
      cmds.push(['HSET', 'edu:cd:map', bk, JSON.stringify(entry)]);
    }
  }

  if (cmds.length) {
    await redisPipeline(redisCfg, cmds);
  }
  return info;
}

function maybePreemptRateLimit(headers, provider, model, keyIdx) {
  if (!headers) return;
  const remReq = headers.get('x-ratelimit-remaining-requests');
  const remTok = headers.get('x-ratelimit-remaining-tokens');
  const nearReq = remReq !== null && remReq !== '' && Number(remReq) <= 0;
  const nearTok = remTok !== null && remTok !== '' && Number(remTok) < 1500;
  if (nearReq || nearTok) {
    const resetSec = parseRetryAfterSec(
      headers.get('x-ratelimit-reset-requests') || headers.get('x-ratelimit-reset-tokens')
    );
    const sec = Math.min(60, Math.max(12, resetSec || 20));
    localCooldown.set(cdKey(provider, model, keyIdx), {
      until: Date.now() + sec * 1000,
      reason: 'PREEMPT_RL',
      code: 200,
    });
  }
}

function recordEwma(provider, model, ms) {
  const k = `${provider}:${model}`;
  const prev = ewmaLatency.get(k);
  const next = prev ? Math.round(prev * 0.7 + ms * 0.3) : Math.round(ms);
  ewmaLatency.set(k, next);
}

// ============================================================================
// 5. ADAPTIVE COGNITIVE ROUTER (Academic Precision Tiering + Fair Load Balance)
// ============================================================================
function detectLane(body) {
  const task = String(body.taskType || body.task || '').toLowerCase();
  const prompt = String(body.prompt || '');
  const sys = String(body.systemPrompt || body.systemInstruction || body.system || '');
  const combined = prompt + '\n' + sys;
  const hasImages = Array.isArray(body.images) && body.images.length > 0;

  if (hasImages || task === 'vision_ocr') return 'vision';
  if (body.council === true || task === 'council') return 'council';

  const isHardTag =
    combined.includes('[GEOM]') ||
    combined.includes('[CHAM]') ||
    combined.includes('[TRONGTAI]') ||
    combined.includes('[QA]') ||
    combined.includes('[SUA]') ||
    combined.includes('[PHUCKHAO]');

  if (task === 'deep_reasoning' || isHardTag) return 'priority';
  // Tách fast_json (SnoteBlindVerifier kiểm định đề thi) lên làn author dùng model lớn;
  // Làn reflex chỉ phục vụ tác vụ phản xạ nhẹ / Linh thú 3D (reflex, pet)
  if (task === 'reflex' || task === 'pet') return 'reflex';
  if (task === 'fast_json') return 'author';
  if (task === 'heavy_author' || combined.includes('[MINDMAP]') || prompt.length > 2600) return 'author';
  return 'author';
}

function estimateInputTokens(inp) {
  return Math.ceil(((inp.prompt || '').length + (inp.systemPrompt || '').length) / 3.2);
}

function rotatePrimaryWorkhorses(steps, pool, preferredProvider, advanceCounter) {
  if (!Array.isArray(steps) || steps.length <= 1) return steps;

  // Cho phép Admin chỉ định đích danh nhà cung cấp khi test thực nghiệm từ F12
  if (preferredProvider) {
    const picked = steps.filter((s) => s.provider === preferredProvider);
    const others = steps.filter((s) => s.provider !== preferredProvider);
    if (picked.length > 0) return picked.concat(others);
  }

  const tier1Healthy = [];
  const tier1Cooling = [];
  const rest = [];

  for (const s of steps) {
    if (s.tier === 1) {
      if (isProviderModelHealthyLocal(s.provider, s.model, pool)) tier1Healthy.push(s);
      else tier1Cooling.push(s);
    } else {
      rest.push(s);
    }
  }

  if (tier1Healthy.length <= 1) {
    return tier1Healthy.concat(tier1Cooling, rest);
  }

  const idx = advanceCounter ? laneRrCounter++ : laneRrCounter;
  const shift = idx % tier1Healthy.length;
  const rotated = tier1Healthy.slice(shift).concat(tier1Healthy.slice(0, shift));
  return rotated.concat(tier1Cooling, rest);
}

function buildRoutePlan(lane, pool, inp) {
  const estIn = inp ? estimateInputTokens(inp) : 0;
  const prefProv = inp ? inp.preferredProvider : '';
  const prefModel = inp ? inp.preferredModel : '';
  const isRealRequest = Boolean(inp);

  if (prefModel) {
    let targetProv = prefProv;
    if (!targetProv) {
      if (prefModel.startsWith('@cf/')) targetProv = 'cloudflare';
      else if (prefModel.startsWith('gemini-')) targetProv = 'gemini';
      else if (prefModel.startsWith('openai/')) targetProv = 'groq';
      else if (prefModel.startsWith('nvidia/') || prefModel.startsWith('deepseek-ai/')) targetProv = 'nvidia';
    }
    const pCfg = targetProv ? pool.providers[targetProv] : null;
    if (pCfg && pCfg.enabled) {
      return [{ provider: targetProv, model: prefModel, timeoutMs: 24000, maxKeys: 3, tier: 1 }];
    }
  }

  const plans = {
    // VISION: Độc quyền Gemini
    vision: [
      { provider: 'gemini', model: 'gemini-3-flash-preview', timeoutMs: 28000, maxKeys: 11 },
      { provider: 'gemini', model: 'gemini-4-hydrogen', timeoutMs: 28000, maxKeys: 5 },
      { provider: 'gemini', model: 'gemini-3.5-flash-lite', timeoutMs: 18000, maxKeys: 5 },
      { provider: 'gemini', model: 'gemini-3.1-flash-lite', timeoutMs: 18000, maxKeys: 5 },
    ],
    // PRIORITY: Hình học [GEOM], chấm tự luận [CHAM], Trọng tài [TRONGTAI], Giám khảo mù, deep_reasoning
    priority: [
      { provider: 'gemini', model: 'gemini-3-flash-preview', timeoutMs: 28000, maxKeys: 11 },
      { provider: 'gemini', model: 'gemini-4-hydrogen', timeoutMs: 28000, maxKeys: 11 },
      { provider: 'gemini', model: 'gemini-helium', timeoutMs: 30000, maxKeys: 11 },
      { provider: 'gemini', model: 'gemini-3.5-flash-lite', timeoutMs: 20000, maxKeys: 5 },
      { provider: 'gemini', model: 'gemini-3.1-flash-lite', timeoutMs: 20000, maxKeys: 5 },
      { provider: 'nvidia', model: 'deepseek-ai/deepseek-v4.1-flash', timeoutMs: 24000, maxKeys: 2 },
      { provider: 'cloudflare', model: '@cf/google/gemma-4-26b-a4b-it', timeoutMs: 26000, maxKeys: 2 },
      { provider: 'openrouter', model: 'openrouter/free', timeoutMs: 24000, maxKeys: 2 },
    ],
    // AUTHOR: Giảng bài sư phạm SGK, S-Note, [MINDMAP] & Kiểm định đề fast_json
    author: [
      { provider: 'gemini', model: 'gemini-3.5-flash-lite', timeoutMs: 18000, maxKeys: 4, tier: 1 },
      { provider: 'gemini', model: 'gemini-3.1-flash-lite', timeoutMs: 18000, maxKeys: 4, tier: 1 },
      { provider: 'nvidia', model: 'deepseek-ai/deepseek-v4.1-flash', timeoutMs: 22000, maxKeys: 2, tier: 2 },
      { provider: 'gemini', model: 'gemini-3-flash-preview', timeoutMs: 24000, maxKeys: 3, tier: 2 },
      { provider: 'cloudflare', model: '@cf/google/gemma-4-26b-a4b-it', timeoutMs: 24000, maxKeys: 2, tier: 2 },
      { provider: 'cloudflare', model: '@cf/qwen/qwen3.8-27b', timeoutMs: 24000, maxKeys: 2, tier: 2 },
      { provider: 'openrouter', model: 'openrouter/free', timeoutMs: 22000, maxKeys: 2, tier: 3 },
      { provider: 'gemini', model: 'gemini-4-hydrogen', timeoutMs: 24000, maxKeys: 3, tier: 3 },
      { provider: 'groq', model: 'openai/gpt-oss-120b', timeoutMs: 16000, maxKeys: 2, tier: 3, maxInTokens: 2800 },
    ],
    // REFLEX: Phản xạ giao diện & Linh thú 3D (< 0.8s) — Cloudflare & Groq 20B gánh 100% tuyến đầu
    reflex: [
      { provider: 'cloudflare', model: '@cf/meta/llama-3.1-8b-instruct-fast', timeoutMs: 12000, maxKeys: 2, tier: 1 },
      { provider: 'groq', model: 'openai/gpt-oss-20b', timeoutMs: 12000, maxKeys: 3, tier: 1, maxInTokens: 4200 },
      { provider: 'cloudflare', model: '@cf/aisingapore/gemma-sea-lion-v4-27b-it', timeoutMs: 14000, maxKeys: 2, tier: 2 },
      { provider: 'gemini', model: 'gemini-3.5-flash-lite', timeoutMs: 12000, maxKeys: 4, tier: 2 },
      { provider: 'cerebras', model: 'qwen-3.8-27b', timeoutMs: 12000, maxKeys: 2, tier: 2 },
      { provider: 'gemini', model: 'gemini-3.1-flash-lite', timeoutMs: 12000, maxKeys: 4, tier: 3 },
      { provider: 'gemini', model: 'gemini-3-flash-preview', timeoutMs: 20000, maxKeys: 2, tier: 3 },
    ],
  };

  let base = (plans[lane] || plans.author).filter((step) => {
    const p = pool.providers[step.provider];
    if (!p || !p.enabled) return false;
    if (inp && step.maxInTokens && estIn > step.maxInTokens && prefProv !== step.provider) return false;
    return true;
  });

  if (lane === 'author' || lane === 'reflex' || prefProv) {
    base = rotatePrimaryWorkhorses(base, pool, prefProv, isRealRequest);
  }
  return base;
}

// ============================================================================
// 6. PAYLOAD NORMALIZATION & PROVIDER-AWARE UPSTREAM CALLERS
// ============================================================================
function normalizeInputs(body) {
  const systemPrompt = String(body.systemPrompt || body.systemInstruction || body.system || '').trim();
  let prompt = String(body.prompt || '').trim();

  if (!prompt && Array.isArray(body.messages)) {
    prompt = body.messages.map((m) => `${m.role || 'user'}: ${m.content || ''}`).join('\n');
  }

  const images = [];
  if (Array.isArray(body.images)) {
    for (const img of body.images) {
      if (!img) continue;
      if (typeof img === 'string') {
        const m = img.match(/^data:(image\/[a-zA-Z0-9.+-]+);base64,(.+)$/);
        if (m) images.push({ mimeType: m[1], data: m[2] });
        else images.push({ mimeType: 'image/jpeg', data: img });
      } else if (img.data) {
        images.push({ mimeType: img.mimeType || 'image/jpeg', data: img.data });
      }
    }
  }

  const lane = detectLane({ ...body, prompt, systemPrompt, images });
  const rawMax = Number(body.maxOutputTokens || body.maxTokens || 0);
  const floorTokens =
    lane === 'priority' ? 8192 : lane === 'vision' || lane === 'author' ? 6144 : 2400;
  const maxOutputTokens =
    rawMax > 0
      ? Math.max(rawMax, lane === 'priority' || lane === 'vision' || lane === 'author' ? floorTokens : rawMax)
      : floorTokens;

  const temperature =
    typeof body.temperature === 'number' && !Number.isNaN(body.temperature)
      ? body.temperature
      : lane === 'priority' || lane === 'vision'
      ? 0.2
      : 0.25;

  const jsonMode =
    body.jsonMode === true ||
    body.responseMimeType === 'application/json' ||
    String(body.taskType || '').toLowerCase() === 'fast_json';

  const rawPrefProv = String(body.preferredProvider || '').trim().toLowerCase();
  const preferredProvider = ['gemini', 'groq', 'cloudflare', 'nvidia', 'openrouter', 'cerebras'].includes(rawPrefProv)
    ? rawPrefProv
    : '';
  const preferredModel = String(body.preferredModel || '')
    .trim()
    .replace(/[^a-zA-Z0-9._:@/-]/g, '')
    .slice(0, 120);

  return {
    prompt,
    systemPrompt,
    images,
    lane,
    maxOutputTokens,
    temperature,
    jsonMode,
    preferredProvider,
    preferredModel,
    cacheKeyHint: String(body.cacheKeyHint || '').trim().slice(0, 120),
    stream: Boolean(body.stream),
    noCache: Boolean(body.noCache || body.bypassCache || preferredProvider || preferredModel),
    council: Boolean(body.council || String(body.taskType || '').toLowerCase() === 'council'),
  };
}

function buildGeminiBody(inp, model) {
  const parts = [];
  for (const img of inp.images) {
    parts.push({ inline_data: { mime_type: img.mimeType, data: img.data } });
  }
  parts.push({ text: inp.prompt });

  const isGemini3Flash = String(model || '').includes('gemini-3-flash');
  const isGeom = (inp.prompt + '\n' + inp.systemPrompt).includes('[GEOM]');
  const safeTemp = isGemini3Flash && inp.temperature < 0.2 ? 0.2 : inp.temperature;

  const genConfig = {
    temperature: safeTemp,
    maxOutputTokens: inp.maxOutputTokens,
  };
  if (inp.jsonMode) genConfig.responseMimeType = 'application/json';
  if (isGemini3Flash && isGeom) {
    genConfig.thinkingConfig = { thinkingBudget: 2048 };
  }

  const payload = {
    contents: [{ role: 'user', parts }],
    generationConfig: genConfig,
  };
  if (inp.systemPrompt) {
    payload.systemInstruction = { parts: [{ text: inp.systemPrompt }] };
  }
  return payload;
}

function resolveProviderMaxTokens(provider, inp) {
  const estIn = estimateInputTokens(inp);
  if (provider === 'groq') {
    // Khóa an toàn dưới trần 8.000 TPM của Groq Free Tier
    const safeRoom = Math.max(512, 7400 - estIn);
    return Math.min(inp.maxOutputTokens, safeRoom, 3600);
  }
  if (provider === 'cloudflare') {
    return Math.min(inp.maxOutputTokens, 3072);
  }
  if (provider === 'nvidia') {
    return Math.min(inp.maxOutputTokens, 6144);
  }
  return inp.maxOutputTokens;
}

function buildOpenAIHeaders(provider, apiKey) {
  const headers = {
    'Content-Type': 'application/json',
    Authorization: `Bearer ${apiKey}`,
  };
  if (provider === 'openrouter') {
    headers['HTTP-Referer'] = 'https://edtech.ducmp89.workers.dev';
    headers['X-Title'] = 'EduMaster AI OS';
  }
  return headers;
}

function buildOpenAIBody(provider, inp, model, stream) {
  const messages = [];
  let sysText = inp.systemPrompt || '';
  const useJsonObj = Boolean(inp.jsonMode && provider !== 'cloudflare');

  // API OpenAI/Groq bắt buộc prompt hoặc system phải có chữ "json" khi bật json_object
  if (useJsonObj && !/json/i.test(sysText + ' ' + inp.prompt)) {
    sysText = sysText ? `${sysText}\nReturn valid JSON.` : 'Return valid JSON.';
  }

  if (sysText) messages.push({ role: 'system', content: sysText });
  messages.push({ role: 'user', content: inp.prompt });

  const payload = {
    model,
    messages,
    temperature: inp.temperature,
    max_tokens: resolveProviderMaxTokens(provider, inp),
    stream: Boolean(stream),
  };
  if (useJsonObj) {
    payload.response_format = { type: 'json_object' };
  }
  // Ngăn dòng gpt-oss trên Groq đốt hết quỹ max_tokens vào chuỗi suy nghĩ ngầm ở làn author/reflex
  if (provider === 'groq' && /^openai\/gpt-oss-/i.test(String(model || '')) && inp.lane === 'reflex') {
    payload.reasoning_effort = 'low';
  }
  return payload;
}

async function callUpstreamJson(provider, model, apiKey, keyIdx, inp, timeoutMs, pool) {
  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), timeoutMs);
  const t0 = Date.now();

  try {
    let res;
    if (provider === 'gemini') {
      const url = `https://generativelanguage.googleapis.com/v1beta/models/${encodeURIComponent(model)}:generateContent?key=${encodeURIComponent(apiKey)}`;
      res = await fetch(url, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(buildGeminiBody(inp, model)),
        signal: ctrl.signal,
      });
    } else {
      const url = pool.providers[provider].url;
      res = await fetch(url, {
        method: 'POST',
        headers: buildOpenAIHeaders(provider, apiKey),
        body: JSON.stringify(buildOpenAIBody(provider, inp, model, false)),
        signal: ctrl.signal,
      });
    }

    const rawText = await res.text();
    if (!res.ok) {
      const retryAfterSec = parseRetryAfterSec(
        res.headers.get('retry-after') || res.headers.get('x-ratelimit-reset-requests')
      );
      return { ok: false, status: res.status, error: rawText.slice(0, 1200), retryAfterSec };
    }

    maybePreemptRateLimit(res.headers, provider, model, keyIdx);

    const data = JSON.parse(rawText);
    let text = '';
    let finishReason = 'STOP';

    if (provider === 'gemini') {
      const cand = data.candidates && data.candidates[0];
      finishReason = (cand && cand.finishReason) || 'STOP';
      if (cand && cand.content && Array.isArray(cand.content.parts)) {
        text = cand.content.parts
          .filter((p) => p && !p.thought)
          .map((p) => p.text || '')
          .join('');
      }
    } else {
      const choice = data.choices && data.choices[0];
      finishReason = (choice && choice.finish_reason) || 'stop';
      text = (choice && choice.message && choice.message.content) || '';
    }

    if (!text.trim()) {
      return { ok: false, status: 502, error: 'EMPTY_RESPONSE', retryAfterSec: 0 };
    }

    const latencyMs = Date.now() - t0;
    recordEwma(provider, model, latencyMs);
    const truncated = /max_tokens|length|recitation|safety|content_filter|other/i.test(String(finishReason));

    return { ok: true, text, finishReason, truncated, latencyMs };
  } catch (err) {
    const isAbort = err && err.name === 'AbortError';
    return {
      ok: false,
      status: isAbort ? 408 : 500,
      error: isAbort ? 'TIMEOUT' : String(err.message || err),
      retryAfterSec: 0,
    };
  } finally {
    clearTimeout(timer);
  }
}

async function callUpstreamStream(provider, model, apiKey, keyIdx, inp, timeoutMs, pool, onChunk) {
  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), timeoutMs);
  let idleTimer = null;
  const t0 = Date.now();
  let emittedAny = false;
  let fullText = '';
  let finishReason = 'STOP';

  try {
    let res;
    if (provider === 'gemini') {
      const url = `https://generativelanguage.googleapis.com/v1beta/models/${encodeURIComponent(model)}:streamGenerateContent?alt=sse&key=${encodeURIComponent(apiKey)}`;
      res = await fetch(url, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(buildGeminiBody(inp, model)),
        signal: ctrl.signal,
      });
    } else {
      const url = pool.providers[provider].url;
      res = await fetch(url, {
        method: 'POST',
        headers: buildOpenAIHeaders(provider, apiKey),
        body: JSON.stringify(buildOpenAIBody(provider, inp, model, true)),
        signal: ctrl.signal,
      });
    }

    if (!res.ok) {
      const errBody = await res.text();
      const retryAfterSec = parseRetryAfterSec(
        res.headers.get('retry-after') || res.headers.get('x-ratelimit-reset-requests')
      );
      return { ok: false, emittedAny: false, status: res.status, error: errBody.slice(0, 1200), retryAfterSec };
    }

    clearTimeout(timer);
    maybePreemptRateLimit(res.headers, provider, model, keyIdx);

    const idleLimitMs = Math.max(38000, timeoutMs);
    const resetIdle = () => {
      if (idleTimer) clearTimeout(idleTimer);
      idleTimer = setTimeout(() => ctrl.abort(), idleLimitMs);
    };
    resetIdle();

    const reader = res.body.getReader();
    const decoder = new TextDecoder();
    let buffer = '';

    const processLine = (rawLine) => {
      const line = rawLine.trim();
      if (!line.startsWith('data:')) return;
      const payloadStr = line.slice(5).trim();
      if (!payloadStr || payloadStr === '[DONE]') return;

      try {
        const obj = JSON.parse(payloadStr);
        let delta = '';
        if (provider === 'gemini') {
          const cand = obj.candidates && obj.candidates[0];
          if (cand && cand.finishReason) finishReason = cand.finishReason;
          if (cand && cand.content && Array.isArray(cand.content.parts)) {
            delta = cand.content.parts
              .filter((p) => p && !p.thought)
              .map((p) => p.text || '')
              .join('');
          }
        } else {
          const choice = obj.choices && obj.choices[0];
          if (choice && choice.finish_reason) finishReason = choice.finish_reason;
          delta = (choice && choice.delta && choice.delta.content) || '';
        }

        if (delta) {
          emittedAny = true;
          fullText += delta;
          onChunk(delta);
        }
      } catch {}
    };

    while (true) {
      const { value, done } = await reader.read();
      if (done) break;
      resetIdle();
      buffer += decoder.decode(value, { stream: true });

      const lines = buffer.split('\n');
      buffer = lines.pop() || '';

      for (const rawLine of lines) {
        processLine(rawLine);
      }
    }

    buffer += decoder.decode();
    if (buffer.trim()) {
      for (const rawLine of buffer.split('\n')) {
        processLine(rawLine);
      }
    }

    if (!emittedAny) {
      return { ok: false, emittedAny: false, status: 502, error: 'EMPTY_STREAM', retryAfterSec: 0 };
    }

    const latencyMs = Date.now() - t0;
    recordEwma(provider, model, latencyMs);
    const truncated = /max_tokens|length|recitation|safety|content_filter|other/i.test(String(finishReason));

    return { ok: true, emittedAny: true, text: fullText, finishReason, truncated, latencyMs };
  } catch (err) {
    const isAbort = err && err.name === 'AbortError';
    return {
      ok: false,
      emittedAny,
      status: isAbort ? 408 : 500,
      error: isAbort ? 'TIMEOUT' : String(err.message || err),
      retryAfterSec: 0,
    };
  } finally {
    clearTimeout(timer);
    if (idleTimer) clearTimeout(idleTimer);
  }
}

// ============================================================================
// 7. CORE EXECUTION ENGINE (L1+L2 Cache + Singleflight + Truncation Guard + Council)
// ============================================================================
function isPersonalizedPrompt(inp) {
  if (inp.cacheKeyHint) return false;
  const combined = inp.prompt + '\n' + inp.systemPrompt;
  return (
    combined.includes('[CÁC BƯỚC ĐÃ CHỐT') ||
    combined.includes('LỊCH SỬ GẦN NHẤT') ||
    combined.includes('HANH_DONG_HS') ||
    combined.includes('HỒ SƠ ĐIỂM YẾU') ||
    combined.includes('Lịch sử hội thoại') ||
    combined.includes('Em vừa viết nháp') ||
    combined.includes('Đáp án học sinh')
  );
}

function canCacheRequest(inp) {
  const combined = inp.prompt + '\n' + inp.systemPrompt;
  const isVisualGen = combined.includes('[GEOM]') || combined.includes('[MINDMAP]');
  return (
    !inp.noCache &&
    !inp.council &&
    !isVisualGen &&
    !isPersonalizedPrompt(inp) &&
    inp.images.length === 0 &&
    inp.temperature <= 0.45 &&
    inp.prompt.length >= 12
  );
}

function resolveCacheTtl(inp) {
  if (inp.cacheKeyHint) return 604800; // 7 ngày cho tri thức SGK chuẩn hóa
  if (inp.lane === 'author') return 86400; // 24 giờ
  return 21600; // 6 giờ
}

async function computeCacheKey(inp) {
  if (inp.cacheKeyHint) {
    const sigHint = `hint|${inp.lane}|${inp.jsonMode ? '1' : '0'}|${inp.cacheKeyHint}`;
    return `edu:cache:v53:${await sha256Hex(sigHint)}`;
  }
  let normPrompt = inp.prompt.normalize('NFC').replace(/\s+/g, ' ').trim();
  if (normPrompt.length < 400) {
    normPrompt = normPrompt.toLowerCase().replace(/[?!.…]+$/g, '').trim();
  }
  const normSys = inp.systemPrompt.normalize('NFC').replace(/\s+/g, ' ').trim();
  const sig = `${inp.lane}|${inp.jsonMode ? '1' : '0'}|${normSys}|${normPrompt}`;
  return `edu:cache:v53:${await sha256Hex(sig)}`;
}

async function executeRouteJson(inp, pool, customPlan) {
  const plan = customPlan || buildRoutePlan(inp.lane === 'council' ? 'priority' : inp.lane, pool, inp);
  const trace = [];
  let cdSkipped = 0;
  let bestTruncatedFallback = null;

  for (const step of plan) {
    const pCfg = pool.providers[step.provider];
    if (!pCfg || !pCfg.enabled) continue;

    const totalKeys = pCfg.keys.length;
    const maxTry = Math.min(totalKeys, step.maxKeys || 4);
    const startOffset = (Math.floor(Math.random() * totalKeys) + (rrCounter++)) % totalKeys;
    const isHeavyJson = inp.lane === 'priority' || inp.lane === 'council' || (inp.maxOutputTokens && inp.maxOutputTokens >= 4096);
    const isTopReasoning = step.provider === 'gemini' && (step.model === 'gemini-3-flash-preview' || step.model === 'gemini-4-hydrogen' || step.model === 'gemini-helium');
    const effectiveTimeout = (isHeavyJson && isTopReasoning)
      ? Math.max(step.timeoutMs, 52000)
      : (isHeavyJson ? Math.max(step.timeoutMs, 35000) : step.timeoutMs);

    let tried = 0;
    let model503Count = 0;
    let truncatedOnThisModel = false;

    for (let i = 0; i < totalKeys && tried < maxTry; i++) {
      const kIdx = (startOffset + i) % totalKeys;
      const cd = isSlotCooledDownLocal(step.provider, step.model, kIdx);
      if (cd) {
        cdSkipped++;
        continue;
      }

      tried++;
      const res = await callUpstreamJson(step.provider, step.model, pCfg.keys[kIdx], kIdx, inp, effectiveTimeout, pool);
      if (res.ok) {
        // KHIÊN CHỐNG CỤT CÂU (Truncation Guard): nếu chạm trần max_tokens, giữ làm bản dự phòng
        // và tự nhảy sang model/provider kế tiếp có trần token rộng hơn (trừ khi Admin khóa cứng preferredProvider)
        if (res.truncated && !inp.preferredProvider && !inp.preferredModel) {
          trace.push(`TRUNCATED_RETRY:${step.provider}:${step.model}:k${kIdx + 1}:${res.text.length}ch`);
          if (!bestTruncatedFallback || res.text.length > bestTruncatedFallback.res.text.length) {
            bestTruncatedFallback = { res, step, kIdx };
          }
          truncatedOnThisModel = true;
          break; // Nhảy sang step (model/provider) tiếp theo thay vì thử key khác của cùng model đó
        }

        localStats.byProvider[step.provider] = (localStats.byProvider[step.provider] || 0) + 1;
        if (cdSkipped > 0) trace.push(`COOLDOWN_SKIP:${cdSkipped}`);
        trace.push(`OK:${step.provider}:${step.model}:k${kIdx + 1}:${res.latencyMs}ms`);
        return {
          ok: true,
          text: res.text,
          model: step.model,
          provider: step.provider,
          channel: CHANNEL,
          lane: inp.lane,
          cached: false,
          truncated: res.truncated,
          finishReason: res.finishReason,
          latencyMs: res.latencyMs,
          trace,
        };
      }

      const failInfo = await markSlotCooldown(
        pool.redis,
        step.provider,
        step.model,
        kIdx,
        res.status,
        res.error,
        res.retryAfterSec
      );
      trace.push(`FAIL:${step.provider}:${step.model}:k${kIdx + 1}:${failInfo.reason}`);
      if (failInfo.reason === 'HTTP_503' || res.status === 503) {
        model503Count++;
        if (model503Count >= 2) break;
      }
      if (failInfo.reason === 'TIMEOUT') break;
    }

    if (truncatedOnThisModel) continue;
  }

  // Nếu mọi ứng viên sau đều lỗi nhưng đã thu được 1 bản truncated trước đó -> trả bản dài nhất thay vì báo lỗi
  if (bestTruncatedFallback) {
    const { res, step, kIdx } = bestTruncatedFallback;
    localStats.byProvider[step.provider] = (localStats.byProvider[step.provider] || 0) + 1;
    if (cdSkipped > 0) trace.push(`COOLDOWN_SKIP:${cdSkipped}`);
    trace.push(`FALLBACK_TRUNCATED:${step.provider}:${step.model}:k${kIdx + 1}`);
    return {
      ok: true,
      text: res.text,
      model: step.model,
      provider: step.provider,
      channel: CHANNEL,
      lane: inp.lane,
      cached: false,
      truncated: true,
      finishReason: res.finishReason,
      latencyMs: res.latencyMs,
      trace,
    };
  }

  localStats.errors++;
  if (cdSkipped > 0) trace.push(`COOLDOWN_SKIP:${cdSkipped}`);
  return {
    ok: false,
    error: 'ALL_PROVIDERS_EXHAUSTED',
    channel: CHANNEL,
    lane: inp.lane,
    trace,
  };
}

async function executeCouncil(inp, pool) {
  const primaryPlan = [
    { provider: 'gemini', model: 'gemini-3-flash-preview', timeoutMs: 24000, maxKeys: 3 },
    { provider: 'gemini', model: 'gemini-3.5-flash-lite', timeoutMs: 16000, maxKeys: 3 },
  ].filter((s) => pool.providers[s.provider]?.enabled);

  const secondaryPlan = [
    { provider: 'nvidia', model: 'deepseek-ai/deepseek-v4.1-flash', timeoutMs: 22000, maxKeys: 2 },
    { provider: 'cloudflare', model: '@cf/google/gemma-4-26b-a4b-it', timeoutMs: 24000, maxKeys: 2 },
    { provider: 'openrouter', model: 'openrouter/free', timeoutMs: 22000, maxKeys: 2 },
  ].filter((s) => pool.providers[s.provider]?.enabled);

  const [pRes, sRes] = await Promise.all([
    executeRouteJson(inp, pool, primaryPlan),
    executeRouteJson(inp, pool, secondaryPlan),
  ]);

  if (!pRes.ok && !sRes.ok) {
    return {
      ok: false,
      error: 'COUNCIL_EXHAUSTED',
      channel: CHANNEL,
      lane: 'council',
      trace: [...pRes.trace, ...sRes.trace],
    };
  }

  const winner = pRes.ok ? pRes : sRes;
  return {
    ...winner,
    lane: 'council',
    council: {
      crossModel: Boolean(pRes.ok && sRes.ok && pRes.provider !== sRes.provider),
      primary: pRes.ok ? { provider: pRes.provider, model: pRes.model, text: pRes.text } : null,
      secondary: sRes.ok ? { provider: sRes.provider, model: sRes.model, text: sRes.text } : null,
    },
  };
}

// ============================================================================
// 8. TELEMETRY ENDPOINT (GET /api/ai) — Compatible with Admin AI Ops Dashboard
// ============================================================================
async function handleGetHealth(pool, corsHeaders) {
  const now = Date.now();
  let redisPing = 'disabled';
  let dailyStats = null;

  if (pool.redis.enabled) {
    const res = await redisPipeline(pool.redis, [
      ['PING'],
      ['HGETALL', getTodayKey()],
      ['HGETALL', 'edu:cd:map'],
    ]);
    if (Array.isArray(res)) {
      redisPing = res[0] && res[0].result === 'PONG' ? 'connected' : 'unreachable';
      if (res[1] && Array.isArray(res[1].result) && res[1].result.length > 0) {
        dailyStats = {};
        for (let i = 0; i + 1 < res[1].result.length; i += 2) {
          dailyStats[res[1].result[i]] = Number(res[1].result[i + 1] || 0);
        }
      }
      if (res[2] && Array.isArray(res[2].result)) {
        hydrateCooldownHash(res[2].result);
        lastCdSyncAt = now;
      }
    } else {
      redisPing = 'unreachable';
    }
  }

  const activeCooldowns = [];
  const badKeys = [];
  for (const [k, v] of localCooldown.entries()) {
    if (v.until <= now) {
      localCooldown.delete(k);
      continue;
    }
    const remSec = Math.ceil((v.until - now) / 1000);
    if (k.includes(':__BADKEY__:')) {
      badKeys.push({ key: k.replace(':__BADKEY__:', ':'), reason: v.reason, remSec });
    } else {
      activeCooldowns.push({ slot: k, reason: v.reason, remSec, err: v.err || '' });
    }
  }

  // Gộp thống kê ngày từ Redis (bền vững qua cold-start) với RAM isolate
  const totalReq = Math.max(localStats.requests, (dailyStats && dailyStats.requests) || 0);
  const totalCache = Math.max(localStats.cacheHits + localStats.l1Hits, (dailyStats && dailyStats.cacheHits) || 0);
  const totalSf = Math.max(localStats.singleflightHits, (dailyStats && dailyStats.singleflightHits) || 0);
  const totalRl = Math.max(localStats.rateLimited, (dailyStats && dailyStats.rateLimited) || 0);
  const totalErr = Math.max(localStats.errors, (dailyStats && dailyStats.errors) || 0);

  const byProvider = { ...localStats.byProvider };
  if (dailyStats) {
    for (const [k, v] of Object.entries(dailyStats)) {
      if (k.startsWith('p:')) {
        const pName = k.slice(2);
        byProvider[pName] = Math.max(byProvider[pName] || 0, v);
      }
    }
  }

  const savedCalls = totalCache + totalSf;
  const cacheHitRatePct = totalReq > 0 ? Math.round((savedCalls / totalReq) * 100) : 0;

  const payload = {
    ok: true,
    version: VERSION,
    channel: CHANNEL,
    region: 'sin1',
    redis: redisPing,
    security: {
      originGuard: true,
      strictOrigin: String(process.env.STRICT_ORIGIN || '').trim() === '1',
      rateLimit: pool.redis.enabled ? 'active (20/min user | 120/min IP)' : 'bypassed (no redis)',
    },
    providers: {
      gemini: { enabled: pool.providers.gemini.enabled, keyCount: pool.providers.gemini.keys.length },
      nvidia: { enabled: pool.providers.nvidia.enabled, keyCount: pool.providers.nvidia.keys.length },
      groq: { enabled: pool.providers.groq.enabled, keyCount: pool.providers.groq.keys.length },
      cloudflare: { enabled: pool.providers.cloudflare.enabled, keyCount: pool.providers.cloudflare.keys.length },
      openrouter: { enabled: pool.providers.openrouter.enabled, keyCount: pool.providers.openrouter.keys.length },
      cerebras: { enabled: pool.providers.cerebras.enabled, keyCount: pool.providers.cerebras.keys.length },
    },
    lanes: {
      vision: buildRoutePlan('vision', pool).map((s) => `${s.provider}:${s.model}`),
      priority: buildRoutePlan('priority', pool).map((s) => `${s.provider}:${s.model}`),
      author: buildRoutePlan('author', pool).map((s) => `${s.provider}:${s.model}`),
      reflex: buildRoutePlan('reflex', pool).map((s) => `${s.provider}:${s.model}`),
    },
    poolHealth: {
      badKeys,
      l1CacheSize: l1Cache.size,
      activeCooldownCount: activeCooldowns.length,
      activeCooldowns: activeCooldowns.slice(0, 15),
      ewmaMs: Object.fromEntries(ewmaLatency.entries()),
    },
    stats: {
      startedAt: localStats.startedAt,
      requests: totalReq,
      l1Hits: localStats.l1Hits,
      cacheHits: totalCache,
      singleflightHits: totalSf,
      rateLimited: totalRl,
      blockedOrigins: localStats.blockedOrigins,
      errors: totalErr,
      byProvider,
      cacheHitRatePct,
      persistentDaily: Boolean(dailyStats),
    },
  };

  return new Response(JSON.stringify(payload, null, 2), {
    status: 200,
    headers: { ...corsHeaders, 'Content-Type': 'application/json; charset=utf-8', 'X-Edu-Gateway': VERSION },
  });
}

// ============================================================================
// 9. MAIN EDGE HANDLER
// ============================================================================
export default async function handler(req) {
  const origin = req.headers.get('origin') || '';
  const corsHeaders = buildCorsHeaders(origin);

  if (req.method === 'OPTIONS') {
    return new Response(null, { status: 204, headers: corsHeaders });
  }

  const pool = getPoolConfig();

  if (req.method === 'GET') {
    return handleGetHealth(pool, corsHeaders);
  }

  if (req.method !== 'POST') {
    return new Response(JSON.stringify({ ok: false, error: 'METHOD_NOT_ALLOWED' }), {
      status: 405,
      headers: { ...corsHeaders, 'Content-Type': 'application/json; charset=utf-8' },
    });
  }

  if (!isOriginAllowed(req)) {
    localStats.blockedOrigins++;
    return new Response(JSON.stringify({ ok: false, error: 'ORIGIN_NOT_ALLOWED' }), {
      status: 403,
      headers: { ...corsHeaders, 'Content-Type': 'application/json; charset=utf-8' },
    });
  }

  let body;
  try {
    body = await req.json();
  } catch {
    return new Response(JSON.stringify({ ok: false, error: 'INVALID_JSON' }), {
      status: 400,
      headers: { ...corsHeaders, 'Content-Type': 'application/json; charset=utf-8' },
    });
  }

  const inp = normalizeInputs(body);
  if (!inp.prompt) {
    return new Response(JSON.stringify({ ok: false, error: 'MISSING_PROMPT' }), {
      status: 400,
      headers: { ...corsHeaders, 'Content-Type': 'application/json; charset=utf-8' },
    });
  }

  // Tính cacheKey trước để gộp L2 GET vào chung 1 Redis Pipeline với Rate Limit
  const cacheable = canCacheRequest(inp);
  const cacheKey = cacheable ? await computeCacheKey(inp) : null;
  const l1Hit = cacheKey ? l1Get(cacheKey) : null;

  const entry = await runEntryPipeline(req, body, pool.redis, cacheKey, Boolean(l1Hit));
  if (!entry.allowed) {
    localStats.rateLimited++;
    await flushExitPipeline(pool.redis, { statDeltas: { rateLimited: 1 } });
    return new Response(
      JSON.stringify({
        ok: false,
        error: 'RATE_LIMIT_EXCEEDED',
        message: 'Bạn đang gửi yêu cầu quá nhanh, vui lòng chờ 1 phút rồi thử lại!',
        scope: entry.scope,
      }),
      {
        status: 429,
        headers: {
          ...corsHeaders,
          'Content-Type': 'application/json; charset=utf-8',
          'Retry-After': '60',
          'X-Edu-RateLimit-Remaining': '0',
        },
      }
    );
  }

  localStats.requests++;
  const cachedHit = l1Hit || entry.l2Cached;
  if (!l1Hit && entry.l2Cached && cacheKey) {
    l1Set(cacheKey, entry.l2Cached);
  }

  const encoder = new TextEncoder();
  const isCacheTrusted = (lane, provider, model) => {
    if (lane === 'reflex') return true;
    if (lane === 'priority' || lane === 'council') {
      return provider === 'gemini' && (model === 'gemini-3-flash-preview' || model === 'gemini-4-hydrogen' || model === 'gemini-helium');
    }
    if (provider === 'gemini') return true;
    if (provider === 'cloudflare' && model === '@cf/google/gemma-4-26b-a4b-it') return true;
    return false;
  };

  // BRANCH A: Instant SSE (stream: true)
  if (inp.stream) {
    const stream = new ReadableStream({
      async start(controller) {
        const send = (str) => {
          try { controller.enqueue(encoder.encode(str)); } catch {}
        };

        send(`: connected ${VERSION}\n\n`);
        const pingTimer = setInterval(() => send(': ping\n\n'), 4000);

        try {
          if (cachedHit) {
            const isL1 = Boolean(l1Hit);
            if (isL1) localStats.l1Hits++;
            else localStats.cacheHits++;
            send(`data: ${JSON.stringify({ text: cachedHit.text, model: cachedHit.model, provider: 'cache', cached: true })}\n\n`);
            send(
              `data: ${JSON.stringify({
                done: true,
                model: cachedHit.model,
                provider: 'cache',
                channel: CHANNEL,
                lane: isL1 ? 'l1-cache' : 'l2-cache',
                cached: true,
                truncated: false,
              })}\n\n`
            );
            send('data: [DONE]\n\n');
            await flushExitPipeline(pool.redis, {
              expireCmds: entry.expireCmds,
              statDeltas: { requests: 1, cacheHits: 1 },
            });
            return;
          }

          const plan = buildRoutePlan(inp.lane === 'council' ? 'priority' : inp.lane, pool, inp);
          const trace = [];
          let cdSkipped = 0;
          let succeeded = false;
          let winProvider = '';
          let winModel = '';
          let cacheWrite = null;

          for (const step of plan) {
            const pCfg = pool.providers[step.provider];
            if (!pCfg || !pCfg.enabled) continue;

            const totalKeys = pCfg.keys.length;
            const maxTry = Math.min(totalKeys, step.maxKeys || 4);
            const startOffset = (Math.floor(Math.random() * totalKeys) + (rrCounter++)) % totalKeys;
            const isHeavySse =
              inp.lane === 'priority' ||
              inp.lane === 'council' ||
              (inp.maxOutputTokens && inp.maxOutputTokens >= 4096) ||
              inp.prompt.length >= 2500;
            const isTopReasoning =
              step.provider === 'gemini' &&
              (step.model === 'gemini-3-flash-preview' || step.model === 'gemini-4-hydrogen' || step.model === 'gemini-helium');
            const effectiveTimeout = (isHeavySse && isTopReasoning)
              ? Math.max(step.timeoutMs, 52000)
              : (isHeavySse ? Math.max(step.timeoutMs, 35000) : step.timeoutMs);

            let tried = 0;
            let model503Count = 0;
            for (let i = 0; i < totalKeys && tried < maxTry; i++) {
              const kIdx = (startOffset + i) % totalKeys;
              if (isSlotCooledDownLocal(step.provider, step.model, kIdx)) {
                cdSkipped++;
                continue;
              }

              tried++;
              const res = await callUpstreamStream(
                step.provider,
                step.model,
                pCfg.keys[kIdx],
                kIdx,
                inp,
                effectiveTimeout,
                pool,
                (delta) => send(`data: ${JSON.stringify({ text: delta })}\n\n`)
              );

              if (res.ok) {
                succeeded = true;
                winProvider = step.provider;
                winModel = step.model;
                localStats.byProvider[step.provider] = (localStats.byProvider[step.provider] || 0) + 1;

                if (!res.truncated && cacheKey && isCacheTrusted(inp.lane, step.provider, step.model)) {
                  const cacheObj = { text: res.text, model: step.model, provider: step.provider, savedAt: Date.now() };
                  l1Set(cacheKey, cacheObj);
                  cacheWrite = { key: cacheKey, ttl: resolveCacheTtl(inp), payload: JSON.stringify(cacheObj) };
                }

                if (cdSkipped > 0) trace.push(`COOLDOWN_SKIP:${cdSkipped}`);
                trace.push(`OK:${step.provider}:${step.model}:k${kIdx + 1}:${res.latencyMs}ms`);
                send(
                  `data: ${JSON.stringify({
                    done: true,
                    model: step.model,
                    provider: step.provider,
                    channel: CHANNEL,
                    lane: inp.lane,
                    cached: false,
                    truncated: res.truncated,
                    finishReason: res.finishReason,
                    latencyMs: res.latencyMs,
                    trace,
                  })}\n\n`
                );
                send('data: [DONE]\n\n');
                break;
              }

              const failInfo = await markSlotCooldown(
                pool.redis,
                step.provider,
                step.model,
                kIdx,
                res.status,
                res.error,
                res.retryAfterSec
              );
              trace.push(`FAIL:${step.provider}:${step.model}:k${kIdx + 1}:${failInfo.reason}`);

              if (res.emittedAny) {
                succeeded = true;
                winProvider = step.provider;
                winModel = step.model;
                if (cdSkipped > 0) trace.push(`COOLDOWN_SKIP:${cdSkipped}`);
                send(
                  `data: ${JSON.stringify({
                    done: true,
                    model: step.model,
                    provider: step.provider,
                    channel: CHANNEL,
                    lane: inp.lane,
                    cached: false,
                    truncated: true,
                    finishReason: failInfo.reason,
                    trace,
                  })}\n\n`
                );
                send('data: [DONE]\n\n');
                break;
              }
              if (failInfo.reason === 'HTTP_503' || res.status === 503) {
                model503Count++;
                if (model503Count >= 2) break;
              }
              if (failInfo.reason === 'TIMEOUT') break;
            }
            if (succeeded) break;
          }

          if (!succeeded) {
            localStats.errors++;
            if (cdSkipped > 0) trace.push(`COOLDOWN_SKIP:${cdSkipped}`);
            send(`data: ${JSON.stringify({ error: 'ALL_PROVIDERS_EXHAUSTED', trace })}\n\n`);
            send('data: [DONE]\n\n');
          }

          const deltas = { requests: 1 };
          if (winProvider) deltas[`p:${winProvider}`] = 1;
          else if (!succeeded) deltas.errors = 1;

          await flushExitPipeline(pool.redis, {
            expireCmds: entry.expireCmds,
            cacheWrite,
            statDeltas: deltas,
          });
        } catch (err) {
          send(`data: ${JSON.stringify({ error: String(err.message || err) })}\n\n`);
          send('data: [DONE]\n\n');
        } finally {
          clearInterval(pingTimer);
          try { controller.close(); } catch {}
        }
      },
    });

    return new Response(stream, {
      status: 200,
      headers: {
        ...corsHeaders,
        'Content-Type': 'text/event-stream; charset=utf-8',
        'Cache-Control': 'no-cache, no-transform',
        'X-Edu-Gateway': VERSION,
        'X-Edu-Lane': inp.lane,
        'X-Edu-Cache': cachedHit ? (l1Hit ? 'L1-HIT' : 'L2-HIT') : 'MISS',
        'X-Edu-RateLimit-Remaining': String(entry.remaining),
      },
    });
  }

  // BRANCH B: Chunked JSON Heartbeat (stream: false)
  const jsonStream = new ReadableStream({
    async start(controller) {
      const enqueue = (str) => {
        try { controller.enqueue(encoder.encode(str)); } catch {}
      };

      enqueue('                                ');
      const hbTimer = setInterval(() => enqueue(' \n'), 4000);

      try {
        let result;
        let cacheWrite = null;
        const deltas = { requests: 1 };

        if (cachedHit) {
          const isL1 = Boolean(l1Hit);
          if (isL1) localStats.l1Hits++;
          else localStats.cacheHits++;
          deltas.cacheHits = 1;
          result = {
            ok: true,
            text: cachedHit.text,
            model: cachedHit.model || 'cache',
            provider: 'cache',
            originProvider: cachedHit.provider,
            channel: CHANNEL,
            lane: isL1 ? 'l1-cache' : 'l2-cache',
            cached: true,
            truncated: false,
            finishReason: 'CACHE_HIT',
            latencyMs: isL1 ? 2 : 15,
            trace: [isL1 ? 'HIT:L1_RAM' : 'HIT:L2_REDIS'],
          };
        } else if (inp.council) {
          result = await executeCouncil(inp, pool);
          if (result.ok && result.provider) deltas[`p:${result.provider}`] = 1;
          else deltas.errors = 1;
        } else if (cacheKey && inFlightMap.has(cacheKey)) {
          localStats.singleflightHits++;
          deltas.singleflightHits = 1;
          const shared = await inFlightMap.get(cacheKey);
          result = { ...shared, trace: [...(shared.trace || []), 'SINGLEFLIGHT_SHARED'] };
        } else {
          const runPromise = executeRouteJson(inp, pool);
          if (cacheKey) {
            inFlightMap.set(cacheKey, runPromise);
            runPromise.finally(() => inFlightMap.delete(cacheKey));
          }
          result = await runPromise;

          if (result.ok) {
            if (result.provider) deltas[`p:${result.provider}`] = 1;
            if (!result.truncated && cacheKey && isCacheTrusted(inp.lane, result.provider, result.model)) {
              const cacheObj = {
                text: result.text,
                model: result.model,
                provider: result.provider,
                savedAt: Date.now(),
              };
              l1Set(cacheKey, cacheObj);
              cacheWrite = { key: cacheKey, ttl: resolveCacheTtl(inp), payload: JSON.stringify(cacheObj) };
            }
          } else {
            deltas.errors = 1;
          }
        }

        enqueue(JSON.stringify(result));
        await flushExitPipeline(pool.redis, {
          expireCmds: entry.expireCmds,
          cacheWrite,
          statDeltas: deltas,
        });
      } catch (err) {
        enqueue(JSON.stringify({ ok: false, error: String(err.message || err), channel: CHANNEL }));
      } finally {
        clearInterval(hbTimer);
        try { controller.close(); } catch {}
      }
    },
  });

  return new Response(jsonStream, {
    status: 200,
    headers: {
      ...corsHeaders,
      'Content-Type': 'application/json; charset=utf-8',
      'Cache-Control': 'no-store',
      'X-Edu-Gateway': VERSION,
      'X-Edu-Lane': inp.lane,
      'X-Edu-Cache': cachedHit ? (l1Hit ? 'L1-HIT' : 'L2-HIT') : 'MISS',
      'X-Edu-RateLimit-Remaining': String(entry.remaining),
    },
  });
}
