/**
 * EduMaster AI OS — Gateway V5.1 (Vercel Edge SIN1)
 * Upgrades over V5.0:
 *  - Redis Pipeline Rate Limiter (2-tier: Per-User 20/min + School-NAT-safe Per-IP 120/min)
 *  - Origin Guard (allows production domain, localhost, and local file:// unless STRICT_ORIGIN=1)
 *  - Enhanced AI Ops Telemetry (cacheHitRatePct, rateLimited, blockedOrigins)
 */

export const config = {
  runtime: 'edge',
  regions: ['sin1'],
};

const VERSION = 'V5.2.1';
const CHANNEL = 'vercel-sin1-v5.2.1';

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

  // Allow direct browser GET /api/ai and local file:// testing unless STRICT_ORIGIN=1
  if (!origin || origin === 'null') {
    return !strict;
  }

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
// 1. STATE IN-MEMORY (Isolate-level L1)
// ============================================================================
const localCooldown = new Map();
const ewmaLatency = new Map();
const inFlightMap = new Map();
const localStats = {
  startedAt: Date.now(),
  requests: 0,
  cacheHits: 0,
  singleflightHits: 0,
  rateLimited: 0,
  blockedOrigins: 0,
  errors: 0,
  byProvider: {},
};
let rrCounter = 0;

// ============================================================================
// 2. PROVIDER & POOL CONFIG (Plug-and-Play Auto-Activation)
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
  const cerebrasKeys = parseKeys(process.env.CEREBRAS_API_KEY);
  const mistralKeys = parseKeys(process.env.MISTRAL_API_KEY);
  const groqKeys = parseKeys(process.env.GROQ_API_KEY);

  const redisUrl = (process.env.UPSTASH_REDIS_REST_URL || '').trim().replace(/\/+$/, '');
  const redisToken = (process.env.UPSTASH_REDIS_REST_TOKEN || '').trim();

  return {
    providers: {
      gemini: { keys: geminiKeys, enabled: geminiKeys.length > 0 },
      cerebras: {
        keys: cerebrasKeys,
        enabled: cerebrasKeys.length > 0,
        url: 'https://api.cerebras.ai/v1/chat/completions',
      },
      mistral: {
        keys: mistralKeys,
        enabled: mistralKeys.length > 0,
        url: 'https://api.mistral.ai/v1/chat/completions',
      },
      groq: {
        keys: groqKeys,
        enabled: groqKeys.length > 0,
        url: 'https://api.groq.com/openai/v1/chat/completions',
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
// 3. UPSTASH REDIS REST CLIENT (Single & Pipeline, Fail-Safe 1.8s)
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
  if (!redisCfg || !redisCfg.enabled) return null;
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
// 3B. 2-TIER RATE LIMITER (School-WiFi NAT Safe)
// ============================================================================
function getClientIp(req) {
  const xff = req.headers.get('x-forwarded-for') || '';
  if (xff) return xff.split(',')[0].trim();
  return req.headers.get('cf-connecting-ip') || req.headers.get('x-real-ip') || 'unknown';
}

async function checkRateLimit(req, body, redisCfg) {
  if (!redisCfg || !redisCfg.enabled) {
    return { allowed: true, remaining: 999, limit: 999 };
  }

  const ip = getClientIp(req);
  const rawUid = String(body.clientId || body.uid || req.headers.get('x-edu-client') || '').trim().slice(0, 48);
  const role = String(body.clientRole || req.headers.get('x-edu-role') || '').toLowerCase();
  const isAdmin = role === 'admin' || role === 'teacher';

  const ipLimit = 120; // High ceiling for school computer labs behind 1 NAT IP
  const userLimit = isAdmin ? 60 : 20;
  const windowSec = 60;

  const ipKey = `edu:rl:ip:${ip}`;
  const cmds = [
    ['INCR', ipKey],
    ['EXPIRE', ipKey, String(windowSec), 'NX'],
  ];

  let userKey = '';
  if (rawUid) {
    userKey = `edu:rl:u:${rawUid}`;
    cmds.push(['INCR', userKey]);
    cmds.push(['EXPIRE', userKey, String(windowSec), 'NX']);
  }

  const pipeRes = await redisPipeline(redisCfg, cmds);
  if (!Array.isArray(pipeRes)) {
    return { allowed: true, remaining: userLimit, limit: userLimit }; // Fail-open if Redis hiccups
  }

  const ipCount = Number((pipeRes[0] && pipeRes[0].result) || 0);
  if (ipCount > ipLimit) {
    return { allowed: false, remaining: 0, limit: ipLimit, scope: 'ip' };
  }

  if (userKey && pipeRes[2]) {
    const uCount = Number(pipeRes[2].result || 0);
    if (uCount > userLimit) {
      return { allowed: false, remaining: 0, limit: userLimit, scope: 'user' };
    }
    return { allowed: true, remaining: Math.max(0, userLimit - uCount), limit: userLimit };
  }

  return { allowed: true, remaining: Math.max(0, ipLimit - ipCount), limit: ipLimit };
}

// ============================================================================
// 4. COOLDOWN & EWMA HEALTH MANAGER
// ============================================================================
function cdKey(provider, model, keyIdx) {
  return `${provider}:${model}:k${keyIdx + 1}`;
}

function getLocalCooldown(provider, model, keyIdx) {
  const k = cdKey(provider, model, keyIdx);
  const item = localCooldown.get(k);
  if (!item) return null;
  if (Date.now() >= item.until) {
    localCooldown.delete(k);
    return null;
  }
  return item;
}

async function isSlotCooledDown(redisCfg, provider, model, keyIdx) {
  const local = getLocalCooldown(provider, model, keyIdx);
  if (local) return local;

  if (redisCfg.enabled) {
    const raw = await redisCmd(redisCfg, ['GET', `edu:cd:${cdKey(provider, model, keyIdx)}`]);
    if (raw) {
      try {
        const parsed = JSON.parse(raw);
        if (parsed && parsed.until > Date.now()) {
          localCooldown.set(cdKey(provider, model, keyIdx), parsed);
          return parsed;
        }
      } catch {}
    }
  }
  return null;
}

function classifyFailure(status, errMsg) {
  const msg = String(errMsg || '').toLowerCase();
  if (status === 401 || status === 403) {
    return { reason: `AUTH_${status}`, sec: 1800, badKey: true };
  }
  if (status === 404 || (status === 400 && (msg.includes('api key') || msg.includes('invalid') || msg.includes('not found')))) {
    return { reason: `INVALID_${status}`, sec: 1800, badKey: msg.includes('api key') };
  }
  if (status === 429) {
    const isRpd =
      msg.includes('per day') ||
      msg.includes('daily') ||
      msg.includes('rpd') ||
      msg.includes('quota exceeded') ||
      msg.includes('limit: 20');
    return isRpd
      ? { reason: '429_RPD', sec: 900, badKey: false }
      : { reason: '429_RPM', sec: 35, badKey: false };
  }
  if (status === 408 || msg.includes('timeout') || msg.includes('abort')) {
    return { reason: 'TIMEOUT', sec: 120, badKey: false };
  }
  if (status >= 500) {
    return { reason: `HTTP_${status}`, sec: 90, badKey: false };
  }
  return { reason: `ERR_${status || 0}`, sec: 45, badKey: false };
}

async function markSlotCooldown(redisCfg, provider, model, keyIdx, status, errMsg) {
  const info = classifyFailure(status, errMsg);
  const entry = {
    until: Date.now() + info.sec * 1000,
    reason: info.reason,
    code: status || 0,
  };
  const k = cdKey(provider, model, keyIdx);
  localCooldown.set(k, entry);

  if (info.badKey) {
    localCooldown.set(`${provider}:__BADKEY__:k${keyIdx + 1}`, entry);
  }

  if (redisCfg.enabled) {
    await redisCmd(redisCfg, ['SETEX', `edu:cd:${k}`, String(info.sec), JSON.stringify(entry)]);
  }
  return info;
}

function recordEwma(provider, model, ms) {
  const k = `${provider}:${model}`;
  const prev = ewmaLatency.get(k);
  const next = prev ? Math.round(prev * 0.7 + ms * 0.3) : Math.round(ms);
  ewmaLatency.set(k, next);
}

// ============================================================================
// 5. ADAPTIVE COGNITIVE ROUTER (4-Lane Multi-Brain)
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
  if (task === 'heavy_author' || combined.includes('[MINDMAP]') || prompt.length > 2600) return 'author';
  if (task === 'fast_json' || task === 'reflex' || task === 'pet') return 'reflex';
  return 'author';
}

function buildRoutePlan(lane, pool) {
  const plans = {
    vision: [
      { provider: 'gemini', model: 'gemini-3-flash-preview', timeoutMs: 26000, maxKeys: 5 },
      { provider: 'gemini', model: 'gemini-4-hydrogen', timeoutMs: 26000, maxKeys: 5 },
      { provider: 'gemini', model: 'gemini-3.5-flash-lite', timeoutMs: 18000, maxKeys: 4 },
      { provider: 'gemini', model: 'gemini-3.1-flash-lite', timeoutMs: 18000, maxKeys: 4 },
    ],
    priority: [
      { provider: 'gemini', model: 'gemini-3-flash-preview', timeoutMs: 26000, maxKeys: 5 },
      { provider: 'gemini', model: 'gemini-4-hydrogen', timeoutMs: 26000, maxKeys: 5 },
      { provider: 'groq', model: 'openai/gpt-oss-120b', timeoutMs: 18000, maxKeys: 3 },
      { provider: 'gemini', model: 'gemini-3.5-flash-lite', timeoutMs: 16000, maxKeys: 4 },
      { provider: 'gemini', model: 'gemini-3.1-flash-lite', timeoutMs: 16000, maxKeys: 4 },
      { provider: 'mistral', model: 'mistral-medium-latest', timeoutMs: 20000, maxKeys: 2 },
    ],
    author: [
      { provider: 'gemini', model: 'gemini-3-flash-preview', timeoutMs: 24000, maxKeys: 5 },
      { provider: 'gemini', model: 'gemini-4-hydrogen', timeoutMs: 24000, maxKeys: 5 },
      { provider: 'groq', model: 'openai/gpt-oss-120b', timeoutMs: 18000, maxKeys: 3 },
      { provider: 'mistral', model: 'mistral-medium-latest', timeoutMs: 20000, maxKeys: 3 },
      { provider: 'gemini', model: 'gemini-3.5-flash-lite', timeoutMs: 18000, maxKeys: 4 },
      { provider: 'mistral', model: 'mistral-small-latest', timeoutMs: 20000, maxKeys: 3 },
      { provider: 'gemini', model: 'gemini-3.1-flash-lite', timeoutMs: 18000, maxKeys: 4 },
    ],
    reflex: [
      { provider: 'cerebras', model: 'qwen-3.8-27b', timeoutMs: 12000, maxKeys: 3 },
      { provider: 'gemini', model: 'gemini-3.5-flash-lite', timeoutMs: 12000, maxKeys: 4 },
      { provider: 'groq', model: 'openai/gpt-oss-20b', timeoutMs: 12000, maxKeys: 3 },
      { provider: 'gemini', model: 'gemini-3.1-flash-lite', timeoutMs: 12000, maxKeys: 4 },
      { provider: 'mistral', model: 'mistral-small-latest', timeoutMs: 15000, maxKeys: 2 },
      { provider: 'gemini', model: 'gemini-3-flash-preview', timeoutMs: 20000, maxKeys: 2 },
    ],
  };

  const base = plans[lane] || plans.author;
  return base.filter((step) => pool.providers[step.provider] && pool.providers[step.provider].enabled);
}

// ============================================================================
// 6. PAYLOAD NORMALIZATION & UPSTREAM CALLERS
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

  const lane = detectLane({ ...body, prompt, images });
  const rawMax = Number(body.maxOutputTokens || body.maxTokens || 0);
  const floorTokens =
    lane === 'vision' || lane === 'author' ? 6144 : lane === 'priority' ? 4096 : 2400;
  const maxOutputTokens = rawMax > 0
    ? Math.max(rawMax, (lane === 'priority' || lane === 'vision' || lane === 'author') ? floorTokens : rawMax)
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

  return {
    prompt,
    systemPrompt,
    images,
    lane,
    maxOutputTokens,
    temperature,
    jsonMode,
    stream: Boolean(body.stream),
    noCache: Boolean(body.noCache || body.bypassCache),
    council: Boolean(body.council || String(body.taskType || '').toLowerCase() === 'council'),
  };
}

function buildGeminiBody(inp) {
  const parts = [];
  for (const img of inp.images) {
    parts.push({ inline_data: { mime_type: img.mimeType, data: img.data } });
  }
  parts.push({ text: inp.prompt });

  const genConfig = {
    temperature: inp.temperature,
    maxOutputTokens: inp.maxOutputTokens,
  };
  if (inp.jsonMode) {
    genConfig.responseMimeType = 'application/json';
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

function buildOpenAIBody(inp, model, stream) {
  const messages = [];
  if (inp.systemPrompt) messages.push({ role: 'system', content: inp.systemPrompt });
  messages.push({ role: 'user', content: inp.prompt });

  const payload = {
    model,
    messages,
    temperature: inp.temperature,
    max_tokens: inp.maxOutputTokens,
    stream: Boolean(stream),
  };
  if (inp.jsonMode) {
    payload.response_format = { type: 'json_object' };
  }
  return payload;
}

async function callUpstreamJson(provider, model, apiKey, inp, timeoutMs, pool) {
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
        body: JSON.stringify(buildGeminiBody(inp)),
        signal: ctrl.signal,
      });
    } else {
      const url = pool.providers[provider].url;
      res = await fetch(url, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: `Bearer ${apiKey}`,
        },
        body: JSON.stringify(buildOpenAIBody(inp, model, false)),
        signal: ctrl.signal,
      });
    }

    const rawText = await res.text();
    if (!res.ok) {
      return { ok: false, status: res.status, error: rawText.slice(0, 240) };
    }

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
      return { ok: false, status: 502, error: 'EMPTY_RESPONSE' };
    }

    const latencyMs = Date.now() - t0;
    recordEwma(provider, model, latencyMs);
    const truncated = /max_tokens|length/i.test(String(finishReason));

    return { ok: true, text, finishReason, truncated, latencyMs };
  } catch (err) {
    const isAbort = err && err.name === 'AbortError';
    return { ok: false, status: isAbort ? 408 : 500, error: isAbort ? 'TIMEOUT' : String(err.message || err) };
  } finally {
    clearTimeout(timer);
  }
}

async function callUpstreamStream(provider, model, apiKey, inp, timeoutMs, pool, onChunk) {
  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), timeoutMs);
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
        body: JSON.stringify(buildGeminiBody(inp)),
        signal: ctrl.signal,
      });
    } else {
      const url = pool.providers[provider].url;
      res = await fetch(url, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: `Bearer ${apiKey}`,
        },
        body: JSON.stringify(buildOpenAIBody(inp, model, true)),
        signal: ctrl.signal,
      });
    }

    if (!res.ok) {
      const errBody = await res.text();
      return { ok: false, emittedAny: false, status: res.status, error: errBody.slice(0, 240) };
    }

    clearTimeout(timer);

    const reader = res.body.getReader();
    const decoder = new TextDecoder();
    let buffer = '';

    while (true) {
      const { value, done } = await reader.read();
      if (done) break;
      buffer += decoder.decode(value, { stream: true });

      const lines = buffer.split('\n');
      buffer = lines.pop() || '';

      for (const rawLine of lines) {
        const line = rawLine.trim();
        if (!line.startsWith('data:')) continue;
        const payloadStr = line.slice(5).trim();
        if (!payloadStr || payloadStr === '[DONE]') continue;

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
      }
    }

    if (!emittedAny) {
      return { ok: false, emittedAny: false, status: 502, error: 'EMPTY_STREAM' };
    }

    const latencyMs = Date.now() - t0;
    recordEwma(provider, model, latencyMs);
    const truncated = /max_tokens|length/i.test(String(finishReason));

    return { ok: true, emittedAny: true, text: fullText, finishReason, truncated, latencyMs };
  } catch (err) {
    const isAbort = err && err.name === 'AbortError';
    return {
      ok: false,
      emittedAny,
      status: isAbort ? 408 : 500,
      error: isAbort ? 'TIMEOUT' : String(err.message || err),
    };
  } finally {
    clearTimeout(timer);
  }
}

// ============================================================================
// 7. CORE EXECUTION ENGINE (Cache + Singleflight + Rotation + Council)
// ============================================================================
function canCacheRequest(inp) {
  const combined = inp.prompt + '\n' + inp.systemPrompt;
  const isVisualGen = combined.includes('[GEOM]') || combined.includes('[MINDMAP]');
  return (
    !inp.noCache &&
    !inp.council &&
    !isVisualGen &&
    inp.images.length === 0 &&
    inp.temperature <= 0.45 &&
    inp.prompt.length >= 12
  );
}

async function computeCacheKey(inp) {
  const normPrompt = inp.prompt.replace(/\s+/g, ' ').trim();
  const normSys = inp.systemPrompt.replace(/\s+/g, ' ').trim();
  const sig = `${inp.lane}|${inp.jsonMode ? '1' : '0'}|${normSys}|${normPrompt}`;
  const hash = await sha256Hex(sig);
  return `edu:cache:v52:${hash}`;
}

async function executeRouteJson(inp, pool, customPlan) {
  const plan = customPlan || buildRoutePlan(inp.lane === 'council' ? 'priority' : inp.lane, pool);
  const trace = [];
  let cdSkipped = 0;

  for (const step of plan) {
    const pCfg = pool.providers[step.provider];
    if (!pCfg || !pCfg.enabled) continue;

    const totalKeys = pCfg.keys.length;
    const maxTry = Math.min(totalKeys, step.maxKeys || 4);
    const startOffset = rrCounter++ % totalKeys;

    let tried = 0;
    for (let i = 0; i < totalKeys && tried < maxTry; i++) {
      const kIdx = (startOffset + i) % totalKeys;
      const cd = await isSlotCooledDown(pool.redis, step.provider, step.model, kIdx);
      if (cd) {
        cdSkipped++;
        continue;
      }

      tried++;
      const res = await callUpstreamJson(step.provider, step.model, pCfg.keys[kIdx], inp, step.timeoutMs, pool);
      if (res.ok) {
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

      const failInfo = await markSlotCooldown(pool.redis, step.provider, step.model, kIdx, res.status, res.error);
      trace.push(`FAIL:${step.provider}:${step.model}:k${kIdx + 1}:${failInfo.reason}`);
    }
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
    { provider: 'groq', model: 'openai/gpt-oss-120b', timeoutMs: 18000, maxKeys: 2 },
    { provider: 'gemini', model: 'gemini-4-hydrogen', timeoutMs: 24000, maxKeys: 3 },
    { provider: 'mistral', model: 'mistral-medium-latest', timeoutMs: 20000, maxKeys: 2 },
  ].filter((s) => pool.providers[s.provider]?.enabled);

  const [pRes, sRes] = await Promise.all([
    executeRouteJson(inp, pool, primaryPlan),
    executeRouteJson(inp, pool, secondaryPlan),
  ]);

  if (!pRes.ok && !sRes.ok) {
    return { ok: false, error: 'COUNCIL_EXHAUSTED', channel: CHANNEL, lane: 'council', trace: [...pRes.trace, ...sRes.trace] };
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

async function handleJsonExecution(inp, pool) {
  if (inp.council) {
    return executeCouncil(inp, pool);
  }

  const cacheable = canCacheRequest(inp);
  const cacheKey = cacheable ? await computeCacheKey(inp) : null;

  if (cacheKey && pool.redis.enabled) {
    const cachedRaw = await redisCmd(pool.redis, ['GET', cacheKey]);
    if (cachedRaw) {
      try {
        const cached = JSON.parse(cachedRaw);
        if (cached && cached.text) {
          localStats.cacheHits++;
          return {
            ok: true,
            text: cached.text,
            model: cached.model || 'redis-cache',
            provider: 'cache',
            originProvider: cached.provider,
            channel: CHANNEL,
            lane: 'cache',
            cached: true,
            truncated: false,
            finishReason: 'CACHE_HIT',
            latencyMs: 15,
            trace: ['HIT:UPSTASH_REDIS'],
          };
        }
      } catch {}
    }
  }

  if (cacheKey && inFlightMap.has(cacheKey)) {
    localStats.singleflightHits++;
    const shared = await inFlightMap.get(cacheKey);
    return { ...shared, trace: [...(shared.trace || []), 'SINGLEFLIGHT_SHARED'] };
  }

  const runPromise = (async () => {
    const result = await executeRouteJson(inp, pool);
    if (result.ok && !result.truncated && cacheKey && pool.redis.enabled) {
      const ttl = inp.lane === 'author' ? 86400 : 21600;
      const toStore = JSON.stringify({
        text: result.text,
        model: result.model,
        provider: result.provider,
        savedAt: Date.now(),
      });
      await redisCmd(pool.redis, ['SETEX', cacheKey, String(ttl), toStore]);
    }
    return result;
  })();

  if (cacheKey) {
    inFlightMap.set(cacheKey, runPromise);
    runPromise.finally(() => inFlightMap.delete(cacheKey));
  }

  return runPromise;
}

// ============================================================================
// 8. TELEMETRY ENDPOINT (GET /api/ai) — Feeds Admin AI Ops Monitor
// ============================================================================
async function handleGetHealth(pool, corsHeaders) {
  const now = Date.now();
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
      activeCooldowns.push({ slot: k, reason: v.reason, remSec });
    }
  }

  let redisPing = 'disabled';
  if (pool.redis.enabled) {
    const pong = await redisCmd(pool.redis, ['PING']);
    redisPing = pong === 'PONG' ? 'connected' : 'unreachable';
  }

  const savedCalls = localStats.cacheHits + localStats.singleflightHits;
  const cacheHitRatePct = localStats.requests > 0 ? Math.round((savedCalls / localStats.requests) * 100) : 0;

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
      mistral: { enabled: pool.providers.mistral.enabled, keyCount: pool.providers.mistral.keys.length },
      groq: { enabled: pool.providers.groq.enabled, keyCount: pool.providers.groq.keys.length },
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
      activeCooldownCount: activeCooldowns.length,
      activeCooldowns: activeCooldowns.slice(0, 15),
      ewmaMs: Object.fromEntries(ewmaLatency.entries()),
    },
    stats: {
      ...localStats,
      cacheHitRatePct,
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

  // Shield 1: Origin Guard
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

  // Shield 2: 2-Tier Redis Rate Limit
  const rl = await checkRateLimit(req, body, pool.redis);
  if (!rl.allowed) {
    localStats.rateLimited++;
    return new Response(
      JSON.stringify({
        ok: false,
        error: 'RATE_LIMIT_EXCEEDED',
        message: 'Bạn đang gửi yêu cầu quá nhanh, vui lòng chờ 1 phút rồi thử lại!',
        scope: rl.scope,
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

  const inp = normalizeInputs(body);
  if (!inp.prompt) {
    return new Response(JSON.stringify({ ok: false, error: 'MISSING_PROMPT' }), {
      status: 400,
      headers: { ...corsHeaders, 'Content-Type': 'application/json; charset=utf-8' },
    });
  }

  localStats.requests++;
  const encoder = new TextEncoder();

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
          const cacheable = canCacheRequest(inp);
          const cacheKey = cacheable ? await computeCacheKey(inp) : null;
          if (cacheKey && pool.redis.enabled) {
            const cachedRaw = await redisCmd(pool.redis, ['GET', cacheKey]);
            if (cachedRaw) {
              try {
                const cached = JSON.parse(cachedRaw);
                if (cached && cached.text) {
                  localStats.cacheHits++;
                  send(`data: ${JSON.stringify({ text: cached.text, model: cached.model, provider: 'cache', cached: true })}\n\n`);
                  send(`data: ${JSON.stringify({ done: true, model: cached.model, provider: 'cache', channel: CHANNEL, cached: true, truncated: false })}\n\n`);
                  send('data: [DONE]\n\n');
                  return;
                }
              } catch {}
            }
          }

          const plan = buildRoutePlan(inp.lane === 'council' ? 'priority' : inp.lane, pool);
          const trace = [];
          let succeeded = false;

          for (const step of plan) {
            const pCfg = pool.providers[step.provider];
            if (!pCfg || !pCfg.enabled) continue;

            const totalKeys = pCfg.keys.length;
            const maxTry = Math.min(totalKeys, step.maxKeys || 4);
            const startOffset = rrCounter++ % totalKeys;

            let tried = 0;
            for (let i = 0; i < totalKeys && tried < maxTry; i++) {
              const kIdx = (startOffset + i) % totalKeys;
              const cd = await isSlotCooledDown(pool.redis, step.provider, step.model, kIdx);
              if (cd) continue;

              tried++;
              const res = await callUpstreamStream(
                step.provider,
                step.model,
                pCfg.keys[kIdx],
                inp,
                step.timeoutMs,
                pool,
                (delta) => send(`data: ${JSON.stringify({ text: delta })}\n\n`)
              );

              if (res.ok) {
                succeeded = true;
                localStats.byProvider[step.provider] = (localStats.byProvider[step.provider] || 0) + 1;
                if (!res.truncated && cacheKey && pool.redis.enabled) {
                  const ttl = inp.lane === 'author' ? 86400 : 21600;
                  await redisCmd(pool.redis, [
                    'SETEX',
                    cacheKey,
                    String(ttl),
                    JSON.stringify({ text: res.text, model: step.model, provider: step.provider, savedAt: Date.now() }),
                  ]);
                }
                send(
                  `data: ${JSON.stringify({
                    done: true,
                    model: step.model,
                    provider: step.provider,
                    channel: CHANNEL,
                    lane: inp.lane,
                    cached: false,
                    truncated: res.truncated,
                    latencyMs: res.latencyMs,
                  })}\n\n`
                );
                send('data: [DONE]\n\n');
                break;
              }

              const failInfo = await markSlotCooldown(pool.redis, step.provider, step.model, kIdx, res.status, res.error);
              trace.push(`FAIL:${step.provider}:${step.model}:k${kIdx + 1}:${failInfo.reason}`);

              if (res.emittedAny) {
                succeeded = true;
                send(`data: ${JSON.stringify({ done: true, truncated: true, error: failInfo.reason })}\n\n`);
                send('data: [DONE]\n\n');
                break;
              }
            }
            if (succeeded) break;
          }

          if (!succeeded) {
            localStats.errors++;
            send(`data: ${JSON.stringify({ error: 'ALL_PROVIDERS_EXHAUSTED', trace })}\n\n`);
            send('data: [DONE]\n\n');
          }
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
        'X-Edu-RateLimit-Remaining': String(rl.remaining),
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
        const result = await handleJsonExecution(inp, pool);
        enqueue(JSON.stringify(result));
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
      'X-Edu-RateLimit-Remaining': String(rl.remaining),
    },
  });
}
