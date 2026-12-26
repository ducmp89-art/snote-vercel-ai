/**
 * EduMaster AI OS — Gateway V5.0 (Vercel Edge SIN1)
 * 5-Layer Hybrid Intelligence:
 *  - L1: Edge Singleflight + In-Memory Cooldown & EWMA Health
 *  - L2: Upstash Redis REST (Shared Cooldown + Exact Prompt Cache)
 *  - L3: Adaptive Cognitive Router (Priority / Author / Reflex / Vision / Council)
 *  - L4: Multi-Provider Plug-and-Play (Google AI Studio + Mistral + Groq + Cerebras)
 *  - L5: Instant SSE (5ms) & Chunked JSON Heartbeat (anti-504 / Safari iOS 12 safe)
 */

export const config = {
  runtime: 'edge',
  regions: ['sin1'],
};

const VERSION = 'V5.0';
const CHANNEL = 'vercel-sin1-v5.0';

const CORS_HEADERS = {
  'Access-Control-Allow-Origin': '*',
  'Access-Control-Allow-Methods': 'GET, POST, OPTIONS',
  'Access-Control-Allow-Headers': 'Content-Type, Authorization, X-Requested-With, X-Edu-Client, X-Edu-Task',
  'Access-Control-Expose-Headers': 'X-Edu-Gateway, X-Edu-Provider, X-Edu-Model, X-Edu-Cache, X-Edu-Lane',
};

// ============================================================================
// 1. STATE IN-MEMORY (Isolate-level L1)
// ============================================================================
const localCooldown = new Map(); // key: "provider:model:kIdx" -> { until, reason, code }
const ewmaLatency = new Map();   // key: "provider:model" -> ms
const inFlightMap = new Map();   // key: cacheHash -> Promise
const localStats = {
  startedAt: Date.now(),
  requests: 0,
  cacheHits: 0,
  singleflightHits: 0,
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
// 3. UPSTASH REDIS REST CLIENT (Fail-Safe, Timeout 1.8s)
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

async function sha256Hex(text) {
  const buf = new TextEncoder().encode(text);
  const hash = await crypto.subtle.digest('SHA-256', buf);
  return Array.from(new Uint8Array(hash))
    .map((b) => b.toString(16).padStart(2, '0'))
    .join('');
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
      } catch {
        // ignore parse error
      }
    }
  }
  return null;
}

function classifyFailure(status, errMsg) {
  const msg = String(errMsg || '').toLowerCase();
  if (status === 401 || status === 403) {
    return { reason: `AUTH_${status}`, sec: 1800, badKey: true }; // 30m
  }
  if (status === 404 || (status === 400 && (msg.includes('api key') || msg.includes('invalid') || msg.includes('not found')))) {
    return { reason: `INVALID_${status}`, sec: 1800, badKey: msg.includes('api key') }; // 30m
  }
  if (status === 429) {
    const isRpd =
      msg.includes('per day') ||
      msg.includes('daily') ||
      msg.includes('rpd') ||
      msg.includes('quota exceeded') ||
      msg.includes('limit: 20');
    return isRpd
      ? { reason: '429_RPD', sec: 900, badKey: false } // 15m
      : { reason: '429_RPM', sec: 35, badKey: false }; // 35s
  }
  if (status === 408 || msg.includes('timeout') || msg.includes('abort')) {
    return { reason: 'TIMEOUT', sec: 120, badKey: false }; // 2m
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

  // If 401/403 (bad API key), also mark provider-level key sentinel for telemetry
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
// 5. ADAPTIVE COGNITIVE ROUTER (2-Lane -> 4-Lane Multi-Brain)
// ============================================================================
function detectLane(body) {
  const task = String(body.taskType || body.task || '').toLowerCase();
  const prompt = String(body.prompt || '');
  const hasImages = Array.isArray(body.images) && body.images.length > 0;

  if (hasImages || task === 'vision_ocr') return 'vision';
  if (body.council === true || task === 'council') return 'council';

  const isHardTag =
    prompt.includes('[GEOM]') ||
    prompt.includes('[CHAM]') ||
    prompt.includes('[TRONGTAI]') ||
    prompt.includes('[QA]') ||
    prompt.includes('[SUA]') ||
    prompt.includes('[PHUCKHAO]');

  if (task === 'deep_reasoning' || isHardTag) return 'priority';
  if (task === 'heavy_author' || prompt.length > 2600) return 'author';
  if (task === 'fast_json' || task === 'reflex' || task === 'pet') return 'reflex';
  return 'author';
}

function buildRoutePlan(lane, pool) {
  // Strictly verified models only (no banned models: 3.6-flash, 3.8-flash, helium, gemma-4-*, 2.5-flash-lite)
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
      { provider: 'gemini', model: 'gemini-3.5-flash-lite', timeoutMs: 18000, maxKeys: 4 },
      { provider: 'mistral', model: 'mistral-small-latest', timeoutMs: 20000, maxKeys: 3 },
      { provider: 'gemini', model: 'gemini-3.1-flash-lite', timeoutMs: 18000, maxKeys: 4 },
      { provider: 'groq', model: 'openai/gpt-oss-120b', timeoutMs: 18000, maxKeys: 2 },
      { provider: 'gemini', model: 'gemini-3-flash-preview', timeoutMs: 24000, maxKeys: 3 },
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
  const floorTokens = lane === 'vision' ? 6144 : lane === 'priority' ? 4096 : 2400;
  const maxOutputTokens = rawMax > 0 ? Math.max(rawMax, lane === 'priority' || lane === 'vision' ? floorTokens : rawMax) : floorTokens;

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
        text = cand.content.parts.map((p) => p.text || '').join('');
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

    // First byte arrived -> clear initial connection timeout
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
              delta = cand.content.parts.map((p) => p.text || '').join('');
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
        } catch {
          // ignore partial JSON frame
        }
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
  return (
    !inp.noCache &&
    !inp.council &&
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
  return `edu:cache:v5:${hash}`;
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
  // Primary Brain (Gemini Priority) vs Secondary Brain (Groq / Mistral / Gemini-4-Hydrogen)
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

  // 1. L2 Exact Cache (Upstash Redis)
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
      } catch {
        // ignore corrupted cache
      }
    }
  }

  // 2. L1 Edge Singleflight (coalesce identical concurrent requests)
  if (cacheKey && inFlightMap.has(cacheKey)) {
    localStats.singleflightHits++;
    const shared = await inFlightMap.get(cacheKey);
    return { ...shared, trace: [...(shared.trace || []), 'SINGLEFLIGHT_SHARED'] };
  }

  const runPromise = (async () => {
    const result = await executeRouteJson(inp, pool);
    if (result.ok && !result.truncated && cacheKey && pool.redis.enabled) {
      const ttl = inp.lane === 'author' ? 86400 : 21600; // 24h for lessons, 6h for general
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
// 8. TELEMETRY ENDPOINT (GET /api/ai)
// ============================================================================
async function handleGetHealth(pool) {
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

  const payload = {
    ok: true,
    version: VERSION,
    channel: CHANNEL,
    region: 'sin1',
    redis: redisPing,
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
    stats: localStats,
  };

  return new Response(JSON.stringify(payload, null, 2), {
    status: 200,
    headers: { ...CORS_HEADERS, 'Content-Type': 'application/json; charset=utf-8', 'X-Edu-Gateway': VERSION },
  });
}

// ============================================================================
// 9. MAIN EDGE HANDLER (Instant SSE + Chunked JSON Heartbeat)
// ============================================================================
export default async function handler(req) {
  if (req.method === 'OPTIONS') {
    return new Response(null, { status: 204, headers: CORS_HEADERS });
  }

  const pool = getPoolConfig();

  if (req.method === 'GET') {
    return handleGetHealth(pool);
  }

  if (req.method !== 'POST') {
    return new Response(JSON.stringify({ ok: false, error: 'METHOD_NOT_ALLOWED' }), {
      status: 405,
      headers: { ...CORS_HEADERS, 'Content-Type': 'application/json; charset=utf-8' },
    });
  }

  let body;
  try {
    body = await req.json();
  } catch {
    return new Response(JSON.stringify({ ok: false, error: 'INVALID_JSON' }), {
      status: 400,
      headers: { ...CORS_HEADERS, 'Content-Type': 'application/json; charset=utf-8' },
    });
  }

  const inp = normalizeInputs(body);
  if (!inp.prompt) {
    return new Response(JSON.stringify({ ok: false, error: 'MISSING_PROMPT' }), {
      status: 400,
      headers: { ...CORS_HEADERS, 'Content-Type': 'application/json; charset=utf-8' },
    });
  }

  localStats.requests++;
  const encoder = new TextEncoder();

  // --------------------------------------------------------------------------
  // BRANCH A: Instant SSE (stream: true) — HTTP 200 in ~5ms
  // --------------------------------------------------------------------------
  if (inp.stream) {
    const stream = new ReadableStream({
      async start(controller) {
        const send = (str) => {
          try {
            controller.enqueue(encoder.encode(str));
          } catch {
            // client closed
          }
        };

        // Instant TTFB beat
        send(`: connected ${VERSION}\n\n`);
        const pingTimer = setInterval(() => send(': ping\n\n'), 4000);

        try {
          // Check Redis cache first for instant SSE replay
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
              } catch {
                // ignore
              }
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

              // If partial text was already streamed to client, do not restart a second answer mid-stream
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
          try {
            controller.close();
          } catch {
            // already closed
          }
        }
      },
    });

    return new Response(stream, {
      status: 200,
      headers: {
        ...CORS_HEADERS,
        'Content-Type': 'text/event-stream; charset=utf-8',
        'Cache-Control': 'no-cache, no-transform',
        'X-Edu-Gateway': VERSION,
        'X-Edu-Lane': inp.lane,
      },
    });
  }

  // --------------------------------------------------------------------------
  // BRANCH B: Chunked JSON Heartbeat (stream: false) — Anti-504 & iOS 12 Safe
  // --------------------------------------------------------------------------
  const jsonStream = new ReadableStream({
    async start(controller) {
      const enqueue = (str) => {
        try {
          controller.enqueue(encoder.encode(str));
        } catch {
          // closed
        }
      };

      // Flush 32 spaces immediately (~5ms TTFB)
      enqueue('                                ');
      const hbTimer = setInterval(() => enqueue(' \n'), 4000);

      try {
        const result = await handleJsonExecution(inp, pool);
        enqueue(JSON.stringify(result));
      } catch (err) {
        enqueue(JSON.stringify({ ok: false, error: String(err.message || err), channel: CHANNEL }));
      } finally {
        clearInterval(hbTimer);
        try {
          controller.close();
        } catch {
          // closed
        }
      }
    },
  });

  return new Response(jsonStream, {
    status: 200,
    headers: {
      ...CORS_HEADERS,
      'Content-Type': 'application/json; charset=utf-8',
      'Cache-Control': 'no-store',
      'X-Edu-Gateway': VERSION,
      'X-Edu-Lane': inp.lane,
    },
  });
}
