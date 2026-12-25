// ============================================================================
// EDUMASTER 2026 - VERCEL EDGE AI GATEWAY V4.3 (SINGAPORE SIN1)
// Kỹ thuật: Instant SSE Response (5ms -> chống 504 Timeout)
//           + Thinking Token Floor (>=4096/6144 -> chống cụt JSON dòng 3.x)
//           + Smart Fail-Fast (3 key/model, remBefore >= 12s -> giữ 3.6-flash)
// ============================================================================

export const config = {
    runtime: "edge",
    regions: ["sin1"]
};

const BASE_CORS = {
    "Access-Control-Allow-Origin": "*",
    "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
    "Access-Control-Allow-Headers": "Content-Type, Authorization",
    "Access-Control-Expose-Headers": "X-AI-Model"
};

const JSON_HEADERS = {
    ...BASE_CORS,
    "Content-Type": "application/json; charset=utf-8"
};

const SSE_HEADERS = {
    ...BASE_CORS,
    "Content-Type": "text/event-stream; charset=utf-8",
    "Cache-Control": "no-cache, no-transform"
};

const cooldownMap = new Map();
const COOLDOWN_MS = 10 * 60 * 1000;
const NOT_FOUND_COOLDOWN_MS = 30 * 60 * 1000;
const TIMEOUT_COOLDOWN_MS = 2 * 60 * 1000;

function jsonResponse(obj, status = 200) {
    return new Response(JSON.stringify(obj), { status, headers: JSON_HEADERS });
}

async function fetchWithTimeout(url, options, timeoutMs) {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), timeoutMs);
    try {
        return await fetch(url, { ...options, signal: controller.signal });
    } finally {
        clearTimeout(timer);
    }
}

function buildGenerationConfig(model, taskType, temperature, maxOutputTokens) {
    let effectiveMaxTokens = maxOutputTokens;

    // Dòng Gemini 3 Preview / Thinking tính gộp thinking tokens vào maxOutputTokens
    // -> Nâng sàn tối thiểu để tránh cắt cụt JSON/thẻ khi client truyền maxOutputTokens thấp (VD: 1800)
    const isThinkingModel = /preview|thinking/i.test(model);
    if (isThinkingModel) {
        const minFloor = taskType === "deep_reasoning" ? 6144 : 4096;
        effectiveMaxTokens = Math.min(12288, Math.max(effectiveMaxTokens, minFloor));
    }

    const generationConfig = { temperature, maxOutputTokens: effectiveMaxTokens };

    // CHỈ gắn thinkingConfig cho dòng 2.5 (tránh HTTP 400 ở dòng 3.x và tránh budget=0 trên 2.5-pro)
    if (model.indexOf("2.5") !== -1) {
        const isPro = model.indexOf("pro") !== -1;
        const budget = taskType === "deep_reasoning"
            ? (isPro ? 4096 : 2048)
            : (taskType === "fast_json" ? (isPro ? 1024 : 0) : (isPro ? 1024 : 512));
        generationConfig.thinkingConfig = { thinkingBudget: budget };
    }
    return generationConfig;
}

export default async function handler(req) {
    if (req.method === "OPTIONS") {
        return new Response(null, { status: 204, headers: BASE_CORS });
    }

    if (req.method !== "POST") {
        const keyCount = String(process.env.GEMINI_API_KEY || "")
            .split(/[\n,;]+/).map(k => k.trim()).filter(Boolean).length;
        return jsonResponse({ status: "ok", service: "EduMaster Vercel Edge V4.3 (sin1)", keyCount }, 200);
    }

    let body = {};
    try {
        const rawBodyText = await req.text();
        body = rawBodyText ? JSON.parse(rawBodyText) : {};
    } catch (e) {
        return jsonResponse({ status: "error", error: "Dữ liệu JSON không hợp lệ." }, 400);
    }

    const promptText = String(body.prompt || "").trim();
    if (!promptText) {
        return jsonResponse({ status: "error", error: "Thiếu prompt." }, 400);
    }

    const rawKeys = String(process.env.GEMINI_API_KEY || "");
    const keys = rawKeys.split(/[\n,;]+/).map(k => k.trim()).filter(Boolean);
    if (keys.length === 0) {
        return jsonResponse({ status: "error", error: "Chưa cấu hình GEMINI_API_KEY trên Vercel." }, 500);
    }

    const now = Date.now();
    if (cooldownMap.size > 80) {
        for (const [k, exp] of cooldownMap.entries()) {
            if (exp <= now) cooldownMap.delete(k);
        }
    }

    const wantStream = body.stream === true;
    const taskType = String(body.taskType || "heavy_author");
    const clientPreferred = String(body.preferredModel || "").trim();

    // Hướng B2: Giữ gemini-3-flash-preview ở vị trí số 1 cho deep_reasoning & heavy_author
    const baseModels = taskType === "deep_reasoning"
        ? ["gemini-3-flash-preview", "gemini-3.6-flash", "gemini-3.8-flash", "gemini-3.5-flash-lite"]
        : (taskType === "fast_json"
            ? ["gemini-3.5-flash-lite", "gemini-3.1-flash-lite", "gemini-3-flash-preview"]
            : ["gemini-3-flash-preview", "gemini-3.6-flash", "gemini-3.8-flash", "gemini-3.5-flash-lite", "gemini-3.1-flash-lite"]);

    const rawModels = clientPreferred ? [clientPreferred, ...baseModels] : baseModels;
    const models = rawModels.filter((m, idx, arr) => m && arr.indexOf(m) === idx);

    const sysInstruction = String(body.systemInstruction || "");
    const temperature = typeof body.temperature === "number" ? body.temperature : 0.35;
    const maxOutputTokens = (typeof body.maxOutputTokens === "number" && body.maxOutputTokens >= 256)
        ? Math.min(12288, Math.floor(body.maxOutputTokens))
        : (taskType === "fast_json" ? 2500 : 8192);

    const userParts = [{ text: promptText }];
    let hasImages = false;
    if (Array.isArray(body.images)) {
        body.images.forEach(img => {
            if (!img) return;
            let mimeType = "";
            let base64Data = "";

            if (img.dataUrl) {
                const m = String(img.dataUrl).match(/^data:(image\/[a-zA-Z0-9.+-]+);base64,(.+)$/);
                if (m) {
                    mimeType = m[1];
                    base64Data = m[2];
                }
            } else if (img.data) {
                mimeType = String(img.mimeType || "image/jpeg");
                base64Data = String(img.data).replace(/^data:image\/[a-zA-Z0-9.+-]+;base64,/, "");
            }

            if (mimeType && base64Data) {
                hasImages = true;
                if (img.label) userParts.push({ text: String(img.label) });
                userParts.push({ inlineData: { mimeType, data: base64Data } });
            }
        });
    }

    // Fail-Fast: tối đa 3 key/model (xoay vòng ngẫu nhiên trên toàn bộ bể key)
    const maxKeysToTry = Math.min(keys.length, 3);
    const startIdx = Math.floor(Math.random() * keys.length);
    const reqStart = Date.now();
    const maxTotalMs = taskType === "deep_reasoning" ? 38000 : 36000;
    const trace = [];

    // ========================================================================
    // NHÁNH 1: STREAMING SSE TỨC THÌ (TRẢ HEADER TRONG 5ms -> CHỐNG 504)
    // ========================================================================
    if (wantStream) {
        const encoder = new TextEncoder();
        const decoder = new TextDecoder("utf-8");
        const attemptTimeoutMs = taskType === "deep_reasoning" ? 24000 : (hasImages ? 20000 : 18000);

        const stream = new ReadableStream({
            async start(controller) {
                const sendEvent = (obj) => {
                    controller.enqueue(encoder.encode(`data: ${JSON.stringify(obj)}\n\n`));
                };
                controller.enqueue(encoder.encode(": connected\n\n"));

                let lastError = "Tất cả API Key AI đều đang bận.";
                let succeeded = false;

                for (const model of models) {
                    if (succeeded) break;
                    const remBefore = maxTotalMs - (Date.now() - reqStart);
                    if (remBefore < 4000) break;
                    // Hạ từ 22s -> 12s để vẫn kịp chuyển sang gemini-3.6-flash thay vì nhảy thẳng xuống lite
                    if (model !== models[0] && model.indexOf("lite") === -1 && remBefore < 12000) continue;

                    const generationConfig = buildGenerationConfig(model, taskType, temperature, maxOutputTokens);
                    const reqPayload = {
                        contents: [{ role: "user", parts: userParts }],
                        generationConfig
                    };
                    if (sysInstruction) {
                        reqPayload.systemInstruction = { parts: [{ text: sysInstruction }] };
                    }

                    let tried = 0;
                    for (let offset = 0; offset < keys.length && tried < maxKeysToTry; offset++) {
                        const remainingMs = maxTotalMs - (Date.now() - reqStart);
                        if (remainingMs < 4000) break;

                        const keyIdx = (startIdx + offset) % keys.length;
                        const apiKey = keys[keyIdx];
                        const keyTag = "k" + (keyIdx + 1);
                        const pairId = `${apiKey.slice(-6)}_${model}`;
                        if ((cooldownMap.get(pairId) || 0) > Date.now()) continue;
                        tried++;

                        const tAttempt = Date.now();
                        const curTimeoutMs = Math.min(attemptTimeoutMs, remainingMs);
                        controller.enqueue(encoder.encode(`: trying ${model}\n\n`));
                        const endpoint = `https://generativelanguage.googleapis.com/v1beta/models/${model}:streamGenerateContent?alt=sse&key=${apiKey}`;

                        const sseCtrl = new AbortController();
                        const sseTimer = setTimeout(() => sseCtrl.abort(), curTimeoutMs);
                        let emittedAny = false;

                        try {
                            const apiRes = await fetch(endpoint, {
                                method: "POST",
                                headers: { "Content-Type": "application/json" },
                                body: JSON.stringify(reqPayload),
                                signal: sseCtrl.signal
                            });

                            if (apiRes.status === 429) {
                                trace.push({ m: model, k: keyTag, s: 429, ms: Date.now() - tAttempt });
                                cooldownMap.set(pairId, Date.now() + COOLDOWN_MS);
                                const e429 = await apiRes.json().catch(() => ({}));
                                const msg429 = e429?.error?.message ? (" - " + String(e429.error.message).slice(0, 110)) : "";
                                lastError = `429 (${model}, pool=${keys.length})${msg429}`;
                                continue;
                            }
                            if (apiRes.status === 404) {
                                trace.push({ m: model, k: keyTag, s: 404, ms: Date.now() - tAttempt });
                                cooldownMap.set(pairId, Date.now() + NOT_FOUND_COOLDOWN_MS);
                                lastError = `Model ${model} không mở trên key này (404)`;
                                continue;
                            }
                            if (apiRes.status === 503) {
                                trace.push({ m: model, k: keyTag, s: 503, ms: Date.now() - tAttempt });
                                lastError = `Model ${model} đang quá tải (503)`;
                                break;
                            }
                            if (apiRes.status === 400) {
                                trace.push({ m: model, k: keyTag, s: 400, ms: Date.now() - tAttempt });
                                const errData = await apiRes.json().catch(() => ({}));
                                lastError = errData?.error?.message || "HTTP 400";
                                if (/API_KEY|key not valid|permission/i.test(lastError)) {
                                    cooldownMap.set(pairId, Date.now() + NOT_FOUND_COOLDOWN_MS);
                                    continue;
                                }
                                break;
                            }
                            if (!apiRes.ok || !apiRes.body) {
                                trace.push({ m: model, k: keyTag, s: apiRes.status, ms: Date.now() - tAttempt });
                                lastError = `HTTP ${apiRes.status} (${model})`;
                                continue;
                            }

                            const reader = apiRes.body.getReader();
                            let buf = "";

                            while (true) {
                                const { done, value } = await reader.read();
                                if (done) break;
                                buf += decoder.decode(value, { stream: true });
                                const lines = buf.split("\n");
                                buf = lines.pop() || "";

                                for (const rawLine of lines) {
                                    const line = rawLine.trim();
                                    if (!line.startsWith("data:")) continue;
                                    const jsonStr = line.slice(5).trim();
                                    if (!jsonStr || jsonStr === "[DONE]") continue;
                                    try {
                                        const chunk = JSON.parse(jsonStr);
                                        const cand = chunk?.candidates?.[0];
                                        const parts = cand?.content?.parts || [];
                                        const text = parts
                                            .filter(p => p && !p.thought && typeof p.text === "string")
                                            .map(p => p.text)
                                            .join("");
                                        if (text) {
                                            if (!emittedAny) {
                                                clearTimeout(sseTimer);
                                                trace.push({ m: model, k: keyTag, s: "OK", ms: Date.now() - tAttempt });
                                                sendEvent({ model, trace });
                                            }
                                            emittedAny = true;
                                            sendEvent({ text });
                                        }
                                        if (cand?.finishReason === "MAX_TOKENS") {
                                            sendEvent({ truncated: true });
                                        }
                                    } catch (e) {}
                                }
                            }

                            if (emittedAny) {
                                succeeded = true;
                                break;
                            }
                            trace.push({ m: model, k: keyTag, s: "EMPTY", ms: Date.now() - tAttempt });
                            lastError = `Luồng rỗng từ ${model}`;
                        } catch (err) {
                            if (emittedAny) {
                                sendEvent({ truncated: true });
                                succeeded = true;
                                break;
                            }
                            if (err.name === "AbortError") {
                                trace.push({ m: model, k: keyTag, s: "TIMEOUT", ms: Date.now() - tAttempt });
                                cooldownMap.set(pairId, Date.now() + TIMEOUT_COOLDOWN_MS);
                                lastError = `Model ${model} chậm quá ${Math.round(curTimeoutMs / 1000)}s`;
                                break;
                            }
                            trace.push({ m: model, k: keyTag, s: "ERR", ms: Date.now() - tAttempt });
                            lastError = err.message || "Lỗi mạng AI.";
                        } finally {
                            clearTimeout(sseTimer);
                        }
                    }
                }

                if (!succeeded) {
                    sendEvent({ error: lastError, trace });
                }
                controller.enqueue(encoder.encode("data: [DONE]\n\n"));
                controller.close();
            }
        });

        return new Response(stream, { status: 200, headers: SSE_HEADERS });
    }

    // ========================================================================
    // NHÁNH 2: JSON TRỌN GÓI (CHO APP CŨ, ADMIN, ARENA, CRITIC & SAFARI iOS 12)
    // ========================================================================
    const dynamicTimeoutMs = taskType === "deep_reasoning"
        ? 24000
        : (taskType === "fast_json" ? 12000 : (hasImages ? 22000 : 15000));
    let lastError = "Tất cả API Key AI đều đang bận.";

    for (const model of models) {
        const remBefore = maxTotalMs - (Date.now() - reqStart);
        if (remBefore < 4000) break;
        if (model !== models[0] && model.indexOf("lite") === -1 && remBefore < 12000) continue;

        const generationConfig = buildGenerationConfig(model, taskType, temperature, maxOutputTokens);
        const reqPayload = {
            contents: [{ role: "user", parts: userParts }],
            generationConfig
        };
        if (sysInstruction) {
            reqPayload.systemInstruction = { parts: [{ text: sysInstruction }] };
        }

        let tried = 0;
        for (let offset = 0; offset < keys.length && tried < maxKeysToTry; offset++) {
            const remainingMs = maxTotalMs - (Date.now() - reqStart);
            if (remainingMs < 4000) break;

            const keyIdx = (startIdx + offset) % keys.length;
            const apiKey = keys[keyIdx];
            const keyTag = "k" + (keyIdx + 1);
            const pairId = `${apiKey.slice(-6)}_${model}`;
            if ((cooldownMap.get(pairId) || 0) > Date.now()) continue;
            tried++;

            const tAttempt = Date.now();
            const curTimeoutMs = Math.min(dynamicTimeoutMs, remainingMs);
            const endpoint = `https://generativelanguage.googleapis.com/v1beta/models/${model}:generateContent?key=${apiKey}`;
            try {
                const apiRes = await fetchWithTimeout(endpoint, {
                    method: "POST",
                    headers: { "Content-Type": "application/json" },
                    body: JSON.stringify(reqPayload)
                }, curTimeoutMs);

                if (apiRes.status === 429) {
                    trace.push({ m: model, k: keyTag, s: 429, ms: Date.now() - tAttempt });
                    cooldownMap.set(pairId, Date.now() + COOLDOWN_MS);
                    const e429 = await apiRes.json().catch(() => ({}));
                    const msg429 = e429?.error?.message ? (" - " + String(e429.error.message).slice(0, 110)) : "";
                    lastError = `429 (${model}, pool=${keys.length})${msg429}`;
                    continue;
                }
                if (apiRes.status === 404) {
                    trace.push({ m: model, k: keyTag, s: 404, ms: Date.now() - tAttempt });
                    cooldownMap.set(pairId, Date.now() + NOT_FOUND_COOLDOWN_MS);
                    lastError = `Model ${model} không mở trên key này (404)`;
                    continue;
                }
                if (apiRes.status === 503) {
                    trace.push({ m: model, k: keyTag, s: 503, ms: Date.now() - tAttempt });
                    lastError = `Model ${model} tạm quá tải (503)`;
                    break;
                }
                if (apiRes.status === 400) {
                    trace.push({ m: model, k: keyTag, s: 400, ms: Date.now() - tAttempt });
                    const data = await apiRes.json().catch(() => ({}));
                    const errMsg = data?.error?.message || "HTTP 400";
                    lastError = errMsg;
                    if (/location is not supported/i.test(errMsg)) {
                        return jsonResponse({ status: "error", code: "REGION_BLOCKED", error: errMsg, trace }, 451);
                    }
                    if (/API_KEY|key not valid|permission/i.test(errMsg)) {
                        cooldownMap.set(pairId, Date.now() + NOT_FOUND_COOLDOWN_MS);
                        continue;
                    }
                    break;
                }

                const data = await apiRes.json();
                const candidate = data?.candidates?.[0];
                const parts = candidate?.content?.parts || [];
                const text = parts
                    .filter(p => p && !p.thought && typeof p.text === "string")
                    .map(p => p.text)
                    .join("")
                    .trim();

                if (text) {
                    trace.push({ m: model, k: keyTag, s: "OK", ms: Date.now() - tAttempt });
                    return jsonResponse({
                        status: "success",
                        text,
                        model,
                        truncated: candidate?.finishReason === "MAX_TOKENS",
                        source: "vercel-edge-sin1",
                        trace
                    }, 200);
                }
                trace.push({ m: model, k: keyTag, s: "EMPTY", ms: Date.now() - tAttempt });
                lastError = data?.error?.message || "Phản hồi AI rỗng.";
            } catch (err) {
                if (err.name === "AbortError") {
                    trace.push({ m: model, k: keyTag, s: "TIMEOUT", ms: Date.now() - tAttempt });
                    cooldownMap.set(pairId, Date.now() + TIMEOUT_COOLDOWN_MS);
                    lastError = `Quá thời gian chờ AI (${Math.round(curTimeoutMs / 1000)}s - ${model}).`;
                    break;
                }
                trace.push({ m: model, k: keyTag, s: "ERR", ms: Date.now() - tAttempt });
                lastError = err.message || "Lỗi mạng AI.";
            }
        }
    }

    return jsonResponse({ status: "error", code: "NODE_EXHAUSTED", error: lastError, trace }, 502);
}
