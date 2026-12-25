// ============================================================================
// EDUMASTER 2026 - VERCEL EDGE AI GATEWAY V4.6 (SINGAPORE SIN1)
// Kỹ thuật: Instant SSE (Nhánh 1) + Chunked JSON Heartbeat 5ms (Nhánh 2 -> chống 504)
//           + Dynamic Reserve (Giữ 3/9 key cuối của gemini-3-flash-preview cho deep_reasoning & vision_ocr)
//           + Dual-Lite Large Pool (gemini-3.5-flash-lite -> gemini-3.1-flash-lite = 9.000 RPD)
//           + Smart 429 Cooldown Split (RPM 35s vs RPD 15m) + Thinking Token Floor (>=4096/6144)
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

const CHUNKED_JSON_HEADERS = {
    ...BASE_CORS,
    "Content-Type": "application/json; charset=utf-8",
    "Cache-Control": "no-cache, no-transform",
    "X-Accel-Buffering": "no"
};

const SSE_HEADERS = {
    ...BASE_CORS,
    "Content-Type": "text/event-stream; charset=utf-8",
    "Cache-Control": "no-cache, no-transform",
    "X-Accel-Buffering": "no"
};

const PRIMARY_STRONG_MODEL = "gemini-3-flash-preview";
const LITE_POOL_MODELS = ["gemini-3.5-flash-lite", "gemini-3.1-flash-lite"];

// Lưu { until: number, reason: "rpm" | "rpd" | "404" | "invalid" | "timeout" }
const cooldownMap = new Map();
const RPM_COOLDOWN_MS = 35 * 1000;
const RPD_COOLDOWN_MS = 15 * 60 * 1000;
const NOT_FOUND_COOLDOWN_MS = 30 * 60 * 1000;
const TIMEOUT_COOLDOWN_MS = 2 * 60 * 1000;

function jsonResponse(obj, status = 200) {
    return new Response(JSON.stringify(obj), { status, headers: JSON_HEADERS });
}

function setCooldown(pairId, durationMs, reason) {
    cooldownMap.set(pairId, {
        until: Date.now() + durationMs,
        reason: reason || "rpm"
    });
}

function getActiveCooldown(pairId, now) {
    const entry = cooldownMap.get(pairId);
    if (!entry) return null;
    if (entry.until <= now) {
        cooldownMap.delete(pairId);
        return null;
    }
    return entry;
}

function getReserveThreshold(poolSize) {
    if (poolSize <= 1) return 0;
    if (poolSize <= 4) return 1;
    return Math.min(3, Math.floor(poolSize / 3));
}

function countReadyKeys(keys, model, now) {
    let ready = 0;
    for (let i = 0; i < keys.length; i++) {
        const pairId = `${keys[i].slice(-6)}_${model}`;
        if (!getActiveCooldown(pairId, now)) ready++;
    }
    return ready;
}

function classify429Error(errObj) {
    const rawMsg = String(errObj?.error?.message || "");
    const rawDetails = errObj?.error?.details ? JSON.stringify(errObj.error.details) : "";
    const combined = rawMsg + " " + rawDetails;
    const isDaily = /per\s*day|PerDay|Daily|GenerateRequestsPerDay/i.test(combined);
    return {
        reason: isDaily ? "rpd" : "rpm",
        traceStatus: isDaily ? "429_RPD" : "429_RPM",
        cooldownMs: isDaily ? RPD_COOLDOWN_MS : RPM_COOLDOWN_MS,
        shortMsg: rawMsg ? (" - " + rawMsg.slice(0, 110)) : ""
    };
}

function buildPoolHealth(keys, modelsToCheck) {
    const now = Date.now();
    const health = {};
    for (const model of modelsToCheck) {
        let ready = 0;
        let cooling = 0;
        let minRetryMs = Infinity;
        const reasons = {};
        for (let i = 0; i < keys.length; i++) {
            const pairId = `${keys[i].slice(-6)}_${model}`;
            const cd = getActiveCooldown(pairId, now);
            if (cd) {
                cooling++;
                reasons[cd.reason] = (reasons[cd.reason] || 0) + 1;
                const rem = cd.until - now;
                if (rem < minRetryMs) minRetryMs = rem;
            } else {
                ready++;
            }
        }
        health[model] = {
            ready,
            cooling,
            reasons,
            minRetrySec: cooling > 0 && isFinite(minRetryMs) ? Math.max(1, Math.ceil(minRetryMs / 1000)) : 0
        };
    }
    return health;
}

function resolveModelOrder(taskType, hasImages, clientPreferred, keys, now) {
    const reserveThreshold = getReserveThreshold(keys.length);
    const previewReady = countReadyKeys(keys, PRIMARY_STRONG_MODEL, now);
    const isPriorityTask = (taskType === "deep_reasoning" || taskType === "vision_ocr" || hasImages);
    let reserveTriggered = false;
    let baseModels;

    if (taskType === "fast_json") {
        // Làn Lớn (9.000 RPD): ưu tiên 3.5-flash-lite -> 3.1-flash-lite -> dự phòng 3-flash-preview
        baseModels = [LITE_POOL_MODELS[0], LITE_POOL_MODELS[1], PRIMARY_STRONG_MODEL];
    } else if (isPriorityTask) {
        // Làn Ưu Tiên: được quyền dùng đến key dự trữ cuối cùng của 3-flash-preview
        baseModels = [PRIMARY_STRONG_MODEL, LITE_POOL_MODELS[0], LITE_POOL_MODELS[1]];
    } else if (previewReady <= reserveThreshold && !clientPreferred) {
        // Hồ Dự Trữ Động kích hoạt cho heavy_author: giữ <= 3 key cuối lại cho deep_reasoning & vision_ocr
        reserveTriggered = true;
        baseModels = [LITE_POOL_MODELS[0], LITE_POOL_MODELS[1], PRIMARY_STRONG_MODEL];
    } else {
        // Bể 3-flash-preview còn khỏe (>= 4/9 key): heavy_author vẫn hưởng độ chính xác cao nhất
        baseModels = [PRIMARY_STRONG_MODEL, LITE_POOL_MODELS[0], LITE_POOL_MODELS[1]];
    }

    const rawModels = clientPreferred ? [clientPreferred, ...baseModels] : baseModels;
    const models = rawModels.filter((m, idx, arr) => m && arr.indexOf(m) === idx);
    return { models, reserveTriggered, previewReady, reserveThreshold };
}

function buildShuffledKeyOrder(length) {
    const order = [];
    for (let i = 0; i < length; i++) order.push(i);
    for (let i = length - 1; i > 0; i--) {
        const j = Math.floor(Math.random() * (i + 1));
        const tmp = order[i];
        order[i] = order[j];
        order[j] = tmp;
    }
    return order;
}

function fetchWithTimeoutAndAbort(url, options, timeoutMs, parentSignal) {
    const controller = new AbortController();
    let timedOut = false;
    const timer = setTimeout(() => {
        timedOut = true;
        controller.abort();
    }, timeoutMs);

    const onParentAbort = () => controller.abort();
    if (parentSignal) {
        if (parentSignal.aborted) {
            clearTimeout(timer);
            controller.abort();
        } else {
            parentSignal.addEventListener("abort", onParentAbort, { once: true });
        }
    }

    return fetch(url, { ...options, signal: controller.signal })
        .catch(err => {
            if (timedOut && err && err.name === "AbortError") {
                err.isTimeout = true;
            }
            throw err;
        })
        .finally(() => {
            clearTimeout(timer);
            if (parentSignal) {
                parentSignal.removeEventListener("abort", onParentAbort);
            }
        });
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

function getModelAttemptPolicy(model, taskType, hasImages, poolSize) {
    const isLite = model.indexOf("lite") !== -1;
    if (isLite) {
        return {
            timeoutMs: hasImages ? 18000 : (taskType === "fast_json" ? 12000 : 14000),
            maxKeysToTry: Math.min(poolSize, 4)
        };
    }
    // gemini-3-flash-preview (hoặc model chủ lực do client chỉ định):
    // Cần ~18.5s cho bài hình đường tròn phức tạp -> đặt 26s, quét tối đa 5 key/lượt tránh đốt cạn bể 9 key
    return {
        timeoutMs: 26000,
        maxKeysToTry: Math.min(poolSize, 5)
    };
}

export default async function handler(req) {
    if (req.method === "OPTIONS") {
        return new Response(null, { status: 204, headers: BASE_CORS });
    }

    const rawKeys = String(process.env.GEMINI_API_KEY || "");
    const keys = rawKeys.split(/[\n,;]+/).map(k => k.trim()).filter(Boolean);

    if (req.method !== "POST") {
        const allModels = [PRIMARY_STRONG_MODEL, LITE_POOL_MODELS[0], LITE_POOL_MODELS[1]];
        const poolHealth = buildPoolHealth(keys, allModels);
        const reserveThreshold = getReserveThreshold(keys.length);
        const previewReady = poolHealth[PRIMARY_STRONG_MODEL].ready;
        return jsonResponse({
            status: "ok",
            service: "EduMaster Vercel Edge V4.6 (sin1)",
            keyCount: keys.length,
            reserveStatus: {
                active: previewReady <= reserveThreshold,
                previewReady,
                reserveThreshold
            },
            poolHealth
        }, 200);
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

    if (keys.length === 0) {
        return jsonResponse({ status: "error", error: "Chưa cấu hình GEMINI_API_KEY trên Vercel." }, 500);
    }

    const now = Date.now();
    if (cooldownMap.size > 100) {
        for (const [k, entry] of cooldownMap.entries()) {
            if (!entry || entry.until <= now) cooldownMap.delete(k);
        }
    }

    const wantStream = body.stream === true;
    const taskType = String(body.taskType || "heavy_author");
    const clientPreferred = String(body.preferredModel || "").trim();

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

    const routing = resolveModelOrder(taskType, hasImages, clientPreferred, keys, now);
    const models = routing.models;
    const keyOrder = buildShuffledKeyOrder(keys.length);
    const reqStart = Date.now();
    const maxTotalMs = 45000;
    const trace = [];
    if (routing.reserveTriggered) {
        trace.push({
            m: PRIMARY_STRONG_MODEL,
            k: "reserve",
            s: "RESERVED",
            ready: routing.previewReady,
            threshold: routing.reserveThreshold
        });
    }
    const clientSignal = req.signal || null;

    // ========================================================================
    // NHÁNH 1: STREAMING SSE TỨC THÌ (TRẢ HEADER TRONG 5ms -> CHỐNG 504)
    // ========================================================================
    if (wantStream) {
        const encoder = new TextEncoder();
        const decoder = new TextDecoder("utf-8");
        let streamClosed = false;

        const stream = new ReadableStream({
            async start(controller) {
                const safeEnqueue = (str) => {
                    if (streamClosed) return;
                    try {
                        controller.enqueue(encoder.encode(str));
                    } catch (e) {
                        streamClosed = true;
                    }
                };
                const safeClose = () => {
                    if (streamClosed) return;
                    streamClosed = true;
                    try {
                        controller.close();
                    } catch (e) {}
                };
                const sendEvent = (obj) => {
                    safeEnqueue(`data: ${JSON.stringify(obj)}\n\n`);
                };

                safeEnqueue(": connected\n\n");

                let lastError = "Tất cả API Key AI đều đang bận.";
                let succeeded = false;

                for (const model of models) {
                    if (succeeded || streamClosed || (clientSignal && clientSignal.aborted)) break;
                    const remBefore = maxTotalMs - (Date.now() - reqStart);
                    if (remBefore < 3500) break;
                    if (model !== models[0] && model.indexOf("lite") === -1 && remBefore < 12000) continue;

                    const policy = getModelAttemptPolicy(model, taskType, hasImages, keys.length);
                    const generationConfig = buildGenerationConfig(model, taskType, temperature, maxOutputTokens);
                    const reqPayload = {
                        contents: [{ role: "user", parts: userParts }],
                        generationConfig
                    };
                    if (sysInstruction) {
                        reqPayload.systemInstruction = { parts: [{ text: sysInstruction }] };
                    }

                    let tried = 0;
                    let skippedCount = 0;
                    let minRetryMs = Infinity;
                    const skipReasons = {};

                    for (let idx = 0; idx < keyOrder.length && tried < policy.maxKeysToTry; idx++) {
                        if (streamClosed || (clientSignal && clientSignal.aborted)) break;
                        const remainingMs = maxTotalMs - (Date.now() - reqStart);
                        if (remainingMs < 3500) break;

                        const keyIdx = keyOrder[idx];
                        const apiKey = keys[keyIdx];
                        const keyTag = "k" + (keyIdx + 1);
                        const pairId = `${apiKey.slice(-6)}_${model}`;
                        const checkNow = Date.now();
                        const cd = getActiveCooldown(pairId, checkNow);
                        if (cd) {
                            skippedCount++;
                            skipReasons[cd.reason] = (skipReasons[cd.reason] || 0) + 1;
                            const remCd = cd.until - checkNow;
                            if (remCd < minRetryMs) minRetryMs = remCd;
                            continue;
                        }
                        tried++;

                        const tAttempt = Date.now();
                        const curTimeoutMs = Math.min(policy.timeoutMs, remainingMs);
                        safeEnqueue(`: trying ${model}\n\n`);
                        const endpoint = `https://generativelanguage.googleapis.com/v1beta/models/${model}:streamGenerateContent?alt=sse&key=${apiKey}`;

                        const sseCtrl = new AbortController();
                        let timedOut = false;
                        const sseTimer = setTimeout(() => {
                            timedOut = true;
                            sseCtrl.abort();
                        }, curTimeoutMs);
                        const onClientAbort = () => sseCtrl.abort();
                        if (clientSignal) {
                            clientSignal.addEventListener("abort", onClientAbort, { once: true });
                        }
                        let emittedAny = false;

                        try {
                            const apiRes = await fetch(endpoint, {
                                method: "POST",
                                headers: { "Content-Type": "application/json" },
                                body: JSON.stringify(reqPayload),
                                signal: sseCtrl.signal
                            });

                            if (apiRes.status === 429) {
                                const e429 = await apiRes.json().catch(() => ({}));
                                const info429 = classify429Error(e429);
                                trace.push({ m: model, k: keyTag, s: info429.traceStatus, ms: Date.now() - tAttempt });
                                setCooldown(pairId, info429.cooldownMs, info429.reason);
                                lastError = `${info429.traceStatus} (${model}, pool=${keys.length})${info429.shortMsg}`;
                                continue;
                            }
                            if (apiRes.status === 404) {
                                trace.push({ m: model, k: keyTag, s: 404, ms: Date.now() - tAttempt });
                                setCooldown(pairId, NOT_FOUND_COOLDOWN_MS, "404");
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
                                    setCooldown(pairId, NOT_FOUND_COOLDOWN_MS, "invalid");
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

                            const processSseLine = (rawLine) => {
                                const line = rawLine.trim();
                                if (!line.startsWith("data:")) return;
                                const jsonStr = line.slice(5).trim();
                                if (!jsonStr || jsonStr === "[DONE]") return;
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
                            };

                            while (true) {
                                const { done, value } = await reader.read();
                                if (done) {
                                    buf += decoder.decode();
                                    if (buf.trim()) processSseLine(buf);
                                    break;
                                }
                                buf += decoder.decode(value, { stream: true });
                                const lines = buf.split("\n");
                                buf = lines.pop() || "";
                                for (const rawLine of lines) {
                                    processSseLine(rawLine);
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
                            if (clientSignal && clientSignal.aborted && !timedOut) {
                                break;
                            }
                            if (err.name === "AbortError") {
                                trace.push({ m: model, k: keyTag, s: "TIMEOUT", ms: Date.now() - tAttempt });
                                setCooldown(pairId, TIMEOUT_COOLDOWN_MS, "timeout");
                                lastError = `Model ${model} chậm quá ${Math.round(curTimeoutMs / 1000)}s`;
                                break;
                            }
                            trace.push({ m: model, k: keyTag, s: "ERR", ms: Date.now() - tAttempt });
                            lastError = err.message || "Lỗi mạng AI.";
                        } finally {
                            clearTimeout(sseTimer);
                            if (clientSignal) {
                                clientSignal.removeEventListener("abort", onClientAbort);
                            }
                        }
                    }

                    if (!succeeded && tried === 0 && skippedCount > 0) {
                        trace.push({
                            m: model,
                            k: "pool",
                            s: "COOLDOWN",
                            skipped: skippedCount,
                            reasons: skipReasons,
                            minRetrySec: isFinite(minRetryMs) ? Math.max(1, Math.ceil(minRetryMs / 1000)) : 0
                        });
                    }
                }

                if (!succeeded && !(clientSignal && clientSignal.aborted)) {
                    sendEvent({ error: lastError, trace });
                }
                safeEnqueue("data: [DONE]\n\n");
                safeClose();
            },
            cancel() {
                streamClosed = true;
            }
        });

        return new Response(stream, { status: 200, headers: SSE_HEADERS });
    }

    // ========================================================================
    // NHÁNH 2: CHUNKED JSON HEARTBEAT (CHO VẼ HÌNH [GEOM], APP CŨ, ADMIN, ARENA & SAFARI iOS 12)
    // ========================================================================
    const encoder = new TextEncoder();
    let jsonStreamClosed = false;
    let heartbeatTimer = null;

    const jsonStream = new ReadableStream({
        async start(controller) {
            const safeEnqueue = (str) => {
                if (jsonStreamClosed) return;
                try {
                    controller.enqueue(encoder.encode(str));
                } catch (e) {
                    jsonStreamClosed = true;
                }
            };
            const finishJson = (payloadObj) => {
                if (heartbeatTimer) {
                    clearInterval(heartbeatTimer);
                    heartbeatTimer = null;
                }
                if (jsonStreamClosed) return;
                try {
                    controller.enqueue(encoder.encode(JSON.stringify(payloadObj)));
                    jsonStreamClosed = true;
                    controller.close();
                } catch (e) {
                    jsonStreamClosed = true;
                }
            };

            // Byte mở màn (~5ms): ép flush HTTP 200 + CORS headers xuống Client ngay lập tức
            safeEnqueue("                                \n");
            heartbeatTimer = setInterval(() => {
                if (jsonStreamClosed || (clientSignal && clientSignal.aborted)) {
                    clearInterval(heartbeatTimer);
                    heartbeatTimer = null;
                    return;
                }
                safeEnqueue(" \n");
            }, 4000);

            let lastError = "Tất cả API Key AI đều đang bận.";

            try {
                for (const model of models) {
                    if (jsonStreamClosed || (clientSignal && clientSignal.aborted)) break;
                    const remBefore = maxTotalMs - (Date.now() - reqStart);
                    if (remBefore < 3500) break;
                    if (model !== models[0] && model.indexOf("lite") === -1 && remBefore < 12000) continue;

                    const policy = getModelAttemptPolicy(model, taskType, hasImages, keys.length);
                    const generationConfig = buildGenerationConfig(model, taskType, temperature, maxOutputTokens);
                    const reqPayload = {
                        contents: [{ role: "user", parts: userParts }],
                        generationConfig
                    };
                    if (sysInstruction) {
                        reqPayload.systemInstruction = { parts: [{ text: sysInstruction }] };
                    }

                    let tried = 0;
                    let skippedCount = 0;
                    let minRetryMs = Infinity;
                    const skipReasons = {};

                    for (let idx = 0; idx < keyOrder.length && tried < policy.maxKeysToTry; idx++) {
                        if (jsonStreamClosed || (clientSignal && clientSignal.aborted)) break;
                        const remainingMs = maxTotalMs - (Date.now() - reqStart);
                        if (remainingMs < 3500) break;

                        const keyIdx = keyOrder[idx];
                        const apiKey = keys[keyIdx];
                        const keyTag = "k" + (keyIdx + 1);
                        const pairId = `${apiKey.slice(-6)}_${model}`;
                        const checkNow = Date.now();
                        const cd = getActiveCooldown(pairId, checkNow);
                        if (cd) {
                            skippedCount++;
                            skipReasons[cd.reason] = (skipReasons[cd.reason] || 0) + 1;
                            const remCd = cd.until - checkNow;
                            if (remCd < minRetryMs) minRetryMs = remCd;
                            continue;
                        }
                        tried++;

                        const tAttempt = Date.now();
                        const curTimeoutMs = Math.min(policy.timeoutMs, remainingMs);
                        const endpoint = `https://generativelanguage.googleapis.com/v1beta/models/${model}:generateContent?key=${apiKey}`;

                        try {
                            const apiRes = await fetchWithTimeoutAndAbort(endpoint, {
                                method: "POST",
                                headers: { "Content-Type": "application/json" },
                                body: JSON.stringify(reqPayload)
                            }, curTimeoutMs, clientSignal);

                            if (apiRes.status === 429) {
                                const e429 = await apiRes.json().catch(() => ({}));
                                const info429 = classify429Error(e429);
                                trace.push({ m: model, k: keyTag, s: info429.traceStatus, ms: Date.now() - tAttempt });
                                setCooldown(pairId, info429.cooldownMs, info429.reason);
                                lastError = `${info429.traceStatus} (${model}, pool=${keys.length})${info429.shortMsg}`;
                                continue;
                            }
                            if (apiRes.status === 404) {
                                trace.push({ m: model, k: keyTag, s: 404, ms: Date.now() - tAttempt });
                                setCooldown(pairId, NOT_FOUND_COOLDOWN_MS, "404");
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
                                    finishJson({ status: "error", code: "REGION_BLOCKED", error: errMsg, trace });
                                    return;
                                }
                                if (/API_KEY|key not valid|permission/i.test(errMsg)) {
                                    setCooldown(pairId, NOT_FOUND_COOLDOWN_MS, "invalid");
                                    continue;
                                }
                                break;
                            }
                            if (!apiRes.ok) {
                                trace.push({ m: model, k: keyTag, s: apiRes.status, ms: Date.now() - tAttempt });
                                lastError = `HTTP ${apiRes.status} (${model})`;
                                continue;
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
                                finishJson({
                                    status: "success",
                                    text,
                                    model,
                                    truncated: candidate?.finishReason === "MAX_TOKENS",
                                    source: "vercel-edge-sin1",
                                    trace
                                });
                                return;
                            }
                            trace.push({ m: model, k: keyTag, s: "EMPTY", ms: Date.now() - tAttempt });
                            lastError = data?.error?.message || "Phản hồi AI rỗng.";
                        } catch (err) {
                            if (clientSignal && clientSignal.aborted && !err.isTimeout) {
                                break;
                            }
                            if (err.name === "AbortError") {
                                trace.push({ m: model, k: keyTag, s: "TIMEOUT", ms: Date.now() - tAttempt });
                                setCooldown(pairId, TIMEOUT_COOLDOWN_MS, "timeout");
                                lastError = `Quá thời gian chờ AI (${Math.round(curTimeoutMs / 1000)}s - ${model}).`;
                                break;
                            }
                            trace.push({ m: model, k: keyTag, s: "ERR", ms: Date.now() - tAttempt });
                            lastError = err.message || "Lỗi mạng AI.";
                        }
                    }

                    if (tried === 0 && skippedCount > 0) {
                        trace.push({
                            m: model,
                            k: "pool",
                            s: "COOLDOWN",
                            skipped: skippedCount,
                            reasons: skipReasons,
                            minRetrySec: isFinite(minRetryMs) ? Math.max(1, Math.ceil(minRetryMs / 1000)) : 0
                        });
                    }
                }

                finishJson({ status: "error", code: "NODE_EXHAUSTED", error: lastError, trace });
            } finally {
                if (heartbeatTimer) {
                    clearInterval(heartbeatTimer);
                    heartbeatTimer = null;
                }
            }
        },
        cancel() {
            jsonStreamClosed = true;
            if (heartbeatTimer) {
                clearInterval(heartbeatTimer);
                heartbeatTimer = null;
            }
        }
    });

    return new Response(jsonStream, { status: 200, headers: CHUNKED_JSON_HEADERS });
}
