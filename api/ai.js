// ============================================================================
// EDUMASTER 2026 - VERCEL EDGE AI GATEWAY V4.2 (SINGAPORE SIN1)
// Kỹ thuật: Instant SSE Response (trả header trong 5ms -> chống 504 Timeout)
//           + Smart 3-Tier Routing (6-Key Pool) + Deep Reasoning + Vision OCR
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
    const generationConfig = { temperature, maxOutputTokens };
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
        return jsonResponse({ status: "ok", service: "EduMaster Vercel Edge V4.2 (sin1)" }, 200);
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
    const reasoningModel = String(process.env.GEMINI_REASONING_MODEL || "gemini-3.8-flash").trim();

    // Phân tầng 3 cấp chuẩn Free Tier thực tế (đã loại bỏ hoàn toàn model 404 và limit: 0)
    const rawModels = taskType === "deep_reasoning"
        ? [reasoningModel, "gemini-3.8-flash", "gemini-3.7-flash", "gemini-3.6-flash", "gemini-3-flash-preview", "gemini-3.5-flash", "gemini-3.5-flash-lite"]
        : (taskType === "fast_json"
            ? ["gemini-3.5-flash-lite", "gemini-3.1-flash-lite", "gemini-3-flash-preview", preferredModel]
            : [preferredModel, "gemini-3.8-flash", "gemini-3.7-flash", "gemini-3.6-flash", "gemini-3-flash-preview", "gemini-3.5-flash", "gemini-3.5-flash-lite", "gemini-3.1-flash-lite"]);
        const kIdx = Math.max(0, Math.min(keys.length - 1, Number(body.keyIndex) || 0));
        const apiKey = keys[kIdx];
        const results = await Promise.all(testModels.map(async (m) => {
            const url = `https://generativelanguage.googleapis.com/v1beta/models/${m}:generateContent?key=${apiKey}`;
            try {
                const r = await fetchWithTimeout(url, {
                    method: "POST",
                    headers: { "Content-Type": "application/json" },
                    body: JSON.stringify({
                        contents: [{ role: "user", parts: [{ text: "1+1=?" }] }],
                        generationConfig: { maxOutputTokens: 256, temperature: 0 }
                    })
                }, 8000);
                if (r.ok) return { model: m, status: 200, ok: true };
                const d = await r.json().catch(() => ({}));
                return { model: m, status: r.status, ok: false, error: String(d?.error?.message || r.statusText).slice(0, 500) };
            } catch (e) {
                return { model: m, status: 0, ok: false, error: e.name === "AbortError" ? "Timeout 8s" : e.message };
            }
        }));
        return jsonResponse({ status: "ok", keyCount: keys.length, testedKeyIndex: kIdx, results }, 200);
    }

    const now = Date.now();
    if (cooldownMap.size > 80) {
        for (const [k, exp] of cooldownMap.entries()) {
            if (exp <= now) cooldownMap.delete(k);
        }
    }

    const wantStream = body.stream === true;
    const taskType = String(body.taskType || "heavy_author");
    const envPreferred = String(process.env.GEMINI_MODEL || "gemini-3.8-flash").trim();
    const clientPreferred = String(body.preferredModel || "").trim();
    const preferredModel = clientPreferred || envPreferred || "gemini-3.8-flash";
    const reasoningModel = String(process.env.GEMINI_REASONING_MODEL || "gemini-3.1-pro-preview").trim();

    // Phân tầng 3 cấp chuẩn danh sách 50 model thực tế trên tài khoản
    const rawModels = taskType === "deep_reasoning"
        ? [reasoningModel, "gemini-3.1-pro-preview", "gemini-2.5-pro", preferredModel, "gemini-3.8-flash", "gemini-2.5-flash", "gemini-3.5-flash"]
        : (taskType === "fast_json"
            ? ["gemini-3.5-flash-lite", "gemini-3.1-flash-lite", preferredModel, "gemini-3.8-flash"]
            : [preferredModel, "gemini-3.8-flash", "gemini-3.7-flash", "gemini-3.6-flash", "gemini-3.5-flash", "gemini-3.5-flash-lite"]);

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

    const maxKeysToTry = Math.min(keys.length, 6);
    const startIdx = Math.floor(Math.random() * keys.length);

    // ========================================================================
    // NHÁNH 1: STREAMING SSE TỨC THÌ (TRẢ HEADER TRONG 5ms -> CHỐNG 504)
    // ========================================================================
    if (wantStream) {
        const encoder = new TextEncoder();
        const decoder = new TextDecoder("utf-8");
        const attemptTimeoutMs = taskType === "deep_reasoning" ? 26000 : (hasImages ? 22000 : 12000);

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
                        const apiKey = keys[(startIdx + offset) % keys.length];
                        const pairId = `${apiKey.slice(-6)}_${model}`;
                        if ((cooldownMap.get(pairId) || 0) > Date.now()) continue;
                        tried++;

                        controller.enqueue(encoder.encode(`: trying ${model}\n\n`));
                        const endpoint = `https://generativelanguage.googleapis.com/v1beta/models/${model}:streamGenerateContent?alt=sse&key=${apiKey}`;

                        try {
                            const apiRes = await fetchWithTimeout(endpoint, {
                                method: "POST",
                                headers: { "Content-Type": "application/json" },
                                body: JSON.stringify(reqPayload)
                            }, attemptTimeoutMs);

                            if (apiRes.status === 429) {
                                cooldownMap.set(pairId, Date.now() + COOLDOWN_MS);
                                lastError = `Key giới hạn 429 (${model})`;
                                continue;
                            }
                            if (apiRes.status === 404) {
                                // Key cụ thể chưa được mở model này -> thử tiếp key khác trong pool trước khi bỏ model
                                cooldownMap.set(pairId, Date.now() + NOT_FOUND_COOLDOWN_MS);
                                lastError = `Model ${model} không mở trên key này (404)`;
                                continue;
                            }
                            if (apiRes.status === 503) {
                                lastError = `Model ${model} đang quá tải (503)`;
                                break;
                            }
                            if (apiRes.status === 400) {
                                const errData = await apiRes.json().catch(() => ({}));
                                lastError = errData?.error?.message || "HTTP 400";
                                if (/API_KEY|key not valid|permission/i.test(lastError)) {
                                    cooldownMap.set(pairId, Date.now() + NOT_FOUND_COOLDOWN_MS);
                                    continue;
                                }
                                break;
                            }
                            if (!apiRes.ok || !apiRes.body) {
                                lastError = `HTTP ${apiRes.status} (${model})`;
                                continue;
                            }

                            const reader = apiRes.body.getReader();
                            let buf = "";
                            let emittedAny = false;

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
                                                sendEvent({ model });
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
                            lastError = `Luồng rỗng từ ${model}`;
                        } catch (err) {
                            lastError = err.name === "AbortError"
                                ? `Model ${model} chậm quá ${Math.round(attemptTimeoutMs / 1000)}s`
                                : (err.message || "Lỗi mạng AI.");
                        }
                    }
                }

                if (!succeeded) {
                    sendEvent({ error: lastError });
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
        ? 26000
        : (taskType === "fast_json" ? 12000 : (hasImages ? 22000 : 16000));
    let lastError = "Tất cả API Key AI đều đang bận.";

    for (const model of models) {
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
            const apiKey = keys[(startIdx + offset) % keys.length];
            const pairId = `${apiKey.slice(-6)}_${model}`;
            if ((cooldownMap.get(pairId) || 0) > Date.now()) continue;
            tried++;

            const endpoint = `https://generativelanguage.googleapis.com/v1beta/models/${model}:generateContent?key=${apiKey}`;
            try {
                const apiRes = await fetchWithTimeout(endpoint, {
                    method: "POST",
                    headers: { "Content-Type": "application/json" },
                    body: JSON.stringify(reqPayload)
                }, dynamicTimeoutMs);

                if (apiRes.status === 429) {
                    cooldownMap.set(pairId, Date.now() + COOLDOWN_MS);
                    lastError = `Key giới hạn 429 (${model})`;
                    continue;
                }
                if (apiRes.status === 404) {
                    cooldownMap.set(pairId, Date.now() + NOT_FOUND_COOLDOWN_MS);
                    lastError = `Model ${model} không mở trên key này (404)`;
                    continue;
                }
                if (apiRes.status === 503) {
                    lastError = `Model ${model} tạm quá tải (503)`;
                    break;
                }
                if (apiRes.status === 400) {
                    const data = await apiRes.json().catch(() => ({}));
                    const errMsg = data?.error?.message || "HTTP 400";
                    lastError = errMsg;
                    if (/location is not supported/i.test(errMsg)) {
                        return jsonResponse({ status: "error", code: "REGION_BLOCKED", error: errMsg }, 451);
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
                    return jsonResponse({
                        status: "success",
                        text,
                        model,
                        truncated: candidate?.finishReason === "MAX_TOKENS",
                        source: "vercel-edge-sin1"
                    }, 200);
                }
                lastError = data?.error?.message || "Phản hồi AI rỗng.";
            } catch (err) {
                lastError = err.name === "AbortError"
                    ? `Quá thời gian chờ AI (${Math.round(dynamicTimeoutMs / 1000)}s - ${model}).`
                    : (err.message || "Lỗi mạng AI.");
            }
        }
    }

    return jsonResponse({ status: "error", code: "NODE_EXHAUSTED", error: lastError }, 502);
}
