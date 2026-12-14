// ============================================================================
// EDUMASTER 2026 - VERCEL EDGE AI GATEWAY V4 (SINGAPORE SIN1)
// Chức năng: Edge Runtime (0ms Cold Start, chống 504) + Streaming SSE + Fail-Fast
//            + Smart Tiering (fast_json / heavy_author) + Vision OCR
// ============================================================================

export const config = {
    runtime: "edge",
    regions: ["sin1"]
};

const BASE_CORS = {
    "Access-Control-Allow-Origin": "*",
    "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
    "Access-Control-Allow-Headers": "Content-Type, Authorization"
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

function createGeminiSseTransform() {
    const decoder = new TextDecoder("utf-8");
    const encoder = new TextEncoder();
    let buffer = "";

    function parseAndEmit(lines, controller) {
        for (const rawLine of lines) {
            const line = rawLine.trim();
            if (!line.startsWith("data:")) continue;
            const jsonStr = line.slice(5).trim();
            if (!jsonStr || jsonStr === "[DONE]") continue;
            try {
                const chunk = JSON.parse(jsonStr);
                const candidate = chunk?.candidates?.[0];
                const parts = candidate?.content?.parts || [];
                const text = parts
                    .filter(p => p && !p.thought && typeof p.text === "string")
                    .map(p => p.text)
                    .join("");
                if (text) {
                    controller.enqueue(encoder.encode(`data: ${JSON.stringify({ text })}\n\n`));
                }
                if (candidate?.finishReason === "MAX_TOKENS") {
                    controller.enqueue(encoder.encode(`data: ${JSON.stringify({ truncated: true })}\n\n`));
                }
            } catch (e) {}
        }
    }

    return new TransformStream({
        transform(chunk, controller) {
            buffer += decoder.decode(chunk, { stream: true });
            const lines = buffer.split("\n");
            buffer = lines.pop() || "";
            parseAndEmit(lines, controller);
        },
        flush(controller) {
            if (buffer.trim()) parseAndEmit([buffer], controller);
            controller.enqueue(encoder.encode("data: [DONE]\n\n"));
        }
    });
}

export default async function handler(req) {
    if (req.method === "OPTIONS") {
        return new Response(null, { status: 204, headers: BASE_CORS });
    }

    if (req.method !== "POST") {
        return jsonResponse({ status: "ok", service: "EduMaster Vercel Edge V4 (sin1)" }, 200);
    }

    let body = {};
    try {
        body = await req.json();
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
    if (cooldownMap.size > 50) {
        for (const [k, exp] of cooldownMap.entries()) {
            if (exp <= now) cooldownMap.delete(k);
        }
    }

    const wantStream = body.stream === true;
    const taskType = String(body.taskType || "heavy_author");
    const preferredModel = String(process.env.GEMINI_MODEL || "").trim();

    const rawModels = taskType === "fast_json"
        ? ["gemini-3.5-flash-lite", preferredModel, "gemini-3.8-flash", "gemini-3.6-flash"]
        : [preferredModel, "gemini-3.8-flash", "gemini-3.6-flash", "gemini-3.5-flash-lite"];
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
            if (!img || !img.dataUrl) return;
            const m = String(img.dataUrl).match(/^data:(image\/[a-zA-Z0-9.+-]+);base64,(.+)$/);
            if (m) {
                hasImages = true;
                if (img.label) userParts.push({ text: String(img.label) });
                userParts.push({ inlineData: { mimeType: m[1], data: m[2] } });
            }
        });
    }

    // Fail-Fast Timeout: giữ an toàn dưới trần Edge TTFT (25s)
    const dynamicTimeoutMs = wantStream
        ? (hasImages ? 18000 : 12000)
        : (taskType === "fast_json" ? 15000 : (hasImages ? 22000 : 20000));

    const maxKeysToTry = Math.min(keys.length, 2);
    const startIdx = Math.floor(Math.random() * keys.length);
    let lastError = "Tất cả API Key AI đều đang bận.";

    for (const model of models) {
        const generationConfig = { temperature, maxOutputTokens };
        if (model.indexOf("2.5") !== -1) {
            generationConfig.thinkingConfig = { thinkingBudget: taskType === "fast_json" ? 0 : 512 };
        }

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

            const endpoint = wantStream
                ? `https://generativelanguage.googleapis.com/v1beta/models/${model}:streamGenerateContent?alt=sse&key=${apiKey}`
                : `https://generativelanguage.googleapis.com/v1beta/models/${model}:generateContent?key=${apiKey}`;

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
                if (apiRes.status === 404 || apiRes.status === 503) {
                    lastError = `Model ${model} tạm không khả dụng (${apiRes.status})`;
                    break;
                }

                if (apiRes.status === 400) {
                    const data = await apiRes.json().catch(() => ({}));
                    const errMsg = data?.error?.message || "HTTP 400";
                    lastError = errMsg;
                    if (/location is not supported/i.test(errMsg)) {
                        return jsonResponse({ status: "error", code: "REGION_BLOCKED", error: errMsg }, 451);
                    }
                    if (/API_KEY|key not valid/i.test(errMsg)) continue;
                    break;
                }

                // NHÁNH STREAMING SSE (trả luồng ngay khi nhận byte đầu tiên, không bao giờ 504)
                if (wantStream && apiRes.ok && apiRes.body) {
                    const transformed = apiRes.body.pipeThrough(createGeminiSseTransform());
                    return new Response(transformed, { status: 200, headers: SSE_HEADERS });
                }

                // NHÁNH JSON TRỌN GÓI (tương thích 100% app cũ & iOS 12)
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
                    ? `Quá thời gian chờ AI (${Math.round(dynamicTimeoutMs / 1000)}s).`
                    : (err.message || "Lỗi mạng AI.");
            }
        }
    }

    return jsonResponse({ status: "error", code: "NODE_EXHAUSTED", error: lastError }, 502);
}
