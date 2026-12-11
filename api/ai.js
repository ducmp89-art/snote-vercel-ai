// ============================================================================
// EDUMASTER 2026 - VERCEL AI GATEWAY (SINGAPORE / US NODE)
// Hỗ trợ chia tải 6 API Key, Cooldown 429, Vision OCR & trần 8192-12288 tokens
// ============================================================================

const cooldownMap = new Map();
const COOLDOWN_MS = 10 * 60 * 1000;

export default async function handler(req, res) {
    res.setHeader("Access-Control-Allow-Origin", "*");
    res.setHeader("Access-Control-Allow-Methods", "GET, POST, OPTIONS");
    res.setHeader("Access-Control-Allow-Headers", "Content-Type, Authorization");

    if (req.method === "OPTIONS") return res.status(204).end();
    if (req.method !== "POST") {
        return res.status(200).json({ status: "ok", service: "EduMaster Vercel Node (sin1)" });
    }

    const body = (typeof req.body === "string") ? JSON.parse(req.body || "{}") : (req.body || {});
    const promptText = String(body.prompt || "").trim();
    if (!promptText) {
        return res.status(400).json({ status: "error", error: "Thiếu prompt." });
    }

    const rawKeys = String(process.env.GEMINI_API_KEY || "");
    const keys = rawKeys.split(/[\n,;]+/).map(k => k.trim()).filter(Boolean);
    if (keys.length === 0) {
        return res.status(500).json({ status: "error", error: "Chưa cấu hình GEMINI_API_KEY trên Vercel." });
    }

    const preferredModel = String(process.env.GEMINI_MODEL || "").trim();
    const models = [preferredModel, "gemini-3.8-flash", "gemini-3.6-flash", "gemini-3.5-flash-lite"]
        .filter((m, idx, arr) => m && arr.indexOf(m) === idx);

    const sysInstruction = String(body.systemInstruction || "");
    const temperature = typeof body.temperature === "number" ? body.temperature : 0.35;
    const maxOutputTokens = (typeof body.maxOutputTokens === "number" && body.maxOutputTokens >= 1024)
        ? Math.min(12288, Math.floor(body.maxOutputTokens))
        : 8192;

    const userParts = [{ text: promptText }];
    if (Array.isArray(body.images)) {
        body.images.forEach(img => {
            if (!img || !img.dataUrl) return;
            const m = String(img.dataUrl).match(/^data:(image\/[a-zA-Z0-9.+-]+);base64,(.+)$/);
            if (m) {
                if (img.label) userParts.push({ text: String(img.label) });
                userParts.push({ inlineData: { mimeType: m[1], data: m[2] } });
            }
        });
    }

    const startIdx = Math.floor(Math.random() * keys.length);
    let lastError = "Tất cả API Key AI đều đang bận.";

    for (const model of models) {
        const generationConfig = { temperature, maxOutputTokens };
        if (model.indexOf("2.5") !== -1) {
            generationConfig.thinkingConfig = { thinkingBudget: 512 };
        }
        const reqPayload = {
            contents: [{ role: "user", parts: userParts }],
            generationConfig
        };
        if (sysInstruction) {
            reqPayload.systemInstruction = { parts: [{ text: sysInstruction }] };
        }

        for (let offset = 0; offset < keys.length; offset++) {
            const apiKey = keys[(startIdx + offset) % keys.length];
            const pairId = `${apiKey.slice(-6)}_${model}`;
            if ((cooldownMap.get(pairId) || 0) > Date.now()) continue;

            const endpoint = `https://generativelanguage.googleapis.com/v1beta/models/${model}:generateContent?key=${apiKey}`;
            try {
                const apiRes = await fetch(endpoint, {
                    method: "POST",
                    headers: { "Content-Type": "application/json" },
                    body: JSON.stringify(reqPayload)
                });

                if (apiRes.status === 429) {
                    cooldownMap.set(pairId, Date.now() + COOLDOWN_MS);
                    lastError = `Key giới hạn 429 (${model})`;
                    continue;
                }
                if (apiRes.status === 404 || apiRes.status === 503) {
                    lastError = `Model ${model} tạm không khả dụng (${apiRes.status})`;
                    break;
                }

                const data = await apiRes.json();
                if (apiRes.status === 400) {
                    const errMsg = data?.error?.message || "HTTP 400";
                    lastError = errMsg;
                    if (/location is not supported/i.test(errMsg)) {
                        return res.status(451).json({ status: "error", code: "REGION_BLOCKED", error: errMsg });
                    }
                    if (/API_KEY|key not valid/i.test(errMsg)) continue;
                    break;
                }

                const candidate = data?.candidates?.[0];
                const parts = candidate?.content?.parts || [];
                const text = parts
                    .filter(p => p && !p.thought && typeof p.text === "string")
                    .map(p => p.text)
                    .join("")
                    .trim();

                if (text) {
                    return res.status(200).json({
                        status: "success",
                        text,
                        model,
                        truncated: candidate?.finishReason === "MAX_TOKENS",
                        source: "vercel-sin1"
                    });
                }
                lastError = data?.error?.message || "Phản hồi AI rỗng.";
            } catch (err) {
                lastError = err.message || "Lỗi mạng AI.";
            }
        }
    }

    return res.status(502).json({ status: "error", error: lastError });
}