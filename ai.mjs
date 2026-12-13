// KI-Anbindung über das Neon AI Gateway.
// Liest NEON_AI_GATEWAY_BASE_URL und NEON_AI_GATEWAY_TOKEN aus der Umgebung
// (lokal aus .env.local, die `neon deploy` schreibt; auf dem Server als Umgebungsvariablen).
import { neon } from "@neon/ai-sdk-provider";
import { generateText } from "ai";

export const DEFAULT_MODEL = "claude-haiku-4-5";

function gateway() {
  const base = process.env.NEON_AI_GATEWAY_BASE_URL;
  const token = process.env.NEON_AI_GATEWAY_TOKEN;
  if (!base || !token) throw new Error("NEON_AI_GATEWAY_BASE_URL / NEON_AI_GATEWAY_TOKEN fehlen");
  return { base: base.replace(/\/$/, ""), token };
}

// Alle Modelle, die dieser Neon-Zweig kennt (mit enabled / unavailable_reason).
export async function listModels() {
  const { base, token } = gateway();
  const res = await fetch(`${base}/v1/models`, { headers: { Authorization: `Bearer ${token}` } });
  if (!res.ok) throw new Error(`/v1/models antwortete ${res.status}`);
  const body = await res.json();
  return body.data || [];
}

// Ein einfacher Modell-Aufruf: Frage rein, Text raus.
export async function ask(prompt, model = DEFAULT_MODEL) {
  gateway();
  const { text } = await generateText({ model: neon(model), prompt, maxOutputTokens: 200 });
  return text.trim();
}
