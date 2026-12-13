// Test für das Neon AI Gateway: listet die Modelle des Zweigs und holt eine kurze Antwort.
// Aufruf: node ai-test.mjs   (gibt keine Schlüssel aus)
import { existsSync } from "node:fs";
for (const f of [".env", ".env.local"]) if (existsSync(f)) process.loadEnvFile(f);

const { listModels, ask, DEFAULT_MODEL } = await import("./ai.mjs");

const models = await listModels();
const enabled = models.filter((m) => m.enabled);
console.log(`Modelle auf diesem Zweig: ${models.length}, davon freigeschaltet: ${enabled.length}`);
for (const m of models) {
  console.log(`  ${m.enabled ? "[an] " : "[aus]"} ${m.id.padEnd(28)} ${m.owned_by || ""}${m.enabled ? "" : "  (" + (m.unavailable_reason || "gesperrt") + ")"}`);
}

const pick = (enabled.find((m) => m.id === DEFAULT_MODEL) || enabled.find((m) => /haiku|mini|flash/.test(m.id)) || enabled[0] || {}).id || DEFAULT_MODEL;
console.log(`\nFrage an ${pick} ...`);
try {
  const text = await ask("Antworte in einem kurzen deutschen Satz: Was ist ein Boxfight?", pick);
  console.log(`Antwort: ${text}`);
} catch (e) {
  const status = e.statusCode ? ` (HTTP ${e.statusCode})` : "";
  const body = typeof e.responseBody === "string" ? " " + e.responseBody.slice(0, 300) : "";
  console.log(`Aufruf fehlgeschlagen${status}: ${e.message}${body}`);
  process.exitCode = 1;
}
