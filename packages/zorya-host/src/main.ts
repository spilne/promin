import { createReferenceDatabase, createReferenceHost, runReferenceMigrations } from "./host.ts";
import { startTelemetry } from "./otel.ts";
import { loadReferenceHostSettings } from "./settings.ts";

const settings = loadReferenceHostSettings();
const database = createReferenceDatabase(settings);
if (settings.migrateOnly) {
  try {
    await runReferenceMigrations(settings, database);
  } finally {
    await database.close();
  }
  process.exit(0);
}

const telemetry = startTelemetry();
let host: Awaited<ReturnType<typeof createReferenceHost>>;
try {
  host = await createReferenceHost(settings, database);
  const listening = host.server.listen({ port: settings.port, hostname: settings.hostname });
  await host.server.ready();
  console.log(JSON.stringify({ level: "info", msg: "zorya.ready", port: listening.port }));
} catch (error) {
  await Promise.allSettled([database.close(), telemetry.shutdown()]);
  throw error;
}

let stopping = false;
const shutdown = async () => {
  if (stopping) return;
  stopping = true;
  await host.close();
  await telemetry.shutdown();
  process.exit(0);
};
process.on("SIGTERM", () => void shutdown());
process.on("SIGINT", () => void shutdown());
