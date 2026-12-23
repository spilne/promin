import { readSettings, secretReader } from "./config.ts";
import { runGateway } from "./gateway.ts";
import { log } from "./log.ts";
import { refreshMirrors } from "./mirror.ts";
import { connect, migrateAll } from "./state.ts";
import { runWorker } from "./worker.ts";

const role = process.argv[2];
switch (role) {
  case "migrate": {
    const settings = readSettings();
    const database = await connect(await secretReader(settings)("DATABASE_URL"));
    await migrateAll({ database, migrationsDir: settings.MIGRATIONS_DIR });
    await database.sql.end();
    log("migrated");
    break;
  }
  case "gateway":
    await runGateway();
    break;
  case "worker":
    await runWorker();
    break;
  case "mirror":
    await refreshMirrors();
    break;
  default:
    throw new Error(`Usage: main.ts migrate|gateway|worker|mirror (got ${role})`);
}
