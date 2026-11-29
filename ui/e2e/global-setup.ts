import { cleanUpAll } from "./stack";

/** Removes what an earlier, interrupted run left behind (containers and walle processes). */
export default async function globalSetup() {
  process.env.WALLE_E2E_RUN = `run-${Date.now()}`;
  await cleanUpAll();
}
