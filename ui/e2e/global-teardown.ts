import { cleanUpAll } from "./stack";

/** Stops every stack a killed worker could not stop. */
export default async function globalTeardown() {
  await cleanUpAll();
}
