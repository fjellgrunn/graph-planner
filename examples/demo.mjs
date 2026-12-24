import { readFileSync } from "node:fs";
import { domain } from "@fjell/schema";
import { execute, memory } from "../dist/index.js";
const load = (n) =>
  JSON.parse(
    readFileSync(new URL("../fixtures/ledger" + n + ".json", import.meta.url)),
  );
const d = domain(load(""));
const result = await execute(
  d,
  load("-readers"),
  load("-query"),
  memory(d, load("-items"), () => true),
);
console.log(JSON.stringify(result, null, 2));
