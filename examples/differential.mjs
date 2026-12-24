// Supply the built entry point of the pinned public Graph API checkout.
import { readFileSync } from "node:fs";
import { strict as assert } from "node:assert";
import { pathToFileURL } from "node:url";
import { domain } from "@fjell/schema";
import { memory, execute } from "../dist/index.js";
const load = (n) =>
  JSON.parse(
    readFileSync(new URL("../fixtures/" + n + ".json", import.meta.url)),
  );
const { createGraph } = await import(pathToFileURL(process.argv[2]).href);
for (const name of ["ledger", "cup"]) {
  const config = load(name + "-readers"),
    d = domain(load(name)),
    query = load(name + "-query");
  const reader = memory(d, load(name + "-items"), () => true);
  const sources = Object.fromEntries(
    Object.entries(config.sources).map(([kind, s]) => [
      kind,
      {
        ...s,
        getMany: async (keys) =>
          reader.read({ keys, step: { kind }, page: null }),
        children: async (keys, page) =>
          reader.read({ keys, step: { kind }, page }),
      },
    ]),
  );
  const reference = await createGraph({ sources, canRead: () => true }).query(
    query,
    {},
  );
  const planned = await execute(d, config, query, reader);
  assert.deepEqual(planned.data, reference);
  console.log(name, planned.stats);
}
