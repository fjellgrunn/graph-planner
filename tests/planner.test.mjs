import { test } from "node:test";
import { strict as a } from "node:assert";
import { readFileSync } from "node:fs";
import { domain } from "@fjell/schema";
import { execute, memory, explain } from "../dist/index.js";
const load = (n) =>
  JSON.parse(
    readFileSync(new URL("../fixtures/" + n + ".json", import.meta.url)),
  );
const d = domain(load("ledger")),
  rows = load("ledger-items"),
  q = load("ledger-query"),
  config = load("ledger-readers");
for (const n of ["cup", "ledger"])
  test(n + " matches the released example graph", async () => {
    const def = domain(load(n)),
      c = load(n + "-readers"),
      r = load(n + "-items"),
      query = load(n + "-query");
    const { stats, data, plan } = await execute(
      def,
      c,
      query,
      memory(def, r, () => true),
    );
    a.deepEqual(data, load(n + "-expected"));
    a.deepEqual(plan, explain(def, c, query));
    a.ok(stats.calls <= plan.maxCalls && stats.rows <= plan.maxRows);
    if (n === "ledger") {
      a.deepEqual(stats, { calls: 4, rows: 5, reused: 1 });
      a.equal(plan.maxRows, 26);
      a.equal(plan.maxDepth, 3);
      a.equal(plan.steps.at(-1).strategy, "document/keys");
    }
  });
test("call, depth, row and unsupported backend fail before authorization or I/O", async () => {
  let reads = 0;
  const reader = {
    allow() {
      reads++;
      return true;
    },
    read() {
      reads++;
      return [];
    },
  };
  for (const limits of [{ calls: 3 }, { depth: 2 }, { rows: 25 }])
    await a.rejects(execute(d, config, q, reader, limits), { code: "BUDGET" });
  const c = structuredClone(config);
  c.adapters.entry.page = "none";
  await a.rejects(execute(d, c, q, reader), { code: "UNSUPPORTED" });
  a.equal(reads, 0);
  c.adapters.entry.page = "each";
  a.equal(explain(d, c, q).maxCalls, 5);
  c.adapters.merchant.batch = 1;
  a.equal(explain(d, c, q).maxCalls, 14);
});
test("filter and policy run before paging, hidden references resolve empty", async () => {
  const query = structuredClone(q),
    entries = query.expand.statements.expand.entries;
  entries.limit = 1;
  const run = async (allow) =>
    (await execute(d, config, query, memory(d, rows, allow))).data.edges
      .statements.nodes[0].edges.entries;
  a.equal((await run(() => true)).nextOffset, 1);
  const v = await run(
    (k) => k.kt !== "merchant" && !(k.kt === "entry" && k.pk === 0),
  );
  a.equal(v.nextOffset, null);
  a.equal(v.nodes[0].key.pk, 1);
  a.deepEqual(v.nodes[0].edges.merchant.nodes, []);
  entries.where = { category: "maps" };
  a.equal((await run(() => true)).nodes[0].key.pk, 1);
  const hidden = await execute(
    d,
    config,
    query,
    memory(d, rows, () => false),
  );
  a.equal(hidden.data, null);
  a.equal(hidden.stats.calls, 0);
});
test("cross-parent rows and invalid projections rejected", async () => {
  const reader = memory(d, rows, () => true);
  for (const reply of [[rows[1]], [rows[0], rows[0]], [{ key: rows[0].key }]])
    await a.rejects(execute(d, config, q, { ...reader, read: () => reply }), {
      code: "READER",
    });
  const wrong = { ...rows[2], key: structuredClone(rows[2].key) };
  wrong.key.loc[1].lk = "other";
  await a.rejects(
    execute(d, config, q, {
      ...reader,
      read: (request) =>
        request.step.kind === "entry" ? [wrong] : reader.read(request),
    }),
    { code: "READER" },
  );
});
test("page limits partition by full parent and include one lookahead", async () => {
  const extra = structuredClone(rows.slice(1, 4));
  extra[0].key.pk = "next";
  for (const e of extra.slice(1)) e.key.loc[0].lk = "next";
  const query = structuredClone(q);
  query.expand.statements.expand.entries.limit = 1;
  const reader = memory(d, [...rows, ...extra], () => true);
  const result = await execute(d, config, query, reader);
  const pages = result.data.edges.statements.nodes.map((s) => s.edges.entries);
  a.deepEqual(
    pages.map((e) => e.nextOffset),
    [1, 1],
  );
  a.deepEqual(
    pages.map((e) => e.nodes[0].key.loc[0].lk),
    ["2026-11", "next"],
  );
});
test("reject malformed inputs and incorrect routing definitions", () => {
  for (const patch of [
    { root: { kt: "account", pk: 0 } },
    { select: ["label", "label"] },
    { where: {} },
    { expand: { wrong: {} } },
    { select: ["toString"] },
  ])
    a.throws(() => explain(d, config, { ...q, ...patch }), { code: "QUERY" });
  const c = structuredClone(config);
  c.sources.entry.edges.merchant.target = "account";
  a.throws(() => explain(d, c, q), { code: "CONFIG" });
  a.throws(() => explain(d, config, q, { rows: 0 }), { code: "CONFIG" });
});
test("scalar filters are independent of the legacy graph literal boundary", async () => {
  for (const value of ["", "a".repeat(257), "😀".repeat(256)]) {
    const data = structuredClone(rows),
      query = structuredClone(q);
    data[2].category = value;
    query.expand.statements.expand.entries.where = { category: value };
    const result = await execute(
      d,
      config,
      query,
      memory(d, data, () => true),
    );
    const page = result.data.edges.statements.nodes[0].edges.entries;
    a.deepEqual(
      page.nodes.map((n) => n.key.pk),
      [0],
    );
    const legacy = () => explain(d, config, query, { literals: "graph" });
    if (Array.from(value).length === 256) a.doesNotThrow(legacy);
    else a.throws(legacy, { code: "QUERY" });
  }
});

test("one query cannot combine different versions of the same Item", async () => {
  const c = load("ledger-readers");
  c.sources.account.edges.recent = c.sources.account.edges.statements;
  const edge = { select: ["status"], limit: 1 };
  const query = {
    root: q.root,
    select: [],
    expand: { recent: edge, statements: edge },
  };
  const base = memory(d, rows, () => true);
  function via(change) {
    return {
      ...base,
      read: async (req) => {
        const result = await base.read(req);
        if (req.step.path === "$.statements") {
          result[0] = Object.fromEntries(Object.entries(result[0]).reverse());
          if (change) result[0].status = "closed";
        }
        return result;
      },
    };
  }
  const ok = await execute(d, c, query, via(false));
  a.deepEqual(ok.data.edges.recent, ok.data.edges.statements);
  await a.rejects(execute(d, c, query, via(true)), (e) => e.code === "READER");
});
test("a key reached through a child page can be reused in a parent lookup", async () => {
  const query = load("ledger-query");
  query.expand.statements.expand.entries.expand = {
    statement: { select: ["status"] },
  };
  const output = await execute(
    d,
    config,
    query,
    memory(d, rows, () => true),
  );
  a.equal(output.stats.calls, 3);
  a.equal(output.stats.reused, 2);
  a.equal(
    output.data.edges.statements.nodes[0].edges.entries.nodes[1].edges.statement
      .nodes[0].fields.status,
    "open",
  );
});
