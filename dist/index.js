/** Plan bounded Fjell Graph selections and execute them in storage-sized batches. */
import { identity, key, parent, item, snapshot, domain, } from "@fjell/schema";
export class PlannerError extends Error {
    code;
    constructor(code) {
        super(code);
        this.code = code;
        this.name = "PlannerError";
    }
}
function check(ok, code = "QUERY") {
    if (!ok)
        throw new PlannerError(code);
}
function obj(x) {
    return !!x && typeof x === "object" && !Array.isArray(x);
}
function names(x) {
    return (Array.isArray(x) &&
        Array.from(x).every(name) &&
        new Set(x).size === x.length);
}
function name(x) {
    return (typeof x === "string" &&
        /^[A-Za-z][A-Za-z0-9_]{0,63}$/.test(x) &&
        !Object.hasOwn(Object.prototype, x) &&
        x !== "prototype");
}
function numeric(x, min, max) {
    return (typeof x === "number" && Number.isSafeInteger(x) && x >= min && x <= max);
}
function scalar(x, bounded) {
    return (x === null ||
        typeof x === "boolean" ||
        Number.isSafeInteger(x) ||
        (typeof x === "string" &&
            (!bounded || (x.length > 0 && Array.from(x).length <= 256)) &&
            !/[\u0000\ud800-\udfff]/u.test(x)));
}
function optional(spec, label, fallback) {
    return Object.hasOwn(spec, label) ? spec[label] : fallback;
}
function build(d, readers, query, limits) {
    check(obj(readers) && obj(readers.sources) && obj(readers.adapters), "CONFIG");
    const { sources, adapters } = readers;
    check(obj(limits) &&
        Object.keys(limits).every((k) => ["depth", "rows", "calls", "literals"].includes(k)), "CONFIG");
    const { rows = 500, calls = 32, depth = 5, literals = "field" } = limits;
    check(literals === "field" || literals === "graph", "CONFIG");
    check(numeric(rows, 1, 10000) &&
        numeric(calls, 1, 10000) &&
        numeric(depth, 0, 10), "CONFIG");
    check(obj(query));
    let root;
    try {
        root = key(d, query.root);
    }
    catch {
        throw new PlannerError("QUERY");
    }
    const steps = [];
    let maxRows = 0, maxCalls = 0, maxDepth = 0;
    function visit(kt, x, path, via, width, level) {
        check(level <= depth, "BUDGET");
        const s = sources[kt], a = adapters[kt], kind = d.items[kt];
        check(obj(s) &&
            names(s.fields) &&
            s.fields.every((f) => Object.hasOwn(kind.fields, f)) &&
            names(s.parents) &&
            JSON.stringify(s.parents) === JSON.stringify(kind.parents), "CONFIG");
        const allowed = s.fields, filters = optional(s, "filters", []), links = optional(s, "edges", {});
        check(names(filters) && filters.every((f) => allowed.includes(f)) && obj(links), "CONFIG");
        check(obj(a) &&
            ["sql", "document", "object", "memory"].some((e) => a.engine === e) &&
            numeric(a.batch, 1, 1000) &&
            ["partition", "each", "none"].some((e) => a.page === e), "CONFIG");
        const many = via === "children";
        if (many)
            check(a.page !== "none", "UNSUPPORTED");
        check(obj(x) &&
            Object.keys(x).every((k) => [
                "select",
                "expand",
                ...(many ? ["limit", "offset", "where"] : []),
                ...(level ? [] : ["root"]),
            ].includes(k)));
        check(names(x.select) && x.select.every((f) => allowed.includes(f)));
        const limit = optional(x, "limit", 10), offset = optional(x, "offset", 0), where = optional(x, "where", {}), expand = optional(x, "expand", {});
        check(numeric(limit, 1, 50) &&
            numeric(offset, 0, 1000000) &&
            obj(where) &&
            obj(expand) &&
            Object.entries(where).every(([k, v]) => filters.includes(k) && scalar(v, literals === "graph")));
        const batch = many && a.page === "each" ? 1 : a.batch;
        const step = {
            path,
            kind: kt,
            via,
            strategy: String(a.engine) + "/" + (many ? a.page : "keys"),
            batch,
            inputs: width,
            rows: width * (many ? limit + 1 : 1),
            calls: Math.ceil(width / batch),
        };
        maxRows += step.rows;
        maxCalls += step.calls;
        maxDepth = Math.max(level, maxDepth);
        check(maxRows <= rows && maxCalls <= calls, "BUDGET");
        steps.push(step);
        const edges = {};
        for (const label of Object.keys(expand).sort()) {
            check(name(label) && Object.hasOwn(links, label));
            const link = links[label];
            check(obj(link) && name(link.target) && Object.hasOwn(d.items, link.target), "CONFIG");
            const target = link.target, mode = link.kind;
            check((mode === "children" && d.items[target].parents[0] === kt) ||
                (mode === "parent" && kind.parents[0] === target) ||
                (mode === "ref" && name(link.ref) && kind.refs[link.ref] === target), "CONFIG");
            const next = visit(target, expand[label], path + "." + label, mode, width * (many ? limit : 1), level + 1);
            if (mode === "ref")
                next.ref = link.ref;
            edges[label] = next;
        }
        return {
            step,
            select: [...x.select],
            page: {
                limit: limit + 1,
                offset,
                where: structuredClone(where),
            },
            edges,
        };
    }
    const tree = visit(root.kt, query, "$", "root", 1, 0);
    return { root, tree, plan: { maxRows, maxCalls, maxDepth, steps } };
}
export function explain(d, readers, query, limits = {}) {
    return build(domain(d), readers, query, limits).plan;
}
// Compare complete validated JSON. Object member order is immaterial, but
// the order of the location array is part of an Item's identity.
function same(a, b) {
    if (a === b)
        return true;
    if (Array.isArray(a))
        return (Array.isArray(b) &&
            a.length === b.length &&
            a.every((v, i) => same(v, b[i])));
    return (obj(a) &&
        obj(b) &&
        Object.keys(a).length === Object.keys(b).length &&
        Object.keys(a).every((k) => Object.hasOwn(b, k) && same(a[k], b[k])));
}
function matches(row, page) {
    return Object.entries(page.where).every(([k, v]) => row[k] === v);
}
/** Execute with a fresh per-request identity map. Scope and filter before paging in storage. */
export async function execute(def, readers, query, reader, limits = {}) {
    const d = domain(def), { tree, root, plan } = build(d, readers, query, limits);
    const stats = { calls: 0, rows: 0, reused: 0 }, memo = new Map();
    const allow = (k) => reader.allow(structuredClone(k)) === true;
    async function load(branch, keys) {
        const { step, page } = branch, many = step.via === "children";
        const todo = new Map(), result = new Map();
        for (const k of keys) {
            const id = identity(k);
            if (!allow(k))
                continue;
            if (todo.has(id)) {
                stats.reused++;
                continue;
            }
            if (!many && memo.has(id)) {
                const row = memo.get(id);
                result.set(id, row ? [row] : []);
                stats.reused++;
            }
            else
                todo.set(id, k);
        }
        const list = [...todo.values()];
        for (let i = 0; i < list.length; i += step.batch) {
            const group = list.slice(i, i + step.batch), wanted = new Set(group.map(identity));
            check(++stats.calls <= plan.maxCalls, "BUDGET");
            const raw = await reader.read(structuredClone({ step, keys: group, page: many ? page : null }));
            check(Array.isArray(raw) &&
                raw.length <= group.length * (many ? page.limit : 1), "READER");
            const seen = new Set();
            for (const value of raw) {
                let row;
                try {
                    row = item(d, value);
                }
                catch {
                    throw new PlannerError("READER");
                }
                const id = identity(row.key), owner = many ? parent(row.key) : row.key;
                check(row.key.kt === step.kind &&
                    owner &&
                    wanted.has(identity(owner)) &&
                    !seen.has(id) &&
                    allow(row.key) &&
                    (!many || matches(row, page)), "READER");
                const bucket = identity(owner), found = result.get(bucket) ?? [];
                check(found.length < (many ? page.limit : 1), "READER");
                // Pages can overlap. Never assemble two revisions into one response.
                check(!memo.has(id) || same(memo.get(id), row), "READER");
                memo.set(id, row);
                seen.add(id);
                found.push(row);
                result.set(bucket, found);
                stats.rows++;
            }
            if (!many)
                for (const t of wanted)
                    memo.set(t, result.get(t)?.[0] ?? null);
        }
        return result;
    }
    async function walk(branch, rows) {
        const nodes = rows.map((r) => ({
            key: structuredClone(r.key),
            fields: Object.fromEntries(branch.select.map((f) => [f, r[f]])),
            edges: {},
        }));
        for (const [label, child] of Object.entries(branch.edges)) {
            const via = child.step.via;
            const keys = rows.map((r) => via === "children"
                ? r.key
                : via === "parent"
                    ? parent(r.key)
                    : r.refs[child.ref].key);
            const found = await load(child, keys);
            const parts = keys.map((k) => found.get(identity(k)) ?? []);
            const take = via === "children" ? child.page.limit - 1 : 1;
            const flat = parts.flatMap((rs) => rs.slice(0, take)), sub = await walk(child, flat);
            let cursor = 0;
            parts.forEach((rs, i) => {
                const count = Math.min(take, rs.length), nextOffset = rs.length > take ? child.page.offset + take : null;
                check(nextOffset === null || nextOffset <= 1000000, "BUDGET");
                nodes[i].edges[label] = {
                    nodes: sub.slice(cursor, cursor + count),
                    nextOffset,
                };
                cursor += count;
            });
        }
        return nodes;
    }
    const rows = (await load(tree, [root])).get(identity(root)) ?? [];
    const data = (await walk(tree, rows))[0] ?? null;
    return { plan, stats, data };
}
/** Fixture reader. Input order defines a fixed order for each parent's pages. */
export function memory(d, raw, allow) {
    const rows = snapshot(d, raw), index = new Map(rows.map((r) => [identity(r.key), r])), buckets = new Map();
    for (const row of rows) {
        const p = parent(row.key);
        if (!p)
            continue;
        const token = identity(p), group = buckets.get(token) ?? [];
        group.push(row);
        buckets.set(token, group);
    }
    return {
        allow,
        read({ keys, step, page }) {
            return structuredClone(keys.flatMap((k) => {
                const t = identity(k);
                if (!page) {
                    const row = index.get(t);
                    return row && allow(structuredClone(k)) ? [row] : [];
                }
                return (buckets.get(t) ?? [])
                    .filter((r) => r.key.kt === step.kind &&
                    allow(structuredClone(r.key)) &&
                    matches(r, page))
                    .slice(page.offset, page.offset + page.limit);
            }));
        },
    };
}
