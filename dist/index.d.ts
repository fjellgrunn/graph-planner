/** Plan bounded Fjell Graph selections and execute them in storage-sized batches. */
import { type Domain, type Key, type Snapshot, type Scalar } from "@fjell/schema";
export type Limits = {
    depth?: number;
    rows?: number;
    calls?: number;
    literals?: "graph" | "field";
};
export type Step = {
    path: string;
    kind: string;
    via: "root" | "children" | "ref" | "parent";
    strategy: string;
    batch: number;
    inputs: number;
    rows: number;
    calls: number;
};
interface Page {
    limit: number;
    offset: number;
    where: Record<string, Scalar>;
}
export type Request = {
    step: Step;
    keys: Key[];
    page: Page | null;
};
export interface Reader {
    allow(key: Key): boolean;
    read(request: Request): Snapshot[] | Promise<Snapshot[]>;
}
export interface Node {
    key: Key;
    fields: Record<string, Scalar>;
    edges: Record<string, {
        nodes: Node[];
        nextOffset: number | null;
    }>;
}
export declare class PlannerError extends Error {
    readonly code: "QUERY" | "CONFIG" | "BUDGET" | "UNSUPPORTED" | "READER";
    constructor(code: "QUERY" | "CONFIG" | "BUDGET" | "UNSUPPORTED" | "READER");
}
export declare function explain(d: Domain, readers: unknown, query: unknown, limits?: Limits): {
    maxRows: number;
    maxCalls: number;
    maxDepth: number;
    steps: Step[];
};
/** Execute with a fresh per-request identity map. Scope and filter before paging in storage. */
export declare function execute(def: Domain, readers: unknown, query: unknown, reader: Reader, limits?: Limits): Promise<{
    plan: {
        maxRows: number;
        maxCalls: number;
        maxDepth: number;
        steps: Step[];
    };
    stats: {
        calls: number;
        rows: number;
        reused: number;
    };
    data: Node | null;
}>;
/** Fixture reader. Input order defines a fixed order for each parent's pages. */
export declare function memory(d: Domain, raw: unknown, allow: Reader["allow"]): Reader;
export {};
