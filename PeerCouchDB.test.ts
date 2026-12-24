import { join } from "@std/path";
import { LOG_LEVEL_NOTICE } from "octagonal-wheels/common/logger";
import { serialized } from "octagonal-wheels/concurrency/lock";
import type { DispatchFun } from "./Peer.ts";
import { PeerCouchDB } from "./PeerCouchDB.ts";
import { PeerStorage } from "./PeerStorage.ts";
import { Hub } from "./Hub.ts";
import type { FileData, PeerCouchDBConf, PeerStorageConf } from "./types.ts";

function assertEquals<T>(actual: T, expected: T, message: string) {
    if (actual !== expected) {
        throw new Error(`${message}\nactual=${String(actual)}\nexpected=${String(expected)}`);
    }
}

function assert(condition: unknown, message: string) {
    if (!condition) throw new Error(message);
}

function makeSource(dispatcher: DispatchFun, overrides: Partial<PeerCouchDBConf> = {}) {
    const config: PeerCouchDBConf = {
        type: "couchdb",
        name: `test-source-${crypto.randomUUID()}`,
        baseDir: "",
        url: "http://127.0.0.1:1",
        database: "unused",
        username: "",
        password: "",
        passphrase: "",
        obfuscatePassphrase: "",
        ...overrides,
    };
    const peer = new PeerCouchDB(config, dispatcher);
    const notices: string[] = [];
    peer.normalLog = (message, level) => {
        if (level === LOG_LEVEL_NOTICE) notices.push(message);
    };
    return { peer, notices };
}

const ID_KEY = "0123456789abcdef".repeat(4);

Deno.test("PeerCouchDB normalises raw ID keys and recovery codes before startup", () => {
    for (const idDerivationKey of [ID_KEY, ` ${ID_KEY} `, ` sls-id-v1:${ID_KEY} `]) {
        const { peer } = makeSource(async () => {}, { idDerivationKey });
        assertEquals(peer.config.idDerivationKey, ID_KEY, "The configured key should be normalised");
        assertEquals(peer.config.idDerivationVersion, 1, "A configured key should select ID derivation version 1");
    }
});

Deno.test("PeerCouchDB treats empty and whitespace-only ID keys as omitted", () => {
    for (const idDerivationKey of [undefined, "", " \t\n"]) {
        const { peer } = makeSource(async () => {}, { idDerivationKey });
        assertEquals(peer.config.idDerivationKey, undefined, "An empty key should be removed from the configuration");
        assertEquals(peer.config.idDerivationVersion, undefined, "An empty key should leave ID derivation unchanged");
    }
});

Deno.test("PeerCouchDB preserves an explicit ID derivation version", () => {
    for (const idDerivationVersion of [0, 1] as const) {
        const { peer } = makeSource(async () => {}, {
            idDerivationKey: `sls-id-v1:${ID_KEY}`,
            idDerivationVersion,
        });
        assertEquals(peer.config.idDerivationKey, ID_KEY, "An explicit version should still allow key normalisation");
        assertEquals(peer.config.idDerivationVersion, idDerivationVersion, "The configured version should be preserved");
    }
});

function makeDestination(baseDir: string) {
    const config: PeerStorageConf = {
        type: "storage",
        name: `test-destination-${crypto.randomUUID()}`,
        baseDir,
        scanOfflineChanges: false,
    };
    const peer = new PeerStorage(config, async () => {});
    const settings = new Map<string, string>();
    peer.setSetting = (key, value) => {
        settings.set(key, value);
    };
    peer.getSetting = (key) => settings.get(key) ?? null;
    return peer;
}

function emptyFileData(data: FileData["data"], size = 0): FileData {
    return { ctime: 1_700_000_000_000, mtime: 1_700_000_002_000, size, data };
}

const emptyFormats = [
    { name: "text", filename: "note.md", empty: () => [""] },
    { name: "text with no chunks", filename: "note.md", empty: () => [] },
    { name: "binary", filename: "attachment.docx", empty: () => new Uint8Array(0) },
];

for (const format of emptyFormats) {
    Deno.test(`PeerCouchDB rejects each empty ${format.name} payload with nonzero metadata before dispatch`, async () => {
        let dispatched = 0;
        const { peer, notices } = makeSource(() => {
            dispatched += 1;
            return Promise.resolve();
        });
        const data = emptyFileData(format.empty(), 16);

        await peer.dispatch(format.filename, data);
        await peer.dispatch(format.filename, data);

        assertEquals(dispatched, 0, "An inconsistent empty payload should not be delivered to any destination");
        assertEquals(notices.length, 2, "Each rejected input should produce a notice");
        assert(notices.every((message) => message.includes(format.filename) && message.includes("16 bytes reported")),
            "Notices should identify the path and reported size");
    });

    Deno.test(`PeerCouchDB delivers valid empty and subsequent ${format.name} edits after rejecting an inconsistent payload`, async () => {
        const tempDir = await Deno.makeTempDir({ prefix: "peer-couchdb-empty-recovery-" });
        try {
            const destination = makeDestination(tempDir);
            const writes: boolean[] = [];
            const { peer, notices } = makeSource(async (_source, path, data) => {
                if (data === false) throw new Error("Unexpected deletion");
                writes.push(await destination.put(path, data));
            });
            const path = `${tempDir}/${format.filename}`;
            await Deno.writeTextFile(path, "previous content");
            const originalMtime = (await Deno.stat(path)).mtime?.getTime();

            const bad = emptyFileData(format.empty(), 16);
            await peer.dispatch(format.filename, bad);
            assertEquals(await Deno.readTextFile(path), "previous content", "The rejected input should preserve the existing content");
            assertEquals((await Deno.stat(path)).mtime?.getTime(), originalMtime, "The rejected input should preserve the modification time");

            const emptyEdit: FileData = { ...bad, size: 0, mtime: bad.mtime + 2000 };
            await peer.dispatch(format.filename, emptyEdit);

            assertEquals((await Deno.stat(path)).size, 0, "The later valid empty edit should reach storage");
            assertEquals((await Deno.stat(path)).mtime?.getTime(), emptyEdit.mtime, "The valid empty edit should update the modification time");
            assertEquals(writes.length, 1, "Only the valid empty edit should have reached storage");
            assertEquals(writes[0], true, "The valid empty edit should be saved");
            assertEquals(notices.length, 1, "Only the inconsistent input should produce a notice");

            const replacement: FileData = {
                ...emptyEdit,
                size: 3,
                mtime: emptyEdit.mtime + 2000,
                data: format.name === "binary" ? new TextEncoder().encode("new") : ["new"],
            };
            await peer.dispatch(format.filename, replacement);
            assertEquals(await Deno.readTextFile(path), "new", "A subsequent non-empty edit should also reach storage");
            assertEquals(writes.length, 2, "Both valid edits should reach storage");
            assertEquals(writes[1], true, "The subsequent edit should be saved");
        } finally {
            await Deno.remove(tempDir, { recursive: true });
        }
    });
}

for (const format of ["text", "binary"] as const) {
    Deno.test(`PeerCouchDB dispatches a non-empty ${format} update and suppresses its repeat`, async () => {
        const deliveries: { path: string; data: FileData | false }[] = [];
        const { peer, notices } = makeSource((_source, path, data) => {
            deliveries.push({ path, data });
            return Promise.resolve();
        });
        const filename = format === "text" ? "note.md" : "attachment.docx";
        const data: FileData = {
            ...emptyFileData([], 3),
            data: format === "text" ? ["", "new"] : new TextEncoder().encode("new"),
        };

        await peer.dispatch(filename, data);
        await peer.dispatch(filename, data);

        assertEquals(deliveries.length, 1, "A normal update should be delivered once");
        assertEquals(deliveries[0].path, filename, "The destination should receive the original path");
        assertEquals(deliveries[0].data, data, "The destination should receive the original data");
        assertEquals(notices.length, 0, "A non-empty update should not be blocked");
    });
}

function makeSinceSource() {
    const { peer } = makeSource(async () => {});
    const settings = new Map<string, string>();
    peer.setSetting = (key, value) => {
        settings.set(key, value);
    };
    peer.getSetting = (key) => settings.get(key) ?? null;
    // The manipulator is only built in start(); a stand-in is enough for this unit.
    (peer as unknown as { man: { since: string } }).man = { since: "now" };
    return peer;
}

Deno.test("advanceSince persists the real changes-feed position instead of 'now'", () => {
    const peer = makeSinceSource();
    peer.advanceSince("42-g1AAAABxeJzLYWBgYMpgTmHgz8tPSTV0MDQ");
    assertEquals(peer.man.since, "42-g1AAAABxeJzLYWBgYMpgTmHgz8tPSTV0MDQ", "man.since follows the feed");
    assertEquals(peer.getSetting("since"), "42-g1AAAABxeJzLYWBgYMpgTmHgz8tPSTV0MDQ", "since is persisted");
    peer.advanceSince(43);
    assertEquals(peer.getSetting("since"), "43", "numeric seqs are stored as strings");
});

Deno.test("advanceSince ignores a missing seq", () => {
    const peer = makeSinceSource();
    peer.setSetting("since", "7");
    peer.advanceSince(undefined);
    peer.advanceSince("");
    assertEquals(peer.getSetting("since"), "7", "stored position is kept");
    assertEquals(peer.man.since, "now", "man.since is kept");
});

for (const deleted of [false, true]) {
    Deno.test(`CouchDB retries a rejected ${deleted ? "deletion" : "write"} through the hub`, async () => {
        const hub = new Hub({ peers: [] });
        const { peer: source } = makeSource(hub.dispatch.bind(hub));
        const target = makeDestination("unused");
        let attempts = 0;
        const apply = async (path: string, value: FileData | false) => {
            if (await target.isRepeating(path, value)) return false;
            attempts++;
            if (attempts === 1) throw new Error("Controlled destination failure");
            return true;
        };
        target.put = apply;
        target.delete = (path) => apply(path, false);
        hub.peers = [source, target];
        const deliver = () => deleted
            ? source.dispatchDeleted("note.md")
            : source.dispatch("note.md", emptyFileData(["note"], 4));
        let rejected = false;
        try { await deliver(); } catch { rejected = true; }
        assert(rejected, "The first destination failure must reach the watcher");
        await deliver();
        assertEquals(attempts, 2, "The retry must reach the failed destination instead of its repeat cache");
        await deliver();
        assertEquals(attempts, 2, "A successful retry must still suppress repeats");
    });
}

type SendFixture = {
    source: PeerCouchDB;
    storage: PeerStorage;
    path: string;
    // What reached the database, in order; `false` is a deletion.
    saved: (string | false)[];
    // Puts a text into the database the way another device does, and delivers it.
    receive: (text: string) => Promise<void>;
    // The same, but the watch has still to deliver it.
    arrive: (text: string) => void;
    // Starts sending the file and returns while the send waits for the database.
    holdSend: () => Promise<void>;
    // Lets the held send go on and waits until it is done. What follows it is still 250 ms away.
    finish: () => Promise<void>;
    // The same, and waits for what follows as well.
    settle: () => Promise<void>;
    // The stand-in for the database, so that a test can make a call fail.
    database: {
        get: () => Promise<unknown>;
        put: (path: string, blob: Blob, info: { mtime: number; size: number }) => Promise<boolean>;
        delete: () => Promise<boolean>;
        // The change feed after the last delivered position.
        liveSyncLocalDB: { localDatabase: { changes: () => Promise<{ results: unknown[] }> } };
    };
};

// The program lives on after a rejection which nothing handles (main.ts); a test run does not.
async function survivingRejections(check: () => Promise<void>) {
    const survive = (event: PromiseRejectionEvent) => event.preventDefault();
    globalThis.addEventListener("unhandledrejection", survive);
    try {
        await check();
    } finally {
        globalThis.removeEventListener("unhandledrejection", survive);
    }
}

const sleep =(ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));

// A real storage peer and a real CouchDB peer behind a hub. Only the database is a stand-in;
// its first read, which put() awaits before it saves, can be held.
async function withSendFixture(check: (fixture: SendFixture) => Promise<void>) {
    const baseDir = await Deno.makeTempDir({ prefix: "peer-couchdb-send-" });
    const path = join(baseDir, "note.md");
    const identity = { pathNormalizationVersion: 1, handleFilenameCaseSensitive: true } as const;
    const hub = new Hub({ peers: [] });
    const { peer: source } = makeSource(hub.dispatch.bind(hub), identity);
    const storage = new PeerStorage(
        { type: "storage", name: `test-storage-${crypto.randomUUID()}`, baseDir, ...identity },
        hub.dispatch.bind(hub),
    );
    const settings = new Map<string, string>();
    storage.setSetting = (key, value) => {
        settings.set(key, value);
    };
    storage.getSetting = (key) => settings.get(key) ?? null;
    hub.peers = [source, storage];

    const saved: (string | false)[] = [];
    const reached = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();
    let hold = false;
    let stored: { type: "plain"; data: string[]; mtime: number; size: number } | false = false;
    // Whether the feed holds a change which was not delivered yet. A save of our own is one too.
    let undelivered = false;
    const internals = source as unknown as { man: unknown; _started: { resolve(): void } };
    const database = {
        get: async (): Promise<unknown> => {
            const found = stored;
            if (hold) {
                hold = false;
                reached.resolve();
                await release.promise;
            }
            return found;
        },
        getByMeta: (entry: unknown) => Promise.resolve(entry),
        put: async (_path: string, blob: Blob, info: { mtime: number; size: number }) => {
            const text = await blob.text();
            stored = { type: "plain", data: [text], mtime: info.mtime, size: info.size };
            undelivered = true;
            saved.push(text);
            return true;
        },
        delete: () => {
            stored = false;
            undelivered = true;
            saved.push(false);
            return Promise.resolve(true);
        },
        since: "",
        path2id: (path: string) => Promise.resolve(path),
        liveSyncLocalDB: {
            localDatabase: {
                changes: (): Promise<{ results: unknown[] }> => Promise.resolve({ results: undelivered ? [{ id: "note.md" }] : [] }),
            },
        },
    };
    const arrive = (text: string) => {
        stored = { type: "plain", data: [text], mtime: 1_700_000_002_000, size: text.length };
        undelivered = true;
    };
    internals.man = database;
    internals._started.resolve();
    try {
        await check({
            source,
            storage,
            path,
            saved,
            database,
            arrive,
            receive: async (text) => {
                const data: FileData = { ctime: 1_700_000_000_000, mtime: 1_700_000_002_000, size: text.length, data: [text] };
                arrive(text);
                await source.dispatch("note.md", data);
                undelivered = false;
            },
            holdSend: async () => {
                hold = true;
                await storage.dispatch(path);
                await reached.promise;
            },
            finish: async () => {
                release.resolve();
                await serialized(path, () => Promise.resolve());
            },
            settle: async () => {
                release.resolve();
                await sleep(1000);
            },
        });
    } finally {
        release.resolve();
        await sleep(600);
        await Deno.remove(baseDir, { recursive: true });
    }
}

Deno.test("a text read before a newer one was received is not sent over it", async () => {
    await withSendFixture(async ({ storage, path, saved, receive, holdSend, finish, settle }) => {
        await Deno.writeTextFile(path, "older, by a program");
        await holdSend();
        await receive("newer, by a person");
        await finish();
        // red on assert: saved ; today gives ["older, by a program"]
        assertEquals(JSON.stringify(saved), "[]", "The older text must not be saved over the newer one");
        assertEquals(await Deno.readTextFile(path), "newer, by a person", "The file should hold the received text");

        // The received write has a file event of its own.
        await storage.dispatch(path);
        await settle();
        assertEquals(JSON.stringify(saved), "[]", "The received text is in the database already");
    });
});

Deno.test("a dropped send does not make an echo of the text received meanwhile", async () => {
    await withSendFixture(async ({ storage, path, receive, holdSend, settle }) => {
        await Deno.writeTextFile(path, "older, by a program");
        await holdSend();
        await receive("newer, by a person");
        let sends = 0;
        const send = storage.dispatchToHub;
        storage.dispatchToHub = (...args) => {
            sends += 1;
            return send(...args);
        };
        await settle();
        await storage.dispatch(path);
        await settle();
        // red on assert: sends ; today gives 1
        assertEquals(sends, 0, "The received text should stay on record as a repeat");
    });
});

Deno.test("a dropped send does not hold back the same text later", async () => {
    await withSendFixture(async ({ storage, path, saved, receive, holdSend, finish, settle }) => {
        await Deno.writeTextFile(path, "older, by a program");
        await holdSend();
        await receive("newer, by a person");
        await finish();
        // red without the look at the file before the save: gives ["older, by a program"]
        assertEquals(JSON.stringify(saved), "[]", "The first send should be dropped");
        await Deno.writeTextFile(path, "older, by a program");
        await storage.dispatch(path);
        await settle();
        // pin: green today
        assertEquals(JSON.stringify(saved), JSON.stringify(["older, by a program"]), "The text written again should be saved once");
    });
});

Deno.test("a text received again after a dropped send is written to the file", async () => {
    await withSendFixture(async ({ path, saved, receive, holdSend, finish }) => {
        await Deno.writeTextFile(path, "older, by a program");
        await holdSend();
        await Deno.writeTextFile(path, "replaced by another program");
        await finish();
        // red on assert: saved ; today gives ["older, by a program"]
        assertEquals(JSON.stringify(saved), "[]", "The replaced text must not be saved");
        await receive("older, by a program");
        assertEquals(await Deno.readTextFile(path), "older, by a program", "A text which was never sent is no repeat");
    });
});

Deno.test("a file replaced by another program before its send is sent once with its new text", async () => {
    await withSendFixture(async ({ storage, path, saved, holdSend, settle }) => {
        await Deno.writeTextFile(path, "older, by a program");
        await holdSend();
        await Deno.writeTextFile(path, "replaced by another program");
        assertEquals(await storage.isChanged("note.md"), true, "The replacement's own event must get through");
        await storage.dispatch(path);
        await settle();
        // red on assert: saved ; today gives ["older, by a program","replaced by another program"]
        assertEquals(JSON.stringify(saved), JSON.stringify(["replaced by another program"]), "Only the new text should be saved, once");
    });
});

Deno.test("a file replaced before its send is sent although no event reports it", async () => {
    await withSendFixture(async ({ path, saved, holdSend, settle }) => {
        await Deno.writeTextFile(path, "older, by a program");
        await holdSend();
        await Deno.writeTextFile(path, "replaced by another program");
        await settle();
        // red on assert: saved ; today gives []
        assertEquals(JSON.stringify(saved), JSON.stringify(["replaced by another program"]), "The dropped send should be followed by a look at the file");
    });
});

Deno.test("a file gone before its send is sent as deleted although no event reports it", async () => {
    await withSendFixture(async ({ path, saved, holdSend, settle }) => {
        await Deno.writeTextFile(path, "short-lived");
        await holdSend();
        await Deno.remove(path);
        await settle();
        // red on assert: saved ; today gives []
        assertEquals(JSON.stringify(saved), "[false]", "The dropped send should be followed by the deletion");
    });
});

Deno.test("a look which fails before a send drops the send and looks again", async () => {
    await withSendFixture(async ({ path, saved, holdSend, settle }) => {
        await Deno.writeTextFile(path, "older, by a program");
        await holdSend();
        await Deno.writeTextFile(path, "replaced by another program");
        const originalStat = Deno.stat;
        let failures = 0;
        Deno.stat = ((target: string | URL) =>
            target === path && failures++ === 0
                ? Promise.reject(new Error("controlled I/O failure"))
                : originalStat(target)) as typeof Deno.stat;
        try {
            await settle();
        } finally {
            Deno.stat = originalStat;
        }
        assert(failures > 0, "The controlled failure should have been met");
        // red on assert: saved ; today gives ["older, by a program"]
        assertEquals(JSON.stringify(saved), JSON.stringify(["replaced by another program"]), "Only the text of the second look should be saved");
    });
});

Deno.test("a dropped text which comes back with its old time is sent", async () => {
    await withSendFixture(async ({ storage, path, saved, holdSend, finish, settle }) => {
        const time = new Date(1_700_000_001_000);
        await Deno.writeTextFile(path, "older, by a program");
        await Deno.utime(path, time, time);
        await holdSend();
        await Deno.writeTextFile(path, "replaced by another program");
        await finish();
        await Deno.writeTextFile(path, "older, by a program");
        await Deno.utime(path, time, time);
        // red on assert: isChanged() ; today gives false
        assertEquals(await storage.isChanged("note.md"), true, "The stat of a text which was not delivered should not stay on record");
        await storage.dispatch(path);
        await settle();
        // pin: green today
        assertEquals(JSON.stringify(saved), JSON.stringify(["older, by a program"]), "The text which came back should be saved once");
    });
});

Deno.test("a file replaced right after it was read is still seen as changed", async () => {
    await withSendFixture(async ({ storage, path, saved, finish }) => {
        await Deno.writeTextFile(path, "older, by a program");
        const read = storage.get.bind(storage);
        storage.get = async (...args) => {
            const data = await read(...args);
            storage.get = read;
            await Deno.writeTextFile(path, "replaced by another program");
            return data;
        };
        await storage.dispatch(path);
        await finish();
        // red on assert: isChanged() ; today gives false, the replacement's stat is on record
        assertEquals(await storage.isChanged("note.md"), true, "The stat on record must be that of the text which was read");
        // red on assert: saved ; today gives ["older, by a program"]
        assertEquals(JSON.stringify(saved), "[]", "The replaced text must not be saved");
    });
});

Deno.test("a file gone before its send leaves only its deletion", async () => {
    await withSendFixture(async ({ storage, path, saved, holdSend, settle }) => {
        await Deno.writeTextFile(path, "short-lived");
        await holdSend();
        await Deno.remove(path);
        const deleting = storage.dispatchDeleted(path);
        await settle();
        await deleting;
        // red on assert: saved ; today gives ["short-lived",false]
        assertEquals(JSON.stringify(saved), "[false]", "Only the deletion should reach the database");
    });
});

Deno.test("an unchanged file is sent once", async () => {
    await withSendFixture(async ({ storage, path, saved, holdSend, finish }) => {
        await Deno.writeTextFile(path, "ordinary");
        await holdSend();
        await finish();
        await storage.dispatch(path);
        await finish();
        // pin: green today
        assertEquals(JSON.stringify(saved), JSON.stringify(["ordinary"]), "The ordinary send should be saved once");
    });
});

for (const outcome of ["throws", "returns false"] as const) {
    Deno.test(`a file whose save ${outcome} does not stay on record as sent`, async () => {
        await survivingRejections(() => withSendFixture(async ({ storage, path, saved, database, settle }) => {
            const save = database.put;
            database.put = () => outcome === "throws"
                ? Promise.reject(new Error("controlled save failure"))
                : Promise.resolve(false);
            await Deno.writeTextFile(path, "a note");
            await storage.dispatch(path);
            await settle();
            // red on assert: isChanged() ; today gives false
            assertEquals(await storage.isChanged("note.md"), true, "A start with the offline scan should find the file unsent");
            database.put = save;
            await storage.dispatch(path);
            await settle();
            // red on assert: saved ; today gives []
            assertEquals(JSON.stringify(saved), JSON.stringify(["a note"]), "The same text should be no repeat after the failure");
            // pin: green today
            assertEquals(await storage.isChanged("note.md"), false, "A saved file should be on record");
        }));
    });
}

Deno.test("a write received during a save which fails keeps its own stat", async () => {
    await survivingRejections(() => withSendFixture(async ({ storage, path, saved, database, receive, settle }) => {
        let failures = 0;
        database.put = async () => {
            failures += 1;
            await receive("newer, by a person");
            throw new Error("controlled save failure");
        };
        await Deno.writeTextFile(path, "older, by a program");
        await storage.dispatch(path);
        await settle();
        // pin: green today
        assertEquals(await storage.isChanged("note.md"), false, "The received text should stay on record");
        await storage.dispatch(path);
        await settle();
        assertEquals(failures, 1, "The received text should not be sent back");
        assertEquals(JSON.stringify(saved), "[]", "Nothing should have been saved");
        assertEquals(await Deno.readTextFile(path), "newer, by a person", "The file should hold the received text");
    }));
});

for (const [returned, expected] of [["by a program", ["a note", "back again"]], ["by a received write", ["a note"]]] as const) {
    Deno.test(`a file put back ${returned} right before its deletion is saved is not deleted`, async () => {
        await withSendFixture(async ({ storage, path, saved, receive, settle }) => {
            await Deno.writeTextFile(path, "a note");
            await storage.dispatch(path);
            await settle();
            await Deno.remove(path);
            const send = storage.dispatchToHub;
            storage.dispatchToHub = async (...args) => {
                storage.dispatchToHub = send;
                if (returned === "by a program") await Deno.writeTextFile(path, "back again");
                else await receive("back again");
                await send(...args);
            };
            await storage.dispatchDeleted(path);
            await settle();
            // red on assert: saved ; today gives ["a note",false]
            assertEquals(JSON.stringify(saved), JSON.stringify(expected), "The file is there, so only a text not yet in the database should be saved");
            assertEquals(await Deno.readTextFile(path), "back again", "The file should stay");
        });
    });
}

for (const [found, expected] of [[true, 2], [false, 1]] as const) {
    Deno.test(`a refused deletion of a note which the database ${found ? "still has" : "does not have"} is ${found ? "sent again" : "done"}`, async () => {
        await withSendFixture(async ({ storage, path, database, settle }) => {
            await Deno.writeTextFile(path, "a note");
            await storage.dispatch(path);
            await settle();
            let deletions = 0;
            database.delete = () => {
                deletions += 1;
                return Promise.resolve(false);
            };
            if (!found) database.get = () => Promise.resolve(false);
            await Deno.remove(path);
            await storage.dispatchDeleted(path);
            await storage.dispatchDeleted(path);
            // still has: red on assert: deletions ; today gives 1. Does not have: pin, green today
            assertEquals(deletions, expected, "Only a deletion which has failed should be no repeat");
        });
    });
}

Deno.test("a retry does not save a file over a newer text which is still to be delivered", async () => {
    await withSendFixture(async ({ storage, path, saved, database, arrive, receive, settle }) => {
        const get = database.get;
        database.get = () => Promise.reject(new Error("controlled outage"));
        await Deno.writeTextFile(path, "older, by a program");
        await storage.dispatch(path);
        await settle();
        database.get = get;
        arrive("newer, by a person");
        await storage.dispatch(path);
        await settle();
        // red on assert: saved ; today gives ["older, by a program"]
        assertEquals(JSON.stringify(saved), "[]", "The retry should be given up");
        assertEquals(await storage.isChanged("note.md"), false, "The file should no longer count as unsent");
        await receive("newer, by a person");
        assertEquals(await Deno.readTextFile(path), "newer, by a person", "The received text should stand");
    });
});

Deno.test("a retry does not delete a note with a newer text which is still to be delivered", async () => {
    await withSendFixture(async ({ storage, path, saved, database, arrive, receive, settle }) => {
        await Deno.writeTextFile(path, "a note");
        await storage.dispatch(path);
        await settle();
        const remove = database.delete;
        database.delete = () => Promise.reject(new Error("controlled outage"));
        await Deno.remove(path);
        await storage.dispatchDeleted(path);
        database.delete = remove;
        arrive("newer, by a person");
        await storage.dispatchDeleted(path);
        // red on assert: saved ; today gives ["a note",false]
        assertEquals(JSON.stringify(saved), JSON.stringify(["a note"]), "The retry should be given up");
        await receive("newer, by a person");
        assertEquals(await Deno.readTextFile(path), "newer, by a person", "The received text should stand");
    });
});

Deno.test("a retry which cannot ask the database has failed again and waits", async () => {
    await withSendFixture(async ({ storage, path, saved, database, settle }) => {
        const save = database.put;
        database.put = () => Promise.reject(new Error("controlled outage"));
        await Deno.writeTextFile(path, "a note");
        await storage.dispatch(path);
        await settle();
        database.put = save;
        const feed = database.liveSyncLocalDB.localDatabase;
        const changes = feed.changes;
        feed.changes = () => Promise.reject(new Error("controlled outage"));
        await storage.dispatch(path);
        await settle();
        // red on assert: saved ; today gives ["a note"]
        assertEquals(JSON.stringify(saved), "[]", "Nothing should be saved without an answer");
        assertEquals(await storage.isChanged("note.md"), true, "The file should still count as unsent");
        feed.changes = changes;
        await storage.dispatch(path);
        await settle();
        assertEquals(JSON.stringify(saved), JSON.stringify(["a note"]), "The next retry should save the file");
    });
});

Deno.test("a save which landed although it failed does not hold back a later text", async () => {
    await withSendFixture(async ({ storage, path, saved, database, settle }) => {
        const save = database.put;
        database.put = async (...args) => {
            await save(...args);
            throw new Error("controlled lost answer");
        };
        await Deno.writeTextFile(path, "first");
        await storage.dispatch(path);
        await settle();
        database.put = save;
        await Deno.writeTextFile(path, "second text");
        await storage.dispatch(path);
        await settle();
        // pin: green today
        assertEquals(JSON.stringify(saved), JSON.stringify(["first", "second text"]), "Only another device's change should stop a retry");
    });
});

Deno.test("a delivered text whose place in the feed is not acknowledged yet does not stop a retry", async () => {
    await withSendFixture(async ({ storage, path, saved, database, receive, settle }) => {
        await receive("by a person");
        database.liveSyncLocalDB.localDatabase.changes = () => Promise.resolve({ results: [{ id: "note.md" }] });
        const save = database.put;
        database.put = () => Promise.reject(new Error("controlled outage"));
        await Deno.writeTextFile(path, "then by a program");
        await storage.dispatch(path);
        await settle();
        database.put = save;
        await storage.dispatch(path);
        await settle();
        // pin: green today
        assertEquals(JSON.stringify(saved), JSON.stringify(["then by a program"]), "The delivered text is known here already");
    });
});

Deno.test("a save after a retry was given up waits for the newer text as well", async () => {
    await withSendFixture(async ({ storage, path, saved, database, arrive, receive, settle }) => {
        const get = database.get;
        database.get = () => Promise.reject(new Error("controlled outage"));
        await Deno.writeTextFile(path, "older, by a program");
        await storage.dispatch(path);
        await settle();
        database.get = get;
        arrive("newer, by a person");
        await storage.dispatch(path);
        await settle();
        await Deno.writeTextFile(path, "by a program again");
        await storage.dispatch(path);
        await settle();
        // red on assert: saved ; today gives ["by a program again"]
        assertEquals(JSON.stringify(saved), "[]", "The newer text is still to be delivered");
        await receive("newer, by a person");
        assertEquals(await Deno.readTextFile(path), "newer, by a person", "The received text should stand");
        await Deno.writeTextFile(path, "after it, by a program");
        arrive("newest, by a person");
        await storage.dispatch(path);
        await settle();
        assertEquals(JSON.stringify(saved), JSON.stringify(["after it, by a program"]), "The delivery should end the check");
    });
});

Deno.test("a text delivered under another spelling of the path does not stop a retry", async () => {
    await withSendFixture(async ({ source, storage, saved, database, arrive }) => {
        arrive("by a person");
        await source.dispatch("caf\u00e9.md", { ctime: 1_700_000_000_000, mtime: 1_700_000_002_000, size: 11, data: ["by a person"] });
        const text = "then by a program";
        const send = () => storage.dispatchToHub(storage, "cafe\u0301.md", {
            ctime: 1_700_000_500_000,
            mtime: 1_700_000_500_000,
            size: text.length,
            data: [text],
            isStillOnDisk: () => Promise.resolve(true),
        });
        const save = database.put;
        database.put = () => Promise.reject(new Error("controlled outage"));
        let rejected = false;
        try { await send(); } catch { rejected = true; }
        assert(rejected, "The first try should fail");
        database.put = save;
        await send();
        // red on assert: saved ; today gives []
        assertEquals(JSON.stringify(saved), JSON.stringify([text]), "The delivered text is known here already");
    });
});

Deno.test("an older save of our own which is delivered late does not replace an unsent text", async () => {
    await withSendFixture(async ({ source, storage, path, saved, database, settle }) => {
        await Deno.writeTextFile(path, "first");
        const mtime = (await Deno.stat(path)).mtime!.getTime();
        await storage.dispatch(path);
        await settle();
        const save = database.put;
        database.put = () => Promise.reject(new Error("controlled outage"));
        await Deno.writeTextFile(path, "second text");
        await storage.dispatch(path);
        await settle();
        await source.dispatch("note.md", { ctime: mtime, mtime, size: 5, data: ["first"] });
        // red on assert: the file's text ; today gives "first"
        assertEquals(await Deno.readTextFile(path), "second text", "The unsent text should stay");
        database.put = save;
        await storage.dispatch(path);
        await settle();
        assertEquals(JSON.stringify(saved), JSON.stringify(["first", "second text"]), "The retry should save it");
    });
});

Deno.test("a deletion of our own which is delivered late does not remove an unsent file", async () => {
    await withSendFixture(async ({ source, storage, path, database, settle }) => {
        await Deno.writeTextFile(path, "a note");
        await storage.dispatch(path);
        await settle();
        await Deno.remove(path);
        await storage.dispatchDeleted(path);
        database.put = () => Promise.reject(new Error("controlled outage"));
        await Deno.writeTextFile(path, "back again");
        await storage.dispatch(path);
        await settle();
        await source.dispatchDeleted("note.md");
        const found = await Deno.stat(path).then(() => true, () => false);
        // red on assert: found ; today gives false
        assertEquals(found, true, "The unsent file should stay");
    });
});

Deno.test("a new text is delivered over a file whose send failed", async () => {
    await withSendFixture(async ({ storage, path, saved, database, receive, settle }) => {
        const save = database.put;
        database.put = () => Promise.reject(new Error("controlled outage"));
        await Deno.writeTextFile(path, "older, by a program");
        await storage.dispatch(path);
        await settle();
        await receive("newer, by a person");
        // pin: green today
        assertEquals(await Deno.readTextFile(path), "newer, by a person", "The new text should come in");
        database.put = save;
        await storage.dispatch(path);
        await settle();
        assertEquals(JSON.stringify(saved), "[]", "The older text should not be sent any more");
    });
});

Deno.test("a first send does not ask for changes which are still to be delivered", async () => {
    await withSendFixture(async ({ storage, path, saved, arrive, settle }) => {
        arrive("by a person");
        await Deno.writeTextFile(path, "by a program");
        await storage.dispatch(path);
        await settle();
        // pin: green today
        assertEquals(JSON.stringify(saved), JSON.stringify(["by a program"]), "A first send stays as it is");
    });
});

Deno.test("advanceSince retains the reconnect position when saving fails", () => {
    const peer = makeSinceSource();
    peer.setSetting = () => { throw new Error("Controlled storage failure"); };
    let rejected = false;
    try { peer.advanceSince("41-token"); } catch { rejected = true; }
    assert(rejected, "Persistence failure must reach the watch checkpoint callback");
    assertEquals(peer.man.since, "now", "A failed checkpoint write must retain the previous reconnect position");
});
