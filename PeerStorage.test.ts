import chokidar from "chokidar";
import { basename, dirname, join } from "@std/path";
import { LOG_LEVEL_NOTICE } from "octagonal-wheels/common/logger";
import { serialized } from "octagonal-wheels/concurrency/lock";
import { PeerStorage } from "./PeerStorage.ts";
import type { FileData, PeerStorageConf } from "./types.ts";

function assertEquals<T>(actual: T, expected: T, message: string) {
    if (actual !== expected) {
        throw new Error(`${message}\nactual=${String(actual)}\nexpected=${String(expected)}`);
    }
}

function assert(condition: unknown, message: string) {
    if (!condition) throw new Error(message);
}

function makePeer(baseDir: string, useChokidar = false) {
    const config: PeerStorageConf = {
        type: "storage",
        name: `test-peer-${crypto.randomUUID()}`,
        baseDir,
        scanOfflineChanges: false,
        useChokidar,
    };
    return new PeerStorage(config, async () => {});
}

// A peer which records everything it hands to the hub, so a test can tell an
// ignored path (never dispatched) from a synchronised one.
function makeRecordingPeer(baseDir: string, extra: Partial<PeerStorageConf> = {}) {
    const dispatched: { path: string, data: FileData | false }[] = [];
    const config: PeerStorageConf = {
        type: "storage",
        name: `test-peer-${crypto.randomUUID()}`,
        baseDir,
        scanOfflineChanges: false,
        useChokidar: false,
        ...extra,
    };
    const peer = new PeerStorage(config, (_source, path, data) => {
        dispatched.push({ path, data });
        return Promise.resolve();
    });
    return { peer, dispatched };
}

const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));

// The dispatch path debounces and delays, so the assertions have to wait for it.
async function waitFor(condition: () => boolean, message: string, timeoutMs = 5000) {
    const deadline = Date.now() + timeoutMs;
    while (!condition()) {
        if (Date.now() > deadline) throw new Error(`Timed out while waiting: ${message}`);
        await sleep(10);
    }
}

// Records every path which is stat()ed, to prove that ignored trees are pruned
// before anything touches the files in them.
function recordStatPaths() {
    const originalStat = Deno.stat;
    const paths: string[] = [];
    Deno.stat = ((path: string | URL, ...rest: unknown[]) => {
        paths.push((typeof path === "string" ? path : path.pathname).replaceAll("\\", "/"));
        return (originalStat as (...args: unknown[]) => Promise<Deno.FileInfo>)(path, ...rest);
    }) as typeof Deno.stat;
    return {
        paths,
        restore() {
            Deno.stat = originalStat;
        },
    };
}

async function makeVaultWithIgnorableTrees(tempDir: string) {
    await Deno.mkdir(join(tempDir, ".git", "objects", "aa"), { recursive: true });
    await Deno.writeTextFile(join(tempDir, ".git", "objects", "aa", "deadbeef"), "object");
    await Deno.writeTextFile(join(tempDir, ".git", "config"), "[core]");
    await Deno.mkdir(join(tempDir, "node_modules", "pkg"), { recursive: true });
    await Deno.writeTextFile(join(tempDir, "node_modules", "pkg", "index.js"), "module");
    await Deno.mkdir(join(tempDir, "notes"), { recursive: true });
    await Deno.writeTextFile(join(tempDir, "notes", "keep.md"), "keep");
    // Not ignored by `**/.git/**`: guards against the pattern over-matching.
    await Deno.writeTextFile(join(tempDir, ".gitignore"), "node_modules");
}

const IGNORE_PATTERNS = ["**/.git/**", "node_modules/**"];

function assertNothingTouchedIn(statPaths: string[], message: string) {
    const touched = statPaths.filter((path) => path.includes("/.git/") || path.includes("/node_modules/"));
    assertEquals(touched.join(","), "", message);
}

class ControlledDenoWatcher implements AsyncIterator<Deno.FsEvent>, AsyncIterable<Deno.FsEvent> {
    private readonly result: Promise<IteratorResult<Deno.FsEvent>>;
    private resolveResult!: (result: IteratorResult<Deno.FsEvent>) => void;
    private rejectResult!: (reason: unknown) => void;
    closeCalls = 0;

    constructor() {
        this.result = new Promise((resolve, reject) => {
            this.resolveResult = resolve;
            this.rejectResult = reject;
        });
    }

    next() {
        return this.result;
    }

    [Symbol.asyncIterator]() {
        return this;
    }

    finish() {
        this.resolveResult({ done: true, value: undefined });
    }

    fail(error: unknown) {
        this.rejectResult(error);
    }

    close() {
        this.closeCalls += 1;
        this.finish();
    }

    [Symbol.dispose]() {
        this.close();
    }
}

Deno.test("PeerStorage Deno watcher clears health after normal end and error", async () => {
    const originalWatchFs = Deno.watchFs;
    const watchers: ControlledDenoWatcher[] = [];
    Deno.watchFs = (() => {
        const watcher = new ControlledDenoWatcher();
        watchers.push(watcher);
        return watcher as unknown as Deno.FsWatcher;
    }) as typeof Deno.watchFs;

    const tempDir = await Deno.makeTempDir({ prefix: "peer-storage-test-" });
    try {
        const endedPeer = makePeer(tempDir);
        const ended = endedPeer.startDenoFsWatch();
        assertEquals(watchers.length, 1, "Deno watcher should be created");
        await waitForDenoWatch(endedPeer);
        assert(endedPeer.health().ok, "Deno watcher should be healthy while running");

        watchers[0].finish();
        await ended;
        assert(!endedPeer.health().ok, "normal Deno watcher end should make health false");

        const failedPeer = makePeer(tempDir);
        const failed = failedPeer.startDenoFsWatch().catch(() => undefined);
        assertEquals(watchers.length, 2, "second Deno watcher should be created");
        await waitForDenoWatch(failedPeer);
        watchers[1].fail(new Error("controlled watcher failure"));
        await failed;
        assert(!failedPeer.health().ok, "Deno watcher error should make health false");
    } finally {
        Deno.watchFs = originalWatchFs;
        await Deno.remove(tempDir, { recursive: true });
    }
});

Deno.test("PeerStorage Deno watcher does not clear a newer concurrent watcher", async () => {
    const originalWatchFs = Deno.watchFs;
    const watchers: ControlledDenoWatcher[] = [];
    Deno.watchFs = (() => {
        const watcher = new ControlledDenoWatcher();
        watchers.push(watcher);
        return watcher as unknown as Deno.FsWatcher;
    }) as typeof Deno.watchFs;

    const tempDir = await Deno.makeTempDir({ prefix: "peer-storage-test-" });
    try {
        const peer = makePeer(tempDir);
        const first = peer.startDenoFsWatch().catch(() => undefined);
        const second = peer.startDenoFsWatch().catch(() => undefined);
        assertEquals(watchers.length, 2, "concurrent start should create two Deno watchers");

        await waitForDenoWatch(peer);
        watchers[0].finish();
        await first;
        assertEquals(peer.watcherDeno, watchers[1], "old watcher completion must not clear the newer watcher");
        assert(peer.health().ok, "newer Deno watcher should remain healthy");

        watchers[1].finish();
        await second;
        assert(!peer.health().ok, "health should be false after the current watcher ends");
    } finally {
        Deno.watchFs = originalWatchFs;
        await Deno.remove(tempDir, { recursive: true });
    }
});

type ChokidarHandler = (...args: unknown[]) => unknown;

class ControlledChokidarWatcher {
    private readonly handlers = new Map<string, ChokidarHandler[]>();
    private readonly closePromise: Promise<void>;
    private resolveClose!: () => void;
    closeCalls = 0;
    closeResolved = false;
    unhandledErrors: unknown[] = [];
    watched: Record<string, string[]> = {};
    // Files whose `add` still waits for the write to finish.
    pendingAdds = new Set<string>();

    // The three members of Chokidar which PeerStorage calls when it compares a folder.
    getWatched() {
        return this.watched;
    }
    ignored: (path: string) => boolean = () => false;
    // The configured patterns, and the editor backup files which Chokidar skips by itself.
    _isIgnored(path: string) {
        return path.endsWith("~") || this.ignored(path);
    }
    // As in Chokidar 3.6.0: a name which it knows is reported, but one whose `add` still waits
    // is forgotten without a word, and an empty entry stays behind under its own path.
    _remove(directory: string, item: string) {
        const path = join(directory, item);
        const names = this.watched[directory] ?? [];
        this.watched[directory] = names.filter((name) => name !== item);
        if (this.pendingAdds.delete(path)) {
            this.watched[path] = [];
            return;
        }
        if (names.includes(item)) this.emit("unlink", path);
    }

    constructor() {
        this.closePromise = new Promise((resolve) => {
            this.resolveClose = () => {
                this.closeResolved = true;
                resolve();
            };
        });
    }

    on(event: string, handler: ChokidarHandler) {
        const handlers = this.handlers.get(event) ?? [];
        handlers.push(handler);
        this.handlers.set(event, handlers);
        return this;
    }

    emit(event: string, ...args: unknown[]) {
        const handlers = this.handlers.get(event) ?? [];
        if (event === "error" && handlers.length === 0) {
            this.unhandledErrors.push(args[0]);
            return;
        }
        for (const handler of handlers) {
            handler(...args);
        }
    }

    async emitAsync(event: string, ...args: unknown[]) {
        const handlers = this.handlers.get(event) ?? [];
        assert(handlers.length > 0, `${event} handler should be registered`);
        for (const handler of handlers) {
            await handler(...args);
        }
    }

    close() {
        this.closeCalls += 1;
        return this.closePromise;
    }

    finishClose() {
        this.resolveClose();
    }
}

Deno.test("PeerStorage Chokidar error clears health and stop waits for close", async () => {
    const originalWatch = chokidar.watch;
    const watchers: ControlledChokidarWatcher[] = [];
    chokidar.watch = (() => {
        const watcher = new ControlledChokidarWatcher();
        watchers.push(watcher);
        return watcher as unknown as ReturnType<typeof chokidar.watch>;
    }) as typeof chokidar.watch;

    const tempDir = await Deno.makeTempDir({ prefix: "peer-storage-test-" });
    try {
        const failedPeer = makePeer(tempDir, true);
        await failedPeer.start();
        assertEquals(watchers.length, 1, "Chokidar watcher should be created");
        watchers[0].emit("error", new Error("controlled watcher failure"));
        assert(!failedPeer.health().ok, "Chokidar watcher error should make health false");
        assertEquals(watchers[0].unhandledErrors.length, 0, "Chokidar watcher error must be handled");
        assertEquals(watchers[0].closeCalls, 1, "Chokidar watcher error should close the failed watcher");
        watchers[0].finishClose();
        await Promise.resolve();
        assert(watchers[0].closeResolved, "failed Chokidar watcher cleanup should complete");

        const stoppedPeer = makePeer(tempDir, true);
        await stoppedPeer.start();
        assertEquals(watchers.length, 2, "second Chokidar watcher should be created");
        const stopping = stoppedPeer.stop();
        assert(!stoppedPeer.health().ok, "stop should clear Chokidar health immediately");
        assertEquals(watchers[1].closeCalls, 1, "stop should close the Chokidar watcher");
        assert(!watchers[1].closeResolved, "stop should wait for Chokidar close to complete");

        watchers[1].finishClose();
        await stopping;
        assert(watchers[1].closeResolved, "stop should resolve after Chokidar close completes");
        await stoppedPeer.stop();
        assertEquals(watchers[1].closeCalls, 1, "stopping twice should not close an already released watcher");
    } finally {
        chokidar.watch = originalWatch;
        await Deno.remove(tempDir, { recursive: true });
    }
});

function makeWritePeer(baseDir: string) {
    const peer = makePeer(baseDir);
    const settings = new Map<string, string>();
    peer.setSetting = (key, value) => {
        settings.set(key, value);
    };
    peer.getSetting = (key) => settings.get(key) ?? null;
    const notices: string[] = [];
    peer.normalLog = (message, level) => {
        if (level === LOG_LEVEL_NOTICE) notices.push(message);
    };
    return { peer, notices };
}

function emptyFileData(data: FileData["data"], size = 0): FileData {
    return { ctime: 1_700_000_000_000, mtime: 1_700_000_002_000, size, data };
}

function textFileData(text: string): FileData {
    return { ctime: 1_700_000_000_000, mtime: 1_700_000_002_000, size: text.length, data: [text] };
}

const emptyFormats = [
    { name: "text", filename: "note.md", empty: () => [""] },
    { name: "text with no chunks", filename: "note.md", empty: () => [] },
    { name: "binary", filename: "attachment.docx", empty: () => new Uint8Array(0) },
];

for (const format of emptyFormats) {
    Deno.test(`PeerStorage accepts an intentional empty ${format.name} edit`, async () => {
        const tempDir = await Deno.makeTempDir({ prefix: "peer-storage-empty-edit-" });
        try {
            const { peer, notices } = makeWritePeer(tempDir);
            const path = `${tempDir}/${format.filename}`;
            await Deno.writeTextFile(path, "previous content");

            const data = emptyFileData(format.empty());
            const saved = await peer.put(format.filename, data);

            assertEquals((await Deno.stat(path)).size, 0, "The destination should contain the empty edit");
            assertEquals(saved, true, "A valid edit to an empty file should be saved");
            assertEquals((await Deno.stat(path)).mtime?.getTime(), data.mtime, "The empty edit should update the modification time");
            assertEquals(notices.length, 0, "A valid empty edit should not be blocked");
        } finally {
            await Deno.remove(tempDir, { recursive: true });
        }
    });

    Deno.test(`PeerStorage creates a new empty ${format.name} file`, async () => {
        const tempDir = await Deno.makeTempDir({ prefix: "peer-storage-empty-new-" });
        try {
            const { peer } = makeWritePeer(tempDir);
            const saved = await peer.put(format.filename, emptyFileData(format.empty()));
            assertEquals(saved, true, "A new empty file should be created");
            assertEquals((await Deno.stat(`${tempDir}/${format.filename}`)).size, 0, "The new file should be empty");
        } finally {
            await Deno.remove(tempDir, { recursive: true });
        }
    });

    Deno.test(`PeerStorage preserves existing content for an empty ${format.name} payload with nonzero metadata`, async () => {
        const tempDir = await Deno.makeTempDir({ prefix: "peer-storage-empty-mismatch-" });
        try {
            const { peer, notices } = makeWritePeer(tempDir);
            const path = `${tempDir}/${format.filename}`;
            await Deno.writeTextFile(path, "previous content");
            const originalMtime = (await Deno.stat(path)).mtime?.getTime();

            const saved = await peer.put(format.filename, emptyFileData(format.empty(), 16));

            assertEquals(saved, false, "An empty payload should be rejected when non-empty content is expected");
            assertEquals(await Deno.readTextFile(path), "previous content", "The previous content should be preserved");
            assertEquals((await Deno.stat(path)).mtime?.getTime(), originalMtime, "A blocked write should preserve the modification time");
            assertEquals(notices.length, 1, "A rejected write should produce a notice");
        } finally {
            await Deno.remove(tempDir, { recursive: true });
        }
    });

    Deno.test(`PeerStorage accepts an intentional empty ${format.name} edit after a mismatched empty payload`, async () => {
        const tempDir = await Deno.makeTempDir({ prefix: "peer-storage-empty-recovery-" });
        try {
            const { peer } = makeWritePeer(tempDir);
            const path = `${tempDir}/${format.filename}`;
            await Deno.writeTextFile(path, "previous content");

            const blocked = await peer.put(format.filename, emptyFileData(format.empty(), 16));
            assertEquals(blocked, false, "The mismatched payload should be blocked first");
            const intentionalEdit = emptyFileData(format.empty());
            intentionalEdit.mtime += 2000;
            const saved = await peer.put(format.filename, intentionalEdit);

            assertEquals((await Deno.stat(path)).size, 0, "A later valid empty edit should reach the destination");
            assertEquals(saved, true, "The valid edit should not be mistaken for a repeated blocked write");
        } finally {
            await Deno.remove(tempDir, { recursive: true });
        }
    });
}

Deno.test("PeerStorage accepts a non-empty replacement", async () => {
    const tempDir = await Deno.makeTempDir({ prefix: "peer-storage-replacement-" });
    try {
        const { peer } = makeWritePeer(tempDir);
        const path = `${tempDir}/note.md`;
        await Deno.writeTextFile(path, "previous content");
        const saved = await peer.put("note.md", {
            ctime: 1_700_000_000_000,
            mtime: 1_700_000_002_000,
            size: 3,
            data: ["new"],
        });
        assertEquals(saved, true, "A non-empty replacement should be saved");
        assertEquals(await Deno.readTextFile(path), "new", "The previous content should be replaced exactly");
    } finally {
        await Deno.remove(tempDir, { recursive: true });
    }
});

Deno.test("PeerStorage logs each rejected empty write with its reported size", async () => {
    const tempDir = await Deno.makeTempDir({ prefix: "peer-storage-empty-notices-" });
    try {
        const { peer, notices } = makeWritePeer(tempDir);
        const path = `${tempDir}/note.md`;
        await Deno.writeTextFile(path, "previous content");
        const data = emptyFileData([], 16);

        assertEquals(await peer.put("note.md", data), false, "The first empty write should be blocked");
        assertEquals(await peer.put("note.md", data), false, "The second empty write should be blocked");
        assertEquals(notices.length, 2, "Each rejected input should produce a notice");
        assert(notices.every((message) => message.includes("16 bytes reported")), "Notices should include the reported size");
        assertEquals(await Deno.readTextFile(path), "previous content", "Repeated blocked writes should preserve the content");
    } finally {
        await Deno.remove(tempDir, { recursive: true });
    }
});

// A local writer may put a file in a received note's place right after the bridge has
// written it. The stored stat must describe the bridge's own write, or the local file
// is taken for the received one and never sent.
const localReplacements = [
    {
        name: "by rename",
        replace: (path: string, prepared: string) => Deno.renameSync(prepared, path),
    },
    {
        name: "in place",
        replace: (path: string, _prepared: string) => Deno.writeFileSync(path, new TextEncoder().encode("rewritten in place by a local writer")),
    },
];

for (const replacement of localReplacements) {
    Deno.test(`PeerStorage sees a file replaced ${replacement.name} right after a received write as changed`, async () => {
        const tempDir = await Deno.makeTempDir({ prefix: "peer-storage-replaced-after-write-" });
        try {
            const { peer } = makeWritePeer(tempDir);
            const filename = "note.md";
            const path = join(tempDir, filename);
            const prepared = join(tempDir, "prepared.tmp");
            await Deno.writeTextFile(prepared, "replaced by a local writer");
            const receiveLog = peer.receiveLog.bind(peer);
            let replaced = false;
            // The "saved" message is logged between closing the written file and storing its stat.
            peer.receiveLog = (message, level) => {
                if (!replaced && message.endsWith(" saved")) {
                    replacement.replace(path, prepared);
                    replaced = true;
                }
                receiveLog(message, level);
            };

            assertEquals(await peer.put(filename, textFileData("text")), true, "The received file should be saved");
            assert(replaced, "The file should have been replaced right after the received write");
            assertEquals(await peer.isChanged(filename), true, "The replaced file should be seen as changed");
        } finally {
            await Deno.remove(tempDir, { recursive: true });
        }
    });
}

Deno.test("PeerStorage stores the modification time and size of a received write", async () => {
    const tempDir = await Deno.makeTempDir({ prefix: "peer-storage-received-stat-" });
    try {
        const { peer } = makeWritePeer(tempDir);
        const stored: string[] = [];
        const setSetting = peer.setSetting;
        peer.setSetting = (key, value) => {
            if (key.includes("file-stat")) stored.push(value);
            return setSetting(key, value);
        };
        const filename = "note.md";
        const path = join(tempDir, filename);
        const data = textFileData("text");

        assertEquals(await peer.put(filename, data), true, "The received file should be saved");
        const stat = Deno.statSync(path);
        assertEquals(stored.length, 1, "One stat should be stored for the received write");
        assertEquals(stored[0], `${stat.mtime?.getTime() ?? 0}-${stat.size}`, "The stored stat should match the file on disk");
        assertEquals(stored[0].split("-")[0], `${data.mtime}`, "The stored modification time should be the received one");
        assertEquals(await peer.isChanged(filename), false, "The received write should not be seen as a local change");
    } finally {
        await Deno.remove(tempDir, { recursive: true });
    }
});

for (const [name, toBaseDir] of [
    ["an absolute base directory", (dir: string) => `${dir}/`],
    ["a ./ base directory", (dir: string) => `./${basename(dir)}/`],
] as const) {
    Deno.test(`PeerStorage does not send its own writes and deletions back to the hub with ${name}`, async () => {
        const tempDir = await Deno.makeTempDir({ dir: Deno.cwd(), prefix: "peer-storage-echo-" });
        try {
            const { peer } = makeWritePeer(toBaseDir(tempDir));
            const dispatched: string[] = [];
            peer.dispatchToHub = (_source, path) => {
                dispatched.push(path);
                return Promise.resolve();
            };
            const paths = ["note.md", "a/b/note.md", "_templates/note.md"];
            // The watcher reports paths with the platform separator.
            const watchedPath = (path: string) => join(tempDir, ...path.split("/"));

            for (const path of paths) {
                assertEquals(await peer.put(path, textFileData("text")), true, `${path} should be saved`);
                await peer.dispatch(watchedPath(path));
            }
            // dispatch() checks for repeats after 250 ms.
            await new Promise((resolve) => setTimeout(resolve, 400));
            for (const path of paths) {
                assertEquals(await peer.delete(path), true, `${path} should be deleted`);
                await peer.dispatchDeleted(watchedPath(path));
            }

            assertEquals(dispatched.join(", "), "", "Received changes should not be sent back to the hub");
        } finally {
            await Deno.remove(tempDir, { recursive: true });
        }
    });
}

Deno.test("PeerStorage forwards local edits after suppressing a received nested write", async () => {
    const tempDir = await Deno.makeTempDir({ prefix: "peer-storage-local-edit-" });
    try {
        const { peer } = makeWritePeer(tempDir);
        const filename = "_templates/a/note.md";
        const path = join(tempDir, ...filename.split("/"));
        const dispatched: string[] = [];
        peer.dispatchToHub = (_source, path) => {
            dispatched.push(path);
            return Promise.resolve();
        };

        assertEquals(await peer.put(filename, textFileData("text")), true, "The received file should be saved");
        await peer.dispatch(path);
        await new Promise((resolve) => setTimeout(resolve, 400));
        assertEquals(dispatched.length, 0, "The received write should be suppressed");

        await Deno.writeTextFile(path, "local edit");
        await peer.dispatch(path);
        await new Promise((resolve) => setTimeout(resolve, 400));
        assertEquals(dispatched.join(", "), filename, "A later local edit should reach the hub");
    } finally {
        await Deno.remove(tempDir, { recursive: true });
    }
});

type ChokidarUnlinkFixture = {
    path: string;
    watcher: ControlledChokidarWatcher;
    dispatched: { path: string; data: FileData | false }[];
    messages: string[];
};

async function withChokidarUnlinkFixture(check: (fixture: ChokidarUnlinkFixture) => Promise<void>) {
    const originalWatch = chokidar.watch;
    const originalStat = Deno.stat;
    const tempDir = await Deno.makeTempDir({ prefix: "peer-storage-unlink-test-" });
    const path = `${tempDir}/note.md`;
    const watcher = new ControlledChokidarWatcher();
    const dispatched: ChokidarUnlinkFixture["dispatched"] = [];
    const messages: string[] = [];
    const peer = makePeer(tempDir, true);
    peer.dispatchToHub = (_source, path, data) => {
        dispatched.push({ path, data });
        return Promise.resolve();
    };
    peer.normalLog = (message) => { messages.push(message); };
    chokidar.watch = (() => watcher as unknown as ReturnType<typeof chokidar.watch>) as typeof chokidar.watch;
    try {
        await Deno.writeTextFile(path, "still present");
        await peer.start();
        messages.length = 0;
        await check({ path, watcher, dispatched, messages });
    } finally {
        Deno.stat = originalStat;
        chokidar.watch = originalWatch;
        watcher.finishClose();
        await peer.stop();
        await Deno.remove(tempDir, { recursive: true });
    }
}

Deno.test("PeerStorage Chokidar unlink preserves an existing file", async () => {
    await withChokidarUnlinkFixture(async ({ path, watcher, dispatched }) => {
        await watcher.emitAsync("unlink", path);
        assertEquals(await Deno.readTextFile(path), "still present", "source file should remain present");
        assertEquals(dispatched.length, 0, "an existing file should not cause a hub deletion");
    });
});

Deno.test("PeerStorage Chokidar unlink dispatches a confirmed deletion", async () => {
    await withChokidarUnlinkFixture(async ({ path, watcher, dispatched }) => {
        await Deno.remove(path);
        await watcher.emitAsync("unlink", path);
        assertEquals(dispatched.length, 1, "a real deletion should reach the hub once");
        assertEquals(dispatched[0].path, "note.md", "deletion should use the global path");
        assertEquals(dispatched[0].data, false, "hub notification should carry the deletion marker");
    });
});

for (const [name, error] of [
    ["permission", new Deno.errors.PermissionDenied("controlled permission failure")],
    ["I/O", new Error("controlled I/O failure")],
] as const) {
    Deno.test(`PeerStorage Chokidar unlink preserves files after a stat ${name} error`, async () => {
        await withChokidarUnlinkFixture(async ({ path, watcher, dispatched, messages }) => {
            const originalStat = Deno.stat;
            let statCalls = 0;
            Deno.stat = ((statPath: string | URL) => {
                if (statPath === path) {
                    statCalls += 1;
                    return Promise.reject(error);
                }
                return originalStat(statPath);
            }) as typeof Deno.stat;
            await watcher.emitAsync("unlink", path);
            Deno.stat = originalStat;
            assertEquals(await Deno.readTextFile(path), "still present", "a stat error should leave the source file present");
            assertEquals(dispatched.length, 0, "a stat error should not cause a hub deletion");
            assertEquals(statCalls, 1, "the handler should check the event path");
            assert(messages.some((message) => message.includes("note.md")), "the failed check should be logged with its path");
        });
    });
}

Deno.test("PeerStorage converts every Windows separator to a vault path", () => {
    const peer = makePeer("vault/");
    peer.pathSeparator = "\\";
    assertEquals(peer.toPosixPath("note.md"), "note.md", "A top-level file should stay as it is");
    assertEquals(peer.toPosixPath("a\\note.md"), "a/note.md", "One folder should be converted");
    assertEquals(peer.toPosixPath("a\\b\\c\\note.md"), "a/b/c/note.md",
        "Every separator should be converted, not only the last one");
    assertEquals(peer.toPosixPath("_attachments\\a\\image.png"), "_attachments/a/image.png",
        "A leading underscore should be preserved");
});

Deno.test("PeerStorage keeps POSIX paths unchanged", () => {
    const peer = makePeer("vault/");
    peer.pathSeparator = "/";
    for (const path of ["note.md", "a/b/c/note.md", "_attachments/a/image.png"]) {
        assertEquals(peer.toPosixPath(path), path, `${path} should stay as it is`);
        assertEquals(peer.isUnsafeVaultPath(path), false, `${path} should be accepted`);
    }
    assertEquals(peer.isUnsafeVaultPath("a\\b.md"), false, "A backslash in a file name should be accepted");
});

Deno.test("PeerStorage on Windows skips writes and deletions of paths with a backslash", async () => {
    const tempDir = await Deno.makeTempDir({ prefix: "peer-storage-windows-path-" });
    try {
        const { peer, notices } = makeWritePeer(tempDir);
        peer.pathSeparator = "\\";
        await Deno.mkdir(`${tempDir}/a/b`, { recursive: true });
        await Deno.writeTextFile(`${tempDir}/a/b/note.md`, "real note");

        const deleted = await peer.delete("a\\b/note.md");
        const saved = await peer.put("a\\b/other.md", textFileData("text"));

        assertEquals(deleted, false, "A deletion of a path with a backslash should be skipped");
        assertEquals(saved, false, "A write of a path with a backslash should be skipped");
        assertEquals(await Deno.readTextFile(`${tempDir}/a/b/note.md`), "real note", "The real note should stay");
        assertEquals(notices.length, 2, "Each skipped path should produce a notice");
        assert(notices[0].startsWith("Delete skipped: "), "The deletion should be skipped by the path check");
        assert(notices[1].startsWith("Write skipped: "), "The write should be skipped by the path check");
    } finally {
        await Deno.remove(tempDir, { recursive: true });
    }
});

Deno.test("PeerStorage ignores changes outside its base directory", async () => {
    const vaultDir = await Deno.makeTempDir({ prefix: "peer-storage-outside-" });
    try {
        await Deno.mkdir(`${vaultDir}/Daily`);
        await Deno.mkdir(`${vaultDir}/Other`);
        await Deno.writeTextFile(`${vaultDir}/Other/present.md`, "text");
        const { peer } = makeWritePeer(`${vaultDir}/Daily/`);
        const dispatched: string[] = [];
        peer.dispatchToHub = (_source, path) => {
            dispatched.push(path);
            return Promise.resolve();
        };

        // what a watcher of another folder reports, e.g. Deno 2.6.9 handing on a remove event
        await peer.dispatchDeleted(`${vaultDir}/Other/gone.md`);
        await peer.dispatch(`${vaultDir}/Other/present.md`);
        // dispatch() checks for repeats after 250 ms
        await new Promise((resolve) => setTimeout(resolve, 400));

        assertEquals(dispatched.join(", "), "", "A change outside the base directory should not reach the hub");
    } finally {
        await Deno.remove(vaultDir, { recursive: true });
    }
});

for (const kind of ["change", "deletion"] as const) {
    Deno.test({
        name: `PeerStorage dispatches a POSIX backslash filename on ${kind}`,
        ignore: Deno.build.os === "windows",
        async fn() {
            const tempDir = await Deno.makeTempDir({ prefix: "peer-storage-posix-backslash-" });
            try {
                const filename = "..\\draft.md";
                const path = join(tempDir, filename);
                const { peer } = makeWritePeer(tempDir);
                const dispatched: { path: string; deleted: boolean }[] = [];
                peer.dispatchToHub = (_source, path, data) => {
                    dispatched.push({ path, deleted: data === false });
                    return Promise.resolve();
                };
                await Deno.writeTextFile(path, "draft");

                if (kind === "deletion") {
                    await Deno.remove(path);
                    await peer.dispatchDeleted(path);
                } else {
                    await peer.dispatch(path);
                    // dispatch() checks for repeats after 250 ms.
                    await new Promise((resolve) => setTimeout(resolve, 400));
                }

                assertEquals(dispatched.length, 1, "A filename inside baseDir should reach the hub");
                assertEquals(dispatched[0].path, filename, "A POSIX backslash should stay part of the filename");
                assertEquals(dispatched[0].deleted, kind === "deletion", "The event should keep its change or deletion kind");
            } finally {
                await Deno.remove(tempDir, { recursive: true });
            }
        },
    });
}

Deno.test("PeerStorage ignores sibling events with a similar base directory prefix", async () => {
    const tempDir = await Deno.makeTempDir({ prefix: "peer-storage-prefix-" });
    try {
        const baseDir = join(tempDir, "vault");
        const siblingDir = join(tempDir, "vault-old");
        await Deno.mkdir(baseDir);
        await Deno.mkdir(siblingDir);
        const { peer } = makeWritePeer(baseDir);
        const dispatched: string[] = [];
        peer.dispatchToHub = (_source, path) => {
            dispatched.push(path);
            return Promise.resolve();
        };
        const present = join(siblingDir, "present.md");
        await Deno.writeTextFile(present, "text");

        await peer.dispatch(present);
        await peer.dispatchDeleted(join(siblingDir, "gone.md"));
        await new Promise((resolve) => setTimeout(resolve, 400));

        assertEquals(dispatched.length, 0, "A similarly named sibling directory should stay outside baseDir");
    } finally {
        await Deno.remove(tempDir, { recursive: true });
    }
});

for (const childEvent of [false, true]) {
    Deno.test(`PeerStorage Deno directory removal deletes synced children with ${childEvent ? "a child event" : "only a parent event"}`, async () => {
        const tempDir = await Deno.makeTempDir({ prefix: "peer-storage-directory-removal-" });
        const directory = join(tempDir, "removed");
        const child = join(directory, "note.md");
        const { peer } = makeWritePeer(`${tempDir}/`);
        const dispatched: { path: string; data: FileData | false }[] = [];
        peer.dispatchToHub = (_source, path, data) => {
            dispatched.push({ path, data });
            return Promise.resolve();
        };
        try {
            await Deno.mkdir(directory);
            await Deno.writeTextFile(child, "already synced");
            await peer.dispatch(child);
            await new Promise((resolve) => setTimeout(resolve, 400));
            assertEquals(dispatched.length, 1, "The child should be synced before removing its directory");
            assertEquals(dispatched[0].path, "removed/note.md", "The child should use its vault path");
            assert(dispatched[0].data !== false, "The initial sync should carry the file contents");
            dispatched.length = 0;

            await Deno.remove(directory, { recursive: true });
            peer.processFile({ kind: "remove", paths: childEvent ? [child, directory] : [directory] });
            await new Promise((resolve) => setTimeout(resolve, 600));

            const childDeletions = dispatched.filter((entry) => entry.path === "removed/note.md" && entry.data === false);
            assertEquals(childDeletions.length, 1, "The synced child deletion should reach the hub exactly once");
            assertEquals(dispatched.length, 1, "Only file deletions should reach the hub");
        } finally {
            await Deno.remove(tempDir, { recursive: true });
        }
    });
}


type DenoRemovalFixture = {
    peer: PeerStorage;
    baseDir: string;
    directory: string;
    children: string[];
    dispatched: { path: string; data: FileData | false }[];
    notices: string[];
};

async function settleDenoEvents() {
    await new Promise((resolve) => setTimeout(resolve, 700));
}

async function waitForDenoWatch(peer: PeerStorage) {
    const deadline = Date.now() + 5000;
    while (!peer.health().ok && Date.now() < deadline) {
        await new Promise((resolve) => setTimeout(resolve, 10));
    }
    assert(peer.health().ok, "The Deno watcher should finish its initial inventory");
}

async function withDenoRemovalFixture(
    check: (fixture: DenoRemovalFixture) => Promise<void>,
    inventory: "dispatch" | "put" | "startup" = "dispatch",
    scanOfflineChanges = false,
) {
    const baseDir = await Deno.makeTempDir({ prefix: "peer-storage-deno-removal-" });
    const directory = join(baseDir, "removed");
    const children = [join(directory, "note.md"), join(directory, "deep", "other.md")];
    const { peer, notices } = makeWritePeer(`${baseDir}/`);
    const dispatched: DenoRemovalFixture["dispatched"] = [];
    peer.dispatchToHub = (_source, path, data) => {
        dispatched.push({ path, data });
        return Promise.resolve();
    };
    const originalWatchFs = Deno.watchFs;
    let watching: Promise<void> | undefined;
    try {
        await Deno.mkdir(join(directory, "deep"), { recursive: true });
        await Deno.mkdir(join(baseDir, "removed-other"));
        const files = [...children, join(baseDir, "removed-other", "stay.md")];
        for (const file of files) {
            const vaultPath = peer.toPosixPath(file.slice(baseDir.length + 1));
            if (inventory === "put") {
                assert(await peer.put(vaultPath, textFileData("synced")), "An incoming file should be written");
            } else {
                await Deno.writeTextFile(file, "synced");
                if (inventory === "dispatch") {
                    await peer.dispatch(file);
                } else {
                    // Seed offline scan state directly: writeFileStat would also seed the new inventory.
                    const stat = await Deno.stat(file);
                    peer.setSetting(`file-stat-${peer.toLocalPath(vaultPath)}`, `${stat.mtime?.getTime() ?? 0}-${stat.size}`);
                }
            }
        }
        if (inventory === "startup") {
            Deno.watchFs = (() => new ControlledDenoWatcher() as unknown as Deno.FsWatcher) as typeof Deno.watchFs;
            peer.config.scanOfflineChanges = scanOfflineChanges;
            watching = peer.startDenoFsWatch();
            await waitForDenoWatch(peer);
            await settleDenoEvents();
            assertEquals(dispatched.length, 0, "Unchanged startup files should not be synchronised again");
        } else {
            await settleDenoEvents();
        }
        dispatched.length = 0;
        await check({ peer, baseDir, directory, children, dispatched, notices });
    } finally {
        Deno.watchFs = originalWatchFs;
        await peer.stop();
        await watching;
        await Deno.remove(baseDir, { recursive: true });
    }
}

function assertChildDeletions(fixture: DenoRemovalFixture, expected = "removed/deep/other.md,removed/note.md") {
    assert(fixture.dispatched.every((entry) => entry.data === false), "Every notification should be a deletion");
    assertEquals(fixture.dispatched.map((entry) => entry.path).sort().join(","), expected,
        "Only missing child files should be deleted, each exactly once");
}

for (const inventory of ["dispatch", "put", "startup"] as const) {
    for (const scanOfflineChanges of inventory === "startup" ? [false, true] : [false]) {
        Deno.test(`PeerStorage Deno parent removal recovers nested files from ${inventory}, offline scan ${scanOfflineChanges}`, async () => {
            await withDenoRemovalFixture(async (fixture) => {
                await Deno.remove(fixture.directory, { recursive: true });
                fixture.peer.processFile({ kind: "remove", paths: [fixture.directory] });
                await settleDenoEvents();
                assertChildDeletions(fixture);
                assertEquals(await Deno.readTextFile(join(fixture.baseDir, "removed-other", "stay.md")), "synced",
                    "A similarly named sibling should remain intact");
            }, inventory, scanOfflineChanges);
        });
    }
}

Deno.test("PeerStorage Deno parent and repeated child events emit file deletions once", async () => {
    await withDenoRemovalFixture(async (fixture) => {
        await Deno.remove(fixture.directory, { recursive: true });
        const paths = [fixture.directory, ...fixture.children, fixture.directory];
        fixture.peer.processFile({ kind: "remove", paths });
        fixture.peer.processFile({ kind: "modify", paths });
        await settleDenoEvents();
        assertChildDeletions(fixture);
        fixture.peer.processFile({ kind: "remove", paths });
        await settleDenoEvents();
        assertChildDeletions(fixture);
    });
});

Deno.test("PeerStorage Deno deletion rechecks a child recreated during the dispatch delay", async () => {
    await withDenoRemovalFixture(async (fixture) => {
        await Deno.remove(fixture.directory, { recursive: true });
        fixture.peer.processFile({ kind: "remove", paths: [fixture.directory] });
        await new Promise((resolve) => setTimeout(resolve, 150));
        await Deno.mkdir(fixture.directory);
        await Deno.writeTextFile(fixture.children[0], "recreated");
        await settleDenoEvents();
        assertChildDeletions(fixture, "removed/deep/other.md");
        assertEquals(await Deno.readTextFile(fixture.children[0]), "recreated", "The recreated file should remain intact");
    });
});

Deno.test("PeerStorage Deno parent removal checks children even if the parent was recreated", async () => {
    await withDenoRemovalFixture(async (fixture) => {
        await Deno.remove(fixture.directory, { recursive: true });
        await Deno.mkdir(fixture.directory);
        await Deno.writeTextFile(fixture.children[0], "recreated");
        fixture.peer.processFile({ kind: "remove", paths: [fixture.directory] });
        await settleDenoEvents();
        assertChildDeletions(fixture, "removed/deep/other.md");
    });
});

for (const target of ["parent", "child"] as const) {
    for (const [name, error] of [
        ["permission", new Deno.errors.PermissionDenied("controlled permission failure")],
        ["I/O", new Error("controlled I/O failure")],
    ] as const) {
        Deno.test(`PeerStorage Deno deletion preserves inventory after a ${target} stat ${name} error`, async () => {
            await withDenoRemovalFixture(async (fixture) => {
                await Deno.remove(fixture.directory, { recursive: true });
                const originalStat = Deno.stat;
                const failedPath = target === "parent" ? fixture.directory : fixture.children[0];
                try {
                    Deno.stat = ((path: string | URL) => path === failedPath
                        ? Promise.reject(error) : originalStat(path)) as typeof Deno.stat;
                    fixture.peer.processFile({ kind: "remove", paths: [fixture.directory] });
                    await settleDenoEvents();
                    assertChildDeletions(fixture, target === "parent" ? "" : "removed/deep/other.md");
                    assert(fixture.notices.some((notice) => notice.includes(failedPath)), "The failed check should be logged");
                } finally {
                    Deno.stat = originalStat;
                }
                fixture.peer.processFile({ kind: "remove", paths: [fixture.directory] });
                await settleDenoEvents();
                assertChildDeletions(fixture);
            });
        });
    }
}

Deno.test("PeerStorage Deno ancestor events outside baseDir cannot delete known children", async () => {
    await withDenoRemovalFixture(async (fixture) => {
        await Deno.remove(fixture.directory, { recursive: true });
        fixture.peer.processFile({ kind: "remove", paths: [join(fixture.baseDir, "..")] });
        await settleDenoEvents();
        assertChildDeletions(fixture, "");
        fixture.peer.processFile({ kind: "remove", paths: [fixture.directory] });
        await settleDenoEvents();
        assertChildDeletions(fixture);
    });
});

Deno.test("PeerStorage Deno ignores removed empty folders and unknown paths", async () => {
    await withDenoRemovalFixture(async (fixture) => {
        const empty = join(fixture.baseDir, "empty");
        await Deno.mkdir(empty);
        fixture.peer.processFile({ kind: "create", paths: [empty] });
        await settleDenoEvents();
        await Deno.remove(empty);
        fixture.peer.processFile({ kind: "remove", paths: [empty, join(fixture.baseDir, "unknown")] });
        await settleDenoEvents();
        assertChildDeletions(fixture, "");
    });
});

Deno.test("PeerStorage Deno real watcher propagates recursive removal as file deletions", async () => {
    const baseDir = await Deno.makeTempDir({ prefix: "peer-storage-native-removal-" });
    const directory = join(baseDir, "removed");
    const { peer } = makeWritePeer(`${baseDir}/`);
    const deleted: string[] = [];
    peer.dispatchToHub = (_source, path, data) => {
        assertEquals(data, false, "The inventory should produce only file deletions");
        deleted.push(path);
        return Promise.resolve();
    };
    let watching: Promise<void> | undefined;
    try {
        await Deno.mkdir(join(directory, "deep"), { recursive: true });
        await Deno.writeTextFile(join(directory, "note.md"), "synced");
        await Deno.writeTextFile(join(directory, "deep", "other.md"), "synced");
        watching = peer.startDenoFsWatch();
        await waitForDenoWatch(peer);
        await Deno.remove(directory, { recursive: true });
        const deadline = Date.now() + 5000;
        while (deleted.length < 2 && Date.now() < deadline) {
            await new Promise((resolve) => setTimeout(resolve, 20));
        }
        await settleDenoEvents();
        assertEquals(deleted.sort().join(","), "removed/deep/other.md,removed/note.md",
            "The native watcher should delete each child exactly once and skip directories");
    } finally {
        await peer.stop();
        await watching;
        await Deno.remove(baseDir, { recursive: true });
    }
});

Deno.test("PeerStorage Deno watcher stops during the initial inventory", async () => {
    const baseDir = await Deno.makeTempDir({ prefix: "peer-storage-inventory-stop-" });
    const peer = makePeer(baseDir);
    const originalWatchFs = Deno.watchFs;
    const originalReadDir = Deno.readDir;
    let scanned!: () => void;
    let release!: () => void;
    const scanning = new Promise<void>((resolve) => { scanned = resolve; });
    const released = new Promise<void>((resolve) => { release = resolve; });
    Deno.watchFs = (() => new ControlledDenoWatcher() as unknown as Deno.FsWatcher) as typeof Deno.watchFs;
    Deno.readDir = (async function* (path) {
        if (path === baseDir) {
            scanned();
            await released;
        }
        yield* originalReadDir(path);
    }) as typeof Deno.readDir;
    let watching: Promise<void> | undefined;
    try {
        watching = peer.startDenoFsWatch();
        await scanning;
        assert(!peer.health().ok, "An unfinished inventory should remain in the starting state");
        await peer.stop();
        release();
        await watching;
        assert(!peer.health().ok, "Finishing the scan must not restart a stopped watcher");
        assertEquals(peer.watcherDeno, undefined, "The stopped watcher should remain cleared");
    } finally {
        release();
        Deno.readDir = originalReadDir;
        Deno.watchFs = originalWatchFs;
        await peer.stop();
        await watching;
        await Deno.remove(baseDir, { recursive: true });
    }
});

for (const scanOfflineChanges of [false, true]) {
    Deno.test(`PeerStorage Deno inventory continues after a subdirectory disappears, offline scan ${scanOfflineChanges}`, async () => {
        const baseDir = await Deno.makeTempDir({ prefix: "peer-storage-vanishing-inventory-" });
        const vanishing = join(baseDir, "vanishing");
        const remaining = join(baseDir, "remaining");
        const { peer } = makeWritePeer(`${baseDir}/`);
        peer.config.scanOfflineChanges = scanOfflineChanges;
        const dispatched: { path: string; data: FileData | false }[] = [];
        peer.dispatchToHub = (_source, path, data) => {
            dispatched.push({ path, data });
            return Promise.resolve();
        };
        const originalWatchFs = Deno.watchFs;
        const originalReadDir = Deno.readDir;
        Deno.watchFs = (() => new ControlledDenoWatcher() as unknown as Deno.FsWatcher) as typeof Deno.watchFs;
        let removed = false;
        Deno.readDir = (async function* (path) {
            if (path === vanishing) {
                await Deno.remove(vanishing, { recursive: true });
                removed = true;
            }
            yield* originalReadDir(path);
        }) as typeof Deno.readDir;
        let watching: Promise<void> | undefined;
        let startError: unknown;
        try {
            await Deno.mkdir(vanishing);
            await Deno.mkdir(remaining);
            await Deno.writeTextFile(join(remaining, "note.md"), "synced");
            watching = peer.startDenoFsWatch().catch((error) => { startError = error; });
            const deadline = Date.now() + 5000;
            while (!peer.health().ok && startError === undefined && Date.now() < deadline) {
                await new Promise((resolve) => setTimeout(resolve, 10));
            }
            assert(removed, "The subdirectory should disappear during the inventory");
            assert(startError === undefined, `A vanished subdirectory must not abort the watcher: ${startError}`);
            assert(peer.health().ok, "The remaining inventory should finish and the watcher should become healthy");
            await settleDenoEvents();
            dispatched.length = 0;
            await Deno.remove(remaining, { recursive: true });
            peer.processFile({ kind: "remove", paths: [remaining] });
            await settleDenoEvents();
            assertEquals(dispatched.length, 1, "The remaining file should be known despite the interrupted subtree");
            assertEquals(dispatched[0].path, "remaining/note.md", "The remaining file deletion should reach the hub");
            assertEquals(dispatched[0].data, false, "The remaining file should carry a deletion marker");
        } finally {
            Deno.readDir = originalReadDir;
            Deno.watchFs = originalWatchFs;
            await peer.stop();
            await watching;
            await Deno.remove(baseDir, { recursive: true });
        }
    });
}

Deno.test("PeerStorage offline scan never enters an ignored directory", async () => {
    const originalWatchFs = Deno.watchFs;
    const watchers: ControlledDenoWatcher[] = [];
    Deno.watchFs = (() => {
        const watcher = new ControlledDenoWatcher();
        watchers.push(watcher);
        return watcher as unknown as Deno.FsWatcher;
    }) as typeof Deno.watchFs;

    const tempDir = await Deno.makeTempDir({ prefix: "peer-storage-test-" });
    await makeVaultWithIgnorableTrees(tempDir);
    const stats = recordStatPaths();
    try {
        const { peer, dispatched } = makeRecordingPeer(tempDir, {
            scanOfflineChanges: true,
            ignore: IGNORE_PATTERNS,
        });

        const running = peer.startDenoFsWatch();
        await waitFor(() => watchers.length === 1, "the offline scan should complete and start a watcher");
        await waitFor(() => dispatched.length === 2, "both files outside the ignored trees should be dispatched");

        watchers[0].finish();
        await running;

        const paths = dispatched.map((entry) => entry.path).sort().join(",");
        assertEquals(paths, ".gitignore,notes/keep.md", "only files outside the ignored trees should be dispatched");
        assertNothingTouchedIn(stats.paths, "the offline scan must not stat anything inside an ignored tree");
    } finally {
        stats.restore();
        Deno.watchFs = originalWatchFs;
        await Deno.remove(tempDir, { recursive: true });
    }
});

Deno.test("PeerStorage drops live change events inside an ignored directory", async () => {
    const tempDir = await Deno.makeTempDir({ prefix: "peer-storage-test-" });
    await makeVaultWithIgnorableTrees(tempDir);
    const stats = recordStatPaths();
    try {
        const { peer, dispatched } = makeRecordingPeer(tempDir, { ignore: IGNORE_PATTERNS });

        peer.processFile({
            kind: "modify",
            paths: [
                join(tempDir, ".git", "config"),
                join(tempDir, "node_modules", "pkg", "index.js"),
                join(tempDir, "notes", "keep.md"),
            ],
        } as Deno.FsEvent);

        await waitFor(() => dispatched.length === 1, "the changed file outside the ignored trees should be dispatched");
        // Long enough for a leaked ignored event to have arrived as well.
        await sleep(500);

        assertEquals(dispatched.length, 1, "changes inside an ignored tree must not be dispatched");
        assertEquals(dispatched[0].path, "notes/keep.md", "the dispatched change should be the non-ignored file");
        assertNothingTouchedIn(stats.paths, "a live change event inside an ignored tree must not stat the path");
    } finally {
        stats.restore();
        await Deno.remove(tempDir, { recursive: true });
    }
});

Deno.test("PeerStorage drops live delete events inside an ignored directory", async () => {
    const tempDir = await Deno.makeTempDir({ prefix: "peer-storage-test-" });
    await makeVaultWithIgnorableTrees(tempDir);
    const stats = recordStatPaths();
    try {
        const { peer, dispatched } = makeRecordingPeer(tempDir, { ignore: IGNORE_PATTERNS });
        await peer.writeFileStat("notes/keep.md");
        await Deno.remove(join(tempDir, ".git", "config"));
        await Deno.remove(join(tempDir, "notes", "keep.md"));

        peer.processFile({
            kind: "remove",
            paths: [join(tempDir, ".git", "config"), join(tempDir, "notes", "keep.md")],
        } as Deno.FsEvent);

        await waitFor(() => dispatched.length === 1, "the deleted file outside the ignored trees should be dispatched");
        await sleep(500);

        assertEquals(dispatched.length, 1, "deletions inside an ignored tree must not be dispatched");
        assertEquals(dispatched[0].path, "notes/keep.md", "the dispatched deletion should be the non-ignored file");
        assertEquals(dispatched[0].data, false, "a deletion should be dispatched as `false`");
        assertNothingTouchedIn(stats.paths, "a live delete event inside an ignored tree must not stat the path");
    } finally {
        stats.restore();
        await Deno.remove(tempDir, { recursive: true });
    }
});

Deno.test("PeerStorage Chokidar watch prunes ignored paths and drops their events", async () => {
    const originalWatch = chokidar.watch;
    const watchers: ControlledChokidarWatcher[] = [];
    const options: chokidar.WatchOptions[] = [];
    chokidar.watch = ((_path: string, watchOptions: chokidar.WatchOptions) => {
        options.push(watchOptions);
        const watcher = new ControlledChokidarWatcher();
        watchers.push(watcher);
        return watcher as unknown as ReturnType<typeof chokidar.watch>;
    }) as typeof chokidar.watch;

    const tempDir = await Deno.makeTempDir({ prefix: "peer-storage-test-" });
    await makeVaultWithIgnorableTrees(tempDir);
    const stats = recordStatPaths();
    try {
        const { peer, dispatched } = makeRecordingPeer(tempDir, {
            useChokidar: true,
            ignore: IGNORE_PATTERNS,
        });
        await peer.start();
        assertEquals(watchers.length, 1, "Chokidar watcher should be created");

        // The watch itself has to prune, so an ignored tree is never watched.
        const ignored = options[0].ignored as (path: string) => boolean;
        assert(ignored(join(tempDir, ".git")), "the ignored directory itself should be pruned from the watch");
        assert(ignored(join(tempDir, ".git", "config")), "files in an ignored directory should be pruned from the watch");
        assert(!ignored(join(tempDir, "notes", "keep.md")), "a file outside the ignored trees should stay watched");

        // And the handlers filter as well, for events reported before that applies.
        watchers[0].emit("add", join(tempDir, ".git", "config"));
        watchers[0].emit("change", join(tempDir, "node_modules", "pkg", "index.js"));
        watchers[0].emit("unlink", join(tempDir, ".git", "objects", "aa", "deadbeef"));
        watchers[0].emit("change", join(tempDir, "notes", "keep.md"));

        await waitFor(() => dispatched.length === 1, "the changed file outside the ignored trees should be dispatched");
        await sleep(500);

        assertEquals(dispatched.length, 1, "Chokidar events inside an ignored tree must not be dispatched");
        assertEquals(dispatched[0].path, "notes/keep.md", "the dispatched change should be the non-ignored file");
        assertNothingTouchedIn(stats.paths, "Chokidar events inside an ignored tree must not stat the path");

        const stopping = peer.stop();
        watchers[0].finishClose();
        await stopping;
    } finally {
        stats.restore();
        chokidar.watch = originalWatch;
        await Deno.remove(tempDir, { recursive: true });
    }
});

Deno.test("PeerStorage ignore patterns match paths, directories and nothing when unset", () => {
    const withoutPatterns = makePeer("/vault");
    assert(!withoutPatterns.isIgnored(".git/config"), "without patterns nothing should be ignored");

    const { peer } = makeRecordingPeer("/vault", { ignore: IGNORE_PATTERNS });
    assert(peer.isIgnored(".git/config"), "a file in an ignored directory should be ignored");
    assert(peer.isIgnored("notes/sub/.git/config"), "a nested ignored directory should be ignored");
    assert(peer.isIgnored(".git"), "a trailing /** should also cover the directory itself");
    assert(peer.isIgnored("notes/sub/.git"), "a nested ignored directory itself should be ignored");
    assert(peer.isIgnored("node_modules/pkg/index.js"), "a file in an ignored top-level directory should be ignored");
    assert(!peer.isIgnored(".gitignore"), "a pattern must not match a similarly named file");
    assert(!peer.isIgnored("notes/keep.md"), "an unrelated file should not be ignored");
    assert(!peer.isIgnored("notes/node_modules/pkg/index.js"), "a top-level-only pattern should not match nested paths");
    assert(!peer.isIgnored(""), "the peer root itself should never be ignored");
});

// Records every path which is read, alongside recordStatPaths(), to prove that
// descendants of an ignored directory are dropped before their contents are read.
function recordReadPaths() {
    const originalReadTextFile = Deno.readTextFile;
    const originalReadFile = Deno.readFile;
    const paths: string[] = [];
    const record = (path: string | URL) => paths.push((typeof path === "string" ? path : path.pathname).replaceAll("\\", "/"));
    Deno.readTextFile = ((path: string | URL, ...rest: unknown[]) => {
        record(path);
        return (originalReadTextFile as (...args: unknown[]) => Promise<string>)(path, ...rest);
    }) as typeof Deno.readTextFile;
    Deno.readFile = ((path: string | URL, ...rest: unknown[]) => {
        record(path);
        return (originalReadFile as (...args: unknown[]) => Promise<Uint8Array>)(path, ...rest);
    }) as typeof Deno.readFile;
    return {
        paths,
        restore() {
            Deno.readTextFile = originalReadTextFile;
            Deno.readFile = originalReadFile;
        },
    };
}

// Patterns which match only a directory's own name, not the paths below it.
const DIRECTORY_NAME_PATTERNS = ["private", "*.tmp"];

async function makeVaultWithDirectoryNameMatches(tempDir: string) {
    await Deno.mkdir(join(tempDir, "private", "nested"), { recursive: true });
    await Deno.writeTextFile(join(tempDir, "private", "note.md"), "secret");
    await Deno.writeTextFile(join(tempDir, "private", "nested", "deep.md"), "secret");
    await Deno.mkdir(join(tempDir, "cache.tmp"), { recursive: true });
    await Deno.writeTextFile(join(tempDir, "cache.tmp", "entry.md"), "cached");
    await Deno.mkdir(join(tempDir, "notes"), { recursive: true });
    await Deno.writeTextFile(join(tempDir, "notes", "keep.md"), "keep");
}

function assertNothingTouchedBelowMatchedDirectories(paths: string[], message: string) {
    const touched = paths.filter((path) => path.includes("/private/") || path.includes("/cache.tmp/"));
    assertEquals(touched.join(","), "", message);
}

Deno.test("PeerStorage ignores descendants of a directory matched only by its name", () => {
    const { peer } = makeRecordingPeer("/vault", { ignore: DIRECTORY_NAME_PATTERNS });
    assert(peer.isIgnored("private"), "the matched directory itself should be ignored");
    assert(peer.isIgnored("private/note.md"), "a file in a matched directory should be ignored");
    assert(peer.isIgnored("private/nested/deep.md"), "a deeper descendant of a matched directory should be ignored");
    assert(peer.isIgnored("cache.tmp/entry.md"), "a file in a directory matched by a wildcard should be ignored");
    assert(!peer.isIgnored("notes/keep.md"), "an unrelated file should not be ignored");
    assert(!peer.isIgnored("notes/private.md"), "a file merely named like the pattern should not be ignored");
});

Deno.test("PeerStorage offline scan and live events agree on descendants of an ignored directory", async () => {
    const originalWatchFs = Deno.watchFs;
    const watchers: ControlledDenoWatcher[] = [];
    Deno.watchFs = (() => {
        const watcher = new ControlledDenoWatcher();
        watchers.push(watcher);
        return watcher as unknown as Deno.FsWatcher;
    }) as typeof Deno.watchFs;

    const tempDir = await Deno.makeTempDir({ prefix: "peer-storage-test-" });
    await makeVaultWithDirectoryNameMatches(tempDir);
    const stats = recordStatPaths();
    const reads = recordReadPaths();
    try {
        const { peer, dispatched } = makeRecordingPeer(tempDir, {
            scanOfflineChanges: true,
            ignore: DIRECTORY_NAME_PATTERNS,
        });

        const running = peer.startDenoFsWatch();
        await waitFor(() => watchers.length === 1, "the offline scan should complete and start a watcher");
        await waitFor(() => dispatched.length === 1, "the file outside the ignored directories should be dispatched");
        assertEquals(dispatched[0].path, "notes/keep.md", "the offline scan should skip the ignored directories");

        // The same files reported by the live watcher must be dropped as well.
        peer.processFile({
            kind: "modify",
            paths: [
                join(tempDir, "private", "note.md"),
                join(tempDir, "private", "nested", "deep.md"),
                join(tempDir, "cache.tmp", "entry.md"),
            ],
        } as Deno.FsEvent);
        await sleep(500);

        watchers[0].finish();
        await running;

        assertEquals(dispatched.length, 1, "live changes below an ignored directory must not be dispatched");
        assertNothingTouchedBelowMatchedDirectories(stats.paths, "descendants of an ignored directory must not be stat()ed");
        assertNothingTouchedBelowMatchedDirectories(reads.paths, "descendants of an ignored directory must not be read");
    } finally {
        reads.restore();
        stats.restore();
        Deno.watchFs = originalWatchFs;
        await Deno.remove(tempDir, { recursive: true });
    }
});

Deno.test("PeerStorage drops live delete events below a directory matched only by its name", async () => {
    const tempDir = await Deno.makeTempDir({ prefix: "peer-storage-test-" });
    await makeVaultWithDirectoryNameMatches(tempDir);
    const stats = recordStatPaths();
    const reads = recordReadPaths();
    try {
        const { peer, dispatched } = makeRecordingPeer(tempDir, { ignore: DIRECTORY_NAME_PATTERNS });
        await peer.writeFileStat("notes/keep.md");
        await Deno.remove(join(tempDir, "private", "note.md"));
        await Deno.remove(join(tempDir, "cache.tmp", "entry.md"));
        await Deno.remove(join(tempDir, "notes", "keep.md"));

        peer.processFile({
            kind: "remove",
            paths: [
                join(tempDir, "private", "note.md"),
                join(tempDir, "cache.tmp", "entry.md"),
                join(tempDir, "notes", "keep.md"),
            ],
        } as Deno.FsEvent);

        await waitFor(() => dispatched.length === 1, "the deleted file outside the ignored directories should be dispatched");
        await sleep(500);

        assertEquals(dispatched.length, 1, "deletions below an ignored directory must not be dispatched");
        assertEquals(dispatched[0].path, "notes/keep.md", "the dispatched deletion should be the non-ignored file");
        assertEquals(dispatched[0].data, false, "a deletion should be dispatched as `false`");
        assertNothingTouchedBelowMatchedDirectories(stats.paths, "deleted descendants of an ignored directory must not be stat()ed");
        assertNothingTouchedBelowMatchedDirectories(reads.paths, "deleted descendants of an ignored directory must not be read");
    } finally {
        reads.restore();
        stats.restore();
        await Deno.remove(tempDir, { recursive: true });
    }
});

for (const scanOfflineChanges of [false, true]) {
    Deno.test(`PeerStorage ignored startup inventory prunes directories, offline scan ${scanOfflineChanges}`, async () => {
        const baseDir = await Deno.makeTempDir({ prefix: "peer-storage-ignored-inventory-" });
        await makeVaultWithDirectoryNameMatches(baseDir);
        const { peer, dispatched } = makeRecordingPeer(baseDir, {
            ignore: DIRECTORY_NAME_PATTERNS,
            scanOfflineChanges,
        });
        const originalWatchFs = Deno.watchFs;
        const originalReadDir = Deno.readDir;
        const directories: string[] = [];
        const stats = recordStatPaths();
        const reads = recordReadPaths();
        Deno.watchFs = (() => new ControlledDenoWatcher() as unknown as Deno.FsWatcher) as typeof Deno.watchFs;
        Deno.readDir = (async function* (path) {
            if (typeof path === "string") directories.push(peer.toRelativePath(path));
            yield* originalReadDir(path);
        }) as typeof Deno.readDir;
        let watching: Promise<void> | undefined;
        try {
            watching = peer.startDenoFsWatch();
            await waitForDenoWatch(peer);
            if (scanOfflineChanges) {
                await waitFor(() => dispatched.length === 1, "the non-ignored startup file should be sent");
                assertEquals(dispatched[0].path, "notes/keep.md", "Only the non-ignored file should be sent");
            }
            assert(!directories.some((path) => path === "private" || path === "cache.tmp"),
                "The startup inventory must not enter ignored directories");
            assertNothingTouchedBelowMatchedDirectories(stats.paths, "The inventory must not stat ignored descendants");
            assertNothingTouchedBelowMatchedDirectories(reads.paths, "The inventory must not read ignored descendants");
            assertEquals(dispatched.length, scanOfflineChanges ? 1 : 0,
                "Disabling offline syncing should still inventory files without sending their contents");

            dispatched.length = 0;
            await Deno.remove(join(baseDir, "notes"), { recursive: true });
            peer.processFile({ kind: "remove", paths: [join(baseDir, "notes")] });
            await settleDenoEvents();
            assertEquals(dispatched.length, 1, "The inventory should retain the non-ignored child for parent removal");
            assertEquals(dispatched[0].path, "notes/keep.md", "The missing child should use its vault path");
            assertEquals(dispatched[0].data, false, "The missing child should carry a deletion marker");
        } finally {
            Deno.readDir = originalReadDir;
            Deno.watchFs = originalWatchFs;
            reads.restore();
            stats.restore();
            await peer.stop();
            await watching;
            await Deno.remove(baseDir, { recursive: true });
        }
    });
}

Deno.test("PeerStorage parent removal excludes ignored children received from another peer", async () => {
    const baseDir = await Deno.makeTempDir({ prefix: "peer-storage-ignored-parent-removal-" });
    const directory = join(baseDir, "removed");
    const { peer, dispatched } = makeRecordingPeer(baseDir, { ignore: ["**/private"] });
    const originalWatchFs = Deno.watchFs;
    let watching: Promise<void> | undefined;
    try {
        await Deno.mkdir(join(directory, "private"), { recursive: true });
        await Deno.writeTextFile(join(directory, "keep.md"), "already synced");
        await Deno.writeTextFile(join(directory, "private", "local.md"), "excluded");
        Deno.watchFs = (() => new ControlledDenoWatcher() as unknown as Deno.FsWatcher) as typeof Deno.watchFs;
        watching = peer.startDenoFsWatch();
        await waitForDenoWatch(peer);
        assert(await peer.put("removed/private/incoming.md", textFileData("received")),
            "Incoming writes at ignored paths should still be accepted");
        assertEquals(await Deno.readTextFile(join(directory, "private", "incoming.md")), "received",
            "The incoming contents should be written at the ignored path");
        assert(await peer.put("removed/private/deleted.md", textFileData("received")),
            "An ignored file should be available for an incoming deletion");
        assert(await peer.delete("removed/private/deleted.md"), "Incoming deletions at ignored paths should still be accepted");

        const stats = recordStatPaths();
        const reads = recordReadPaths();
        try {
            await Deno.remove(directory, { recursive: true });
            peer.processFile({ kind: "remove", paths: [directory] });
            await settleDenoEvents();
            assertEquals(dispatched.length, 1, "Only the non-ignored child deletion should be sent");
            assertEquals(dispatched[0].path, "removed/keep.md", "The non-ignored child should be deleted");
            assertEquals(dispatched[0].data, false, "The child should carry a deletion marker");
            assertNothingTouchedBelowMatchedDirectories(stats.paths, "Parent removal must not stat ignored children");
            assertNothingTouchedBelowMatchedDirectories(reads.paths, "Parent removal must not read ignored children");
        } finally {
            reads.restore();
            stats.restore();
        }
    } finally {
        Deno.watchFs = originalWatchFs;
        await peer.stop();
        await watching;
        await Deno.remove(baseDir, { recursive: true });
    }
});

Deno.test("PeerStorage imports new directory contents from child-file events", async () => {
    const baseDir = await Deno.makeTempDir({ prefix: "peer-storage-directory-create-" });
    const directory = join(baseDir, ".claude");
    const { peer } = makeWritePeer(baseDir);
    peer.config.ignore = ["**/private"];
    const dispatched: { path: string; data: FileData | false }[] = [];
    peer.dispatchToHub = (_source, path, data) => {
        dispatched.push({ path, data });
        return Promise.resolve();
    };
    try {
        await Deno.mkdir(join(directory, "deep"), { recursive: true });
        await Deno.mkdir(join(directory, "private"));
        await Deno.mkdir(join(baseDir, ".claude-other"));
        await Deno.writeTextFile(join(directory, "settings.json"), "selected settings");
        await Deno.writeTextFile(join(directory, "deep", "other.json"), "nested settings");
        await Deno.writeTextFile(join(directory, "private", "secret.json"), "ignored");
        await Deno.writeTextFile(join(baseDir, ".claude-other", "control.json"), "unrelated");

        // Directory and child-file notifications can arrive together.
        peer.processFile({
            kind: "create",
            paths: [directory, join(directory, "settings.json"), join(directory, "deep", "other.json"),
                join(directory, "private", "secret.json")],
        });
        await settleDenoEvents();

        assertEquals(dispatched.map((event) => event.path).sort().join(","),
            ".claude/deep/other.json,.claude/settings.json",
            "A newly created subtree should send its files without ignored children, directories, or siblings");
        const contents = dispatched.map((event) => {
            assert(event.data !== false, "New files should carry content rather than deletions");
            const data = event.data as FileData;
            return data.data instanceof Uint8Array ? new TextDecoder().decode(data.data) : data.data.join("");
        }).sort().join(",");
        assertEquals(contents, "nested settings,selected settings", "Each new file should retain its content");
        assertEquals(await Deno.readTextFile(join(directory, "private", "secret.json")), "ignored",
            "The ignored file should remain unchanged");
        assertEquals(await Deno.readTextFile(join(baseDir, ".claude-other", "control.json")), "unrelated",
            "The neighbouring directory should remain unchanged");
    } finally {
        await Deno.remove(baseDir, { recursive: true });
    }
});

for (const filename of ["note.md", ".claude/settings.json"]) {
    for (const incomingChange of ["deletion", "update"] as const) {
        Deno.test(`PeerStorage preserves an incoming ${incomingChange} while an earlier write waits | ${filename}`, async () => {
            const baseDir = await Deno.makeTempDir({ prefix: "peer-storage-pending-write-" });
            const path = join(baseDir, ...filename.split("/"));
            const { peer } = makeWritePeer(baseDir);
            const dispatched: { path: string; data: FileData | false }[] = [];
            peer.dispatchToHub = (_source, path, data) => {
                dispatched.push({ path, data });
                return Promise.resolve();
            };
            const originalSetTimeout = globalThis.setTimeout;
            const released = Promise.withResolvers<void>();
            let delayEntered = false;
            let holdNextDelay = true;
            try {
                assertEquals(await peer.put(filename, textFileData("received content")), true,
                    "The incoming write should reach disk before its watcher event");
                globalThis.setTimeout = ((...args: Parameters<typeof setTimeout>) => {
                    const [handler, timeout, ...handlerArgs] = args;
                    if (holdNextDelay && timeout === 250) {
                        holdNextDelay = false;
                        return originalSetTimeout(async () => {
                            delayEntered = true;
                            await released.promise;
                            originalSetTimeout(handler, 0, ...handlerArgs);
                        }, timeout);
                    }
                    return originalSetTimeout(...args);
                }) as typeof setTimeout;

                // Hold completion of the real outgoing delay. The original implementation
                // already has its content snapshot; the incoming change completes while
                // the task still waits. All later timers run normally.
                await peer.dispatch(path);
                await waitFor(() => delayEntered, "The outgoing task should enter its notification delay");
                if (incomingChange === "deletion") {
                    assertEquals(await peer.delete(filename), true,
                        "The incoming deletion should complete while the write waits");
                } else {
                    assertEquals(await peer.put(filename, textFileData("newer received content")), true,
                        "The newer incoming update should complete while the earlier write waits");
                }
                released.resolve();
                await serialized(path, () => Promise.resolve());

                if (incomingChange === "deletion") {
                    let missing = false;
                    try {
                        await Deno.stat(path);
                    } catch (error) {
                        if (!(error instanceof Deno.errors.NotFound)) throw error;
                        missing = true;
                    }
                    assert(missing, "The received deletion should leave the local file absent");
                } else {
                    assertEquals(await Deno.readTextFile(path), "newer received content",
                        "The newer received content should remain on disk");
                }
                assertEquals(JSON.stringify(outgoingContents(dispatched)), "[]",
                    "A queued echo must not overwrite a later received " + incomingChange);

                await Deno.writeTextFile(path, "later local edit");
                await peer.dispatch(path);
                await serialized(path, () => Promise.resolve());
                assertEquals(JSON.stringify(outgoingContents(dispatched)),
                    JSON.stringify([{ path: filename, content: "later local edit" }]),
                    "A later local edit should still reach the Hub exactly once");
            } finally {
                released.resolve();
                await serialized(path, () => Promise.resolve());
                globalThis.setTimeout = originalSetTimeout;
                await Deno.remove(baseDir, { recursive: true });
            }
        });
    }
}

function outgoingContents(events: { path: string; data: FileData | false }[]) {
    return events.map((event) => ({
        path: event.path,
        content: event.data === false ? false : event.data.data instanceof Uint8Array
            ? new TextDecoder().decode(event.data.data) : event.data.data.join(""),
    }));
}

Deno.test("PeerStorage skips a missing file when an outgoing write starts", async () => {
    const baseDir = await Deno.makeTempDir({ prefix: "peer-storage-missing-write-" });
    const path = join(baseDir, "gone.md");
    const { peer, notices } = makeWritePeer(baseDir);
    const dispatched: { path: string; data: FileData | false }[] = [];
    peer.dispatchToHub = (_source, path, data) => {
        dispatched.push({ path, data });
        return Promise.resolve();
    };
    try {
        await peer.dispatch(path);
        await serialized(path, () => Promise.resolve());
        assertEquals(dispatched.length, 0, "A missing file must not produce an outgoing write or deletion");
        assertEquals(notices.length, 0, "A file removed before its write task starts is an expected watcher race");
    } finally {
        await Deno.remove(baseDir, { recursive: true });
    }
});

Deno.test("PeerStorage preserves data after an outgoing read fails", async () => {
    const baseDir = await Deno.makeTempDir({ prefix: "peer-storage-failed-write-" });
    const filename = "note.md";
    const path = join(baseDir, filename);
    const { peer, notices } = makeWritePeer(baseDir);
    const dispatched: { path: string; data: FileData | false }[] = [];
    peer.dispatchToHub = (_source, path, data) => {
        dispatched.push({ path, data });
        return Promise.resolve();
    };
    const originalGet = peer.get.bind(peer);
    try {
        assertEquals(await peer.put(filename, textFileData("received content")), true,
            "The received content should exist before the simulated read failure");
        const repeatHash = peer.cache.get(filename);
        await Deno.writeTextFile(path, "unreadable local edit with more content");
        assertEquals(await peer.isChanged(filename), true, "The local edit should need synchronisation before the failed read");
        peer.get = () => Promise.reject(new Deno.errors.PermissionDenied("Simulated outgoing read failure"));
        await peer.dispatch(path);
        await serialized(path, () => Promise.resolve());
        assertEquals(dispatched.length, 0, "A failed read must not send empty content or a deletion");
        assertEquals(await Deno.readTextFile(path), "unreadable local edit with more content", "A failed read should preserve the local file");
        assertEquals(peer.cache.get(filename), repeatHash, "A failed read should preserve the repeat cache");
        assertEquals(await peer.isChanged(filename), true, "A failed read must leave the local edit eligible for a later offline scan");
        assert(notices.some((message) => message.includes(filename)), "The failed read should identify its file in a notice");

        peer.get = originalGet;
        await Deno.writeTextFile(path, "later readable local edit");
        await peer.dispatch(path);
        await serialized(path, () => Promise.resolve());
        assertEquals(JSON.stringify(outgoingContents(dispatched)),
            JSON.stringify([{ path: filename, content: "later readable local edit" }]),
            "A later readable local change should still reach the Hub");
    } finally {
        peer.get = originalGet;
        await serialized(path, () => Promise.resolve());
        await Deno.remove(baseDir, { recursive: true });
    }
});

type ComparisonFixture = {
    peer: PeerStorage;
    baseDir: string;
    watcher: ControlledChokidarWatcher;
    // Every watcher made so far; a restart adds one.
    watchers: ControlledChokidarWatcher[];
    // A bare raw event of a folder: Chokidar was handed a file event and reported nothing itself.
    raw: (folder: string) => void;
    // Everything sent so far, in a fixed order.
    sent: () => string;
    dispatched: { path: string; data: FileData | false }[];
};

// One comparison (1000 ms after the event), the 250 ms before a dispatch, and the same again for a double.
const ONE_COMPARISON_MS = 2000;
const TWO_COMPARISONS_MS = 3000;

async function withComparisonFixture(
    check: (fixture: ComparisonFixture) => Promise<void>,
    pathNormalizationVersion: 0 | 1 = 1,
    scanOfflineChanges = false,
) {
    const originalWatch = chokidar.watch;
    const originalReadDir = Deno.readDir;
    const originalStat = Deno.stat;
    const baseDir = await Deno.makeTempDir({ prefix: "peer-storage-comparison-" });
    const inbox = join(baseDir, "inbox");
    const watchers: ControlledChokidarWatcher[] = [];
    chokidar.watch = ((_path: string, options: chokidar.WatchOptions) => {
        const watcher = new ControlledChokidarWatcher();
        watcher.ignored = options.ignored as (path: string) => boolean;
        // Chokidar has an entry for the folder above the one it watches, too.
        watcher.watched = {
            [dirname(baseDir)]: [basename(baseDir)],
            [baseDir]: ["inbox"],
            [inbox]: ["a.md", "done"],
            [join(inbox, "done")]: [],
        };
        // Closing is not under test here.
        watcher.finishClose();
        watchers.push(watcher);
        return watcher as unknown as ReturnType<typeof chokidar.watch>;
    }) as typeof chokidar.watch;
    const { peer, dispatched } = makeRecordingPeer(baseDir, {
        useChokidar: true,
        scanOfflineChanges,
        pathNormalizationVersion,
        ignore: ["**/*.tmp"],
    });
    try {
        await Deno.mkdir(join(inbox, "done"), { recursive: true });
        await Deno.writeTextFile(join(inbox, "a.md"), "note");
        await peer.start();
        const watcher = watchers[0];
        await check({
            peer,
            baseDir,
            watcher,
            watchers,
            raw: (folder) => watcher.emit("raw", "rename", "", { watchedPath: join(baseDir, ...folder.split("/")) }),
            sent: () => dispatched.map(({ path, data }) => `${path} ${data === false ? "deleted" : "sent"}`).sort().join(","),
            dispatched,
        });
    } finally {
        Deno.readDir = originalReadDir;
        Deno.stat = originalStat;
        chokidar.watch = originalWatch;
        await peer.stop();
        await sleep(300);
        await Deno.remove(baseDir, { recursive: true });
    }
}

async function moveByLink(baseDir: string, from: string, to: string) {
    await Deno.link(join(baseDir, from), join(baseDir, to));
    await Deno.remove(join(baseDir, from));
}

Deno.test("PeerStorage comparison sends both halves of a move which Chokidar held back", async () => {
    await withComparisonFixture(async ({ baseDir, raw, sent }) => {
        await moveByLink(baseDir, "inbox/a.md", "inbox/done/b.md");
        raw("inbox/done");
        raw("inbox");
        await sleep(ONE_COMPARISON_MS);
        // red on assert: sent() ; today gives ""
        assertEquals(sent(), "inbox/a.md deleted,inbox/done/b.md sent", "Both halves should be sent, each once");
    });
});

// The comparison which finds the removal, the dispatch, and the comparison of all folders after it.
const REMOVAL_AND_ALL_FOLDERS_MS = 3500;

// Every folder which is listed from now on. The fixture puts Deno.readDir back.
function recordListings() {
    const listed: string[] = [];
    const originalReadDir = Deno.readDir;
    Deno.readDir = ((path: string | URL) => {
        listed.push(String(path));
        return originalReadDir(path);
    }) as typeof Deno.readDir;
    return listed;
}

for (const levels of [["done"], ["done", "2026", "12"]]) {
    Deno.test(`PeerStorage comparison sends a move to ${levels.join("/")} of which only the removal had an event`, async () => {
        await withComparisonFixture(async ({ baseDir, watcher, raw, sent }) => {
            let folder = join(baseDir, "inbox");
            for (const level of levels) {
                const names = watcher.watched[folder];
                if (!names.includes(level)) names.push(level);
                folder = join(folder, level);
                watcher.watched[folder] ??= [];
            }
            await Deno.mkdir(folder, { recursive: true });
            const to = ["inbox", ...levels, "b.md"].join("/");
            await moveByLink(baseDir, "inbox/a.md", to);
            raw("inbox");
            await sleep(REMOVAL_AND_ALL_FOLDERS_MS);
            // red on assert: sent() ; today gives "inbox/a.md deleted"
            assertEquals(sent(), `inbox/a.md deleted,${to} sent`, "The arrival should be found without an event of its own");
        });
    });
}

Deno.test("PeerStorage comparison looks at all folders once more for several removals", async () => {
    await withComparisonFixture(async ({ peer, baseDir, raw, sent }) => {
        const names = ["x.md", "y.md", "z.md"];
        for (const name of names) {
            assertEquals(await peer.put(`inbox/${name}`, textFileData(name)), true, "The file should be written");
        }
        const listed = recordListings();
        for (const name of names) await Deno.remove(join(baseDir, "inbox", name));
        raw("inbox");
        await sleep(REMOVAL_AND_ALL_FOLDERS_MS);
        // pin: green today
        assertEquals(sent(), names.map((name) => `inbox/${name} deleted`).join(","), "Every removal should be sent");
        // Changed because the rule changed: old 1, when an event led to its own folder only ;
        // kept because several removals still lead to one pass, which now follows that of the event.
        // red on assert: the listings of the other folder ; today gives 1
        assertEquals(listed.filter((path) => path === join(baseDir, "inbox", "done")).length, 2,
            "One pass should serve the event, and one more all removals");
    });
});

Deno.test("PeerStorage comparison does not look at all folders once more for a received removal", async () => {
    await withComparisonFixture(async ({ peer, baseDir, watcher, raw, sent }) => {
        const path = join(baseDir, "inbox", "received.md");
        assertEquals(await peer.put("inbox/received.md", textFileData("received")), true, "The file should be written");
        assertEquals(await peer.delete("inbox/received.md"), true, "The file should be removed");
        const listed = recordListings();
        watcher.emit("unlink", path);
        raw("inbox");
        await sleep(REMOVAL_AND_ALL_FOLDERS_MS);
        assert(listed.includes(join(baseDir, "inbox")), "The folder of the event should be compared");
        // Changed because the rule changed: old no listing, when an event led to its own folder only ;
        // kept because a received removal still adds no pass to that of its event.
        // red on assert: the listings of the other folder ; today gives 0
        assertEquals(listed.filter((path) => path === join(baseDir, "inbox", "done")).length, 1,
            "Only the event should lead to a pass");
        assertEquals(sent(), "", "A received removal should not be sent back");
    });
});

Deno.test("PeerStorage comparison of all folders stays inside the watched ones", async () => {
    await withComparisonFixture(async ({ baseDir, raw }) => {
        const ignored = join(baseDir, "inbox", "parts.tmp");
        await Deno.mkdir(ignored);
        await Deno.writeTextFile(join(ignored, "part.md"), "part");
        const listed = recordListings();
        await Deno.remove(join(baseDir, "inbox", "a.md"));
        raw("inbox");
        await sleep(REMOVAL_AND_ALL_FOLDERS_MS);
        // red on assert: the other folder is listed ; today gives false
        assertEquals(listed.includes(join(baseDir, "inbox", "done")), true, "The comparison of all folders should have run");
        // pin: green today
        assertEquals(listed.includes(ignored), false, "An ignored folder should not be listed");
        assertEquals(listed.includes(dirname(baseDir)), false, "The folder above should not be listed");
    });
});

Deno.test("PeerStorage comparison sends every file of a folder which went as a whole", async () => {
    await withComparisonFixture(async ({ peer, baseDir, raw, sent }) => {
        for (const path of ["inbox/done/one.md", "inbox/done/deep/two.md"]) {
            assertEquals(await peer.put(path, textFileData(path)), true, "The file should be written");
        }
        await Deno.remove(join(baseDir, "inbox", "done"), { recursive: true });
        raw("inbox");
        await sleep(ONE_COMPARISON_MS);
        // pin: green today
        assertEquals(sent(), "inbox/done/deep/two.md deleted,inbox/done/one.md deleted", "Both files should be sent as deleted");
    });
});

Deno.test("PeerStorage comparison does not repeat what Chokidar reports itself", async () => {
    await withComparisonFixture(async ({ baseDir, watcher, raw, sent }) => {
        await moveByLink(baseDir, "inbox/a.md", "inbox/done/b.md");
        const report = () => {
            watcher.emit("unlink", join(baseDir, "inbox", "a.md"));
            watcher.emit("add", join(baseDir, "inbox", "done", "b.md"));
        };
        raw("inbox/done");
        raw("inbox");
        report();
        await sleep(ONE_COMPARISON_MS);
        // pin: green today
        assertEquals(sent(), "inbox/a.md deleted,inbox/done/b.md sent", "An own report before the comparison should be sent once");
        report();
        await sleep(600);
        // pin: green today
        assertEquals(sent(), "inbox/a.md deleted,inbox/done/b.md sent", "A late own report should not be sent again");
    });
});

Deno.test("PeerStorage comparison reports no deletion from a folder it cannot read", async () => {
    await withComparisonFixture(async ({ baseDir, raw, sent }) => {
        const inbox = join(baseDir, "inbox");
        const originalReadDir = Deno.readDir;
        Deno.readDir = ((path: string | URL) => {
            if (path === inbox) throw new Deno.errors.PermissionDenied("controlled permission failure");
            return originalReadDir(path);
        }) as typeof Deno.readDir;
        await Deno.remove(join(inbox, "a.md"));
        raw("inbox");
        await sleep(ONE_COMPARISON_MS);
        // pin: green today
        assertEquals(sent(), "", "An unreadable folder should not count as an empty one");

        Deno.readDir = originalReadDir;
        raw("inbox");
        await sleep(ONE_COMPARISON_MS);
        // red on assert: sent() ; today gives ""
        assertEquals(sent(), "inbox/a.md deleted", "The next event should send the deletion once the folder can be read");
    });
});

Deno.test("PeerStorage comparison sends no deletion of a file which came back", async () => {
    await withComparisonFixture(async ({ baseDir, raw, sent }) => {
        const path = join(baseDir, "inbox", "a.md");
        await Deno.remove(path);
        raw("inbox");
        await Deno.writeTextFile(path, "note");
        await sleep(ONE_COMPARISON_MS);
        // pin: green today
        assertEquals(sent(), "", "A file which is there again should not be deleted");
    });
});

Deno.test("PeerStorage comparison sends nothing for an ignored path", async () => {
    await withComparisonFixture(async ({ baseDir, raw, sent }) => {
        await Deno.writeTextFile(join(baseDir, "inbox", "part.tmp"), "half");
        await Deno.writeTextFile(join(baseDir, "inbox", "a.md~"), "backup");
        await Deno.writeTextFile(join(baseDir, "inbox", "control.md"), "control");
        raw("inbox");
        await sleep(ONE_COMPARISON_MS);
        // pin: green today. The control file shows that the comparison ran.
        assertEquals(sent(), "inbox/control.md sent", "Only the file which is not ignored should be sent");
    });
});

Deno.test("PeerStorage comparison ends with its watcher", async () => {
    await withComparisonFixture(async ({ peer, baseDir, raw, sent }) => {
        await moveByLink(baseDir, "inbox/a.md", "inbox/done/b.md");
        raw("inbox");
        await peer.stop();
        raw("inbox/done");
        await sleep(ONE_COMPARISON_MS);
        // pin: green today
        assertEquals(sent(), "", "A stopped watcher should send nothing");

        await peer.start();
        await moveByLink(baseDir, "inbox/done/b.md", "inbox/c.md");
        raw("inbox/done");
        raw("inbox");
        await sleep(ONE_COMPARISON_MS);
        // pin: green today
        assertEquals(sent(), "", "A replaced watcher should send nothing");
    });
});

Deno.test("PeerStorage comparison runs once more for any number of events during a comparison", async () => {
    await withComparisonFixture(async ({ baseDir, raw }) => {
        const inbox = join(baseDir, "inbox");
        const originalReadDir = Deno.readDir;
        const release = Promise.withResolvers<void>();
        let comparisons = 0;
        Deno.readDir = ((path: string | URL) => {
            if (path !== inbox) return originalReadDir(path);
            comparisons += 1;
            return (async function* () {
                await release.promise;
                yield* originalReadDir(path);
            })();
        }) as typeof Deno.readDir;
        try {
            raw("inbox");
            await sleep(1500);
            // red on assert: comparisons ; today gives 0
            assertEquals(comparisons, 1, "One comparison should be running");
            raw("inbox");
            raw("inbox");
        } finally {
            release.resolve();
        }
        await sleep(TWO_COMPARISONS_MS);
        assertEquals(comparisons, 2, "Two events during a comparison should lead to one more");
    });
});

Deno.test("PeerStorage comparison sends a received file which is moved before Chokidar has reported it", async () => {
    await withComparisonFixture(async ({ peer, baseDir, watcher, raw, sent }) => {
        assertEquals(await peer.put("inbox/received.md", textFileData("received")), true, "The file should be written");
        // Chokidar has seen the file, waits for the write to finish, and will drop it in silence.
        watcher.watched[join(baseDir, "inbox")].push("received.md");
        watcher.pendingAdds.add(join(baseDir, "inbox", "received.md"));
        raw("inbox");
        await moveByLink(baseDir, "inbox/received.md", "inbox/done/received.md");
        raw("inbox/done");
        raw("inbox");
        await sleep(TWO_COMPARISONS_MS);
        // red on assert: sent() ; today gives ""
        assertEquals(sent(), "inbox/done/received.md sent,inbox/received.md deleted", "Both halves should be sent, each once");
    });
});

Deno.test("PeerStorage comparison sends nothing for a file which came and went unsent", async () => {
    await withComparisonFixture(async ({ baseDir, raw, sent }) => {
        const path = join(baseDir, "inbox", "short.md");
        await Deno.writeTextFile(path, "short");
        raw("inbox");
        await Deno.remove(path);
        raw("inbox");
        await sleep(TWO_COMPARISONS_MS);
        // pin: green today
        assertEquals(sent(), "", "A file which was never sent needs no deletion");
    });
});

Deno.test("PeerStorage comparison enters a new folder which Chokidar does not know", async () => {
    await withComparisonFixture(async ({ baseDir, raw, sent }) => {
        await Deno.mkdir(join(baseDir, "inbox", "new"));
        await Deno.writeTextFile(join(baseDir, "inbox", "new", "c.md"), "new");
        raw("inbox");
        await sleep(TWO_COMPARISONS_MS);
        // red on assert: sent() ; today gives ""
        assertEquals(sent(), "inbox/new/c.md sent", "The file in the new folder should be sent once");
    });
});

Deno.test("PeerStorage comparison enters a new folder under the name of a file which Chokidar dropped", async () => {
    await withComparisonFixture(async ({ baseDir, watcher, raw, sent }) => {
        const folder = join(baseDir, "inbox", "reused");
        watcher.pendingAdds.add(folder);
        watcher._remove(join(baseDir, "inbox"), "reused");
        await Deno.mkdir(folder);
        await Deno.writeTextFile(join(folder, "c.md"), "new");
        raw("inbox");
        await sleep(TWO_COMPARISONS_MS);
        // red on assert: sent() ; today gives ""
        assertEquals(sent(), "inbox/reused/c.md sent", "An entry left behind should not make the folder look watched");
    });
});

Deno.test("PeerStorage comparison goes on after a failure in one folder", async () => {
    await withComparisonFixture(async ({ baseDir, watcher, raw, sent }) => {
        const getWatched = watcher.getWatched.bind(watcher);
        watcher.getWatched = () => {
            watcher.getWatched = getWatched;
            throw new Error("controlled watcher failure");
        };
        await moveByLink(baseDir, "inbox/a.md", "inbox/done/b.md");
        raw("inbox/done");
        raw("inbox");
        await sleep(TWO_COMPARISONS_MS);
        // red: today the failure is an unhandled rejection, and no comparison follows
        assertEquals(sent(), "inbox/a.md deleted,inbox/done/b.md sent", "The other folder and then the failed one should be compared");
    });
});

for (const failing of ["readDir", "stat"] as const) {
    Deno.test(`PeerStorage comparison looks again without an event after a failed ${failing}`, async () => {
        await withComparisonFixture(async ({ baseDir, raw, sent }) => {
            const inbox = join(baseDir, "inbox");
            const late = join(inbox, "late.md");
            await Deno.writeTextFile(late, "late");
            let failures = 0;
            const originalReadDir = Deno.readDir;
            const originalStat = Deno.stat;
            if (failing === "readDir") {
                Deno.readDir = ((path: string | URL) => {
                    if (path === inbox && failures++ === 0) throw new Error("controlled I/O failure");
                    return originalReadDir(path);
                }) as typeof Deno.readDir;
            } else {
                Deno.stat = ((path: string | URL) =>
                    path === late && failures++ === 0
                        ? Promise.reject(new Error("controlled I/O failure"))
                        : originalStat(path)) as typeof Deno.stat;
            }
            raw("inbox");
            await sleep(TWO_COMPARISONS_MS);
            assert(failures > 0, "The controlled failure should have been met");
            // red on assert: sent() ; today gives ""
            assertEquals(sent(), "inbox/late.md sent", "The folder should be compared again, and the file sent once");
        });
    });
}

Deno.test("PeerStorage sends a file which comes back unchanged after its deletion was sent", async () => {
    await withComparisonFixture(async ({ peer, baseDir, raw, sent }) => {
        const path = join(baseDir, "inbox", "received.md");
        const away = join(baseDir, "inbox", "received.tmp");
        assertEquals(await peer.put("inbox/received.md", textFileData("received")), true, "The file should be written");
        // A rename keeps the modification time and the size.
        await Deno.rename(path, away);
        raw("inbox");
        await sleep(ONE_COMPARISON_MS);
        // pin: green today
        assertEquals(sent(), "inbox/received.md deleted", "The deletion should be sent");
        await Deno.rename(away, path);
        raw("inbox");
        await sleep(ONE_COMPARISON_MS);
        // red on assert: sent() ; today gives "inbox/received.md deleted"
        assertEquals(sent(), "inbox/received.md deleted,inbox/received.md sent", "The returning file should be sent");
    });
});

for (const version of [0, 1] as const) {
    Deno.test(`PeerStorage sends an arrival during the listing at the start, path version ${version}`, async () => {
        await withComparisonFixture(async ({ peer, baseDir, watchers, sent }) => {
            const inbox = join(baseDir, "inbox");
            const originalReadDir = Deno.readDir;
            const reached = Promise.withResolvers<void>();
            const release = Promise.withResolvers<void>();
            let held = false;
            await peer.stop();
            Deno.readDir = ((path: string | URL) => {
                if (path !== inbox || held) return originalReadDir(path);
                held = true;
                return (async function* () {
                    reached.resolve();
                    await release.promise;
                    yield* originalReadDir(path);
                })();
            }) as typeof Deno.readDir;
            const starting = peer.start();
            await reached.promise;
            // The clock of the file system runs a few milliseconds behind.
            await sleep(20);
            await Deno.writeTextFile(join(inbox, "late.md"), "late");
            watchers[1].emit("raw", "rename", "late.md", { watchedPath: inbox });
            release.resolve();
            await starting;
            await sleep(ONE_COMPARISON_MS);
            // red on assert: sent() ; today gives ""
            assertEquals(sent(), "inbox/late.md sent", "Only the arrival should be sent, not the file which was there before");
        }, version);
    });
}

Deno.test("PeerStorage still knows a file which it received during the listing at the start", async () => {
    await withComparisonFixture(async ({ peer, baseDir, watchers, sent }) => {
        const inbox = join(baseDir, "inbox");
        await peer.stop();
        const starting = peer.start();
        const raw = () => watchers[1].emit("raw", "rename", "received.md", { watchedPath: inbox });
        assertEquals(await peer.put("inbox/received.md", textFileData("received")), true, "The file should be written");
        raw();
        await starting;
        await sleep(ONE_COMPARISON_MS);
        // pin: green today
        assertEquals(sent(), "", "A received file should not be sent");
        await Deno.remove(join(inbox, "received.md"));
        raw();
        await sleep(ONE_COMPARISON_MS);
        // pin: green today
        assertEquals(sent(), "inbox/received.md deleted", "Its removal should be sent");
    });
});

Deno.test("PeerStorage comparison does not wait for a file whose time is in the future", async () => {
    await withComparisonFixture(async ({ baseDir, raw, sent }) => {
        const path = join(baseDir, "inbox", "future.md");
        const time = new Date(Date.now() + 3_600_000);
        await Deno.writeTextFile(path, "future");
        await Deno.utime(path, time, time);
        raw("inbox");
        await sleep(ONE_COMPARISON_MS);
        // pin: green today
        assertEquals(sent(), "inbox/future.md sent", "The file should be sent");
    });
});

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

// Lets the next sends of a peer fail; the count is of all sends from now on.
function failSends(peer: PeerStorage, failures: number) {
    const attempts = { count: 0 };
    const send = peer.dispatchToHub;
    peer.dispatchToHub = (...args) => {
        attempts.count += 1;
        return attempts.count <= failures ? Promise.reject(new Error("controlled save failure")) : send(...args);
    };
    return attempts;
}

for (const change of ["sent", "deleted"] as const) {
    Deno.test(`PeerStorage tries again when a file could not be ${change}`, async () => {
        await survivingRejections(() => withComparisonFixture(async ({ peer, baseDir, raw, sent }) => {
            const name = change === "sent" ? "c.md" : "a.md";
            const attempts = failSends(peer, 1);
            if (change === "sent") await Deno.writeTextFile(join(baseDir, "inbox", name), "a note");
            else await Deno.remove(join(baseDir, "inbox", name));
            raw("inbox");
            // The first send after 1250 ms, and the retry 1250 ms after that.
            await sleep(3500);
            // red on assert: sent() ; today gives ""
            assertEquals(sent(), `inbox/${name} ${change}`, "The retry should send it, once and without another event");
            assertEquals(attempts.count, 2, "Nothing should be tried after the success");
        }));
    });
}

Deno.test("PeerStorage waits longer after each failed send", async () => {
    await survivingRejections(() => withComparisonFixture(async ({ peer, baseDir, raw }) => {
        const attempts = failSends(peer, Infinity);
        await Deno.remove(join(baseDir, "inbox", "a.md"));
        raw("inbox");
        // Sends after 1.25 s, 2.5 s and 4.5 s. One a second would make at least five.
        await sleep(6500);
        // red on assert: more than one attempt ; today gives false
        assertEquals(attempts.count > 2, true, "The deletion should be tried again");
        // pin: green today
        assertEquals(attempts.count < 5, true, "The waits should grow");
    }));
});

Deno.test("PeerStorage offline scan sends a file whose save failed before the restart", async () => {
    await survivingRejections(() => withComparisonFixture(async ({ peer, baseDir, raw }) => {
        const attempts = failSends(peer, Infinity);
        await Deno.writeTextFile(join(baseDir, "inbox", "c.md"), "a note");
        raw("inbox");
        await sleep(1600);
        assertEquals(attempts.count, 1, "The save should have failed once");
        await peer.stop();
        // The same name finds the same stored record.
        const restarted = makeRecordingPeer(baseDir, { ...peer.config, scanOfflineChanges: true });
        try {
            await restarted.peer.start();
            await sleep(800);
            // red on assert: the file is among those sent ; today gives false
            assertEquals(restarted.dispatched.some(({ path }) => path === "inbox/c.md"), true, "The scan should find it unsent");
        } finally {
            await restarted.peer.stop();
        }
    }));
});

Deno.test("PeerStorage looks at a file again after its send was dropped", async () => {
    await withComparisonFixture(async ({ peer, baseDir, raw }) => {
        const path = join(baseDir, "inbox", "c.md");
        const delivered: string[] = [];
        let first = true;
        peer.dispatchToHub = async (_source, _path, data) => {
            assert(data !== false, "No deletion should be sent");
            const read = data as FileData;
            if (first) {
                first = false;
                await Deno.writeTextFile(path, "replaced, and its event held back");
            }
            if (await read.isStillOnDisk?.()) delivered.push((read.data as string[]).join(""));
        };
        await Deno.writeTextFile(path, "first");
        raw("inbox");
        await sleep(TWO_COMPARISONS_MS + 500);
        // red on assert: the texts delivered ; today gives ""
        assertEquals(delivered.join(","), "replaced, and its event held back", "The replacement should be sent once without an event");
    });
});

Deno.test("PeerStorage comparison leaves a file alone until it has been still for 500 ms", async () => {
    await withComparisonFixture(async ({ baseDir, raw, sent, dispatched }) => {
        const path = join(baseDir, "inbox", "growing.md");
        await Deno.writeTextFile(path, "first");
        raw("inbox");
        await sleep(750);
        await Deno.writeTextFile(path, "first and second");
        await sleep(950);
        // pin: green today
        assertEquals(sent(), "", "A file which has just been written should not be sent yet");
        await sleep(1300);
        // red on assert: the contents sent ; today gives "[]"
        assertEquals(JSON.stringify(outgoingContents(dispatched)),
            JSON.stringify([{ path: "inbox/growing.md", content: "first and second" }]),
            "The finished file should be sent once");
    });
});

// Puts files in the inbox whose times and sizes are on record. The offline scan at the start
// may have scheduled a look at a.md, which has to be over before a test changes that file.
async function receiveInInbox(peer: PeerStorage, names: string[]) {
    for (const name of names) {
        assertEquals(await peer.put(`inbox/${name}`, textFileData(name)), true, "The file should be written");
    }
    await sleep(600);
}

async function replaceByRename(path: string, text: string) {
    await Deno.writeTextFile(`${path}.tmp`, text);
    await Deno.rename(`${path}.tmp`, path);
}

for (const version of [0, 1] as const) {
    Deno.test(`PeerStorage comparison sends a known file which was replaced without a report, path version ${version}`, async () => {
        await withComparisonFixture(async ({ peer, baseDir, raw, dispatched }) => {
            await receiveInInbox(peer, ["a.md"]);
            await replaceByRename(join(baseDir, "inbox", "a.md"), "replaced");
            raw("inbox");
            await sleep(TWO_COMPARISONS_MS);
            // red on assert: the contents sent ; today gives "[]"
            assertEquals(JSON.stringify(outgoingContents(dispatched)),
                JSON.stringify([{ path: "inbox/a.md", content: "replaced" }]),
                "The replacement should be sent once");
        }, version, true);
    });

    Deno.test(`PeerStorage comparison does not send back a write which is not on record yet, path version ${version}`, async () => {
        await withComparisonFixture(async ({ peer, raw, sent }) => {
            await receiveInInbox(peer, ["a.md"]);
            // PeerStorage.putFile() calls this once the file is on disk. The comparison runs meanwhile.
            const record = peer.writeFileStat.bind(peer);
            peer.writeFileStat = async (...args) => {
                await sleep(ONE_COMPARISON_MS);
                return await record(...args);
            };
            const writing = peer.put("inbox/a.md", textFileData("received again"));
            raw("inbox");
            assertEquals(await writing, true, "The file should be written");
            raw("inbox");
            await sleep(ONE_COMPARISON_MS);
            // pin: green today
            assertEquals(sent(), "", "A received file should not be sent back");
        }, version, true);
    });

    Deno.test(`PeerStorage comparison sends a replaced file from a folder without an event, path version ${version}`, async () => {
        await withComparisonFixture(async ({ peer, baseDir, raw, dispatched }) => {
            await receiveInInbox(peer, ["a.md", "done/a.md"]);
            await replaceByRename(join(baseDir, "inbox", "done", "a.md"), "replaced");
            raw("inbox");
            await sleep(TWO_COMPARISONS_MS);
            // red on assert: the contents sent ; today gives "[]"
            assertEquals(JSON.stringify(outgoingContents(dispatched)),
                JSON.stringify([{ path: "inbox/done/a.md", content: "replaced" }]),
                "The replacement should be sent once after an event of another folder");
        }, version, true);
    });

    Deno.test(`PeerStorage comparison does not send back a write to a folder without an event, path version ${version}`, async () => {
        await withComparisonFixture(async ({ peer, baseDir, raw, sent }) => {
            await receiveInInbox(peer, ["a.md", "done/a.md"]);
            // As above: the comparison runs while the write is on disk and not on record.
            const record = peer.writeFileStat.bind(peer);
            peer.writeFileStat = async (...args) => {
                await sleep(ONE_COMPARISON_MS);
                return await record(...args);
            };
            await Deno.writeTextFile(join(baseDir, "inbox", "done", "control.md"), "control");
            const writing = peer.put("inbox/done/a.md", textFileData("received again"));
            raw("inbox");
            assertEquals(await writing, true, "The file should be written");
            raw("inbox");
            await sleep(ONE_COMPARISON_MS);
            // red on assert: sent() ; today gives "". The control file shows that the folder was
            // compared; that a.md is not among those sent is a pin.
            assertEquals(sent(), "inbox/done/control.md sent", "A received file should not be sent back");
        }, version, true);
    });
}

Deno.test("PeerStorage comparison looks at all folders again while files are being written", async () => {
    await withComparisonFixture(async ({ baseDir, raw, sent }) => {
        const inbox = join(baseDir, "inbox");
        const done = join(inbox, "done");
        const originalReadDir = Deno.readDir;
        let written = false;
        Deno.readDir = ((path: string | URL) => {
            // The inbox, whose event it was, has been compared before. No event tells of these two.
            if (path === done && !written) {
                written = true;
                Deno.writeTextFileSync(join(inbox, "late.md"), "late");
                Deno.writeTextFileSync(join(done, "fresh.md"), "fresh");
            }
            return originalReadDir(path);
        }) as typeof Deno.readDir;
        raw("inbox");
        await sleep(TWO_COMPARISONS_MS);
        // red on assert: sent() ; today gives ""
        assertEquals(sent(), "inbox/done/fresh.md sent,inbox/late.md sent", "Both files should be sent");
    });
});

Deno.test("PeerStorage comparison sends each of several replaced files once, whoever reports it", async () => {
    await withComparisonFixture(async ({ peer, baseDir, watcher, raw, sent }) => {
        const names = ["a.md", "b.md", "c.md"];
        await receiveInInbox(peer, names);
        const send = peer.dispatchToHub;
        // A slow database: the send of the reported file is under way when the comparison runs.
        peer.dispatchToHub = async (...args) => {
            await sleep(1500);
            await send(...args);
        };
        for (const name of names) await replaceByRename(join(baseDir, "inbox", name), `${name} replaced`);
        raw("inbox");
        await sleep(500);
        watcher.emit("change", join(baseDir, "inbox", "b.md"));
        // Long enough for a second send of the reported file.
        await sleep(4500);
        // red on assert: sent() ; today gives "inbox/b.md sent"
        assertEquals(sent(), names.map((name) => `inbox/${name} sent`).join(","), "Every replacement should be sent, each once");
    }, 1, true);
});

Deno.test("PeerStorage comparison leaves a known file alone until it has been still for 500 ms", async () => {
    await withComparisonFixture(async ({ peer, baseDir, raw, sent, dispatched }) => {
        const path = join(baseDir, "inbox", "a.md");
        await receiveInInbox(peer, ["a.md"]);
        await Deno.writeTextFile(path, "first");
        raw("inbox");
        await sleep(750);
        await Deno.writeTextFile(path, "first and second");
        await sleep(950);
        // pin: green today
        assertEquals(sent(), "", "A file which has just been written should not be sent yet");
        await sleep(1300);
        // red on assert: the contents sent ; today gives "[]"
        assertEquals(JSON.stringify(outgoingContents(dispatched)),
            JSON.stringify([{ path: "inbox/a.md", content: "first and second" }]),
            "The finished file should be sent once");
    }, 1, true);
});

Deno.test("PeerStorage comparison does not read a known file which is unchanged", async () => {
    await withComparisonFixture(async ({ peer, baseDir, raw, sent }) => {
        await receiveInInbox(peer, ["a.md"]);
        const reads = recordReadPaths();
        try {
            await Deno.writeTextFile(join(baseDir, "inbox", "control.md"), "control");
            raw("inbox");
            await sleep(ONE_COMPARISON_MS);
        } finally {
            reads.restore();
        }
        // pin: green today. The control file shows that the comparison ran.
        assertEquals(sent(), "inbox/control.md sent", "Only the new file should be sent");
        // pin: green today
        assertEquals(reads.paths.some((path) => path.endsWith("/a.md")), false, "The unchanged file should not be read");
    }, 1, true);
});

Deno.test("PeerStorage comparison without the offline scan sends nothing which changed before the start", async () => {
    await withComparisonFixture(async ({ peer, baseDir, watchers, sent }) => {
        const inbox = join(baseDir, "inbox");
        // a.md has never been sent; b.md changes while nothing watches.
        await receiveInInbox(peer, ["b.md"]);
        await peer.stop();
        await replaceByRename(join(inbox, "b.md"), "changed while off");
        await peer.start();
        await Deno.writeTextFile(join(inbox, "control.md"), "control");
        watchers[1].emit("raw", "rename", "control.md", { watchedPath: inbox });
        await sleep(ONE_COMPARISON_MS);
        // pin: green today. The control file shows that the comparison ran.
        assertEquals(sent(), "inbox/control.md sent", "Only the new file should be sent");
    });
});

Deno.test("PeerStorage comparison without the offline scan leaves a changed file in a folder without an event", async () => {
    await withComparisonFixture(async ({ peer, baseDir, watchers, sent }) => {
        const done = join(baseDir, "inbox", "done");
        await receiveInInbox(peer, ["done/b.md"]);
        await peer.stop();
        await replaceByRename(join(done, "b.md"), "changed while off");
        await peer.start();
        await Deno.writeTextFile(join(done, "control.md"), "control");
        watchers[1].emit("raw", "rename", "a.md", { watchedPath: join(baseDir, "inbox") });
        await sleep(ONE_COMPARISON_MS);
        // red on assert: sent() ; today gives "". The control file shows that the folder was
        // compared; that b.md is not among those sent is a pin.
        assertEquals(sent(), "inbox/done/control.md sent", "Only the new file should be sent");
    });
});

Deno.test("PeerStorage comparison leaves an unsent file to the retry which goes with it", async () => {
    await survivingRejections(() => withComparisonFixture(async ({ peer, baseDir, raw }) => {
        await receiveInInbox(peer, ["a.md"]);
        const attempts = failSends(peer, Infinity);
        await replaceByRename(join(baseDir, "inbox", "a.md"), "replaced");
        raw("inbox");
        // The first send fails after 1.25 s. The second event takes the retry along, after 2.75 s.
        await sleep(1500);
        raw("inbox");
        await sleep(2700);
        // red on assert: attempts.count ; today gives 0
        assertEquals(attempts.count, 2, "One comparison should try an unsent file once");
    }, 1, true));
});
