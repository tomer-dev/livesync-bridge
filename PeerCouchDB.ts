import { DirectFileManipulator } from "@vrtmrz/livesync-commonlib";
import {
    type FilePathWithPrefix,
    MILESTONE_DOCID,
    DEVICE_ID_PREFERRED,
    type TweakValues,
} from "@vrtmrz/livesync-commonlib/compat/common/types";
import { PeerCouchDBConf, FileData } from "./types.ts";
import { decodeBinary } from "@vrtmrz/livesync-commonlib/compat/string_and_binary/convert";
import { isPlainText } from "@vrtmrz/livesync-commonlib/compat/string_and_binary/path";
import { DispatchFun, Peer, PeerHealth } from "./Peer.ts";
import { normaliseIdDerivationKey } from "./util.ts";
import { assertPeerMatchesRemoteCase, getPeerPathNormalizationVersion } from "./pathIdentity.ts";
import {
    createBinaryBlob,
    createTextBlob,
    getDocData,
    isDocContentSame,
    unique,
} from "@vrtmrz/livesync-commonlib/compat/common/utils";
import { minimatch } from "minimatch";
import { promiseWithResolver } from "octagonal-wheels/promises";
import { LOG_LEVEL_NOTICE } from "octagonal-wheels/common/logger";

type ManipulatorMetaEntry = Parameters<DirectFileManipulator["getByMeta"]>[0];
type ManipulatorReadyEntry = Awaited<ReturnType<DirectFileManipulator["getByMeta"]>>;
type ResolvedCouchDBPath = {
    sharedPath: string;
    databasePath: FilePathWithPrefix;
    internal: boolean;
};

type PeerCouchDBRuntimeOptions = {
    disableCheckingConfigMismatch?: boolean;
    validateConfiguration?: () => void;
};

// export class PeerInstance()

export class PeerCouchDB extends Peer {
    man!: DirectFileManipulator;
    declare config: PeerCouchDBConf;
    private _started = promiseWithResolver<void>();
    private _connected = false;
    private _remoteEmpty = false;
    // For isOvertaken() and deliver(), both by pathIdentityKey(). The files whose last send failed.
    private failed = new Set<string>();
    // The states of a note which this side has had: the last one saved or delivered, and what it
    // tried to send since then. As `mtime-size`, or "" for a deleted note.
    private known = new Map<string, Set<string>>();
    constructor(conf: PeerCouchDBConf, dispatcher: DispatchFun, private readonly runtimeOptions: PeerCouchDBRuntimeOptions = {}) {
        super(conf, dispatcher);
        const idDerivationKey = normaliseIdDerivationKey(this.config.idDerivationKey);
        this.config.idDerivationKey = idDerivationKey;
        if (idDerivationKey) {
            // The manipulator checks remote document IDs before remote tweaks are applied, so a configured key must select version 1 up front
            this.config.idDerivationVersion ??= 1;
        }
        // The manipulator is built lazily in start(), only after a probe confirms
        // CouchDB is reachable. Building it here would start its one-shot init
        // against a possibly-down CouchDB, then discard and rebuild it on the
        // first successful connection.
    }
    override _getKey(key: string): string {
        if (key !== "since" && key !== "remote-created") return super._getKey(key);
        const url = new URL(this.config.url);
        // Include reverse-proxy paths, but keep credentials out of persisted keys.
        const endpoint = `${url.origin}${url.pathname.replace(/\/+$/, "")}`;
        const pathIdentity = getPeerPathNormalizationVersion(this.config) === 1
            ? [1, this.config.handleFilenameCaseSensitive ?? false]
            : [];
        return `couchdb-checkpoint:${JSON.stringify([this.config.name, this.config.baseDir, endpoint, this.config.database, key, ...pathIdentity])}`;
    }
    // (Re)create the underlying DirectFileManipulator. Its constructor starts a
    // one-shot async database initialisation. Recovering from a failed attempt
    // requires a fresh manipulator because its `ready` promise remains settled.
    private _buildManipulator(): void {
        this.config.syncInternalFiles = (this.config.includeInternal?.length ?? 0) > 0;
        // Release the previous instance if we're rebuilding. Each retry that gets
        // past the probe but fails to connect (CouchDB reachable but e.g. a config
        // error) rebuilds; without this the old manipulator's local DB handle would
        // leak. Best-effort and fire-and-forget — it may be mid-init, and we don't
        // want to block the connect path (or fail it) on teardown.
        const prev = this.man as DirectFileManipulator | undefined;
        this.man = new DirectFileManipulator(this.config, {
            // Bypass node:http compatibility shims for Deno, Traefik, and long-polling connections.
            fetch: (request, init) => globalThis.fetch(request, init),
        });
        // Unbound legacy checkpoints are not reused; read this remote from the beginning.
        this.man.since = this.getSetting("since") ?? "";
        if (prev) void prev.close().catch(() => {});
    }
    private _isCanonicalFilePath(path: string): boolean {
        return path.length > 0 && path.split("/").every(part => part !== "" && part !== "." && part !== "..");
    }
    private _resolveSharedPath(path: string): ResolvedCouchDBPath | false {
        if (!this._isCanonicalFilePath(path) ||
            ["i:", "ix:", "ps:", "h:", "f:"].some(prefix => path.startsWith(prefix))) return false;
        if (path.startsWith(".")) {
            if (!this.config.includeInternal?.some(pattern => minimatch(path, pattern, { dot: true }))) return false;
            return { sharedPath: path, databasePath: `i:${path}` as FilePathWithPrefix, internal: true };
        }
        const databasePath = this.toLocalPath(path);
        if (!this._isCanonicalFilePath(databasePath) || databasePath.startsWith(".")) return false;
        return { sharedPath: path, databasePath: databasePath as FilePathWithPrefix, internal: false };
    }
    private _resolveMetadataPath(path: string): ResolvedCouchDBPath | false {
        if (path.startsWith("i:")) {
            const resolved = this._resolveSharedPath(path.substring(2));
            return resolved && resolved.internal ? resolved : false;
        }
        if (!this._isCanonicalFilePath(path) || path.startsWith(".") || path.includes(":")) return false;
        const baseDir = this.toLocalPath("").replace(/\/+$/, "");
        if (baseDir && !path.startsWith(`${baseDir}/`)) return false;
        const sharedPath = baseDir ? path.substring(baseDir.length + 1) : path;
        const resolved = this._resolveSharedPath(sharedPath);
        return resolved && !resolved.internal && resolved.databasePath === path ? resolved : false;
    }
    private async _canAccessPath(resolved: ResolvedCouchDBPath): Promise<boolean> {
        if (!resolved.internal) return true;
        const alias = this.toLocalPath(resolved.sharedPath) as FilePathWithPrefix;
        try {
            const aliasId = await this.man.path2id(alias);
            const existing = await this.man.rawGet<{ deleted?: boolean; _deleted?: boolean }>(aliasId);
            if (!existing || existing.deleted || existing._deleted) return true;
            this.normalLog(
                `Internal file blocked: ${resolved.databasePath} (ordinary document ${alias} shares ${resolved.sharedPath})`,
                LOG_LEVEL_NOTICE,
            );
        } catch {
            this.normalLog(
                `Internal file blocked: ${resolved.databasePath} (could not inspect ordinary document ${alias})`,
                LOG_LEVEL_NOTICE,
            );
        }
        return false;
    }
    private async _prepareOutgoingPath(path: string): Promise<ResolvedCouchDBPath | false> {
        const resolved = this._resolveSharedPath(path);
        if (!resolved) return false;
        await this._started.promise;
        return await this._canAccessPath(resolved) ? resolved : false;
    }
    private async noteOutcome(pathSrc: string, state: string, send: Promise<boolean>): Promise<boolean> {
        try {
            const saved = await send;
            if (saved) {
                const key = this.pathIdentityKey(pathSrc);
                this.failed.delete(key);
                this.known.set(key, new Set([state]));
            }
            return saved;
        } catch (ex) {
            const key = this.pathIdentityKey(pathSrc);
            this.failed.add(key);
            // It can have landed all the same.
            this.known.set(key, (this.known.get(key) ?? new Set<string>()).add(state));
            throw ex;
        }
    }
    // Whether a retry would go over another device's change which the watch has still to deliver.
    // The place in the database's own change feed tells, so no device's clock counts. An error
    // means that the database could not be asked: the retry has failed again.
    private async isOvertaken(pathSrc: string, path: FilePathWithPrefix): Promise<boolean> {
        const key = this.pathIdentityKey(pathSrc);
        // An empty remote is not watched: nothing would be delivered instead.
        if (!this.failed.has(key) || this._remoteEmpty) return false;
        const id = await this.man.path2id(path);
        const { results } = await this.man.liveSyncLocalDB.localDatabase.changes({
            since: this.man.since,
            selector: { _id: { $eq: id } },
        });
        if (results.length === 0) return false;
        const entry = await this.man.get(path, true);
        if (this.known.get(key)?.has(entry ? `${entry.mtime}-${entry.size}` : "")) return false;
        // The next text is sent unchecked: a change that can never be loaded must not hold back every later one.
        this.failed.delete(key);
        this.normalLog(` Skipped (Newer in the database) ${path} `);
        return true;
    }
    async delete(pathSrc: string, isStillGone?: () => Promise<boolean>): Promise<boolean> {
        const send = this.deleteNote(pathSrc, isStillGone);
        // Only a file's deletion brings the look along.
        return await (isStillGone ? this.noteOutcome(pathSrc, "", send) : send);
    }
    private async deleteNote(pathSrc: string, isStillGone?: () => Promise<boolean>): Promise<boolean> {
        const resolved = await this._prepareOutgoingPath(pathSrc);
        if (!resolved) return false;
        const path = resolved.databasePath;
        if (await this.isRepeating(pathSrc, false)) {
            return false;
        }
        if (await this.isOvertaken(pathSrc, path)) return false;
        // The source looks at the file again after this, and sends what is there then.
        if (isStillGone && !await isStillGone()) {
            await this.forgetRepeat(pathSrc, false);
            this.normalLog(` Skipped (Changed) ${path} `);
            return false;
        }
        const r = await this.man.delete(path);
        if (r) {
            this.receiveLog(` ${path} deleted`);
        } else {
            this.receiveLog(` ${path} delete failed`, LOG_LEVEL_NOTICE);
            // A document which is not there cannot be deleted either, and that is no failure.
            if (isStillGone && await this.man.get(path as FilePathWithPrefix, true)) throw new Error(`Not deleted: ${path}`);
        }
        return r;
    }
    async put(pathSrc: string, data: FileData): Promise<boolean> {
        const send = this.putNote(pathSrc, data);
        // Only a text read from a file brings the look along.
        return await (data.isStillOnDisk ? this.noteOutcome(pathSrc, `${data.mtime}-${data.size}`, send) : send);
    }
    private async putNote(pathSrc: string, data: FileData): Promise<boolean> {
        const resolved = await this._prepareOutgoingPath(pathSrc);
        if (!resolved) return false;
        const path = resolved.databasePath;
        if (await this.isRepeating(pathSrc, data)) {
            return false;
        }
        const type = isPlainText(path) ? "plain" : "newnote";
        const info = {
            ctime: data.ctime,
            mtime: data.mtime,
            size: data.size
        };
        const saveData = (data.data instanceof Uint8Array) ? createBinaryBlob(data.data) : createTextBlob(data.data);
        const old = await this.man.get(path as FilePathWithPrefix, true) as false | ManipulatorMetaEntry;
        // const old = await this.getMeta(path as FilePathWithPrefix);
        if (old && Math.abs(this.compareDate(info, old)) < 3600) {
            const oldDoc = await this.man.getByMeta(old);
            if (oldDoc && ("data" in oldDoc)) {
                const d = oldDoc.type == "plain" ? createTextBlob(oldDoc.data) : createBinaryBlob(new Uint8Array(decodeBinary(oldDoc.data)));
                if (await isDocContentSame(d, saveData)) {
                    this.failed.delete(this.pathIdentityKey(pathSrc));
                    this.normalLog(` Skipped (Same) ${path} `);
                    return false;
                }
            }
        }
        if (await this.isOvertaken(pathSrc, path)) return false;
        // The source looks at the file again after this, and sends what is there then.
        if (data.isStillOnDisk && !await data.isStillOnDisk()) {
            await this.forgetRepeat(pathSrc, data);
            this.normalLog(` Skipped (Changed) ${path} `);
            return false;
        }
        const r = await this.man.put(path, saveData, info, type);
        if (r) {
            this.receiveLog(` ${path} saved`);
        } else {
            this.receiveLog(` ${path} ignored`);
            // The hub does not pass `false` on, and a file must not count as sent.
            if (data.isStillOnDisk) throw new Error(`Not saved: ${path}`);
        }
        return r;
    }
    async get(pathSrc: FilePathWithPrefix): Promise<false | FileData> {
        const resolved = await this._prepareOutgoingPath(pathSrc);
        if (!resolved) return false;
        const path = resolved.databasePath;
        const ret = await this.man.get(path) as false | ManipulatorReadyEntry;
        if (ret === false) {
            return false;
        }
        return {
            ctime: ret.ctime,
            mtime: ret.mtime,
            data: ret.type == "newnote" ? new Uint8Array(decodeBinary(ret.data)) : ret.data,
            size: ret.size,
            deleted: ret.deleted
        };
    }
    async getMeta(pathSrc: FilePathWithPrefix): Promise<false | FileData> {
        const resolved = await this._prepareOutgoingPath(pathSrc);
        if (!resolved) return false;
        const path = resolved.databasePath;
        const ret = await this.man.get(path, true) as false | ManipulatorMetaEntry;
        if (ret === false) {
            return false;
        }
        return {
            ctime: ret.ctime,
            mtime: ret.mtime,
            data: [],
            size: ret.size,
            deleted: ret.deleted
        };
    }
    // Probe CouchDB the same way PouchDB will: a request whose body must parse as
    // JSON. A half-ready CouchDB (or a proxy error page) returns a non-JSON body —
    // exactly the case that used to crash the bridge — so we treat it as "not
    // ready yet" and let the caller retry, fast, instead of waiting on a hung init.
    private async _probeCouch(timeoutMs = 10000): Promise<void> {
        // Read straight from config (the manipulator may not be built yet, and these
        // are the same credentials it will use).
        const url = `${this.config.url}/${this.config.database}`;
        const headers: Record<string, string> = {};
        if (this.config.username) {
            // UTF-8-safe Basic auth: btoa() throws on code points > 0xFF, so a
            // non-ASCII password would otherwise make every probe fail forever even
            // though CouchDB would accept it.
            const creds = `${this.config.username}:${this.config.password ?? ""}`;
            const b64 = btoa(String.fromCharCode(...new TextEncoder().encode(creds)));
            headers["Authorization"] = `Basic ${b64}`;
        }
        // Bounded so a hung connection can't stall either the connect loop or the
        // heartbeat's reachability check (which would look like a wedged process).
        const res = await globalThis.fetch(url, { headers, signal: AbortSignal.timeout(timeoutMs) });
        if (!res.ok) {
            await res.body?.cancel();
            throw new Error(`CouchDB not ready: HTTP ${res.status}`);
        }
        await res.json();
    }

    // Is CouchDB up and serving right now? Uses the same success threshold as the
    // connect probe (200 + parseable JSON), so a still-warming-up CouchDB (refused,
    // or 503) reads as down — we don't want a restart while it boots.
    private async _couchReachable(): Promise<boolean> {
        try {
            await this._probeCouch(5000);
            return true;
        } catch {
            return false;
        }
    }

    // Bound the manipulator's one-shot initialisation so a transport which accepts
    // the request but never answers becomes a retriable failure.
    private _waitReady(timeoutMs: number): Promise<void> {
        let timer: ReturnType<typeof setTimeout> | undefined;
        const timeout = new Promise<never>((_, reject) => {
            timer = setTimeout(() => reject(new Error("CouchDB init timed out")), timeoutMs);
        });
        return Promise.race([this.man.ready.promise as Promise<void>, timeout]).finally(() => {
            if (timer !== undefined) clearTimeout(timer);
        });
    }

    async start(): Promise<void> {
        let attempt = 0;
        // Supervised connect loop. CouchDB may be unreachable or still warming up
        // (classically right after a host reboot, when CouchDB and the bridge start
        // together). Rather than letting a failed connect surface as a fatal
        // unhandled rejection — which crash-looped the bridge into systemd's start
        // limit and left it down for days — retry with capped backoff until CouchDB
        // answers, then begin watching.
        for (;;) {
            try {
                await this._probeCouch();
                // CouchDB answered cleanly; rebuild against it so init starts fresh.
                this._buildManipulator();
                await this._connectAndWatch();
                if (attempt > 0) {
                    this.normalLog(`Connected to CouchDB after ${attempt} retr${attempt === 1 ? "y" : "ies"}.`, LOG_LEVEL_NOTICE);
                }
                this._connected = true;
                this._started.resolve();
                return;
            } catch (e) {
                attempt++;
                const delay = Math.min(30000, 1000 * 2 ** Math.min(attempt - 1, 5));
                this.normalLog(`CouchDB connect attempt ${attempt} failed; retrying in ${delay / 1000}s.`, LOG_LEVEL_NOTICE);
                this.debugLog(`${e instanceof Error ? (e.stack ?? e.message) : e}`);
                await new Promise((r) => setTimeout(r, delay));
            }
        }
    }

    private async _connectAndWatch(): Promise<void> {
        {
            await this._waitReady(15000);
            const w = await this.man.rawGet<Record<string, any>>(MILESTONE_DOCID);
            const tweaks = w && "tweak_values" in w
                ? (w.tweak_values[DEVICE_ID_PREFERRED] ?? Object.values(w.tweak_values)[0]) as TweakValues | undefined
                : undefined;
            if (tweaks) {
                if (this.config.useRemoteTweaks) {
                    // console.log(tweaks)
                    const orgConf = { ...this.config } as Record<string, any>;
                    this.config.customChunkSize = tweaks.customChunkSize ?? this.config.customChunkSize;
                    this.config.minimumChunkSize = tweaks.minimumChunkSize ?? this.config.minimumChunkSize;
                    if (tweaks.encrypt && !this.config.passphrase) {
                        throw new Error("Remote database is encrypted but no passphrase provided.");
                    }
                    if (tweaks.usePathObfuscation && !this.config.obfuscatePassphrase) {
                        throw new Error("Remote database is obfuscated but no obfuscate passphrase provided.");
                    }
                    this.config.hashAlg = tweaks.hashAlg ?? this.config.hashAlg;
                    this.config.maxAgeInEden = tweaks.maxAgeInEden ?? this.config.maxAgeInEden;
                    this.config.maxTotalLengthInEden = tweaks.maxTotalLengthInEden ?? this.config.maxTotalLengthInEden;
                    this.config.maxChunksInEden = tweaks.maxChunksInEden ?? this.config.maxChunksInEden;
                    this.config.useEden = tweaks.useEden ?? this.config.useEden;
                    if (!this.config.enableCompression != !tweaks.enableCompression) {
                        throw new Error("Compression setting mismatched.");
                    }
                    this.config.useDynamicIterationCount = tweaks.useDynamicIterationCount ?? this.config.useDynamicIterationCount;
                    this.config.enableChunkSplitterV2 = tweaks.enableChunkSplitterV2 ?? this.config.enableChunkSplitterV2;
                    this.config.chunkSplitterVersion = tweaks.chunkSplitterVersion ?? this.config.chunkSplitterVersion;
                    this.config.E2EEAlgorithm = tweaks.E2EEAlgorithm ?? this.config.E2EEAlgorithm;
                    this.config.minimumChunkSize = tweaks.minimumChunkSize ?? this.config.minimumChunkSize;
                    this.config.customChunkSize = tweaks.customChunkSize ?? this.config.customChunkSize;
                    this.config.doNotUseFixedRevisionForChunks = tweaks.doNotUseFixedRevisionForChunks ?? this.config.doNotUseFixedRevisionForChunks;
                    this.config.handleFilenameCaseSensitive = tweaks.handleFilenameCaseSensitive ?? false;
                    this.config.idDerivationVersion = tweaks.idDerivationVersion ?? this.config.idDerivationVersion;
                    this.config.encryptInternalMetadata = tweaks.encryptInternalMetadata ?? this.config.encryptInternalMetadata;
                    const newConf = { ...this.config } as Record<string, any>;
                    const diff = unique([...Object.keys(orgConf), ...Object.keys(tweaks)]).filter(k => orgConf[k] != newConf[k]);
                    if (diff.length > 0) {
                        this.normalLog(`Remote tweaks changed --->`);
                        for (const diffKey of diff) {
                            this.normalLog(`${diffKey}\t: ${orgConf[diffKey]} \t : ${newConf[diffKey]}`);
                        }
                        this.normalLog(`<--- Remote tweaks changed`);
                    }
                }
                assertPeerMatchesRemoteCase(this.config, tweaks, this.runtimeOptions.disableCheckingConfigMismatch === true);
            }
            this.runtimeOptions.validateConfiguration?.();
            if (tweaks && this.config.useRemoteTweaks) {
                // A fresh manipulator applies the adopted policy to all service settings and database managers.
                this._buildManipulator();
                await this._waitReady(15000);
            }
            // Remote tweak adoption can select another NFC checkpoint namespace.
            this.man.since = this.getSetting("since") ?? "";
            if (!w) {
                this.normalLog(`Remote database looks like empty. fetch from the first.`);
                this.man.since = "";
                this.setSetting("since", "");
                this.setSetting("remote-created", "0");
                // Connected fine; there's just nothing to watch yet. Mark it so health
                // counts this as syncing rather than a stuck "not watching" state.
                this._remoteEmpty = true;
                return;
            }
            const created = w.created;
            if (this.getSetting("remote-created") !== `${created}`) {
                this.man.since = "";
                this.setSetting("since", "");
                this.normalLog(`Remote database looks like rebuilt. fetch from the first again.`);
                this.setSetting("remote-created", `${created}`);
            } else {
                this.normalLog(`Watch starting from ${this.man.since}`);
            }
            this.man.beginWatch(async (entry) => {
                const resolved = this._resolveMetadataPath(entry.path);
                if (resolved && await this._canAccessPath(resolved)) {
                    const path = resolved.sharedPath;
                    if (entry.deleted || entry._deleted) {
                        this.sendLog(`${path} delete detected`);
                        await this.dispatchDeleted(path);
                    } else {
                        const d = entry.type == "plain" ? entry.data : new Uint8Array(decodeBinary(entry.data));
                        const docData = { ctime: entry.ctime, mtime: entry.mtime, size: entry.size, deleted: entry.deleted || entry._deleted, data: d };
                        this.sendLog(`${path} change detected`);
                        await this.dispatch(path, docData);
                    }
                }
            }, (entry) => this._resolveMetadataPath(entry.path) !== false,
            (seq) => this.advanceSince(seq));
        }
    }
    // Only Commonlib's acknowledged, contiguous position reaches this method.
    // Persist it before moving the reconnect position so a storage error remains retryable.
    advanceSince(seq?: string | number): void {
        if (seq === undefined || seq === null || `${seq}` === "") return;
        this.setSetting("since", `${seq}`);
        this.man.since = `${seq}`;
    }
    async dispatch(path: string, data: FileData | false) {
        if (data === false) return;
        // Reject inconsistent empty data before recording repeats or delivering it to peers.
        // A later valid empty update must still be dispatched.
        if (data.size > 0 && (data.data instanceof Uint8Array
            ? data.data.byteLength === 0
            : getDocData(data.data).length === 0)) {
            this.normalLog(
                `Empty update blocked: ${path} (${data.size} bytes reported, 0 bytes received)`,
                LOG_LEVEL_NOTICE,
            );
            return;
        }
        await this.deliver(path, data, `${data.mtime}-${data.size}`);
    }
    async dispatchDeleted(path: string) {
        await this.deliver(path, false, "");
    }
    private async deliver(path: string, data: FileData | false, state: string) {
        const key = this.pathIdentityKey(path);
        // The file holds something later which is still to be sent.
        if (this.failed.has(key) && this.known.get(key)?.has(state)) return;
        const repeating = await this.isRepeating(path, data);
        if (!repeating) {
            try {
                await this.dispatchToHub(this, path, data);
            } catch (error) {
                // A rejected delivery must remain eligible for the watcher's retry.
                this.cache.clear();
                throw error;
            }
        }
        const states = this.failed.has(key) ? this.known.get(key) : undefined;
        this.known.set(key, (states ?? new Set<string>()).add(state));
        // A repeat has not reached the file.
        if (!repeating) this.failed.delete(key);
    }
    async stop(): Promise<void> {
        // `man` may not exist yet if stop() races a still-connecting start().
        this.man?.endWatch();
        return await Promise.resolve();
    }
    // Synchronous snapshot. `ok` means actually syncing — connected AND either
    // watching or a known-empty remote. A brief `watching` dip during the 10s
    // self-healing reconnect makes ok=false, but the Quadlet healthcheck's retry
    // window (3 × 30s) absorbs that, so it doesn't cause a restart. backendUp is
    // only asserted here when we're syncing; probeHealth() refines it otherwise.
    override health(): PeerHealth {
        const watching = this.man?.watching === true;
        const syncing = this._connected && (watching || this._remoteEmpty);
        return {
            name: this.config.name,
            type: "couchdb",
            ok: syncing,
            detail: !this._connected ? "connecting" : (watching ? "watching" : (this._remoteEmpty ? "connected (empty remote)" : "reconnecting")),
            backendUp: syncing,
            restartWorthy: false,
        };
    }
    // Backend reachability for the base restart logic — probe CouchDB (bounded). The
    // base only calls this once a peer has been healthy and is now failing, so a
    // CouchDB outage (probe fails → backendUp false) keeps the peer non-restart-worthy.
    override checkBackendUp(): Promise<boolean> {
        return this._couchReachable();
    }
}
