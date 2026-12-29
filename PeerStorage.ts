import { PeerStorageConf, FileData } from "./types.ts";
import { delay, getDocData } from "@vrtmrz/livesync-commonlib/compat/common/utils";
import { isPlainText } from "@vrtmrz/livesync-commonlib/compat/string_and_binary/path";
import { parse, format, relative, basename, dirname, join, resolve, SEPARATOR, isAbsolute } from "@std/path";
import { format as posixFormat, parse as posixParse } from "@std/path/posix";
import { scheduleOnceIfDuplicated, withLock } from "octagonal-wheels/concurrency/lock";
import { DispatchFun, Peer, PeerHealth } from "./Peer.ts";
import chokidar from "chokidar";
import { minimatch } from "minimatch";
import { parseFilePath, type PathComparisonSettings } from "@vrtmrz/livesync-commonlib/storage";
import { DenoStoragePathAccess } from "./DenoStoragePathAccess.ts";
import { getPeerPathNormalizationVersion } from "./pathIdentity.ts";

import { scheduleTask } from "octagonal-wheels/concurrency/task";
import {
    Logger,
    LOG_LEVEL_INFO,
    LOG_LEVEL_NOTICE,
    LOG_LEVEL_VERBOSE,
} from "octagonal-wheels/common/logger";

// Ignore patterns are matched with minimatch, the same matcher the CouchDB peer uses
// for `includeInternal`. `dot` is needed because the directories which are worth
// ignoring at all are usually dot-directories, such as `.git`.
const IGNORE_MATCH_OPTIONS = { dot: true } as const;

// Chokidar holds an event which comes while it lists the folder, and drops it after
// this time. What it reports itself, it has normally reported by then.
const FOLDER_COMPARISON_DELAY_MS = 1000;
// A folder whose comparison failed, or a file whose send failed, is tried again after 1 s,
// 2 s, 4 s and so on up to this.
const LONGEST_RETRY_DELAY_MS = 60_000;
// How long a file must have been left alone before it is sent.
const WRITE_SETTLED_MS = 500;

// Members of Chokidar's watcher which its types leave out (3.6.0 in deno.lock).
type ChokidarInternals = {
    // Forgets a name, cancels its pending write, and reports `unlink` unless that write was its `add`.
    _remove(directory: string, item: string): void;
    // The configured patterns and the editor backup files which Chokidar skips by itself.
    _isIgnored(path: string): boolean;
};

// The paths of files, with an index of what is known under each folder. A folder has an
// entry as long as there is a known file somewhere below it.
class KnownFiles {
    private files = new Set<string>();
    private children = new Map<string, Set<string>>();

    has(path: string) {
        return this.files.has(path);
    }
    add(path: string) {
        if (this.files.has(path)) return;
        this.files.add(path);
        let child = path;
        for (let folder = dirname(child); folder !== child; folder = dirname(child)) {
            const siblings = this.children.get(folder);
            if (siblings) {
                siblings.add(child);
                return;
            }
            this.children.set(folder, new Set([child]));
            child = folder;
        }
    }
    delete(path: string) {
        if (!this.files.delete(path)) return;
        // A path can be known as a file and as a folder when one has replaced the other.
        let child = path;
        while (!this.files.has(child) && !this.children.has(child)) {
            const folder = dirname(child);
            const siblings = this.children.get(folder);
            if (!siblings) return;
            siblings.delete(child);
            if (siblings.size > 0) return;
            this.children.delete(folder);
            child = folder;
        }
    }
    clear() {
        this.files.clear();
        this.children.clear();
    }
    // The known files and the folders with known files directly under a folder.
    under(folder: string): Iterable<string> {
        return this.children.get(folder) ?? [];
    }
    // The path itself if it is a known file, and every known file below it.
    *filesAt(path: string): Generator<string> {
        if (this.files.has(path)) yield path;
        for (const child of this.under(path)) yield* this.filesAt(child);
    }
}

export class PeerStorage extends Peer {
    declare config: PeerStorageConf;
    // The platform's path separator; a field so tests can simulate Windows on any OS.
    pathSeparator: string = SEPARATOR;
    // Obsidian's Vault supplies per-file delete events when a folder is removed, and
    // Self-hosted LiveSync ignores folder events. Deno.watchFs may report only the
    // removed parent, so retain file paths to emulate the missing child events.
    // The children cannot be enumerated from disk after their folder has gone.
    // With Chokidar, the folders are compared with these paths after an event.
    private knownFiles = new KnownFiles();
    private folderComparison?: ReturnType<typeof setTimeout>;
    // Set while Chokidar watches.
    private compareAllFolders?: () => void;
    private retryUnsent?: () => void;
    // Files whose last send, or the send of whose deletion, has failed. With Chokidar they are
    // tried again by the timer of the comparisons, otherwise at their next event.
    private unsent = new Set<string>();
    private readyDenoWatcher?: Deno.FsWatcher;
    private readyChokidarWatcher?: chokidar.FSWatcher;


    constructor(conf: PeerStorageConf, dispatcher: DispatchFun) {
        super(conf, dispatcher);
    }

    private createPathAccess(): DenoStoragePathAccess | undefined {
        if (getPeerPathNormalizationVersion(this.config) === 0) return undefined;
        return new DenoStoragePathAccess(
            this.toStoragePath(this.toLocalPath(".")),
            this.config.handleFilenameCaseSensitive ?? false,
        );
    }

    private pathPolicy(access?: DenoStoragePathAccess): PathComparisonSettings | undefined {
        if (!access) return undefined;
        return { pathNormalizationVersion: 1, handleFilenameCaseSensitive: access.handleFilenameCaseSensitive };
    }

    private async storageOperation<T>(
        path: string,
        access: DenoStoragePathAccess | undefined,
        operation: () => Promise<T>,
    ): Promise<T> {
        if (!access) return await operation();
        const key = this.pathIdentityKey(path, this.pathPolicy(access));
        return await withLock(this._getKey(`storage-operation:${key}`), async () => {
            try {
                return await operation();
            } catch (error) {
                this.cache.clear();
                throw error;
            }
        });
    }

    private async resolveStoragePath(pathSrc: string, access?: DenoStoragePathAccess, forWrite = false): Promise<string> {
        if (!access) return this.toStoragePath(this.toLocalPath(pathSrc));
        const input = parseFilePath(pathSrc);
        const path = forWrite ? await access.resolveForWrite(input) : await access.resolveExisting(input);
        if (path === null) throw new Deno.errors.NotFound(`Storage file not found: ${pathSrc}`);
        return access.absolute(path);
    }

    private fileStatKey(pathSrc: string, access?: DenoStoragePathAccess): string {
        if (!access) return `file-stat-${this.toLocalPath(pathSrc)}`;
        return `nfc-file-stat:${JSON.stringify([
            access.handleFilenameCaseSensitive,
            this.pathIdentityKey(pathSrc, this.pathPolicy(access)),
        ])}`;
    }

    private ignorePatterns?: string[];

    // The configured patterns, plus the bare directory form of every `dir/**` pattern.
    // `**/.git/**` matches everything inside `.git` but not `.git` itself, and the
    // directory itself is exactly what has to be recognised to stay out of the tree.
    // As a consequence a trailing `/**` also covers the entry with that name.
    private getIgnorePatterns(): string[] {
        if (!this.ignorePatterns) {
            const configured = this.config.ignore ?? [];
            const directories = configured
                .filter((pattern) => pattern.endsWith("/**"))
                .map((pattern) => pattern.slice(0, -"/**".length));
            this.ignorePatterns = [...configured, ...directories];
        }
        return this.ignorePatterns;
    }

    // Whether a peer-relative POSIX path is excluded from synchronisation.
    // A path is also excluded when any of its ancestor directories is: the scans
    // prune an ignored directory, so live events for its descendants have to be
    // dropped as well, even when a pattern such as `private` or `*.tmp` only
    // matches the directory itself.
    isIgnored(path: string): boolean {
        if (!path) return false;
        const patterns = this.getIgnorePatterns();
        if (patterns.length === 0) return false;
        const segments = path.split("/");
        for (let depth = 1; depth <= segments.length; depth++) {
            const candidate = segments.slice(0, depth).join("/");
            if (patterns.some((pattern) => minimatch(candidate, pattern, IGNORE_MATCH_OPTIONS))) {
                return true;
            }
        }
        return false;
    }

    // Peer-relative POSIX path of an absolute path as the watchers report it.
    toRelativePath(pathSrc: string) {
        return this.toPosixPath(relative(this.toStoragePath(this.toLocalPath(".")), pathSrc));
    }

    async delete(pathSrc: string): Promise<boolean> {
        const access = this.createPathAccess();
        return await this.storageOperation(pathSrc, access, () => this.deleteFile(pathSrc, access));
    }
    private async deleteFile(pathSrc: string, access?: DenoStoragePathAccess): Promise<boolean> {
        if (this.isUnsafeVaultPath(pathSrc)) {
            this.normalLog(`Delete skipped: ${pathSrc} (the path contains the local path separator)`, LOG_LEVEL_NOTICE);
            return false;
        }
        let path: string;
        try {
            path = await this.resolveStoragePath(pathSrc, access);
        } catch (error) {
            if (access && error instanceof Deno.errors.NotFound) {
                await this.isRepeating(pathSrc, false, this.pathPolicy(access));
                return false;
            }
            throw error;
        }
        // Keyed by the vault path, like dispatchDeleted(), so the resulting watcher event is a repeat.
        if (await this.isRepeating(pathSrc, false, this.pathPolicy(access))) {
            return false;
        }
        try {
            await Deno.remove(path);
            this.receiveLog(` ${path} deleted`);
        } catch (ex) {
            this.receiveLog(` ${path} delete failed`, LOG_LEVEL_NOTICE);
            Logger(ex, LOG_LEVEL_VERBOSE);
            if (access) {
                this.cache.clear();
                throw ex;
            }
            return false;
        }
        this.knownFiles.delete(path);
        this.runScript(path, true);
        return true;
    }
    async put(pathSrc: string, data: FileData): Promise<boolean> {
        const access = this.createPathAccess();
        return await this.storageOperation(pathSrc, access, () => this.putFile(pathSrc, data, access));
    }
    private async putFile(pathSrc: string, data: FileData, access?: DenoStoragePathAccess): Promise<boolean> {
        if (this.isUnsafeVaultPath(pathSrc)) {
            this.normalLog(`Write skipped: ${pathSrc} (the path contains the local path separator)`, LOG_LEVEL_NOTICE);
            return false;
        }
        const lp = this.toLocalPath(pathSrc);
        const path = await this.resolveStoragePath(pathSrc, access, true);
        try {
            const incoming = data.data instanceof Uint8Array
                ? data.data
                : new TextEncoder().encode(getDocData(data.data));
            // Preserve existing content when an empty payload conflicts with its reported size.
            // Check before recording repeats so a later valid empty update can still be saved.
            if (incoming.byteLength === 0 && data.size > 0) {
                let existingSize = -1;
                try {
                    existingSize = (await Deno.stat(path)).size;
                } catch (_e) {
                    existingSize = -1;
                }
                if (existingSize > 0) {
                    this.normalLog(
                        `Empty write blocked: ${lp} (${existingSize} bytes on disk, ${data.size} bytes reported, 0 bytes received)`,
                        LOG_LEVEL_NOTICE,
                    );
                    return false;
                }
            }
            // Keyed by the vault path, like dispatch(), so the resulting watcher event is a repeat.
            if (await this.isRepeating(pathSrc, data, this.pathPolicy(access))) {
                this.receiveLog(`${lp} save repeating`);
                return false;
            }
            const dirName = dirname(path);
            try {
                await Deno.mkdir(dirName, { recursive: true });
            } catch (ex) {
                // While recursive is true, mkdir will not raise the `AlreadyExist`.
                if (access) throw ex;
                console.log(ex);
            }
            const fp = await Deno.open(path, { read: true, write: true, create: true });
            const writtensize = await fp.write(incoming);
            await fp.truncate(writtensize);
            await fp.utime(new Date(data.mtime), new Date(data.mtime));
            const stat = await fp.stat();
            fp.close();
            this.receiveLog(`${lp} saved`);
            await this.writeFileStat(pathSrc, stat, access);
            this.runScript(path, false);
            return true;
        } catch (ex) {
            Logger(ex, LOG_LEVEL_INFO);
            this.receiveLog(`${lp} save failed`);
            if (access) {
                this.cache.clear();
                throw ex;
            }
            return false;
        }
    }

    async runScript(filename: string, isDeleted: boolean): Promise<boolean> {
        if (!this.config.processor) return false;
        if (!this.config.processor.cmd) return false;

        // const result = [];
        try {
            // const startDate = new Date();
            const cmd = this.config.processor.cmd;
            const mode = isDeleted ? "deleted" : "modified";
            const args = this.config.processor.args.map(e => {
                if (e == "$filename") return filename;
                if (e == "$mode") return mode;
                return e
            });
            // const dateStr = startDate.toLocaleString();
            const scriptLineMessage = `Script: called ${cmd} with args ${JSON.stringify(args)}`;
            this.normalLog(`Processor : ${scriptLineMessage}`)
            const command = new Deno.Command(
                cmd, {
                args: args,
                cwd: ".",
                env: {
                    filename: filename,
                    mode: mode
                }
            });
            // const start = performance.now();
            const { code, stdout, stderr } = await command.output();
            // const end = performance.now();
            const stdoutText = new TextDecoder().decode(stdout);
            const stderrText = new TextDecoder().decode(stderr);
            // result.push(`# Processor called: ${dateStr}\n`);
            // result.push(`command: \`${scriptLineMessage}\``);
            if (code === 0) {
                this.normalLog("Processor called: Performed successfully.")
                // result.push("Processor called: Performed successfully.")
                this.normalLog(stdoutText);
            } else {
                this.normalLog("Processor called: Performed but with some errors.")
                // result.push("Processor called: Performed but with some errors.")
                this.normalLog(stderrText, LOG_LEVEL_NOTICE);
            }
            // result.push(`\n- Spent ${Math.ceil(end - start) / 1000} ms`);
            // result.push("## --STDOUT--\n")
            // result.push("```\n" + stdoutText + "\n```");
            // result.push("## --STDERR--n")
            // result.push("```\n" + stderrText + "\n```");
            // const strResult = result.join("\n");
            return true;
        } catch (ex) {
            this.normalLog("Processor: Error on processing");;
            // this.normalLog(ex);
            this.normalLog(JSON.stringify(ex, null, 2));
            return false;
        }

    }

    async get(pathSrc: string, access = this.createPathAccess()): Promise<false | FileData> {
        return await this.storageOperation(pathSrc, access, () => this.getFile(pathSrc, access));
    }
    private async getFile(pathSrc: string, access?: DenoStoragePathAccess): Promise<false | FileData> {
        const path = await this.resolveStoragePath(pathSrc, access);
        const stat = await Deno.stat(path);
        if (!stat.isFile) {
            return false;
        }
        const ret: FileData = {
            ctime: stat.mtime?.getTime() ?? 0,
            mtime: stat.mtime?.getTime() ?? 0,
            size: stat.size,
            data: [],
        };
        if (isPlainText(path)) {
            ret.data = [await Deno.readTextFile(path)];
        } else {
            ret.data = await Deno.readFile(path);
        }
        return ret;
    }
    watcher?: chokidar.FSWatcher;

    private async closeChokidarWatcher(watcher?: chokidar.FSWatcher): Promise<void> {
        if (!watcher) return;
        try {
            await watcher.close();
        } catch (ex) {
            // Chokidar may already have closed the watcher after an error.
            Logger(ex, LOG_LEVEL_VERBOSE);
        }
    }

    dispatch(pathSrc: string, access = this.createPathAccess(), isCurrent = () => true): Promise<void> {
        const lP = this.toStoragePath(this.toLocalPath("."));
        const path = this.toPosixPath(relative(lP, pathSrc));
        if (this.isOutsideBaseDir(path)) return Promise.resolve();

        if (this.isIgnored(path)) {
            this.debugLog(`${path} ignored`);
            return Promise.resolve();
        }

        scheduleOnceIfDuplicated(pathSrc, async () => {
            let data: FileData | false;
            let key: string;
            let recorded: string | null;
            try {
                await delay(250);
                if (!isCurrent()) return;
                // Read after waiting so a completed incoming update or deletion
                // supersedes the earlier watcher event's content.
                data = await this.get(path, access);
                if (!isCurrent()) return;
                key = this.fileStatKey(path, access);
                recorded = this.getSetting(key);
                if (data !== false) this.knownFiles.add(await this.resolveStoragePath(path, access));
            } catch (ex) {
                if (!(ex instanceof Deno.errors.NotFound)) {
                    this.normalLog(`File read failed: ${path}`, LOG_LEVEL_NOTICE);
                    Logger(ex, LOG_LEVEL_VERBOSE);
                }
                return;
            }
            if (data === false) {
                this.unsent.delete(pathSrc);
                return;
            }
            const read = data;
            const { mtime, size } = read;
            const policy = this.pathPolicy(access);
            if (!await this.isRepeating(path, read, policy)) {
                if (!isCurrent()) {
                    await this.forgetRepeat(path, read, policy);
                    return;
                }
                this.sendLog(`${path} change detected`);
                let dropped = false;
                read.isStillOnDisk = async () => {
                    if (await this.holdsRead(path, mtime, size, access)) return true;
                    dropped = true;
                    await this.forgetRepeat(path, read, policy);
                    // Not awaited: the look waits for this send to end.
                    void this.lookAgain(pathSrc, access, isCurrent);
                    return false;
                };
                try {
                    await this.dispatchToHub(this, access ? path : this.toGlobalPath(path), read);
                } catch (ex) {
                    await this.forgetRepeat(path, read, policy);
                    this.sendFailed(pathSrc, path, ex);
                    return;
                }
                if (dropped) return;
            }
            // Only now: after a failure or a stop, the next start has to find the file unsent.
            // The stat is that of the read, so a file replaced since then still counts as
            // changed. A received write may have put its own there meanwhile, which stays.
            if (this.getSetting(key) === recorded) this.setSetting(key, `${mtime}-${size}`);
            this.unsent.delete(pathSrc);
        });
        return Promise.resolve();
    }

    private sendFailed(pathSrc: string, path: string, error: unknown) {
        this.normalLog(`Send failed: ${path}`, LOG_LEVEL_NOTICE);
        Logger(error, LOG_LEVEL_VERBOSE);
        this.unsent.add(pathSrc);
        this.retryUnsent?.();
    }

    // After a dropped or failed send. What replaced or removed the file may have no event of its own.
    private async lookAgain(pathSrc: string, access: DenoStoragePathAccess | undefined, isCurrent: () => boolean) {
        if (await this.isMissing(pathSrc)) await this.dispatchDeleted(pathSrc, isCurrent);
        else await this.dispatch(pathSrc, access, isCurrent);
    }
    async dispatchDeleted(pathSrc: string, isCurrent = () => true) {
        const lP = this.toStoragePath(this.toLocalPath("."));
        const path = this.toPosixPath(relative(lP, pathSrc));
        if (this.isOutsideBaseDir(path)) return;
        if (this.isIgnored(path)) {
            this.debugLog(`${path} ignored`);
            return;
        }
        await scheduleOnceIfDuplicated(pathSrc, async () => {
            await delay(250);
            if (!isCurrent()) return;
            // A real or emulated deletion can become stale while it waits behind a write.
            if (!await this.isMissing(pathSrc) || !isCurrent()) return;
            const access = this.createPathAccess();
            if (access) {
                try {
                    const existing = await access.resolveExisting(parseFilePath(path));
                    if (!isCurrent()) return;
                    if (existing !== null) {
                        const actualPath = access.absolute(existing);
                        this.knownFiles.delete(resolve(pathSrc));
                        this.knownFiles.add(actualPath);
                        if (actualPath !== resolve(pathSrc)) {
                            this.unsent.delete(pathSrc);
                            await this.dispatch(actualPath, access, isCurrent);
                        }
                        return;
                    }
                } catch (error) {
                    this.normalLog(`Deletion identity could not be verified: ${path}`, LOG_LEVEL_NOTICE);
                    Logger(error, LOG_LEVEL_VERBOSE);
                    return;
                }
            }
            const policy = this.pathPolicy(access);
            if (!await this.isRepeating(path, false, policy)) {
                if (!isCurrent()) {
                    await this.forgetRepeat(path, false, policy);
                    return;
                }
                // Before the send: the file can come back, with its old time and size, during it.
                this.setSetting(this.fileStatKey(path, access), "");
                this.sendLog(`${path} delete detected`);
                let dropped = false;
                const isStillGone = async () => {
                    if (await this.isStillGone(path, access)) return true;
                    dropped = true;
                    await this.forgetRepeat(path, false, policy);
                    // Not awaited: the look waits for this send to end.
                    void this.lookAgain(pathSrc, access, isCurrent);
                    return false;
                };
                try {
                    await this.dispatchToHub(this, access ? path : this.toGlobalPath(path), false, isStillGone);
                } catch (ex) {
                    await this.forgetRepeat(path, false, policy);
                    this.sendFailed(pathSrc, path, ex);
                    return;
                }
                if (dropped) return;
                // It can be half of a move, whose other half had no event. A mover puts the new
                // name in place no later than it takes the old one away, so the file is there now.
                // Not at a failed send: each retry would then start the next pass itself.
                this.compareAllFolders?.();
            }
            this.unsent.delete(pathSrc);
            this.knownFiles.delete(resolve(pathSrc));
        });

    }

    // A change outside this peer's baseDir must never reach the hub: "../Other/note.md" would be
    // joined onto the other peers' baseDir and change a note outside their folder. Deno 2.6.9's
    // watchFs delivers remove events of one watcher to every other watcher in the process.
    isOutsideBaseDir(path: string) {
        // Backslashes are filename characters on POSIX and separators on Windows.
        const hasParentPrefix = path === ".." || path.startsWith("../") ||
            (SEPARATOR === "\\" && path.startsWith("..\\"));
        if (hasParentPrefix || isAbsolute(path)) {
            this.debugLog(`Ignored a change outside the base directory: ${path}`);
            return true;
        }
        return false;
    }
    // Vault paths always use "/". On Windows, posixFormat(parse()) only converts the separator
    // before the file name ("a\b\c.md" -> "a\b/c.md"), so convert every separator instead.
    toPosixPath(path: string) {
        const ret = this.pathSeparator === "/" ? posixFormat(parse(path)) : path.replaceAll(this.pathSeparator, "/");
        // this.debugLog(`**TOPOSIX ${path} -> ${ret}`)
        return ret;
    }
    // On Windows, a vault path containing "\" (a file name with a backslash, or "a\b/c.md"
    // as written by earlier versions) resolves to a different file: never write or delete it.
    isUnsafeVaultPath(path: string) {
        return this.pathSeparator !== "/" && path.includes(this.pathSeparator);
    }
    toStoragePath(path: string) {
        const ret = resolve(format(posixParse(path)));
        // this.debugLog(`**TOSTORAGE ${path} -> ${ret}`)
        return ret;
    }

    // Whether the file still has the stat it was read with. In NFC mode this waits for a
    // received write or deletion of the same path which is under way.
    private async holdsRead(pathSrc: string, mtime: number, size: number, access?: DenoStoragePathAccess): Promise<boolean> {
        return await this.storageOperation(pathSrc, access, async () => {
            try {
                const stat = await Deno.stat(await this.resolveStoragePath(pathSrc, access));
                return stat.isFile && (stat.mtime?.getTime() ?? 0) === mtime && stat.size === size;
            } catch (ex) {
                // A failed look cannot vouch for the text either: it is read again.
                if (!(ex instanceof Deno.errors.NotFound)) Logger(ex, LOG_LEVEL_VERBOSE);
                return false;
            }
        });
    }

    // Whether there is no file at the path. Waits like holdsRead().
    private async isStillGone(pathSrc: string, access?: DenoStoragePathAccess): Promise<boolean> {
        return await this.storageOperation(pathSrc, access, async () => {
            try {
                await Deno.stat(await this.resolveStoragePath(pathSrc, access));
                return false;
            } catch (ex) {
                if (ex instanceof Deno.errors.NotFound) return true;
                // A failed look does not establish that the file is gone: it is looked at again.
                Logger(ex, LOG_LEVEL_VERBOSE);
                return false;
            }
        });
    }

    async writeFileStat(
        pathSrc: string,
        statSrc?: Pick<Deno.FileInfo, "isFile" | "mtime" | "size">,
        access = this.createPathAccess(),
        isCurrent = () => true,
    ) {
        const key = this.fileStatKey(pathSrc, access);
        const path = await this.resolveStoragePath(pathSrc, access);
        const stat = statSrc ?? await Deno.stat(path);
        if (!stat.isFile || !isCurrent()) {
            return false;
        }
        this.knownFiles.add(path);
        const fileStat = `${stat.mtime?.getTime() ?? 0}-${stat.size}`;
        this.setSetting(key, fileStat);
    }

    async isChanged(pathSrc: string, access = this.createPathAccess()) {
        const path = await this.resolveStoragePath(pathSrc, access);
        return await this.isChangedExact(pathSrc, path, access);
    }
    private async isChangedExact(pathSrc: string, path: string, access?: DenoStoragePathAccess) {
        const key = this.fileStatKey(pathSrc, access);
        const last = this.getSetting(key);
        // console.log(`R:${key}`);
        // console.log(`RV:${last}`);

        const stat = await Deno.stat(path);
        if (!stat.isFile) {
            return false;
        }
        if (!last) return true;
        const fileStat = `${stat.mtime?.getTime() ?? 0}-${stat.size}`;
        // console.log(`RVX:${fileStat}`);
        if (last !== fileStat) return true;
        return false;
    }
    watcherDeno?: Deno.FsWatcher;

    private async isMissing(path: string): Promise<boolean> {
        try {
            await Deno.stat(path);
            return false;
        } catch (ex) {
            if (ex instanceof Deno.errors.NotFound) return true;
            // Permission and I/O errors do not establish that the file has gone.
            this.normalLog(`Deletion verification failed: ${path}`, LOG_LEVEL_NOTICE);
            Logger(ex, LOG_LEVEL_VERBOSE);
            return false;
        }
    }

    processFile(event: Deno.FsEvent) {
        const watcher = this.watcherDeno;
        const isCurrent = getPeerPathNormalizationVersion(this.config) === 1
            ? () => watcher === undefined || this.watcherDeno === watcher
            : () => true;
        for (const eventPath of event.paths) {
            const path = resolve(eventPath);
            const relativePath = this.toRelativePath(path);
            if (this.isOutsideBaseDir(relativePath)) continue;
            // Filter before scheduling the task, which stats the path.
            if (this.isIgnored(relativePath)) {
                this.debugLog(`${relativePath} ignored`);
                continue;
            }
            const key = `${event.kind}-${path}`;
            scheduleTask(key, 100, async () => {
                if (!isCurrent()) return;
                let existence: Deno.FileInfo | undefined;
                try {
                    existence = await Deno.stat(path);
                } catch (ex) {
                    if (!(ex instanceof Deno.errors.NotFound)) {
                        this.normalLog(`Deletion verification failed: ${path}`, LOG_LEVEL_NOTICE);
                        Logger(ex, LOG_LEVEL_VERBOSE);
                        return;
                    }
                }
                if (!isCurrent()) return;
                if (existence?.isFile) {
                    await this.dispatch(path, undefined, isCurrent);
                } else if (!existence || (existence.isDirectory && event.kind === "remove")) {
                    // Emulate only file deletions: the parent path is a watcher hint, not
                    // a document to delete. A recreated parent can still have missing children.
                    const candidates = [...this.knownFiles.filesAt(path)];
                    await Promise.all(candidates.map((file) => this.dispatchDeleted(file, isCurrent)));
                }
            });
        }
    }

    // Prune ignored trees before inventorying or inspecting their contents, even
    // when offline uploads are disabled and only the deletion inventory is needed.
    private async *listFiles(directory: string, prefix = "", access = this.createPathAccess()): AsyncGenerator<string> {
        if (access) {
            for await (const path of access.files((path) => this.isIgnored(path))) yield access.absolute(path);
            return;
        }
        try {
            for await (const entry of Deno.readDir(directory)) {
                const relativePath = prefix ? `${prefix}/${entry.name}` : entry.name;
                if (this.isIgnored(relativePath)) {
                    this.debugLog(`${relativePath} ignored`);
                    continue;
                }
                const path = resolve(directory, entry.name);
                if (entry.isFile) yield path;
                else if (entry.isDirectory) yield* this.listFiles(path, relativePath, access);
            }
        } catch (ex) {
            // A directory can disappear while the inventory is being read. Continue
            // with its siblings; queued watcher events reconcile any known children.
            if (!(ex instanceof Deno.errors.NotFound)) throw ex;
        }
    }

    async startDenoFsWatch(): Promise<void> {
        if (this.watcherDeno) {
            const watcher = this.watcherDeno;
            this.watcherDeno = undefined;
            try {
                watcher.close();
            } catch (ex) {
                // Closing a watcher more than once is harmless for its lifecycle.
                Logger(ex, LOG_LEVEL_VERBOSE);
            }
        }
        const lP = this.toStoragePath(this.toLocalPath("."));
        const watcher = Deno.watchFs(lP, { recursive: true });
        this.watcherDeno = watcher;

        try {
            this.normalLog(`Scan offline changes: ${this.config.scanOfflineChanges ? "Enabled, now starting..." : "Disabled"}`);
            // Watch before taking the inventory so removals during the scan are queued.
            // Even with offline syncing disabled, remember existing files without sending
            // their contents. Unchanged files must also be known for later parent removals.
            const access = this.createPathAccess();
            const isCurrent = access ? () => this.watcherDeno === watcher : () => true;
            for await (const path of this.listFiles(lP, "", access)) {
                if (this.watcherDeno !== watcher) return;
                this.knownFiles.add(path);
                if (this.config.scanOfflineChanges) {
                    const ePath = this.toPosixPath(relative(lP, path));
                    try {
                        if (await this.isChangedExact(ePath, path, access)) {
                            this.debugLog(`Offline changes detected: ${ePath}`);
                            await this.dispatch(path, access, isCurrent);
                        }
                    } catch (ex) {
                        if (!(ex instanceof Deno.errors.NotFound)) throw ex;
                    }
                }
            }
            if (this.watcherDeno !== watcher) return;
            this.readyDenoWatcher = watcher;
            for await (const event of watcher) {
                if (!isCurrent()) return;
                this.processFile(event);
            }
        } finally {
            if (this.readyDenoWatcher === watcher) this.readyDenoWatcher = undefined;
            if (this.watcherDeno === watcher) {
                this.watcherDeno = undefined;
            }
            try {
                watcher.close();
            } catch (ex) {
                // The watcher can already be closed by stop() or a concurrent start().
                Logger(ex, LOG_LEVEL_VERBOSE);
            }
        }

    }
    async start() {
        // For addressing Deno's and chokidar's compatibility issues (especially on Windows), we use Deno's fs watcher as the primary watcher.
        if (!this.config.useChokidar) {
            await this.startDenoFsWatch();
            return;
        }

        if (this.watcher) {
            const watcher = this.watcher;
            this.watcher = undefined;
            clearTimeout(this.folderComparison);
            await this.closeChokidarWatcher(watcher);
        }
        const lP = this.toStoragePath(this.toLocalPath("."));
        this.normalLog(`Scan offline changes: ${this.config.scanOfflineChanges ? "Enabled, now starting..." : "Disabled"}`);
        const access = this.createPathAccess();
        // Filled again by the inventory below: a file which went while nothing watched is not reported.
        this.knownFiles.clear();
        const startedAt = Date.now();
        const watcher = chokidar.watch(lP,
            {
                ignoreInitial: access ? true : !this.config.scanOfflineChanges,
                // Prunes ignored directories from the watch itself, so their contents
                // are never stat()ed or watched. dispatch() filters as well, for the
                // events which chokidar reports before this can apply.
                ignored: (path: string) => this.isIgnored(this.toRelativePath(path)),
                awaitWriteFinish: {
                    stabilityThreshold: 500,
                },
            });
        this.watcher = watcher;
        const isCurrent = access ? () => this.watcher === watcher : () => true;

        watcher.on("error", (ex) => {
            if (this.watcher !== watcher) return;
            this.watcher = undefined;
            if (this.readyChokidarWatcher === watcher) this.readyChokidarWatcher = undefined;
            Logger(ex, LOG_LEVEL_NOTICE);
            void this.closeChokidarWatcher(watcher);
        });
        const inspect = async (path: string) => {
            if (!isCurrent()) return;
            const ePath = this.toRelativePath(path);
            if (this.isIgnored(ePath)) return;
            const isNews = await this.isChanged(ePath, access);
            if (!isCurrent()) return;
            if (isNews) await this.dispatch(path, access, isCurrent);
            // Sent or received before, so its removal will have to be sent.
            else this.knownFiles.add(path);
        };
        const changed = async (path: string) => {
            try {
                await inspect(path);
            } catch (error) {
                if (!access) throw error;
                this.normalLog(`File inspection failed: ${this.toRelativePath(path)}`, LOG_LEVEL_NOTICE);
                Logger(error, LOG_LEVEL_VERBOSE);
            }
        };
        const removed = async (path: string) => {
            if (!isCurrent()) return;
            const ePath = this.toPosixPath(relative(this.toLocalPath("."), path));
            if (this.isIgnored(ePath)) {
                this.debugLog(`${ePath} ignored`);
                return;
            }
            // Confirm that the path is absent before propagating a deletion.
            // Permission and I/O errors do not establish that the file is gone.
            try {
                await Deno.stat(path);
                this.debugLog(`Unlink ignored, file still exists: ${ePath}`);
                return;
            } catch (ex) {
                if (!(ex instanceof Deno.errors.NotFound)) {
                    this.normalLog(`Unlink verification failed: ${ePath}`, LOG_LEVEL_NOTICE);
                    Logger(ex, LOG_LEVEL_VERBOSE);
                    return;
                }
            }
            this.debugLog(`Unlink detected: ${ePath}`);
            if (isCurrent()) await this.dispatchDeleted(path, isCurrent)
        };
        watcher.on("change", changed);
        watcher.on("add", changed);
        watcher.on("unlink", removed);

        // Chokidar can be handed an event and report nothing. It forgets one which came while
        // it listed the folder for over a second, and it drops a new file without a word when
        // the file goes before its write wait has ended, even if this peer wrote that file.
        // A change it reports only by the file's own watch, which can miss a replacement; its
        // listing of the folder looks at the names alone.
        // And an event can be lost before it reaches Chokidar, with no sign of it.
        // So an event which got through means that others may not have: it is followed by one
        // comparison of all folders with what this peer knows, which is the names, and the time
        // and size of each file as last sent or received.
        const internals = watcher as unknown as ChokidarInternals;
        const marked = new Set<string>();
        // Whether the next pass takes all folders and not only the marked ones. Set along with a
        // mark, which starts the pass.
        let everywhere = false;
        // No comparison before the inventory below: every file would look new.
        let comparing = true;
        const compare = async (folder: string, watched: Record<string, string[]>) => {
            const entries = new Map<string, Deno.DirEntry>();
            try {
                for await (const entry of Deno.readDir(folder)) entries.set(entry.name, entry);
            } catch (ex) {
                // A file, which Chokidar watches too, or a folder which has gone: its parent's
                // comparison covers it. Any other failure says nothing about the files in it.
                const noFolder = await Deno.stat(folder).then(
                    (stat) => !stat.isDirectory,
                    (error) => error instanceof Deno.errors.NotFound,
                );
                if (noFolder) return;
                throw ex;
            }
            // A file which could not be looked at does not keep the others waiting.
            let failure: unknown;
            const absent = [...this.knownFiles.under(folder)].filter((path) => !entries.has(basename(path)));
            for (const file of absent.flatMap((path) => [...this.knownFiles.filesAt(path)])) {
                try {
                    await Deno.stat(file);
                    continue;
                } catch (ex) {
                    if (!(ex instanceof Deno.errors.NotFound)) {
                        failure = ex;
                        continue;
                    }
                }
                if (this.watcher !== watcher) return;
                internals._remove(dirname(file), basename(file));
                void removed(file);
            }
            // The names under the folder, not an entry of the path's own: `_remove` leaves one
            // behind for a file whose `add` was pending.
            const watchedNames = new Set(watched[folder]);
            for (const entry of entries.values()) {
                const path = join(folder, entry.name);
                if (entry.isDirectory) {
                    // The events inside a folder which Chokidar has missed as a whole do not arrive.
                    if (!watchedNames.has(entry.name) && !internals._isIgnored(path)) marked.add(path);
                    continue;
                }
                if (!entry.isFile || internals._isIgnored(path)) continue;
                const known = this.knownFiles.has(path);
                // Without the offline scan, a change from before the start must not be sent, and it
                // looks the same as one whose event was lost. An unsent file has its own retry.
                if (known && (!this.config.scanOfflineChanges || this.unsent.has(path))) continue;
                try {
                    // Not the ctime: Deno does not give it to the millisecond. A time in the
                    // future is no sign of a write either, and must not hold the file back.
                    const stat = await Deno.stat(path);
                    if (this.watcher !== watcher) return;
                    const mtime = stat.mtime?.getTime() ?? 0;
                    // Looked up here and not by inspect(), which resolves the path again for each file.
                    const key = this.fileStatKey(this.toRelativePath(path), access);
                    if (known && this.getSetting(key) === `${mtime}-${stat.size}`) continue;
                    if (Math.abs(Date.now() - mtime) < WRITE_SETTLED_MS) {
                        // Files are being written during this pass, maybe also where it has been.
                        marked.add(folder);
                        everywhere = true;
                    } else await inspect(path);
                } catch (ex) {
                    if (!(ex instanceof Deno.errors.NotFound)) failure = ex;
                }
            }
            if (failure) throw failure;
        };
        // Folders whose comparison failed. With no event to go with, they and the unsent files
        // wait longer each time.
        const failed = new Set<string>();
        let retryDelay = FOLDER_COMPARISON_DELAY_MS;
        let retrying = false;
        const compareAll = async () => {
            comparing = true;
            retrying = false;
            const folders = new Set([...marked, ...failed]);
            marked.clear();
            failed.clear();
            // Once a pass: Chokidar builds and sorts the whole list at every call.
            let watched: Record<string, string[]> | undefined;
            try {
                // Not awaited: a slow database does not hold up the comparisons.
                for (const path of this.unsent) void this.lookAgain(path, access, isCurrent);
                for (const folder of folders) {
                    if (this.watcher !== watcher) return;
                    try {
                        if (!watched) {
                            watched = watcher.getWatched();
                            if (everywhere) {
                                // This loop goes on to what is added here. Chokidar has an entry for
                                // the folder above the one it watches, too.
                                for (const path of Object.keys(watched)) {
                                    if (relative(lP, path).split(SEPARATOR)[0] !== "..") folders.add(path);
                                }
                                everywhere = false;
                            }
                        }
                        await compare(folder, watched);
                    } catch (ex) {
                        failed.add(folder);
                        Logger(ex, LOG_LEVEL_VERBOSE);
                    }
                }
            } finally {
                if (failed.size === 0 && this.unsent.size === 0) retryDelay = FOLDER_COMPARISON_DELAY_MS;
                comparing = false;
                compareMarked();
            }
        };
        const compareMarked = () => {
            if (comparing || this.watcher !== watcher) return;
            if (marked.size > 0) {
                comparing = true;
                // An event does not wait for a retry; the retry goes with it.
                clearTimeout(this.folderComparison);
                this.folderComparison = setTimeout(compareAll, FOLDER_COMPARISON_DELAY_MS);
            } else if (!retrying && (failed.size > 0 || this.unsent.size > 0)) {
                retrying = true;
                this.folderComparison = setTimeout(compareAll, retryDelay);
                retryDelay = Math.min(retryDelay * 2, LONGEST_RETRY_DELAY_MS);
            }
        };
        this.retryUnsent = compareMarked;
        this.compareAllFolders = () => {
            if (this.watcher !== watcher) return;
            marked.add(lP);
            everywhere = true;
            compareMarked();
        };
        // Files which came, went or were replaced while the inventory below runs.
        let duringInventory: Set<string> | undefined = new Set();
        watcher.on("raw", (event: string, name: string | undefined, details?: { watchedPath?: string }) => {
            if (this.watcher !== watcher || !details?.watchedPath) return;
            const path = resolve(details.watchedPath);
            if (event === "rename" && name) duringInventory?.add(join(path, name));
            // Chokidar watches each file as well as its folder.
            marked.add(this.knownFiles.has(path) ? dirname(path) : path);
            everywhere = true;
            compareMarked();
        });

        try {
            for await (const path of this.listFiles(lP, "", access)) {
                // What came or changed since the start was not there before. Its event may be
                // lost, so it stays unknown and the comparison sends it. The ctime can be cut to
                // whole seconds, which hides what came in the second of the start: see below.
                const arrived = await Deno.stat(path).then(
                    ({ ctime }) => (ctime?.getTime() ?? 0) > startedAt,
                    () => false,
                );
                if (this.watcher !== watcher) return;
                if (arrived) {
                    marked.add(dirname(path));
                    continue;
                }
                this.knownFiles.add(path);
                if (access && this.config.scanOfflineChanges) {
                    const relativePath = this.toRelativePath(path);
                    if (await this.isChangedExact(relativePath, path, access)) await this.dispatch(path, access, isCurrent);
                }
            }
            // The same for what an event has named. A file which has gone stays known, so that
            // the comparison sends its removal.
            for (const path of duringInventory) {
                if (!this.knownFiles.has(path) || await this.isMissing(path)) continue;
                if (this.watcher !== watcher) return;
                this.knownFiles.delete(path);
            }
            duringInventory = undefined;
            if (this.watcher !== watcher) return;
            this.readyChokidarWatcher = watcher;
            comparing = false;
            compareMarked();
        } catch (error) {
            if (!access) {
                // Legacy mode never needed this inventory: watch on, without comparisons.
                Logger(error, LOG_LEVEL_NOTICE);
                return;
            }
            if (this.watcher === watcher) this.watcher = undefined;
            if (this.readyChokidarWatcher === watcher) this.readyChokidarWatcher = undefined;
            await this.closeChokidarWatcher(watcher);
            throw error;
        }
    }
    async stop() {
        const watcher = this.watcher;
        this.watcher = undefined;
        const watcherDeno = this.watcherDeno;
        this.watcherDeno = undefined;
        this.readyDenoWatcher = undefined;
        this.readyChokidarWatcher = undefined;
        clearTimeout(this.folderComparison);
        if (watcherDeno) {
            try {
                watcherDeno.close();
            } catch (ex) {
                // The Deno iterator cleanup can close the watcher a second time.
                Logger(ex, LOG_LEVEL_VERBOSE);
            }
        }
        await this.closeChokidarWatcher(watcher);
    }
    override health(): PeerHealth {
        const chokidarReady = this.watcher && (
            getPeerPathNormalizationVersion(this.config) === 0 || this.readyChokidarWatcher === this.watcher
        );
        const ok = !!(chokidarReady || (this.watcherDeno && this.readyDenoWatcher === this.watcherDeno));
        // No remote backend (backendUp always true). A storage peer still doing its
        // initial offline scan is "starting", not yet healthy, so the base restart
        // logic won't flag it — only a watcher that dies after being healthy counts.
        return { name: this.config.name, type: "storage", ok, detail: ok ? "watching" : "starting", backendUp: true, restartWorthy: false };
    }
}
