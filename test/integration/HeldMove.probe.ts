// Moves files by hard link and unlink under a real Chokidar watcher and counts the
// moves of which a half is not sent within five seconds. After a miss it listens for
// 30 seconds more and says whether the half came late or was lost.
//
//   deno run -A test/integration/HeldMove.probe.ts [free|busy] [library] [rounds]
//
// "busy" keeps the event loop occupied for 1200 ms right after every move. "library" is the
// number of other files which are written during the first rounds and are watched from then
// on. The probe uses nothing which the comparison of folders added, so it also runs without it.
import { basename, dirname, join } from "@std/path";
import { PeerStorage } from "../../PeerStorage.ts";
import type { FileData } from "../../types.ts";

const busy = Deno.args[0] === "busy";
const library = Number(Deno.args[1] ?? 2600);
const rounds = Number(Deno.args[2] ?? 200);
const filesPerRound = Math.ceil(library / rounds);
const RECEIVED_ROUNDS_PER_DELAY = 20;
const LIMIT_MS = 5000;
const LATE_LIMIT_MS = 30_000;
// Keeps a run with many misses inside the time of its job.
let listeningLeftMs = 10 * 60_000;

const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));

const baseDir = await Deno.makeTempDir({ prefix: "held-move-probe-" });
const inbox = join(baseDir, "inbox");
const done = join(inbox, "done");

const sent: { path: string; deleted: boolean }[] = [];
const peer = new PeerStorage({
  type: "storage",
  name: `held-move-${crypto.randomUUID()}`,
  baseDir,
  scanOfflineChanges: false,
  useChokidar: true,
  pathNormalizationVersion: 1,
  ignore: ["**/*.tmp"],
}, (_source, path, data) => {
  sent.push({ path, deleted: data === false });
  return Promise.resolve();
});
const settings = new Map<string, string>();
peer.setSetting = (key, value) => void settings.set(key, value);
peer.getSetting = (key) => settings.get(key) ?? null;
peer.normalLog = peer.sendLog = peer.receiveLog = peer.debugLog = () => {};

// What Chokidar was handed, and how long it takes to list a folder.
let raws: { at: number; event: string; folder: string; name: string }[] = [];
let longestListing = 0;
type Listing = { once(event: "end", listener: () => void): void } | undefined;
type Internals = { _readdirp(root: string, options: unknown): Listing };

function observe() {
  const watcher = peer.watcher!;
  watcher.on("raw", (event: string, name: string, details: { watchedPath?: string }) => {
    raws.push({ at: performance.now(), event, folder: details?.watchedPath ?? "", name });
  });
  const internals = watcher as unknown as Internals;
  const list = internals._readdirp.bind(watcher);
  internals._readdirp = (root, options) => {
    const startedAt = performance.now();
    const listing = list(root, options);
    listing?.once("end", () => {
      longestListing = Math.max(longestListing, performance.now() - startedAt);
    });
    return listing;
  };
}

// The way of a writer which never shows a half-written file.
async function create(path: string) {
  const temporary = join(dirname(path), `.${crypto.randomUUID()}.tmp`);
  await Deno.mkdir(dirname(path), { recursive: true });
  await Deno.writeTextFile(temporary, path);
  await Deno.link(temporary, path);
  await Deno.remove(temporary);
}

// The kernel drops events when its queue is full. Deno passes no sign of that on, and /proc
// shows none; what can be read is the size of the queue and the number of watches.
async function kernelWatches() {
  try {
    let watches = 0;
    for await (const { name } of Deno.readDir("/proc/self/fdinfo")) {
      const info = await Deno.readTextFile(`/proc/self/fdinfo/${name}`).catch(() => "");
      watches += info.split("\n").filter((line) => line.startsWith("inotify ")).length;
    }
    const queue = await Deno.readTextFile("/proc/sys/fs/inotify/max_queued_events");
    return { watches, queue: Number(queue) };
  } catch {
    return { watches: null, queue: null };
  }
}

// The raw events of a folder for a file. One with the folder's own name is Deno's notice that
// its queue for this folder, which is not the kernel's, was full.
function rawsOf(folder: string, name: string, movedAt: number) {
  return raws
    .filter((raw) => raw.folder === folder && (raw.name === name || raw.name === basename(folder)))
    .map(({ at, event, name: rawName }) => ({
      ms: Math.round(at - movedAt),
      event,
      ...(rawName === name ? {} : { queueFull: true }),
    }));
}

async function moveAndWait(kind: string, round: number, name: string, writes: number) {
  const since = sent.length;
  const movedAt = performance.now();
  await Deno.link(join(inbox, name), join(done, name));
  await Deno.remove(join(inbox, name));
  if (busy) {
    const until = performance.now() + 1200;
    while (performance.now() < until) { /* occupied */ }
  }
  const count = (path: string, deleted: boolean) =>
    sent.slice(since).filter((entry) => entry.path === path && entry.deleted === deleted).length;
  const removals = () => count(`inbox/${name}`, true);
  const arrivals = () => count(`inbox/done/${name}`, false);
  const missing = () => removals() === 0 || arrivals() === 0;
  const waitFor = async (limit: number) => {
    const startedAt = performance.now();
    while (missing() && performance.now() - startedAt < limit) await sleep(20);
    return performance.now() - startedAt;
  };
  await waitFor(LIMIT_MS);
  const missed = missing();
  if (missed) {
    const removalSent = removals() > 0;
    const arrivalSent = arrivals() > 0;
    const listening = Math.min(LATE_LIMIT_MS, listeningLeftMs);
    listeningLeftMs -= await waitFor(listening);
    const rawInbox = rawsOf(inbox, name, movedAt);
    const rawDone = rawsOf(done, name, movedAt);
    // A folder is also handed the events of the folders in it. So the inbox gets a rename for
    // the file's creation by the write, one for the link and one for the unlink.
    const renames = rawInbox.filter((raw) => raw.event === "rename" && !("queueFull" in raw)).length;
    const toldLater = [...rawInbox, ...rawDone].some((raw) => raw.ms > LIMIT_MS);
    console.log(JSON.stringify({
      type: "missed",
      kind,
      round,
      removalSent,
      arrivalSent,
      verdict: !missing() ? "late" : listening < LATE_LIMIT_MS ? "not listened to the end" : "lost",
      moveRenamesInbox: Math.max(0, renames - writes),
      moveRenamesInboxExpected: 2,
      toldDone: rawDone.length > 0,
      toldLater,
      rawInbox,
      rawDone,
      longestListingMs: Math.round(longestListing),
    }));
  }
  return missed;
}

const results: Record<string, { rounds: number; missed: number }> = {};
function record(kind: string, missed: boolean) {
  const result = results[kind] ??= { rounds: 0, missed: 0 };
  result.rounds += 1;
  if (missed) result.missed += 1;
}

let longestOfAll = 0;
function nextRound() {
  longestOfAll = Math.max(longestOfAll, longestListing);
  longestListing = 0;
  raws = [];
}

try {
  await Deno.mkdir(done, { recursive: true });
  for (let round = 0; round < rounds; round++) {
    await Deno.writeTextFile(join(inbox, `note-${round}.md`), `note ${round}`);
  }
  const starting = peer.start();
  observe();
  await Promise.all([
    starting,
    new Promise<void>((resolve) => peer.watcher!.on("ready", () => resolve())),
  ]);

  for (let round = 0; round < rounds; round++) {
    nextRound();
    await Promise.all(Array.from({ length: filesPerRound }, (_, index) =>
      create(
        index < 4
          ? join(baseDir, "library", `new-${round}-${index}`, "file.md")
          : join(baseDir, "library", `file-${round}-${index}.md`),
      )));
    record("created", await moveAndWait("created", round, `note-${round}.md`, 0));
  }
  const kernel = await kernelWatches();

  for (const delay of [100, 400, 700]) {
    const kind = `received, moved after ${delay} ms`;
    for (let round = 0; round < RECEIVED_ROUNDS_PER_DELAY; round++) {
      nextRound();
      const name = `received-${delay}-${round}.md`;
      const now = Date.now();
      const data: FileData = { ctime: now, mtime: now, size: name.length, data: [name] };
      if (!await peer.put(`inbox/${name}`, data)) throw new Error(`Not written: ${name}`);
      await sleep(delay);
      record(kind, await moveAndWait(kind, round, name, 1));
    }
  }
  nextRound();

  // Doubles come late, and nothing may keep the watcher awake once all is quiet.
  await sleep(3000);
  raws = [];
  await sleep(3000);
  const counts = new Map<string, number>();
  for (const { path, deleted } of sent) {
    const key = `${path} ${deleted}`;
    counts.set(key, (counts.get(key) ?? 0) + 1);
  }
  const doubles = [...counts.values()].filter((times) => times > 1).length;
  const missed = Object.values(results).reduce((total, result) => total + result.missed, 0);
  console.log(JSON.stringify({
    type: "summary",
    deno: Deno.version.deno,
    os: Deno.build.os,
    mode: busy ? "busy" : "free",
    library,
    kernelWatchesAfterCreated: kernel.watches,
    kernelQueueLimit: kernel.queue,
    results,
    doubles,
    longestListingMs: Math.round(longestOfAll),
    rawEventsWhileIdle: raws.length,
  }));
  Deno.exitCode = missed > 0 || doubles > 0 ? 1 : 0;
} finally {
  await peer.stop();
  await Deno.remove(baseDir, { recursive: true });
}
