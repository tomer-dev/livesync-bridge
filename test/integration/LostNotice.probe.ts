// Replaces files in bursts, by a temporary file and a rename, and counts the replacements of which
// the watcher gives no notice. PeerStorage is left out, so that no comparison hides a loss.
//
//   deno run -A test/integration/LostNotice.probe.ts files|tree
//
// "files" watches with Chokidar, which has a watch for every file and folder; "tree" with one
// recursive Deno.watchFs. All watchers of a process share one kernel queue, so each mode needs
// a process of its own. The bars, set before the first run, for three runs of each mode:
//   files: at least one replacement without a notice in at least two runs. Otherwise the loss is
//          not shown. The exit code is always 0.
//   tree:  no replacement without a notice, and no rescan. Otherwise the exit code is 1.
// Files in new folders are counted without a bar.
import chokidar from "chokidar";
import { basename, dirname, join } from "@std/path";

const mode = Deno.args[0];
if (mode !== "files" && mode !== "tree") throw new Error("The mode is files or tree");
const FILES = 2200;
const FOLDERS = 400;
const BURSTS = 60;
const NEW_FOLDERS = 40;
const WRITE_INTERVAL_MS = 80;
// The notices have ended when none has come for this long. A slow run is not a loss.
const QUIET_MS = 5000;
const SETTLE_LIMIT_MS = 60_000;

const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));
const root = await Deno.makeTempDir({ prefix: "lost-notice-probe-" });
const pathOf = (file: number) => join(root, `folder-${file % FOLDERS}`, `file-${file}.md`);

// The paths of which there was a notice: in mode "files" the watched ones, else the named ones.
const noticed = new Set<string>();
let lastNotice = 0;
let rescans = 0;
let longestSettleMs = 0;
let settlesCutOff = 0;

async function watchFiles() {
  const watcher = chokidar.watch(root, {
    ignoreInitial: true,
    ignored: (path: string) => path.endsWith(".tmp"),
    awaitWriteFinish: { stabilityThreshold: 500 },
  });
  watcher.on("raw", (_event: string, name: string, details: { watchedPath?: string }) => {
    lastNotice = performance.now();
    const watched = details?.watchedPath ?? "";
    noticed.add(watched);
    // A folder's own name is Deno's notice that its queue for this folder was full.
    if (name === basename(watched) && !watched.endsWith(".md")) rescans += 1;
  });
  await new Promise<void>((resolve) => watcher.on("ready", () => resolve()));
  return watcher;
}

function watchTree() {
  const watcher = Deno.watchFs(root, { recursive: true });
  void (async () => {
    for await (const event of watcher) {
      lastNotice = performance.now();
      if (event.flag === "rescan") rescans += 1;
      else for (const path of event.paths) noticed.add(path);
    }
  })();
  return watcher;
}

async function settle() {
  const startedAt = lastNotice = performance.now();
  while (performance.now() - lastNotice < QUIET_MS) {
    if (performance.now() - startedAt >= SETTLE_LIMIT_MS) {
      settlesCutOff += 1;
      break;
    }
    await sleep(100);
  }
  longestSettleMs = Math.max(longestSettleMs, lastNotice - startedAt);
}

// Waits for the end of the notices and counts the files without one. With Chokidar, that of
// the file's folder will do, as it leads to a look at the folder.
async function countWithoutNotice(paths: string[]) {
  await settle();
  return paths.filter((path) => !noticed.has(path) && !(mode === "files" && noticed.has(dirname(path)))).length;
}

// The way of a writer which never shows a half-written file.
async function create(path: string) {
  const temporary = join(dirname(path), `.${crypto.randomUUID()}.tmp`);
  await Deno.mkdir(dirname(path), { recursive: true });
  await Deno.writeTextFile(temporary, path);
  await Deno.link(temporary, path);
  await Deno.remove(temporary);
}

async function replace(path: string) {
  const temporary = join(dirname(path), `.${crypto.randomUUID()}.tmp`);
  await Deno.writeTextFile(temporary, "replaced");
  await Deno.rename(temporary, path);
}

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

let watcher: { close(): unknown } | undefined;
try {
  for (let file = 0; file < FILES; file++) await create(pathOf(file));
  watcher = mode === "files" ? await watchFiles() : watchTree();
  await settle();
  const kernel = await kernelWatches();
  longestSettleMs = settlesCutOff = rescans = 0;

  // Every file is replaced once, and those of one burst are in different folders.
  let rewrites = 0;
  let rewritesWithoutNotice = 0;
  for (let burst = 0; burst < BURSTS; burst++) {
    noticed.clear();
    const paths: string[] = [];
    for (let index = 0; index < 6 + burst % 4; index++) {
      const path = pathOf(rewrites++);
      await replace(path);
      paths.push(path);
      await sleep(WRITE_INTERVAL_MS);
    }
    rewritesWithoutNotice += await countWithoutNotice(paths);
  }
  const rescansOfRewrites = rescans;

  noticed.clear();
  const created: string[] = [];
  for (let folder = 0; folder < NEW_FOLDERS; folder++) {
    const path = join(root, `new-${folder}`, "file.md");
    await create(path);
    created.push(path);
    await sleep(WRITE_INTERVAL_MS);
  }
  const newFilesWithoutNotice = await countWithoutNotice(created);

  console.log(JSON.stringify({
    mode,
    deno: Deno.version.deno,
    os: Deno.build.os,
    kernelWatches: kernel.watches,
    kernelQueueLimit: kernel.queue,
    rewrites,
    rewritesWithoutNotice,
    rescans: rescansOfRewrites,
    newFolderFiles: created.length,
    newFolderFilesWithoutNotice: newFilesWithoutNotice,
    longestSettleMs: Math.round(longestSettleMs),
    settlesCutOff,
  }));
  Deno.exitCode = mode === "tree" && (rewritesWithoutNotice > 0 || rescansOfRewrites > 0) ? 1 : 0;
} finally {
  await watcher?.close();
  await Deno.remove(root, { recursive: true });
}
