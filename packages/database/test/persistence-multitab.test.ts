/**
 * @license
 * Copyright 2026 Google LLC
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

/**
 * Multi-tab write economics: the manager-wide writer lease (Web Locks
 * leader election), heartbeat liveness + steal-on-stale takeover, and the
 * manifest-only stale-baseline adoption.
 *
 * The regression these lock in: two live tabs flushing the same churning
 * root used to leapfrog each other's manifest revisions, and every CAS
 * loser re-read + decoded the ENTIRE stored root, re-staged it in full, and
 * retried immediately — unbounded full-tree work in every tab, which
 * crashed large workspaces and monopolized IndexedDB against boot restores.
 *
 * These tests stub ONLY `navigator` (configurable in every browser). They
 * never redefine `window`/`document` — those are non-configurable own
 * properties in Chrome and Firefox, and the design needs no lifecycle
 * listeners: holder liveness is proven by heartbeat, not lifecycle events.
 */
import { expect } from 'chai';

import {
  CompoundHashBuilder,
  walkLeafInterval
} from '../src/core/CompoundHash';
import {
  PersistenceManager,
  persistenceStats,
  _setWebLocksForTesting
} from '../src/core/Persistence';
import { Repo, repoInterrupt, repoResume } from '../src/core/Repo';
import { getNodeCompoundHash } from '../src/core/ServerCacheSeed';
import { Node } from '../src/core/snap/Node';
import { nodeFromJSON } from '../src/core/snap/nodeFromJSON';
import { Path } from '../src/core/util/Path';

// ── fake Web Locks manager (exclusive, FIFO, abortable, steal-capable) ──────
function makeFakeWebLocks(events: string[] = []): {
  locks: {
    request: (
      name: string,
      options: { mode: 'exclusive'; signal?: AbortSignal; steal?: boolean },
      callback: (lock: unknown) => Promise<void>
    ) => Promise<void>;
  };
  holders: Map<string, number>;
  queuedCount: (name: string) => number;
  isHeld: (name: string) => boolean;
  settledCallbacks: (name: string) => number;
} {
  interface PendingRequest {
    callback: (lock: unknown) => Promise<void>;
    settle: () => void;
    reject: (error: Error) => void;
  }
  const queues = new Map<string, PendingRequest[]>();
  const busy = new Map<string, PendingRequest>();
  const holders = new Map<string, number>();
  // How many holder CALLBACK promises have settled per name — the UA-side
  // bookkeeping a stolen holder must still complete (by resolving its
  // release) even though its request promise already rejected.
  const callbackSettled = new Map<string, number>();
  const abortError = () => {
    const error = new Error('The request was aborted.');
    error.name = 'AbortError';
    return error;
  };
  const pump = (name: string) => {
    if (busy.has(name)) {
      return;
    }
    const next = queues.get(name)?.shift();
    if (next === undefined) {
      return;
    }
    busy.set(name, next);
    holders.set(name, (holders.get(name) ?? 0) + 1);
    events.push('grant:' + holders.get(name));
    void Promise.resolve()
      .then(() => next.callback({ name, mode: 'exclusive' }))
      .catch(() => {})
      .then(() => {
        callbackSettled.set(name, (callbackSettled.get(name) ?? 0) + 1);
        // Settle only the holder that still owns the lock (a stolen
        // holder was already rejected and replaced).
        if (busy.get(name) === next) {
          busy.delete(name);
          next.settle();
          pump(name);
        }
      });
  };
  return {
    locks: {
      request: (name, options, callback) =>
        new Promise<void>((settle, reject) => {
          if (options.steal && options.signal) {
            // Platform contract (verified in Chrome): signal+steal is
            // rejected outright — a steal that carried a signal would
            // silently never steal.
            const error = new Error(
              "The 'signal' and 'steal' options cannot be used together."
            );
            error.name = 'NotSupportedError';
            reject(error);
            return;
          }
          if (!queues.has(name)) {
            queues.set(name, []);
          }
          const pending: PendingRequest = { callback, settle, reject };
          if (options.steal) {
            // Web Locks steal: the held lock is released immediately, the
            // old holder's request promise rejects with AbortError, and the
            // stealing request is granted first.
            const holder = busy.get(name);
            if (holder !== undefined) {
              busy.delete(name);
              holder.reject(abortError());
            }
            queues.get(name)!.unshift(pending);
          } else {
            queues.get(name)!.push(pending);
          }
          options.signal?.addEventListener('abort', () => {
            const queue = queues.get(name);
            const index = queue ? queue.indexOf(pending) : -1;
            if (queue && index !== -1) {
              queue.splice(index, 1);
              reject(abortError());
            }
          });
          pump(name);
        })
    },
    holders,
    queuedCount: name => queues.get(name)?.length ?? 0,
    isHeld: name => busy.has(name),
    settledCallbacks: name => callbackSettled.get(name) ?? 0
  };
}

// ── shared heartbeat store (the localStorage seam) ──────────────────────────
function makeFakeHeartbeatStore(): {
  getItem(key: string): string | null;
  setItem(key: string, value: string): void;
  removeItem(key: string): void;
  data: Map<string, string>;
} {
  const data = new Map<string, string>();
  return {
    data,
    getItem: key => data.get(key) ?? null,
    setItem: (key, value) => {
      data.set(key, value);
    },
    removeItem: key => {
      data.delete(key);
    }
  };
}

// ── minimal in-memory IDBFactory (same shape as persistence.test.ts) ────────
function makeFakeIndexedDB(
  options: {
    onGet?: (key: string) => void;
    onPut?: (key: string, value: unknown) => void;
    onDelete?: (key: string) => void;
  } = {}
): { factory: IDBFactory; data: Map<string, unknown> } {
  const data = new Map<string, unknown>();
  const state = { version: 9, hasStore: true };
  const async = (fn: () => void) => {
    void Promise.resolve().then(fn);
  };
  // Spec-faithful exception semantics: an exception thrown from a request
  // event handler ABORTS the transaction (onabort fires, oncomplete never
  // does, later request callbacks in that transaction are suppressed).
  // Without this, a throwing callback becomes a swallowed rejection while
  // the transaction "completes" — masking exactly the bug class where a
  // stored garbage value (e.g. literal null) throws mid-transaction in a
  // real browser.
  interface FakeTx {
    aborted: boolean;
    objectStore: () => unknown;
    oncomplete: null | (() => void);
    onabort: null | (() => void);
    onerror: null | (() => void);
  }
  let activeTx: FakeTx | null = null;
  const guarded = (owner: FakeTx | null, fire: () => void) => {
    async(() => {
      if (owner !== null && owner.aborted) {
        return;
      }
      try {
        fire();
      } catch (e) {
        if (owner !== null && !owner.aborted) {
          owner.aborted = true;
          owner.onabort?.();
        }
      }
    });
  };
  const makeRequest = (result: unknown) => {
    let doneFlag = false;
    const req: {
      readonly result: unknown;
      onsuccess: null | (() => void);
      onerror: null | (() => void);
    } = {
      get result() {
        if (!doneFlag) {
          throw new Error('InvalidStateError: request not done');
        }
        return result;
      },
      onsuccess: null,
      onerror: null
    };
    guarded(activeTx, () => {
      doneFlag = true;
      if (req.onsuccess) {
        req.onsuccess();
      }
    });
    return req;
  };
  const store = {
    get: (key: string) => {
      options.onGet?.(key);
      return makeRequest(data.get(key));
    },
    getKey: (key: string) => makeRequest(data.has(key) ? key : undefined),
    put: (value: unknown, key: string) => {
      const stored = structuredClone(value);
      data.set(key, stored);
      options.onPut?.(key, stored);
      return makeRequest(undefined);
    },
    clear: () => {
      data.clear();
      return makeRequest(undefined);
    },
    delete: (key: string | IDBKeyRange) => {
      if (typeof key === 'string') {
        data.delete(key);
        options.onDelete?.(key);
      } else if (key && typeof (key as IDBKeyRange).includes === 'function') {
        for (const storedKey of [...data.keys()]) {
          if ((key as IDBKeyRange).includes(storedKey)) {
            data.delete(storedKey);
            options.onDelete?.(storedKey);
          }
        }
      }
      return makeRequest(undefined);
    },
    openCursor: () => {
      const owner = activeTx;
      const entries = [...data.entries()];
      const req: {
        result: unknown;
        onsuccess: null | (() => void);
        onerror: null | (() => void);
      } = { result: null, onsuccess: null, onerror: null };
      let index = 0;
      const step = () => {
        if (index < entries.length) {
          const [key, value] = entries[index++];
          req.result = {
            key,
            value,
            delete: () => {
              data.delete(key);
              options.onDelete?.(key);
              return makeRequest(undefined);
            },
            continue: () => guarded(owner, step)
          };
        } else {
          req.result = null;
        }
        if (req.onsuccess) {
          req.onsuccess();
        }
      };
      guarded(owner, step);
      return req;
    }
  };
  const txProto = {
    objectStore: () => store
  };
  const makeDb = () => ({
    version: state.version,
    close: () => {},
    objectStoreNames: { contains: () => state.hasStore },
    createObjectStore: () => {
      state.hasStore = true;
      return store;
    },
    transaction: () => {
      const t: FakeTx = {
        ...txProto,
        aborted: false,
        oncomplete: null,
        onabort: null,
        onerror: null
      };
      activeTx = t;
      setTimeout(() => {
        if (!t.aborted && t.oncomplete) {
          t.oncomplete();
        }
      }, 0);
      return t;
    }
  });
  const factory = {
    open: (_name: string, version?: number) => {
      const req: {
        result: unknown;
        onupgradeneeded: null | (() => void);
        onsuccess: null | (() => void);
        onerror: null | (() => void);
        onblocked: null | (() => void);
        transaction: null | { objectStore: () => typeof store };
      } = {
        result: null,
        onupgradeneeded: null,
        onsuccess: null,
        onerror: null,
        onblocked: null,
        transaction: null
      };
      async(() => {
        const upgrading = version !== undefined && version > state.version;
        if (upgrading) {
          state.version = version!;
        }
        req.result = makeDb();
        req.transaction = upgrading ? { objectStore: () => store } : null;
        if (upgrading && req.onupgradeneeded) {
          req.onupgradeneeded();
        }
        req.result = makeDb();
        if (req.onsuccess) {
          req.onsuccess();
        }
      });
      return req;
    }
  } as unknown as IDBFactory;
  return { factory, data };
}

function flushAsync(turns = 12): Promise<void> {
  let chain = Promise.resolve();
  for (let i = 0; i < turns; i++) {
    chain = chain.then(() => new Promise<void>(r => setTimeout(r, 0)));
  }
  return chain;
}

function makeWorkspace(): Record<string, unknown> {
  const root: Record<string, unknown> = {};
  for (let a = 0; a < 8; a++) {
    const entries: Record<string, unknown> = {};
    for (let e = 0; e < 8; e++) {
      entries['entry-' + e] = { body: ('v' + a + '-' + e + '|').repeat(200) };
    }
    root['app-' + a] = { data: { entries } };
  }
  return root;
}

const ROOT_PATH = new Path('tabs/file-system');
const ROOT = ROOT_PATH.toString();
const MANIFEST_KEY = 'test-repo|' + ROOT;
const LOCK = 'firebase-database-persistence-write|test-repo|' + ROOT;
const CHURN_REL = 'app-0/data/entries/entry-0/body';

function mkManager(
  factory: IDBFactory,
  options: {
    writeDelay?: number;
    heartbeatMs?: number;
    staleMs?: number;
    store?: {
      getItem(k: string): string | null;
      setItem(k: string, v: string): void;
    } | null;
    scope?: string | null;
  } = {}
): PersistenceManager {
  const manager = new PersistenceManager(
    'test-repo',
    factory,
    true,
    8000,
    100 * 1024 * 1024,
    options.writeDelay ?? 0,
    4 * 1024,
    undefined,
    undefined,
    options.heartbeatMs ?? 60_000,
    options.staleMs ?? 600_000,
    options.store ?? null
  );
  manager.setAuthScope(options.scope === undefined ? 'u1' : options.scope);
  return manager;
}

/** Manifest + every referenced range record present, content readable. */
async function expectSelfContainedAndEqual(
  factory: IDBFactory,
  data: Map<string, unknown>,
  expected: Node
): Promise<void> {
  const manifest = data.get(MANIFEST_KEY) as {
    ranges: Array<{ recordId: string }>;
  };
  expect(manifest).to.not.equal(undefined);
  for (const range of manifest.ranges) {
    expect(data.has(MANIFEST_KEY + '#range:' + range.recordId)).to.equal(true);
  }
  const reader = mkManager(factory);
  reader.track(ROOT);
  const restored = (await reader.restoreForListen(ROOT)).record;
  expect(restored).to.not.equal(null);
  expect(restored!.node.val(true)).to.deep.equal(expected.val(true));
  reader.dispose();
}

describe('PersistenceManager multi-tab write economics', () => {
  // Every test PINS its lock environment through the injection seam — no
  // global is ever stubbed. The default is lock-less (the CAS-only
  // environment); lease tests opt in with
  // `_setWebLocksForTesting(fakeLocks.locks)`. Pinning matters because the
  // ambient environment differs across runtimes (Node has no navigator,
  // real browsers have REAL Web Locks): the "without Web Locks" family
  // genuinely diverges under real locks (a single writer would be elected,
  // suppressing the CAS conflicts under test), and a REAL lock manager
  // would let one test's manager block a later test's writes. afterEach
  // restores lock-less — never ambient — so the files that run after this
  // suite in the same bundle stay deterministic too.
  beforeEach(() => {
    _setWebLocksForTesting(null);
  });

  afterEach(() => {
    _setWebLocksForTesting(null);
  });

  it('with Web Locks, only the lease holder writes under cross-tab churn', async () => {
    const fakeLocks = makeFakeWebLocks();
    _setWebLocksForTesting(fakeLocks.locks);
    const shared = makeFakeIndexedDB();

    const tabA = mkManager(shared.factory);
    tabA.track(ROOT);
    let treeA: Node = nodeFromJSON(makeWorkspace());
    tabA.serverCacheUpdated(ROOT_PATH, treeA, undefined);
    await tabA.flushNow(ROOT);
    await flushAsync();
    const gen1 = shared.data.get(MANIFEST_KEY) as { revision: string };
    expect(gen1).to.not.equal(undefined);

    const tabB = mkManager(shared.factory);
    tabB.track(ROOT);
    const restored = (await tabB.restoreForListen(ROOT)).record;
    expect(restored).to.not.equal(null);
    let treeB: Node = restored!.node;

    const writeThroughs0 = persistenceStats.writeThroughs;
    const hashed0 = persistenceStats.rangesHashed;
    for (let i = 0; i < 5; i++) {
      const value = nodeFromJSON('churn-' + i);
      treeA = treeA.updateChild(new Path(CHURN_REL), value);
      treeB = treeB.updateChild(new Path(CHURN_REL), value);
      tabA.serverCacheUpdated(ROOT_PATH, treeA, [CHURN_REL.split('/')]);
      tabB.serverCacheUpdated(ROOT_PATH, treeB, [CHURN_REL.split('/')]);
      await tabA.flushNow(ROOT);
      await tabB.flushNow(ROOT);
      await flushAsync();
    }

    const manifest = shared.data.get(MANIFEST_KEY) as { revision: string };
    expect(manifest.revision.split('-')[0]).to.equal(
      gen1.revision.split('-')[0],
      'every committed generation must come from the lease holder (tab A)'
    );
    expect(persistenceStats.writeThroughs - writeThroughs0).to.equal(5);
    expect(persistenceStats.rangesHashed - hashed0).to.equal(5);
    await expectSelfContainedAndEqual(shared.factory, shared.data, treeA);
    tabA.dispose();
    tabB.dispose();
  });

  // Compare with a fresh serialization at the ACTUAL boundaries. A blank
  // hash asks the server to send that range again, even if nothing changed.
  function expectExactRanges(manager: PersistenceManager, node: Node): void {
    const hash = manager.relistenCompoundHash(ROOT, node);
    expect(hash).not.to.equal(undefined);
    const expected: string[] = [];
    let start: string[] | null = null;
    for (const post of hash!.posts) {
      const end = post === '/' ? [] : post.split('/');
      const builder = new CompoundHashBuilder(() => false);
      if (start !== null) {
        builder.seedBoundary(start);
      }
      walkLeafInterval(node, start, end, builder);
      expect(builder.posts).to.deep.equal([post]);
      expected.push(builder.hashes[0]);
      start = end;
    }
    const tail = new CompoundHashBuilder(() => false);
    walkLeafInterval(node, start, null, tail);
    expect(tail.posts).to.deep.equal([]);
    expect(hash!.hashes).to.deep.equal([...expected, '']);
  }

  it('a follower refreshes its hashes after a range merge without writing any records', async () => {
    _setWebLocksForTesting(makeFakeWebLocks().locks);
    const puts: string[] = [];
    const shared = makeFakeIndexedDB({ onPut: key => puts.push(key) });
    const writer = mkManager(shared.factory, { writeDelay: 60000 });
    const follower = mkManager(shared.factory, { writeDelay: 60000 });
    try {
      writer.track(ROOT);
      // Rebuilding these equal leaves can exceed the 512-path diff budget.
      const initial = nodeFromJSON(makeWorkspace()).updateChild(
        new Path('app-0/children'),
        nodeFromJSON(Array.from({ length: 640 }, (_, i) => ({ n: i })))
      );
      writer.serverCacheUpdated(ROOT_PATH, initial);
      await writer.flushNow(ROOT);
      follower.track(ROOT);
      const restored = (await follower.restoreForListen(ROOT)).record!.node;
      puts.length = 0;
      // A range response replaces objects even for unchanged siblings.
      const next = restored.updateChild(
        new Path(CHURN_REL),
        nodeFromJSON('corrected')
      );
      const app = next.getImmediateChild('app-0');
      const merged = next.updateImmediateChild(
        'app-0',
        nodeFromJSON(app.val(true))
      );
      follower.serverCacheUpdated(ROOT_PATH, merged);
      await follower.flushNow(ROOT);
      expectExactRanges(follower, merged);
      expect(getNodeCompoundHash(merged)).to.deep.equal(
        follower.relistenCompoundHash(ROOT, merged)
      );
      const later = merged.updateImmediateChild('zz', nodeFromJSON('tail'));
      follower.serverCacheUpdated(ROOT_PATH, later, [['zz']]);
      await follower.flushNow(ROOT);
      expectExactRanges(follower, later);
      // Still a follower: the disk record remains the old generation.
      expect(puts).to.deep.equal([]);
      await expectSelfContainedAndEqual(shared.factory, shared.data, initial);
      writer.dispose();
      await flushAsync();
      await follower.flushNow(ROOT);
      await expectSelfContainedAndEqual(shared.factory, shared.data, later);
    } finally {
      writer.dispose();
      follower.dispose();
    }
  });

  it('builds reconnect hashes in a cold follower and releases them with the root', async () => {
    _setWebLocksForTesting(makeFakeWebLocks().locks);
    const shared = makeFakeIndexedDB();
    const writer = mkManager(shared.factory, { writeDelay: 60000 });
    const follower = mkManager(shared.factory, { writeDelay: 60000 });
    try {
      writer.track(ROOT);
      follower.track(ROOT);
      const first = nodeFromJSON(makeWorkspace());
      follower.serverCacheUpdated(ROOT_PATH, first);
      await follower.flushNow(ROOT);
      expectExactRanges(follower, first);
      const second = first.updateChild(
        new Path(CHURN_REL),
        nodeFromJSON('new')
      );
      follower.serverCacheUpdated(ROOT_PATH, second, [CHURN_REL.split('/')]);
      const pending = follower.relistenCompoundHash(ROOT, second)!;
      const blank = pending.hashes.slice(0, -1).filter(h => h === '');
      expect(blank.length).to.be.within(1, 2);
      // The flush's first microtask takes the tree. Deliver a second
      // update while the digest of that tree is still outstanding.
      const hashing = follower.flushNow(ROOT);
      await Promise.resolve();
      const third = second.updateImmediateChild('app-7', nodeFromJSON(null));
      follower.serverCacheUpdated(ROOT_PATH, third, [['app-7']]);
      await hashing;
      expectExactRanges(follower, second);
      expect(getNodeCompoundHash(third)).to.equal(undefined);
      expect(
        follower.relistenCompoundHash(ROOT, third)!.hashes.slice(0, -1)
      ).to.include('');
      await follower.flushNow(ROOT);
      expectExactRanges(follower, third);
      expect(shared.data.has(MANIFEST_KEY)).to.equal(false);
      const last = third.updateImmediateChild('z', nodeFromJSON(42));
      follower.serverCacheUpdated(ROOT_PATH, last, [['z']]);
      const flushing = follower.flushNow(ROOT);
      await Promise.resolve();
      follower.evict(ROOT_PATH);
      await flushing;
      expect(getNodeCompoundHash(last)).to.equal(undefined);
      expect(follower.relistenCompoundHash(ROOT, second)).to.equal(undefined);
    } finally {
      writer.dispose();
      follower.dispose();
    }
  });

  it('lease takeover: survivor adopts the manifest without reading ranges and re-stages once', async () => {
    const fakeLocks = makeFakeWebLocks();
    _setWebLocksForTesting(fakeLocks.locks);
    const gets: string[] = [];
    const shared = makeFakeIndexedDB({ onGet: key => gets.push(key) });

    const tabA = mkManager(shared.factory);
    tabA.track(ROOT);
    let treeA: Node = nodeFromJSON(makeWorkspace());
    tabA.serverCacheUpdated(ROOT_PATH, treeA, undefined);
    await tabA.flushNow(ROOT);
    await flushAsync();

    const tabB = mkManager(shared.factory);
    tabB.track(ROOT);
    let treeB: Node = (await tabB.restoreForListen(ROOT)).record!.node;

    treeA = treeA.updateChild(new Path(CHURN_REL), nodeFromJSON('a-newer'));
    tabA.serverCacheUpdated(ROOT_PATH, treeA, [CHURN_REL.split('/')]);
    await tabA.flushNow(ROOT);
    await flushAsync();
    treeB = treeB.updateChild(new Path(CHURN_REL), nodeFromJSON('a-newer'));
    tabB.serverCacheUpdated(ROOT_PATH, treeB, [CHURN_REL.split('/')]);
    await tabB.flushNow(ROOT); // skipped: not the holder
    await flushAsync();

    // The read log is cleared BEFORE the dispose: the grant callback arms
    // B's (zero-delay) write window immediately, so the takeover flush
    // itself runs inside the assertion's observation window.
    gets.length = 0;
    tabA.dispose();
    await flushAsync();
    treeB = treeB.updateChild(new Path(CHURN_REL), nodeFromJSON('b-owns'));
    tabB.serverCacheUpdated(ROOT_PATH, treeB, [CHURN_REL.split('/')]);
    await tabB.flushNow(ROOT);
    await flushAsync(30);
    await new Promise(resolve => setTimeout(resolve, 20));
    await flushAsync(30);

    const rangeGets = gets.filter(key => key.includes('#range:'));
    expect(rangeGets).to.deep.equal(
      [],
      'stale-baseline adoption must never read (or decode) range payloads'
    );
    await expectSelfContainedAndEqual(shared.factory, shared.data, treeB);
    tabB.dispose();
  });

  it('a silent holder is stolen from; the stolen holder stops writing and re-queues politely', async () => {
    const fakeLocks = makeFakeWebLocks();
    _setWebLocksForTesting(fakeLocks.locks);
    const shared = makeFakeIndexedDB();
    const store = makeFakeHeartbeatStore();

    // A heartbeats only at grant (huge interval) — the "suspended holder":
    // its JavaScript may be paused at any time with no lifecycle event at
    // all (Safari/Firefox background suspension, frozen tabs, wedged pages).
    const tabA = mkManager(shared.factory, {
      heartbeatMs: 100_000,
      staleMs: 100_000,
      store
    });
    tabA.track(ROOT);
    let treeA: Node = nodeFromJSON(makeWorkspace());
    tabA.serverCacheUpdated(ROOT_PATH, treeA, undefined);
    await tabA.flushNow(ROOT);
    await flushAsync();
    const instanceA = (
      shared.data.get(MANIFEST_KEY) as { revision: string }
    ).revision.split('-')[0];
    expect(fakeLocks.isHeld(LOCK)).to.equal(true);

    // B ticks fast and treats a 60ms-stale heartbeat as a dead holder.
    const tabB = mkManager(shared.factory, {
      heartbeatMs: 20,
      staleMs: 60,
      store
    });
    tabB.track(ROOT);
    let treeB: Node = (await tabB.restoreForListen(ROOT)).record!.node;
    treeB = treeB.updateChild(new Path(CHURN_REL), nodeFromJSON('b-steals'));
    tabB.serverCacheUpdated(ROOT_PATH, treeB, [CHURN_REL.split('/')]);

    // Wait past staleness: B's tick steals, the grant arms B's window, and
    // B commits through the ordinary CAS + adoption path.
    await new Promise(resolve => setTimeout(resolve, 150));
    await flushAsync(30);
    await new Promise(resolve => setTimeout(resolve, 30));
    await flushAsync(30);
    const manifest = shared.data.get(MANIFEST_KEY) as { revision: string };
    expect(manifest.revision.split('-')[0]).to.not.equal(
      instanceA,
      'a live tab must steal the lease from a silent holder'
    );
    await expectSelfContainedAndEqual(shared.factory, shared.data, treeB);

    // The stolen holder's write gate closed and it re-queued POLITELY (one
    // queued request, no counter-steal).
    const writeThroughs0 = persistenceStats.writeThroughs;
    treeA = treeA.updateChild(new Path(CHURN_REL), nodeFromJSON('a-stale'));
    tabA.serverCacheUpdated(ROOT_PATH, treeA, [CHURN_REL.split('/')]);
    await tabA.flushNow(ROOT);
    await flushAsync();
    expect(persistenceStats.writeThroughs).to.equal(
      writeThroughs0,
      'a stolen holder must stop writing until the lease is granted again'
    );
    expect(fakeLocks.queuedCount(LOCK)).to.equal(1);
    expect(fakeLocks.isHeld(LOCK)).to.equal(true); // B still holds
    tabA.dispose();
    tabB.dispose();
  });

  it('eviction purges the revoked record immediately, even while another tab holds the writer lease', async () => {
    const fakeLocks = makeFakeWebLocks();
    _setWebLocksForTesting(fakeLocks.locks);
    const shared = makeFakeIndexedDB();

    const tabA = mkManager(shared.factory);
    tabA.track(ROOT);
    const treeA: Node = nodeFromJSON(makeWorkspace());
    tabA.serverCacheUpdated(ROOT_PATH, treeA, undefined);
    await tabA.flushNow(ROOT);
    await flushAsync();
    expect(shared.data.get(MANIFEST_KEY)).to.not.equal(undefined);

    const tabB = mkManager(shared.factory);
    tabB.track(ROOT);
    expect((await tabB.restoreForListen(ROOT)).record).to.not.equal(null);

    // B (a follower) is evicted. The purge must NOT wait for the writer
    // lease: A holds it for its tab's lifetime, and if A were not listening
    // to this root it would never receive the revocation — the revoked
    // bytes would outlive the access that produced them for as long as A's
    // tab lived. Same-scope record -> deleted immediately.
    tabB.evict(ROOT_PATH);
    await flushAsync(10);
    expect(shared.data.get(MANIFEST_KEY)).to.equal(
      undefined,
      'a revoked record must be purged immediately, not behind the lease'
    );
    expect(fakeLocks.isHeld(LOCK)).to.equal(true); // A still the writer
    tabA.dispose();
    tabB.dispose();
  });

  it("eviction leaves another identity's record alone", async () => {
    // No locks needed: the guard under test is the SCOPE check inside the
    // purge transaction. u2's committed generation does not contain u1's
    // revoked bytes (the record was overwritten wholesale), and u2's access
    // is its own — u1's eviction must not delete it.
    const shared = makeFakeIndexedDB();

    const other = mkManager(shared.factory, { scope: 'u2' });
    other.track(ROOT);
    other.serverCacheUpdated(
      ROOT_PATH,
      nodeFromJSON(makeWorkspace()),
      undefined
    );
    await other.flushNow(ROOT);
    await flushAsync();
    other.dispose();
    expect(shared.data.get(MANIFEST_KEY)).to.not.equal(undefined);

    const mine = mkManager(shared.factory, { scope: 'u1' });
    mine.track(ROOT);
    mine.evict(ROOT_PATH);
    await flushAsync(10);
    expect(shared.data.get(MANIFEST_KEY)).to.not.equal(
      undefined,
      "u1's eviction must not delete u2's record"
    );
    mine.dispose();
  });

  it('corrupt-record cleanup deletes only the generation the verdict was reached on', async () => {
    // No Web Locks: the revision-NAMED delete alone must protect a
    // successor generation — no ownership involved. The successor is
    // committed via the onGet hook, which runs synchronously BEFORE the
    // store returns a value: the restore's read (1st manifest get) sees the
    // corrupt R1, and by the time ANY later read or delete touches the
    // manifest, the healthy successor is already committed — exactly the
    // real interleaving (verdict on R1, writer commits R2, cleanup runs).
    let manifestReads = 0;
    let manifestDeleted = false;
    let commitSuccessor: (() => void) | null = null;
    const shared = makeFakeIndexedDB({
      onGet: key => {
        if (key === MANIFEST_KEY && ++manifestReads >= 2) {
          commitSuccessor?.();
        }
      },
      onDelete: key => {
        if (key === MANIFEST_KEY) {
          manifestDeleted = true;
        }
      }
    });

    const writer = mkManager(shared.factory);
    writer.track(ROOT);
    const treeW: Node = nodeFromJSON(makeWorkspace());
    writer.serverCacheUpdated(ROOT_PATH, treeW, undefined);
    await writer.flushNow(ROOT);
    await flushAsync();
    const good = shared.data.get(MANIFEST_KEY) as {
      revision: string;
      ranges: Array<{ recordId: string }>;
    };

    // Corrupt the stored generation R1: drop one range record.
    const droppedKey = MANIFEST_KEY + '#range:' + good.ranges[0].recordId;
    const droppedRecord = shared.data.get(droppedKey);
    shared.data.delete(droppedKey);
    commitSuccessor = () => {
      commitSuccessor = null;
      shared.data.set(droppedKey, droppedRecord);
      shared.data.set(MANIFEST_KEY, {
        ...(shared.data.get(MANIFEST_KEY) as object),
        revision: 'successor-1'
      });
    };

    const reader = mkManager(shared.factory);
    reader.track(ROOT);
    manifestReads = 0; // count only the reader's reads from here on:
    // read #1 = the restore (sees corrupt R1); read #2 = the cleanup's
    // revision guard — the successor commits synchronously before it.
    const result = await reader.restoreForListen(ROOT);
    expect(result.record).to.equal(null);
    expect(result.reason).to.equal('corrupt');
    await flushAsync(20);
    expect(manifestDeleted).to.equal(
      false,
      'the revision-named cleanup must leave the successor manifest in place'
    );
    const survivorManifest = shared.data.get(MANIFEST_KEY) as {
      revision: string;
    };
    expect(survivorManifest).to.not.equal(
      undefined,
      'a successor generation must survive corrupt-record cleanup'
    );
    expect(survivorManifest.revision).to.equal('successor-1');
    writer.dispose();
    reader.dispose();
  });

  it('invalidate deletes only the restored generation; unnamable baselines delete nothing', async () => {
    const shared = makeFakeIndexedDB();
    const writer = mkManager(shared.factory);
    writer.track(ROOT);
    let treeW: Node = nodeFromJSON(makeWorkspace());
    writer.serverCacheUpdated(ROOT_PATH, treeW, undefined);
    await writer.flushNow(ROOT);
    await flushAsync();
    const r1 = (shared.data.get(MANIFEST_KEY) as { revision: string }).revision;

    // Reader restores R1, then the writer commits R2; the reader's
    // invalidate (named to R1) must not remove R2.
    const reader = mkManager(shared.factory);
    reader.track(ROOT);
    expect((await reader.restoreForListen(ROOT)).record).to.not.equal(null);
    treeW = treeW.updateChild(new Path(CHURN_REL), nodeFromJSON('w2'));
    writer.serverCacheUpdated(ROOT_PATH, treeW, [CHURN_REL.split('/')]);
    await writer.flushNow(ROOT);
    await flushAsync();
    const r2 = (shared.data.get(MANIFEST_KEY) as { revision: string }).revision;
    expect(r2).to.not.equal(r1);
    reader.invalidate(ROOT_PATH);
    await flushAsync(10);
    expect(
      (shared.data.get(MANIFEST_KEY) as { revision: string }).revision
    ).to.equal(r2, 'invalidate must not remove a successor generation');

    // Named to the CURRENT generation, invalidate does clean up.
    const reader2 = mkManager(shared.factory);
    reader2.track(ROOT);
    expect((await reader2.restoreForListen(ROOT)).record).to.not.equal(null);
    reader2.invalidate(ROOT_PATH);
    await flushAsync(10);
    expect(shared.data.get(MANIFEST_KEY)).to.equal(
      undefined,
      'invalidate still removes the generation it restored'
    );
    writer.dispose();
    reader.dispose();
    reader2.dispose();
  });

  it('an empty-tree flush is a CAS commit: it never deletes a successor generation', async () => {
    // Lock-less (CAS-only), mirroring the stolen-holder resume: the lease
    // gate runs BEFORE async work, so by the time the empty-branch
    // transaction executes, another writer may have committed. The delete
    // must CAS against the baseline revision inside that transaction and
    // treat a mismatch exactly like a losing commit (adopt manifest-only,
    // defer to the write window — where the lease gate runs again).
    const shared = makeFakeIndexedDB();

    // A establishes its baseline rev1.
    const tabA = mkManager(shared.factory, { writeDelay: 60_000 });
    tabA.track(ROOT);
    const treeA: Node = nodeFromJSON(makeWorkspace());
    tabA.serverCacheUpdated(ROOT_PATH, treeA, undefined);
    await tabA.flushNow(ROOT);
    await flushAsync();

    // B commits the successor rev2.
    const tabB = mkManager(shared.factory);
    tabB.track(ROOT);
    let treeB: Node = (await tabB.restoreForListen(ROOT)).record!.node;
    treeB = treeB.updateChild(new Path(CHURN_REL), nodeFromJSON('successor'));
    tabB.serverCacheUpdated(ROOT_PATH, treeB, [CHURN_REL.split('/')]);
    await tabB.flushNow(ROOT);
    await flushAsync();
    const successor = shared.data.get(MANIFEST_KEY) as { revision: string };
    expect(successor).to.not.equal(undefined);

    // A's server tree goes EMPTY; its baseline is stale rev1.
    tabA.serverCacheUpdated(ROOT_PATH, nodeFromJSON(null), undefined);
    await tabA.flushNow(ROOT);
    await flushAsync();
    expect(
      (shared.data.get(MANIFEST_KEY) as { revision: string })?.revision
    ).to.equal(
      successor.revision,
      'an empty flush with a stale baseline must not delete the successor'
    );
    // ...and it adopted the winner exactly like a losing commit.
    const baselines = (
      tabA as unknown as {
        lastFlush_: Map<string, { rootNode: unknown; revision: string }>;
      }
    ).lastFlush_;
    expect(baselines.get(ROOT)?.rootNode).to.equal(null);
    expect(baselines.get(ROOT)?.revision).to.equal(successor.revision);
    tabA.dispose();
    tabB.dispose();
  });

  it('an empty-tree flush without a baseline adopts a same-scope record instead of deleting it', async () => {
    const shared = makeFakeIndexedDB();

    const writer = mkManager(shared.factory);
    writer.track(ROOT);
    writer.serverCacheUpdated(
      ROOT_PATH,
      nodeFromJSON(makeWorkspace()),
      undefined
    );
    await writer.flushNow(ROOT);
    await flushAsync();
    const committed = shared.data.get(MANIFEST_KEY) as { revision: string };
    expect(committed).to.not.equal(undefined);

    // A fresh manager (no baseline: nothing restored, nothing flushed)
    // whose server tree is empty. Mirroring the commit arms, only an
    // absent record or a replaceable-foreign manifest may be removed; a
    // same-scope current-format record is a CAS conflict.
    const fresh = mkManager(shared.factory, { writeDelay: 60_000 });
    fresh.track(ROOT);
    fresh.serverCacheUpdated(ROOT_PATH, nodeFromJSON(null), undefined);
    await fresh.flushNow(ROOT);
    await flushAsync();
    expect(
      (shared.data.get(MANIFEST_KEY) as { revision: string })?.revision
    ).to.equal(
      committed.revision,
      'a baseline-less empty flush must not delete a same-scope record'
    );
    fresh.dispose();
    writer.dispose();
  });

  it('an empty-tree flush deletes exactly its own baseline generation', async () => {
    const shared = makeFakeIndexedDB();
    const manager = mkManager(shared.factory);
    manager.track(ROOT);
    manager.serverCacheUpdated(
      ROOT_PATH,
      nodeFromJSON(makeWorkspace()),
      undefined
    );
    await manager.flushNow(ROOT);
    await flushAsync();
    expect(shared.data.get(MANIFEST_KEY)).to.not.equal(undefined);

    manager.serverCacheUpdated(ROOT_PATH, nodeFromJSON(null), undefined);
    await manager.flushNow(ROOT);
    await flushAsync();
    expect(shared.data.get(MANIFEST_KEY)).to.equal(
      undefined,
      'the empty generation commits: the owned record is removed'
    );
    for (const key of shared.data.keys()) {
      expect(key.startsWith(MANIFEST_KEY + '#')).to.equal(
        false,
        'range sidecars are removed with the manifest'
      );
    }
    manager.dispose();
  });

  it('disjoint roots in different tabs each get their own writer — no starvation', async () => {
    // THE round-7 shape: tab A tracks only /foo, tab B tracks only /bar.
    // A lock that covers more than the resource it gates (a manager-wide
    // lock) would elect A the writer for EVERYTHING and leave /bar
    // unpersisted for A's whole lifetime — there is no cross-tab relay of
    // B's tree to A, and A never tracks /bar. Per-root locks make the two
    // tabs independent by construction.
    const FOO_PATH = new Path('tabs/foo');
    const BAR_PATH = new Path('tabs/bar');
    const FOO = FOO_PATH.toString();
    const BAR = BAR_PATH.toString();
    const fakeLocks = makeFakeWebLocks();
    _setWebLocksForTesting(fakeLocks.locks);
    const shared = makeFakeIndexedDB();

    const tabA = mkManager(shared.factory);
    tabA.track(FOO);
    tabA.serverCacheUpdated(FOO_PATH, nodeFromJSON({ a: 1 }), undefined);
    await tabA.flushNow(FOO);
    await flushAsync();

    const tabB = mkManager(shared.factory);
    tabB.track(BAR);
    tabB.serverCacheUpdated(BAR_PATH, nodeFromJSON({ b: 2 }), undefined);
    await tabB.flushNow(BAR);
    await flushAsync();

    expect(shared.data.get('test-repo|' + FOO)).to.not.equal(
      undefined,
      "A's root must persist"
    );
    expect(shared.data.get('test-repo|' + BAR)).to.not.equal(
      undefined,
      "B's root must persist even though A booted first"
    );
    expect(
      fakeLocks.isHeld('firebase-database-persistence-write|test-repo|' + FOO)
    ).to.equal(true);
    expect(
      fakeLocks.isHeld('firebase-database-persistence-write|test-repo|' + BAR)
    ).to.equal(true);
    tabA.dispose();
    tabB.dispose();
  });

  it("untrack flushes the final tree under the lease, then hands the root's lock to the next tab", async () => {
    const fakeLocks = makeFakeWebLocks();
    _setWebLocksForTesting(fakeLocks.locks);
    const shared = makeFakeIndexedDB();

    const tabA = mkManager(shared.factory);
    tabA.track(ROOT);
    let treeA: Node = nodeFromJSON(makeWorkspace());
    tabA.serverCacheUpdated(ROOT_PATH, treeA, undefined);
    await tabA.flushNow(ROOT);
    await flushAsync();

    const tabB = mkManager(shared.factory);
    tabB.track(ROOT);
    let treeB: Node = (await tabB.restoreForListen(ROOT)).record!.node;

    // A's LAST update, then untrack: the final flush must land (it runs
    // under A's still-held lease), and only then does the lock transfer.
    treeA = treeA.updateChild(new Path(CHURN_REL), nodeFromJSON('a-final'));
    tabA.serverCacheUpdated(ROOT_PATH, treeA, [CHURN_REL.split('/')]);
    tabA.untrack(ROOT);
    await flushAsync(10);
    const afterFinal = shared.data.get(MANIFEST_KEY) as { revision: string };
    expect(afterFinal.revision.split('-')[0]).to.be.a('string');

    // B is granted and becomes the writer without A's tab dying. The
    // release → grant → write-window chain crosses several async hops, so
    // wait for the OUTCOME (a new committed revision), bounded — if the
    // handoff regresses, the loop times out and the assertion fails.
    treeB = treeB.updateChild(new Path(CHURN_REL), nodeFromJSON('b-next'));
    tabB.serverCacheUpdated(ROOT_PATH, treeB, [CHURN_REL.split('/')]);
    const handedBy = Date.now() + 2000;
    while (Date.now() < handedBy) {
      await tabB.flushNow(ROOT);
      await flushAsync(2);
      const current = shared.data.get(MANIFEST_KEY) as { revision: string };
      if (current.revision !== afterFinal.revision) {
        break;
      }
    }
    const afterB = shared.data.get(MANIFEST_KEY) as { revision: string };
    expect(afterB.revision).to.not.equal(
      afterFinal.revision,
      "B must become ROOT's writer once A untracks — no tab-lifetime squat"
    );
    tabA.dispose();
    tabB.dispose();
  });

  it('unnamable-manifest cleanup re-reaches its verdict in the delete transaction', async () => {
    // A manifest too malformed to carry a revision cannot be CAS-named.
    // "No CAS writer produced it" was established by a READONLY read; by
    // the time the cleanup transaction runs, a concurrent writer may have
    // replaced the garbage with a valid generation — the delete must
    // re-read and only remove what is STILL invalid.
    let commitSuccessor: (() => void) | null = null;
    let manifestReads = 0;
    const shared = makeFakeIndexedDB({
      onGet: key => {
        if (key === MANIFEST_KEY && ++manifestReads >= 2) {
          // Fires synchronously before the CLEANUP transaction's re-read
          // returns: the successor is committed between the restore's
          // verdict and the delete — the exact race.
          commitSuccessor?.();
          commitSuccessor = null;
        }
      }
    });
    shared.data.set(MANIFEST_KEY, { formatVersion: 999, garbage: true });

    const writer = mkManager(shared.factory);
    writer.track(ROOT);
    const tree = nodeFromJSON(makeWorkspace());
    commitSuccessor = () => {
      shared.data.set(MANIFEST_KEY, successor);
    };
    // Pre-build a valid successor via a throwaway manager on a private
    // store, then transplant it at the hook.
    const staging = makeFakeIndexedDB();
    const stager = mkManager(staging.factory);
    stager.track(ROOT);
    stager.serverCacheUpdated(ROOT_PATH, tree, undefined);
    await stager.flushNow(ROOT);
    await flushAsync();
    const successor = staging.data.get(MANIFEST_KEY);
    expect(successor).to.not.equal(undefined);
    for (const [key, value] of staging.data) {
      if (key.startsWith(MANIFEST_KEY + '#')) {
        shared.data.set(key, value);
      }
    }
    stager.dispose();

    const reader = mkManager(shared.factory);
    reader.track(ROOT);
    const restored = (await reader.restoreForListen(ROOT)).record;
    expect(restored).to.equal(null); // the garbage was rightly unusable
    await flushAsync(10);
    expect(shared.data.get(MANIFEST_KEY)).to.equal(
      successor,
      'the valid successor committed mid-race must survive the cleanup'
    );
    reader.dispose();
    writer.dispose();

    // And genuinely-still-invalid garbage does get removed.
    const shared2 = makeFakeIndexedDB();
    shared2.data.set(MANIFEST_KEY, { formatVersion: 999, garbage: true });
    const reader2 = mkManager(shared2.factory);
    reader2.track(ROOT);
    expect((await reader2.restoreForListen(ROOT)).record).to.equal(null);
    await flushAsync(10);
    expect(shared2.data.get(MANIFEST_KEY)).to.equal(
      undefined,
      'still-invalid garbage is cleaned up'
    );
    reader2.dispose();
  });

  it('eviction preserves a valid anonymous-scope record — null is an identity, not malformation', async () => {
    const shared = makeFakeIndexedDB();

    const anon = mkManager(shared.factory, { scope: null });
    anon.track(ROOT);
    anon.serverCacheUpdated(
      ROOT_PATH,
      nodeFromJSON(makeWorkspace()),
      undefined
    );
    await anon.flushNow(ROOT);
    await flushAsync();
    anon.dispose();
    expect(shared.data.get(MANIFEST_KEY)).to.not.equal(undefined);

    const signedIn = mkManager(shared.factory, { scope: 'u1' });
    signedIn.track(ROOT);
    signedIn.evict(ROOT_PATH);
    await flushAsync(10);
    expect(shared.data.get(MANIFEST_KEY)).to.not.equal(
      undefined,
      "the anonymous identity's record must survive a signed-in eviction"
    );
    signedIn.dispose();

    // A record whose scope field is ACTUALLY malformed is still purged.
    shared.data.set(MANIFEST_KEY, {
      ...(shared.data.get(MANIFEST_KEY) as object),
      authScope: 42
    });
    const again = mkManager(shared.factory, { scope: 'u1' });
    again.track(ROOT);
    again.evict(ROOT_PATH);
    await flushAsync(10);
    expect(shared.data.get(MANIFEST_KEY)).to.equal(
      undefined,
      'a malformed-scope record is dropped at eviction'
    );
    again.dispose();
  });

  it('an offline holder hands the writer lease to an online follower', async () => {
    const fakeLocks = makeFakeWebLocks();
    _setWebLocksForTesting(fakeLocks.locks);
    const shared = makeFakeIndexedDB();

    const tabA = mkManager(shared.factory);
    tabA.track(ROOT);
    let treeA: Node = nodeFromJSON(makeWorkspace());
    tabA.serverCacheUpdated(ROOT_PATH, treeA, undefined);
    await tabA.flushNow(ROOT);
    await flushAsync();
    const gen1 = shared.data.get(MANIFEST_KEY) as { revision: string };

    const tabB = mkManager(shared.factory);
    tabB.track(ROOT);
    let treeB: Node = (await tabB.restoreForListen(ROOT)).record!.node;

    // A goes deliberately offline: its JS keeps running (it would keep
    // heartbeating), but its server cache is frozen — liveness is not
    // eligibility. The lease must transfer to the online tab.
    tabA.setNetworkSuspended(true);
    await flushAsync(6);
    expect(fakeLocks.isHeld(LOCK)).to.equal(true);
    expect(
      (
        tabB as unknown as { writerLeases_: Map<string, { state: string }> }
      ).writerLeases_.get(ROOT)?.state
    ).to.equal('held', 'the online follower must become the writer');

    // B persists the newer server state A never saw.
    treeB = treeB.updateChild(new Path(CHURN_REL), nodeFromJSON('online-b'));
    tabB.serverCacheUpdated(ROOT_PATH, treeB, [CHURN_REL.split('/')]);
    await tabB.flushNow(ROOT);
    await flushAsync();
    const gen2 = shared.data.get(MANIFEST_KEY) as { revision: string };
    expect(gen2.revision).to.not.equal(gen1.revision);

    // The suspended tab is INELIGIBLE, not merely lease-less: its stale
    // tree must not overwrite B's fresh generation.
    const writeThroughs0 = persistenceStats.writeThroughs;
    treeA = treeA.updateChild(new Path(CHURN_REL), nodeFromJSON('stale-a'));
    tabA.serverCacheUpdated(ROOT_PATH, treeA, [CHURN_REL.split('/')]);
    await tabA.flushNow(ROOT);
    await flushAsync(6);
    expect(persistenceStats.writeThroughs).to.equal(writeThroughs0);
    expect(
      (shared.data.get(MANIFEST_KEY) as { revision: string }).revision
    ).to.equal(gen2.revision, 'an offline tab must never write');
    tabA.dispose();
    tabB.dispose();
  });

  it('a resumed tab re-queues politely and persists what it saw before suspending', async () => {
    const fakeLocks = makeFakeWebLocks();
    _setWebLocksForTesting(fakeLocks.locks);
    const shared = makeFakeIndexedDB();

    const tabA = mkManager(shared.factory);
    tabA.track(ROOT);
    let treeA: Node = nodeFromJSON(makeWorkspace());
    tabA.serverCacheUpdated(ROOT_PATH, treeA, undefined);
    await tabA.flushNow(ROOT);
    await flushAsync();

    const tabB = mkManager(shared.factory);
    tabB.track(ROOT);
    expect((await tabB.restoreForListen(ROOT)).record).to.not.equal(null);

    // A: one more update lands, then A suspends before its window fires —
    // the pending tree stays in memory and must persist after resume.
    treeA = treeA.updateChild(new Path(CHURN_REL), nodeFromJSON('pre-offline'));
    tabA.serverCacheUpdated(ROOT_PATH, treeA, [CHURN_REL.split('/')]);
    tabA.setNetworkSuspended(true);
    await flushAsync(6); // B is granted

    // Resume: A re-queues BEHIND B — never seizes.
    tabA.setNetworkSuspended(false);
    await flushAsync(4);
    const leasesA = (
      tabA as unknown as { writerLeases_: Map<string, { state: string }> }
    ).writerLeases_;
    expect(leasesA.get(ROOT)?.state).to.equal('requested');
    expect(fakeLocks.queuedCount(LOCK)).to.equal(1);

    // B leaves; A is granted and its pre-offline data flushes (bounded).
    const before = (shared.data.get(MANIFEST_KEY) as { revision: string })
      .revision;
    tabB.dispose();
    const flushedBy = Date.now() + 2000;
    while (Date.now() < flushedBy) {
      await flushAsync(2);
      const current = shared.data.get(MANIFEST_KEY) as { revision: string };
      if (current.revision !== before) {
        break;
      }
    }
    await expectSelfContainedAndEqual(shared.factory, shared.data, treeA);
    tabA.dispose();
  });

  it('offline ineligibility holds where Web Locks do not exist; the flag survives a rebind', async () => {
    // CAS-only environment (the suite default): the gate is the ONLY
    // eligibility mechanism, and it must close while suspended — an
    // offline tab's adopt-then-restage would otherwise overwrite an online
    // writer's fresh generation with stale data.
    const shared = makeFakeIndexedDB();
    const manager = mkManager(shared.factory);
    manager.track(ROOT);
    let tree: Node = nodeFromJSON(makeWorkspace());
    manager.serverCacheUpdated(ROOT_PATH, tree, undefined);
    await manager.flushNow(ROOT);
    await flushAsync();
    const gen1 = shared.data.get(MANIFEST_KEY) as { revision: string };

    manager.setNetworkSuspended(true);
    tree = tree.updateChild(new Path(CHURN_REL), nodeFromJSON('while-off'));
    manager.serverCacheUpdated(ROOT_PATH, tree, [CHURN_REL.split('/')]);
    await manager.flushNow(ROOT);
    await flushAsync(4);
    expect(
      (shared.data.get(MANIFEST_KEY) as { revision: string }).revision
    ).to.equal(gen1.revision, 'no writes while suspended, even lock-less');

    // Resume re-arms the window: the data seen while suspended persists.
    manager.setNetworkSuspended(false);
    const flushedBy = Date.now() + 2000;
    while (Date.now() < flushedBy) {
      await flushAsync(2);
      const current = shared.data.get(MANIFEST_KEY) as { revision: string };
      if (current.revision !== gen1.revision) {
        break;
      }
    }
    await expectSelfContainedAndEqual(shared.factory, shared.data, tree);

    // A rebind (auth-scope change) while suspended must stay suspended.
    manager.setNetworkSuspended(true);
    const rebound = manager.rebindTo('test-repo-2');
    expect(
      (rebound as unknown as { networkSuspended_: boolean }).networkSuspended_
    ).to.equal(true, 'rebind must carry the suspension');
    rebound.dispose();
  });

  it('repoInterrupt/repoResume drive persistence eligibility', () => {
    const shared = makeFakeIndexedDB();
    const manager = mkManager(shared.factory);
    manager.track(ROOT);
    const connectionCalls: string[] = [];
    const repo = {
      persistentConnection_: {
        interrupt: (reason: string) => connectionCalls.push('i:' + reason),
        resume: (reason: string) => connectionCalls.push('r:' + reason)
      },
      persistence_: manager
    } as unknown as Repo;

    repoInterrupt(repo);
    expect(
      (manager as unknown as { networkSuspended_: boolean }).networkSuspended_
    ).to.equal(true);
    repoResume(repo);
    expect(
      (manager as unknown as { networkSuspended_: boolean }).networkSuspended_
    ).to.equal(false);
    expect(connectionCalls).to.deep.equal([
      'i:repo_interrupt',
      'r:repo_interrupt'
    ]);
    manager.dispose();
  });

  // ── the writer lease follows a live connection ───────────────────────────
  // A holder whose connection is down receives no data, so it never flushes
  // (flushes are driven by new data) — yet it kept heartbeating, so every
  // connected tab was refused the write while the stored record aged out.
  const leaseOf = (manager: PersistenceManager): string | undefined =>
    (
      manager as unknown as { writerLeases_: Map<string, { state: string }> }
    ).writerLeases_.get(ROOT)?.state;
  const waitFor = async (predicate: () => boolean, ms = 2000) => {
    const deadline = Date.now() + ms;
    while (!predicate() && Date.now() < deadline) {
      await new Promise(resolve => setTimeout(resolve, 5));
    }
    await flushAsync(4);
    expect(predicate()).to.equal(true, 'condition not reached in ' + ms + 'ms');
  };
  const sleep = (ms: number) => new Promise(resolve => setTimeout(resolve, ms));

  it('a holder whose connection stays down hands the lease to a connected follower, which persists; reconnecting re-queues politely', async () => {
    const fakeLocks = makeFakeWebLocks();
    _setWebLocksForTesting(fakeLocks.locks);
    const shared = makeFakeIndexedDB();
    const store = makeFakeHeartbeatStore();

    const tabA = mkManager(shared.factory, { heartbeatMs: 20, store });
    tabA.setConnected(true);
    tabA.track(ROOT);
    let treeA: Node = nodeFromJSON(makeWorkspace());
    tabA.serverCacheUpdated(ROOT_PATH, treeA, undefined);
    await tabA.flushNow(ROOT);
    await flushAsync();
    const gen1 = (shared.data.get(MANIFEST_KEY) as { revision: string })
      .revision;
    expect(leaseOf(tabA)).to.equal('held');

    const tabB = mkManager(shared.factory, { heartbeatMs: 20, store });
    tabB.setConnected(true);
    tabB.track(ROOT);
    let treeB: Node = (await tabB.restoreForListen(ROOT)).record!.node;
    tabB.serverCacheUpdated(ROOT_PATH, treeB, []); // listen certification
    expect(leaseOf(tabB)).to.equal('requested');

    // A's connection drops and stays down (a hidden tab backs its reconnect
    // off to the maximum delay). Its JavaScript keeps running.
    tabA.setConnected(false);
    await waitFor(() => leaseOf(tabB) === 'held');
    expect(leaseOf(tabA)).to.equal(undefined, 'a down tab queues nothing');
    const grantsAfterHandoff = fakeLocks.holders.get(LOCK);

    // B persists server state A never saw.
    treeB = treeB.updateChild(new Path(CHURN_REL), nodeFromJSON('live-b'));
    tabB.serverCacheUpdated(ROOT_PATH, treeB, [CHURN_REL.split('/')]);
    await tabB.flushNow(ROOT);
    await flushAsync();
    const gen2 = (shared.data.get(MANIFEST_KEY) as { revision: string })
      .revision;
    expect(gen2).to.not.equal(gen1);
    await expectSelfContainedAndEqual(shared.factory, shared.data, treeB);

    // The down tab is ineligible, not merely lease-less.
    const writeThroughs0 = persistenceStats.writeThroughs;
    treeA = treeA.updateChild(new Path(CHURN_REL), nodeFromJSON('stale-a'));
    tabA.serverCacheUpdated(ROOT_PATH, treeA, [CHURN_REL.split('/')]);
    await tabA.flushNow(ROOT);
    await flushAsync(6);
    expect(persistenceStats.writeThroughs).to.equal(writeThroughs0);

    // A reconnects and its listen delivers data: it re-queues behind B and
    // never steals back (B is live and heartbeating).
    tabA.setConnected(true);
    tabA.serverCacheUpdated(ROOT_PATH, treeB, []);
    await sleep(150);
    await flushAsync();
    expect(leaseOf(tabA)).to.equal('requested');
    expect(leaseOf(tabB)).to.equal('held');
    expect(fakeLocks.holders.get(LOCK)).to.equal(
      grantsAfterHandoff,
      'no lease movement after the reconnect'
    );
    expect(
      (shared.data.get(MANIFEST_KEY) as { revision: string }).revision
    ).to.equal(gen2);
    tabA.dispose();
    tabB.dispose();
  });

  it('a connection blip shorter than a lease tick never moves the lease', async () => {
    const fakeLocks = makeFakeWebLocks();
    _setWebLocksForTesting(fakeLocks.locks);
    const shared = makeFakeIndexedDB();
    const store = makeFakeHeartbeatStore();
    const tabA = mkManager(shared.factory, { heartbeatMs: 150, store });
    tabA.setConnected(true);
    tabA.track(ROOT);
    tabA.serverCacheUpdated(
      ROOT_PATH,
      nodeFromJSON(makeWorkspace()),
      undefined
    );
    await flushAsync();
    const tabB = mkManager(shared.factory, { heartbeatMs: 150, store });
    tabB.setConnected(true);
    tabB.track(ROOT);
    await flushAsync();
    expect(leaseOf(tabA)).to.equal('held');

    for (let i = 0; i < 4; i++) {
      tabA.setConnected(false);
      tabA.setConnected(false); // a failed reconnect attempt reports again
      await flushAsync(1);
      tabA.setConnected(true);
      await sleep(100);
    }
    expect(leaseOf(tabA)).to.equal('held');
    expect(leaseOf(tabB)).to.equal('requested');
    expect(fakeLocks.holders.get(LOCK)).to.equal(1, 'one grant only');
    tabA.dispose();
    tabB.dispose();
  });

  it('a live follower steals from a running holder whose stamp says it is not live; the old holder never steals back', async () => {
    const fakeLocks = makeFakeWebLocks();
    _setWebLocksForTesting(fakeLocks.locks);
    const shared = makeFakeIndexedDB();
    const store = makeFakeHeartbeatStore();

    // A is connected and heartbeating, but its listen never delivered the
    // root's data on this connection (a wedged listen): its stamp says
    // `D<since>`. The plain staleness rule can never fire — A stamps every
    // 20ms.
    const tabA = mkManager(shared.factory, {
      heartbeatMs: 20,
      staleMs: 150,
      store
    });
    tabA.setConnected(true);
    tabA.track(ROOT);
    await flushAsync();
    expect(leaseOf(tabA)).to.equal('held');
    await sleep(30);
    expect(
      store.data.get('firebase-database-persistence-writer|test-repo|' + ROOT)
    ).to.match(/\|D\d+$/);

    const tabB = mkManager(shared.factory, {
      heartbeatMs: 20,
      staleMs: 150,
      store
    });
    tabB.setConnected(true);
    tabB.track(ROOT);
    const treeB = nodeFromJSON(makeWorkspace());
    tabB.serverCacheUpdated(ROOT_PATH, treeB, undefined);
    await waitFor(() => leaseOf(tabB) === 'held');
    await waitFor(() => shared.data.has(MANIFEST_KEY));
    await expectSelfContainedAndEqual(shared.factory, shared.data, treeB);
    const grants = fakeLocks.holders.get(LOCK);

    // A re-queued politely and, not being live, never steals back.
    await sleep(400);
    await flushAsync();
    expect(leaseOf(tabA)).to.equal('requested');
    expect(leaseOf(tabB)).to.equal('held');
    expect(fakeLocks.holders.get(LOCK)).to.equal(grants);
    tabA.dispose();
    tabB.dispose();
  });

  it('a live holder is never stolen from by liveness, even by a follower whose data is newer', async () => {
    const fakeLocks = makeFakeWebLocks();
    _setWebLocksForTesting(fakeLocks.locks);
    const shared = makeFakeIndexedDB();
    const store = makeFakeHeartbeatStore();
    const tabA = mkManager(shared.factory, {
      heartbeatMs: 20,
      staleMs: 150,
      store
    });
    tabA.setConnected(true);
    tabA.track(ROOT);
    tabA.serverCacheUpdated(
      ROOT_PATH,
      nodeFromJSON(makeWorkspace()),
      undefined
    );
    await flushAsync();
    // A's data is old by now; B boots later and its data is fresh. Data age
    // alone says nothing about a quiet root, so B must not steal.
    await sleep(120);
    const tabB = mkManager(shared.factory, {
      heartbeatMs: 20,
      staleMs: 150,
      store
    });
    tabB.setConnected(true);
    tabB.track(ROOT);
    tabB.serverCacheUpdated(
      ROOT_PATH,
      nodeFromJSON(makeWorkspace()),
      undefined
    );
    await sleep(500);
    await flushAsync();
    expect(leaseOf(tabA)).to.equal('held');
    expect(leaseOf(tabB)).to.equal('requested');
    expect(fakeLocks.holders.get(LOCK)).to.equal(1);
    tabA.dispose();
    tabB.dispose();
  });

  it('a re-granted holder rewrites its record when it vanished, without new data; it never rewrites an unchanged tree over another generation', async () => {
    const fakeLocks = makeFakeWebLocks();
    _setWebLocksForTesting(fakeLocks.locks);
    const shared = makeFakeIndexedDB();
    const workspace = nodeFromJSON(makeWorkspace());

    // A writes G1 and keeps it as its baseline AND its latest tree (the
    // stuck holder's state in the field: nothing pending, last flush old).
    // A then loses the lease to B, the record is damaged, B leaves, and A
    // is granted again with no new data.
    const regrant = async (
      damage: (() => void) | null
    ): Promise<{ wrote: boolean; tabA: PersistenceManager }> => {
      const tabA = mkManager(shared.factory, { heartbeatMs: 20 });
      tabA.setConnected(true);
      tabA.track(ROOT);
      tabA.serverCacheUpdated(ROOT_PATH, workspace, undefined);
      await tabA.flushNow(ROOT);
      await flushAsync();
      const tabB = mkManager(shared.factory, { heartbeatMs: 20 });
      tabB.setConnected(true);
      tabB.track(ROOT); // no tree: B never writes
      tabA.setConnected(false);
      await waitFor(() => leaseOf(tabB) === 'held');
      damage?.();
      const before = shared.data.get(MANIFEST_KEY) as
        | { revision: string }
        | undefined;
      const writeThroughs0 = persistenceStats.writeThroughs;
      tabA.setConnected(true);
      tabB.dispose();
      await waitFor(() => leaseOf(tabA) === 'held');
      await sleep(30);
      await flushAsync(30);
      const after = shared.data.get(MANIFEST_KEY) as
        | { revision: string }
        | undefined;
      return {
        wrote:
          persistenceStats.writeThroughs !== writeThroughs0 ||
          after?.revision !== before?.revision,
        tabA
      };
    };
    const clear = () => {
      for (const key of [...shared.data.keys()]) {
        if (key === MANIFEST_KEY || key.startsWith(MANIFEST_KEY + '#')) {
          shared.data.delete(key);
        }
      }
    };

    // 1. Intact record: the grant reads the manifest and writes nothing.
    const intact = await regrant(null);
    expect(intact.wrote).to.equal(false, 'a matching record is not rewritten');
    intact.tabA.dispose();

    // 2. The record vanished (another tab's sweep evicted it): rewritten.
    clear();
    const vanished = await regrant(clear);
    expect(vanished.wrote).to.equal(true);
    await expectSelfContainedAndEqual(shared.factory, shared.data, workspace);
    vanished.tabA.dispose();

    // 3. Another generation is stored: A's unchanged tree may be older, so
    //    A only adopts it; A's next real update stages a full generation.
    clear();
    const replaced = await regrant(() => {
      const manifest = shared.data.get(MANIFEST_KEY) as Record<string, unknown>;
      shared.data.set(MANIFEST_KEY, { ...manifest, revision: 'other-tab-9' });
    });
    expect(replaced.wrote).to.equal(false);
    const next = workspace.updateChild(
      new Path(CHURN_REL),
      nodeFromJSON('after-regrant')
    );
    replaced.tabA.serverCacheUpdated(ROOT_PATH, next, [CHURN_REL.split('/')]);
    await replaced.tabA.flushNow(ROOT);
    await flushAsync(30);
    expect(
      (shared.data.get(MANIFEST_KEY) as { revision: string }).revision
    ).to.not.equal('other-tab-9');
    await expectSelfContainedAndEqual(shared.factory, shared.data, next);
    replaced.tabA.dispose();
  });

  it('a reconnected follower whose root is not yet certified on the new connection never writes its old baseline over a newer generation', async () => {
    const fakeLocks = makeFakeWebLocks();
    _setWebLocksForTesting(fakeLocks.locks);
    const shared = makeFakeIndexedDB();
    const tabA = mkManager(shared.factory, { heartbeatMs: 20 });
    tabA.setConnected(true);
    tabA.track(ROOT);
    let treeA: Node = nodeFromJSON(makeWorkspace());
    tabA.serverCacheUpdated(ROOT_PATH, treeA, undefined);
    await tabA.flushNow(ROOT);
    await flushAsync();

    // B restores G1 and its listen certifies it on connection C1.
    const tabB = mkManager(shared.factory, { heartbeatMs: 20 });
    tabB.setConnected(true);
    tabB.track(ROOT);
    const g1 = (await tabB.restoreForListen(ROOT)).record!.node;
    tabB.serverCacheUpdated(ROOT_PATH, g1, []);

    // B's connection drops long enough to lose eligibility; A commits G2.
    tabB.setConnected(false);
    await waitFor(() => leaseOf(tabB) === undefined);
    treeA = treeA.updateChild(new Path(CHURN_REL), nodeFromJSON('g2'));
    tabA.serverCacheUpdated(ROOT_PATH, treeA, [CHURN_REL.split('/')]);
    await tabA.flushNow(ROOT);
    await flushAsync();
    const g2 = (shared.data.get(MANIFEST_KEY) as { revision: string }).revision;

    // B reconnects (C2) and is granted before its listen answers.
    tabB.setConnected(true);
    tabA.dispose();
    await waitFor(() => leaseOf(tabB) === 'held');
    await sleep(30);
    await flushAsync(30);
    expect(
      (shared.data.get(MANIFEST_KEY) as { revision: string }).revision
    ).to.equal(g2, 'an uncertified baseline must not be written');
    await expectSelfContainedAndEqual(shared.factory, shared.data, treeA);
    tabB.dispose();
  });

  it('a reconnected holder with an unchanged tree never writes it over a newer generation, even from a window armed before the grant', async () => {
    const fakeLocks = makeFakeWebLocks();
    _setWebLocksForTesting(fakeLocks.locks);
    const shared = makeFakeIndexedDB();
    // A writes G1; its latest tree stays G1 (nothing pending).
    const tabA = mkManager(shared.factory, { heartbeatMs: 20 });
    tabA.setConnected(true);
    tabA.track(ROOT);
    const g1: Node = nodeFromJSON(makeWorkspace());
    tabA.serverCacheUpdated(ROOT_PATH, g1, undefined);
    await tabA.flushNow(ROOT);
    await flushAsync();

    // A goes down; B takes the lease and stores a newer G2.
    const tabB = mkManager(shared.factory, { heartbeatMs: 20 });
    tabB.setConnected(true);
    tabB.track(ROOT);
    tabA.setConnected(false);
    await waitFor(() => leaseOf(tabB) === 'held');
    const g2 = g1.updateChild(new Path(CHURN_REL), nodeFromJSON('g2'));
    tabB.serverCacheUpdated(ROOT_PATH, g2, undefined);
    await tabB.flushNow(ROOT);
    await flushAsync();
    const g2Revision = (shared.data.get(MANIFEST_KEY) as { revision: string })
      .revision;

    // A reconnects (which arms its write window) and is granted before its
    // listen answers; then a lifecycle flush fires too.
    tabA.setConnected(true);
    tabB.dispose();
    await waitFor(() => leaseOf(tabA) === 'held');
    await sleep(30);
    await flushAsync(30);
    await tabA.flushNow(ROOT);
    await flushAsync(30);
    expect(
      (shared.data.get(MANIFEST_KEY) as { revision: string }).revision
    ).to.equal(g2Revision, 'the unchanged G1 tree must not overwrite G2');
    await expectSelfContainedAndEqual(shared.factory, shared.data, g2);

    // Fresh server data still writes, as a full generation.
    const g3 = g2.updateChild(new Path(CHURN_REL), nodeFromJSON('g3'));
    tabA.serverCacheUpdated(ROOT_PATH, g3, [CHURN_REL.split('/')]);
    await tabA.flushNow(ROOT);
    await flushAsync(30);
    await expectSelfContainedAndEqual(shared.factory, shared.data, g3);
    tabA.dispose();
  });

  it('heartbeat stamps carry liveness and stay readable by the old parser; a clean release still removes only its own stamp', async () => {
    const fakeLocks = makeFakeWebLocks();
    _setWebLocksForTesting(fakeLocks.locks);
    const shared = makeFakeIndexedDB();
    const store = makeFakeHeartbeatStore();
    const KEY = 'firebase-database-persistence-writer|test-repo|' + ROOT;
    const tab = mkManager(shared.factory, { heartbeatMs: 20, store });
    tab.track(ROOT);
    await flushAsync();
    // Before any connection status: the stamp is exactly the old format.
    expect(store.data.get(KEY)).to.match(/^\d+\|[a-z0-9]+$/);
    tab.setConnected(true);
    tab.serverCacheUpdated(ROOT_PATH, nodeFromJSON({ a: 1 }), undefined);
    await sleep(30);
    const live = store.data.get(KEY)!;
    expect(live).to.match(/^\d+\|[a-z0-9]+\|L$/);
    expect(Number(live.split('|')[0])).to.be.greaterThan(0); // old parser
    tab.untrack(ROOT);
    await flushAsync(10);
    expect(store.data.has(KEY)).to.equal(false, 'own stamp removed');
    tab.dispose();
  });

  it('a flush already staging when the tab goes offline cannot commit its manifest', async () => {
    // The eligibility gate at flush entry runs BEFORE async staging.
    // goOffline() (synchronous user code) can land mid-staging; the commit
    // transaction must re-check eligibility, or the now-offline tab
    // publishes its pre-offline snapshot over a revision the new holder is
    // still debouncing — and if every tab then closes, storage keeps the
    // stale tree. Suspension is triggered FROM the first staged range
    // write (the onPut hook fires synchronously mid-staging, after the
    // entry gate passed).
    const fakeLocks = makeFakeWebLocks();
    _setWebLocksForTesting(fakeLocks.locks);
    let suspendOnStage: (() => void) | null = null;
    const shared = makeFakeIndexedDB({
      onPut: key => {
        if (key.includes('#range:') && suspendOnStage !== null) {
          const suspend = suspendOnStage;
          suspendOnStage = null;
          suspend();
        }
      }
    });

    const manager = mkManager(shared.factory);
    manager.track(ROOT);
    let tree: Node = nodeFromJSON(makeWorkspace());
    manager.serverCacheUpdated(ROOT_PATH, tree, undefined);
    await manager.flushNow(ROOT);
    await flushAsync();
    const gen1 = shared.data.get(MANIFEST_KEY) as { revision: string };
    const staged0 = [...shared.data.keys()].filter(key =>
      key.includes('#range:')
    );

    tree = tree.updateChild(new Path(CHURN_REL), nodeFromJSON('pre-offline'));
    manager.serverCacheUpdated(ROOT_PATH, tree, [CHURN_REL.split('/')]);
    suspendOnStage = () => manager.setNetworkSuspended(true);
    await manager.flushNow(ROOT);
    await flushAsync(6);
    expect(
      (shared.data.get(MANIFEST_KEY) as { revision: string }).revision
    ).to.equal(
      gen1.revision,
      'an in-flight flush must not commit after suspension'
    );
    // The abandoned staging records are reclaimed by the loser path.
    expect(
      [...shared.data.keys()].filter(key => key.includes('#range:')).sort()
    ).to.deep.equal(
      staged0.sort(),
      'staged ids from the blocked commit are reclaimed'
    );

    // Resume: eligible again (re-granted, alone) — the pending tree
    // commits through the ordinary window retry.
    manager.setNetworkSuspended(false);
    const flushedBy = Date.now() + 2000;
    while (Date.now() < flushedBy) {
      await flushAsync(2);
      const current = shared.data.get(MANIFEST_KEY) as { revision: string };
      if (current.revision !== gen1.revision) {
        break;
      }
    }
    await expectSelfContainedAndEqual(shared.factory, shared.data, tree);
    manager.dispose();
  });

  it('an empty-tree flush already in flight when the tab goes offline cannot delete', async () => {
    const fakeLocks = makeFakeWebLocks();
    _setWebLocksForTesting(fakeLocks.locks);
    const shared = makeFakeIndexedDB();

    const manager = mkManager(shared.factory);
    manager.track(ROOT);
    manager.serverCacheUpdated(
      ROOT_PATH,
      nodeFromJSON(makeWorkspace()),
      undefined
    );
    await manager.flushNow(ROOT);
    await flushAsync();
    expect(shared.data.get(MANIFEST_KEY)).to.not.equal(undefined);

    // Call flush_ DIRECTLY: flushNow queues, so a synchronous suspend
    // would land before the entry gate ever ran (blocked there — proving
    // nothing about this fix). flush_ runs its entry gate synchronously
    // (it passes: still eligible), and the suspension then lands in the
    // gate → readwrite-transaction gap the in-transaction re-check closes.
    manager.serverCacheUpdated(ROOT_PATH, nodeFromJSON(null), undefined);
    const inFlight = (
      manager as unknown as { flush_(p: string): Promise<void> }
    ).flush_(ROOT);
    manager.setNetworkSuspended(true);
    await inFlight;
    await flushAsync(6);
    expect(shared.data.get(MANIFEST_KEY)).to.not.equal(
      undefined,
      'an in-flight empty flush must not delete after suspension'
    );
    manager.dispose();
  });

  it('an in-flight manifest refresh after suspension neither refreshes nor adopts', async () => {
    const fakeLocks = makeFakeWebLocks();
    _setWebLocksForTesting(fakeLocks.locks);
    const shared = makeFakeIndexedDB();

    const manager = mkManager(shared.factory);
    manager.track(ROOT);
    const tree: Node = nodeFromJSON(makeWorkspace());
    manager.serverCacheUpdated(ROOT_PATH, tree, undefined);
    await manager.flushNow(ROOT);
    await flushAsync();
    const before = shared.data.get(MANIFEST_KEY) as { updatedAt: number };

    // Same node again -> the refresh path — REACHED only once the stored
    // manifest has aged past the refresh threshold, so backdate the
    // baseline (a fresh one early-returns before any transaction and the
    // test would pass vacuously). Suspension lands in the async gap; an
    // ineligible tab must not extend the record's perceived freshness
    // (refresh) NOR discard its decoded baseline (adopt).
    const aged = (
      manager as unknown as {
        lastFlush_: Map<string, { storedUpdatedAt: number }>;
      }
    ).lastFlush_.get(ROOT)!;
    aged.storedUpdatedAt = Date.now() - 9_000_000_000;
    // flush_ directly, for the same reason as the empty-path test: the
    // suspension must land AFTER the entry gate passed.
    manager.serverCacheUpdated(ROOT_PATH, tree, undefined);
    const inFlight = (
      manager as unknown as { flush_(p: string): Promise<void> }
    ).flush_(ROOT);
    manager.setNetworkSuspended(true);
    await inFlight;
    await flushAsync(4);
    expect(
      (shared.data.get(MANIFEST_KEY) as { updatedAt: number }).updatedAt
    ).to.equal(before.updatedAt, 'no freshness extension while ineligible');
    const baseline = (
      manager as unknown as {
        lastFlush_: Map<string, { rootNode: unknown }>;
      }
    ).lastFlush_.get(ROOT);
    expect(baseline?.rootNode).to.not.equal(
      null,
      'the decoded baseline survives — ineligibility is not a CAS conflict'
    );
    manager.dispose();
  });

  it('eviction purges stored null and primitive manifest values with their sidecars', async () => {
    // IndexedDB happily stores a literal null. It passes an
    // undefined-check, then THROWS on the scope property read inside the
    // async onsuccess callback — aborting the transaction, so the revoked
    // record and its sidecars (which may still carry revoked bytes) stay
    // cached forever. Garbage no CAS writer produced must be purged, with
    // sidecars, in the same transaction.
    const shared = makeFakeIndexedDB();
    shared.data.set(MANIFEST_KEY, null);
    shared.data.set(MANIFEST_KEY + '#range:zzz', { tree: 'revoked-bytes' });

    const failures0 = persistenceStats.storageFailures;
    const manager = mkManager(shared.factory);
    manager.track(ROOT);
    manager.evict(ROOT_PATH);
    await flushAsync(10);
    expect(shared.data.has(MANIFEST_KEY)).to.equal(
      false,
      'a stored null manifest must be purged'
    );
    expect(shared.data.has(MANIFEST_KEY + '#range:zzz')).to.equal(
      false,
      'its sidecars must go with it'
    );
    expect(persistenceStats.storageFailures).to.equal(
      failures0,
      'no aborted transaction'
    );
    manager.dispose();

    // Primitive garbage behaves the same.
    const shared2 = makeFakeIndexedDB();
    shared2.data.set(MANIFEST_KEY, 42);
    shared2.data.set(MANIFEST_KEY + '#range:zzz', { tree: 'revoked-bytes' });
    const manager2 = mkManager(shared2.factory);
    manager2.track(ROOT);
    manager2.evict(ROOT_PATH);
    await flushAsync(10);
    expect(shared2.data.has(MANIFEST_KEY)).to.equal(false);
    expect(shared2.data.has(MANIFEST_KEY + '#range:zzz')).to.equal(false);
    manager2.dispose();
  });

  it('the purge compares against the scope captured at revocation, not the live scope', async () => {
    // An account switch can land between evict() and the queued purge
    // transaction. Against the LIVE scope, both directions go wrong.

    // Direction 1 — the revoked record must still be REMOVED: stored u1,
    // revoked under u1, switch to u2 before the purge runs. A live-scope
    // compare reads u1 as "another identity" and retains revoked data.
    const shared = makeFakeIndexedDB();
    const writer = mkManager(shared.factory, { scope: 'u1' });
    writer.track(ROOT);
    writer.serverCacheUpdated(
      ROOT_PATH,
      nodeFromJSON(makeWorkspace()),
      undefined
    );
    await writer.flushNow(ROOT);
    await flushAsync();
    expect(shared.data.get(MANIFEST_KEY)).to.not.equal(undefined);
    writer.evict(ROOT_PATH); // revoked under u1
    writer.setAuthScope('u2'); // account switch in the gap
    await flushAsync(10);
    expect(shared.data.get(MANIFEST_KEY)).to.equal(
      undefined,
      "u1's revoked record must be purged even after the switch to u2"
    );
    writer.dispose();

    // Direction 2 — the NEW identity's fresh record must be PRESERVED:
    // the purge's in-transaction read is intercepted (the fake-IDB onGet
    // hook fires synchronously before the value returns) to transplant a
    // valid u2 manifest — the successor the newly-current identity
    // committed in the gap. A live-scope compare (u2 === u2) deletes it.
    let transplant: (() => void) | null = null;
    const shared2 = makeFakeIndexedDB({
      onGet: key => {
        if (key === MANIFEST_KEY && transplant !== null) {
          const run = transplant;
          transplant = null;
          run();
        }
      }
    });
    const u1 = mkManager(shared2.factory, { scope: 'u1' });
    u1.track(ROOT);
    u1.serverCacheUpdated(ROOT_PATH, nodeFromJSON(makeWorkspace()), undefined);
    await u1.flushNow(ROOT);
    await flushAsync();

    // Pre-build the u2 successor on a private store.
    const staging = makeFakeIndexedDB();
    const u2 = mkManager(staging.factory, { scope: 'u2' });
    u2.track(ROOT);
    u2.serverCacheUpdated(ROOT_PATH, nodeFromJSON(makeWorkspace()), undefined);
    await u2.flushNow(ROOT);
    await flushAsync();
    const successor = staging.data.get(MANIFEST_KEY);
    expect(successor).to.not.equal(undefined);
    u2.dispose();

    transplant = () => shared2.data.set(MANIFEST_KEY, successor);
    u1.evict(ROOT_PATH); // revoked under u1
    u1.setAuthScope('u2'); // switch lands before the purge transaction
    await flushAsync(10);
    expect(shared2.data.get(MANIFEST_KEY)).to.equal(
      successor,
      "the new identity's fresh record must survive u1's revocation purge"
    );
    u1.dispose();
  });

  it('a stored null manifest never poisons the flush paths', async () => {
    // Without normalization, the CAS field reads throw on null inside the
    // async callback: the transaction aborts, the loser path adopts, the
    // window retries, and the SAME throw repeats — the root can never
    // persist again while the garbage sits at its key.
    const sharedA = makeFakeIndexedDB();
    sharedA.data.set(MANIFEST_KEY, null);
    const failures0 = persistenceStats.storageFailures;

    const managerA = mkManager(sharedA.factory);
    managerA.track(ROOT);
    const tree: Node = nodeFromJSON(makeWorkspace());
    managerA.serverCacheUpdated(ROOT_PATH, tree, undefined);
    await managerA.flushNow(ROOT);
    await flushAsync(6);
    await expectSelfContainedAndEqual(sharedA.factory, sharedA.data, tree);
    expect(persistenceStats.storageFailures).to.equal(
      failures0,
      'the staged commit replaces the garbage without an aborted transaction'
    );
    managerA.dispose();

    // Empty-tree path over stored null: the empty flush completes (null
    // reads as absent), and the root keeps working — a later non-empty
    // flush commits a valid generation. Without normalization the CAS
    // callback throws, the transaction stalls to its idle timeout, and no
    // commit ever lands. (storageFailures is NOT the signal here: the
    // fake IDB surfaces the stall, not a clean abort.)
    const sharedB = makeFakeIndexedDB();
    sharedB.data.set(MANIFEST_KEY, null);
    const managerB = mkManager(sharedB.factory);
    managerB.track(ROOT);
    managerB.serverCacheUpdated(ROOT_PATH, nodeFromJSON(null), undefined);
    await managerB.flushNow(ROOT);
    await flushAsync(4);
    expect(persistenceStats.storageFailures).to.equal(
      failures0,
      'the empty flush must not abort its transaction on stored null'
    );
    managerB.serverCacheUpdated(ROOT_PATH, tree, undefined);
    await managerB.flushNow(ROOT);
    await flushAsync(6);
    const committed = sharedB.data.get(MANIFEST_KEY) as
      | { revision?: unknown }
      | null
      | undefined;
    expect(typeof committed?.revision).to.equal(
      'string',
      'the root must keep committing after an empty flush over stored null'
    );
    managerB.dispose();
  });

  it('restoring a stored null manifest is a clean corrupt miss whose cleanup reclaims the record', async () => {
    const shared = makeFakeIndexedDB();
    shared.data.set(MANIFEST_KEY, null);
    shared.data.set(MANIFEST_KEY + '#range:zzz', { tree: 'orphan' });
    const failures0 = persistenceStats.storageFailures;

    const manager = mkManager(shared.factory);
    manager.track(ROOT);
    const restored = (await manager.restoreForListen(ROOT)).record;
    expect(restored).to.equal(null);
    await flushAsync(10);
    expect(shared.data.has(MANIFEST_KEY)).to.equal(
      false,
      'null is corrupt garbage, not a silent absent-miss: cleanup reclaims it'
    );
    expect(shared.data.has(MANIFEST_KEY + '#range:zzz')).to.equal(false);
    expect(persistenceStats.storageFailures).to.equal(failures0);
    manager.dispose();
  });

  it("a stolen holder's callback settles — no dangling lock bookkeeping", async () => {
    // On a steal, the request promise rejects but the UA keeps the holder
    // CALLBACK pending until the promise it returned settles. Re-queueing
    // replaces the map entry, so nothing later can reach the old resolver
    // — one leaked pending callback (retaining the manager) per steal.
    const fakeLocks = makeFakeWebLocks();
    _setWebLocksForTesting(fakeLocks.locks);
    const shared = makeFakeIndexedDB();
    const store = makeFakeHeartbeatStore();

    // A heartbeats only at grant (huge interval) — the suspended holder.
    const tabA = mkManager(shared.factory, {
      store,
      heartbeatMs: 100_000,
      staleMs: 100_000
    });
    tabA.track(ROOT);
    await flushAsync();
    expect(fakeLocks.settledCallbacks(LOCK)).to.equal(0); // A holds, pending

    // B treats A's grant-time stamp as stale and steals.
    const tabB = mkManager(shared.factory, {
      store,
      heartbeatMs: 20,
      staleMs: 60
    });
    tabB.track(ROOT);
    const stolenBy = Date.now() + 2000;
    while (Date.now() < stolenBy && fakeLocks.settledCallbacks(LOCK) === 0) {
      await new Promise(resolve => setTimeout(resolve, 25));
      await flushAsync(2);
    }
    expect(fakeLocks.settledCallbacks(LOCK)).to.equal(
      1,
      "the stolen holder's callback must settle when it re-queues"
    );
    tabA.dispose();
    tabB.dispose();
  });

  it('a clean release removes only the holder’s own heartbeat stamp', async () => {
    const fakeLocks = makeFakeWebLocks();
    _setWebLocksForTesting(fakeLocks.locks);
    const HB_KEY = 'firebase-database-persistence-writer|test-repo|' + ROOT;

    // Own stamp: removed on clean release.
    const sharedA = makeFakeIndexedDB();
    const storeA = makeFakeHeartbeatStore();
    const tabA = mkManager(sharedA.factory, { store: storeA });
    tabA.track(ROOT);
    await flushAsync();
    expect(storeA.data.get(HB_KEY)).to.be.a('string'); // stamped at grant
    tabA.dispose();
    expect(storeA.data.has(HB_KEY)).to.equal(
      false,
      'a departing holder takes its own stamp with it'
    );

    // A successor's stamp: never deleted (token-checked).
    const sharedB = makeFakeIndexedDB();
    const storeB = makeFakeHeartbeatStore();
    const tabB = mkManager(sharedB.factory, { store: storeB });
    tabB.track(ROOT);
    await flushAsync();
    const successorStamp = Date.now() + '|someone-elses-token';
    storeB.data.set(HB_KEY, successorStamp);
    tabB.dispose();
    expect(storeB.data.get(HB_KEY)).to.equal(
      successorStamp,
      "another holder's stamp must survive this manager's release"
    );
  });

  it('a departed holder’s stamp cannot make a follower steal from a write-denied successor', async () => {
    // The Lens round-11 shape: A stamps and releases CLEANLY; B is granted
    // but cannot WRITE storage (its channel dies at the grant stamp); C
    // can READ. Without release-time cleanup, C sees A's PRESENT-but-stale
    // stamp and steals from the healthy B — the storage-denied fallback is
    // supposed to be page-death handoff, judged by ABSENCE.
    const fakeLocks = makeFakeWebLocks();
    _setWebLocksForTesting(fakeLocks.locks);
    const shared = makeFakeIndexedDB();
    const data = new Map<string, string>();
    const readableWritable = {
      getItem: (k: string) => data.get(k) ?? null,
      setItem: (k: string, v: string) => {
        data.set(k, v);
      },
      removeItem: (k: string) => {
        data.delete(k);
      }
    };
    const writeDenied = {
      getItem: (k: string) => data.get(k) ?? null,
      setItem: () => {
        throw new Error('storage denied');
      },
      removeItem: (k: string) => {
        data.delete(k);
      }
    };

    const tabA = mkManager(shared.factory, { store: readableWritable });
    tabA.track(ROOT);
    await flushAsync();
    tabA.dispose(); // clean release: stamp cleared

    const tabB = mkManager(shared.factory, {
      store: writeDenied,
      heartbeatMs: 100_000,
      staleMs: 100_000
    });
    tabB.track(ROOT);
    await flushAsync(); // granted; grant stamp throws → channel dies

    const tabC = mkManager(shared.factory, {
      store: readableWritable,
      heartbeatMs: 15,
      staleMs: 40
    });
    tabC.track(ROOT);
    await new Promise(resolve => setTimeout(resolve, 200));
    await flushAsync();
    expect(
      (
        tabB as unknown as { writerLeases_: Map<string, { state: string }> }
      ).writerLeases_.get(ROOT)?.state
    ).to.equal(
      'held',
      'absence (not a predecessor’s stale stamp) must govern: no steal'
    );
    tabA.dispose();
    tabB.dispose();
    tabC.dispose();
  });

  it('an absent heartbeat never justifies a steal', async () => {
    const fakeLocks = makeFakeWebLocks();
    _setWebLocksForTesting(fakeLocks.locks);
    const shared = makeFakeIndexedDB();
    // One shared underlying map; the HOLDER's store throws on write
    // (storage-disabled document), so no heartbeat is ever stamped. The
    // follower reads the absence and must NOT steal: silence means the
    // liveness protocol is not operating, not that the holder is dead —
    // stealing here would seize from a healthy writer over and over.
    const data = new Map<string, string>();
    const throwingWrites = {
      getItem: (k: string) => data.get(k) ?? null,
      setItem: () => {
        throw new Error('storage denied');
      }
    };
    const readable = {
      getItem: (k: string) => data.get(k) ?? null,
      setItem: (k: string, v: string) => {
        data.set(k, v);
      }
    };

    const holder = mkManager(shared.factory, {
      store: throwingWrites,
      heartbeatMs: 100_000,
      staleMs: 100_000
    });
    holder.track(ROOT);
    holder.serverCacheUpdated(
      ROOT_PATH,
      nodeFromJSON(makeWorkspace()),
      undefined
    );
    await flushAsync();

    const follower = mkManager(shared.factory, {
      store: readable,
      heartbeatMs: 15,
      staleMs: 40
    });
    follower.track(ROOT);
    await new Promise(resolve => setTimeout(resolve, 200));
    await flushAsync();
    expect(fakeLocks.isHeld(LOCK)).to.equal(true);
    expect(
      (
        holder as unknown as {
          writerLeases_: Map<string, { state: string }>;
        }
      ).writerLeases_.get(ROOT)?.state
    ).to.equal('held', 'the healthy holder must keep the lease');
    // The holder's first failed stamp disabled its dead channel.
    expect(
      (holder as unknown as { heartbeatStore_: unknown }).heartbeatStore_
    ).to.equal(null);
    holder.dispose();
    follower.dispose();
  });

  it('a throwing heartbeat read disables stealing for this manager', async () => {
    const fakeLocks = makeFakeWebLocks();
    _setWebLocksForTesting(fakeLocks.locks);
    const shared = makeFakeIndexedDB();

    const holder = mkManager(shared.factory, {
      store: makeFakeHeartbeatStore(),
      heartbeatMs: 100_000,
      staleMs: 100_000
    });
    holder.track(ROOT);
    await flushAsync();

    const denied = {
      getItem: () => {
        throw new Error('storage denied');
      },
      setItem: () => {
        throw new Error('storage denied');
      }
    };
    const follower = mkManager(shared.factory, {
      store: denied,
      heartbeatMs: 15,
      staleMs: 40
    });
    follower.track(ROOT);
    await new Promise(resolve => setTimeout(resolve, 200));
    await flushAsync();
    expect(fakeLocks.isHeld(LOCK)).to.equal(true);
    expect(
      (
        holder as unknown as {
          writerLeases_: Map<string, { state: string }>;
        }
      ).writerLeases_.get(ROOT)?.state
    ).to.equal('held');
    expect(
      (follower as unknown as { heartbeatStore_: unknown }).heartbeatStore_
    ).to.equal(null, 'the first read failure kills the channel for good');
    holder.dispose();
    follower.dispose();
  });

  it('dispose aborts a still-queued lease request', async () => {
    const fakeLocks = makeFakeWebLocks();
    _setWebLocksForTesting(fakeLocks.locks);
    const shared = makeFakeIndexedDB();

    const tabA = mkManager(shared.factory);
    tabA.track(ROOT);
    await flushAsync();
    expect(fakeLocks.isHeld(LOCK)).to.equal(true);
    const tabB = mkManager(shared.factory);
    tabB.track(ROOT);
    expect(fakeLocks.queuedCount(LOCK)).to.equal(1);
    tabB.dispose();
    expect(fakeLocks.queuedCount(LOCK)).to.equal(
      0,
      'a disposed manager must leave the lock queue'
    );
    tabA.dispose();
  });

  it('without Web Locks, a CAS conflict adopts manifest-only and defers the retry to the write window', async () => {
    const gets: string[] = [];
    const puts: string[] = [];
    const shared = makeFakeIndexedDB({
      onGet: key => gets.push(key),
      onPut: key => puts.push(key)
    });
    const WRITE_DELAY = 250;

    const tabA = mkManager(shared.factory);
    tabA.track(ROOT);
    let treeA: Node = nodeFromJSON(makeWorkspace());
    tabA.serverCacheUpdated(ROOT_PATH, treeA, undefined);
    await tabA.flushNow(ROOT);
    await flushAsync();

    const tabB = mkManager(shared.factory, { writeDelay: WRITE_DELAY });
    tabB.track(ROOT);
    let treeB: Node = (await tabB.restoreForListen(ROOT)).record!.node;

    treeA = treeA.updateChild(new Path(CHURN_REL), nodeFromJSON('newer-a'));
    tabA.serverCacheUpdated(ROOT_PATH, treeA, [CHURN_REL.split('/')]);
    await tabA.flushNow(ROOT);
    await flushAsync();

    const writeThroughs0 = persistenceStats.writeThroughs;
    gets.length = 0;
    treeB = treeB.updateChild(new Path(CHURN_REL), nodeFromJSON('b-wins'));
    tabB.serverCacheUpdated(ROOT_PATH, treeB, [CHURN_REL.split('/')]);
    await tabB.flushNow(ROOT); // conflict -> manifest-only adopt
    puts.length = 0;
    await flushAsync(30);

    expect(gets.filter(key => key.includes('#range:'))).to.deep.equal([]);
    expect(puts.filter(key => key.includes('#range:'))).to.deep.equal(
      [],
      'conflict retry must not begin re-staging before the write window elapses'
    );
    expect(persistenceStats.writeThroughs).to.equal(writeThroughs0);

    await new Promise(resolve => setTimeout(resolve, WRITE_DELAY + 20));
    await flushAsync(20);
    expect(persistenceStats.writeThroughs).to.equal(writeThroughs0 + 1);
    await expectSelfContainedAndEqual(shared.factory, shared.data, treeB);
    tabA.dispose();
    tabB.dispose();
  });

  it('a window that elapsed mid-conflict defers to the adoption write window', async () => {
    const puts: string[] = [];
    const shared = makeFakeIndexedDB({ onPut: key => puts.push(key) });
    const WRITE_DELAY = 250;

    const tabA = mkManager(shared.factory);
    tabA.track(ROOT);
    let treeA: Node = nodeFromJSON(makeWorkspace());
    tabA.serverCacheUpdated(ROOT_PATH, treeA, undefined);
    await tabA.flushNow(ROOT);
    await flushAsync();
    const tabB = mkManager(shared.factory, { writeDelay: WRITE_DELAY });
    tabB.track(ROOT);
    let treeB: Node = (await tabB.restoreForListen(ROOT)).record!.node;
    treeA = treeA.updateChild(new Path(CHURN_REL), nodeFromJSON('a-newer'));
    tabA.serverCacheUpdated(ROOT_PATH, treeA, [CHURN_REL.split('/')]);
    await tabA.flushNow(ROOT);
    await flushAsync();

    treeB = treeB.updateChild(new Path(CHURN_REL), nodeFromJSON('b1'));
    tabB.serverCacheUpdated(ROOT_PATH, treeB, [CHURN_REL.split('/')]);
    const inFlight = tabB.flushNow(ROOT); // CAS conflict -> adopt
    treeB = treeB.updateChild(new Path(CHURN_REL), nodeFromJSON('b2'));
    tabB.serverCacheUpdated(ROOT_PATH, treeB, [CHURN_REL.split('/')]);
    (tabB as unknown as { scheduleFlush_: (p: string) => void }).scheduleFlush_(
      ROOT
    );
    await inFlight;
    puts.length = 0;
    await flushAsync(10);
    expect(puts.filter(key => key.includes('#range:'))).to.deep.equal(
      [],
      'the queue-drain retry must not begin staging before the write window'
    );
    await new Promise(resolve => setTimeout(resolve, WRITE_DELAY + 20));
    await flushAsync(30);
    await expectSelfContainedAndEqual(shared.factory, shared.data, treeB);
    tabA.dispose();
    tabB.dispose();
  });

  it('an adopted (undecoded) baseline never serves covering peeks', async () => {
    const shared = makeFakeIndexedDB();
    const tabA = mkManager(shared.factory);
    tabA.track(ROOT);
    let treeA: Node = nodeFromJSON(makeWorkspace());
    tabA.serverCacheUpdated(ROOT_PATH, treeA, undefined);
    await tabA.flushNow(ROOT);
    await flushAsync();

    const tabB = mkManager(shared.factory);
    tabB.track(ROOT);
    let treeB: Node = (await tabB.restoreForListen(ROOT)).record!.node;

    treeA = treeA.updateChild(new Path(CHURN_REL), nodeFromJSON('newer'));
    tabA.serverCacheUpdated(ROOT_PATH, treeA, [CHURN_REL.split('/')]);
    await tabA.flushNow(ROOT);
    await flushAsync();

    treeB = treeB.updateChild(new Path(CHURN_REL), nodeFromJSON('newer'));
    tabB.serverCacheUpdated(ROOT_PATH, treeB, [CHURN_REL.split('/')]);
    await tabB.flushNow(ROOT); // conflict -> adopts manifest-only baseline
    // Wait for the ADOPTION itself (bounded), not a fixed number of
    // scheduler turns: the CAS-losing flush settles through IDB callbacks
    // whose macrotask count differs across engines (Firefox needs more
    // rounds than Chrome/Node). If adoption regresses the loop times out
    // and the assertions below fail on the un-adopted state.
    const adoptedBy = Date.now() + 2000;
    const baselines = (
      tabB as unknown as {
        lastFlush_: Map<string, { rootNode: unknown }>;
      }
    ).lastFlush_;
    while (Date.now() < adoptedBy && baselines.get(ROOT)?.rootNode !== null) {
      await flushAsync(1);
    }

    const record = await tabB.peek(ROOT + '/app-1', 'u1');
    expect(record).to.equal(null);
    const control = await tabA.peek(ROOT + '/app-1', 'u1');
    expect(control).to.not.equal(null);
    expect(control!.node.val(true)).to.deep.equal(
      treeA.getChild(new Path('app-1')).val(true)
    );
    tabA.dispose();
    tabB.dispose();
  });

  it('the ancestor-covered untrack delete only removes generations this manager verified or wrote', async () => {
    const shared = makeFakeIndexedDB();
    const CHILD_PATH = new Path('tabs/file-system/sub-app');
    const CHILD = CHILD_PATH.toString();
    const CHILD_KEY = 'test-repo|' + CHILD;
    const childRel = ['data', 'entries', 'entry-0', 'body'];

    const writer = mkManager(shared.factory);
    writer.track(CHILD);
    let treeW: Node = nodeFromJSON(makeWorkspace());
    writer.serverCacheUpdated(CHILD_PATH, treeW, undefined);
    await writer.flushNow(CHILD);
    await flushAsync();

    const tabA = mkManager(shared.factory);
    tabA.track(ROOT);
    tabA.track(CHILD);
    expect((await tabA.restoreForListen(CHILD)).record).to.not.equal(null);

    treeW = treeW.updateChild(new Path(childRel.join('/')), nodeFromJSON('w2'));
    writer.serverCacheUpdated(CHILD_PATH, treeW, [childRel]);
    await writer.flushNow(CHILD);
    await flushAsync();
    const w2 = shared.data.get(CHILD_KEY) as { revision: string };

    tabA.untrack(CHILD);
    await flushAsync(8);
    const survivor = shared.data.get(CHILD_KEY) as { revision: string };
    expect(survivor).to.not.equal(
      undefined,
      "another writer's fresh generation must survive the housekeeping delete"
    );
    expect(survivor.revision).to.equal(w2.revision);

    // An ADOPTED (undecoded) baseline authorizes nothing.
    tabA.track(CHILD);
    let treeB: Node = (await tabA.restoreForListen(CHILD)).record!.node;
    treeW = treeW.updateChild(new Path(childRel.join('/')), nodeFromJSON('w3'));
    writer.serverCacheUpdated(CHILD_PATH, treeW, [childRel]);
    await writer.flushNow(CHILD);
    await flushAsync();
    treeB = treeB.updateChild(new Path(childRel.join('/')), nodeFromJSON('w3'));
    tabA.serverCacheUpdated(CHILD_PATH, treeB, [childRel]);
    await tabA.flushNow(CHILD); // CAS conflict -> adopts (rootNode null)
    tabA.untrack(CHILD); // before the deferred retry's timer fires
    await flushAsync(8);
    expect(shared.data.get(CHILD_KEY)).to.not.equal(
      undefined,
      'an adopted baseline must not authorize the housekeeping delete'
    );

    // The guard must not kill the cleanup: our own generation IS removed.
    writer.untrack(CHILD);
    await flushAsync(8);
    tabA.track(CHILD);
    let treeOwn: Node = (await tabA.restoreForListen(CHILD)).record!.node;
    treeOwn = treeOwn.updateChild(
      new Path(childRel.join('/')),
      nodeFromJSON('a-own')
    );
    tabA.serverCacheUpdated(CHILD_PATH, treeOwn, [childRel]);
    await tabA.flushNow(CHILD);
    await new Promise(resolve => setTimeout(resolve, 20));
    await flushAsync(30);
    expect(
      (shared.data.get(CHILD_KEY) as { revision: string }).revision
    ).to.not.equal(w2.revision);
    tabA.untrack(CHILD);
    await flushAsync(8);
    expect(shared.data.get(CHILD_KEY)).to.equal(
      undefined,
      "the manager's own stale shadow is still cleaned up"
    );
    writer.dispose();
    tabA.dispose();
  });

  it('re-arms the write windows when lock acquisition fails open', async () => {
    let rejectRequest: ((error: Error) => void) | null = null;
    _setWebLocksForTesting({
      request: () =>
        new Promise<void>((_resolve, reject) => {
          rejectRequest = reject;
        })
    });
    const shared = makeFakeIndexedDB();
    const manager = mkManager(shared.factory);
    manager.track(ROOT);
    const tree: Node = nodeFromJSON(makeWorkspace());
    manager.serverCacheUpdated(ROOT_PATH, tree, undefined);
    await manager.flushNow(ROOT); // skipped: request still pending
    await flushAsync();
    expect(shared.data.get(MANIFEST_KEY)).to.equal(undefined);

    rejectRequest!(new Error('lock manager failure'));
    await flushAsync(4);
    await new Promise(resolve => setTimeout(resolve, 20));
    await flushAsync(30);
    await expectSelfContainedAndEqual(shared.factory, shared.data, tree);
    manager.dispose();

    // A synchronously-throwing request() must not break track().
    _setWebLocksForTesting({
      request: () => {
        throw new Error('synchronous lock failure');
      }
    });
    const manager2 = mkManager(shared.factory);
    const ROOT2_PATH = new Path('tabs/file-system-2');
    const ROOT2 = ROOT2_PATH.toString();
    expect(() => manager2.track(ROOT2)).to.not.throw();
    manager2.serverCacheUpdated(ROOT2_PATH, tree, undefined);
    await manager2.flushNow(ROOT2);
    await flushAsync();
    expect(shared.data.get('test-repo|' + ROOT2)).to.not.equal(undefined);
    manager2.dispose();
  });
});
