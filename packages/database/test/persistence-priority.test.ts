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
 * Cache priorities: pinned roots (never evicted for pool space, own cap),
 * least-recently-OPENED eviction for the pool, and no storage for unpinned
 * roots larger than half the pool.
 */

import { expect } from 'chai';

import { setPersistenceEnabled } from '../src/api/Database';
import { onValue, QueryImpl } from '../src/api/Reference_impl';
import {
  CompoundHashBuilder,
  fixedSizeSplitStrategy,
  rebuildStableRanges
} from '../src/core/CompoundHash';
import {
  PersistenceManager,
  _setWebLocksForTesting
} from '../src/core/Persistence';
import { Repo } from '../src/core/Repo';
import { nodeFromJSON } from '../src/core/snap/nodeFromJSON';
import { SyncTree } from '../src/core/SyncTree';
import { Path } from '../src/core/util/Path';
import { EventQueue } from '../src/core/view/EventQueue';
import { QueryParams } from '../src/core/view/QueryParams';

// Single-manager write economics: pin the lock-less (CAS-only) path, as the
// main persistence suite does.
_setWebLocksForTesting(null);

const MB = 1024 * 1024;

/** In-memory IDBFactory covering the calls the manager makes. */
function makeFakeIndexedDB(): {
  factory: IDBFactory;
  data: Map<string, unknown>;
} {
  const data = new Map<string, unknown>();
  const async = (fn: () => void) => {
    void Promise.resolve().then(fn);
  };
  const makeRequest = (result: unknown) => {
    const req: {
      result: unknown;
      onsuccess: null | (() => void);
      onerror: null | (() => void);
    } = { result, onsuccess: null, onerror: null };
    async(() => req.onsuccess?.());
    return req;
  };
  const cursor = (
    keysOnly: boolean,
    range?: { includes(k: string): boolean }
  ) => {
    const entries = [...data.entries()].filter(
      ([key]) => range === undefined || range.includes(key)
    );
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
          primaryKey: key,
          value: keysOnly ? undefined : value,
          delete: () => {
            data.delete(key);
            return makeRequest(undefined);
          },
          continue: () => async(step)
        };
      } else {
        req.result = null;
      }
      req.onsuccess?.();
    };
    async(step);
    return req;
  };
  const store = {
    get: (key: string) => makeRequest(data.get(key)),
    getKey: (key: string) => makeRequest(data.has(key) ? key : undefined),
    put: (value: unknown, key: string) => {
      data.set(key, structuredClone(value));
      return makeRequest(undefined);
    },
    delete: (key: string) => {
      data.delete(key);
      return makeRequest(undefined);
    },
    openCursor: (range?: { includes(k: string): boolean }) =>
      cursor(false, range),
    openKeyCursor: (range?: { includes(k: string): boolean }) =>
      cursor(true, range)
  };
  const makeDb = () => ({
    version: 9,
    close: () => {},
    objectStoreNames: { contains: () => true },
    createObjectStore: () => store,
    transaction: () => {
      const t = {
        objectStore: () => store,
        oncomplete: null as null | (() => void),
        onabort: null,
        onerror: null
      };
      setTimeout(() => t.oncomplete?.(), 0);
      return t;
    }
  });
  const factory = {
    open: () => {
      const req: {
        result: unknown;
        onupgradeneeded: null | (() => void);
        onsuccess: null | (() => void);
        onerror: null | (() => void);
        onblocked: null | (() => void);
      } = {
        result: null,
        onupgradeneeded: null,
        onsuccess: null,
        onerror: null,
        onblocked: null
      };
      async(() => {
        req.result = makeDb();
        req.onsuccess?.();
      });
      return req;
    }
  } as unknown as IDBFactory;
  return { factory, data };
}

function flushAsync(): Promise<void> {
  let chain = Promise.resolve();
  for (let i = 0; i < 10; i++) {
    chain = chain.then(
      () => new Promise<void>(resolve => setTimeout(resolve, 0))
    );
  }
  return chain;
}

function manager(
  factory: IDBFactory,
  cacheBytes?: number,
  pinnedBytes?: number
): PersistenceManager {
  const m = new PersistenceManager(
    'test-repo',
    factory,
    true,
    8000,
    cacheBytes,
    0
  );
  m.setAuthScope(null);
  if (pinnedBytes !== undefined) {
    m.setCacheLimits({ pinnedCacheSizeBytes: pinnedBytes });
  }
  return m;
}

/** A committed generation as an older or newer writer left it. */
function install(
  data: Map<string, unknown>,
  name: string,
  fields: {
    updatedAt?: number;
    priority?: 'pinned';
    lastAccessAt?: number;
    estimatedBytes?: number;
  } = {}
): void {
  const node = nodeFromJSON({ name });
  const payloads: unknown[] = [];
  const builder = new CompoundHashBuilder(fixedSizeSplitStrategy(256 * 1024));
  builder.payloadSink = payload => payloads.push(payload);
  const stable = rebuildStableRanges(node, [], [], false, builder, 256 * 1024);
  const ranges = stable.map((range, i) => ({
    ...range,
    recordId: name + '-' + i.toString(36)
  }));
  const key = `test-repo|/${name}`;
  data.set(key, {
    formatVersion: 11,
    revision: name,
    updatedAt: fields.updatedAt ?? Date.now(),
    authScope: null,
    estimatedBytes: fields.estimatedBytes ?? MB,
    hash: '',
    ranges,
    ...(fields.priority ? { priority: fields.priority } : {}),
    ...(fields.lastAccessAt !== undefined
      ? { lastAccessAt: fields.lastAccessAt }
      : {})
  });
  let previousPost: string | null = null;
  ranges.forEach((range, i) => {
    data.set(key + '#range:' + range.recordId, {
      recordId: range.recordId,
      start: previousPost,
      end: range.post,
      tree: payloads[i]
    });
    previousPost = range.post;
  });
}

function stored(data: Map<string, unknown>, name: string): boolean {
  return data.has(`test-repo|/${name}`);
}

function manifest(
  data: Map<string, unknown>,
  name: string
): Record<string, unknown> {
  return data.get(`test-repo|/${name}`) as Record<string, unknown>;
}

function big(seed: string, megabytes: number): Record<string, string> {
  const out: Record<string, string> = {};
  for (let i = 0; i < megabytes; i++) {
    out['k' + i] = (seed + i).repeat(Math.ceil(MB / (seed.length + 1)));
  }
  return out;
}

describe('persistence cache priorities', () => {
  it('a pinned root survives a sweep from a manager that does not track it', async () => {
    const { factory, data } = makeFakeIndexedDB();
    const now = Date.now();
    // The pinned root is the OLDEST record by every measure; before
    // priorities it was the first to go (the evicted-own-workspace case).
    install(data, 'own', {
      priority: 'pinned',
      updatedAt: now - 9000,
      lastAccessAt: now - 9000
    });
    install(data, 'shared-old', { updatedAt: now - 3000 });
    install(data, 'shared-new', { updatedAt: now - 1000 });
    const m = manager(factory, 1.5 * MB);
    m.track('/shared-new');
    await m.sweepNow();
    await flushAsync();
    expect(stored(data, 'own')).to.equal(true);
    expect(stored(data, 'shared-old')).to.equal(false);
    expect(stored(data, 'shared-new')).to.equal(true);
    m.dispose();
  });

  it('pinned bytes do not count against the pool', async () => {
    const { factory, data } = makeFakeIndexedDB();
    install(data, 'own', { priority: 'pinned', estimatedBytes: 74 * MB });
    install(data, 'shared', { estimatedBytes: 38 * MB });
    const m = manager(factory, 100 * MB);
    await m.sweepNow();
    await flushAsync();
    expect(stored(data, 'own')).to.equal(true);
    expect(stored(data, 'shared')).to.equal(true);
    m.dispose();
  });

  it('evicts unpinned roots least recently opened first, not by write time', async () => {
    const { factory, data } = makeFakeIndexedDB();
    const now = Date.now();
    // Written recently (a hidden tab kept flushing it) but opened long ago.
    install(data, 'written-recently', {
      updatedAt: now - 100,
      lastAccessAt: now - 9000
    });
    // Written long ago but opened recently.
    install(data, 'opened-recently', {
      updatedAt: now - 9000,
      lastAccessAt: now - 100
    });
    const m = manager(factory, 1.5 * MB);
    await m.sweepNow();
    await flushAsync();
    expect(stored(data, 'written-recently')).to.equal(false);
    expect(stored(data, 'opened-recently')).to.equal(true);
    m.dispose();
  });

  it('old records without the new fields fall back to updatedAt and still restore', async () => {
    const { factory, data } = makeFakeIndexedDB();
    const now = Date.now();
    install(data, 'legacy-old', { updatedAt: now - 5000 });
    install(data, 'legacy-new', { updatedAt: now - 3000 });
    install(data, 'stamped', {
      updatedAt: now - 9000,
      lastAccessAt: now - 4000
    });
    const m = manager(factory, 2.5 * MB);
    await m.sweepNow();
    await flushAsync();
    // Opened order: legacy-old (5000) < stamped (4000) < legacy-new (3000).
    expect(stored(data, 'legacy-old')).to.equal(false);
    expect(stored(data, 'stamped')).to.equal(true);
    expect(stored(data, 'legacy-new')).to.equal(true);

    m.track('/legacy-new');
    const result = await m.restoreForListen('/legacy-new');
    expect(result.record?.node.val()).to.deep.equal({ name: 'legacy-new' });
    m.dispose();
  });

  it('the pinned cap evicts the least recently opened pinned root', async () => {
    const { factory, data } = makeFakeIndexedDB();
    const now = Date.now();
    install(data, 'pin-a', { priority: 'pinned', lastAccessAt: now - 3000 });
    install(data, 'pin-b', {
      priority: 'pinned',
      lastAccessAt: now - 1000,
      updatedAt: now - 9000
    });
    install(data, 'pin-c', { priority: 'pinned', lastAccessAt: now - 2000 });
    install(data, 'normal', { updatedAt: now - 99999 });
    const m = manager(factory, 10 * MB, 2.5 * MB);
    await m.sweepNow();
    await flushAsync();
    expect(stored(data, 'pin-a')).to.equal(false);
    expect(stored(data, 'pin-b')).to.equal(true);
    expect(stored(data, 'pin-c')).to.equal(true);
    // The pool had room: pinned pressure never evicts ordinary roots.
    expect(stored(data, 'normal')).to.equal(true);
    m.dispose();
  });

  it('roots tracked by the sweeping tab stay protected, pinned or not', async () => {
    const { factory, data } = makeFakeIndexedDB();
    const now = Date.now();
    install(data, 'pin-old', { priority: 'pinned', lastAccessAt: now - 9000 });
    install(data, 'pin-new', { priority: 'pinned', lastAccessAt: now - 1000 });
    const m = manager(factory, 10 * MB, 1.5 * MB);
    m.track('/pin-old');
    await m.sweepNow();
    await flushAsync();
    expect(stored(data, 'pin-old')).to.equal(true);
    expect(stored(data, 'pin-new')).to.equal(false);
    m.dispose();
  });

  it('does not store an unpinned root larger than half the pool', async () => {
    const { factory, data } = makeFakeIndexedDB();
    const m = manager(factory, 4 * MB);
    const path = new Path('visited');
    m.setPersistentPath(path.toString(), true);
    m.track(path.toString());
    m.serverCacheUpdated(path, nodeFromJSON(big('v', 3)));
    await m.flushNow(path.toString());
    await flushAsync();
    expect(
      [...data.keys()].filter(k => k.startsWith('test-repo|/visited'))
    ).to.deep.equal([]);
    m.dispose();
  });

  it('stores the same root when pinned, with its priority and access stamp', async () => {
    const { factory, data } = makeFakeIndexedDB();
    const m = manager(factory, 4 * MB);
    const path = new Path('own');
    const before = Date.now();
    m.setPersistentPath(path.toString(), true, 'pinned');
    m.track(path.toString());
    m.serverCacheUpdated(path, nodeFromJSON(big('o', 3)));
    await m.flushNow(path.toString());
    await flushAsync();
    const stamped = manifest(data, 'own');
    expect(stamped.priority).to.equal('pinned');
    expect(stamped.lastAccessAt as number).to.be.at.least(before);
    expect(stamped.estimatedBytes as number).to.be.above(2 * MB);
    m.dispose();
  });

  it('an oversized root dropped back to unpinned removes its own stored generation', async () => {
    const { factory, data } = makeFakeIndexedDB();
    const m = manager(factory, 4 * MB);
    const path = new Path('own');
    m.setPersistentPath(path.toString(), true, 'pinned');
    m.track(path.toString());
    const first = nodeFromJSON(big('o', 3));
    m.serverCacheUpdated(path, first);
    await m.flushNow(path.toString());
    await flushAsync();
    expect(stored(data, 'own')).to.equal(true);

    // The app now lists it as normal (another registration keeps it
    // selected): the next change must not keep a 3 MB unpinned record.
    m.setPersistentPath(path.toString(), true);
    m.setPersistentPath(path.toString(), false, 'pinned');
    // An ordinary incremental change: siblings keep identity, so the
    // baseline is still this manager's own generation.
    m.serverCacheUpdated(
      path,
      first.updateChild(new Path('extra'), nodeFromJSON(1)),
      [['extra']]
    );
    await m.flushNow(path.toString());
    await flushAsync();
    expect(
      [...data.keys()].filter(k => k.startsWith('test-repo|/own'))
    ).to.deep.equal([]);
    m.dispose();
  });

  it('the last pinned unsubscribe keeps the pinned policy for the final flush', async () => {
    const { factory, data } = makeFakeIndexedDB();
    const m = manager(factory, 4 * MB);
    const path = new Path('own');
    m.setPersistentPath(path.toString(), true, 'pinned');
    m.track(path.toString());
    // The initial write window is still pending when the user navigates
    // away: the final flush must store the 3 MB root as pinned.
    m.serverCacheUpdated(path, nodeFromJSON(big('o', 3)));
    m.setPersistentPath(path.toString(), false, 'pinned');
    expect(m.isPersistentPath(path.toString())).to.equal(false);
    await flushAsync();
    await flushAsync();
    expect(manifest(data, 'own')?.priority).to.equal('pinned');
    m.dispose();
  });

  it('the last pinned unsubscribe keeps a pending incremental update pinned', async () => {
    const { factory, data } = makeFakeIndexedDB();
    const m = manager(factory, 4 * MB);
    const path = new Path('own');
    m.setPersistentPath(path.toString(), true, 'pinned');
    m.track(path.toString());
    const first = nodeFromJSON(big('o', 3));
    m.serverCacheUpdated(path, first);
    await m.flushNow(path.toString());
    await flushAsync();
    const firstRevision = manifest(data, 'own').revision;
    m.serverCacheUpdated(
      path,
      first.updateChild(new Path('extra'), nodeFromJSON(1)),
      [['extra']]
    );
    m.setPersistentPath(path.toString(), false, 'pinned');
    await flushAsync();
    await flushAsync();
    const last = manifest(data, 'own');
    expect(last.revision).to.not.equal(firstRevision);
    expect(last.priority).to.equal('pinned');
    m.dispose();
  });

  it('pinning a tracked root skipped as oversized stores its snapshot without new data', async () => {
    const { factory, data } = makeFakeIndexedDB();
    const m = manager(factory, 4 * MB);
    const path = new Path('own');
    m.setPersistentPath(path.toString(), true);
    m.track(path.toString());
    m.serverCacheUpdated(path, nodeFromJSON(big('o', 3)));
    await m.flushNow(path.toString());
    await flushAsync();
    expect(stored(data, 'own')).to.equal(false);

    m.setPersistentPath(path.toString(), true, 'pinned');
    await flushAsync();
    await flushAsync();
    expect(manifest(data, 'own')?.priority).to.equal('pinned');
    m.dispose();
  });

  it('opening a root stamps lastAccessAt and priority without moving the revision', async () => {
    const { factory, data } = makeFakeIndexedDB();
    const now = Date.now();
    install(data, 'own', { updatedAt: now - 9000 });
    install(data, 'future', { lastAccessAt: now + 60000 });
    const m = manager(factory);
    m.setPersistentPath('/own', true, 'pinned');
    m.track('/own');
    m.track('/future');
    await m.touchAccess_();
    await flushAsync();
    const own = manifest(data, 'own');
    expect(own.revision).to.equal('own');
    expect(own.updatedAt).to.equal(now - 9000);
    expect(own.priority).to.equal('pinned');
    expect(own.lastAccessAt as number).to.be.at.least(now);
    // Never moved backwards.
    expect(manifest(data, 'future').lastAccessAt).to.equal(now + 60000);
    expect(manifest(data, 'future').priority).to.equal(undefined);

    // Opened again in the same session: no second write.
    const before = manifest(data, 'own').lastAccessAt;
    m.untrack('/own');
    await flushAsync();
    m.track('/own');
    await m.touchAccess_();
    await flushAsync();
    expect(manifest(data, 'own').lastAccessAt).to.equal(before);
    m.dispose();
  });

  it('a restored root still reads after an access stamp', async () => {
    const { factory, data } = makeFakeIndexedDB();
    install(data, 'own');
    const m = manager(factory);
    m.track('/own');
    await m.touchAccess_();
    await flushAsync();
    const result = await m.restoreForListen('/own');
    expect(result.record?.node.val()).to.deep.equal({ name: 'own' });
    m.dispose();
  });

  it("a flush carries forward another tab's later access stamp", async () => {
    const { factory, data } = makeFakeIndexedDB();
    const m = manager(factory);
    const path = new Path('own');
    m.track(path.toString());
    m.serverCacheUpdated(path, nodeFromJSON({ a: 1 }));
    await m.flushNow(path.toString());
    await flushAsync();
    const later = Date.now() + 60000;
    const current = manifest(data, 'own');
    data.set('test-repo|/own', { ...current, lastAccessAt: later });
    m.serverCacheUpdated(path, nodeFromJSON({ a: 2 }));
    await m.flushNow(path.toString());
    await flushAsync();
    expect(manifest(data, 'own').revision).to.not.equal(current.revision);
    expect(manifest(data, 'own').lastAccessAt).to.equal(later);
    m.dispose();
  });

  it('rebinding keeps pinned selections and the pinned cap', () => {
    const m = manager(makeFakeIndexedDB().factory, undefined, 7 * MB);
    m.setPersistentPath('/own', true, 'pinned');
    const rebound = m.rebindTo('emulator');
    expect(rebound.isPinnedPath('/own')).to.equal(true);
    expect(
      (rebound as unknown as { pinnedCacheMaxBytes_: number })
        .pinnedCacheMaxBytes_
    ).to.equal(7 * MB);
    rebound.dispose();
  });
});

describe('persistent listen priority option', () => {
  function harness() {
    const m = manager(makeFakeIndexedDB().factory);
    const syncTree = new SyncTree({
      startListening: () => [],
      stopListening: () => {}
    });
    const repo = {
      persistence_: m,
      serverSyncTree_: syncTree,
      infoSyncTree_: syncTree,
      eventQueue_: new EventQueue()
    } as unknown as Repo;
    const path = new Path('selected/root');
    const query = new QueryImpl(repo, path, new QueryParams(), false);
    return { m, path, query };
  }

  it('{ priority: "pinned" } pins the root for as long as the registration lives', () => {
    const { m, path, query } = harness();
    const normal = onValue(query, () => {}, { persistent: true });
    expect(m.isPinnedPath(path.toString())).to.equal(false);
    const pinned = onValue(query, () => {}, {
      persistent: { priority: 'pinned' }
    });
    expect(m.isPinnedPath(path.toString())).to.equal(true);
    pinned();
    expect(m.isPinnedPath(path.toString())).to.equal(false);
    expect(m.isPersistentPath(path.toString())).to.equal(true);
    normal();
    expect(m.isPersistentPath(path.toString())).to.equal(false);
    m.dispose();
  });

  it('{ priority: "normal" } and {} select a normal persistent root', () => {
    const { m, path, query } = harness();
    const a = onValue(query, () => {}, { persistent: { priority: 'normal' } });
    const b = onValue(query, () => {}, { persistent: {} });
    expect(m.isPersistentPath(path.toString())).to.equal(true);
    expect(m.isPinnedPath(path.toString())).to.equal(false);
    a();
    b();
    expect(m.isPersistentPath(path.toString())).to.equal(false);
    m.dispose();
  });

  it('setPersistenceEnabled accepts cache sizes and keeps the boolean form', () => {
    const m = manager(makeFakeIndexedDB().factory);
    const db = {
      _checkNotDeleted: () => {},
      _repoInternal: { persistence_: m }
    };
    setPersistenceEnabled(db as never, true);
    setPersistenceEnabled(db as never, {
      cacheSizeBytes: 50 * MB,
      pinnedCacheSizeBytes: 500 * MB
    });
    const limits = m as unknown as {
      cacheMaxBytes_: number;
      pinnedCacheMaxBytes_: number;
    };
    expect(limits.cacheMaxBytes_).to.equal(50 * MB);
    expect(limits.pinnedCacheMaxBytes_).to.equal(500 * MB);
    m.dispose();
  });
});
