/**
 * @license
 * Copyright 2017 Google LLC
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

import {
  assert,
  contains,
  isEmpty,
  map,
  safeGet,
  stringify
} from '@firebase/util';

import { ValueEventRegistration } from '../api/Reference_impl';

import { AppCheckTokenProvider } from './AppCheckTokenProvider';
import { AuthTokenProvider } from './AuthTokenProvider';
import { markDirtyRanges, StableRange } from './CompoundHash';
import {
  PERSISTENCE_RESTORE_TIMEOUT_MS,
  PersistenceManager
} from './Persistence';
import { emitPersistenceTrace } from './PersistenceTrace';
import { PersistentConnection } from './PersistentConnection';
import { ReadonlyRestClient } from './ReadonlyRestClient';
import { RepoInfo } from './RepoInfo';
import { ListenWireResult, ServerActions } from './ServerActions';
import {
  ListenHashFn,
  PendingListenHashStore,
  SeedCompoundHash,
  stampSeedHashes
} from './ServerCacheSeed';
import {
  assembleChildrenNode,
  chargeSlice,
  decodeFullRootSliced,
  decodeNodeSliced,
  IngestCancelledError,
  nodesEqualSliced,
  sliceableAsChildren
} from './SlicedNodeDecode';
import { ChildrenNode } from './snap/ChildrenNode';
import { PRIORITY_INDEX } from './snap/indexes/PriorityIndex';
import { NamedNode, Node } from './snap/Node';
import { nodeFromJSON } from './snap/nodeFromJSON';
import { RangeMerge } from './snap/RangeMerge';
import { SnapshotHolder } from './SnapshotHolder';
import {
  newSparseSnapshotTree,
  SparseSnapshotTree,
  sparseSnapshotTreeForEachTree,
  sparseSnapshotTreeForget,
  sparseSnapshotTreeRemember
} from './SparseSnapshotTree';
import { StatsCollection } from './stats/StatsCollection';
import { StatsListener } from './stats/StatsListener';
import {
  statsManagerGetCollection,
  statsManagerGetOrCreateReporter
} from './stats/StatsManager';
import { StatsReporter, statsReporterIncludeStat } from './stats/StatsReporter';
import { syncPointViewForQuery } from './SyncPoint';
import {
  SyncTree,
  syncTreeAckUserWrite,
  syncTreeAddEventRegistration,
  syncTreeApplyServerMerge,
  syncTreeApplyServerOverwrite,
  syncTreeApplyServerRangeMerges,
  syncTreeApplyTaggedQueryMerge,
  syncTreeApplyTaggedQueryOverwrite,
  syncTreeApplyTaggedRangeMerges,
  syncTreeApplyUserMerge,
  syncTreeApplyUserOverwrite,
  syncTreeCalcCompleteEventCache,
  syncTreeGetCompleteServerCache,
  syncTreeGetDescendantServerCacheStates,
  syncTreeGetRangeMergeBase,
  syncTreeGetServerValue,
  syncTreeRemoveEventRegistration,
  syncTreeTagForQuery
} from './SyncTree';
import { Indexable } from './util/misc';
import {
  newEmptyPath,
  newRelativePath,
  Path,
  pathChild,
  pathContains,
  pathEquals,
  pathGetFront,
  pathPopFront,
  pathSlice
} from './util/Path';
import {
  generateWithValues,
  resolveDeferredValueSnapshot,
  resolveDeferredValueTree
} from './util/ServerValues';
import {
  Tree,
  treeForEachAncestor,
  treeForEachChild,
  treeForEachDescendant,
  treeGetPath,
  treeGetValue,
  treeHasChildren,
  treeSetValue,
  treeSubTree
} from './util/Tree';
import {
  beingCrawled,
  each,
  exceptionGuard,
  log,
  LUIDGenerator,
  warn
} from './util/util';
import { isValidPriority, validateFirebaseData } from './util/validation';
import { yieldMacrotask } from './util/yieldMacrotask';
import { Event } from './view/Event';
import {
  EventQueue,
  eventQueueQueueEvents,
  eventQueueRaiseEventsAtPath,
  eventQueueRaiseEventsForChangedPath
} from './view/EventQueue';
import { EventRegistration, QueryContext } from './view/EventRegistration';
import { View, viewGetServerCache } from './view/View';
import {
  writeTreeChildWrites,
  writeTreeRefCalcCompleteEventCache
} from './WriteTree';

const INTERRUPT_REASON = 'repo_interrupt';

/**
 * If a transaction does not succeed after 25 retries, we abort it. Among other
 * things this ensure that if there's ever a bug causing a mismatch between
 * client / server hashes for some data, we won't retry indefinitely.
 */
const MAX_TRANSACTION_RETRIES = 25;

const enum TransactionStatus {
  // We've run the transaction and updated transactionResultData_ with the result, but it isn't currently sent to the
  // server. A transaction will go from RUN -> SENT -> RUN if it comes back from the server as rejected due to
  // mismatched hash.
  RUN,

  // We've run the transaction and sent it to the server and it's currently outstanding (hasn't come back as accepted
  // or rejected yet).
  SENT,

  // Temporary state used to mark completed transactions (whether successful or aborted).  The transaction will be
  // removed when we get a chance to prune completed ones.
  COMPLETED,

  // Used when an already-sent transaction needs to be aborted (e.g. due to a conflicting set() call that was made).
  // If it comes back as unsuccessful, we'll abort it.
  SENT_NEEDS_ABORT,

  // Temporary state used to mark transactions that need to be aborted.
  NEEDS_ABORT
}

interface Transaction {
  path: Path;
  update: (a: unknown) => unknown;
  onComplete: (
    error: Error | null,
    committed: boolean,
    node: Node | null
  ) => void;
  status: TransactionStatus;
  order: number;
  applyLocally: boolean;
  retryCount: number;
  unwatcher: () => void;
  abortReason: string | null;
  currentWriteId: number;
  currentInputSnapshot: Node | null;
  currentOutputSnapshotRaw: Node | null;
  currentOutputSnapshotResolved: Node | null;
}

/**
 * A connection to a single data repository.
 */
interface PendingSeedRestore {
  cancelled: boolean;
  authScopeUnsubscribe?: () => void;
  authScopeTimer?: ReturnType<typeof setTimeout>;
  /**
   * Tears down whatever this pending restore has already put on the wire /
   * buffered, then re-enters repoStartServerListen for the SAME subscription
   * without persistence. Installed by repoStartServerListen; called by the
   * bulk cancel (an account switch) so no live registration is left silent
   * behind a cancelled token — the restore is moot under the new identity,
   * but the listen itself must still reach the server.
   */
  reattachCold?: () => void;
}

/**
 * One wire-ordered operation deferred behind an ingest/boot gate. Data,
 * range merges, and listen completions are the server stream itself; a
 * disconnect carries its own registration tree, FROZEN at the moment the
 * connection dropped (repoOnConnectStatus snapshots and resets the live
 * repo.onDisconnect_ in one motion, so acks and registrations landing on
 * the next connection can never rewrite an earlier disconnect's run).
 */
/**
 * Wire size (bytes of websocket frames for the message) above which an
 * untagged, non-merge, children-shaped data push is ingested through the
 * sliced pump even when its path is NOT a registered persistent root. Path
 * registration tracks the app's DECLARED long-lived roots, but the freeze
 * class is a property of PAYLOAD SIZE: giant pushes also arrive for
 * unregistered listens (a component's own listener on a large node, a
 * re-listen racing a remount's deregistration, repos without persistence).
 * Below the threshold the synchronous path is faster than a pump cycle.
 * @internal
 */
export const _INGEST_WIRE_BYTES_THRESHOLD = 1024 * 1024;

type DeferredWireOp =
  | {
      kind: 'data';
      pathString: string;
      data: unknown;
      isMerge: boolean;
      tag: number | null;
      /** Wire bytes of the message that carried this push (0 if unknown). */
      wireBytes: number;
      /** The queue generation this account-bound op was received under. */
      generation: number;
    }
  | {
      kind: 'rm';
      pathString: string;
      ranges: Array<{ s?: string; e?: string; m: unknown }>;
      tag: number | null;
      /** Wire bytes of the message that carried this merge (0 if unknown). */
      wireBytes: number;
      generation: number;
    }
  | {
      kind: 'complete';
      apply: () => void;
      generation: number;
    }
  | {
      /** Repo-global (no generation): fires regardless of account changes. */
      kind: 'disconnect';
      tree: SparseSnapshotTree;
    };

/**
 * THE ordering primitive for asynchronous ingestion: one repo-level FIFO of
 * wire-ordered operations, drained by a single driver, one operation at a
 * time, yielding between them. The wire is one totally ordered stream;
 * keeping the deferred portion in ONE queue makes global order STRUCTURAL —
 * an operation runs after everything enqueued before it and nothing after
 * it, across roots and across kinds (data, range merges, completions,
 * disconnect runs), with no cross-queue coordination to get wrong. (The
 * per-root form of this queue needed refcounted markers and barriers to
 * approximate exactly this property, and grew a bug per review round —
 * a queue per root reconstructs badly what one queue gives for free.)
 *
 * `gates` records which subtrees are ingest-gated (a manifest-first boot
 * window or a sliced full-root ingest in flight) and is ROUTING METADATA
 * ONLY — it decides whether a fresh wire callback defers or applies
 * directly, never ordering. `generation` invalidates the in-flight sliced
 * ingest continuation (NOT the queue) on account switch / persistence
 * toggle / dispose: the superseded payload's decode stands down, while the
 * queued stream — including disconnect runs, which are repo-global, not
 * account data — still drains in order.
 */
interface IngestQueue {
  ops: DeferredWireOp[];
  /**
   * Paths whose subtrees defer fresh wire ops into `ops`, each mapped to an
   * identity token owned by the installer. The token makes lift/supersede
   * observable to the in-flight ingest (its isCurrent compares identity):
   * a stop-listen lifts the gate and the decode stands down; a successor
   * ingest REPLACES the token and the predecessor stands down likewise.
   */
  gates: Map<string, object>;
  /** True while the single drain driver is running. */
  draining: boolean;
  /** Bumped to cancel the in-flight sliced decode + its queued payloads. */
  generation: number;
}

/** @internal */
export function newIngestQueue(): IngestQueue {
  return { ops: [], gates: new Map(), draining: false, generation: 0 };
}

/**
 * Whether the repo's DEFERRED WIRE STREAM is active: an ingest gate is
 * installed (a boot window's base or a sliced full-root push is still
 * applying) or operations are already queued behind one. While active,
 * EVERY fresh wire-ordered operation defers — on any root, gated or not.
 * The wire is one totally ordered stream: an operation arriving now comes
 * AFTER whatever the gate is still applying (and after everything queued),
 * so applying it immediately would invert observable cross-root write
 * order (legacy applied pushes synchronously in exact wire order) — and an
 * eligible full push for a second root would start a CONCURRENT ingest,
 * with the two applies landing in completion order. Deliberately
 * PATH-INDEPENDENT: per-path reasoning here is what repeatedly reopened
 * cross-root ordering holes. The one legitimately path-scoped question —
 * "will MY subtree's pending base clobber this fresh value?" — belongs to
 * request-response get() alone (repoIngestGateFor at repoGetValue).
 */
function repoDeferredStreamActive(repo: Repo): boolean {
  return repo.ingestQueue_.ops.length > 0 || repo.ingestQueue_.gates.size > 0;
}

/**
 * The ingest gate covering `pathString`, if any: operations at or under a
 * gated root are deferred to the repo's ordered queue until the gate lifts
 * (its cached base / sliced push is in SyncTree).
 */
function repoIngestGateFor(repo: Repo, pathString: string): string | null {
  if (repo.ingestQueue_.gates.size === 0) {
    return null;
  }
  for (const root of repo.ingestQueue_.gates.keys()) {
    if (
      pathString === root ||
      root === '/' ||
      (pathString.length > root.length && pathString.startsWith(root + '/'))
    ) {
      return root;
    }
  }
  return null;
}

/** How a persistent default listen started. @public */
export type ListenOutcomeMode = 'restored' | 'cold' | 'fallback';
/** Why a restore fell back cold. @public */
export type ListenOutcomeReason =
  | 'missing'
  | 'expired'
  | 'auth'
  | 'auth-timeout'
  | 'partial-descendants'
  | 'corrupt'
  | 'timeout';

/**
 * Restore/certification state of one persistent default listen.
 * @public
 */
export interface ListenOutcome {
  mode: ListenOutcomeMode;
  certified: boolean;
  bytes: number;
  reason?: ListenOutcomeReason;
}

interface ListenOutcomeState {
  outcome: ListenOutcome | null;
}

interface UnconfirmedRestore {
  path: Path;
  /** Subtrees strictly under the root the server has since spoken for. */
  confirmedUnder: Path[];
  /**
   * Filtered windows on the root's line the server has answered exactly:
   * per registered view, the server-cache node holding its answer (after
   * its tagged listen's `ok`, a tagged overwrite of the whole window such
   * as a get()'s own answer, or a tagged word into a window already
   * certified). Both identities. The node, because SyncTree rebuilds a
   * view's window from its ancestors' bytes (a range fold over the restored
   * root, a replacement view seeded from a filtered ancestor) and the
   * rebuilt node is not the answered one; nodes are immutable. The view,
   * because views at one path seeded from the same bytes share a node, and
   * one query's hash match says nothing about another query's window.
   * Weak: the entry certifies, it does not keep.
   */
  certifiedWindows: WeakMap<View, Node>;
}

/** The registered view that would answer `query`, if there is one. */
function repoRegisteredView(repo: Repo, query: QueryContext): View | null {
  const syncPoint = repo.serverSyncTree_.syncPointTree_.get(query._path);
  return (syncPoint && syncPointViewForQuery(syncPoint, query)) || null;
}

/**
 * The view a tag's listen serves, with its path, while the query is still
 * registered (SyncTree retires the tag with the view, so a word for a
 * retired tag finds nothing — as SyncTree itself drops it).
 */
function repoViewForTag(
  repo: Repo,
  tag: number
): { view: View; path: Path } | null {
  // SyncTree's query key is `<path>$<queryId>`.
  const queryKey = repo.serverSyncTree_.tagToQueryMap.get(tag);
  if (queryKey === undefined) {
    return null;
  }
  const split = queryKey.indexOf('$');
  const path = new Path(queryKey.substring(0, split));
  const syncPoint = repo.serverSyncTree_.syncPointTree_.get(path);
  const view = syncPoint && syncPoint.views.get(queryKey.substring(split + 1));
  return view ? { view, path } : null;
}

function repoCancelPendingSeedRestore(pending: PendingSeedRestore): void {
  pending.cancelled = true;
  pending.authScopeUnsubscribe?.();
  if (pending.authScopeTimer !== undefined) {
    clearTimeout(pending.authScopeTimer);
  }
}

export class Repo {
  /** Key for uniquely identifying this repo, used in RepoManager */
  readonly key: string;

  dataUpdateCount = 0;
  infoSyncTree_: SyncTree;
  serverSyncTree_: SyncTree;

  stats_: StatsCollection;
  statsListener_: StatsListener | null = null;
  eventQueue_ = new EventQueue();
  nextWriteId_ = 1;
  server_: ServerActions;
  statsReporter_: StatsReporter;
  infoData_: SnapshotHolder;
  interceptServerDataCallback_: ((a: string, b: unknown) => void) | null = null;

  /** A list of data pieces and paths to be set when this client disconnects. */
  onDisconnect_: SparseSnapshotTree = newSparseSnapshotTree();

  /** Stores queues of outstanding transactions for Firebase locations. */
  transactionQueueTree_ = new Tree<Transaction[]>();

  // TODO: This should be @private but it's used by test_access.js and internal.js
  persistentConnection_: PersistentConnection | null = null;

  /**
   * Server-cache persistence (see core/Persistence.ts); null unless the app
   * enabled it before this Repo's first listen.
   */
  persistence_: PersistenceManager | null = null;

  /**
   * The application-provided identity scope currently bound to persistence.
   * `undefined` means Auth has not resolved yet; null means signed out.
   */
  persistenceAuthScope_: string | null | undefined = undefined;
  persistenceAuthScopeListeners_ = new Set<() => void>();

  /**
   * Listens held back while their persisted root restores, keyed by path.
   * stopListening flips the token so a listen whose last registration was
   * removed mid-restore is never sent (see repoStartServerListen).
   */
  pendingSeedRestores_ = new Map<string, PendingSeedRestore>();

  /** Manifest-first hashes scoped to this Repo, never process-global. */
  pendingListenHashes_ = new PendingListenHashStore();

  /**
   * The repo-level ordered ingest queue (see IngestQueue): wire operations
   * deferred behind a manifest-first boot window or an in-flight sliced
   * ingest, in exact arrival order across roots and kinds, plus the gate
   * set and the continuation generation.
   */
  ingestQueue_ = newIngestQueue();

  /** Current wire-listen identities; a stop retires stale completions. */
  listenOutcomes_ = new Map<string, ListenOutcomeState>();
  /** Application observers outlive wire-listen shadowing and replacement. */
  listenOutcomeSubscribers_ = new Map<
    string,
    Set<(outcome: ListenOutcome) => void>
  >();

  /**
   * Restored roots the server has not spoken for yet, keyed by path: the
   * persisted tree is installed as the root's server cache the moment it is
   * read (repoStartServerListen), and stays there as the SyncTree's complete
   * value until the server speaks for a subtree containing it — an untagged
   * overwrite, or the `ok` of a current default listen, at or above the root
   * (repoConfirmRestoresUnder). Until then a get() on the root's line reads
   * the server (repoGetValue). The entry follows the complete cache at the
   * root: nothing else retires it — not a range merge (server ranges folded
   * over the restored base), not a descendant push, not stopping the
   * listen — and once the cache is gone the next server word under the root
   * passes the entry to the views that keep the bytes. A stale entry can
   * only send a get() to the server, never serve one.
   *
   * Each entry carries what the server has since spoken for on its line
   * without retiring it: subtrees strictly under the root, and filtered
   * views answered exactly. A get() covered by either holds none of that
   * root's restored bytes and keeps its cached answer while the rest waits.
   * They are the entry's, not the path's — a new restore at the same root is
   * a new entry with none, and a survivor an entry passes to starts with none.
   */
  unconfirmedRestores_ = new Map<string, UnconfirmedRestore>();

  constructor(
    public repoInfo_: RepoInfo,
    public forceRestClient_: boolean,
    public authTokenProvider_: AuthTokenProvider,
    public appCheckProvider_: AppCheckTokenProvider
  ) {
    // This key is intentionally not updated if RepoInfo is later changed or replaced
    this.key = this.repoInfo_.toString();
  }

  /**
   * @returns The URL corresponding to the root of this Firebase.
   */
  toString(): string {
    return (
      (this.repoInfo_.secure ? 'https://' : 'http://') + this.repoInfo_.host
    );
  }
}

export function repoStart(
  repo: Repo,
  appId: string,
  authOverride?: object
): void {
  repo.stats_ = statsManagerGetCollection(repo.repoInfo_);

  if (repo.forceRestClient_ || beingCrawled()) {
    repo.server_ = new ReadonlyRestClient(
      repo.repoInfo_,
      (
        pathString: string,
        data: unknown,
        isMerge: boolean,
        tag: number | null
      ) => {
        repoOnDataUpdate(repo, pathString, data, isMerge, tag);
      },
      repo.authTokenProvider_,
      repo.appCheckProvider_
    );

    // Minor hack: Fire onConnect immediately, since there's no actual connection.
    setTimeout(() => repoOnConnectStatus(repo, /* connectStatus= */ true), 0);
  } else {
    // Validate authOverride
    if (typeof authOverride !== 'undefined' && authOverride !== null) {
      if (typeof authOverride !== 'object') {
        throw new Error(
          'Only objects are supported for option databaseAuthVariableOverride'
        );
      }
      try {
        stringify(authOverride);
      } catch (e) {
        throw new Error('Invalid authOverride provided: ' + e);
      }
    }

    repo.persistentConnection_ = new PersistentConnection(
      repo.repoInfo_,
      appId,
      (
        pathString: string,
        data: unknown,
        isMerge: boolean,
        tag: number | null,
        wireBytes?: number
      ) => {
        repoOnDataUpdate(repo, pathString, data, isMerge, tag, wireBytes ?? 0);
      },
      (connectStatus: boolean) => {
        repoOnConnectStatus(repo, connectStatus);
      },
      (updates: object) => {
        repoOnServerInfoUpdate(repo, updates);
      },
      repo.authTokenProvider_,
      repo.appCheckProvider_,
      authOverride,
      (
        pathString: string,
        ranges: Array<{ s?: string; e?: string; m: unknown }>,
        tag: number | null,
        wireBytes?: number
      ) => {
        repoOnRangeMergeUpdate(repo, pathString, ranges, tag, wireBytes ?? 0);
      }
    );

    repo.server_ = repo.persistentConnection_;
  }

  repo.authTokenProvider_.addTokenChangeListener(token => {
    repo.server_.refreshAuthToken(token);
  });

  repo.appCheckProvider_.addTokenChangeListener(result => {
    repo.server_.refreshAppCheckToken(result.token);
  });

  // In the case of multiple Repos for the same repoInfo (i.e. there are multiple Firebase.Contexts being used),
  // we only want to create one StatsReporter.  As such, we'll report stats over the first Repo created.
  repo.statsReporter_ = statsManagerGetOrCreateReporter(
    repo.repoInfo_,
    () => new StatsReporter(repo.stats_, repo.server_)
  );

  // Used for .info.
  repo.infoData_ = new SnapshotHolder();
  repo.infoSyncTree_ = new SyncTree({
    startListening: (query, tag, currentHashFn, onComplete) => {
      let infoEvents: Event[] = [];
      const node = repo.infoData_.getNode(query._path);
      // This is possibly a hack, but we have different semantics for .info endpoints. We don't raise null events
      // on initial data...
      if (!node.isEmpty()) {
        infoEvents = syncTreeApplyServerOverwrite(
          repo.infoSyncTree_,
          query._path,
          node
        );
        setTimeout(() => {
          onComplete('ok');
        }, 0);
      }
      return infoEvents;
    },
    stopListening: () => {}
  });
  repoUpdateInfo(repo, 'connected', false);

  repo.serverSyncTree_ = new SyncTree({
    startListening: (query, tag, currentHashFn, onComplete) => {
      repoStartServerListen(repo, query, tag, currentHashFn, onComplete);
      // No synchronous events for network-backed sync trees
      return [];
    },
    stopListening: (query, tag) => {
      repoStopServerListen(repo, query, tag);
    },
    getPendingListenHashes: pathString =>
      repo.pendingListenHashes_.get(pathString),
    getRelistenCompoundHash: (pathString, serverCache) =>
      repo.persistence_?.relistenCompoundHash(pathString, serverCache)
  });
}

/**
 * @returns The time in milliseconds, taking the server offset into account if we have one.
 */
export function repoServerTime(repo: Repo): number {
  const offsetNode = repo.infoData_.getNode(new Path('.info/serverTimeOffset'));
  const offset = (offsetNode.val() as number) || 0;
  return new Date().getTime() + offset;
}

/**
 * Generate ServerValues using some variables from the repo object.
 */
export function repoGenerateServerValues(repo: Repo): Indexable {
  return generateWithValues({
    timestamp: repoServerTime(repo)
  });
}

/**
 * Called by realtime when we get new messages from the server.
 */
/** Test seam: lifts one ingest gate exactly as stop-listen does. @internal */
export function repoLiftIngestGateForTest(
  repo: Repo,
  pathString: string
): void {
  repoLiftIngestGate(repo, pathString);
}

/** Test seam: drives a connection-status flip exactly as the connection would. @internal */
export function repoOnConnectStatusForTest(
  repo: Repo,
  connectStatus: boolean
): void {
  repoOnConnectStatus(repo, connectStatus);
}

/** Test seam: drives a server data push exactly as the connection would. @internal */
export function repoOnDataUpdateForTest(
  repo: Repo,
  pathString: string,
  data: unknown,
  isMerge: boolean,
  tag: number | null,
  wireBytes = 0
): void {
  repoOnDataUpdate(repo, pathString, data, isMerge, tag, wireBytes);
}

/** Test seam: drives a server range merge exactly as the connection would. @internal */
export function repoOnRangeMergeUpdateForTest(
  repo: Repo,
  pathString: string,
  ranges: Array<{ s?: string; e?: string; m: unknown }>,
  tag: number | null,
  wireBytes = 0
): void {
  repoOnRangeMergeUpdate(repo, pathString, ranges, tag, wireBytes);
}

function repoOnDataUpdate(
  repo: Repo,
  pathString: string,
  data: unknown,
  isMerge: boolean,
  tag: number | null,
  wireBytes = 0
): void {
  // For testing.
  repo.dataUpdateCount++;
  // The wire delivers paths in server form ('users/alice', '' for root);
  // every internal path-string key — persistence roots (setPersistentPath),
  // ingest gates, queued ops, get()'s gate lookup — is Path.toString()
  // canonical form ('/users/alice', '/'). Canonicalize once at the wire
  // boundary so repoIngestEligible, gate coverage, and the drain's re-entry
  // all compare within one form. Idempotent for already-canonical callers.
  pathString = new Path(pathString).toString();
  const traceWire = (decision: 'sync' | 'queued' | 'sliced') =>
    emitPersistenceTrace({
      type: 'wire-message',
      path: pathString,
      kind: isMerge ? 'merge' : 'data',
      wireBytes,
      tagged: tag != null,
      decision
    });
  if (repoDeferredStreamActive(repo)) {
    // A gate covers this path, or the ordered queue already holds earlier
    // wire operations: defer. The drain applies it after everything queued
    // before it, across all roots and kinds.
    traceWire('queued');
    repo.ingestQueue_.ops.push({
      kind: 'data',
      pathString,
      data,
      isMerge,
      tag,
      wireBytes,
      generation: repo.ingestQueue_.generation
    });
    // No gate may be holding the stream (queue-only deferral): make sure
    // the driver is running so the op cannot strand.
    if (repo.ingestQueue_.gates.size === 0) {
      repoDrainIngestQueue(repo);
    }
    return;
  }
  if (repoIngestEligible(repo, pathString, data, isMerge, tag, wireBytes)) {
    // Full-root push at a persistent root: gate the subtree, decode in
    // yielded slices, apply atomically (see repoIngestFullRootPush), then
    // drain whatever the wire delivered meanwhile — in order.
    traceWire('sliced');
    void repoRunSlicedIngest(repo, pathString, data as Record<string, unknown>);
    return;
  }
  traceWire('sync');
  repoApplyDataUpdate(repo, pathString, data, isMerge, tag);
}

/**
 * The server spoke for the whole subtree at `path`. Two doors say so — an
 * untagged overwrite (the server sent the subtree), and the `ok` of the
 * path's current default listen (the server matched the hash of the raw
 * cache the listen carried; a restore under it can only have landed before
 * that listen existed, since a default view shadows every descendant
 * listen, so the hash covered it). Every entry at or under `path` is
 * confirmed.
 *
 * An entry above `path` is not — unless its root's complete cache is gone.
 * SyncTree drops a view whose registrations are removed, covered or not,
 * and one whose listen the server cancelled, without stopping anything on
 * the wire; the restored bytes then live on only in the descendant default
 * views it kept and restarted listens for (the shallowest complete view per
 * branch; deeper ones are covered by it). The entry passes to those views,
 * minus any this word already covers, and each is answered by its own
 * listen. Until that first word the entry stays where it was, which only
 * sends a get() on its line to the server.
 */
function repoConfirmRestoresUnder(repo: Repo, path: Path): void {
  for (const [rootString, entry] of [...repo.unconfirmedRestores_]) {
    const rootPath = entry.path;
    if (pathContains(path, rootPath)) {
      repo.unconfirmedRestores_.delete(rootString);
    } else if (!pathContains(rootPath, path)) {
      continue;
    } else if (
      syncTreeGetCompleteServerCache(repo.serverSyncTree_, rootPath) !== null
    ) {
      // Spoken for under a root that still holds restored bytes elsewhere.
      entry.confirmedUnder.push(path);
    } else {
      repo.unconfirmedRestores_.delete(rootString);
      for (const survivor of repoSurvivingDefaultViews(repo, rootPath)) {
        if (!pathContains(path, survivor)) {
          repoTrackUnconfirmedRestore(repo, survivor);
        }
      }
    }
  }
}

function repoTrackUnconfirmedRestore(repo: Repo, path: Path): void {
  repo.unconfirmedRestores_.set(path.toString(), {
    path,
    confirmedUnder: [],
    certifiedWindows: new WeakMap()
  });
}

/**
 * A tagged word about `view`'s window at `path`, which held `before` and
 * now holds `after`: `complete` when the word was the whole window (the
 * listen's `ok`, whose hash the server matched; an overwrite at the query's
 * own path), in which case `after` is server truth outright. A partial word
 * (a merge, an overwrite below the query path) leaves restored bytes where
 * it did not write, so its result is server truth only if the window
 * already was. Per entry: a window certified against one root's bytes says
 * nothing about another entry's.
 */
function repoCertifyWindow(
  repo: Repo,
  path: Path,
  view: View,
  before: Node | null,
  after: Node | null,
  complete: boolean
): void {
  if (after === null) {
    return;
  }
  for (const entry of repo.unconfirmedRestores_.values()) {
    if (!pathContains(entry.path, path) && !pathContains(path, entry.path)) {
      continue;
    }
    if (
      complete ||
      (before !== null && entry.certifiedWindows.get(view) === before)
    ) {
      entry.certifiedWindows.set(view, after);
    }
  }
}

/**
 * Applies a tagged server word (a listen's data, a get()'s answer) and
 * certifies the window it wrote. The tag names the view (every filtered
 * query has one, listening or covered); for a retired tag SyncTree
 * installs nothing, and nothing is certified. A tagged range merge folds
 * restored bytes into the window and does not come through here; its
 * result is read from the server.
 */
function repoApplyTaggedWord(
  repo: Repo,
  path: Path,
  tag: number | null,
  isMerge: boolean,
  apply: () => Event[]
): Event[] {
  const tagged = tag == null ? null : repoViewForTag(repo, tag);
  const before = tagged && viewGetServerCache(tagged.view);
  const events = apply();
  if (tagged) {
    repoCertifyWindow(
      repo,
      tagged.path,
      tagged.view,
      before,
      viewGetServerCache(tagged.view),
      !isMerge && pathEquals(path, tagged.path)
    );
  }
  return events;
}

/** The shallowest complete default view on each branch under `rootPath`. */
function repoSurvivingDefaultViews(repo: Repo, rootPath: Path): Path[] {
  const frontier: Path[] = [];
  // Shallowest first; `complete` is non-null only for a default view (see
  // viewGetCompleteServerCache).
  for (const state of syncTreeGetDescendantServerCacheStates(
    repo.serverSyncTree_,
    rootPath
  )) {
    if (
      state.complete !== null &&
      !frontier.some(covering => pathContains(covering, state.path))
    ) {
      frontier.push(state.path);
    }
  }
  return frontier.map(relative => pathChild(rootPath, relative));
}

/**
 * Applies an untagged server overwrite and confirms what it covers. The
 * restore door (repoStartServerListen) and the range-merge fold
 * (repoIngestRangeMerge) also overwrite, but with bytes the server has not
 * confirmed; they call syncTreeApplyServerOverwrite directly.
 */
function repoApplyConfirmedServerOverwrite(
  repo: Repo,
  path: Path,
  node: Node
): Event[] {
  const events = syncTreeApplyServerOverwrite(repo.serverSyncTree_, path, node);
  repoConfirmRestoresUnder(repo, path);
  return events;
}

/**
 * The synchronous data-push application (the pre-ingest-pump body of
 * repoOnDataUpdate): decode, apply to SyncTree, rerun transactions, raise
 * events, write through to persistence. Bounded payloads only — full-root
 * pushes at persistent roots divert to the sliced ingest pump above.
 */
function repoApplyDataUpdate(
  repo: Repo,
  pathString: string,
  data: unknown,
  isMerge: boolean,
  tag: number | null
): void {
  const path = new Path(pathString);
  data = repo.interceptServerDataCallback_
    ? repo.interceptServerDataCallback_(pathString, data)
    : data;
  let events = [];
  if (tag) {
    events = repoApplyTaggedWord(repo, path, tag, isMerge, () => {
      if (isMerge) {
        const taggedChildren = map(
          data as { [k: string]: unknown },
          (raw: unknown) => nodeFromJSON(raw)
        );
        return syncTreeApplyTaggedQueryMerge(
          repo.serverSyncTree_,
          path,
          taggedChildren,
          tag
        );
      }
      return syncTreeApplyTaggedQueryOverwrite(
        repo.serverSyncTree_,
        path,
        nodeFromJSON(data),
        tag
      );
    });
  } else if (isMerge) {
    const changedChildren = map(
      data as { [k: string]: unknown },
      (raw: unknown) => nodeFromJSON(raw)
    );
    events = syncTreeApplyServerMerge(
      repo.serverSyncTree_,
      path,
      changedChildren
    );
    // Each child of an untagged merge is the server's complete word on the
    // subtree at its (possibly nested) relative path.
    each(changedChildren, (relativePath: string) => {
      repoConfirmRestoresUnder(repo, pathChild(path, new Path(relativePath)));
    });
  } else {
    const snap = nodeFromJSON(data);
    events = repoApplyConfirmedServerOverwrite(repo, path, snap);
  }
  let affectedPath = path;
  if (events.length > 0) {
    // Since we have a listener outstanding for each transaction, receiving any events
    // is a proxy for some change having occurred.
    affectedPath = repoRerunTransactions(repo, path);
  }
  eventQueueRaiseEventsForChangedPath(repo.eventQueue_, affectedPath, events);
  if (tag == null) {
    // Overwrite and merge both change only subtrees under `path`.
    repoPersistAfterServerUpdate(repo, path, 'at-path');
  }
}

/**
 * Whether a data push takes the sliced ingest pump: an untagged full
 * overwrite, at EXACTLY a persistence-registered root (the only place a
 * whole-workspace payload arrives), whose body is a plain children object
 * (see sliceableAsChildren). Everything else — descendant pushes, merges,
 * tagged query data, leaf/priority/array roots — is bounded or rare enough
 * for the ordinary synchronous path.
 */
function repoIngestEligible(
  repo: Repo,
  pathString: string,
  data: unknown,
  isMerge: boolean,
  tag: number | null,
  wireBytes = 0
): boolean {
  if (
    tag != null ||
    isMerge ||
    repo.interceptServerDataCallback_ !== null ||
    !sliceableAsChildren(data)
  ) {
    return false;
  }
  // Registered persistent roots always take the pump: their pushes are the
  // declared long-lived subtrees (workspace fallbacks, cold boots).
  if (
    repo.persistence_ !== null &&
    repo.persistence_.isPersistentPath(pathString)
  ) {
    return true;
  }
  // Size-based catch-all: a giant push freezes the main thread no matter
  // which listen it answers — a component's own listener on a large node, a
  // re-listen racing a remount's transient deregistration, a repo without
  // persistence. The pump needs only the SyncTree (write-through already
  // no-ops for untracked paths), so slice by payload size, not by path
  // registration. wireBytes is the message's frame bytes — 0 when the
  // transport didn't report (long-poll), which keeps the synchronous path.
  return wireBytes >= _INGEST_WIRE_BYTES_THRESHOLD;
}

/**
 * A range merge takes the sliced pump when it is untagged and its message
 * was giant. Unlike a data push there is no payload-shape gate: the merge
 * applies against the path's existing view, and the sliced body handles
 * every range shape the synchronous path does. Tagged merges (filtered
 * query views) keep the synchronous path — same as tagged data pushes.
 * Size is the ONLY trigger: small merges are the steady-state hot path
 * (certification deltas) where a pump cycle would cost more than it saves.
 */
function repoRangeMergeIngestEligible(
  repo: Repo,
  tag: number | null,
  wireBytes: number
): boolean {
  return (
    tag == null &&
    repo.interceptServerDataCallback_ === null &&
    wireBytes >= _INGEST_WIRE_BYTES_THRESHOLD
  );
}

/**
 * Runs one sliced full-root ingest under a gate on the repo's ordered
 * queue, then drains the queue. The GATE defers fresh wire callbacks for
 * this subtree into the queue (ordering is the queue's own FIFO, not the
 * gate's); the GENERATION check stands the decode down when an account
 * switch / persistence toggle / dispose supersedes it mid-flight. Never
 * rejects; the finally lifts the gate and hands off to the drain driver,
 * so a gate can never outlive its ingest.
 */
async function repoRunSlicedIngest(
  repo: Repo,
  pathString: string,
  data: Record<string, unknown>
): Promise<void> {
  const queue = repo.ingestQueue_;
  const gate = { pathString } as const;
  queue.gates.set(pathString, gate);
  const generation = queue.generation;
  const authGeneration = repo.persistence_?.authGeneration();
  // Current while: no account switch / persistence toggle / dispose
  // (generation), AND this ingest still owns its gate. A lifted or replaced
  // gate (stop-listen, restartCold, a successor ingest) supersedes the
  // decode — its listen is gone, and its payload must not apply over
  // whatever the drain ran meanwhile (a queued disconnect run, a
  // successor's base).
  const isCurrent = () =>
    queue.generation === generation &&
    queue.gates.get(pathString) === gate &&
    repo.persistence_?.authGeneration() === authGeneration;
  try {
    await repoIngestOnePush(repo, pathString, data, isCurrent);
  } finally {
    if (queue.gates.get(pathString) === gate) {
      queue.gates.delete(pathString);
    }
    repoDrainIngestQueue(repo);
  }
}

/**
 * Applies one full-root push through the sliced ingest, DEGRADING to the
 * legacy monolithic apply on an unexpected mid-ingest error: the payload is
 * still intact, and one synchronous overwrite converges SyncTree to exactly
 * the tree the push named. The long task this costs is the pre-pump status
 * quo, paid only on a path that indicates an ingest bug. Cancellation
 * (IngestCancelledError — the continuation was superseded) is not
 * degradation: the payload belongs to a torn-down listen or a previous
 * account and is simply dropped. Never throws — op containment, so the
 * caller's drain always proceeds.
 */
async function repoIngestOnePush(
  repo: Repo,
  pathString: string,
  data: Record<string, unknown>,
  isCurrent: () => boolean
): Promise<void> {
  try {
    await repoIngestFullRootPush(repo, pathString, data, isCurrent);
  } catch (e) {
    if (e instanceof IngestCancelledError) {
      return;
    }
    warn('sliced ingest failed for ' + pathString + '; applying whole', e);
    try {
      repoApplyDataUpdate(repo, pathString, data, false, null);
    } catch (applyError) {
      warn('monolithic apply also failed for ' + pathString, applyError);
    }
  }
}

/**
 * Lifts one ingest gate and hands the stream to the drain driver. The queue
 * itself is NEVER dropped with a gate: the deferred operations are the wire
 * stream (including repo-global disconnect runs), and a torn-down listen's
 * ops apply harmlessly through the normal entry points — SyncTree ignores
 * updates for paths without views, exactly as a live socket's late pushes
 * always behaved. Losing them instead would strand every op queued BEHIND
 * them (the round-4 class: teardown paths that special-cased "this window's
 * ops" corrupted the global order or double-applied shared state).
 */
function repoLiftIngestGate(repo: Repo, pathString: string): void {
  if (repo.ingestQueue_.gates.delete(pathString)) {
    repoDrainIngestQueue(repo);
  }
}

/**
 * THE single drain driver for the repo's ordered queue. At most one runs at
 * a time (queue.draining); every caller that lifts a gate or enqueues while
 * no gate is left simply invokes it — a no-op when already running, when a
 * gate still holds the stream, or when the queue is empty.
 *
 * Consumes strictly from the front, one operation per iteration, yielding
 * between operations. Fresh wire callbacks keep APPENDING while it runs —
 * one live FIFO — so everything applies in exact arrival order, across
 * roots and kinds, by construction. A queued full-root push re-enters the
 * sliced ingest: its gate re-defers the stream and the driver stands down
 * (the ingest's finally resumes it); ordering holds because the push was
 * consumed from the front and later ops stay queued behind the new gate.
 *
 * PER-OP FAULT CONTAINMENT: one throwing operation must not take down the
 * drain — the rest of the stream still applies (a live socket's op stream
 * has exactly this independence; the queue only time-shifts it). The
 * driver never rejects. Disconnect runs are repo-global state and drain
 * like any other op — surviving account switches and persistence toggles
 * (which bump the GENERATION to cancel in-flight decode continuations, but
 * never touch the queue).
 */
function repoDrainIngestQueue(repo: Repo): void {
  const queue = repo.ingestQueue_;
  if (queue.draining) {
    return;
  }
  queue.draining = true;
  void (async () => {
    try {
      while (queue.ops.length > 0) {
        if (queue.gates.size > 0) {
          // A gate re-formed (a queued full-root push re-entered the sliced
          // ingest): its finally resumes this drain. Stand down WITHOUT
          // consuming — order is preserved because the queue is untouched.
          return;
        }
        const op = queue.ops.shift()!;
        // Account-bound operations (data / range merge / listen complete)
        // from a SUPERSEDED generation are dropped, not applied: they were
        // received under a previous auth scope, and applying them now would
        // surface — and write through under — the new account (CWE-200).
        // Disconnect runs carry no generation: repo-global, always fire.
        if (op.kind !== 'disconnect' && op.generation !== queue.generation) {
          continue;
        }
        try {
          if (op.kind === 'data') {
            if (
              repoIngestEligible(
                repo,
                op.pathString,
                op.data,
                op.isMerge,
                op.tag,
                op.wireBytes
              )
            ) {
              // Re-enter the sliced ingest for a queued full-root push. Its
              // gate holds the remaining stream; its finally re-invokes the
              // drain. Consume-then-stand-down keeps the FIFO intact.
              void repoRunSlicedIngest(
                repo,
                op.pathString,
                op.data as Record<string, unknown>
              );
              return;
            }
            repoApplyDataUpdate(
              repo,
              op.pathString,
              op.data,
              op.isMerge,
              op.tag
            );
          } else if (op.kind === 'rm') {
            if (repoRangeMergeIngestEligible(repo, op.tag, op.wireBytes)) {
              // Re-enter the sliced range-merge ingest for a queued giant
              // merge — same consume-then-stand-down as a queued full push.
              void repoRunSlicedRangeMergeIngest(
                repo,
                op.pathString,
                op.ranges
              );
              return;
            }
            repoApplyRangeMergeUpdate(repo, op.pathString, op.ranges, op.tag);
          } else if (op.kind === 'disconnect') {
            repoRunOnDisconnectEvents(repo, op.tree);
          } else {
            op.apply();
          }
        } catch (e) {
          warn('deferred wire operation failed during ingest drain', e);
        }
        if (queue.ops.length > 0) {
          await yieldMacrotask();
        }
      }
    } finally {
      queue.draining = false;
      // Late arrivals can land between the emptiness check and this flag
      // flip (or a gate lifted while we were standing down). Re-invoke:
      // no-op when there is truly nothing to do.
      if (queue.ops.length > 0 && queue.gates.size === 0) {
        repoDrainIngestQueue(repo);
      }
    }
  })();
}

/**
 * Applies one full-root server push with a SLICED DECODE and a SINGLE
 * atomic SyncTree overwrite. The wire contract is one server message = one
 * coherent transition: listeners never observe a partially replaced root,
 * transactions rerun once, and the event queue raises one batch — exactly
 * the legacy apply's externally visible behavior. Only the decode (the
 * dominant cost) is spread across macrotasks.
 *
 * The apply task itself stays bounded by IDENTITY GRAFTING (see
 * decodeFullRootSliced): decoded children structurally equal to the live
 * base's are replaced by the base's objects, so the overwrite's full-node
 * diff short-circuits on === for every unchanged child and its cost tracks
 * the changed portion. An uninitialized root (no complete server cache)
 * skips grafting — its diff is against empty, trivial by construction.
 */
async function repoIngestFullRootPush(
  repo: Repo,
  pathString: string,
  data: Record<string, unknown>,
  isCurrent: () => boolean
): Promise<void> {
  const rootPath = new Path(pathString);
  const base = syncTreeGetCompleteServerCache(repo.serverSyncTree_, rootPath);
  const assembled = await decodeFullRootSliced(
    data,
    base !== null && !base.isLeafNode() ? base : null,
    isCurrent
  );
  if (!isCurrent()) {
    throw new IngestCancelledError();
  }
  const events = repoApplyConfirmedServerOverwrite(repo, rootPath, assembled);
  let affectedPath = rootPath;
  if (events.length > 0) {
    affectedPath = repoRerunTransactions(repo, rootPath);
  }
  eventQueueRaiseEventsForChangedPath(repo.eventQueue_, affectedPath, events);
  // ONE write-through naming the ROOT ('at-path' → changed path [] → every
  // range dirty), exactly what the monolithic path recorded for a full
  // overwrite. 'confirmed' (nothing further) would be a lie here — the push
  // replaced the root, and a flush believing nothing changed would carry
  // stale ranges over a new baseline tree.
  repoPersistAfterServerUpdate(repo, rootPath, 'at-path');
}

/**
 * Runs one sliced range-merge ingest under a gate on the repo's ordered
 * queue, then drains the queue — the exact lifecycle of
 * repoRunSlicedIngest (gate ownership, generation/auth supersession,
 * finally lifts + drains), with a range-merge body.
 */
async function repoRunSlicedRangeMergeIngest(
  repo: Repo,
  pathString: string,
  ranges: Array<{ s?: string; e?: string; m: unknown }>
): Promise<void> {
  const queue = repo.ingestQueue_;
  const gate = { pathString } as const;
  queue.gates.set(pathString, gate);
  const generation = queue.generation;
  const authGeneration = repo.persistence_?.authGeneration();
  const isCurrent = () =>
    queue.generation === generation &&
    queue.gates.get(pathString) === gate &&
    repo.persistence_?.authGeneration() === authGeneration;
  try {
    await repoIngestOneRangeMerge(repo, pathString, ranges, isCurrent);
  } finally {
    if (queue.gates.get(pathString) === gate) {
      queue.gates.delete(pathString);
    }
    repoDrainIngestQueue(repo);
  }
}

/**
 * Applies one giant untagged range merge through the sliced ingest,
 * DEGRADING to the legacy monolithic apply on an unexpected mid-ingest
 * error and dropping the payload on cancellation — the exact containment
 * contract of repoIngestOnePush.
 */
async function repoIngestOneRangeMerge(
  repo: Repo,
  pathString: string,
  ranges: Array<{ s?: string; e?: string; m: unknown }>,
  isCurrent: () => boolean
): Promise<void> {
  try {
    await repoIngestRangeMerge(repo, pathString, ranges, isCurrent);
  } catch (e) {
    if (e instanceof IngestCancelledError) {
      return;
    }
    warn('sliced range-merge ingest failed for ' + pathString, e);
    try {
      repoApplyRangeMergeUpdate(repo, pathString, ranges, null);
    } catch (applyError) {
      warn('monolithic range-merge apply also failed', applyError);
    }
  }
}

/**
 * The sliced range-merge body. The synchronous path decodes EVERY range's
 * update tree with nodeFromJSON and folds each merge over the view's
 * server cache in one task — on a stale restored listen the server's
 * resend approaches the whole root and that task ran for ten seconds on
 * mobile Safari. Here each range's update tree decodes through the
 * budgeted decoder (one charge per JSON key, macrotask yield per slice),
 * the merges fold OFF-TREE against a snapshot of the view's server cache
 * with a yield between ranges, and the result lands as ONE
 * syncTreeApplyServerOverwrite — one coherent SyncTree transition, one
 * event batch, exactly the atomicity contract of the data-push pump.
 *
 * Wire coherence: the fold's base is captured before the first yield, and
 * the gate defers every later same-subtree wire operation into the
 * ordered queue behind this ingest — so nothing can mutate the view's
 * server cache between the snapshot and the apply except this ingest's
 * own overwrite (a superseded gate cancels at the next yield instead).
 */
async function repoIngestRangeMerge(
  repo: Repo,
  pathString: string,
  ranges: Array<{ s?: string; e?: string; m: unknown }>,
  isCurrent: () => boolean
): Promise<void> {
  const path = new Path(pathString);
  const state = { visits: 0, isCurrent };
  const merges: RangeMerge[] = [];
  for (const range of ranges) {
    merges.push(
      new RangeMerge(
        typeof range.s === 'string' ? new Path(range.s) : null,
        typeof range.e === 'string' ? new Path(range.e) : null,
        await decodeNodeSliced(range.m, state)
      )
    );
  }
  const base = syncTreeGetRangeMergeBase(repo.serverSyncTree_, path);
  if (base === null) {
    // Removed / incomplete view: the synchronous path ignores the merge
    // for exactly this state; converge to the same no-op.
    return;
  }
  let folded = base;
  for (const merge of merges) {
    folded = merge.applyTo(folded);
    const y = chargeSlice(state);
    if (y !== null) {
      await y;
    }
  }
  // Identity grafting (the full-push pump's contract, applied post-fold):
  // RangeMerge.applyTo rebuilds every node on the path of each range
  // boundary, so even an untouched child can come out structurally equal
  // but identity-distinct — and the final overwrite's updateFullNode diff
  // would then deep-compare it (O(subtree)), reopening the long-task class
  // on near-full-root merges. Walk the folded root's direct children and
  // graft every one structurally equal to its base counterpart back to
  // the base's OBJECT, budgeted (nodesEqualSliced charges the shared
  // slice budget), so the apply's diff short-circuits on === and cost
  // tracks the CHANGED portion, never the whole tree.
  if (!folded.isLeafNode() && !base.isLeafNode() && folded !== base) {
    const foldedChildren: NamedNode[] = [];
    folded.forEachChild(PRIORITY_INDEX, (key, child) => {
      foldedChildren.push(new NamedNode(key, child));
    });
    const grafted: NamedNode[] = [];
    let childrenHavePriority = false;
    for (const named of foldedChildren) {
      let child = named.node;
      const y = chargeSlice(state);
      if (y !== null) {
        await y;
      }
      const baseChild = base.getImmediateChild(named.name);
      if (
        child !== baseChild &&
        !baseChild.isEmpty() &&
        (await nodesEqualSliced(baseChild, child, state))
      ) {
        child = baseChild;
      }
      childrenHavePriority =
        childrenHavePriority || !child.getPriority().isEmpty();
      grafted.push(new NamedNode(named.name, child));
    }
    folded = assembleChildrenNode(
      grafted,
      childrenHavePriority,
      folded.getPriority().val()
    );
  }
  if (!isCurrent()) {
    throw new IngestCancelledError();
  }
  const events = syncTreeApplyServerOverwrite(
    repo.serverSyncTree_,
    path,
    folded
  );
  let affectedPath = path;
  if (events.length > 0) {
    affectedPath = repoRerunTransactions(repo, path);
  }
  eventQueueRaiseEventsForChangedPath(repo.eventQueue_, affectedPath, events);
  // Same baseline semantics as the synchronous path: ranges name leaf
  // intervals, not subtrees — the flush falls back to the identity diff.
  repoPersistAfterServerUpdate(repo, path, 'unknown');
}

/** The shallowest live default listen owns certification of the whole subtree. */
function repoCoveringListenOutcome(
  repo: Repo,
  pathString: string
): ListenOutcome | null {
  const path = new Path(pathString);
  let covering: string | undefined;
  let outcome: ListenOutcome | null = null;
  for (const [listenPath, state] of repo.listenOutcomes_) {
    if (
      (covering === undefined || listenPath.length < covering.length) &&
      pathContains(new Path(listenPath), path)
    ) {
      covering = listenPath;
      outcome = state.outcome;
    }
  }
  return outcome;
}

function repoRaiseListenOutcomes(repo: Repo, pathString: string): void {
  const path = new Path(pathString);
  for (const [observedPath, subscribers] of repo.listenOutcomeSubscribers_) {
    if (!pathContains(path, new Path(observedPath))) {
      continue;
    }
    for (const subscriber of subscribers) {
      // Earlier callbacks may stop or replace the covering listen.
      const outcome = repoCoveringListenOutcome(repo, observedPath);
      if (outcome) {
        exceptionGuard(() => subscriber(outcome));
      }
    }
  }
}

function repoPublishListenOutcome(
  repo: Repo,
  pathString: string,
  outcome: ListenOutcome
): void {
  const state = repo.listenOutcomes_.get(pathString);
  if (!state) {
    return;
  }
  state.outcome = outcome;
  emitPersistenceTrace({ type: 'listen-outcome', path: pathString, outcome });
  repoRaiseListenOutcomes(repo, pathString);
}

/**
 * Sends a listen for the server sync tree, restoring the persisted server
 * cache first where applicable: a complete default listen on a persisted
 * root is held until the stored tree restores (bounded inside restore()),
 * the restored tree is applied as server data — raising cached events
 * immediately, mobile-persistence semantics — and the listen then goes out
 * carrying the restored tree's hashes. Roots that were never persisted
 * resolve null instantly and attach exactly as before.
 */
export function repoStartServerListen(
  repo: Repo,
  query: QueryContext,
  tag: number | null,
  currentHashFn: ListenHashFn,
  onComplete: (status: string, data?: unknown) => Event[],
  skipPersistence = false,
  authScopeTimeoutMs = PERSISTENCE_RESTORE_TIMEOUT_MS,
  coldReason?: ListenOutcomeReason
): void {
  const pathString = query._path.toString();
  const isDefaultComplete = tag == null && query._queryParams.loadsAllData();
  if (isDefaultComplete) {
    repo.listenOutcomes_.set(pathString, { outcome: null });
  }
  // This listen is the path's current one exactly while its outcome state
  // is: repoStopServerListen retires the entry on entry, a later start
  // replaces it. A filtered listen is its view's: SyncTree registers the
  // view before it starts the listen, and replaces the view (and its tag)
  // when the query is unsubscribed and re-registered.
  const outcomeState = repo.listenOutcomes_.get(pathString);
  const listenView = isDefaultComplete ? null : repoRegisteredView(repo, query);

  let activeMode: ListenOutcomeMode = 'cold';
  let activeReason: ListenOutcomeReason | undefined;
  const processListenComplete = (
    status: string,
    data: unknown,
    wire: ListenWireResult
  ) => {
    if (
      isDefaultComplete &&
      repo.listenOutcomes_.get(pathString) !== outcomeState
    ) {
      // A completion for a listen this path no longer has: it was queued
      // behind an ingest, and the path was stopped (and possibly restarted)
      // before it drained. The connection rejects such completions for a
      // live listen; deferral let this one through. Its status is about a
      // subscription that is gone — an error would cancel the replacement's
      // registrations, an `ok` would certify a tree it never vouched for.
      return;
    }
    if (isDefaultComplete && status !== 'ok') {
      // Server cancellation bypasses stopListening. Retire this covering
      // listen before onComplete starts the surviving descendant frontier.
      repo.listenOutcomes_.delete(pathString);
      repo.persistence_?.evict(query._path);
    }
    const events = onComplete(status, data);
    if (status === 'ok') {
      // The server matched the hashes this listen carried, and everything it
      // sent before the `ok` has applied (the ingest queue keeps wire order).
      if (isDefaultComplete) {
        repoConfirmRestoresUnder(repo, query._path);
      } else if (
        listenView !== null &&
        repoRegisteredView(repo, query) === listenView
      ) {
        // A deferred `ok` for a view since replaced certifies nothing: the
        // replacement never carried this listen's hash.
        repoCertifyWindow(
          repo,
          query._path,
          listenView,
          null,
          viewGetServerCache(listenView),
          true
        );
      }
    }
    eventQueueRaiseEventsForChangedPath(repo.eventQueue_, query._path, events);
    if (!isDefaultComplete) {
      return;
    }
    if (status !== 'ok') {
      const outcome: ListenOutcome = {
        mode: activeMode,
        certified: false,
        bytes: wire.bytes,
        reason: 'auth'
      };
      emitPersistenceTrace({
        type: 'listen-outcome',
        path: pathString,
        outcome
      });
      // Only this cancelled path gets its terminal outcome; descendants now
      // belong to their own live listens. Never overwrite a reentrant restart.
      for (const subscriber of repo.listenOutcomeSubscribers_.get(pathString) ??
        []) {
        if (repo.listenOutcomes_.has(pathString)) {
          break;
        }
        exceptionGuard(() => subscriber(outcome));
      }
      return;
    }
    if (repo.listenOutcomes_.get(pathString) !== outcomeState) {
      return;
    }
    repoPublishListenOutcome(repo, pathString, {
      mode: activeMode,
      certified: true,
      bytes: wire.bytes,
      reason: activeReason
    });
    // Pushes before this certification already reported their own changes.
    repoPersistAfterServerUpdate(repo, query._path, 'confirmed');
  };

  const sendListen = (
    mode: ListenOutcomeMode,
    reason?: ListenOutcomeReason
  ) => {
    activeMode = mode;
    activeReason = reason;
    if (isDefaultComplete) {
      repoPublishListenOutcome(repo, pathString, {
        mode,
        certified: false,
        bytes: 0,
        reason
      });
    }
    repo.server_.listen(
      query,
      currentHashFn,
      tag,
      (status, data, wire) => {
        if (repoDeferredStreamActive(repo)) {
          repo.ingestQueue_.ops.push({
            kind: 'complete',
            apply: () => processListenComplete(status, data, wire),
            generation: repo.ingestQueue_.generation
          });
          if (repo.ingestQueue_.gates.size === 0) {
            repoDrainIngestQueue(repo);
          }
          return;
        }
        processListenComplete(status, data, wire);
      },
      wire => {
        if (!isDefaultComplete) {
          return;
        }
        // Range merges preserve the restored base (incremental/cyan). A normal
        // data push replaces it, so expose a full authoritative fallback
        // (amber) before the listen response arrives.
        if (
          activeMode === 'restored' &&
          wire.dataReceived &&
          !wire.rangeMerged
        ) {
          activeMode = 'fallback';
        }
        repoPublishListenOutcome(repo, pathString, {
          mode: activeMode,
          certified: false,
          bytes: wire.bytes,
          reason
        });
      }
    );
  };

  const persistence = repo.persistence_;
  if (
    skipPersistence ||
    persistence === null ||
    !isDefaultComplete ||
    !persistence.isPersistentPath(pathString)
  ) {
    // coldReason names WHY a skipPersistence caller went cold (observability
    // only — e.g. 'auth-timeout'); ordinary non-persistent listens carry none.
    sendListen('cold', skipPersistence ? coldReason : undefined);
    return;
  }

  if (!persistence.isAuthScopeConfigured()) {
    // Identity hydration is local (Firebase Auth's persisted user), but it is
    // asynchronous. Keep the subscription inside the SDK until that identity
    // reaches persistence: restoring before then would either miss the cache
    // or, worse, replay another account's record. A bounded timeout preserves
    // the normal live-listen liveness contract if Auth integration wedges.
    const token: PendingSeedRestore = { cancelled: false };
    // Nothing is on the wire while waiting for the identity: a bulk cancel
    // (account switch) just restarts this subscription as a plain cold
    // listen so it cannot be stranded silent behind the cancelled token.
    token.reattachCold = () => {
      repoStartServerListen(
        repo,
        query,
        tag,
        currentHashFn,
        onComplete,
        true,
        authScopeTimeoutMs
      );
    };
    repo.pendingSeedRestores_.set(pathString, token);
    const isCurrent = () =>
      !token.cancelled && repo.pendingSeedRestores_.get(pathString) === token;
    const cleanup = () => {
      token.authScopeUnsubscribe?.();
      if (token.authScopeTimer !== undefined) {
        clearTimeout(token.authScopeTimer);
      }
    };
    const resume = () => {
      if (!isCurrent() || !persistence.isAuthScopeConfigured()) {
        return;
      }
      cleanup();
      repo.pendingSeedRestores_.delete(pathString);
      repoStartServerListen(
        repo,
        query,
        tag,
        currentHashFn,
        onComplete,
        false,
        authScopeTimeoutMs
      );
    };
    repo.persistenceAuthScopeListeners_.add(resume);
    token.authScopeUnsubscribe = () =>
      repo.persistenceAuthScopeListeners_.delete(resume);
    token.authScopeTimer = setTimeout(() => {
      if (!isCurrent()) {
        return;
      }
      cleanup();
      repo.pendingSeedRestores_.delete(pathString);
      // No identity means no safe cache namespace. Fall open to the ordinary
      // network listener rather than stranding the subscription forever.
      repoStartServerListen(
        repo,
        query,
        tag,
        currentHashFn,
        onComplete,
        true,
        authScopeTimeoutMs,
        'auth-timeout'
      );
    }, authScopeTimeoutMs);
    // Close the check-to-subscribe race if a pre-auth peek configured the
    // manager between the first readiness check and listener registration.
    resume();
    return;
  }

  persistence.track(pathString);
  const token: PendingSeedRestore = { cancelled: false };
  // A bulk cancel (account switch) lands in one of two shapes: pre-manifest
  // (no listen sent yet — just start cold), or manifest-first (a seeded wire
  // listen is out and its boot buffer is about to be dropped — tear the
  // seeded listen down first, then start cold). Restore resolution observes
  // the cancelled token and exits without touching the new listen.
  token.reattachCold = () => {
    repo.pendingListenHashes_.clear(pathString);
    if (repo.ingestQueue_.gates.has(pathString)) {
      repoLiftIngestGate(repo, pathString);
      repo.server_.unlisten(query, tag);
    }
    repoStartServerListen(
      repo,
      query,
      tag,
      currentHashFn,
      onComplete,
      true,
      authScopeTimeoutMs
    );
  };
  repo.pendingSeedRestores_.set(pathString, token);
  const isCurrent = () =>
    !token.cancelled && repo.pendingSeedRestores_.get(pathString) === token;
  const finish = (mode: ListenOutcomeMode, reason?: ListenOutcomeReason) => {
    if (!isCurrent()) {
      return;
    }
    repo.pendingSeedRestores_.delete(pathString);
    sendListen(mode, reason);
  };

  // MANIFEST-FIRST LISTEN. The stored manifest alone carries the protocol
  // hashes, so the listen goes out the moment it is read (milliseconds) —
  // the server's round-trip overlaps the tree record's read and Node
  // construction. Server pushes that arrive before the cached base has been
  // applied are buffered (repoOnDataUpdate/repoOnRangeMergeUpdate) and
  // replayed against the base, preserving arrival order. If anything about
  // the restore then fails, the buffered data is authoritative anyway — it
  // is applied and the listen simply behaves as an unseeded one.
  let sentFromManifest = false;
  let restartedCold = false;
  const restartCold = (reason: ListenOutcomeReason = 'corrupt') => {
    if (!sentFromManifest || restartedCold || !isCurrent()) {
      return;
    }
    restartedCold = true;
    repo.pendingSeedRestores_.delete(pathString);
    repo.pendingListenHashes_.clear(pathString);
    repoLiftIngestGate(repo, pathString);
    // The compound response may omit every matching range, so buffered data
    // cannot reconstruct a missing base. Tear down the seeded listen and send
    // exactly one ordinary full listen.
    repo.server_.unlisten(query, tag);
    sendListen('fallback', reason);
  };
  /**
   * Certified complete server caches strictly below the root (shallowest
   * first), or null when any descendant view holds PARTIAL server data — a
   * filtered query's window, a half-filled cache — which cannot be grafted
   * and would be replaced by applying a stale stored tree over it.
   *
   * Complete descendant caches are server truth the SDK already certified
   * (a deeper listen's initial answer landing while the root's restore is
   * still decoding). The restored base is applied WITH them grafted over
   * it, so an early component read never forfeits the whole root's cache to
   * a cold reload. The set is captured when the seeded listen is sent and
   * cannot grow mid-window: a descendant registration joining the existing
   * root view sends no wire listen of its own, and every server operation
   * for the root is boot-buffered until the base applies.
   */
  let grafts: Array<{ path: Path; complete: Node }> | null = null;
  const collectGraftableDescendants = (): typeof grafts => {
    const states = syncTreeGetDescendantServerCacheStates(
      repo.serverSyncTree_,
      query._path
    );
    const collected: Array<{ path: Path; complete: Node }> = [];
    for (const state of states) {
      if (state.complete === null) {
        return null;
      }
      collected.push({ path: state.path, complete: state.complete });
    }
    return collected;
  };

  /**
   * Stored range hashes describe exactly the STORED tree; grafting makes
   * that claim false for every range a graft's leaves intersect — and a
   * stale stored hash could falsely match a server range that REVERTED to
   * the stored bytes, silently certifying grafted data the server no longer
   * holds (the one corruption the range handshake cannot self-heal). Blank
   * the intersecting ranges' hashes: an empty hash never matches, so the
   * server always resends those ranges' current data — converging to server
   * truth in every interleaving. Untouched ranges hold exactly the stored
   * bytes (markDirtyRanges marks every intersecting range), so their stored
   * hashes remain truthful. The virtual tail past the last post is already
   * the empty hash on the wire.
   */
  const blankGraftedRangeHashes = (
    compoundHash: SeedCompoundHash,
    graftPaths: string[][]
  ): SeedCompoundHash => {
    const ranges: StableRange[] = compoundHash.posts.map((post, index) => ({
      post,
      hash: compoundHash.hashes[index],
      size: 0
    }));
    const marked = markDirtyRanges(ranges, graftPaths);
    const hashes = compoundHash.hashes.slice();
    for (let index = 0; index < ranges.length; index++) {
      if (marked.dirty[index]) {
        hashes[index] = '';
      }
    }
    return { posts: compoundHash.posts, hashes };
  };

  const onManifest = () => {
    if (!isCurrent() || sentFromManifest) {
      return;
    }
    if (
      syncTreeGetCompleteServerCache(repo.serverSyncTree_, query._path) !== null
    ) {
      // The root itself is already server-certified — nothing a restore
      // could add; let the restore resolution pick the cold path.
      return;
    }
    grafts = collectGraftableDescendants();
    if (grafts === null) {
      // Partial descendant data cannot be grafted; let the restore
      // resolution pick the cold path.
      return;
    }
    if (grafts.length > 0) {
      const pending = repo.pendingListenHashes_.get(pathString);
      if (pending !== undefined) {
        // The listen must claim the tree we will actually hold: the merged
        // base-plus-grafts. Blank the graft-intersecting range hashes and
        // the whole-tree hash (see blankGraftedRangeHashes).
        repo.pendingListenHashes_.set(
          pathString,
          '',
          blankGraftedRangeHashes(
            pending.compoundHash,
            grafts.map(graft => pathSlice(graft.path))
          )
        );
      }
    }
    sentFromManifest = true;
    repo.ingestQueue_.gates.set(pathString, { pathString });
    // Keep the pending token until range assembly finishes. A stop after this
    // send must cancel replay/restart as well as unlisten the wire request.
    sendListen('restored');
  };

  const drainBootBuffer = () => {
    // Lift this listen's gate; the shared driver drains the repo-level
    // ordered queue (which holds anything the wire delivered for this root
    // while the base was applying — and everything else deferred, in one
    // global arrival order).
    repoLiftIngestGate(repo, pathString);
  };

  void persistence
    .restoreForListen(pathString, hashes => {
      repo.pendingListenHashes_.set(
        pathString,
        hashes.hash,
        hashes.compoundHash
      );
      onManifest();
    })
    .then(
      result => {
        if (!isCurrent()) {
          repo.pendingListenHashes_.clear(pathString);
          repoLiftIngestGate(repo, pathString);
          return;
        }
        const { record, reason } = result;
        if (record === null) {
          // A manifest-first listen may have omitted matching ranges. If
          // any referenced local payload is missing/corrupt, buffered deltas
          // are not a complete base: restart exactly once with a cold listen.
          repo.pendingListenHashes_.clear(pathString);
          if (sentFromManifest) {
            restartCold(reason ?? 'corrupt');
            return;
          }
          const fallback = reason === 'corrupt' || reason === 'timeout';
          finish(fallback ? 'fallback' : 'cold', reason);
          return;
        }
        if (!sentFromManifest) {
          // Manifest callback never fired usable (pre-existing server cache,
          // or a race); apply-then-listen, the pre-manifest-first sequence.
          if (
            syncTreeGetCompleteServerCache(
              repo.serverSyncTree_,
              query._path
            ) !== null
          ) {
            repo.pendingListenHashes_.clear(pathString);
            finish('cold');
            return;
          }
          grafts = collectGraftableDescendants();
          if (grafts === null) {
            // Partial descendant server data cannot be grafted (see
            // collectGraftableDescendants); applying the stored tree over it
            // would replace live server data with stale bytes.
            repo.pendingListenHashes_.clear(pathString);
            finish('cold', 'partial-descendants');
            return;
          }
        }
        try {
          // Graft certified descendant caches over the restored base: the
          // deeper listens' server truth wins where they nest, and the range
          // hashes covering them were blanked so the server resends exactly
          // those intervals' current data (see blankGraftedRangeHashes). The
          // set captured at listen-send time still holds: descendant wire
          // listens are shadow-stopped by this root registration, pushes are
          // boot-buffered, and mid-window get() responses skip the SyncTree.
          const graftList = grafts ?? [];
          let base = record.node;
          for (const graft of graftList) {
            base = base.updateChild(graft.path, graft.complete);
          }
          const restored =
            graftList.length === 0
              ? stampSeedHashes(base, record.hash, record.compoundHash)
              : stampSeedHashes(
                  base,
                  // A merged tree matches no stored whole-tree hash; claim
                  // none. The blanked compound hash still lets every clean
                  // range validate instead of re-downloading.
                  '',
                  record.compoundHash !== undefined
                    ? blankGraftedRangeHashes(
                        record.compoundHash,
                        graftList.map(graft => pathSlice(graft.path))
                      )
                    : undefined
                );
          const events = syncTreeApplyServerOverwrite(
            repo.serverSyncTree_,
            query._path,
            restored
          );
          // Installed even if this listen has since been stopped: the bytes
          // are in the SyncTree now, and only the server can vouch for them.
          repoTrackUnconfirmedRestore(repo, query._path);
          eventQueueRaiseEventsForChangedPath(
            repo.eventQueue_,
            query._path,
            events
          );
          if (!isCurrent()) {
            repo.pendingListenHashes_.clear(pathString);
            repoLiftIngestGate(repo, pathString);
            return;
          }
          if (sentFromManifest) {
            repo.pendingSeedRestores_.delete(pathString);
          }
          // The hashes ride the seeded node from here on; the pending stamp
          // must not outlive the boot window (a re-listen after real server
          // updates must send the CURRENT tree's hashes, not the stored ones).
          repo.pendingListenHashes_.clear(pathString);
          if (sentFromManifest) {
            drainBootBuffer();
          } else {
            finish('restored');
          }
        } catch {
          repo.pendingListenHashes_.clear(pathString);
          persistence.invalidate(query._path);
          if (sentFromManifest) {
            restartCold('corrupt');
          } else {
            finish('fallback', 'corrupt');
          }
        }
      },
      () => {
        repo.pendingListenHashes_.clear(pathString);
        if (sentFromManifest) {
          drainBootBuffer();
        } else {
          finish('fallback', 'corrupt');
        }
      }
    );
}

/**
 * Stops a server listen. With persistence, a complete default listen may
 * still be waiting on its restore — cancel it so it never attaches — and its
 * root leaves write-through tracking (flushing the final tree to IndexedDB),
 * releasing the in-memory copy that only live listens need.
 */
export function repoStopServerListen(
  repo: Repo,
  query: QueryContext,
  tag: number | null
): void {
  const pathString = query._path.toString();
  if (tag != null || !query._queryParams.loadsAllData()) {
    repo.server_.unlisten(query, tag);
    return;
  }
  // This listen ends here, before anything below can run its queued `ok`:
  // lifting the gate drains the queue synchronously, and an `ok` queued
  // behind an ingest this stop cancels must not confirm bytes that ingest
  // was about to replace (processListenComplete checks the entry identity).
  // The root's restore entry, if any, is untouched: a stop says nothing
  // about the cache (see repoConfirmRestoresUnder).
  repo.listenOutcomes_.delete(pathString);
  const pending = repo.pendingSeedRestores_.get(pathString);
  if (pending && !repo.ingestQueue_.gates.has(pathString)) {
    // Still waiting on the auth scope or manifest: the listen was never sent.
    repoCancelPendingSeedRestore(pending);
    repo.pendingSeedRestores_.delete(pathString);
  } else {
    if (pending) {
      repoCancelPendingSeedRestore(pending);
      repo.pendingSeedRestores_.delete(pathString);
    }
    repo.server_.unlisten(query, tag);
  }
  repoLiftIngestGate(repo, pathString);
  repo.pendingListenHashes_.clear(pathString);
  repo.persistence_?.untrack(pathString);
  repoRaiseListenOutcomes(repo, pathString);
}

/** Observe the default listen currently covering a path. @internal */
export function repoOnListenOutcome(
  repo: Repo,
  pathString: string,
  subscriber: (outcome: ListenOutcome) => void
): () => void {
  let subscribers = repo.listenOutcomeSubscribers_.get(pathString);
  if (!subscribers) {
    subscribers = new Set();
    repo.listenOutcomeSubscribers_.set(pathString, subscribers);
  }
  subscribers.add(subscriber);
  const outcome = repoCoveringListenOutcome(repo, pathString);
  if (outcome) {
    exceptionGuard(() => subscriber(outcome));
  }
  return () => {
    subscribers.delete(subscriber);
    if (
      subscribers.size === 0 &&
      repo.listenOutcomeSubscribers_.get(pathString) === subscribers
    ) {
      repo.listenOutcomeSubscribers_.delete(pathString);
    }
  };
}

/**
 * Activates persistence for a `{ persistent: true }` registration that JOINED
 * an already-listening default query (repoStartServerListen does not re-run
 * for it, so nothing else would ever track the root). Tracking is idempotent;
 * when the live listen has already certified a complete server cache, that
 * exact tree is seeded through the normal write-through path so the root is
 * warm on the next boot. A still-loading listen needs nothing here — its own
 * listen-complete certification write-through covers the root once tracked.
 * @internal
 */
export function repoActivatePersistenceForJoinedListen(
  repo: Repo,
  path: Path
): void {
  const persistence = repo.persistence_;
  const pathString = path.toString();
  if (
    persistence === null ||
    !persistence.isPersistentPath(pathString) ||
    persistence.trackedRootFor(pathString) === pathString ||
    repo.pendingSeedRestores_?.has(pathString)
  ) {
    // No manager, not selected, already tracked by its own start path, or the
    // start path is still in flight (it will track on resolution).
    return;
  }
  persistence.track(pathString);
  const serverCache = syncTreeGetCompleteServerCache(
    repo.serverSyncTree_,
    path
  );
  if (serverCache !== null) {
    persistence.serverCacheUpdated(path, serverCache);
  }
}

export function repoCancelPendingSeedRestores(
  repo: Repo,
  reattach = true
): void {
  // Supersede any in-flight sliced ingest continuation AND every queued
  // account-bound operation (account switch / persistence toggle /
  // dispose): the decode observes the generation at its next yield and
  // stands down, and the drain drops queued data/range/complete ops whose
  // stamped generation is stale — bytes received under the previous scope
  // must neither surface nor write through under the new one. Disconnect
  // runs are repo-global (no generation) and still fire. Gates lift via
  // the reattach path below / the ingest's own finally.
  repo.ingestQueue_.generation++;
  const pendings = [...repo.pendingSeedRestores_.values()];
  repo.pendingSeedRestores_.clear();
  for (const pending of pendings) {
    repoCancelPendingSeedRestore(pending);
    if (reattach) {
      // The subscription outlives the cancelled restore (account switch,
      // persistence disabled): a pre-manifest token never sent its listen, a
      // manifest-first token has a seeded wire listen whose boot buffer is
      // about to be dropped. Either way, restart it as one ordinary cold
      // listen so the registration keeps receiving data. Dispose passes
      // false — there is no live subscription left to serve.
      pending.reattachCold?.();
    }
  }
}

export function repoClearListenOutcomes(repo: Repo): void {
  repo.listenOutcomes_.clear();
  repo.listenOutcomeSubscribers_.clear();
}

export function repoNotifyPersistenceAuthScope(repo: Repo): void {
  for (const listener of repo.persistenceAuthScopeListeners_) {
    exceptionGuard(listener);
  }
}

export function repoDispose(repo: Repo): void {
  repoInterrupt(repo);
  repoCancelPendingSeedRestores(repo, false);
  // Cancel any in-flight sliced decode (generation bump), lift every gate,
  // and synchronously flush the deferred stream's REPO-GLOBAL effects: a
  // queued disconnect run must still fire (the legacy path executed it
  // immediately at disconnect time) — but data/range/complete ops for the
  // torn-down listens are moot and are dropped with the queue.
  const queue = repo.ingestQueue_;
  queue.generation++;
  queue.gates.clear();
  const deferred = queue.ops;
  queue.ops = [];
  for (const op of deferred) {
    if (op.kind === 'disconnect') {
      repoRunOnDisconnectEvents(repo, op.tree);
    }
  }
  repoClearListenOutcomes(repo);
  repo.persistenceAuthScopeListeners_.clear();
  repo.persistence_?.dispose();
}

/**
 * Persistence write-through: after the server updated `path` (overwrite,
 * merge, range merge, or listen-complete certification), re-persist the
 * nearest persistence-tracked root containing it. Reads the SyncTree's own
 * complete server cache — the exact tree the SDK now holds as server truth —
 * so what is stored is always what was applied, never a re-derivation.
 */
/**
 * `preciseChange` distinguishes how much the caller knows about what this
 * update touched, so the flush can mark dirty ranges from the server-named
 * path instead of re-discovering it with a full identity diff:
 *   'at-path'   — an ordinary data push changed exactly the subtree at `path`
 *   'confirmed' — a listen certification: state already accounted, nothing new
 *   'unknown'   — a range merge or any update whose shape isn't named here
 */
function repoPersistAfterServerUpdate(
  repo: Repo,
  path: Path,
  preciseChange: 'at-path' | 'confirmed' | 'unknown'
): void {
  const persistence = repo.persistence_;
  if (persistence === null) {
    return;
  }
  const rootString = persistence.trackedRootFor(path.toString());
  if (rootString === null) {
    return;
  }
  const rootPath = new Path(rootString);
  const serverCache = syncTreeGetCompleteServerCache(
    repo.serverSyncTree_,
    rootPath
  );
  if (serverCache !== null) {
    let changedPaths: string[][] | undefined;
    if (preciseChange === 'at-path') {
      changedPaths = [pathSlice(newRelativePath(rootPath, path))];
    } else if (preciseChange === 'confirmed') {
      changedPaths = [];
    }
    persistence.serverCacheUpdated(rootPath, serverCache, changedPaths);
  }
}

/**
 * Handles a server range-merge push: the listen carried a compound hash and
 * only some of its ranges differed. Each wire range is
 * `{ s?, e?, m }` — exclusive-start path, inclusive-end path (either bound
 * may be missing, meaning open), and the update tree for that range —
 * applied in order against the locally cached server data.
 */
function repoOnRangeMergeUpdate(
  repo: Repo,
  pathString: string,
  ranges: Array<{ s?: string; e?: string; m: unknown }>,
  tag: number | null,
  wireBytes = 0
): void {
  // For testing.
  repo.dataUpdateCount++;
  // Wire-form path — canonicalize at the boundary (see repoOnDataUpdate).
  pathString = new Path(pathString).toString();
  const traceWire = (decision: 'sync' | 'queued' | 'sliced') =>
    emitPersistenceTrace({
      type: 'wire-message',
      path: pathString,
      kind: 'rm',
      wireBytes,
      tagged: tag != null,
      decision
    });
  if (repoDeferredStreamActive(repo)) {
    traceWire('queued');
    repo.ingestQueue_.ops.push({
      kind: 'rm',
      pathString,
      ranges,
      tag,
      wireBytes,
      generation: repo.ingestQueue_.generation
    });
    if (repo.ingestQueue_.gates.size === 0) {
      repoDrainIngestQueue(repo);
    }
    return;
  }
  if (repoRangeMergeIngestEligible(repo, tag, wireBytes)) {
    // Giant merge (a stale restored listen's near-full resend): gate the
    // subtree, decode + fold the ranges in yielded slices off-tree, apply
    // ONE overwrite (see repoRunSlicedRangeMergeIngest).
    traceWire('sliced');
    void repoRunSlicedRangeMergeIngest(repo, pathString, ranges);
    return;
  }
  traceWire('sync');
  repoApplyRangeMergeUpdate(repo, pathString, ranges, tag);
}

/**
 * The synchronous range-merge application (the post-buffer-check body of
 * repoOnRangeMergeUpdate), called directly by the boot-window queue drain —
 * whose window is still installed, so re-entering the buffered entry point
 * would push the operation back into the very queue being drained.
 */
function repoApplyRangeMergeUpdate(
  repo: Repo,
  pathString: string,
  ranges: Array<{ s?: string; e?: string; m: unknown }>,
  tag: number | null
): void {
  const path = new Path(pathString);
  const merges = ranges.map(
    range =>
      new RangeMerge(
        typeof range.s === 'string' ? new Path(range.s) : null,
        typeof range.e === 'string' ? new Path(range.e) : null,
        nodeFromJSON(range.m)
      )
  );
  let events: Event[];
  if (tag) {
    events = syncTreeApplyTaggedRangeMerges(
      repo.serverSyncTree_,
      path,
      merges,
      tag
    );
  } else {
    events = syncTreeApplyServerRangeMerges(repo.serverSyncTree_, path, merges);
  }
  let affectedPath = path;
  if (events.length > 0) {
    // Since we have a listener outstanding for each transaction, receiving any events
    // is a proxy for some change having occurred.
    affectedPath = repoRerunTransactions(repo, path);
  }
  eventQueueRaiseEventsForChangedPath(repo.eventQueue_, affectedPath, events);
  if (tag == null) {
    // A range merge names leaf INTERVALS, not subtrees; the flush falls back
    // to the identity diff for this baseline.
    repoPersistAfterServerUpdate(repo, path, 'unknown');
  }
}

// TODO: This should be @private but it's used by test_access.js and internal.js
export function repoInterceptServerData(
  repo: Repo,
  callback: ((a: string, b: unknown) => unknown) | null
): void {
  repo.interceptServerDataCallback_ = callback;
}

function repoOnConnectStatus(repo: Repo, connectStatus: boolean): void {
  // Writer eligibility follows the live connection (see setConnected).
  repo.persistence_?.setConnected(connectStatus);
  // The .info/connected flip rides infoSyncTree_ — independent of any data
  // ingest — and must stay immediate either way.
  repoUpdateInfo(repo, 'connected', connectStatus);
  if (connectStatus === false) {
    // Freeze THIS disconnect's registrations now: the tree is snapshotted
    // and reset in one motion, so acks landing on the new connection (a
    // cancel, a fresh registration) mutate the NEXT disconnect's tree and
    // can never rewrite this one. Same clear-before-user-callbacks ordering
    // as the legacy run (which reset the tree before raising its events).
    const tree = repo.onDisconnect_;
    repo.onDisconnect_ = newSparseSnapshotTree();
    const queue = repo.ingestQueue_;
    if (!repoDeferredStreamActive(repo)) {
      // Nothing deferred anywhere: the legacy immediate run.
      repoRunOnDisconnectEvents(repo, tree);
      return;
    }
    // The run writes to serverSyncTree_, so it is wire-ordered against the
    // deferred stream: enqueue it as an ordinary operation. The single FIFO
    // makes the ordering structural — it runs after every operation that
    // preceded the disconnect and before every one that follows it, across
    // all roots; distinct disconnects are simply distinct queue entries.
    queue.ops.push({ kind: 'disconnect', tree });
    if (queue.gates.size === 0) {
      repoDrainIngestQueue(repo);
    }
  }
}

function repoOnServerInfoUpdate(repo: Repo, updates: object): void {
  each(updates, (key: string, value: unknown) => {
    repoUpdateInfo(repo, key, value);
  });
}

function repoUpdateInfo(repo: Repo, pathString: string, value: unknown): void {
  const path = new Path('/.info/' + pathString);
  const newNode = nodeFromJSON(value);
  repo.infoData_.updateSnapshot(path, newNode);
  const events = syncTreeApplyServerOverwrite(
    repo.infoSyncTree_,
    path,
    newNode
  );
  eventQueueRaiseEventsForChangedPath(repo.eventQueue_, path, events);
}

function repoGetNextWriteId(repo: Repo): number {
  return repo.nextWriteId_++;
}

/**
 * Whether a cached answer for `query` could hold restored bytes: an
 * unconfirmed root lies on its line (at, above, or below it) whose own
 * confirmations (a subtree covering the query, or the very window that
 * would answer it) do not cover it, and no complete local write shadows it
 * (the write tree answers before the server cache is consulted, so such a
 * get() never touched server bytes on base either).
 */
function repoCachedAnswerMayBeRestored(
  repo: Repo,
  query: QueryContext
): boolean {
  const path = query._path;
  // The window that would answer, if a view is registered (a default
  // query's certification is a subtree, in confirmedUnder; only filtered
  // windows are ever certified exactly).
  const view = repoRegisteredView(repo, query);
  const window = view === null ? null : viewGetServerCache(view);
  // Each entry on the query's line blocks unless its own confirmations
  // cover the query; one entry's confirmation says nothing about another's
  // restored bytes (a restore at a descendant of a retained ancestor entry).
  const blocked = [...repo.unconfirmedRestores_.values()].some(
    entry =>
      (pathContains(entry.path, path) || pathContains(path, entry.path)) &&
      !entry.confirmedUnder.some(confirmed => pathContains(confirmed, path)) &&
      !(view !== null && entry.certifiedWindows.get(view) === window)
  );
  if (!blocked) {
    return false;
  }
  return (
    writeTreeRefCalcCompleteEventCache(
      writeTreeChildWrites(repo.serverSyncTree_.pendingWriteTree_, path),
      null
    ) === null
  );
}

/**
 * The purpose of `getValue` is to return the latest known value
 * satisfying `query`.
 *
 * This method will first check for in-memory cached values
 * belonging to active listeners. If they are found, such values
 * are considered to be the most up-to-date.
 *
 * If the client is not connected, this method will wait until the
 *  repo has established a connection and then request the value for `query`.
 * If the client is not able to retrieve the query result for another reason,
 * it reports an error.
 *
 * @param query - The query to surface a value for.
 */
export function repoGetValue(
  repo: Repo,
  query: QueryContext,
  eventRegistration: ValueEventRegistration
): Promise<Node> {
  // Only active queries are cached, and a restored root's cache is not the
  // server's until the server confirms or replaces it. Restored bytes travel
  // only along the root's own line — down it, as the cache every descendant
  // view is seeded from; up it, as the descendant an ancestor view assembles
  // its cache from — so that line reads the server while a sibling branch,
  // a subtree the server has since spoken for, or a value a local write
  // shadows keeps its cached answer. onValue is untouched: cached-then-live
  // is what a listener wants, and the listen's answer corrects it in place.
  const cached = repoCachedAnswerMayBeRestored(repo, query)
    ? null
    : syncTreeGetServerValue(repo.serverSyncTree_, query);
  if (cached != null) {
    return Promise.resolve(cached);
  }
  return repo.server_.get(query).then(
    payload => {
      const node = nodeFromJSON(payload).withIndex(
        query._queryParams.getIndex()
      );
      // Boot window: an ancestor's manifest-first listen is out and its
      // cached base has not applied yet. Server PUSHES for that root are
      // held in the boot buffer, but a get() is request-response and lands
      // here directly. Installing its (fresh) answer into the SyncTree now
      // would be clobbered moments later by the stale base applying at the
      // root — listeners at this path would visibly flip fresh→stale→fresh.
      // Resolve the caller with the fresh value but skip the SyncTree side
      // effect; the base + buffered deltas populate the tree consistently,
      // and the listen's certification corrects any residue.
      // Path-specific on purpose: a get() is request-response, not part of
      // the deferred wire stream — only a gate COVERING THIS PATH (whose
      // pending base/full push would clobber the fresh value moments later)
      // suppresses the SyncTree side effect. A non-empty queue for other
      // roots must not skip an unrelated get's normal event delivery.
      if (repoIngestGateFor(repo, query._path.toString()) !== null) {
        return node;
      }
      /**
       * Below we simulate the actions of an `onlyOnce` `onValue()` event where:
       * Add an event registration,
       * Update data at the path,
       * Raise any events,
       * Cleanup the SyncTree
       */
      syncTreeAddEventRegistration(
        repo.serverSyncTree_,
        query,
        eventRegistration,
        true
      );
      let events: Event[];
      if (query._queryParams.loadsAllData()) {
        events = repoApplyConfirmedServerOverwrite(repo, query._path, node);
      } else {
        const tag = syncTreeTagForQuery(repo.serverSyncTree_, query);
        events = repoApplyTaggedWord(repo, query._path, tag, false, () =>
          syncTreeApplyTaggedQueryOverwrite(
            repo.serverSyncTree_,
            query._path,
            node,
            tag
          )
        );
      }
      /*
       * We need to raise events in the scenario where `get()` is called at a parent path, and
       * while the `get()` is pending, `onValue` is called at a child location. While get() is waiting
       * for the data, `onValue` will register a new event. Then, get() will come back, and update the syncTree
       * and its corresponding serverCache, including the child location where `onValue` is called. Then,
       * `onValue` will receive the event from the server, but look at the syncTree and see that the data received
       * from the server is already at the SyncPoint, and so the `onValue` callback will never get fired.
       * Calling `eventQueueRaiseEventsForChangedPath()` is the correct way to propagate the events and
       * ensure the corresponding child events will get fired.
       */
      eventQueueRaiseEventsForChangedPath(
        repo.eventQueue_,
        query._path,
        events
      );
      syncTreeRemoveEventRegistration(
        repo.serverSyncTree_,
        query,
        eventRegistration,
        null,
        true
      );
      return node;
    },
    err => {
      repoLog(repo, 'get for query ' + stringify(query) + ' failed: ' + err);
      return Promise.reject(new Error(err as string));
    }
  );
}

export function repoSetWithPriority(
  repo: Repo,
  path: Path,
  newVal: unknown,
  newPriority: number | string | null,
  onComplete: ((status: Error | null, errorReason?: string) => void) | null
): void {
  repoLog(repo, 'set', {
    path: path.toString(),
    value: newVal,
    priority: newPriority
  });

  // TODO: Optimize this behavior to either (a) store flag to skip resolving where possible and / or
  // (b) store unresolved paths on JSON parse
  const serverValues = repoGenerateServerValues(repo);
  const newNodeUnresolved = nodeFromJSON(newVal, newPriority);
  const existing = syncTreeCalcCompleteEventCache(repo.serverSyncTree_, path);
  const newNode = resolveDeferredValueSnapshot(
    newNodeUnresolved,
    existing,
    serverValues
  );

  const writeId = repoGetNextWriteId(repo);
  const events = syncTreeApplyUserOverwrite(
    repo.serverSyncTree_,
    path,
    newNode,
    writeId,
    true
  );
  eventQueueQueueEvents(repo.eventQueue_, events);
  repo.server_.put(
    path.toString(),
    newNodeUnresolved.val(/*export=*/ true),
    (status, errorReason) => {
      const success = status === 'ok';
      if (!success) {
        warn('set at ' + path + ' failed: ' + status);
      }

      const clearEvents = syncTreeAckUserWrite(
        repo.serverSyncTree_,
        writeId,
        !success
      );
      eventQueueRaiseEventsForChangedPath(repo.eventQueue_, path, clearEvents);
      repoCallOnCompleteCallback(repo, onComplete, status, errorReason);
    }
  );
  const affectedPath = repoAbortTransactions(repo, path);
  repoRerunTransactions(repo, affectedPath);
  // We queued the events above, so just flush the queue here
  eventQueueRaiseEventsForChangedPath(repo.eventQueue_, affectedPath, []);
}

export function repoUpdate(
  repo: Repo,
  path: Path,
  childrenToMerge: { [k: string]: unknown },
  onComplete: ((status: Error | null, errorReason?: string) => void) | null
): void {
  repoLog(repo, 'update', { path: path.toString(), value: childrenToMerge });

  // Start with our existing data and merge each child into it.
  let empty = true;
  const serverValues = repoGenerateServerValues(repo);
  const changedChildren: { [k: string]: Node } = {};
  each(childrenToMerge, (changedKey: string, changedValue: unknown) => {
    empty = false;
    changedChildren[changedKey] = resolveDeferredValueTree(
      pathChild(path, changedKey),
      nodeFromJSON(changedValue),
      repo.serverSyncTree_,
      serverValues
    );
  });

  if (!empty) {
    const writeId = repoGetNextWriteId(repo);
    const events = syncTreeApplyUserMerge(
      repo.serverSyncTree_,
      path,
      changedChildren,
      writeId
    );
    eventQueueQueueEvents(repo.eventQueue_, events);
    repo.server_.merge(
      path.toString(),
      childrenToMerge,
      (status, errorReason) => {
        const success = status === 'ok';
        if (!success) {
          warn('update at ' + path + ' failed: ' + status);
        }

        const clearEvents = syncTreeAckUserWrite(
          repo.serverSyncTree_,
          writeId,
          !success
        );
        const affectedPath =
          clearEvents.length > 0 ? repoRerunTransactions(repo, path) : path;
        eventQueueRaiseEventsForChangedPath(
          repo.eventQueue_,
          affectedPath,
          clearEvents
        );
        repoCallOnCompleteCallback(repo, onComplete, status, errorReason);
      }
    );

    each(childrenToMerge, (changedPath: string) => {
      const affectedPath = repoAbortTransactions(
        repo,
        pathChild(path, changedPath)
      );
      repoRerunTransactions(repo, affectedPath);
    });

    // We queued the events above, so just flush the queue here
    eventQueueRaiseEventsForChangedPath(repo.eventQueue_, path, []);
  } else {
    log("update() called with empty data.  Don't do anything.");
    repoCallOnCompleteCallback(repo, onComplete, 'ok', undefined);
  }
}

/**
 * Applies one disconnect's registrations — `tree` is the snapshot frozen at
 * that disconnect (repoOnConnectStatus resets the live repo.onDisconnect_
 * as it captures, so later acks/registrations belong to the next
 * disconnect). Deferred values resolve HERE, at apply time, against the
 * sync tree with every wire-preceding push already applied.
 */
function repoRunOnDisconnectEvents(repo: Repo, tree: SparseSnapshotTree): void {
  repoLog(repo, 'onDisconnectEvents');

  const serverValues = repoGenerateServerValues(repo);
  const resolvedOnDisconnectTree = newSparseSnapshotTree();
  sparseSnapshotTreeForEachTree(tree, newEmptyPath(), (path, node) => {
    const resolved = resolveDeferredValueTree(
      path,
      node,
      repo.serverSyncTree_,
      serverValues
    );
    sparseSnapshotTreeRemember(resolvedOnDisconnectTree, path, resolved);
  });
  let events: Event[] = [];

  sparseSnapshotTreeForEachTree(
    resolvedOnDisconnectTree,
    newEmptyPath(),
    (path, snap) => {
      events = events.concat(
        syncTreeApplyServerOverwrite(repo.serverSyncTree_, path, snap)
      );
      const affectedPath = repoAbortTransactions(repo, path);
      repoRerunTransactions(repo, affectedPath);
    }
  );

  eventQueueRaiseEventsForChangedPath(repo.eventQueue_, newEmptyPath(), events);
}

export function repoOnDisconnectCancel(
  repo: Repo,
  path: Path,
  onComplete: ((status: Error | null, errorReason?: string) => void) | null
): void {
  repo.server_.onDisconnectCancel(path.toString(), (status, errorReason) => {
    if (status === 'ok') {
      sparseSnapshotTreeForget(repo.onDisconnect_, path);
    }
    repoCallOnCompleteCallback(repo, onComplete, status, errorReason);
  });
}

export function repoOnDisconnectSet(
  repo: Repo,
  path: Path,
  value: unknown,
  onComplete: ((status: Error | null, errorReason?: string) => void) | null
): void {
  const newNode = nodeFromJSON(value);
  repo.server_.onDisconnectPut(
    path.toString(),
    newNode.val(/*export=*/ true),
    (status, errorReason) => {
      if (status === 'ok') {
        sparseSnapshotTreeRemember(repo.onDisconnect_, path, newNode);
      }
      repoCallOnCompleteCallback(repo, onComplete, status, errorReason);
    }
  );
}

export function repoOnDisconnectSetWithPriority(
  repo: Repo,
  path: Path,
  value: unknown,
  priority: unknown,
  onComplete: ((status: Error | null, errorReason?: string) => void) | null
): void {
  const newNode = nodeFromJSON(value, priority);
  repo.server_.onDisconnectPut(
    path.toString(),
    newNode.val(/*export=*/ true),
    (status, errorReason) => {
      if (status === 'ok') {
        sparseSnapshotTreeRemember(repo.onDisconnect_, path, newNode);
      }
      repoCallOnCompleteCallback(repo, onComplete, status, errorReason);
    }
  );
}

export function repoOnDisconnectUpdate(
  repo: Repo,
  path: Path,
  childrenToMerge: { [k: string]: unknown },
  onComplete: ((status: Error | null, errorReason?: string) => void) | null
): void {
  if (isEmpty(childrenToMerge)) {
    log("onDisconnect().update() called with empty data.  Don't do anything.");
    repoCallOnCompleteCallback(repo, onComplete, 'ok', undefined);
    return;
  }

  repo.server_.onDisconnectMerge(
    path.toString(),
    childrenToMerge,
    (status, errorReason) => {
      if (status === 'ok') {
        each(childrenToMerge, (childName: string, childNode: unknown) => {
          const newChildNode = nodeFromJSON(childNode);
          sparseSnapshotTreeRemember(
            repo.onDisconnect_,
            pathChild(path, childName),
            newChildNode
          );
        });
      }
      repoCallOnCompleteCallback(repo, onComplete, status, errorReason);
    }
  );
}

export function repoAddEventCallbackForQuery(
  repo: Repo,
  query: QueryContext,
  eventRegistration: EventRegistration
): void {
  let events;
  if (pathGetFront(query._path) === '.info') {
    events = syncTreeAddEventRegistration(
      repo.infoSyncTree_,
      query,
      eventRegistration
    );
  } else {
    events = syncTreeAddEventRegistration(
      repo.serverSyncTree_,
      query,
      eventRegistration
    );
  }
  eventQueueRaiseEventsAtPath(repo.eventQueue_, query._path, events);
}

export function repoRemoveEventCallbackForQuery(
  repo: Repo,
  query: QueryContext,
  eventRegistration: EventRegistration
): void {
  // These are guaranteed not to raise events, since we're not passing in a cancelError. However, we can future-proof
  // a little bit by handling the return values anyways.
  let events;
  if (pathGetFront(query._path) === '.info') {
    events = syncTreeRemoveEventRegistration(
      repo.infoSyncTree_,
      query,
      eventRegistration
    );
  } else {
    events = syncTreeRemoveEventRegistration(
      repo.serverSyncTree_,
      query,
      eventRegistration
    );
  }
  eventQueueRaiseEventsAtPath(repo.eventQueue_, query._path, events);
}

export function repoInterrupt(repo: Repo): void {
  if (repo.persistentConnection_) {
    repo.persistentConnection_.interrupt(INTERRUPT_REASON);
  }
  // Liveness is not eligibility: an offline tab keeps running (and
  // heartbeating), but its server cache is frozen — it must stop being any
  // root's persisted writer so an online tab can take over. Roots stay
  // tracked; repoResume re-acquires (see setNetworkSuspended).
  repo.persistence_?.setNetworkSuspended(true);
}

export function repoResume(repo: Repo): void {
  if (repo.persistentConnection_) {
    repo.persistentConnection_.resume(INTERRUPT_REASON);
  }
  repo.persistence_?.setNetworkSuspended(false);
}

export function repoStats(repo: Repo, showDelta: boolean = false): void {
  if (typeof console === 'undefined') {
    return;
  }

  let stats: { [k: string]: unknown };
  if (showDelta) {
    if (!repo.statsListener_) {
      repo.statsListener_ = new StatsListener(repo.stats_);
    }
    stats = repo.statsListener_.get();
  } else {
    stats = repo.stats_.get();
  }

  const longestName = Object.keys(stats).reduce(
    (previousValue, currentValue) =>
      Math.max(currentValue.length, previousValue),
    0
  );

  each(stats, (stat: string, value: unknown) => {
    let paddedStat = stat;
    // pad stat names to be the same length (plus 2 extra spaces).
    for (let i = stat.length; i < longestName + 2; i++) {
      paddedStat += ' ';
    }
    console.log(paddedStat + value);
  });
}

export function repoStatsIncrementCounter(repo: Repo, metric: string): void {
  repo.stats_.incrementCounter(metric);
  statsReporterIncludeStat(repo.statsReporter_, metric);
}

function repoLog(repo: Repo, ...varArgs: unknown[]): void {
  let prefix = '';
  if (repo.persistentConnection_) {
    prefix = repo.persistentConnection_.id + ':';
  }
  log(prefix, ...varArgs);
}

export function repoCallOnCompleteCallback(
  repo: Repo,
  callback: ((status: Error | null, errorReason?: string) => void) | null,
  status: string,
  errorReason?: string | null
): void {
  if (callback) {
    exceptionGuard(() => {
      if (status === 'ok') {
        callback(null);
      } else {
        const code = (status || 'error').toUpperCase();
        let message = code;
        if (errorReason) {
          message += ': ' + errorReason;
        }

        const error = new Error(message);

        // eslint-disable-next-line @typescript-eslint/no-explicit-any
        (error as any).code = code;
        callback(error);
      }
    });
  }
}

/**
 * Creates a new transaction, adds it to the transactions we're tracking, and
 * sends it to the server if possible.
 *
 * @param path - Path at which to do transaction.
 * @param transactionUpdate - Update callback.
 * @param onComplete - Completion callback.
 * @param unwatcher - Function that will be called when the transaction no longer
 * need data updates for `path`.
 * @param applyLocally - Whether or not to make intermediate results visible
 */
export function repoStartTransaction(
  repo: Repo,
  path: Path,
  transactionUpdate: (a: unknown) => unknown,
  onComplete: ((error: Error, committed: boolean, node: Node) => void) | null,
  unwatcher: () => void,
  applyLocally: boolean
): void {
  repoLog(repo, 'transaction on ' + path);

  // Initialize transaction.
  const transaction: Transaction = {
    path,
    update: transactionUpdate,
    onComplete,
    // One of TransactionStatus enums.
    status: null,
    // Used when combining transactions at different locations to figure out
    // which one goes first.
    order: LUIDGenerator(),
    // Whether to raise local events for this transaction.
    applyLocally,
    // Count of how many times we've retried the transaction.
    retryCount: 0,
    // Function to call to clean up our .on() listener.
    unwatcher,
    // Stores why a transaction was aborted.
    abortReason: null,
    currentWriteId: null,
    currentInputSnapshot: null,
    currentOutputSnapshotRaw: null,
    currentOutputSnapshotResolved: null
  };

  // Run transaction initially.
  const currentState = repoGetLatestState(repo, path, undefined);
  transaction.currentInputSnapshot = currentState;
  const newVal = transaction.update(currentState.val());
  if (newVal === undefined) {
    // Abort transaction.
    transaction.unwatcher();
    transaction.currentOutputSnapshotRaw = null;
    transaction.currentOutputSnapshotResolved = null;
    if (transaction.onComplete) {
      transaction.onComplete(null, false, transaction.currentInputSnapshot);
    }
  } else {
    validateFirebaseData(
      'transaction failed: Data returned ',
      newVal,
      transaction.path
    );

    // Mark as run and add to our queue.
    transaction.status = TransactionStatus.RUN;
    const queueNode = treeSubTree(repo.transactionQueueTree_, path);
    const nodeQueue = treeGetValue(queueNode) || [];
    nodeQueue.push(transaction);

    treeSetValue(queueNode, nodeQueue);

    // Update visibleData and raise events
    // Note: We intentionally raise events after updating all of our
    // transaction state, since the user could start new transactions from the
    // event callbacks.
    let priorityForNode;
    if (
      typeof newVal === 'object' &&
      newVal !== null &&
      contains(newVal, '.priority')
    ) {
      // eslint-disable-next-line @typescript-eslint/no-explicit-any
      priorityForNode = safeGet(newVal as any, '.priority');
      assert(
        isValidPriority(priorityForNode),
        'Invalid priority returned by transaction. ' +
          'Priority must be a valid string, finite number, server value, or null.'
      );
    } else {
      const currentNode =
        syncTreeCalcCompleteEventCache(repo.serverSyncTree_, path) ||
        ChildrenNode.EMPTY_NODE;
      priorityForNode = currentNode.getPriority().val();
    }

    const serverValues = repoGenerateServerValues(repo);
    const newNodeUnresolved = nodeFromJSON(newVal, priorityForNode);
    const newNode = resolveDeferredValueSnapshot(
      newNodeUnresolved,
      currentState,
      serverValues
    );
    transaction.currentOutputSnapshotRaw = newNodeUnresolved;
    transaction.currentOutputSnapshotResolved = newNode;
    transaction.currentWriteId = repoGetNextWriteId(repo);

    const events = syncTreeApplyUserOverwrite(
      repo.serverSyncTree_,
      path,
      newNode,
      transaction.currentWriteId,
      transaction.applyLocally
    );
    eventQueueRaiseEventsForChangedPath(repo.eventQueue_, path, events);

    repoSendReadyTransactions(repo, repo.transactionQueueTree_);
  }
}

/**
 * @param excludeSets - A specific set to exclude
 */
function repoGetLatestState(
  repo: Repo,
  path: Path,
  excludeSets?: number[]
): Node {
  return (
    syncTreeCalcCompleteEventCache(repo.serverSyncTree_, path, excludeSets) ||
    ChildrenNode.EMPTY_NODE
  );
}

/**
 * Sends any already-run transactions that aren't waiting for outstanding
 * transactions to complete.
 *
 * Externally it's called with no arguments, but it calls itself recursively
 * with a particular transactionQueueTree node to recurse through the tree.
 *
 * @param node - transactionQueueTree node to start at.
 */
function repoSendReadyTransactions(
  repo: Repo,
  node: Tree<Transaction[]> = repo.transactionQueueTree_
): void {
  // Before recursing, make sure any completed transactions are removed.
  if (!node) {
    repoPruneCompletedTransactionsBelowNode(repo, node);
  }

  if (treeGetValue(node)) {
    const queue = repoBuildTransactionQueue(repo, node);
    assert(queue.length > 0, 'Sending zero length transaction queue');

    const allRun = queue.every(
      (transaction: Transaction) => transaction.status === TransactionStatus.RUN
    );

    // If they're all run (and not sent), we can send them.  Else, we must wait.
    if (allRun) {
      repoSendTransactionQueue(repo, treeGetPath(node), queue);
    }
  } else if (treeHasChildren(node)) {
    treeForEachChild(node, childNode => {
      repoSendReadyTransactions(repo, childNode);
    });
  }
}

/**
 * Given a list of run transactions, send them to the server and then handle
 * the result (success or failure).
 *
 * @param path - The location of the queue.
 * @param queue - Queue of transactions under the specified location.
 */
function repoSendTransactionQueue(
  repo: Repo,
  path: Path,
  queue: Transaction[]
): void {
  // Mark transactions as sent and increment retry count!
  const setsToIgnore = queue.map(txn => {
    return txn.currentWriteId;
  });
  const latestState = repoGetLatestState(repo, path, setsToIgnore);
  let snapToSend = latestState;
  const latestHash = latestState.hash();
  for (let i = 0; i < queue.length; i++) {
    const txn = queue[i];
    assert(
      txn.status === TransactionStatus.RUN,
      'tryToSendTransactionQueue_: items in queue should all be run.'
    );
    txn.status = TransactionStatus.SENT;
    txn.retryCount++;
    const relativePath = newRelativePath(path, txn.path);
    // If we've gotten to this point, the output snapshot must be defined.
    snapToSend = snapToSend.updateChild(
      relativePath /** @type {!Node} */,
      txn.currentOutputSnapshotRaw
    );
  }

  const dataToSend = snapToSend.val(true);
  const pathToSend = path;

  // Send the put.
  repo.server_.put(
    pathToSend.toString(),
    dataToSend,
    (status: string) => {
      repoLog(repo, 'transaction put response', {
        path: pathToSend.toString(),
        status
      });

      let events: Event[] = [];
      if (status === 'ok') {
        // Queue up the callbacks and fire them after cleaning up all of our
        // transaction state, since the callback could trigger more
        // transactions or sets.
        const callbacks = [];
        for (let i = 0; i < queue.length; i++) {
          queue[i].status = TransactionStatus.COMPLETED;
          events = events.concat(
            syncTreeAckUserWrite(repo.serverSyncTree_, queue[i].currentWriteId)
          );
          if (queue[i].onComplete) {
            // We never unset the output snapshot, and given that this
            // transaction is complete, it should be set
            callbacks.push(() =>
              queue[i].onComplete(
                null,
                true,
                queue[i].currentOutputSnapshotResolved
              )
            );
          }
          queue[i].unwatcher();
        }

        // Now remove the completed transactions.
        repoPruneCompletedTransactionsBelowNode(
          repo,
          treeSubTree(repo.transactionQueueTree_, path)
        );
        // There may be pending transactions that we can now send.
        repoSendReadyTransactions(repo, repo.transactionQueueTree_);

        eventQueueRaiseEventsForChangedPath(repo.eventQueue_, path, events);

        // Finally, trigger onComplete callbacks.
        for (let i = 0; i < callbacks.length; i++) {
          exceptionGuard(callbacks[i]);
        }
      } else {
        // transactions are no longer sent.  Update their status appropriately.
        if (status === 'datastale') {
          for (let i = 0; i < queue.length; i++) {
            if (queue[i].status === TransactionStatus.SENT_NEEDS_ABORT) {
              queue[i].status = TransactionStatus.NEEDS_ABORT;
            } else {
              queue[i].status = TransactionStatus.RUN;
            }
          }
        } else {
          warn(
            'transaction at ' + pathToSend.toString() + ' failed: ' + status
          );
          for (let i = 0; i < queue.length; i++) {
            queue[i].status = TransactionStatus.NEEDS_ABORT;
            queue[i].abortReason = status;
          }
        }

        repoRerunTransactions(repo, path);
      }
    },
    latestHash
  );
}

/**
 * Finds all transactions dependent on the data at changedPath and reruns them.
 *
 * Should be called any time cached data changes.
 *
 * Return the highest path that was affected by rerunning transactions. This
 * is the path at which events need to be raised for.
 *
 * @param changedPath - The path in mergedData that changed.
 * @returns The rootmost path that was affected by rerunning transactions.
 */
function repoRerunTransactions(repo: Repo, changedPath: Path): Path {
  const rootMostTransactionNode = repoGetAncestorTransactionNode(
    repo,
    changedPath
  );
  const path = treeGetPath(rootMostTransactionNode);

  const queue = repoBuildTransactionQueue(repo, rootMostTransactionNode);
  repoRerunTransactionQueue(repo, queue, path);

  return path;
}

/**
 * Does all the work of rerunning transactions (as well as cleans up aborted
 * transactions and whatnot).
 *
 * @param queue - The queue of transactions to run.
 * @param path - The path the queue is for.
 */
function repoRerunTransactionQueue(
  repo: Repo,
  queue: Transaction[],
  path: Path
): void {
  if (queue.length === 0) {
    return; // Nothing to do!
  }

  // Queue up the callbacks and fire them after cleaning up all of our
  // transaction state, since the callback could trigger more transactions or
  // sets.
  const callbacks = [];
  let events: Event[] = [];
  // Ignore all of the sets we're going to re-run.
  const txnsToRerun = queue.filter(q => {
    return q.status === TransactionStatus.RUN;
  });
  const setsToIgnore = txnsToRerun.map(q => {
    return q.currentWriteId;
  });
  for (let i = 0; i < queue.length; i++) {
    const transaction = queue[i];
    const relativePath = newRelativePath(path, transaction.path);
    let abortTransaction = false,
      abortReason;
    assert(
      relativePath !== null,
      'rerunTransactionsUnderNode_: relativePath should not be null.'
    );

    if (transaction.status === TransactionStatus.NEEDS_ABORT) {
      abortTransaction = true;
      abortReason = transaction.abortReason;
      events = events.concat(
        syncTreeAckUserWrite(
          repo.serverSyncTree_,
          transaction.currentWriteId,
          true
        )
      );
    } else if (transaction.status === TransactionStatus.RUN) {
      if (transaction.retryCount >= MAX_TRANSACTION_RETRIES) {
        abortTransaction = true;
        abortReason = 'maxretry';
        events = events.concat(
          syncTreeAckUserWrite(
            repo.serverSyncTree_,
            transaction.currentWriteId,
            true
          )
        );
      } else {
        // This code reruns a transaction
        const currentNode = repoGetLatestState(
          repo,
          transaction.path,
          setsToIgnore
        );
        transaction.currentInputSnapshot = currentNode;
        const newData = queue[i].update(currentNode.val());
        if (newData !== undefined) {
          validateFirebaseData(
            'transaction failed: Data returned ',
            newData,
            transaction.path
          );
          let newDataNode = nodeFromJSON(newData);
          const hasExplicitPriority =
            typeof newData === 'object' &&
            newData != null &&
            contains(newData, '.priority');
          if (!hasExplicitPriority) {
            // Keep the old priority if there wasn't a priority explicitly specified.
            newDataNode = newDataNode.updatePriority(currentNode.getPriority());
          }

          const oldWriteId = transaction.currentWriteId;
          const serverValues = repoGenerateServerValues(repo);
          const newNodeResolved = resolveDeferredValueSnapshot(
            newDataNode,
            currentNode,
            serverValues
          );

          transaction.currentOutputSnapshotRaw = newDataNode;
          transaction.currentOutputSnapshotResolved = newNodeResolved;
          transaction.currentWriteId = repoGetNextWriteId(repo);
          // Mutates setsToIgnore in place
          setsToIgnore.splice(setsToIgnore.indexOf(oldWriteId), 1);
          events = events.concat(
            syncTreeApplyUserOverwrite(
              repo.serverSyncTree_,
              transaction.path,
              newNodeResolved,
              transaction.currentWriteId,
              transaction.applyLocally
            )
          );
          events = events.concat(
            syncTreeAckUserWrite(repo.serverSyncTree_, oldWriteId, true)
          );
        } else {
          abortTransaction = true;
          abortReason = 'nodata';
          events = events.concat(
            syncTreeAckUserWrite(
              repo.serverSyncTree_,
              transaction.currentWriteId,
              true
            )
          );
        }
      }
    }
    eventQueueRaiseEventsForChangedPath(repo.eventQueue_, path, events);
    events = [];
    if (abortTransaction) {
      // Abort.
      queue[i].status = TransactionStatus.COMPLETED;

      // Removing a listener can trigger pruning which can muck with
      // mergedData/visibleData (as it prunes data). So defer the unwatcher
      // until we're done.
      (function (unwatcher) {
        setTimeout(unwatcher, Math.floor(0));
      })(queue[i].unwatcher);

      if (queue[i].onComplete) {
        if (abortReason === 'nodata') {
          callbacks.push(() =>
            queue[i].onComplete(null, false, queue[i].currentInputSnapshot)
          );
        } else {
          callbacks.push(() =>
            queue[i].onComplete(new Error(abortReason), false, null)
          );
        }
      }
    }
  }

  // Clean up completed transactions.
  repoPruneCompletedTransactionsBelowNode(repo, repo.transactionQueueTree_);

  // Now fire callbacks, now that we're in a good, known state.
  for (let i = 0; i < callbacks.length; i++) {
    exceptionGuard(callbacks[i]);
  }

  // Try to send the transaction result to the server.
  repoSendReadyTransactions(repo, repo.transactionQueueTree_);
}

/**
 * Returns the rootmost ancestor node of the specified path that has a pending
 * transaction on it, or just returns the node for the given path if there are
 * no pending transactions on any ancestor.
 *
 * @param path - The location to start at.
 * @returns The rootmost node with a transaction.
 */
function repoGetAncestorTransactionNode(
  repo: Repo,
  path: Path
): Tree<Transaction[]> {
  let front;

  // Start at the root and walk deeper into the tree towards path until we
  // find a node with pending transactions.
  let transactionNode = repo.transactionQueueTree_;
  front = pathGetFront(path);
  while (front !== null && treeGetValue(transactionNode) === undefined) {
    transactionNode = treeSubTree(transactionNode, front);
    path = pathPopFront(path);
    front = pathGetFront(path);
  }

  return transactionNode;
}

/**
 * Builds the queue of all transactions at or below the specified
 * transactionNode.
 *
 * @param transactionNode
 * @returns The generated queue.
 */
function repoBuildTransactionQueue(
  repo: Repo,
  transactionNode: Tree<Transaction[]>
): Transaction[] {
  // Walk any child transaction queues and aggregate them into a single queue.
  const transactionQueue: Transaction[] = [];
  repoAggregateTransactionQueuesForNode(
    repo,
    transactionNode,
    transactionQueue
  );

  // Sort them by the order the transactions were created.
  transactionQueue.sort((a, b) => a.order - b.order);

  return transactionQueue;
}

function repoAggregateTransactionQueuesForNode(
  repo: Repo,
  node: Tree<Transaction[]>,
  queue: Transaction[]
): void {
  const nodeQueue = treeGetValue(node);
  if (nodeQueue) {
    for (let i = 0; i < nodeQueue.length; i++) {
      queue.push(nodeQueue[i]);
    }
  }

  treeForEachChild(node, child => {
    repoAggregateTransactionQueuesForNode(repo, child, queue);
  });
}

/**
 * Remove COMPLETED transactions at or below this node in the transactionQueueTree_.
 */
function repoPruneCompletedTransactionsBelowNode(
  repo: Repo,
  node: Tree<Transaction[]>
): void {
  const queue = treeGetValue(node);
  if (queue) {
    let to = 0;
    for (let from = 0; from < queue.length; from++) {
      if (queue[from].status !== TransactionStatus.COMPLETED) {
        queue[to] = queue[from];
        to++;
      }
    }
    queue.length = to;
    treeSetValue(node, queue.length > 0 ? queue : undefined);
  }

  treeForEachChild(node, childNode => {
    repoPruneCompletedTransactionsBelowNode(repo, childNode);
  });
}

/**
 * Aborts all transactions on ancestors or descendants of the specified path.
 * Called when doing a set() or update() since we consider them incompatible
 * with transactions.
 *
 * @param path - Path for which we want to abort related transactions.
 */
function repoAbortTransactions(repo: Repo, path: Path): Path {
  const affectedPath = treeGetPath(repoGetAncestorTransactionNode(repo, path));

  const transactionNode = treeSubTree(repo.transactionQueueTree_, path);

  treeForEachAncestor(transactionNode, (node: Tree<Transaction[]>) => {
    repoAbortTransactionsOnNode(repo, node);
  });

  repoAbortTransactionsOnNode(repo, transactionNode);

  treeForEachDescendant(transactionNode, (node: Tree<Transaction[]>) => {
    repoAbortTransactionsOnNode(repo, node);
  });

  return affectedPath;
}

/**
 * Abort transactions stored in this transaction queue node.
 *
 * @param node - Node to abort transactions for.
 */
function repoAbortTransactionsOnNode(
  repo: Repo,
  node: Tree<Transaction[]>
): void {
  const queue = treeGetValue(node);
  if (queue) {
    // Queue up the callbacks and fire them after cleaning up all of our
    // transaction state, since the callback could trigger more transactions
    // or sets.
    const callbacks = [];

    // Go through queue.  Any already-sent transactions must be marked for
    // abort, while the unsent ones can be immediately aborted and removed.
    let events: Event[] = [];
    let lastSent = -1;
    for (let i = 0; i < queue.length; i++) {
      if (queue[i].status === TransactionStatus.SENT_NEEDS_ABORT) {
        assert(
          lastSent === i - 1,
          'All SENT_NEEDS_ABORT items should be at beginning of queue.'
        );
        // Keep waiting for the outstanding response to clean up this transaction.
        lastSent = i;
      } else if (queue[i].status === TransactionStatus.SENT) {
        assert(
          lastSent === i - 1,
          'All SENT items should be at beginning of queue.'
        );
        lastSent = i;
        // Mark transaction for abort when it comes back.
        queue[i].status = TransactionStatus.SENT_NEEDS_ABORT;
        queue[i].abortReason = 'set';
      } else {
        assert(
          queue[i].status === TransactionStatus.RUN,
          'Unexpected transaction status in abort'
        );
        // We can abort it immediately.
        queue[i].unwatcher();
        events = events.concat(
          syncTreeAckUserWrite(
            repo.serverSyncTree_,
            queue[i].currentWriteId,
            true
          )
        );
        if (queue[i].onComplete) {
          callbacks.push(
            queue[i].onComplete.bind(null, new Error('set'), false, null)
          );
        }
      }
    }
    if (lastSent === -1) {
      // We're not waiting for any sent transactions.  We can clear the queue.
      treeSetValue(node, undefined);
    } else {
      // Remove the transactions we aborted.
      queue.length = lastSent + 1;
    }

    // Now fire the callbacks.
    eventQueueRaiseEventsForChangedPath(
      repo.eventQueue_,
      treeGetPath(node),
      events
    );
    for (let i = 0; i < callbacks.length; i++) {
      exceptionGuard(callbacks[i]);
    }
  }
}
