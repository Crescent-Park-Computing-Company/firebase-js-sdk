/**
 * @license
 * Copyright 2020 Google LLC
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
// eslint-disable-next-line import/no-extraneous-dependencies
import {
  _FirebaseService,
  _getProvider,
  FirebaseApp,
  getApp
} from '@firebase/app';
import { AppCheckInternalComponentName } from '@firebase/app-check-interop-types';
import { FirebaseAuthInternalName } from '@firebase/auth-interop-types';
import { Provider } from '@firebase/component';
import {
  getModularInstance,
  createMockUserToken,
  deepEqual,
  EmulatorMockTokenOptions,
  getDefaultEmulatorHostnameAndPort,
  isCloudWorkstation,
  pingServer
} from '@firebase/util';

import { AppCheckTokenProvider } from '../core/AppCheckTokenProvider';
import {
  AuthTokenProvider,
  EmulatorTokenProvider,
  FirebaseAuthTokenProvider
} from '../core/AuthTokenProvider';
import { PersistenceManager } from '../core/Persistence';
import {
  Repo,
  repoCancelPendingSeedRestores,
  repoDispose,
  repoInterrupt,
  ListenOutcome,
  repoOnListenOutcome,
  repoNotifyPersistenceAuthScope,
  repoResume,
  repoStart
} from '../core/Repo';
import { RepoInfo, RepoInfoEmulatorOptions } from '../core/RepoInfo';
import { stampMaterializedValue } from '../core/ServerCacheSeed';
import { ChildrenNode } from '../core/snap/ChildrenNode';
import { PRIORITY_INDEX } from '../core/snap/indexes/PriorityIndex';
import { Node } from '../core/snap/Node';
import { parseRepoInfo } from '../core/util/libs/parser';
import { newEmptyPath, Path, pathIsEmpty } from '../core/util/Path';
import {
  warn,
  fatal,
  log,
  enableLogging as enableLoggingImpl
} from '../core/util/util';
import { validateRootPathString, validateUrl } from '../core/util/validation';
import { yieldMacrotask } from '../core/util/yieldMacrotask';
import { BrowserPollConnection } from '../realtime/BrowserPollConnection';
import { TransportManager } from '../realtime/TransportManager';
import { WebSocketConnection } from '../realtime/WebSocketConnection';

import { ReferenceImpl } from './Reference_impl';

export { EmulatorMockTokenOptions } from '@firebase/util';
/**
 * This variable is also defined in the firebase Node.js Admin SDK. Before
 * modifying this definition, consult the definition in:
 *
 * https://github.com/firebase/firebase-admin-node
 *
 * and make sure the two are consistent.
 */
const FIREBASE_DATABASE_EMULATOR_HOST_VAR = 'FIREBASE_DATABASE_EMULATOR_HOST';

/**
 * Creates and caches `Repo` instances.
 */
const repos: {
  [appName: string]: {
    [dbUrl: string]: Repo;
  };
} = {};

/**
 * If true, any new `Repo` will be created to use `ReadonlyRestClient` (for testing purposes).
 */
let useRestClient = false;

/**
 * Update an existing `Repo` in place to point to a new host/port.
 */
function repoManagerApplyEmulatorSettings(
  repo: Repo,
  hostAndPort: string,
  emulatorOptions: RepoInfoEmulatorOptions,
  tokenProvider?: AuthTokenProvider
): void {
  const portIndex = hostAndPort.lastIndexOf(':');
  const host = hostAndPort.substring(0, portIndex);
  const useSsl = isCloudWorkstation(host);
  repo.repoInfo_ = new RepoInfo(
    hostAndPort,
    /* secure= */ useSsl,
    repo.repoInfo_.namespace,
    repo.repoInfo_.webSocketOnly,
    repo.repoInfo_.nodeAdmin,
    repo.repoInfo_.persistenceKey,
    repo.repoInfo_.includeNamespaceInQueryParams,
    /*isUsingEmulator=*/ true,
    emulatorOptions
  );

  if (tokenProvider) {
    repo.authTokenProvider_ = tokenProvider;
  }
}

/**
 * This function should only ever be called to CREATE a new database instance.
 * @internal
 */
export function repoManagerDatabaseFromApp(
  app: FirebaseApp,
  authProvider: Provider<FirebaseAuthInternalName>,
  appCheckProvider?: Provider<AppCheckInternalComponentName>,
  url?: string,
  nodeAdmin?: boolean,
  instance?: string
): Database {
  let dbUrl: string | undefined = url || app.options.databaseURL;
  if (dbUrl === undefined) {
    if (!app.options.projectId) {
      fatal(
        "Can't determine Firebase Database URL. Be sure to include " +
          ' a Project ID when calling firebase.initializeApp().'
      );
    }

    log('Using default host for project ', app.options.projectId);
    dbUrl = `${app.options.projectId}-default-rtdb.firebaseio.com`;
  }

  let parsedUrl = parseRepoInfo(dbUrl, nodeAdmin);
  let repoInfo = parsedUrl.repoInfo;

  let isEmulator: boolean;

  let dbEmulatorHost: string | undefined = undefined;
  if (typeof process !== 'undefined' && process.env) {
    dbEmulatorHost = process.env[FIREBASE_DATABASE_EMULATOR_HOST_VAR];
  }

  if (dbEmulatorHost) {
    isEmulator = true;
    dbUrl = `http://${dbEmulatorHost}?ns=${repoInfo.namespace}`;
    parsedUrl = parseRepoInfo(dbUrl, nodeAdmin);
    repoInfo = parsedUrl.repoInfo;
  } else {
    isEmulator = !parsedUrl.repoInfo.secure;
  }

  if (instance !== undefined) {
    // The persistence key separates the repo, its cache and its persisted
    // records from every other instance of the same URL; the wire target is
    // unchanged.
    repoInfo = new RepoInfo(
      repoInfo.host,
      repoInfo.secure,
      repoInfo.namespace,
      repoInfo.webSocketOnly,
      repoInfo.nodeAdmin,
      instance,
      repoInfo.includeNamespaceInQueryParams,
      repoInfo.isUsingEmulator,
      repoInfo.emulatorOptions
    );
  }

  const authTokenProvider =
    nodeAdmin && isEmulator
      ? new EmulatorTokenProvider(EmulatorTokenProvider.OWNER)
      : new FirebaseAuthTokenProvider(app.name, app.options, authProvider);

  validateUrl('Invalid Firebase Database URL', parsedUrl);
  if (!pathIsEmpty(parsedUrl.path)) {
    fatal(
      'Database URL must point to the root of a Firebase Database ' +
        '(not including a child path).'
    );
  }

  const repo = repoManagerCreateRepo(
    repoInfo,
    app,
    authTokenProvider,
    new AppCheckTokenProvider(app, appCheckProvider)
  );
  return new Database(repo, app);
}

/**
 * Remove the repo and make sure it is disconnected.
 *
 */
function repoManagerDeleteRepo(repo: Repo, appName: string): void {
  const appRepos = repos[appName];
  // This should never happen...
  if (!appRepos || appRepos[repo.key] !== repo) {
    fatal(`Database ${appName}(${repo.repoInfo_}) has already been deleted.`);
  }
  repoDispose(repo);
  delete appRepos[repo.key];
}

/**
 * Ensures a repo doesn't already exist and then creates one using the
 * provided app.
 *
 * @param repoInfo - The metadata about the Repo
 * @returns The Repo object for the specified server / repoName.
 */
function repoManagerCreateRepo(
  repoInfo: RepoInfo,
  app: FirebaseApp,
  authTokenProvider: AuthTokenProvider,
  appCheckProvider: AppCheckTokenProvider
): Repo {
  let appRepos = repos[app.name];

  if (!appRepos) {
    appRepos = {};
    repos[app.name] = appRepos;
  }

  let repo = appRepos[repoInfo.toString()];
  if (repo) {
    fatal(
      'Database initialized multiple times. Please make sure the format of the database URL matches with each database() call.'
    );
  }
  repo = new Repo(repoInfo, useRestClient, authTokenProvider, appCheckProvider);
  appRepos[repoInfo.toString()] = repo;

  return repo;
}

/**
 * Forces us to use ReadonlyRestClient instead of PersistentConnection for new Repos.
 */
export function repoManagerForceRestClient(forceRestClient: boolean): void {
  useRestClient = forceRestClient;
}

/**
 * Class representing a Firebase Realtime Database.
 */
export class Database implements _FirebaseService {
  /** Represents a `Database` instance. */
  readonly 'type' = 'database';

  /** Track if the instance has been used (root or repo accessed) */
  _instanceStarted: boolean = false;

  /** Backing state for root_ */
  private _rootInternal?: ReferenceImpl;

  /** @hideconstructor */
  constructor(
    public _repoInternal: Repo,
    /** The {@link @firebase/app#FirebaseApp} associated with this Realtime Database instance. */
    readonly app: FirebaseApp
  ) {}

  get _repo(): Repo {
    if (!this._instanceStarted) {
      repoStart(
        this._repoInternal,
        this.app.options.appId,
        this.app.options['databaseAuthVariableOverride']
      );
      this._instanceStarted = true;
    }
    return this._repoInternal;
  }

  get _root(): ReferenceImpl {
    if (!this._rootInternal) {
      this._rootInternal = new ReferenceImpl(this._repo, newEmptyPath());
    }
    return this._rootInternal;
  }

  _delete(): Promise<void> {
    if (this._rootInternal !== null) {
      repoManagerDeleteRepo(this._repo, this.app.name);
      this._repoInternal = null;
      this._rootInternal = null;
    }
    return Promise.resolve();
  }

  _checkNotDeleted(apiName: string) {
    if (this._rootInternal === null) {
      fatal('Cannot call ' + apiName + ' on a deleted database.');
    }
  }
}

function checkTransportInit() {
  if (TransportManager.IS_TRANSPORT_INITIALIZED) {
    warn(
      'Transport has already been initialized. Please call this function before calling ref or setting up a listener'
    );
  }
}

/**
 * Force the use of websockets instead of longPolling.
 */
export function forceWebSockets() {
  checkTransportInit();
  BrowserPollConnection.forceDisallow();
}

/**
 * Force the use of longPolling instead of websockets. This will be ignored if websocket protocol is used in databaseURL.
 */
export function forceLongPolling() {
  checkTransportInit();
  WebSocketConnection.forceDisallow();
  BrowserPollConnection.forceAllow();
}

/**
 * Returns the instance of the Realtime Database SDK that is associated with the provided
 * {@link @firebase/app#FirebaseApp}. Initializes a new instance with default settings if
 * no instance exists or if the existing instance uses a custom database URL.
 *
 * @param app - The {@link @firebase/app#FirebaseApp} instance that the returned Realtime
 * Database instance is associated with.
 * @param url - The URL of the Realtime Database instance to connect to. If not
 * provided, the SDK connects to the default instance of the Firebase App.
 * @param instance - Names an additional, independent connection to the same
 * database (letters, digits, `_` and `-`). Each named instance has its own
 * connection, local cache and persistence namespace, and shares the app's
 * Auth and App Check. The same app, URL and name return the same instance.
 * @returns The `Database` instance of the provided app.
 */
export function getDatabase(
  app: FirebaseApp = getApp(),
  url?: string,
  instance?: string
): Database {
  const provider = _getProvider(app, 'database');
  let db: Database;
  if (instance === undefined) {
    db = provider.getImmediate({ identifier: url }) as Database;
  } else {
    if (!/^[A-Za-z0-9_-]+$/.test(instance)) {
      fatal(
        'Database instance names may contain only letters, digits, "_" and "-".'
      );
    }
    const identifier = `${url ?? ''}<${instance}>`;
    db = (
      provider.isInitialized(identifier)
        ? provider.getImmediate({ identifier })
        : provider.initialize({
            instanceIdentifier: identifier,
            options: { url, instance }
          })
    ) as Database;
  }
  if (!db._instanceStarted) {
    const emulator = getDefaultEmulatorHostnameAndPort('database');
    if (emulator) {
      connectDatabaseEmulator(db, ...emulator);
    }
  }
  return db;
}

/**
 * Modify the provided instance to communicate with the Realtime Database
 * emulator.
 *
 * <p>Note: This method must be called before performing any other operation.
 *
 * @param db - The instance to modify.
 * @param host - The emulator host (ex: localhost)
 * @param port - The emulator port (ex: 8080)
 * @param options.mockUserToken - the mock auth token to use for unit testing Security Rules
 */
export function connectDatabaseEmulator(
  db: Database,
  host: string,
  port: number,
  options: {
    mockUserToken?: EmulatorMockTokenOptions | string;
  } = {}
): void {
  db = getModularInstance(db);
  db._checkNotDeleted('useEmulator');

  const hostAndPort = `${host}:${port}`;
  const repo = db._repoInternal;
  if (db._instanceStarted) {
    // If the instance has already been started, then silenty fail if this function is called again
    // with the same parameters. If the parameters differ then assert.
    if (
      hostAndPort === db._repoInternal.repoInfo_.host &&
      deepEqual(options, repo.repoInfo_.emulatorOptions)
    ) {
      return;
    }
    fatal(
      'connectDatabaseEmulator() cannot initialize or alter the emulator configuration after the database instance has started.'
    );
  }

  let tokenProvider: EmulatorTokenProvider | undefined = undefined;
  if (repo.repoInfo_.nodeAdmin) {
    if (options.mockUserToken) {
      fatal(
        'mockUserToken is not supported by the Admin SDK. For client access with mock users, please use the "firebase" package instead of "firebase-admin".'
      );
    }
    tokenProvider = new EmulatorTokenProvider(EmulatorTokenProvider.OWNER);
  } else if (options.mockUserToken) {
    const token =
      typeof options.mockUserToken === 'string'
        ? options.mockUserToken
        : createMockUserToken(options.mockUserToken, db.app.options.projectId);
    tokenProvider = new EmulatorTokenProvider(token);
  }

  // Workaround to get cookies in Firebase Studio
  if (isCloudWorkstation(host)) {
    void pingServer(host);
  }

  // Modify the repo to apply emulator settings
  repoManagerApplyEmulatorSettings(repo, hostAndPort, options, tokenProvider);

  // Persistence enabled before this call captured the production URL as its
  // storage prefix; rebind it to the emulator's so emulator sessions never
  // restore production records or write emulator data under the production
  // namespace. (Emulator config only happens pre-start, so no listens or
  // tracked roots exist yet.)
  if (repo.persistence_ !== null) {
    repo.persistence_ = repo.persistence_.rebindTo(repo.repoInfo_.toString());
  }
}

/**
 * Disconnects from the server (all Database operations will be completed
 * offline).
 *
 * The client automatically maintains a persistent connection to the Database
 * server, which will remain active indefinitely and reconnect when
 * disconnected. However, the `goOffline()` and `goOnline()` methods may be used
 * to control the client connection in cases where a persistent connection is
 * undesirable.
 *
 * While offline, the client will no longer receive data updates from the
 * Database. However, all Database operations performed locally will continue to
 * immediately fire events, allowing your application to continue behaving
 * normally. Additionally, each operation performed locally will automatically
 * be queued and retried upon reconnection to the Database server.
 *
 * To reconnect to the Database and begin receiving remote events, see
 * `goOnline()`.
 *
 * @param db - The instance to disconnect.
 */
export function goOffline(db: Database): void {
  db = getModularInstance(db);
  db._checkNotDeleted('goOffline');
  repoInterrupt(db._repo);
}

/**
 * Per-child work units charged per main-thread slice of the peek walk (one
 * charge per child pulled from a node's iterator and per array-coercion
 * copy). Sized so one slice stays well inside a frame budget on mobile
 * hardware while keeping the total slice count (and its scheduling overhead)
 * low on large workspaces.
 * @internal
 */
export const _PEEK_MATERIALIZE_SLICE_VISITS = 4000;

// ChildrenNode.val()'s integer-key grammar (private there; replicated for the
// sliced walk's array coercion, which must match val() exactly).
const PEEK_INTEGER_REGEXP = /^(0|[1-9]\d*)$/;

/**
 * Materializes `node` to the exact JS value `node.val()` returns — same child
 * ordering (PRIORITY_INDEX), same array coercion, same leaf semantics — in
 * yielded slices under one budget invariant: EVERY per-child unit of work
 * (a child pulled from a node's lazy iterator, an array-coercion copy)
 * charges the shared slice budget, and no uncharged loop is unbounded. After
 * _PEEK_MATERIALIZE_SLICE_VISITS charges the walk yields a macrotask so the
 * main thread can paint and GC.
 *
 * Children are pulled from ChildrenNode.getIterator(PRIORITY_INDEX) — the
 * identical resolveIndex_ order forEachChild/val() traverse — one at a time,
 * so a wide flat node never enumerates (or buffers) its whole child set
 * between two yields. An eager per-node child copy would itself be the
 * unbounded synchronous walk this function exists to prevent.
 *
 * Why not node.val(): the pre-auth peek materializes the ENTIRE persisted
 * workspace at boot, and one synchronous walk over a large root is a
 * multi-second main-thread block plus an allocation spike at exactly the
 * moment mobile WebKit is quickest to kill the page. The IndexedDB decode
 * before this point is already sliced (decodeFragmentsSliced_); this closes
 * the remaining monolithic walk on the boot path.
 */
async function materializeNodeSliced(node: Node): Promise<unknown> {
  let visitsSinceYield = 0;
  const walk = async (current: Node): Promise<unknown> => {
    if (current.isLeafNode()) {
      return current.val();
    }
    if (current.isEmpty()) {
      return null;
    }
    // Lazy child iteration: same PRIORITY_INDEX order as forEachChild (both
    // resolve the identical index), pulled one child per budget charge.
    const iterator = (current as ChildrenNode).getIterator(PRIORITY_INDEX);
    const obj: Record<string, unknown> = {};
    let numKeys = 0;
    let maxKey = 0;
    let allIntegerKeys = true;
    let child = iterator.getNext();
    while (child !== null) {
      if (++visitsSinceYield >= _PEEK_MATERIALIZE_SLICE_VISITS) {
        visitsSinceYield = 0;
        await yieldMacrotask();
      }
      const key = child.name;
      // Inline leaves: a promise per leaf (via recursion) would dominate
      // allocation on exactly the wide flat collections this bounds.
      obj[key] = child.node.isLeafNode()
        ? child.node.val()
        : await walk(child.node);
      numKeys++;
      // charCode fast-reject mirrors ChildrenNode.val().
      if (
        allIntegerKeys &&
        key.charCodeAt(0) >= 48 /* '0' */ &&
        key.charCodeAt(0) <= 57 /* '9' */ &&
        PEEK_INTEGER_REGEXP.test(key)
      ) {
        maxKey = Math.max(maxKey, Number(key));
      } else {
        allIntegerKeys = false;
      }
      child = iterator.getNext();
    }
    if (allIntegerKeys && maxKey < 2 * numKeys) {
      const array: unknown[] = [];
      // eslint-disable-next-line guard-for-in
      for (const key in obj) {
        // Charged like any other per-child unit: a huge dense array must not
        // replay its whole length in one uncharged task after the last yield.
        if (++visitsSinceYield >= _PEEK_MATERIALIZE_SLICE_VISITS) {
          visitsSinceYield = 0;
          await yieldMacrotask();
        }
        array[key as unknown as number] = obj[key];
      }
      return array;
    }
    return obj;
  };
  return walk(node);
}

/**
 * Reads the exact persisted server cache root at `path` WITHOUT attaching a
 * listener — the pre-auth boot peek: apps that paint an optimistic shell before sign-in
 * completes can render the persisted tree, then let the real (authenticated)
 * listener attach and reconcile. Resolves null when persistence is disabled,
 * nothing is stored, or the record expired.
 *
 * @public
 */
export function getPersistedValue(
  db: Database,
  pathString: string,
  expectedAuthScope: string | null = null
): Promise<unknown | null> {
  db = getModularInstance(db);
  db._checkNotDeleted('getPersistedValue');
  validateRootPathString('getPersistedValue', 'path', pathString, false);
  // _repoInternal, not the _repo getter: the boot peek runs before sign-in,
  // and reading a stored record must not start the instance (which would
  // lock out later transport/emulator configuration).
  const repo = db._repoInternal;
  const persistence = repo.persistence_;
  if (persistence === null) {
    return Promise.resolve(null);
  }
  // Prime the manager with the trusted expected identity so the later auth
  // callback for that same user can reuse this physical decode. A different
  // real auth uid changes scope and cancels it before any listener consumes
  // it. Priming is NOT app confirmation (confirmedByApp=false): until real
  // auth confirms this scope via setPersistenceAuthScope, the peek's decoded
  // tree is retained under the long pre-auth backstop instead of the short
  // handoff grace — auth hydration can be arbitrarily slow, and expiring the
  // handoff before it completes forces a full second restore alongside the
  // first (the double-tree boot-memory spike).
  if (expectedAuthScope !== null) {
    persistence.setAuthScope(expectedAuthScope, false);
  }
  // Exact-root by design: callers peek the same path they are about to
  // listen to. This lets the authenticated listener consume the same decoded
  // Node and prevents a fresher ancestor record from being mistaken for the
  // exact listener's initial replay.
  const normalizedPath = new Path(pathString).toString();
  // peek() revalidates the identity scope when its record promise resolves,
  // but the sliced walk below opens a multi-macrotask window AFTER that
  // check. Capture the generation here and re-check once the walk is done,
  // so a scope switch or sign-out mid-walk invalidates this peek exactly
  // like one that lands before resolution — a public-API caller must never
  // receive the previous account's cached tree.
  const authGeneration = persistence.authGeneration();
  return persistence
    .peek(normalizedPath, expectedAuthScope)
    .then(async (record): Promise<unknown | null> => {
      if (record === null) {
        return null;
      }
      // Sliced val(): identical result, but the walk yields macrotasks so a
      // large workspace cannot block boot in one multi-second task.
      const value = await materializeNodeSliced(record.node);
      if (persistence.authGeneration() !== authGeneration) {
        return null;
      }
      // One-boot materialization handoff (see ServerCacheSeed), installed
      // ATOMICALLY after the walk and only while THE read that decoded this
      // exact node is still retained for a future listener join — the only
      // window with a consumer. Identity-bound (record.node, not just the
      // path): a listener consuming the read mid-walk, or a replacement
      // peek retained since, must leave zero stamps behind — a stamp
      // without a taker pins a full JS copy of its subtree for the session.
      // When the check fails, the joined/next listener simply
      // re-materializes via val(), the ordinary cold path.
      //
      // This pass is deliberately synchronous (not budget-charged): it
      // allocates nothing — the values already live in `value` — and its
      // per-child cost is a WeakMap set for object children only
      // (stampMaterializedValue ignores primitives itself), strictly
      // cheaper than the listener replay burst over the same children.
      // Charging it would reopen the mid-pass interleaving the atomicity
      // exists to prevent.
      if (
        value !== null &&
        typeof value === 'object' &&
        persistence.hasRetainedPeek(normalizedPath, record.node)
      ) {
        const byKey = value as Record<string, unknown>;
        record.node.forEachChild(PRIORITY_INDEX, (key, childNode) => {
          stampMaterializedValue(childNode, byKey[key]);
        });
        stampMaterializedValue(record.node, value);
      }
      return value;
    });
}

/**
 * Enables client-side persistence of the server cache for this Database
 * instance (see core/Persistence.ts): listened roots are stored in IndexedDB
 * and restored on the next startup, where they paint immediately and
 * revalidate with the server via the hash protocol — an unchanged tree costs
 * a handshake, a changed one costs range-merge deltas.
 *
 * Must be called before the first listener attaches (matching the mobile
 * SDKs' setPersistenceEnabled contract); listens attached earlier simply
 * bypass persistence. No-ops where IndexedDB is unavailable.
 *
 * Passing {@link PersistenceSettings} enables persistence with those cache
 * sizes.
 *
 * @public
 */
export function setPersistenceEnabled(
  db: Database,
  enabled: boolean | PersistenceSettings
): void {
  db = getModularInstance(db);
  db._checkNotDeleted('setPersistenceEnabled');
  if (db._instanceStarted) {
    fatal(
      'setPersistenceEnabled() must be called before the first Database operation.'
    );
  }
  // _repoInternal, not the _repo getter: configuration must not start the
  // instance, or a later connectDatabaseEmulator() would refuse to run.
  const repo = db._repoInternal;
  if (enabled) {
    if (repo.persistence_ === null) {
      repo.persistence_ = new PersistenceManager(repo.repoInfo_.toString());
    }
    if (typeof enabled === 'object') {
      repo.persistence_.setCacheLimits(enabled);
    }
  } else {
    if (repo.persistence_ !== null) {
      repoCancelPendingSeedRestores(repo);
      repo.persistence_.dispose();
      repo.persistence_ = null;
    }
  }
}

/**
 * Cache sizes for {@link setPersistenceEnabled}.
 * @public
 */
export interface PersistenceSettings {
  /**
   * Bytes for the ordinary (unpinned) roots together; past it the least
   * recently opened ones are evicted. Default 100 MiB.
   */
  cacheSizeBytes?: number;
  /**
   * Bytes for roots listened with `{ persistent: { priority: 'pinned' } }`,
   * kept separately from the ordinary pool. Default 300 MiB.
   */
  pinnedCacheSizeBytes?: number;
}

/**
 * Sets the identity scope used to read and write persisted cache records.
 * @public
 */
export function setPersistenceAuthScope(
  db: Database,
  scope: string | null
): void {
  db = getModularInstance(db);
  db._checkNotDeleted('setPersistenceAuthScope');
  const repo = db._repoInternal;
  const persistenceWasScoped =
    repo.persistence_?.isAuthScopeConfigured() ?? false;
  if (repo.persistence_?.setAuthScope(scope) && persistenceWasScoped) {
    repoCancelPendingSeedRestores(repo);
  }
  const scopeChanged = repo.persistenceAuthScope_ !== scope;
  repo.persistenceAuthScope_ = scope;
  if (scopeChanged || (!persistenceWasScoped && repo.persistence_ !== null)) {
    repoNotifyPersistenceAuthScope(repo);
  }
}

/**
 * Observes the restore/cold/fallback state and server certification of the
 * default listen covering this path. Observers survive internal wire-listen
 * replacement until unsubscribed. Progress ends when that listen responds;
 * subsequent live updates do not reopen it. A covering ancestor's outcome
 * describes the whole ancestor listen, including its mode and byte count.
 *
 * @public
 */
export function onListenOutcome(
  db: Database,
  pathString: string,
  callback: (outcome: ListenOutcome) => void
): () => void {
  db = getModularInstance(db);
  db._checkNotDeleted('onListenOutcome');
  validateRootPathString('onListenOutcome', 'path', pathString, false);
  return repoOnListenOutcome(
    db._repoInternal,
    new Path(pathString).toString(),
    callback
  );
}

/**
 * Reconnects to the server and synchronizes the offline Database state
 * with the server state.
 *
 * This method should be used after disabling the active connection with
 * `goOffline()`. Once reconnected, the client will transmit the proper data
 * and fire the appropriate events so that your client "catches up"
 * automatically.
 *
 * @param db - The instance to reconnect.
 */
export function goOnline(db: Database): void {
  db = getModularInstance(db);
  db._checkNotDeleted('goOnline');
  repoResume(db._repo);
}

/**
 * Logs debugging information to the console.
 *
 * @param enabled - Enables logging if `true`, disables logging if `false`.
 * @param persistent - Remembers the logging state between page refreshes if
 * `true`.
 */
export function enableLogging(enabled: boolean, persistent?: boolean);

/**
 * Logs debugging information to the console.
 *
 * @param logger - A custom logger function to control how things get logged.
 */
export function enableLogging(logger: (message: string) => unknown);

export function enableLogging(
  logger: boolean | ((message: string) => unknown),
  persistent?: boolean
): void {
  enableLoggingImpl(logger, persistent);
}
