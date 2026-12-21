# Changelog

All notable changes to the Synthigy engine. Releases before 0.3.0 are
described in their [GitHub release notes](https://github.com/synthigy/synthigy/releases).

## [0.7.3] - 2026-12-21

### Added
- **Stream heartbeat.** `POST /data/subscription/ping?stream=<id>` answers `200 {"ok": true}`, `404 STREAM_NOT_FOUND` or `401`.
  A stream that pings is no longer closed after 15 minutes; one silent for 5 minutes is closed by a sweeper. A stream that
  never pings keeps the 15-minute close, so older SDKs work unchanged.
- **Upload limit.** `SYNTHIGY_FILES_MAX_BYTES` (2 GB unless set) caps one file upload; a larger one gets
  `413 FILE_TOO_LARGE`, at once when its `Content-Length` says so, otherwise as soon as it passes the limit.
  Before, the Enso and Jetty servers stored an upload of any size.

### Changed
- **An App's redirect entries no longer outlive its old names.** An entry on another name the engine serves
  (under the Apps domain or the engine's host, same scheme and port) that is not one of the App's hostnames is
  dropped, and its paths move to the App's current hostnames. The engine also records the hostnames it applied
  (`followedHosts` in the OAuth client's settings), so entries on a name the App left, the App's own domain or
  a customer's, follow it even when the change happened while the App was stopped or before a redeploy, and
  after a change of the Apps domain. Entries an admin added on other names stay. When an App leaves names,
  a warning names them: callback URLs registered outside Synthigy may still point there.

### Fixed
- **A JSON body over 32 MB is refused unread** with `413 BODY_TOO_LARGE`, at once when its `Content-Length`
  says so. The body was read whole into memory first. `/files` uploads keep their own limit.

## [0.7.2] - 2026-12-19

### Changed
- **One client cannot starve the others.** While the engine is busy, one client (a user, or a confidential
  client calling with its own token) has at most a quarter of the engine's request slots and of the heavy-read
  lane; past that it gets `503` with `Retry-After` at once, and other clients keep their turn. An idle engine
  still serves one client at full speed. A confidential client serving many users should act through their
  sessions (`acting_sid`): each user then counts on their own.

## [0.7.1] — 2026-12-18

### Fixed
- **SQLite writes up to 17x faster.** The engine never gathered planner statistics, so the row-level
  security check on every write could take a full scan. Statistics are now refreshed at boot and every hour,
  only for tables whose statistics are missing or stale.

### Changed
- **Heavy reads queue in their own lane.** The engine keeps a running average cost per XSQL document; a
  request with reads that cost 25 ms or more takes one lane slot per such read, and the lane holds half the
  database pool. Cheap reads and writes keep flowing while dashboards run; a heavy request past the lane's
  wait budget gets `503` with `Retry-After`.
- **Reads stop after 10 s.** `search`, `get`, `search-tree`, `get-tree` and `sql-template` past 10 s of
  engine time end with `TIMEOUT`; time spent waiting for a connection does not count. Writes and deploys are
  never cut off.
- **`SQLITE_POOL_SIZE` defaults to 16** (was 8). SQLite writes use their own connection, outside that pool.
- An XSQL document whose average cost passes 500 ms is logged once as slow.

## [0.7.0] — 2026-12-16

### Added
- **History `since` pages by `seq`.** `since` takes `seq` (rows after it, `cursor` now optional, both combine)
  and orders by it; a full page ends on a whole change, so paging by the last row's `seq` reaches every row
  once even when one write stamps many rows with the same time. A non-integer `seq` is `INVALID_SEQ`.

### Breaking
- **Acting as a user is session-only.** `acting_as`, `X-Acting-As` and the client
  setting `trusted` are gone. A confidential client acts as the user of a
  session by naming its id: `acting_sid` on `/data` (and on subscription items),
  `X-Acting-Session` on `/files`. The engine checks that the session is active,
  belongs to the client's user pool and may read the records, and refuses with
  `SESSION_NOT_FOUND`, `SESSION_INACTIVE`, `SESSION_CLIENT_MISMATCH`,
  `RECORD_NOT_READABLE`, `USER_TOKEN_FORBIDDEN` or `TARGET_FORBIDDEN`. An old
  `acting_as` or `X-Acting-As` is refused with 400 `ACTING_AS_REMOVED`, not
  translated. Needs the SDKs of the 0.7.0 line.
- **Every bundle is a runnable jar.** A bundle's `Main-Class` is `synthigy.main`:
  `java -jar synthigy-<bundle>.jar` starts the full engine, `… bare` the bare
  profile. Run under the portal, it waits for the portal to start it. Needs the
  portal of the 0.7.0 line; older portals cannot launch these jars.
- **`SYNTHIGY_REQUIRE` and `SYNTHIGY_MODULES` are gone.** A jar that adds code to
  the engine has its own main namespace: it requires that code and calls
  `synthigy.main/run` with the modules to start (see [Embedded](docs/EMBEDDED.md)).
  A namespace that does not load stops the JVM at startup instead of being
  reported and skipped.
- **The server adapters have no `-main`.** Run `synthigy.main` instead.
- **The supervision verb `server.stop` is gone.** The portal stops the engine
  by ending its process.
- **`SYNTHIGY_HTTPKIT_MAX_BODY` is gone.** The http-kit adapter caps a request
  body at 25 MB.
- **Five more settings are gone.** `SYNTHIGY_LOG_LEVEL` (the engine boots at
  `info`; set levels in the portal's Logging panel), `SQLITE_SYNCHRONOUS` (SQLite always runs
  `NORMAL` with WAL), `SYNTHIGY_AUDIT_ALL` (audit follows the model),
  `SYNTHIGY_LOG_NS` (set namespace levels at runtime) and
  `SYNTHIGY_FILES_ZIP_MAX_BYTES`/`_ENTRIES` (a zip download holds at most 2 GB
  and 10,000 files).
- **`_maybe` is gone.** It is refused on every level with `BAD_ARGS_SHAPE`, rule
  `args_maybe`. It meant different things on SQLite and PostgreSQL and by the
  order of the keys, and where it was ignored it widened a `purge` to every row
  and made a `slice` cut nothing.

  | Before | Now | XSQL |
  |---|---|---|
  | `{"_maybe": {…}}` on a relation, to keep its parents | the filter directly in the relation's `args`; parents stay unless `_join` is `inner` or `none` | `->rel (…)` |
  | `{"a": …, "_maybe": {"b": …}}` for a or b | `{"_or": [{"a": …}, {"b": …}]}` | `(a … or b …)` |
- **An empty list matches nothing.** `_in: []` returns no rows, and `_nin: []` or
  `_not_in: []` exclude none, at every level: the root, a relation, a nested
  selection and inside `_and`, `_or` and `_not` (`_not` over an empty `_nin`
  matches nothing). An empty list used to be dropped
  as a condition that was not sent, so a filter built from an empty list read
  every row, and a `purge` built from one deleted every row. A read still leaves
  out what was not sent (`{}`, a missing value, `null` on any operator but `_eq`
  and `_neq`, an empty list on any operator but `_in` and `_not_in`); `search-tree`
  and `get-tree` read it the same way, where an empty `_nin` or a missing value
  used to return nothing.
- **`purge` and `slice` refuse a condition without a value, and a call with
  nothing to bound it.** `INVALID_FILTER`, rule `not_sent` for `{}`, a missing
  value, `null` on any operator but `_eq` and `_neq`, an empty `_and`, an `_and`
  or `_or` branch that is `{}` or `null`, a `null` `_limit` or `_offset`; rule
  `unbounded` for a `purge` with no condition and no `_limit`, and for a `slice`
  with no condition on the root or on the relation it cuts (a `_limit` does not
  bound a `slice`). A condition that matches every row is no condition: an empty
  `_nin`, an `_or` with such a branch, `_not` over an empty `_in`. An XSQL filter
  on a field line (`title = "x"`) is a condition, and for a `purge` so is a
  relation with `-rel` or `!rel`.
  Nothing is changed when one is refused. Calls that used to widen to every row
  now fail; send a condition. The rule holds for every caller, embedded code
  included: `synthigy.dataset/purge`, `slice`, `purge-entity` and `slice-entity`
  refuse the same calls as `/data`.
- **XSQL `@purge` and `@slice` refuse an optional parameter `?name?`.** A left-out
  parameter dropped its condition and the call acted on more rows than asked.
  Reported as `PARAM_OPTIONAL_IN_DELETE` in the editor, by the code generator
  (with file, line and column) and by `POST /lint` with `op` `purge` or `slice`;
  over `/data` it arrives as `XSQL_PARSE_ERROR` with that diagnostic. Make the
  parameter required or give it a default. `@search`, `@get` and `@claim` keep
  optional parameters.
- **`_order_by` is checked before the query runs.** A key that is not an attribute,
  an operation alias or a relation is `UNKNOWN_ATTRIBUTE` (it was a database error,
  `SCHEMA_DRIFT` or `DB_ERROR`). A relation or reference given a plain direction, or
  an attribute given a field map, is `INVALID_ORDER` (a selected relation was
  `INTERNAL_ERROR`). A reference attribute (`created_by`, any `user` attribute) is no
  longer a sort key; sort by a field of it.
- **Sharing a folder with an unknown user or group is refused.** `POST
  /files/folders/<xid>/share` answers 400 `UNKNOWN_GRANTEE`; it created an empty User
  or User Group row for the unknown xid.

### Changed
- **Live events keep their values per group.** A stream that holds an acting
  session gets only signals for the records that session subscribed to; the
  stream's own subscriptions keep `before`/`after` (after the read check), also
  on the same stream. It used to be signal-only for every record as soon as one
  session was held.
- **A failed start ends the process when the server did not start.** `java -jar`
  without the portal exits with code 1 when the server module, or anything
  before it, fails, with the cause on stderr. A module after it (Console, Files,
  Apps) that fails is logged and the engine runs without it; it used to stay up
  silently for every failure, with nothing for a supervisor to see.
- **A stopping engine shuts its modules down.** SIGTERM, the portal's stop and
  the `shutdown` verb run the same stop as a normal one: the audit writer and
  the log store drain and the database closes, within 8 seconds. A module that
  fails to stop no longer keeps the rest from stopping. Where the portal ends the
  process outright (Windows), nothing runs.
- **An unknown profile prints one line.** `java -jar … foo` answers
  `Unknown profile foo; valid: bare, full` and exits with code 2, not a stack
  trace.
- **A nested `_limit` or `_offset` reads only the rows it returns.** The engine
  used to rank every child of every parent and cut afterwards, so a board of 20
  tasks per project cost as much as reading all of them: one project with
  100,000 tasks made that read take 100-420 ms. Each parent now gets its own
  ordered `LIMIT`, after the read guard and the filters, with the same rows in the
  same order: 2-5 ms on SQLite and Postgres. On Postgres the tree calls
  (`search-entity-tree`, `get-entity-tree`) can be slower for one huge parent
  ordered by an unindexed column.
- **A `_limit` or `_offset` that is not a non-negative integer is refused on every
  level.** It fails with `BAD_ARGS_SHAPE` on a nested level and in embedded calls
  too, the way `/data` already refused it at the root. On a nested level a
  negative number used to return no rows, a string, boolean, list or map failed
  with an internal error, and a float was cut to a whole number (`2.5` ran as
  `LIMIT 2`).

### Fixed
- **SQLite returned a self relation nobody asked for.** Every read of an entity
  with a self relation (a `parent`) added it to each row, following the chain
  through the rows already read. A read now returns it only when the selection
  names it, to the depth it names, as on PostgreSQL. A row with no parent has
  no `parent` key on either engine (SQLite answered `{}`).
- **On PostgreSQL a nested selection could not sort through a relation.** An
  `_order_by` on a related field (`tasks: {_order_by: {notes: {stars: desc}}}`)
  failed with `SCHEMA_DRIFT`, and one on a reference label
  (`{owner: {display_name: asc}}`) sorted by the reference's id instead of its
  label. Nested levels now sort the way the root and SQLite do.
- **A condition through a relation that asks for nothing narrowed the read.**
  `owner.xid not in []`, `actors.name in null` or `actors: {}` kept only the rows
  with a related row, and `_not` over them kept only the rows without one; a
  count with such a filter left rows out. They now leave the read as it was, as
  on a field, at the root, in a nested selection, in a count and in XSQL. Ask for
  a related row with `is not null`. Breaking for `{relation: {}}`, which asked
  for a related row.
- **An `_order_by` that names no field was a database error on SQLite.** `[]` or
  `{}` produced `order by` with nothing after it; it is now no order, as on
  PostgreSQL.
- **`_is_not_null: false` matched the rows that are not null.** It ignored its
  value, so a read returned the opposite rows and a `purge` deleted them. It now
  means "is null", as `_is_null: true` does and as it already did on a relation.
- **A `true`/`false` condition scrambled the values of the conditions after it.**
  `{"active": true, "name": {"_eq": "a"}, "type": {"_eq": "b"}}` compared
  `name` with `"b"` and `type` with `"a"`, so a read returned the wrong rows and a
  `purge` deleted them. The column is now also qualified by its table, so a joined
  relation with a column of the same name no longer makes it ambiguous.
- **A malformed value for a relation in `args` is `BAD_ARGS_SHAPE`, not an
  internal error.** A relation named in `args` takes a condition map on the
  related records; a list, a scalar, a number or a bare `null` is refused with
  `BAD_ARGS_SHAPE` (rule `relation_args`) naming the relation. A bare `null`
  used to compile as "has any linked rows"; say `"is_null"` for no linked rows
  and `"is_not_null"` for has linked rows.
- **A malformed tree `on` is `BAD_ARGS_SHAPE`, not an internal error.**
  `search-tree` and `get-tree` take one tree relation in `on`; the op edge now
  casts a relation name once and refuses a list, a map, a number or a boolean
  with `BAD_ARGS_SHAPE` (rule `tree_on`); a null `on` counts as missing, a symbol or
  qualified keyword names its relation, and a bare `on` key in the selection gets
  the relation too. `UNKNOWN_TREE_RELATION` still names a
  relation that is not a tree, and its message no longer crashes on non-string
  values.
- **One SQLite write is one `update` event.** Stamp columns (`Modified On`,
  `Modified By`) set by the stamp trigger fired the entity update trigger a
  second time, so a write produced two events and the second carried a wrong
  `before`. The update trigger now ignores stamp-only changes and reports the
  stamped value in `after`.
- **A forbidden `/files` request is 403, not 500.** A write refusal raised deep
  inside a route escaped as a server error; the top-level handler now answers it
  as the refusal it is.
- **A download link reads ROOT's settings too.** The folder chain a link serves
  from stopped one folder short of ROOT, so Public, Cache and Can Link set on ROOT
  applied to a folder listing but not to a download link. The chain now includes
  ROOT, and a file in ROOT no longer reads every folder.
- **Live events no longer stall under steady writes.** The 100 ms subscription batch restarted on every event, so writes faster than every 100 ms held all `entity/touched` pokes and record events until they stopped. It is now a fixed 100 ms window: noise is still folded, and delivery takes at most ~100 ms.

### Security
- **Errors named entities and relations the caller may not read.** A relation
  subscription to an unknown label (`"User.nope"`) listed every relation of the
  entity, even to a caller refused that entity, and an unknown entity name
  suggested the nearest deployed entity whatever the caller could read. Both now
  name only what the caller can read: no list for an entity the caller cannot
  read, and no hint toward one. An unknown attribute no longer suggests an
  attribute or relation the caller may not read. The internal "not in deployed
  schema" error no longer carries the list of every deployed entity.
- **The `super` scope granted `super: true` to any user who asked for it.** The
  claim was resolved with no principal bound, which counts as the system caller.
  It now checks the roles of the session's user, so only a superuser gets `true`.
- **A client or user without roles read every scope, role and group in 0.6.x.**
  An empty role list was dropped from the query. A client whose service user held
  no role got every scope of its API that some role grants; a user without roles
  or groups got every role and group name in the `roles` and `groups` claims, and
  every id in `roles:xid` and `groups:xid`, the superuser role included. Both
  now get none (see Breaking: an empty list matches nothing).
- **A `_maybe` beside another filter read past row-level security in 0.6.x.**
  On a relation, `{"status": {"_eq": "todo"}, "_maybe": {"prio": {"_gt": 3}}}`
  became `status = 'todo' or prio > 3 and <read guard>`, so the guard held for
  the last condition only. A caller got related rows its guards hide: on SQLite
  in `search`, `get`, the tree calls and `claim`, on PostgreSQL in the tree calls
  and `claim`. The root level, `purge`, `slice` and PostgreSQL `search` and `get`
  were not affected. `_maybe` is now
  refused (see Breaking); `_or` keeps its alternatives in parentheses.
- **A field map under an attribute sorted by it on Postgres, past the read guard.**
  `{"_order_by": {"password": {"x": "asc"}}}` on a to-many child was read as an
  ascending sort by `password`, a sort-and-limit oracle on a field the role may not
  read. Every `_order_by` key is now checked first; this is `INVALID_ORDER`.

## [0.6.6] — 2026-12-01

### Fixed
- **The orphaned-profile cleanup runs on SQLite.** At boot the engine deletes
  profiles no user points to any more; its `DELETE` named the table alias
  without `AS`, which SQLite refuses, so on SQLite the cleanup never ran and
  stranded profiles stayed. It now parses on both backends, and a test holds
  that on each.

## [0.6.4] — 2026-12-01

### Added
- **`landingPath` says where an App's domain opens.** A manifest may name the
  page a link to the App should land on (`landingPath`, default `/`), and
  `app-state` answers it per host as `landing_url` next to `url`, so a link to
  the App's domain opens its front page instead of whatever its root serves.

### Changed
- **The console's bundle is refreshed** (`server/console`): the current
  `tooling.js` from the web components.

## [0.6.2] — 2026-11-30

### Added
- **App State says what the container actually runs at.** `app-state` answers
  the endpoint the container dials (`running.endpoint` — the portal's
  rewritten address, not the URL a browser uses) and its effective limits
  (`limits: memory_mb, cpu_millicores`), both absent when nothing runs, plus
  `written_on`: the time of the client's last state write, so a UI can say
  "failed 12 min ago" without guessing (Synthigy Apps model 0.3.14).

### Changed
- **The App Configuration is the cap.** A set configuration value is what the
  container runs at; the image's ask is only the default when there is none
  (engine defaults stay 256 MB / 500 m). Raising a configuration and
  restarting now grants the container more — before, the configuration was
  only a ceiling and a noisy App had no runtime remedy short of re-publishing
  its image. An image asking above the configuration still refuses to start,
  and a configuration change now reports `restartNeeded.limits`, which the
  Apps UI's "Save and restart" acts on.

### Fixed
- A crashed App restarts on its image with a secret the engine mints — its
  swept container left nothing to inherit (`NO_TOKEN` was the old outcome).
- Failed starts are honest: a failed restart says "The App still runs as it
  was" only when the previous container survived, "The App did not start" with
  a failed status otherwise, and a failed start clears the old crash record
  instead of reading as a live retry loop ("retry 3 · next <gone>").

### Changed
- **New sign-in, device, status and account pages.** Every built-in OAuth page
  has the new look: a card anchored from the top, the instance name and
  address above it, and the Synthigy mark bottom left. The account page has two
  columns and lists every sign-in method you can link; picking one asks you to
  confirm it's you, then goes straight on to linking it. Nothing on these pages
  moves when a message appears or a button is busy. Custom login pages built on
  `login.css` need the new markup: see the example login page.
- Signing out with no `post_logout_redirect_uri` shows a signed-out page
  (it answered with the text "User logged out!").

### Removed
- Environment variables that only tuned internals now use their defaults:
  `SYNTHIGY_LOG_HOST` (use `SYNTHIGY_NODE_ID`), `SYNTHIGY_LOG_RING_SIZE`,
  `SYNTHIGY_AUDIT_RING_SIZE`, `SYNTHIGY_LOG_POLL_INTERVAL_MS`,
  `SYNTHIGY_SERVER_SSE_MAX_LIFETIME_MS`, `SYNTHIGY_VAULT_TIMEOUT_MS`,
  `SYNTHIGY_ENCRYPTION_WEBHOOK_TIMEOUT_MS`, `POSTGRES_DRAINER_POOL_SIZE`,
  `POSTGRES_JIT`, and the `*_BUFFER_SIZE`, `*_BATCH_ROWS` and `*_BATCH_MS`
  settings of the SQLite, ClickHouse and DuckDB log stores. Setting them has no
  effect.

## [0.6.1] — 2026-11-26

### Added
- **Tenants: a whole Synthigy as an App.** An App whose App Configuration has Sandbox Type
  `relaxed` may run containers of its own, so a Synthigy engine deployed as one (a tenant)
  runs Apps of its own inside it. Its Apps are named under the tenant's host
  (`web.xyz1.example.com`), its first superuser comes from the App's variables, and a
  relaxed App cannot be nested in another. Admins only.
- A tenant whose hostname changes is restarted under the new name, and so are the Apps
  inside it.

### Changed
- **An App has one variable of each name**: a second one is refused at write
  (`VARIABLE_TWICE`, rule `apps_variable`), where it used to fail the next deploy.
- **`/files` and `/history` answer in the format `Accept` asks for**: `application/transit+json`
  or `application/edn`, as `/data` already did; JSON otherwise. Errors follow it too. Over
  transit, `/files` keeps the same keys, a file's `status` is a keyword (`:READY`), and times
  (`uploaded_at`, link `expires_at`, version `at`) are dates. JSON answers are unchanged.
- **`sql-template` returns enum values the way `search` does**: a column that is a whole enum
  field, `{file.status}`, is a keyword in transit and EDN and a string in JSON.
- "No matching route", "module not running" and unhandled 500 errors follow `Accept` as well.
- `/data` reads `Accept` with parameters, so `application/transit+json; charset=utf-8` now
  answers transit.
- Dataset patch level 1.9.1, so clients can tell these answers apart.
- The sign-in error code for a return address the client does not register is now spelled
  `redirect_mismatch` (it was `redirect_missmatch`). A custom `error.html` that checks the
  code should check the new spelling; the old one still renders the built-in page.

## [0.6.0] — 2026-11-24

### Added
- **Apps.** A new module runs containerised Apps beside the engine, through the portal
  (`synthigy app pack | deploy | run | ls`). An App is a confidential OAuth client with a
  service user; dataset **Synthigy Apps** holds its packages, configuration, variables,
  hostnames and volumes. Setting a package's `Active` deploys it; `Status` goes `starting`,
  `running`, `restarting` (the portal restarts a crashed App) or `failed` with `Last Error`.
  Hostnames get certificates, and the client's callback and logout URLs follow them. New roles
  **App Developer**, **App Deployer** and **App Program**. Discovery
  (`/.well-known/synthigy`) lists `apps` in `modules` while the module runs.
- **App Variables marked Sensitive** read and show in history as `null` to everyone but the
  App's own service user, and stay sensitive (`SENSITIVE_STAYS`).
- **App Volumes.** Persistent storage mounted at a path the developer picks (`/data` by
  default), several per App within its `Volume Limit MB`, resized without a restart. The
  engine reports `State`, `Used MB` and `Last Error`. A volume of a deleted App is kept 7 days
  (`Delete After`), then deleted. Refusals: `VOLUME_REFUSED`, `ENGINE_OWNED`
  ([ERRORS.md](docs/ERRORS.md#apps_volume)).
- **App logs and usage.** An App's output, CPU/memory/volume samples and events go to the log
  store under topic `apps`; `/logs` op `app-logs` reads one App's lines for anyone who may read
  the App.
- **Files and Apps restart without the engine** (portal `module.restart`), applying their
  settings; they refuse while the engine is warm and not yet started.

### Changed
- **Writes the engine makes on its own** (no signed-in caller: deploys, background jobs, App
  status) now stamp the **Synthigy** user as Created/Modified By, in every dataset. Before, the
  stamp was left empty.
- **Cookies on a secure origin are `__Host-` prefixed** (`__Host-idsrv.session`,
  `__Host-device_confirm`, `__Host-federated_state`), so a sibling host, such as an App's, cannot
  plant or overwrite them. Plain http on loopback keeps the old names. A browser signed in
  before the upgrade signs in once again.
- **A custom device page must post `user_code`** with the confirm form; see
  `docs/example-login-page/device.html`.

### Fixed
- **Sign-in from a page on another site.** A federated sign-in is bound to the browser that
  started it (login CSRF); `prompt=login` no longer signs the browser out of the engine;
  `/oauth/logout` with an `id_token_hint` for a session that is gone asks before it ends
  anything; cookie values that contain another cookie's name are no longer read as that cookie.

## [0.5.6] — 2026-11-20

### Added
- **Record locks.** A `user` attribute stamped **Lock** (plus an optional `timestamp` stamped
  **Lock expiry** with a TTL in seconds) makes an entity lockable. `claim` (`@claim` in XSQL) locks
  up to `_limit` free records a search with the same args matches to the caller and returns them;
  records the caller already holds match too and get a new lease, which is the heartbeat. `release`
  (`@release`) clears them, by xids or a unique key. While a record is locked only its holder may
  change its columns or move it to another tree parent; others get `RECORD_LOCKED` (`xids`,
  `details [{xid holder until}]`). Links to or from a locked record, slice, delete and purge
  ignore locks, so a lock never waits on, or deadlocks with, other rows. Concurrent claims never
  hand one record to two callers (Postgres `skip locked`; SQLite's single writer). Expired locks are
  free at once and swept in the background. Claiming and releasing are not changes: modify stamps
  and history stay as they were. New scope `data:unlock` and role **Data Unlock Admin** release
  locks other users hold; a superuser too may release, never write through one. Errors
  `RECORD_LOCKED`, `LOCK_NOT_LOCKABLE`, `LOCK_LIMIT_REQUIRED`, `LOCK_LIMIT_TOO_LARGE`,
  `LOCK_DISTINCT`, `LOCK_NO_PRINCIPAL`, `LOCK_MODEL_INVALID` ([ERRORS.md](docs/ERRORS.md#record_lock)).
- **`deploy-check` warns about shared-entity overrides** (`SHARED_ENTITY_OVERRIDE`, rule
  `shared_entity`). When a deploy changes an entity or relation another dataset also declares
  (last deploy wins), the warning names each affected dataset and lists every change with its
  `before` and `after` values. A warning only: the deploy still goes through. System entities stay
  under `SYSTEM_ENTITY_ALTERED`.

### Changed
- **`op-completed` log rows name the model entity** (`Ticket`), however the op named it: an XSQL
  document used to log its root (`ticket`), an op map whatever the caller sent.
- **A missing `active` on a model element counts as active everywhere.** Deploy, schema, access
  and the client schema now read it the same way; only an explicit `false` retires an entity,
  relation, attribute or enum value.

## [0.5.5] — 2026-11-18

### Added
- **One subscription set per event stream.** `GET /data/events?stream=<id>` (an id the client picks,
  8–64 of `A-Za-z0-9_-`) gives that stream its own set: `/data/subscription/set` and `/status` with the same
  `stream` (body field or `X-Synthigy-Stream`) apply to it alone, events for it reach only that stream, and
  closing it drops only its set. Several processes on one client id no longer overwrite each other. Without
  an id the set stays per client, as before. Unknown stream: 400 `STREAM_NOT_FOUND`.
- **`/data` turns excess load away with `503 SERVER_BUSY`** (`Retry-After: 1`,
  `retryable: true`) instead of letting requests queue for the database until clients time
  out. Requests are admitted in arrival order, up to twice the database pool at once, with as
  many again waiting at most a second. On every server adapter.

### Changed
- **`POSTGRES_POOL_SIZE` defaults to 50** (was 20). The pool keeps 10 connections open when idle and
  grows to the limit under load; keep the sum of every client's limit under Postgres
  `max_connections` (100 by default).
- **HikariCP 7.1.0** (was 6.2.1): it parks instead of spinning when it hands a
  connection to a waiting virtual thread.

### Removed
- **`POST /iam/clients`.** Create a client over `/data` (an `oauth_client` row
  with a secret you pick) or with `synthigy iam add-client`. `/iam/export` and
  `/iam/import` stay.

## [0.5.4] — 2026-11-17

### Added

- **Every error rule has its `ERRORS.md` section**, so every refusal with a
  `rule` carries a `doc` (`errors/<rule>`), deploy and model refusals
  included. Database constraint errors (`UNIQUE_VIOLATION`,
  `NOT_NULL_VIOLATION`, `FK_VIOLATION`, `CHECK_VIOLATION`) now carry their
  rule (`unique`, `required`, `reference`, `check`) and its doc, on
  PostgreSQL and SQLite.
- **`REF_NOT_FOUND` names its rule and doc:** `"rule": "linked_record"` and
  `"doc": "errors/linked_record"`, on a link to any record, files included.
  The new `ERRORS.md` section says when a link to a record that doesn't exist,
  or that the caller can't read, is refused and when the record is created
  instead, and what a record with more attributes than its `xid` does.

### Changed

- **A files refusal's hint is in your relation's shape:** a file written the
  wrong way through a relation is answered with that relation in its shape,
  `{"file": {"xid": "<xid>"}}` for a to-one, `{"attachments": [{"xid": "<xid>"}]}`
  for a to-many, instead of a `<relation>` placeholder. A row at the root of a
  write keeps both shapes. A row reached through a relation only `/files`
  writes (a file's `folder`, a link's `file`) is refused for that relation,
  which names the `/files` call.
- **Getting started, SDKs and Operations lead with `.synthigy/.env`:** a
  service is three lines there; `synthigy connect` is the checked way to write
  them. The manual no longer gives every portal the address `127.0.0.1:7888`:
  a project's `.synthigy/` takes any free port, which `up` prints.
- **`AGENT_BRIEF.md` brings back two rules** the move from Studio dropped:
  aggregates (`votes: count(movie_ratings)`; the alias sorts) and reference
  labels (a user, group or role reference reads as its label; filter and sort
  only by those). Other lines are shorter, so the brief still fits Studio's
  4,096-character instructions.

- **Errors name their entity and attribute:** `entity` and `attribute` on an
  error are names (`"User"`, `"title"`), as `ERRORS.md` says. Refusals such as
  `REF_NOT_FOUND`, `ROW_FORBIDDEN`, `CREATE_FORBIDDEN` and `ATTRIBUTE_FORBIDDEN`
  gave the entity's internal id.

- **Runs on Clojure 1.12.6** (was 1.12.0, on which telemere breaks `#uuid`
  literals in compiled code).

### Fixed

- **A deactivated OAuth client still got tokens** from `/oauth/token`. Every
  grant now answers 401 `invalid_client` "Client is inactive", and
  introspection reports that client's tokens `active: false`. Its tokens were
  already refused on use. Removing or deactivating a client also revokes its
  live tokens.
- **`DATA.md` and `ERRORS.md` showed `delete` with `args`**; `delete` reads
  its records from `data`, so that example was refused.
- **`search`, `get`, the tree reads, `slice` and `purge` ignored a `data`
  key**, so a filter sent there instead of in `args` matched every row, and a
  `purge` would have removed them. They refuse it with `BAD_OP`
  (`"argument": "data"`) and a hint that shows `args`.
- **`REF_NOT_FOUND` gave the relation's internal id as `relation`**
  (`"relation": "NWwVJG6ympZP99zoS2E7F8"`). It is the field the missing record
  was linked under, `"owner"`, also for a file link; a record at the root of
  the write carries none.
- **Deleting a dataset answered `null`** on PostgreSQL
  (`{"op": "delete", "entity": "dataset", "data": {"xid": "…"}}`), where the
  SDKs document `true`. It answers `true`, also when the dataset is already
  gone.
- **`AGENT_BRIEF.md` called the `User Group` entity `Group`**, and so did
  `MODELING.md`.
- **`OPERATIONS.md` moved IAM between instances with two `connect`s in one
  profile**, and the second is refused. Each instance now gets its own `--env`
  profile.
- **`EMBEDDED.md` and `PROXY.md` put comments after `.env` values**, and a
  value keeps everything after `=`, comment included. The comments now take
  lines of their own.
- **A `REF_NOT_FOUND` on a tree parent named no relation.** A `parent` that
  points at a record the caller can't read or create carries
  `"relation": "parent"`, the tree's field, like a link through any other
  relation.
- **`deploy-check` problems carried a `rule` but no `doc`.** They carry the
  same `doc` as the refusal `deploy` answers.

## [0.5.3] — 2026-11-16

### Added

- **An operation's filter can go through relations:**
  `unallocated: sum(payments.amount, payments.invoice is null)`,
  `count(payments, payments.invoice.contract.active = true)`. Each hop only
  tests the related row (EXISTS), so a sum through a to-many relation counts
  every row once. The summed field itself stays one hop (`rel.field`).
- **XSQL lint checks more of what a run would refuse:**
  - In an `@sql-template`, an alias after a placeholder (`FROM {movie} m`, which
    is broken SQL) is an error whose message names the rewrite (`m.title` →
    `{movie.title}`). An entity named without braces (`FROM movie`) is an
    error, as the run already refused it.
  - A field-less chain (`{movie->genres}`) is a warning: it stands for the last
    table alone. `@returns` naming other columns than the SELECT returns is a
    warning.
  - A string compared with a timestamp attribute must be a timestamp the engine
    reads (`"2026-10-01"`, `"2026-10-01 14:30"`, …); `"1.10.2026"` is an error.
  - An `@stack`, `@sync` or `@delete` of `File`, `Folder` or `File Link`, or an
    `@purge` rooted at one, is an error: the engine refuses them, since
    `/files` writes them.
- **The engine serves its manual:** `GET /docs` (the index, opening with the
  engine's version), `/docs/<topic>` (a page, `files`) and
  `/docs/<topic>/<section>` (one section with its subsections, by its heading's
  anchor). They need the same sign-in as `/schema` and answer markdown. An
  unknown topic or section is a 404 `DOC_NOT_FOUND` listing the ones that
  exist. The release jars carry the manual.
- **An error with a rule names its doc:** `doc` is the manual's section on that
  rule (`"doc": "errors/relation_data"`, read at `/docs/errors/relation_data`).
  New pages and sections: `ERRORS.md` (one section per rule, 13 of 32 so far),
  `AGENT_BRIEF.md` (the rules an AI agent reads first, at `/docs/brief`),
  Linking records to files (`FILES.md`), Relation data and Transactions
  (`DATA.md`), One dataset per domain (`MODELING.md`), and a task list at the
  top of the index.
- **The schema says how an entity is written:** `"writes": "link"` on `File`
  and `Folder` (`/data` links them by xid only), `"writes": "none"` on
  `File Link`. Other entities have no `writes`.

### Fixed

- **Linking a record to an existing file could fail with `ENGINE_OWNED`:** the
  `modified_by` stamp the engine puts on the nested file row counted as a
  change to the file. A record now links to any file its caller can read, by
  xid.
- **A wrong relation shape was a 500.** A string, number or boolean for a
  to-one relation, or anything but an array of records for a to-many, is now a
  400 `BAD_DATA_SHAPE` (rule `relation_data`) naming the relation, with a hint
  showing its shape.
- **`rel.xid is null` matched nothing.** It asked for a related row whose xid
  is empty, which no row has, so `customer (payments.invoice.xid is null)`
  returned no customers without an error. It now means "no related row", the
  same as `rel is null`; `rel.xid is not null` means there is one.
- **XSQL lint refused `rel is null` and `rel is not null`,** although the
  engine runs them, and so steered users to the `.xid is null` form above.
  Comparing a relation itself (`payments.invoice = "…"`) is still an error, and
  its message now names the fix: test it with `is null` / `is not null`, or
  compare its xid.
- **An `@sql-template` with `IS [NOT] DISTINCT FROM` and no FROM of its own
  failed** ("near LEFT: syntax error"): the operator's `FROM` was read as the
  query's FROM clause, so the generated FROM was left out.

### Changed

- **The files refusals say what to do instead.** Each `ENGINE_OWNED`
  (`files_read_only`) refusal names the `/files` call that does what was
  refused, with a `hint`, and the `entity`, `attribute` or `relation` it is
  about. A link to a file that doesn't exist, or that the caller can't read,
  answers `REF_NOT_FOUND` with an upload hint, the same for both; a `File` row
  with an unknown xid at the root of a write stays `ENGINE_OWNED`, since it
  would create a file.
- **An unknown name in an operation's filter** fails with `UNKNOWN_ATTRIBUTE`
  and a did-you-mean hint, as in any other filter (was `INVALID_OPERATION`).
- **Optional params in an `@sql-template` follow XSQL's rule.** A missing
  `?name?` used to drop the whole top-level condition it was in, so
  `(email = ?e? or phone = ?p?)` called with only `e` returned every row, and
  `a = 1 and (b = ?x? or c = ?y?)` lost `a = 1` too. Now an `and` drops only
  the parts that are missing, an `or` drops when all of its sides are missing,
  and an `or` that would lose only some sides fails with
  `PARAM_OPTIONAL_IN_OR`, naming the missing params. A top-level `or` no longer
  has to be parenthesized. A template that relied on the old drop now gets the
  error: supply the param, or move it out of the `or`.

## [0.5.2] — 2026-11-16

### Changed

- **Files: one folder per file on local disk.** Blobs are stored at
  `<home>/files/<file xid>/<version xid>` instead of a folder named by the
  first two characters of the key. Those two-character folders differ only in
  letter case (`1x`, `1X`), which macOS and Windows treat as one folder, so a
  store copied or synced from Linux could be refused by tools such as
  Syncthing. Storage keys are now `<file xid>/<version xid>`.
- **Files: 100 versions kept per file** (was 10). Deleted files still keep
  their bytes for 30 days.

### Upgrade

- On start, a local store is moved to the new layout and File storage keys are
  rewritten to match. The current version of every file is kept. Older
  versions recorded before the upgrade no longer download or restore, and
  their bytes are removed by the next sweep.
- An S3 store is not rewritten. Its files stay readable; blobs written before
  the upgrade are no longer removed by the sweeper.

## [0.5.1] — 2026-11-15

### Fixed

- **json arrays read back as `{}` on SQLite:** a `json` attribute holding a
  non-empty array was written correctly but read back as `{}` (`[["a"]]` as
  `[{}]`). The stored values were never lost; reads now return them. A value
  that was read as `{}` and saved back is stored as `{}`. Postgres was not
  affected.

### Changed

- **XSQL lint matches the engine on two rules:** a filter through a relation
  inside an operation (`sum(payments.amount, payments.invoice.xid is null)`) is
  now a lint error, with the message a run already gave. An optional `?name?`
  that could empty only some sides of an `or` is now a lint warning: such a run
  is refused with `PARAM_OPTIONAL_IN_OR`.

- **An `or` that loses every side to unset optionals drops:**
  `name like ?q? or email like ?q?` without `q` used to be refused with
  `PARAM_OPTIONAL_IN_OR`. It now runs with no filter, as an `and` or a single
  predicate does. An `or` left with only some sides (`active = true or
  name like ?q?` without `q`, or `name = ?a? or email = ?b?` with only `a`) is
  still refused, and the message now names the unset params.

## [0.5.0] — 2026-11-12

### Added

- **Acting as a user on `/files`:** `X-Acting-As: <user xid>` runs any `/files`
  request as that user, under the `/data` `acting_as` rule (a trusted
  confidential client's bearer token). Without a bearer token it is refused with
  `ACTING_AS_FORBIDDEN` (a browser's sign-in cookie never acts as anyone else).

### Changed

- **Acting as a user needs a client:** `acting_as` (and `X-Acting-As`) on a token
  with no `client_id` is refused with `CLIENT_REQUIRED` (403). It used to pass.

- **Live events for trusted clients:** a trusted client (one allowed to act as
  users) now gets record events for the xids it subscribed to even when its own
  identity cannot read the row, so a BFF that is not a superuser gets live updates
  for the rows it listed acting as a user. Payloads stay limited to what the
  client's own roles read.

- **Live events follow access changes within 10 s:** whether a subscriber may
  read a row is checked again after 10 s instead of being remembered for the
  whole connection. A user given access to a row starts getting its events, and
  one who lost access stops, without reconnecting.

- **One filter shape:** field predicates sit directly in `args`
  (`{"name": {"_eq": "x"}, "_limit": 10}`), the shape XSQL already sends.
  The `_where` wrapper is refused with `BAD_ARGS_SHAPE` at every level (root,
  relation, operation, inside `_and`/`_or`/`_not`/`_maybe`). It returned wrong
  rows in several positions: inside `_and`/`_or`/`_not` it failed with
  `DB_ERROR`, under `_maybe` it was ignored, and next to a flat predicate on the
  same field it was dropped.

- **References compare by xid only:** `owner = 123` (a row number) is
  refused with `INVALID_FILTER`; use `owner = "<xid>"` or `owner.xid`.

### Fixed

- A condition on a field line (`name = "n1"` in a selection) no longer replaces
  a root filter on the same field; both apply.

- **Filters on relations (0.4.2):** `owner = ?me or owner is null` keeps the
  unowned rows; `tags is null` / `tags is not null` ask whether any tag exists;
  `tags.name in []` is no filter, as at the root; filters inside an operation
  (`count(lines, lines.author = ?me)`) and multi-hop paths
  (`mother.mother.first_name`) compile correctly.

- **Security:** a reference the caller may not read can no longer be filtered
  (`approver is null`, `approver.display_name = …`); it is refused like any
  unreadable field. Long-standing.

- **Slice and purge (0.4.2):** a root filter through a relation they cut
  (`@slice note (tags.name = "red") ->tags`) removed every link of the matching
  rows. It is now refused with `INVALID_FILTER`; narrow on the relation line
  (`->tags (name = "red")`).

- **Purge filter rights:** filtering a purge through a relation needs only read
  on the related entity, not delete.

- **XSQL lint:** paths through a reference to its label fields or `xid`
  (`owner.display_name = …`) are no longer flagged; other fields are.

## [0.4.2] — 2026-11-10

Operations in a selection replace `_count` and `_agg`, files gain zip
downloads and download links, and every user gets an account page. Needs the
SDKs js/go/clj 0.2.4, php 0.2.5, py 0.3.4 for the new operations.

### Added

- **Zip downloads:** `POST /files/zip {"files": [...], "folders": [...]}`
  streams one zip of the named files and of everything inside the named
  folders, read as the caller; what cannot be read is listed in
  `_skipped.txt`. Capped by `SYNTHIGY_FILES_ZIP_MAX_BYTES` (2 GB) and
  `SYNTHIGY_FILES_ZIP_MAX_ENTRIES` (10 000), `ZIP_TOO_LARGE` over either.
- **Files events in the Logs tool:** uploads, replacements, renames, moves,
  deletes, restores and sharing are logged under the new `files` topic
  (downloads at debug).
- **Files page for browsers:** a browser opening a private or missing file
  link gets a "Sign-in required" page instead of the JSON error; the
  `default` login-page bundle can replace it with its own `files.html`.
- **Signed-in browsers open file links:** `/files/<xid>` and path links accept
  the engine's sign-in cookie when the browser opens the link itself (typed,
  bookmarked, same origin, or a link clicked elsewhere), under the same access
  lists as a token. Other sites can't embed or fetch files with it.
- **`/files` answers in the requested key case:** `?key_format=camel|kebab|pascal`,
  as on `/data`; snake_case stays the default.
- **Download links:** `POST /files/<xid>/links {"expires", "max_downloads",
  "inline"}` makes `/files/link/<token>`, which downloads the file without
  signing in until it expires (default 1 hour, at most 7 days), runs out of
  downloads or is deleted (`DELETE /files/links/<link xid>`). Each link
  is a `File Link` row (File System 0.3.14) holding only the token's SHA-256,
  so every engine on the database honours it and a delete ends it at once.
  Off until a File Admin sets the new folder setting `can_link`; File User
  and File Admin make links to files they can read, File Reader cannot. Each
  download re-checks that the link's creator can still read the file.

- **Operations in a selection:** `votes: count(ratings)`, `count(ratings.value >= 4)`,
  `count(distinct ratings.value)`, `sum`, `avg`, `min`, `max`, with an optional
  filter as the second argument. The alias is the result key; on the wire an
  operation is `{"alias", "op", "args"?}` on the relation key. Computed in the
  database, at any level, inside the caller's read access.
- **Sort by an operation or a related attribute:** `order by votes desc`,
  `order by studio.name` (XSQL), `_order_by` with an alias or a nested map.
- **XSQL `like`/`ilike` on enums** (stored as text, so patterns work).
- **Account page and API:** every user manages their own display name,
  password, sign-in methods and signed-in sessions at `/oauth/account`, with no
  role needed: a page for browsers (a `default` bundle's `account.html` replaces
  it), JSON for apps (`/oauth/account/profile`, `/password`, `/reauth`,
  `/identities/unlink`, `/sessions/revoke`). The login page signs in to it
  directly, with a password or a linked provider.
- **Filters through relations:** `user (roles.name = "Admin")`, also inside
  `and`/`or`/`_not`, through to-many relations, references (label fields only)
  and self-references, whether the relation is selected or not. A reference
  compared to an id (`owner = ?xid`, `_in`) matches its target.

### Changed

- **Audit stamps are ordinary attributes (model format 3).** The entity audit
  switch that added hidden `modified_on`, `modified_by`, `created_on` and
  `created_by` columns is gone. Instead a `timestamp` or `user` attribute is
  stamped by the system: on create (set once) or on modify (set on every
  write), under any name. Stamps show in the model, take attribute rules, and a
  `user` stamp reads as a label.
  - A value a client sends for a stamp is ignored; an attribute can instead
    refuse it (`ATTRIBUTE_FORBIDDEN`).
  - The upgrade turns each entity's audit switch into the attributes Modified On,
    Modified By, Created On and Created By on the same columns, so no data
    moves, and gives every copy of an entity in other datasets the same stamps.
    Older exports are upgraded when they are deployed.
- **Shipped models:** Synthigy 0.90.5, OAuth 0.2.17 and File System 0.3.15, all
  in model format 3. Group and Role no longer carry Display Name; their label is
  `name`.

- **The files module is part of the server layer** (`server/core`), no
  longer a separate `:server-files` alias: every build that has an HTTP
  server carries it, and a full boot starts it. A command that still names
  `:server-files` only gets the CLI's undeclared-alias warning. The bare
  profile carries the code but does not start it (no IAM, no audit).
- **Enso is the default HTTP server** (1.0.0-beta111), in every bundle: it
  streams request and response bodies, where http-kit held them in memory
  (a 500 MB download needed about 1 GB of heap). http-kit stays available as
  `:server-httpkit`.
- Enso and Jetty run Ring handlers in async mode, so Datastar streams (the
  console's live pages) stay open after they start; in sync mode they
  closed at once.
- **Request size limit is http-kit's only:** `SYNTHIGY_SERVER_MAX_BODY` is
  replaced by `SYNTHIGY_HTTPKIT_MAX_BODY` (default 25 MB), read by the
  http-kit server alone, which holds every body in memory. Enso and Jetty
  stream and set no limit, and the files module no longer caps uploads (its
  `FILE_TOO_LARGE` answer is gone; on http-kit an oversized upload gets
  http-kit's own 413).

- **`_count` and `_agg` are removed** from the wire and XSQL; write one
  operation per value. A leftover block is one parse error naming the
  replacement.
- **A relation needs a field:** `->roles` with nothing under it, or a wire
  relation entry without `selections`, is `INVALID_SELECTION`, unless it is a
  `_join: none` condition (`!roles`). Filter the parents with `roles.<field>`
  instead.
- **A root filter through a relation keeps parents, it doesn't cut the related
  rows:** `user (roles.name = "Admin")` with `->roles` lists every role of the
  matching users.
- **XSQL with no params:** optional `?x?` predicates drop and a missing required
  param is `PARAM_MISSING`; before, both ran as `null`.
- **Console tables** (users, groups, roles, apps, APIs, providers, connectors)
  read through search, with operations for the counts; a group chip no longer shrinks the Groups count to the matching
  groups.
- **Self-service endpoints moved under `/oauth/account`:** `POST /oauth/password`
  is `POST /oauth/account/password`, `GET /oauth/federated/identities` is the
  `identities` of `GET /oauth/account`, and `POST /oauth/federated/unlink` is
  `POST /oauth/account/identities/unlink`. The old paths are gone. A bearer
  token must carry the `https://synthigy.com` audience; an identity-only token
  (`https://synthigy.com/id`) no longer changes a password.

### Security

- **Removing a sign-in method had no cross-site check.** The sign-in cookie is
  `SameSite=None` on https, so another site could post an unlink with it within
  five minutes of a sign-in. Every account POST made with the cookie must now
  come from the engine's own pages. Every release up to 0.4.1 is affected.
- **Attributes a role may not read stay out of filters, sorts and
  templates.** A role could `_where`, `_order_by` or `_distinct` by a field it
  is denied, and `sql-template` read any column. Any user who could see
  another user in a shared group could read that user's password hash with a
  template (`SELECT {user.password} FROM {user}`), or recover it character by
  character with a `_like` filter. Now such a filter, sort or placeholder is
  refused with `ATTRIBUTE_FORBIDDEN`, a template's `SELECT *` carries only
  readable columns. `_count` and `_agg` over a relation now need read on
  that relation, its entity and the fields they aggregate or filter on;
  before, only the target's row rules applied. Every release up to 0.4.1
  is affected.
- **IAM Auditor no longer reads OAuth client secrets.** The hashed
  `OAuth Client.secret` was readable by every role with read on OAuth
  Client. OAuth model 0.2.16 denies it to IAM Auditor; App Developer and
  superusers keep it, and client authentication is unchanged.
- **Data subscriptions follow read access.** A `data` subscription accepted
  any record xid and sent each change's values without checking that the
  subscriber could read that record or entity, and with only role-level
  attribute denies applied (password hashes were sent).
  Now a change is sent only for a record inside the subscriber's read
  guards, on an entity and relation it can read, without unreadable
  attributes. Every release up to 0.4.1 is affected.
- **History follows row-level security.** `/history` filtered entities and
  attributes, but not rows: a role with read on an entity saw the audited
  values of all its records. Now a record outside the caller's read guards
  is left out, and so is a deleted record of a guarded entity. Every release
  up to 0.4.1 is affected.
- **Creates are checked against the row-level write scope.** A new row was
  never tested against its entity's RLS write guard: a user could create a
  row outside their scope (a comment authored as someone else, a worklog on
  another employee or on none). And a row whose guard runs through a link
  set in the same write (`employee → Login`, `project → members`) was
  refused for everyone but superusers. The guard now runs once per table
  after the links are written, inside the transaction, and a refused write
  rolls back with `ROW_FORBIDDEN`. Every release up to 0.4.1 is affected.
- **User, Group and Role references read as labels.** A `user`, `group` or
  `role` attribute (`owner`, `modified_by`, `uploaded_by`, ...) on a record
  the caller can read returns the referenced row's id and label: `display_name`
  for a User, `name` for a Group or Role. No grant on User/Group/Role is needed,
  and the target's row-level security does not apply.
  - Inside a label only the id and the label fields can be selected, filtered,
    sorted or used in `_distinct`. Another known field is left out of the
    result; a filter, sort or distinct on it, in any form (`_where`, `_not`,
    `_or`, flat, `_order_by`), is refused with `ATTRIBUTE_FORBIDDEN`. This holds
    for every caller, superusers included; read the User entity itself for more.
  - The same reference reads the same way under an alias, as an audit stamp and
    with `_join inner`/`none`.
  - Before, a reference failed with `ENTITY_FORBIDDEN` without a grant on User,
    and returned the login (often an email) with one.
  - The upgrade fills each user's display name once: the login when it is not
    an email, else the profile name, else the login before `@`. Federated
    sign-up sets it the same way. `/files` answers `uploaded_by.name` with the
    label instead of the login.
- **Purge never deletes through a reference.** A `purge` whose selection named
  a `user`, `group` or `role` attribute also deleted the referenced User, Group
  or Role rows. It now deletes only the purged records and their relations, and
  returns each deleted row's label.
- **`_not` could probe fields the caller may not read.** Filters under `_not`
  skipped the attribute read check, so `_not {password {_like "..."}}` revealed
  password hashes one prefix at a time. They are now checked like `_where`.
  Every release up to 0.4.1 is affected.

### Fixed

- **Paging is stable:** a read with `_limit`/`_offset` ends its order with the
  record id, so rows that tie (or a read without `_order_by`) no longer repeat
  or skip between pages.
- **`_agg` over two relations inflated `sum` on SQLite** (gone with `_agg`;
  operations read each relation on its own).

- **Sorting by a related field:** `_order_by {owner {display_name "asc"}}`
  or `{folder {name "desc"}}` failed on SQLite (`SCHEMA_DRIFT`); on
  PostgreSQL a sort through a relation failed, and one through a `user`,
  `group` or `role` attribute sorted by the referenced row's internal id.
- **`_like` and `_ilike` escape with `\` on SQLite too:** `\%` and `\_` match
  a literal `%` and `_`, as they always did on PostgreSQL. On SQLite they
  were wildcards, and a `\` in the pattern matched itself.
- **Replacing a file records who replaced it:** `PUT /files/<xid>` and
  `PUT /files?path=` set `uploaded_by` with `uploaded_at`; before, the
  first uploader stayed.
- **Files on S3 buckets with more than 1000 objects:** listing the second
  page failed with `SignatureDoesNotMatch` (query parameters signed out of
  order), so moving files between stores and the sweeper stopped at 1000.
  In 0.4.1.
- **Moving files out of a shared bucket** stopped at the first object the
  files module did not write (for example a key with `/`). Only the
  module's own blobs move now; the rest stay where they are and the move
  reports how many. In 0.4.1.
- **Malformed JSON on `/files` folder and file requests** answered 500; now
  400 `INVALID_BODY`, as on `/data`.

## [0.4.1] — 2026-11-03

Files arrive: a free module in every bundle. The Synthigy SDKs' `files` API
needs this engine. Synthigy Studio (tooling 0.2.1) signs in only to this
engine and newer.

### Added
- **Files module** (`:synthigy/files`, alias `:server-files`, in every bundle):
  bytes behind `/files`, each also a `File` record on `/data`. Put by path
  (create or replace), download with ranges and ETags, folders by path with
  read/write/delete access lists, sharing, the last ten versions and restore,
  search across paths (`GET /files/search`), links without a token for public
  folders (`/files/path/...`), folder `Public` and `Cache` settings inherited
  from the nearest folder above. Storage on local disk or any S3-compatible
  bucket (`SYNTHIGY_FILES_STORAGE` and the S3 keys); moving between stores
  without downtime. Roles File Admin, File User and File Reader ship with the
  module. Writes need an audit provider (`503 AUDIT_UNAVAILABLE` without one).
  `/data` reads files and folders and lets other records link to them; only
  `/files` creates, changes and deletes them (`ENGINE_OWNED`). Legacy file
  rows migrate in place on first start (PostgreSQL). See docs/FILES.md.
- `SYNTHIGY_SERVER_MAX_BODY`: the largest request body the HTTP server accepts
  (default 25 MB).
- CORS for browser apps allows `HEAD`, `PUT`, `PATCH`, `DELETE` and the
  `If-Match`, `If-None-Match` and `Range` headers, and exposes `ETag`,
  `Content-Disposition`, `Content-Range`, `Content-Length` and `Accept-Ranges`.
- Hidden attributes: an attribute configured as hidden is read only by a
  superuser.
- Shipped system models mark their entities and relations as system in the
  model (dataset patch 1.8.0).
- Refused device-code requests are logged with the client, the error and the IP.

### License
- **The bundled web components (`tooling.js`) move from MIT to the Business
  Source License**, starting with the first `@synthigy/tooling` release after
  0.2.0. Bundles up to 0.2.0 stay MIT. See COMMERCIAL.md.

### Security
- **`args` values no longer reach SQL as text.** A `_limit` or `_offset` that
  was not a number, or a `_distinct` or `_order_by` field name holding a quote,
  went into the query as written, in `search` on SQLite and in `purge` on
  both engines. Any caller allowed to read an
  entity could run SQL. `_limit` and `_offset` must now be non-negative
  integers and field names are quoted safely; a wrong shape fails with
  `BAD_ARGS_SHAPE`. Affects every release up to 0.4.0.
- **Tree ops no longer splice `root` and `on` into SQL.** `get-tree` wrote the
  `root` value straight into its query, and both `get-tree` and `search-tree` did
  the same with the `on` relation name. Any caller allowed to read an entity could
  run arbitrary SQL. `root` is now a bound parameter. `on` must name a tree
  relation of the entity, otherwise the op fails with `UNKNOWN_TREE_RELATION`.
- **Tree ops honour row-level security.** The recursive walk collected rows
  without the read guard, so `get-tree` and `search-tree` returned rows the caller
  could not read. A row you cannot read is now a wall: `get-tree` does not descend
  past it, a `search-tree` match's ancestors stop below it, and an unfiltered
  `search-tree` starts a tree at every visible row whose parent is hidden.

### Changed
- **`search-tree` root `_limit`/`_offset` page the matches**, like `search`: each
  match comes back with its ancestors, which don't count toward the limit. They used
  to cut the returned rows, ancestors included, mid-branch.
- **A filtered `search-tree` keeps relation filters and limits** on the rows it
  returns, as `get-tree` and an unfiltered `search-tree` already did. Ordering or a
  `->` join on a relation no longer counts as a filter.
- **The desktop app's OAuth client is now named Synthigy Studio** (was Synthigy
  Desktop), after the app's rename. `/.well-known/synthigy` names it as
  `auth.oidc.studio_client_id` (was `desktop_client_id`); the client id itself is
  unchanged. Engines that
  already have the client keep its old name until an operator renames it.
  Breaking: Synthigy Studio signs in only to engines from this release on, and
  the Synthigy Desktop app (tooling 0.2.0 and earlier) no longer signs in to them.

### Fixed
- **Legacy migration from 0.90.2 models no longer stops on removed attribute
  types.** Attributes of type `currency`, `timeperiod` or `transit` move to
  `json` before the deploy that drops those types (`currency` and `transit`
  become inactive); system attributes take their shipped type. The migration
  also takes the legacy master key (`legacy_master_key`) and re-wraps the stored
  keys with the engine's own.
- **`slice` no longer deletes records when it names a reference or a parent.**
  Slicing a reference (such as `modified_by`) or the parent relation of a tree
  deleted rows of the entity's own table instead of cutting a link: cutting a
  folder from its parent deleted the folder's children. Such a slice is now
  refused with `INVALID_SLICE`; set a reference or a parent to `null` with `sync`.
- **`purge` runs the delete checks `delete` runs.** An extension could refuse
  deleting a record while a purge of the same record went through.
- **Deleting a dataset on PostgreSQL removes it.** It only recalled deployed
  versions, so a dataset holding drafts (or nothing but drafts) stayed, with its
  drafts, while the delete reported success. Drafts are now deleted too, and then
  the dataset record.
- **Recalling a version, or deleting a dataset, removes the model's records of the
  entities and relations no deployed version uses any more**, and the role grants
  on them go with them. PostgreSQL removed the relation records but kept the
  entity records; SQLite kept both. Attribute records stay, so an attribute deny
  list still applies when the entity is deployed again.
- **A single-record delete picks one identity, as writes do**: the `xid` when it
  is given, otherwise the first unique key given in full; other fields are
  ignored. Every unique field present used to have to match as well, so deleting
  with a whole record whose unique field had changed did nothing, without an
  error, and part of a composite unique key could match several records.
- Deploy logs name the version and dataset ("Deployed dataset version 0.3.6",
  with `version-name` and `dataset-name` in `data`), and recall logs name the
  version. They read the model's own fields instead, so the message ended without
  a name and `data` carried only the model's internal `version` counter.
- **Attributes named after SQL keywords** (`from`, `to`, `order`, `group`,
  `select`, …) work in filters, ordering, `_distinct`, aggregates, relation pulls and
  tree ops. They were quoted when the table was created but not in queries, so
  reads failed with a syntax error, mostly on SQLite.
- `sql-template` accepts placeholders for such fields: `SELECT {leave.from}` failed
  with `Range … out of bounds`.
- `search-tree` with a filter failed on an entity with an attribute named `path`
  or `cycle`.
- XSQL lint flags root filters, `_limit`, `_offset` and `_order_by` on `get-tree`:
  its root is fixed by identity, so only `xid = …` and `on` belong there.
- `get-tree` with a `root` that is not a UUID (UUID ids, Postgres) returns nothing
  instead of a database error.
- An unfiltered `search-tree` that finds nothing returns an empty list instead of
  a database error.
- XSQL lint flags `_on` naming a to-many self-relation; only a single-parent
  relation can be walked.
- XSQL lint and completion accept the documented bare `on` in tree ops. Lint read
  only `_on`, so `on parent` was reported missing and the to-many, placement and
  verb checks never ran; completion after `on ` offered no relations.
- XSQL completion follows the tree lint: `on` offers only single-parent
  self-relations, and the `get-tree` root offers only `xid`/`euuid` and `on`.

## [0.4.0] — 2026-10-26

Synthigy Tools 0.2.0 needs this engine: against 0.3.1 its Sign Out fails and
the session stays signed in.

### License
- **The free threshold is EUR 3M** (was EUR 5M). Releases 0.3.1 and earlier keep
  EUR 5M. See COMMERCIAL.md.
- NOTICE now lists the self-hosted fonts (Inter, JetBrains Mono, SIL OFL 1.1),
  and their license ships beside them as `OFL.txt`.

### Security
- **`sql-template` row-level security fixed (three bypasses).** Guard
  parameters were bound out of order whenever a template had `?` after the
  `WHERE` (for example `LIMIT ? OFFSET ?`), so a caller's own values landed in the
  guard's principal slots and could select rows of other users. A joined entity
  was guarded in the top-level `WHERE`, so a `->` join dropped parents whose
  children are hidden. A second alias of the same entity was not guarded at
  all. Every entity table reference, and every junction link, now reads through
  a guarded view, with its parameters in place. A guard with nowhere to attach
  fails the query instead of running unguarded. Templates containing
  PostgreSQL dollar-quoted (`$$…$$`) or `E'…'` strings are now rejected with
  `TEMPLATE_ERROR`; use a plain `'…'` literal.
- **`response_mode=form_post` no longer reflects parameters unescaped.** The
  auto-submitting form wrote `state` into the page as is, so a crafted silent
  authorize request could run script on the engine's origin. Every value is now
  escaped, the page carries a strict Content-Security-Policy, and `form_post` is
  listed in discovery.
- **Tokens no longer carry the session cookie.** The `sid` claim of id and access
  tokens was the `idsrv.session` cookie value, so anyone holding a token could take
  over the browser session. `sid` is now an opaque session id, and access and
  refresh tokens no longer carry a `session` claim. Tokens issued before the
  upgrade keep the old value.
- **No redirect before the client is validated on `/oauth/authorize`.**
  `prompt=none` without a session, and a stale `max_age`, used to redirect to any
  `redirect_uri`, even for an unknown client. An unknown client or unregistered
  redirect now gets the error page (RFC 6749 §4.1.2.1), and so does any failure
  while the client is being looked up. Error redirects carry `iss` (RFC 9207),
  and discovery says so.
- **Loopback redirects match exactly unless RFC 8252 applies.** Any port is
  allowed for a native app's loopback redirect, and for a web client's loopback
  URI registered without a port while the engine itself runs on localhost. Every
  other loopback URI matches its own port only, for CORS too. A native app's
  `prompt=none` gets `interaction_required`. The console registers its localhost
  Tools callbacks only on a localhost engine and removes them anywhere else.
- **A logout without `id_token_hint` asks first.** The session cookie alone
  used to end the session, so any site could sign a user out with an image or a
  form. Without a hint, `/oauth/logout` now shows a Sign out? page, and only its
  button ends the session (OIDC RP-Initiated Logout §2). A logout with a hint
  is unchanged.
- **Only an id_token is accepted as `id_token_hint`.** Access and refresh tokens
  are signed by the same key, so a service holding a user's access token could
  end that user's session with it. They are now refused with 400.
- **The sign-in pages refuse to be framed.** The login, device activation, status,
  account claim and logout pages send `frame-ancestors 'none'` and
  `X-Frame-Options: DENY`.

### Changed
- **PostgreSQL JIT is off for engine connections.** Every pooled connection
  runs `SET jit = off`. Measured on 100k users: JIT compilation added about 450 ms
  to console and API queries that run in 70 to 200 ms without it.
  `POSTGRES_JIT=on` keeps the server's own JIT setting.
- **Logout follows OIDC RP-Initiated Logout.** An `id_token_hint` alone ends its
  session, and an expired hint is accepted. `client_id` names the client when
  there is no hint. `post_logout_redirect_uri` must be registered on that client,
  and localhost is no longer always allowed. Logging out an already ended
  session still answers, and a registered origin may POST it cross-origin.
- **On plain-http localhost the session cookie is `SameSite=Lax` without
  `Secure`**, so Safari keeps it in development. Everywhere else it stays
  `Secure; SameSite=None`.
- **A sign-in whose code was never exchanged no longer blocks silent renewal.**
- **Console: one Synthigy Tools entry.** The console serves the static
  `/synthigy-callback.html` and registers it on the Synthigy Tools app;
  `/console/tools/callback` is gone.
- **Clean system models: Synthigy 0.90.2, OAuth 0.2.12.** Fresh installs no
  longer carry retired fields: User Group `Type`, User `Owner`, the old Person
  Info profile claims, and the `currency`/`timeperiod`/`transit` attribute
  types are gone. User `Type` gains `AI_AGENT`. Existing installs upgrade on
  boot and keep the old columns and their data, inactive. The upgrade refuses
  to run while any dataset still has an attribute of type currency, timeperiod
  or transit. The console Groups page no longer shows a Type.
- **XSQL parameter defaults are stricter.** An optional parameter can no longer
  carry a default (`?q?:string="%"` is an error): a default always filtered, so
  the `?` did nothing. String defaults must be double-quoted (`?q:string="%"`);
  `'%'` used to bind the literal text `'%'` including the quotes. Both are
  reported in the editor and rejected by the server.
- **Clients sharing one browser session keep their own grants.** Signing in or
  renewing with one client (for example Synthigy Tools) used to revoke every other
  client's tokens on that session, and reusing one client's old refresh token ended
  the whole session. Now each client's tokens, refresh token reuse and expiry
  affect only that client; ending the session still revokes them all. A refresh
  token is bound to its client: presenting it with another `client_id` is
  `invalid_grant`.
- **The refresh token carries its granted scope.** A refresh that asks for less
  narrows only that access token, and a new refresh token always comes back,
  even when `offline_access` is narrowed away; the next refresh without `scope`
  gets the full grant again (RFC 6749 §6). A refresh can still never widen the grant. Refresh
  tokens issued before the upgrade fall back to the session's stored scope.

### Fixed
- Token endpoint errors use the RFC 6749 §5.2 codes. An expired or unknown
  refresh token or device code is `invalid_grant` (was `invalid_request`), and a
  client not allowed the grant type gets `unauthorized_client`.
- A refresh moved the grant to the identity audience when the request named no
  `audience`: the refreshed access token lost the API's scopes. It now stays in
  the audience of the refresh token.
- A malformed `redirect_uri` answered 500; it now gets the error page.
- The id_token `aud` was empty for sessions started in the console; it is now
  the requesting client.
- The SQL keyword-typo lint no longer flags aliases (`… AS groups`) or names in a
  placeholder's argument list (`?sort:order(name, groups)`).

## [0.3.1] — 2026-10-19

### License
- **Synthigy is now under the Business Source License 1.1** (0.3.0 and earlier:
  Elastic License 2.0). Production use is free while the Total Finances of you
  and your affiliates (the greater of revenue and capital raised in the last
  twelve months) stay at or under EUR 5,000,000, and the same limit applies to a
  third party you install or run it for. Offering it to others as a hosted or
  managed service is not covered. The limit doesn't apply to individuals using
  it for personal, non-commercial purposes, non-profits, or accredited
  education and research. Each version becomes GPL-2.0-or-later or Apache-2.0
  four years after its release. Full terms in [LICENSE](LICENSE); other
  arrangements in [COMMERCIAL.md](COMMERCIAL.md).

### Added
- **A sign-in client for the Synthigy desktop app.** Every engine now has a
  public OAuth client, Synthigy Desktop: it signs in through the system browser
  to a loopback address on any port (RFC 8252), with PKCE.
  `/.well-known/synthigy` names it as `auth.oidc.desktop_client_id`. The desktop
  app's own origins, `tauri://localhost` and `http://tauri.localhost`, are always
  allowed browser origins.
- **Client setting `"application-type": "native"`** (OIDC client registration's
  `application_type`). A native client's redirect URIs no longer count as
  allowed browser origins; its sign-in redirects work as before. The desktop
  client carries it, so its `http://127.0.0.1` redirect does not let local web
  pages call the engine.

### Changed
- **Text sorts the way people read it.** `string` and `enum` attributes use the
  `human` collation: case-insensitive first (case breaks ties), digits compare
  as numbers, accents follow Unicode — `apple Apple Auto2 Auto11 čevapi Zebra`.
  PostgreSQL and SQLite return the same order. Equality is unchanged
  (`Auto2` ≠ `Auto02`, `apple` ≠ `Apple`), so unique constraints and lookups
  behave as before.
- **Existing databases are converted on first boot** (dataset feature 1.7.0).
  PostgreSQL rebuilds only the indexes on those columns; SQLite rewrites each
  converted column.

### Fixed
- **The modeler loads system datasets again.** Engine 0.3.0 answered the
  modeler's `synthigy-datasets` request with `INTERNAL_ERROR` every time, so
  the modeler showed an error on open and the Synthigy and OAuth datasets were
  not read only for users who aren't superusers. More generally, an operation
  whose result is a list of plain values (not records) no longer breaks the
  response.
- **Deleting a dataset version answers `true`.** A deployed version answered
  `{"update_count": 1}` and an undeployed one `null`.
- **Failed `synthigy.embedded` calls are audited with their stack trace.** The
  audit row's `error_trace` was empty.
- **`_distinct` with a field list works on SQLite.** A list from the wire or the
  Clojure API was ignored there; both engines now read the list and the form
  XSQL sends the same way.
- **SQLite `search-tree` keeps the order past the ninth sibling.** Roots and
  siblings ranked 10 and above used to sort before rank 2.
- **SQLite `_agg` min/max with a relation filter** follows the text sort order
  (it returned `Apple` before `apple`).

### Breaking
- **`synthigy.engine/execute` returns unshaped results.** Trimming to the
  selection and renaming keys to `key_format` moved to `synthigy.wire`; an
  in-process caller that wants what `/data` returns runs
  `(synthigy.wire/results (synthigy.wire/key-fn key-format) results)`. `/data`,
  the SDKs and `synthigy.embedded` return exactly what they did.
- **PostgreSQL needs ICU.** The engine refuses to boot on a server without ICU
  collations. RDS, Aurora, Neon and the official images have them.
- **SQLite runs on `com.synthigy/sqlite-jdbc`** (sqlite-jdbc with ICU built in)
  instead of `org.xerial/sqlite-jdbc`; boot refuses the stock driver. A database
  file can still be opened by other SQLite tools, but anything there that uses an
  index on its text columns (ordering, comparing, even a `count(*)` the planner
  answers from such an index) fails with `no such collation sequence: HUMAN`.
  The driver ships native libraries for Linux (glibc and musl) on x86_64 and
  arm64, macOS on Intel and Apple Silicon, and Windows on x86_64; 32-bit
  systems, Windows on ARM and FreeBSD are not covered.

## [0.3.0] — 2026-10-16

### Breaking
- **`SYNTHIGY_SERVER_TRUST_PROXY` lists your proxies.** It takes IPs or CIDRs,
  comma separated — `127.0.0.1/32,::1/128` for a proxy on the same host —
  instead of `true`. `X-Forwarded-For` is believed only from those addresses
  and is read from the right, skipping trusted hops, so a proxy may overwrite
  or append to the header. `true` is ignored with a warning: until you change
  it, every request is recorded with the proxy's address. See
  [PROXY.md](docs/PROXY.md).
- **`X-Forwarded-Host` and `X-Forwarded-Proto` follow the same list.** From
  any caller not in `SYNTHIGY_SERVER_TRUST_PROXY` they are dropped before the
  request is handled. With `SYNTHIGY_IAM_ROOT_URL` set nothing changes. Behind a
  proxy, without `TRUST_PROXY` and without `ROOT_URL`, the token issuer and
  login links now take the scheme of the connection (`http`) and the host from
  `Host` — set one of the two. A directly exposed engine still believes
  `Host`; only `SYNTHIGY_IAM_ROOT_URL` pins it.

- **UserInfo requires the `openid` scope.** A token without it — every
  `client_credentials` token — gets 403 `insufficient_scope` (OIDC Core §5.3,
  RFC 6750 §3.1); it used to return the service user's claims. `synthigy
  whoami` on a service profile needs the portal release that ships with this
  engine.

- **One system dataset: Synthigy.** The IAM dataset is renamed Synthigy and
  absorbs the Datasets meta-model; a fresh install deploys Synthigy and OAuth.
  On an engine running IAM, an upgrade deploys Synthigy and retires the
  Datasets dataset (its rows only — no table or column is dropped). The
  retire is skipped while Synthigy does not cover everything Datasets owns
  (`datasets-retire-skipped` at warn, retried every boot) and never blocks
  boot. The schema drift stamp loses its Datasets key and Synthigy's changes,
  so `synthigy schema check` and SDK codegen report the schema stale once —
  pull it again. A fresh install that starts only the dataset module gets the
  `user`, `user_group` and `user_role` tables too.
- **Synthigy and OAuth change only through engine upgrades.** For anyone but
  a superuser, a deploy, recall or destroy that targets either dataset is
  refused (`SYSTEM_DATASET_ENGINE_OWNED`), and so is one whose result would
  change a system entity or relation — a user dataset carrying a copy of
  User, User Group, User Role or an OAuth entity that differs from the one in
  force (`SYSTEM_ENTITY_ALTERED`; the error lists the changes). A superuser's
  deploy goes through and the changes are logged at warn
  (`:synthigy.engine/deploy-warning`). Such a dataset deploys again once its
  copies match the global model (Pull or Revert in the modeler's deploy
  drawer).
- **RLS on system entities comes only from Synthigy and OAuth.** Guards that
  another dataset declares on User, User Group, User Role or an OAuth entity
  are ignored, for every role — they used to apply engine-wide, in the
  console too. On upgrade such guards stop filtering, and the next deploy of
  that dataset is refused with `SYSTEM_ENTITY_RLS` until they are removed. Put
  guards on your own entities instead.
- **Dataset meta-model rows are written by the engine only.** Through `/data`:
  - Dataset Entity, Dataset Entity Attribute and Dataset Relation rows cannot
    be created, changed, linked or deleted by anyone, superuser included
    (`ENGINE_OWNED`). A role grant that names them by id keeps working.
  - A version's `deployed` and `deployed_on` are set only by deploy and
    recall. For anyone but a superuser, a deployed version cannot be changed,
    moved to another dataset, unlinked from its dataset or deleted with a
    plain delete (`IMMUTABLE_VERSION_ALTERED`); recall and destroy remove
    them.
  - A version name is used once per dataset: saving or deploying a second
    version under a taken name is refused with `VERSION_NAME_TAKEN` (the
    details say whether the holder is deployed). Duplicates already in the
    database stay; upgrades only warn about them.
  - `purge` whose selection reaches a meta-model entity is refused
    (`FORBIDDEN_OP`); `slice` across a meta-model link is refused
    (`ENGINE_OWNED`), and across Dataset → Versions for anyone but a
    superuser.
- **`deploy` needs the dataset's id.** The payload's `dataset` must carry an
  `xid` or `euuid`; a name alone is refused with `BAD_OP`. Only the version's
  ids, `name`, `configuration`, `model` and the dataset reference are written
  — anything nested under `dataset` is ignored.
- **Clojure API: IAM model names are Synthigy names.** For embedders and
  library callers: `:iam/id` is `:synthigy/id` (same xid);
  `synthigy.iam/current-version` and `register-reference-types!` are
  `synthigy.dataset/current-synthigy-version` and
  `synthigy.dataset/register-reference-types!`; the patch topic
  `:synthigy.iam/model` is `:synthigy/model`; `dataset/iam.json` is
  `dataset/synthigy.json`. Bootstrap log ids changed with them
  (`:synthigy-model-loading`, `:synthigy-model-mounted`,
  `:synthigy.iam/deploying-synthigy-model`). `retire-datasets!`,
  `mount-synthigy-schema!`, `fix-deployed-on!`, `model-ids` and
  `can-migrate-to-xid?` moved from `synthigy.dataset` to
  `synthigy.dataset.patch`, and the `:synthigy/dataset` upgrade steps with
  them.
- **Audit history is no longer tenant-scoped.** New history rows and live
  subscription events carry no tenant (`tenant: null`); `/history` no longer
  forces one, so a `tenant` a caller passes now filters — and matches only
  rows written before this release.

### Added
- **Every log line knows where its request came from.** Request-scoped lines
  carry the client address in a new, indexed `ip` column — filter with
  `{:where {:ip "198.51.100.7"}}` or `:group-by :ip` — and `ctx` carries the
  proxy's address (`peer`), the user agent and the raw `X-Forwarded-For`.
  Existing log tables gain the column on first boot.
- **Log lines name the session and the token.** A request with a bearer token
  carries the OAuth client, the token's `jti` and the first six characters of
  its session id in `ctx`; a request with only the session cookie carries the
  session. Issued access tokens are logged at info with their `jti`, so a
  token can be followed from the address it was issued to every address that
  uses it. The full session id is never logged.
- **Refused tokens are logged.** A bearer token refused on `/data`, `/logs`,
  `/history`, subscriptions, SSE, `/oauth/userinfo` or `/oauth/password`
  leaves one `token-rejected` line at warn
  with the reason — forged, expired, minted for another audience, for a
  disabled client, for a deactivated user or for a user that no longer
  exists — and the address. When the signature holds, the line also names
  the token's `jti`, client and user, and when an expired token expired.
- **Successful writes are logged.** `/data` writes log at info like reads: one
  line per operation, with its source address. The audit trail keeps the
  values; the log line says who and from where. Expect more log lines.
- **A request id from an untrusted caller is kept aside.** An `X-Request-Id`
  sent by a trusted proxy becomes the request's id; from anyone else it is
  recorded as `client-request-id` and a fresh id is issued. The response's
  `X-Request-Id` always names the id in use.
- **Every deploy logs what it changes** — the same diff the modeler's deploy
  drawer shows (`:synthigy.dataset/deploy-changes`), including the deploys a
  system upgrade runs on its own.
- **`GET /health` for load balancers and supervisors.** Unauthenticated, no
  cache: 200 `{"status":"ok"}`, 200 `"degraded"` while audit or logs lag
  behind, 503 `"unavailable"` when the database does not answer within 2 s or
  a required module is down. The body names each check. See
  [OPERATIONS.md](docs/OPERATIONS.md).
- **OIDC `login_hint` pre-fills the sign-in.** The built-in login page fills
  the username and focuses the password; a custom login page gets it as
  `?login_hint=` next to `state` (trimmed, at most 256 characters). See
  [LOGIN_PAGES.md](docs/LOGIN_PAGES.md).
- **Console: one-time sign-in link for a user.** The user page can generate a
  link, valid 24 hours, where the person sets a password or links an identity
  provider. It needs a fresh sign-in, is shown once, cancels the previous
  link, and is offered only to an admin of that user — never for an app's
  service user.
- **Custom account set-up page.** A `claim.html` in the `default` custom-page
  bundle replaces the built-in page a sign-in link opens. It receives
  `?token=`, `methods` (only when the link restricts them) and `error`
  (`password_too_short`), and posts `{token, password}` to
  `/oauth/claim/password`. A rejected password does not use up the link.

- **App URL on apps.** Where people open the app. A sign-in link made for
  an app (console picker, or `/oauth/onboard` without `return_url`) sends the
  person there after they set up their account; without an app it ends on
  the status page.
- **`deploy-check` asks before deploying.** Same scope as `deploy`
  (`dataset:deploy`); returns `{errors, warnings}` — each shaped like a `/data`
  error with `code`, `message`, `hint` and `details` — for the version given,
  without deploying it. A deploy throws the first of those errors. The
  modeler's deploy drawer calls it as you edit.
- **`synthigy-datasets` names the engine's own datasets** — the ids of
  Synthigy and OAuth, scope `dataset:load`.
- **Model subscriptions announce a running change.** Besides
  `{"action": "deploy"}`, model subscribers get `{"action": "busy", "busy":
  {action, dataset, version, by, since}}` when a deploy, recall or destroy
  starts and `{"action": "idle"}` when it ends. A client that refetches on
  every model event now refetches twice more per deploy.
- **PROXY.md: behind an AWS Application Load Balancer.** ALB settings, and
  nginx, Caddy and Traefik configs that keep the client address the ALB
  recorded instead of replacing it with the ALB's. See
  [PROXY.md](docs/PROXY.md#behind-an-aws-application-load-balancer).

### Changed
- **One model change at a time.** A deploy, recall or destroy started while
  another runs is refused at once with `MODEL_BUSY`, naming the change in
  progress, who started it and when. Try again when it finishes. The deploy
  checks run inside the same lock, against the model the change applies to.
- **Deploys refuse new name collisions with a code.** Two active entities
  whose names map to the same table were refused as `OPERATION_ERROR`; now
  `ENTITY_NAME_CONFLICT`. New: an attribute and a relation label (or two
  labels) that give an entity the same field key are refused with
  `FIELD_KEY_CONFLICT`. Only collisions the global model does not already have
  count. Renaming a deployed version through `deploy` is refused like any
  other change to it (`IMMUTABLE_VERSION_ALTERED`).
- **System models: Synthigy 0.90.1, OAuth 0.2.10.** Their copies of the shared
  entities are now identical: `Name` is unique and mandatory on User, User
  Group, User Role, Dataset and Dataset Entity, and User `Password` is
  classified secret in both. Before, OAuth's copy won on a fresh install and
  the password was not marked secret. Existing installs deploy both on
  upgrade; no `NOT NULL` is added, so rows without a name do not block it.
- **A bearer token's signature is checked once a minute, not on every
  request.** Verified claims are kept for 60 seconds per token while its
  signing key is still loaded; rotating a key away invalidates them at once.
  Expiry, audience, client and user are still checked on every request. In a
  benchmark (enso, Postgres) `/data` reads went from about 23k to 31k requests
  per second.
- **`deployed-model` and `runtime-model` return the full model to a token with
  `schema:read`**, as `schema` already did. Without it they return what the
  caller may read.
- **Facebook sign-in uses Graph API v26.0 and sends `appsecret_proof`**, so it
  works with Meta's "Require App Secret" setting on. The console's Facebook
  guide now walks through developer registration, the `email` permission and
  publishing the app.
- **Server adapters: http-kit, enso and Jetty.** `:server-enso`
  ([enso](https://github.com/mpenet/enso), virtual threads, HTTP/1.1, h2, h3)
  is new; http-kit stays the default and is the only adapter in the
  published bundles. `:server-pedestal` and
  `:server-undertow` are removed. patcho now comes from Clojars
  (`dev.gersak/patcho` 0.4.4) instead of a submodule.

- **The console is for administrators only.** Signing in, and every console
  page, needs a System Operator role or the right to change users, groups,
  roles, apps, APIs, providers or connectors. Other accounts are told to
  manage their account in their app. Profile, Sessions and Sign-in methods
  go with it.
- **Console: "Login pages" is now "Custom pages"**, at
  `/console/custom-pages` (was `/console/login-pages`). The page documents
  `claim.html` beside the other bundle files.
- **Upgrading from the Datasets meta-model is one step.** The legacy
  `:synthigy.dataset/model` 1.0.0–1.0.6 upgrades are replaced by a single
  1.0.6 step that brings the tables in line with Synthigy without writing a
  version row, then backfills `deployed_on` where it is empty.
  `dataset/dataset.json` is no longer shipped.
- **The built-in login page keeps the username after a failed sign-in** and
  lets password managers fill saved credentials (`autocomplete` was
  `new-password`). Errors show in an alert box with shorter copy ("Wrong
  username or password."); the page is restyled.
- **Custom login pages reusing `/oauth/css/login.css`** lose the `span.error`
  rule — errors are styled by `.sy-error-slot` / `.sy-error` now. A page that
  shows errors in `<span class="error">` renders them unstyled until it
  switches.
- **The docs and the console say `synthigy portal`** where they said
  `synthigy console`; the portal keeps `console` as an alias.
- **The console's bundled tools** (modeler, data console, log cockpit) are
  rebuilt: modeler notifications stay bottom-right over an open drawer, and
  the `login-hint` attribute is gone (name a demo account on the instance's
  login page instead).

### Fixed
- **Engines that start only the dataset module accept user, group and role
  attributes.** Mounting such a model failed with "Reference type 'user' is
  not registered".
- **Console create forms keep what you entered** when the create is
  rejected — links, owned rows, settings and config came back reset.
- **SQL templates cannot write.** Only the first keyword was checked, so a
  data-modifying statement inside a CTE or after it reached the database, with
  no RBAC or RLS, from any role. Every CTE body and the outer statement must
  now be a `SELECT` (or `VALUES`), and the template runs in a read-only
  transaction. A template that wrote now fails with `QUERY_NOT_SELECT` or a
  database error.
- **Deleting a dataset or version on a UUID-format instance destroys or
  recalls it.** With `SYNTHIGY_ID_FORMAT=euuid` the engine's delete hooks never
  fired: a delete of a Dataset Version was a plain row delete, with no recall
  and no checks.
- **A failed read during deploy fails the deploy.** When the deployed versions
  could not be read (lost connection, timeout), the deploy carried on as if
  none existed: every entity of every version ever deployed came back active
  and RLS was not reconciled.
- **`_order_by` on a nested relation** in the `[[field, direction]]` form,
  which XSQL's `order by` produces, failed with `INTERNAL_ERROR`.
- **Reactivating an attribute on SQLite no longer fails the deploy** with
  `duplicate column name` — the column is reused, as on Postgres.
- **Audit rows record their request.** `request_id` on audit rows was always
  empty. It now carries the request's id, which joins an audit row to the log
  lines of the request that made the change; history timelines grouped by
  request work.
- **The client cannot choose its own address.** http-kit took the first
  `X-Forwarded-For` entry from any caller. The engine now sees the connection's
  own address (http-kit 2.9.0-beta3) and decides the client address in one
  place for every server adapter; sessions and login checks use it.
- **Log filters on keys containing a dash.** Paths such as `[:data :elapsed-ms]`
  or `[:ctx :user-agent]` never matched on the SQLite, DuckDB and ClickHouse
  log stores.
- **Login events name the client.** `login-authenticated` and
  `login-credentials-rejected` logged `client: null`.
- **Turning logging down is recorded.** A log-level change was logged at info
  after it took effect, so raising the level to `error` dropped the record of
  the change itself. `config-changed` and `config-cleared` are now written at
  warn before the change applies, whatever the levels, and name the store
  level too.
- **A deactivated user's tokens stop working.** Bearer requests checked that
  the client was active but not the user, so a deactivated user's access
  token kept working until it expired. It is now refused as soon as the
  deactivation is processed.
- **Every 401 carries a `WWW-Authenticate` challenge.** `/data`, `/logs`,
  `/history`, subscriptions and SSE answered 401 without the header RFC 6750
  requires. They now send `Bearer`, or `Bearer error="invalid_token"` when a
  token was refused.
- **Only a first-party token changes a password.** `/oauth/password` took a
  token for any audience from any client — a token minted for a partner API
  could change its user's password. It now requires the platform or identity
  audience, an active client and an active user.
- **Introspection reports service tokens as active.** A valid
  `client_credentials` token introspected as `{"active": false}`, because only
  tokens with a stored session row counted. It is now active while it is
  unexpired and its client and service user are active (RFC 7662 §2.2).
- **UserInfo answers only for a live user.** `/oauth/userinfo` returned the
  claims of a deactivated user, and nulls for a user that no longer exists. Both
  are now refused with `invalid_token`. A failure on the server's side is a 500
  `server_error` and is logged; it used to be a silent 403.
