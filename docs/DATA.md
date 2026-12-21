# The data API

Every read and write of your data goes through one endpoint, `POST /data`. A
request carries one or more **operations**; the response carries one result per
operation. The [SDKs](SDKS.md) build these requests for you — this page shows
the JSON they send, which is also what you send with `curl`.

```http
POST /data
Authorization: Bearer <access token>
Content-Type: application/json

{
  "key_format": "camel",
  "operations": [
    {"op": "search", "entity": "movie",
     "args": {"release_year": {"_gt": 1990}, "_limit": 10},
     "selections": {"title": null, "genres": {"name": null}}}
  ]
}
```

```json
{"results": [
  {"ok": true, "data": [{"xid": "…", "title": "Dune", "genres": [{"xid": "…", "name": "Sci-Fi"}]}]}
]}
```

`results[i]` answers `operations[i]`. A failed operation does not stop the
others; it answers `{"ok": false, "error": {"code": "…", "message": "…"}}`.

Every operation runs under the caller's access rules — the entities, rows and
attributes it may not see are not there ([ACCESS.md](ACCESS.md)). A backend can
run a request as one of its users with `"acting_sid": "<the user's session id>"`
([OAUTH.md](OAUTH.md#acting-for-a-user)).

## Request

| Field | |
|---|---|
| `operations` | Required, non-empty array. |
| `key_format` | Casing of the keys in the result: `snake`, `kebab`, `camel` or `pascal`. Omitted: `snake`, as stored. Keys you send are accepted in any casing. |
| `acting_sid` | Run as the user of this session. Confidential clients only; the session must be live and issued through the calling client. |

Bodies may be `application/json`, `application/transit+json` or
`application/edn`. The answer comes in the format `Accept` names, and in JSON
when `Accept` names neither of the other two.

Entity names accept spaces, `_` or `-` in any letter case: `"Movie Actor"`,
`movie_actor` and `movie-actor` are the same entity. camelCase is not split —
`movieActor` is not. Attribute keys in
the result are the model's names in snake case (`"Birth Date"` → `birth_date`).

## Values

| Type | On the wire |
|---|---|
| `xid` | a string of 22 letters and digits, URL-safe |
| `string` | a string |
| `enum` | a string in JSON, `"READY"`; a keyword in transit and EDN, `:READY`. `sql-template` columns that are a whole enum field, `{file.status}`, answer the same way. |
| `int`, `float` | a number |
| `boolean` | `true` / `false` |
| `timestamp` | an ISO 8601 string in UTC to the second, `"2026-10-04T14:30:00Z"`; a date in transit and EDN. Send any RFC 3339 date-time; it is stored and returned in UTC. |
| `json`, `encrypted` | any JSON value. An `encrypted` attribute arrives and leaves as plain JSON; only the database holds ciphertext. |
| `hashed` | send the plain string; a hash is stored and the plain value is never returned |
| `user`, `group`, `role` | a reference to one IAM record. Write it like a relation: `"owner": {"xid": "…"}` or `{"name": "…"}`. It reads as a label (see [References](#references)). |

## Reading

### `search`

Rows matching `args`, shaped by `selections`.

```json
{"op": "search", "entity": "movie",
 "args": {"title": {"_ilike": "%star%"},
          "_order_by": [["release_year", "desc"]],
          "_limit": 20, "_offset": 0},
 "selections": {"title": null, "release_year": null}}
```

### `get`

One row by a unique value. `args` maps unique fields to plain values, not predicates:

```json
{"op": "get", "entity": "movie", "args": {"xid": "…"}, "selections": {"title": null}}
```

### Selections

List what you want back; nothing else is returned. A scalar is `null` (or
`true`); a relation is an object with its own selections, nested as deep as the
model goes. The record's `xid` is always included.

```json
{"title": null, "actors": {"name": null, "movies": {"title": null}}}
```

A relation with no matching rows is left out of the result rather than returned
as `[]`.

To filter, order or page a relation, or to select the same relation twice, use
the full form — a list of configs, each with `selections`, optional `args` and
an `alias`:

```json
{"email": [
  {"alias": "work", "args": {"kind": {"_eq": "work"}}, "selections": {"address": null}},
  {"alias": "home", "args": {"kind": {"_eq": "home"}}, "selections": {"address": null}}
]}
```

A relation never drops its parent: a movie with no matching actors is still
returned. Add `"_join": "inner"` to a relation's `args` to return only the
parents that have a match, or `"_join": "none"` to return only the parents
that have no match. The relation's filters (field predicates, `_and`, `_or`, `_not`)
decide what counts as a match, and only related rows you can
read count: a row hidden from you looks absent. A `none` relation itself
always comes back empty. `none` is refused by `slice`; any other `_join`
value fails with `INVALID_JOIN`.

### References

A `user`, `group` or `role` attribute (`owner`, `modified_by`, `uploaded_by`)
reads as the referenced record's **label**: its `xid` plus `display_name` for a
user, or `name` for a group or role.

```json
{"title": null, "owner": {"display_name": null}}
```

- **Access.** Anyone who can read the record can read its label, without a grant
  on User, User Group or User Role. The attribute's own rules still apply.
- **Other fields.** Another field of the target (`name`, the login; `password`;
  `roles`) is left out, for every caller. An unknown field fails with
  `UNKNOWN_ATTRIBUTE`.
- **Filters and sorts.** You can filter and sort by the label fields. Doing it by
  anything else, in any form, fails with `ATTRIBUTE_FORBIDDEN`. To read more
  about a user, read the User entity, which needs its grant.
- **Purge.** A `purge` never deletes the referenced record. It returns each
  purged row's label.

### Filters and modifiers

Field predicates sit directly in `args`, next to the `_`-prefixed modifiers:
`{"title": {"_ilike": "%star%"}, "_limit": 20}`.
A reference (`owner`, a parent) is compared by xid: `{"owner": {"_eq": "<xid>"}}`
or `{"owner": {"xid": {"_eq": "<xid>"}}}`, which mean the same. Through a
reference, a record hidden from you counts as absent, so `_neq` does not match
it. Other comparisons on a reference fail with `INVALID_FILTER`.

| Key | |
|---|---|
| `field` | `{operator: value}`; several fields in one map must all match |
| `_and`, `_or` | a list of filter maps |
| `_not` | a filter map, negated |
| `_order_by` | a list of `[field, "asc"\|"desc"]` pairs or of `{field: direction}` maps — always a list, so the order survives |
| `_limit`, `_offset` | paging |
| `_distinct` | a list of fields |
| `_join` | `"left"` (default), `"inner"` or `"none"` on a relation, see above |

Operators: `_eq`, `_neq`, `_lt`, `_le`, `_gt`, `_ge`, `_in`, `_not_in`,
`_like`, `_ilike` (case-insensitive), `_is_null`. In `_like` and `_ilike`, `%`
and `_` are wildcards; `\%`, `\_` and `\\` match the character itself.

An empty `_in` matches nothing and an empty `_not_in` excludes nothing, wherever
they stand: at the root, on a relation, in a nested selection, inside `_and`,
`_or` and `_not` (so `_not` over an empty `_not_in` matches nothing). A read
leaves out a condition that was not sent — `{}`, a missing value, `null` on any
operator but `_eq` and `_neq`, or an empty list on any operator but `_in`,
`_not_in` — and reads on; `{"_eq": null}` tests for no value. A `purge` or
`slice` refuses such a condition, see [Writing](#writing).

A condition through a relation reads the same way: `owner.xid not in []`,
`actors.name in null` and `actors: {}` leave the read as it was, they do not
ask for a related row. Ask for one with `actors is not null`. A bare `null` on
a relation is refused (`relation_args`), and so is a reference written without
`xid` (`reference_by_xid`). A `purge` or `slice` refuses all of these as not sent.

An `_order_by` that names no field (`[]`, `{}`) is no order.

To sort by a field of a related record, write the entry as a map that follows
the relation, to any depth: `[{"seq": "desc"}, {"owner": {"display_name": "asc"}}]`
sorts by `seq`, then by the owner's name. Through a to-many relation `asc` sorts
by the lowest related value and `desc` by the highest. A relation your roles may
not read is refused (`INVALID_ORDER`).

Text and enum fields sort the way people read them, the same on PostgreSQL and
SQLite: case-insensitive first (case breaks ties), digits as numbers, accents by
Unicode — `apple`, `Apple`, `Auto2`, `Auto11`, `čevapi`, `Zebra`. `_lt`/`_gt`
follow the same order. Equality is exact: `_eq` on `"apple"` does not match
`"Apple"`. In `asc` order nulls come first, in `desc` order last. A read with `_limit`
or `_offset` ends its order with the record id, so rows that tie (or a read with
no `_order_by`) page the same way every time.

### Counts and aggregates

An operation computes over a relation in the database, without sending the
related rows. It is an entry on the relation key with an `alias` (the result
key) and an `op`; its `args` filter the related rows. They are easiest to
write in [XSQL](XSQL.md#counts-and-aggregates):

```json
{"title": null,
 "actors":  [{"alias": "cast", "op": "count"}],
 "ratings": [{"alias": "rating", "op": {"avg": "value"}},
             {"alias": "fans", "op": "count", "args": {"value": {"_ge": 4}}}]}
```

```json
{"title": "Dune", "cast": 7, "rating": 4.3, "fans": 30}
```

`op` is `"count"` or `{fn: field}` with `fn` one of `sum`, `avg`, `min`, `max`,
`count_distinct`. Operation entries sit in the same list as the relation's row
selections. Counts are never null; `_order_by` sorts by an alias like a field
(`[["cast", "desc"]]`).

### Trees

For an entity related to itself (`tree` cardinality), `get-tree` returns a root
and everything below it, and `search-tree` returns the matches with every
ancestor. `on` is the label of the relation to follow; it must be a tree
(single-parent) relation of the entity, anything else fails with
`UNKNOWN_TREE_RELATION`. Rows come back as a flat list; the SDKs nest them for
you.

Access rules apply to every row of the walk, and a row you cannot read stops it:
`get-tree` returns nothing below it, `search-tree` returns no ancestors above it,
and a visible row under a hidden parent comes back as the top of its own tree,
with its `on` relation empty.

Filters work like `search`, by level. In `search-tree` the root filters, `_order_by`,
`_limit` and `_offset` pick the matches, and every match comes back with its
ancestors, which don't count toward the limit. `get-tree` is fixed by its root, so
it takes no root filters. In both ops, filters and limits on a relation apply to
that relation, per row.

```json
{"op": "get-tree", "entity": "category", "on": "parent", "root": "<xid>",
 "selections": {"name": null}}
```

### `sql-template`

Analytical SQL that still runs under access rules. Name entity tables in
braces — `{movie}`, `{user_rating.value}` — and pass typed parameters as
`?name:type`:

```json
{"op": "sql-template",
 "template": "SELECT count(*) AS n FROM {user_rating} WHERE value >= ?min:int",
 "params": {"min": 4}}
```

A bare table name (`FROM movie`) is refused, because it would bypass access
rules.

### XSQL

The same reads written as a query document — `{"op": "xsql", "xsql": "…"}`.
See [XSQL.md](XSQL.md).

## Writing

Records are identified by `xid`. Send one to update that record, or mint one on
the client to create a record you can reference in the same batch.

| Op | |
|---|---|
| `stack` | Create or update, and **add** the relations you send. Relations already on the record stay. |
| `sync` | Create or update, and make each relation **you send** exactly what you send — members not listed are unlinked. Relations you leave out are not touched. |
| `slice` | Unlink the relations named in `selections` from the records matching `args`. |
| `delete` | Delete by identity: a unique-key map (one record) or a list of xids (up to 1000). |
| `purge` | Delete everything a search with the same `args` and `selections` would return. |
| `claim` | Lock up to `_limit` free records a search with the same `args` matches to you, and return them per `selections`. Records you already hold match too and get a new lease. Needs a Lock attribute on the entity ([modeling](MODELING.md#entities-and-attributes)). |
| `release` | Clear your locks on records named like `delete`: a unique-key map or a list of xids. |

`slice` and `purge` refuse root `args` that filter through a relation the same
call cuts or deletes (`INVALID_FILTER`): root `args` pick the parent records,
not which related rows go. Narrow the related rows on the relation itself,
`"tags": [{"args": {"name": {"_eq": "red"}}}]`. Filtering a purge through a
relation it does not delete needs only read access to the related entity.

A `purge` or `slice` acts only on what you send, and nothing is changed when it
is refused (`INVALID_FILTER`):

- A condition without a value is refused, not dropped (rule
  [`not_sent`](ERRORS.md#not_sent)): `{}`, a missing value, `null` on any
  operator but `_eq` and `_neq`, an empty list on any operator but `_in` and
  `_not_in`, an empty `_and`, an `_and` or `_or` branch that is `{}` or `null`,
  a `null` `_limit` or `_offset`. Dropping it would widen the call to more rows
  than you asked for.
- A `purge` needs a condition or a `_limit`, and a `slice` needs a condition on
  the records it starts from or on the relation it cuts (rule
  [`unbounded`](ERRORS.md#unbounded)). A condition that matches every row is not
  a condition: an empty `_not_in`, an `_or` with such a branch (or with a branch
  that holds only `_limit` or `_offset`), `_not` over an empty `_in`. A `_limit`
  does not bound a `slice`. For a `purge`, a relation with `_join` `"inner"` or
  `"none"` (XSQL `-rel`, `!rel`) scopes the records and counts.

An empty `_in` is a condition: it matches nothing, so the call changes nothing.
The same goes for an empty `_or`, and for `_not` over a condition that matches
every row.

```json
{"op": "stack", "entity": "user_rating",
 "data": {"value": 5, "movie": {"xid": "…"}}}
```

`data` may be one record or a list. Nested records in `data` are created or
updated and linked in the same transaction.

### Relation data

The schema (`GET /schema`) gives each relation a `cardinality`:

| `cardinality` | `data` takes | |
|---|---|---|
| `one` | one record, or `null` to unlink | `"studio": {"xid": "…"}` |
| `many` | an array of records, `[]` for none | `"genres": [{"xid": "…"}, {"xid": "…"}]` |

A record with only `xid` links an existing record, one with more fields also
updates it, and one without `xid` creates it. A bare xid, or one record where
an array belongs, is refused with `BAD_DATA_SHAPE`
([relation_data](ERRORS.md#relation_data)).

`stack` and `sync` differ only in what happens to the relations you send:

```json
{"op": "sync", "entity": "movie",
 "data": {"xid": "…", "genres": [{"xid": "…"}, {"xid": "…"}]}}
```

After this `sync` the movie has exactly these two genres; any other it had is
unlinked. The same `data` under `stack` adds the two and keeps the rest. A
relation absent from `data` is untouched by both.

A one-to-one target has one owner, and a one-to-many child has one parent.
Linking it to a record — or listing the child under a parent — moves it
there: the record that held it is unlinked in the same write, under `stack`
and `sync` alike. Taking it is a change to that previous owner, so your access
rules must let you see and write it. One write that gives a target or a child
two owners is refused. Listing a child its parent already holds changes
nothing. Many-to-many links are never moved.

### Deleting

`delete` names records by identity, never by filter:

```json
{"op": "delete", "entity": "movie", "data": {"xid": "…"}}
```

`data` is a map of one unique key (one record) or a list of up to 1000 xids.
For "everything matching", use `purge` with the `args` of a search.

### Transactions

One write is one transaction: a `stack` or `sync` commits its whole `data`, one
record or a list, with everything nested in it, or none of it. Send the records
of one entity as one list, never one operation per record.

Several operations in one request (a batch: `@batch` in XSQL, the SDKs' batch)
commit one by one, in order, and then the reads run, so a request can write and
read the result back. A failed write doesn't undo the writes before it: writes
that must succeed together go into one write.

## Errors

Branch on `error.code`; messages may change. An error with a `rule` carries
`hint`, the fix, and `doc`, its section in [Errors](ERRORS.md).

| Code | |
|---|---|
| `UNAUTHORIZED` | No or invalid token (HTTP 401). |
| `FORBIDDEN` | Missing scope for this operation. |
| `ENTITY_FORBIDDEN`, `ATTRIBUTE_FORBIDDEN` | Your roles may not touch this entity, or write this attribute ([ACCESS.md](ACCESS.md)). |
| `UNKNOWN_ENTITY`, `UNKNOWN_ATTRIBUTE` | Not in the model, or not visible to you. Carries a `hint` when a close name exists. |
| `UNKNOWN_OPERATOR`, `BAD_ARGS_SHAPE` | A typo in `args`. |
| `INVALID_ORDER` | `_order_by` gives a relation or reference a plain direction, an attribute a field map, or goes through a relation your roles may not read ([order_by_entry](ERRORS.md#order_by_entry)). |
| `INVALID_JOIN` | `_join` is not `left`, `inner` or `none`, or `none` is used in `slice`. |
| `INVALID_FILTER` | `slice` or `purge` root `args` filter through a relation the same call cuts or deletes, a `purge` or `slice` carries a condition without a value or nothing to bound it, or a reference is compared to something other than an xid. |
| `UNIQUE_VIOLATION`, `NOT_NULL_VIOLATION`, `FK_VIOLATION`, `CHECK_VIOLATION`, `TYPE_CAST_FAILURE` | The database refused the write. |
| `DELETE_FORBIDDEN` | The record exists but your access rules hide it. |
| `ROW_FORBIDDEN` | The write changes a record your access rules let you see but not write. |
| `RECORD_LOCKED` | Another user holds a lock on a record whose attributes the write changes ([record_lock](ERRORS.md#record_lock)). |
| `SLOT_OCCUPIED` | The link you are replacing, or the one-to-one target or one-to-many child you are taking, belongs to a record your access rules hide. |
| `BAD_DATA_SHAPE` | `data` contradicts the model, e.g. one write gives a one-to-one target or a one-to-many child two owners. |
| `REF_NOT_FOUND` | A linked record, given by its xid or a unique key alone, matches none you can read, and you may not create it ([linked_record](ERRORS.md#linked_record)). |
| `XSQL_PARSE_ERROR` | With line and column. |
| `TIMEOUT` | The statement was cancelled. |
| `INTERNAL_ERROR` | Details are in the server log only. |

## Live data

Use `watch` in an SDK. Underneath, `GET /data/events` is a server-sent event stream
of what changed, scoped by `POST /data/subscription/set`; the SDK re-runs your query
on each event, so every refresh passes access rules again. Streams close after
15 minutes and SDKs reconnect. One set may watch at most 10,000 distinct records
per session (your own, and each `acting_sid` separately); more refuses the whole set
with `TOO_MANY_RECORDS`. One user may hold at most 32 open streams per client;
opening one more closes that user's oldest stream, and its SDK reconnects.

A stream that is never pinged is closed after 15 minutes. An SDK can instead
`POST /data/subscription/ping?stream=<id>` about every 120 seconds (answer `200 {"ok": true}`,
or `404 STREAM_NOT_FOUND` when the stream is gone, in which case it reconnects). A stream that
pings has no 15-minute close; it is closed when 5 minutes pass without a ping, and every
`/data/subscription/set` for it counts as a ping.

A data item that carries `acting_sid` is checked when the set is applied, and the
answer reports each session it changed: `{"ok": true, "sessions": {"<sid>": {"code": "SESSION_INACTIVE"}}}`
(no `records`) means that session's whole group was dropped (`SESSION_NOT_FOUND`,
`SESSION_INACTIVE`, `SESSION_CLIENT_MISMATCH`, `USER_INACTIVE`, `TARGET_FORBIDDEN`),
and `{"<sid>": {"code": "RECORD_NOT_READABLE", "records": ["<xid>"]}}` means only
those records were dropped. The other items in the set still apply. When a session
is killed the stream pushes `{"type": "session/ended", "sid": "<sid>"}`; SDK watches
of that session end with a `session/ended` sentinel, and a watch that lost records
gets a `records/unreadable` sentinel.

## History

`POST /history` reads the audit history of a record: its state at a point in
time, the changes between two points, and who made them. See
[DATALINE.md](DATALINE.md#history).
