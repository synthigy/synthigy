;   Synthigy — model-driven IAM and data platform
;   Copyright (C) 2026 Robert Geršak
;   SPDX-License-Identifier: BUSL-1.1
;
;   Licensed under the Business Source License 1.1 — see LICENSE. Free in
;   production for individuals, non-profits, education and organisations
;   up to EUR 5M; larger organisations, integrators deploying for them and
;   hosted-service providers need a commercial license. Each version
;   becomes GPL-2.0-or-later / Apache-2.0 four years after release.
;   Commercial licensing: r.gersak@gmail.com  See COMMERCIAL.md.

(ns synthigy.dataset.sql.protocol
  "Core protocols for database abstraction, extended over database record types.")

;;; ============================================================================
;;; Protocol 1: TypeCodec
;;; ============================================================================

(defprotocol TypeCodec
  "Encode/decode values to/from database-specific types."
  (encode [db type value]
    "Encode Clojure value to database-specific representation for the ERD model type.")
  (decode [db type value]
    "Decode database value to Clojure representation for the ERD model type."))

;;; ============================================================================
;;; Protocol 2: SQLDialect
;;; ============================================================================

(defprotocol SQLDialect
  "Generate database-specific SQL syntax."
  (like-operator [db case-sensitive?]
    "Return the LIKE operator for the requested case sensitivity.")
  (limit-offset-clause [db limit offset]
    "Generate LIMIT/OFFSET clause for pagination.")
  (in-subquery-expr [db column subquery]
    "SQL true when `column` is one of the values `subquery` selects, `subquery` evaluated once per outer row.")
  (placeholder-for-type [db field-type]
    "Generate placeholder for a parameterized value with optional type cast.")
  (excluded-ref [db column]
    "Generate reference to the excluded row in an UPSERT.")
  (max-bind-params [db]
    "Hard cap on bound parameters per prepared statement, used to size bulk-write chunks.")
  (row-lock-clause [db]
    "SELECT suffix locking the selected rows until commit, or nil where writers are serialized anyway.")
  (now-expr [db]
    "SQL for the database's current time, in the format timestamp columns store.")
  (now-plus-seconds-expr [db]
    "SQL for the current time plus one bound parameter of seconds.")
  (seconds-until-expr [db timestamp-sql]
    "SQL for the seconds from now until `timestamp-sql`.")
  (claim-lock-clause [db alias]
    "Suffix of claim's roots select that skips rows another claim is taking, or nil."))

;;; ============================================================================
;;; Protocol 3: SchemaManager
;;; ============================================================================

(defprotocol SchemaManager
  "Query and manage database schema."
  (get-tables [db]
    "List all non-system table names.")
  (get-columns [db table]
    "Return column info maps (:name :type :nullable :default) for a table.")
  (get-enums [db]
    "Return enum info maps (:name :values), or nil if unsupported.")
  (table-exists? [db table]
    "Check if table exists.")
  (column-exists? [db table column]
    "Check if column exists in table.")
  (list-tables-like [db pattern]
    "List tables matching SQL LIKE pattern.")
  (drop-table! [db table]
    "Drop a single table with IF EXISTS + CASCADE; true if dropped.")
  (drop-tables-like! [db pattern]
    "Drop all tables matching SQL LIKE pattern; returns count dropped.")
  (truncate-table! [db table]
    "Remove all rows from a table, keeping its structure.")
  (list-types-like [db pattern]
    "List custom types matching SQL LIKE pattern.")
  (drop-type! [db type-name]
    "Drop a single custom type with IF EXISTS + CASCADE; true if dropped.")
  (drop-types-like! [db pattern]
    "Drop all custom types matching SQL LIKE pattern; returns count dropped."))
