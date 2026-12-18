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

(ns synthigy.db
  "Database abstraction protocols, records and global state."
  (:import
    [java.util.concurrent.atomic LongAdder]))

;;; ============================================================================
;;; Global State
;;; ============================================================================

(defonce ^:dynamic *db* nil)

(def ^:dynamic *waited*
  "LongAdder of the nanoseconds the running operation waited for a connection or the write lock, or nil."
  nil)

(def ^:dynamic *deadline*
  "System/nanoTime past which the running operation's statements are stopped, or nil."
  nil)

(defn add-wait!
  "Adds `ns` waited nanoseconds to the running operation's counter, if one is bound."
  [ns]
  (when-let [^LongAdder w *waited*]
    (.add w (long ns))))

;;; ============================================================================
;;; Database Abstraction Protocol
;;; ============================================================================

(defprotocol ModelQueryProtocol
  (sync-entity
    [this entity-id data]
    "Synchronize entity records with input data, removing relations absent from input.")
  (stack-entity
    [this entity-id data]
    "Stack input data on top of current DB state.")
  (slice-entity
    [this entity-id args selection]
    "Delete relations between entities based on input data.")
  (get-entity
    [this entity-id args selection]
    "Return a single record matching args, shaped by selection.")
  (get-entity-tree
    [this entity-id root on selection]
    "Return records as a tree built from root by recursing 'on'.")
  (search-entity
    [this entity-id args selection]
    "Return all records matching args, shaped by selection.")
  (search-entity-tree
    [this entity-id on args selection]
    "Search records with recursive 'on' traversal, shaped by selection.")
  (purge-entity
    [this entity-id args selection]
    "Delete all records matching args and return deleted data per selection.")
  (delete-entity
    [this entity-id data]
    "Delete entity records identified by data."))

(defprotocol RecordLockProtocol
  (claim-entity
    [this entity-id args selection]
    "Lock the free rows args select to the caller and return them per selection.")
  (release-entity
    [this entity-id data]
    "Clear the locks of the rows data names.")
  (sweep-locks
    [this]
    "Clear every expired lock; returns seconds to the next expiry, or nil when none is held."))

;;; ============================================================================
;;; Database Records
;;; ============================================================================

(defrecord Postgres  [host port user db password max-connections datasource])
(defrecord SQLite    [path datasource writer])
(defrecord Cockroach [host port user db password max-connections datasource])

;;; ============================================================================
;;; Read-only transactions
;;; ============================================================================

(defprotocol ReadOnly
  (read-only-statements [db]
    "{:on :off} SQL that makes the current transaction read only, and undoes it when the setting outlives the transaction."))

(extend-protocol ReadOnly
  Object
  (read-only-statements [_] {:on "SET TRANSACTION READ ONLY"}))

;;; ============================================================================
;;; Model Lock
;;; ============================================================================

(defprotocol ModelLock
  (hold-model-lock [db holder f]
    "Calls `(f outer?)` holding the model lock, or throws MODEL_BUSY naming the change that holds it."))

(defonce model-lock (java.util.concurrent.locks.ReentrantLock.))

(defonce model-lock-holder (atom nil))

(defn model-busy-ex
  [{:keys [action dataset version by since] :as holder}]
  (ex-info (str "Another model change is running: " (name (or action "change"))
                (when dataset (str " of " dataset (when version (str " " version))))
                (when by (str " by " by))
                (when since (str ", since " since))
                ". Try again when it finishes.")
           {:code "MODEL_BUSY" :rule "model_lock" :details holder}))

(extend-protocol ModelLock
  Object
  (hold-model-lock [_ holder f]
    (let [^java.util.concurrent.locks.ReentrantLock lock model-lock]
      (if-not (.tryLock lock)
        (throw (model-busy-ex @model-lock-holder))
        (let [outer? (= 1 (.getHoldCount lock))]
          (when outer? (reset! model-lock-holder holder))
          (try
            (f outer?)
            (finally
              (when outer? (reset! model-lock-holder nil))
              (.unlock lock))))))))

;;; ============================================================================
;;; Login Page Store
;;; ============================================================================

(defprotocol LoginPageStore
  "Versioned zip bundles served as custom OAuth login pages."
  (put-login-page [db name zip digest uploaded-by]
    "Store zip as the next version of name, inactive; returns that version.")
  (login-pages [db]
    "Every stored version without its zip, newest first.")
  (login-page-zip [db name version])
  (active-login-pages [db]
    "{name {:version :digest}} for every active bundle.")
  (activate-login-page [db name version]
    "Make version the only active one of name; nil version deactivates name.")
  (delete-login-page [db name version]))

;;; ============================================================================
;;; Database Error Translation
;;; ============================================================================

(defprotocol Translator
  (translate-db-exception [db ^java.sql.SQLException e]
    "Translate a native SQL exception into an ex-info with canonical :code and optional :details, or nil if unrecognized; must be pure."))

(extend-protocol Translator
  SQLite
  (translate-db-exception [_ _] nil)
  Cockroach
  (translate-db-exception [_ _] nil))

;;; ============================================================================
;;; Dialect
;;; ============================================================================

(defprotocol Dialect
  "Per-backend SQL fragments and JDBC value codecs; shared code never branches on backend class."
  (json-param [db json-str]
    "JDBC parameter value for a JSON column, from a JSON string.")
  (json-column [db v]
    "JSON string from a JSON column value as JDBC returned it.")
  (table-exists? [db table])
  (column-exists? [db table column])
  (ddl [db]
    "DDL fragment map: :serial-pk, :json, :now.")
  (json-text [db expr]
    "Expression yielding JSON `expr` as text.")
  (json-get-text [db expr k]
    "Expression yielding key `k` of JSON `expr` as text.")
  (json-remove [db expr k]
    "Expression yielding JSON `expr` without key `k`.")
  (cast-placeholder [db type]
    "Bind placeholder cast to SQL type `type`.")
  (template-sql [db raw-sql]
    "Adapt Postgres-dialect template SQL for this backend."))
