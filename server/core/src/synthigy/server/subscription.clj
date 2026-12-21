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

(ns synthigy.server.subscription
  "Server-agnostic /data subscriptions: full-set-replace sessions streamed over SSE."
  (:require
   [clojure.core.async :as async]
   [clojure.set :as set]
   [clojure.string :as str]
   [synthigy.log :as log]
   [synthigy.dataset :as dataset]
   [synthigy.dataset.access :as daccess]
   [synthigy.dataset.core :as core]
   [synthigy.dataset.delta :as delta]
   [synthigy.dataset.id :as id]
   [synthigy.dataset.sql.query :as sql-query]
   [synthigy.iam.access :as access]
   [synthigy.json :as json]
   [synthigy.engine.subscription :as trans]
   [synthigy.oauth.authentication :as auth]
   [synthigy.oauth.core :as oauth]
   [synthigy.traffic :as traffic]
   [synthigy.engine :as engine]
   [synthigy.server.data :as data]
   [patcho.lifecycle :as lifecycle])
  (:import
   [java.time Instant]
   [java.util LinkedHashMap]
   [java.util.concurrent ScheduledFuture ScheduledThreadPoolExecutor ThreadFactory TimeUnit]))

(declare ensure-delta-loop! ensure-model-loop! cleanup-identity! clear-subscriptions!
         ensure-model-chan fan-out!)

;;; ============================================================================
;;; Configuration
;;; ============================================================================

(def supported-types
  "Subscription types currently implemented."
  #{"data" "entity" "relation" "deployed-model" "runtime-model"})

;;; ============================================================================
;;; State
;;; ============================================================================

(defonce ^:private subscriptions-state (atom {}))

(defonce ^:private event-streams (atom {}))

(defonce ^:private loops (atom {}))

(defonce ^:private stream-sessions (atom {}))

(defonce ^:private stream-logins (atom {}))

(defonce ^:private outboxes (atom {}))

(defonce ^:private expiries (atom {}))

(defonce ^:private pings (atom {}))

;;; ============================================================================
;;; Pending changes: one entry per record, merged, never dropped
;;; ============================================================================

(defn pending
  "A per-record merge map plus a one-slot wake channel."
  ([] (pending (async/chan (async/dropping-buffer 1))))
  ([wake] {:map (LinkedHashMap.) :wake wake}))

(defn pending-put!
  "Fold item into the entry under k; an empty fold removes the entry."
  [{:keys [^LinkedHashMap map wake]} k item fold]
  (locking map
    (let [v (fold (.get map k) item)]
      (if (seq v) (.put map k v) (.remove map k))))
  (async/offer! wake true))

(defn pending-drain!
  [{:keys [^LinkedHashMap map]}]
  (locking map
    (let [out (into [] cat (.values map))]
      (.clear map)
      out)))

(defn pending-size
  [{:keys [^LinkedHashMap map]}]
  (locking map (.size map)))

(defn change-type [x]
  (keyword (or (get-in x [:delta :type]) (get-in x [:data :type]))))

(defn change-op [x]
  (some-> (change-type x) name))

(defn change-path [x]
  (if (:delta x) [:delta :data] [:data]))

(defn mark-merged [x]
  (if (:delta x) (assoc x :merged true) (assoc-in x [:data :merged] true)))

(defn fold-change
  "Append one record or link change; only an update after an update merges, keeping the first before and marked merged."
  [changes change]
  (let [prev (peek changes)
        path (change-path change)]
    (if (and prev (= "update" (change-op prev) (change-op change)))
      (conj (pop changes) (-> (if (contains? (get-in prev path) :before)
                                (assoc-in change (conj path :before) (get-in prev (conj path :before)))
                                (update-in change path dissoc :before))
                              mark-merged))
      (conj (or changes []) change))))

(defn envelope-key
  [envelope]
  (let [data (get-in envelope [:delta :data])]
    (if (= "relation" (some-> envelope :delta :type namespace))
      [:link (:element envelope) (:from-xid data) (:to-xid data)]
      [:record (:entity-xid data) (:record-xid data)])))

(defn event-key
  [{:keys [event data]}]
  (let [t (:type data)]
    (cond
      (not= event "data")                                   [:once (Object.)]
      (and (string? t) (str/starts-with? t "record/"))      [:record (:record-xid data)]
      (#{"relation/link" "relation/unlink"} t)              (into [:link] (:data data))
      (= t "entity/touched")                                [:entity (:entity data)]
      (= t "relation/touched")                              [:relation (:relation data)]
      :else                                                 [:once (Object.)])))

(declare merge-entity-pokes)

(defn fold-event
  [k]
  (case (first k)
    (:record :link) fold-change
    :entity         (fn [old ev] [(merge-entity-pokes (conj (or old []) ev))])
    :relation       (fn [_ ev] [ev])
    (fn [old ev] (conj (or old []) ev))))

(def max-outbox
  "Pending entries one stream may hold before it is closed so its client reconnects."
  10000)

(def ping-timeout-ms
  "Silence after which a stream that has pinged is closed."
  300000)

(def max-streams
  "Open SSE streams one user may hold per client."
  32)

(def max-records
  "Distinct records one session's data subscriptions (own, or one acting_sid) may watch."
  10000)

(defn claim-loop!
  "Claim the loop slot for [identity-key kind]; the winner gets a token that only it can release with."
  [identity-key kind]
  (let [token (Object.)
        [_ now] (swap-vals! loops (fn [m] (if (get-in m [identity-key kind]) m (assoc-in m [identity-key kind] token))))]
    (when (identical? token (get-in now [identity-key kind]))
      token)))

(defn end-loop!
  "Release a loop slot, only if it is still held with `token`."
  [identity-key kind token]
  (swap! loops (fn [m]
                 (if (identical? token (get-in m [identity-key kind]))
                   (let [m' (update m identity-key dissoc kind)]
                     (if (seq (get m' identity-key)) m' (dissoc m' identity-key)))
                   m))))

;;; ============================================================================
;;; Identity
;;; ============================================================================

(defn request-identity
  "[sub client_id] identity key from the request + auth context; with IAM off,
   falls back to the x-synthigy-client header/param."
  [request iam]
  (if iam
    (let [{:keys [sub client_id]} (:claims iam)]
      [(or sub (some-> (:principal iam) id/extract)) client_id])
    ["anonymous" (or (get-in request [:headers "x-synthigy-client"])
                     (get-in request [:query-params "client"]))]))

(defn request-stream
  "The client-minted stream id of the request (?stream= or the X-Synthigy-Stream header), or nil."
  [request]
  (let [sid (or (get-in request [:query-params "stream"])
                (get-in request [:headers "x-synthigy-stream"]))]
    (when (and (string? sid) (re-matches #"[A-Za-z0-9_-]{8,64}" sid))
      sid)))

(defn body-stream
  "The stream id a /set body names, whichever way its keys were parsed."
  [body]
  (let [sid (or (get body "stream") (get body :stream))]
    (when (string? sid) sid)))

(defn stream-session
  "The session key of one stream: its identity plus the stream id."
  [identity-key stream-id]
  [(first identity-key) (second identity-key) stream-id])

(defn session-key
  "Where a subscription request applies: the named stream's own session, else (no id) the identity-wide one."
  [identity-key stream-id]
  (cond
    (nil? stream-id) identity-key
    (contains? @event-streams (stream-session identity-key stream-id)) (stream-session identity-key stream-id)
    :else (throw (ex-info "No open event stream with that id; open /data/events?stream=<id> first"
                          {:code "STREAM_NOT_FOUND" :stream stream-id}))))

;;; ============================================================================
;;; Subscription Management
;;; ============================================================================

(defn data-sub-key
  [identity-key]
  [::data identity-key])

(defn ensure-data-pending
  [identity-key]
  (-> (swap! subscriptions-state update-in [identity-key :data :pending] #(or % (pending)))
      (get-in [identity-key :data :pending])))

(defn data-records
  [identity-key]
  (apply set/union #{} (vals (get-in @subscriptions-state [identity-key :data :records]))))

(defn collect-data-interest
  "Compute the plug interest descriptor from the identity's current :data state."
  [identity-key]
  (let [records (data-records identity-key)
        ops     (get-in @subscriptions-state [identity-key :data :operations])
        ops-set (when (seq ops)
                  (set (mapcat (fn [op]
                                 (case op
                                   "change" [:insert :update]
                                   "delete" [:delete]
                                   "insert" [:insert]
                                   "update" [:update]
                                   "link"   [:link]
                                   "unlink" [:unlink]
                                   [(keyword op)]))
                               ops)))]
    (cond-> {}
      (seq records) (assoc :record-xids   records
                           :endpoint-xids records)
      ops-set       (assoc :ops ops-set))))

(defn recompute-data-subscription!
  "Re-register the identity's delta subscription with its current interest, or unsubscribe when empty."
  [identity-key]
  (let [interest (collect-data-interest identity-key)
        sub-key  (data-sub-key identity-key)]
    (if (seq interest)
      (let [p (ensure-data-pending identity-key)]
        (delta/subscribe-inline!
         sub-key interest
         (fn [envelope] (pending-put! p (envelope-key envelope) envelope fold-change))))
      (delta/unsubscribe! sub-key))))

(defn normalize-data-item
  "Validate a data subscription item; legacy entity-firehose fields are hard-rejected."
  [item]
  (let [legacy-keys (set/intersection (set (keys item))
                                      #{"entity" "entities" "relations" "firehose"
                                        :entity :entities :relations :firehose})]
    (when (seq legacy-keys)
      (throw (ex-info (str "`data` subscription items take `records` only. "
                           "Found " (pr-str legacy-keys) " — did you mean "
                           "`{type: \"entity\", entities: [...]}` or "
                           "`{type: \"relation\", relations: [...]}` ?")
                      {:code "INVALID_SUBSCRIPTION"
                       :unknown-fields legacy-keys}))))
  (let [records-spec (or (get item "records") (get item :records))
        operations   (when-let [ops (or (get item "operations") (get item :operations))]
                       (when-not (sequential? ops)
                         (throw (ex-info "operations must be an array"
                                         {:code "INVALID_OPERATIONS"})))
                       (set ops))]
    (when (or (nil? records-spec) (not (sequential? records-spec)))
      (throw (ex-info "Missing required field `records` on data subscription item"
                      {:code "MISSING_RECORDS"})))
    (let [records (into #{} (filter string?) records-spec)]
      (when (empty? records)
        (throw (ex-info "`records` must be a non-empty array of xid strings"
                        {:code "EMPTY_RECORDS"})))
      {:records    records
       :operations operations
       :sid        (let [sid (get item "acting_sid" (get item :acting_sid))]
                     (when-let [{:keys [message code]} (data/acting-sid-violation sid)]
                       (throw (ex-info message {:code code})))
                     sid)})))

(defonce ^ScheduledThreadPoolExecutor timer
  (doto (ScheduledThreadPoolExecutor.
         1 (reify ThreadFactory
             (newThread [_ r] (doto (Thread. ^Runnable r "synthigy-subscription-timer") (.setDaemon true)))))
    (.setRemoveOnCancelPolicy true)))

(defn own-timeout
  "A channel that closes after `ms`, never shared with another caller."
  [ms]
  (let [c (async/chan)]
    (.schedule timer ^Runnable #(async/close! c) (long ms) TimeUnit/MILLISECONDS)
    c))

(defn flush-loop!
  "Per-session go-loop: wait for pending changes, let 100 ms gather, drain, handle; errors are logged and a dead loop gives its slot back."
  [identity-key loop-kind p handle]
  (when-let [token (claim-loop! identity-key loop-kind)]
    (async/go
      (try
        (loop []
          (when (async/<! (:wake p))
            (async/<! (own-timeout 100))
            (let [batch (pending-drain! p)]
              (when (seq batch)
                (try (handle batch)
                     (catch Throwable e
                       (log/error! {:id ::flush-failed
                                    :data {:action :writing :subject :subscription :kind loop-kind}
                                    :msg "Subscription flush failed"}
                                   e)))))
            (recur)))
        (catch Throwable e
          (log/error! {:id ::flush-loop-died
                       :data {:action :writing :subject :subscription :kind loop-kind}
                       :msg "Subscription flush loop died"}
                      e))
        (finally
          (end-loop! identity-key loop-kind token))))))

(defn coalesce-loop!
  "Translate each drained batch, fold it per coalesce-key-fn (merge-fn folds a group, default last), fan out."
  ([identity-key loop-kind p translate-fn coalesce-key-fn]
   (coalesce-loop! identity-key loop-kind p translate-fn coalesce-key-fn last))
  ([identity-key loop-kind p translate-fn coalesce-key-fn merge-fn]
   (flush-loop! identity-key loop-kind p
                (fn [batch]
                  (let [coalesced (->> (into [] (keep translate-fn) batch)
                                       (group-by coalesce-key-fn)
                                       (vals)
                                       (mapv merge-fn))]
                    (when (seq coalesced)
                      (fan-out! identity-key coalesced)))))))

(defn ensure-track-pending!
  [identity-key track-key]
  (-> (swap! subscriptions-state update-in [identity-key track-key :pending] #(or % (pending)))
      (get-in [identity-key track-key :pending])))

(defn entity-sub-key   [identity-key] [::entity   identity-key])
(defn relation-sub-key [identity-key] [::relation identity-key])

(defn recompute-entity-subscription!
  [identity-key]
  (let [names   (get-in @subscriptions-state [identity-key :entity :name-by-xid])
        xids    (set (keys names))
        ops     (get-in @subscriptions-state [identity-key :entity :ops])
        sub-key (entity-sub-key identity-key)]
    (if (seq xids)
      (let [p (ensure-track-pending! identity-key :entity)]
        (delta/subscribe-inline!
         sub-key (cond-> {:entity-xids xids} (seq ops) (assoc :ops ops))
         (fn [envelope]
           (pending-put! p [(-> envelope :delta :data :entity-xid) (change-op envelope)] envelope (fn [_ e] [e])))))
      (delta/unsubscribe! sub-key))))

(defn recompute-relation-subscription!
  [identity-key]
  (let [names   (get-in @subscriptions-state [identity-key :relation :name-by-xid])
        xids    (set (keys names))
        ops     (get-in @subscriptions-state [identity-key :relation :ops])
        sub-key (relation-sub-key identity-key)]
    (if (seq xids)
      (let [p (ensure-track-pending! identity-key :relation)]
        (delta/subscribe-inline!
         sub-key (cond-> {:relation-xids xids} (seq ops) (assoc :ops ops))
         (fn [envelope] (pending-put! p (:element envelope) envelope (fn [_ e] [e])))))
      (delta/unsubscribe! sub-key))))

(defn translate-entity-delta
  "Stripped SSE shape for entity pokes: {type entity ts operations} only; entity echoes the
   client's verbatim original string via name-by-xid."
  [{:keys [delta]} name-by-xid]
  (when-let [client-name (get name-by-xid (-> delta :data :entity-xid))]
    {:event "data"
     :data  {:type   "entity/touched"
             :entity client-name
             :ts     (-> delta :data :ts)
             :operations [(name (:type delta))]}}))

(defn merge-entity-pokes
  "One poke per entity per window, carrying the union of the operations it folded."
  [pokes]
  (assoc-in (last pokes) [:data :operations]
            (into [] (sort (into #{} (mapcat #(get-in % [:data :operations])) pokes)))))

(defn translate-relation-delta
  "Stripped SSE shape for relation pokes: {type relation ts} only."
  [{:keys [element delta]} name-by-xid]
  (when-let [client-name (get name-by-xid element)]
    {:event "data"
     :data  {:type     "relation/touched"
             :relation client-name
             :ts       (-> delta :data :ts)}}))

(defn ensure-entity-delta-loop!
  [identity-key]
  (let [p          (get-in @subscriptions-state [identity-key :entity :pending])
        translate  (fn [env]
                     (translate-entity-delta
                      env
                      (get-in @subscriptions-state [identity-key :entity :name-by-xid])))]
    (coalesce-loop! identity-key :entity p
                    translate (comp :entity :data) merge-entity-pokes)))

(defn ensure-relation-delta-loop!
  [identity-key]
  (let [p          (get-in @subscriptions-state [identity-key :relation :pending])
        translate  (fn [env]
                     (translate-relation-delta
                      env
                      (get-in @subscriptions-state [identity-key :relation :name-by-xid])))]
    (coalesce-loop! identity-key :relation p
                    translate (comp :relation :data))))

(defn apply-data-track
  [state identity-key live? records-by-sid ops]
  (if live?
    (-> state
        (assoc-in [identity-key :data :records]    records-by-sid)
        (assoc-in [identity-key :data :operations] ops))
    (cond-> state
      (get-in state [identity-key :data])
      (update-in [identity-key :data] dissoc :records :operations))))

(defn apply-entity-track
  [state identity-key validated name-by-xid ops]
  (if (seq validated)
    (-> state
        (assoc-in [identity-key :entity :name-by-xid] name-by-xid)
        (assoc-in [identity-key :entity :ops]         ops))
    (cond-> state
      (get-in state [identity-key :entity])
      (update-in [identity-key :entity] dissoc :name-by-xid :ops))))

(defn apply-relation-track
  [state identity-key validated name-by-xid ops]
  (if (seq validated)
    (-> state
        (assoc-in [identity-key :relation :name-by-xid] name-by-xid)
        (assoc-in [identity-key :relation :ops]         ops))
    (cond-> state
      (get-in state [identity-key :relation])
      (update-in [identity-key :relation] dissoc :name-by-xid :ops))))

(defn replace-model-state!
  "Apply the model-subscription side of a set call; anything in the prior state
   but not in desired-types is torn down."
  [identity-key desired-types principal]
  (if (seq desired-types)
    (do (ensure-model-chan identity-key)
        (swap! subscriptions-state assoc-in [identity-key :model :types]
               desired-types)
        (ensure-model-loop! identity-key principal))
    (do (when-let [ch (get-in @subscriptions-state [identity-key :model :chan])]
          (async/unsub dataset/publisher :model/deployed ch)
          (async/close! ch))
        (swap! subscriptions-state update identity-key dissoc :model)
        (swap! loops update identity-key dissoc :model))))

(def client-refusal-codes
  #{"CLIENT_REQUIRED" "CLIENT_NOT_FOUND" "CLIENT_INACTIVE" "PUBLIC_CLIENT_FORBIDDEN" "USER_TOKEN_FORBIDDEN"})

(defn unreadable-by
  [principal records]
  (access/with-principal principal
    (sql-query/unreadable-rows records)))

(defn admit-acting
  [identity-key records-by-sid iam]
  (when (some some? (keys records-by-sid))
    (when-let [e (auth/client-refusal iam)] (throw e)))
  (let [stored (when (= 3 (count identity-key)) (get-in @subscriptions-state [identity-key :data :records]))]
    (reduce-kv
     (fn [acc sid wanted]
       (if (nil? sid)
         (let [held  (set/intersection (get stored nil #{}) wanted)
               fresh (set/difference wanted held)]
           (assoc-in acc [:records nil]
                     (set/union held (set/difference fresh (sql-query/unreadable-rows fresh)))))
         (let [held  (set/intersection (get stored sid #{}) wanted)
               fresh (set/difference wanted held)
               admit (fn [acc records] (cond-> acc (seq records) (assoc-in [:records sid] records)))]
           (cond
             (empty? wanted) acc
             (and (contains? stored sid) (empty? fresh)) (admit acc held)
             :else
             (try
               (let [principal (:principal (engine/acting-principal (auth/acting iam sid) iam))
                     bad (unreadable-by principal fresh)]
                 (cond-> (admit acc (set/union held (set/difference fresh bad)))
                   (seq bad) (assoc-in [:verdict sid] {:code "RECORD_NOT_READABLE" :records (vec (sort bad))})))
               (catch clojure.lang.ExceptionInfo e
                 (let [code (:code (ex-data e))]
                   (if (or (nil? code) (client-refusal-codes code))
                     (throw e)
                     (assoc-in acc [:verdict sid] {:code code})))))))))
     {:records {} :verdict {}}
     records-by-sid)))

(defn set-subscriptions!
  "Replace the full subscription state for identity-key with the request body's
   subscriptions array; items of the same type union, absent items drop, empty
   array clears."
  ([identity-key body principal] (set-subscriptions! identity-key body principal nil))
  ([identity-key body principal iam]
  (access/with-principal principal
    (let [items (or (get body "subscriptions") (get body :subscriptions) [])
          item-type (fn [item] (or (get item "type") (get item :type) "data"))]
      (doseq [item items]
        (let [t (item-type item)]
          (when-not (supported-types t)
            (throw (ex-info (str "Unsupported subscription type: " t)
                            {:code "UNSUPPORTED_TYPE" :type t
                             :supported (vec supported-types)})))))
      (let [data-items     (filter #(= "data"     (item-type %)) items)
            entity-items   (filter #(= "entity"   (item-type %)) items)
            relation-items (filter #(= "relation" (item-type %)) items)
            asked-models   (into #{}
                                 (keep (fn [item]
                                         (let [t (item-type item)]
                                           (when (#{"deployed-model" "runtime-model"} t) t))))
                                 items)
            raw-refused?   (and (asked-models "deployed-model")
                                (not (access/scope-allowed? "dataset:subscription")))
            model-types    (cond-> asked-models raw-refused? (disj "deployed-model"))
            validated-data     (mapv normalize-data-item     data-items)
            validated-entity   (mapv trans/normalize-entity-item   entity-items)
            validated-relation (mapv trans/normalize-relation-item relation-items)
            first-wins (fn [a _b] a)
            wanted         (reduce (fn [m {:keys [sid records]}] (update m sid (fnil set/union #{}) records))
                                   {} validated-data)
            _              (doseq [[sid rs] wanted :when (> (count rs) max-records)]
                             (throw (ex-info (str "A data subscription may watch at most " max-records
                                                  " records per session; asked " (count rs))
                                             {:code "TOO_MANY_RECORDS" :limit max-records
                                              :count (count rs) :acting_sid sid})))
            {:keys [records verdict]} (admit-acting identity-key wanted iam)
            records-by-sid records
            admitted       (filter #(contains? records-by-sid (:sid %)) validated-data)
            data-live?     (boolean (some seq (vals records-by-sid)))
            all-records (reduce set/union #{} (vals records-by-sid))
            all-operations (if (and (seq admitted)
                                    (every? :operations admitted))
                             (reduce set/union #{} (map :operations admitted))
                             nil)
            all-entity-names   (reduce (partial merge-with first-wins) {}
                                       (map :name-by-xid validated-entity))
            all-entity-ops     (when (and (seq validated-entity) (every? :ops validated-entity))
                                 (reduce set/union #{} (map :ops validated-entity)))
            all-relation-names (reduce (partial merge-with first-wins) {}
                                       (map :name-by-xid validated-relation))
            all-relation-ops   (when (and (seq validated-relation) (every? :ops validated-relation))
                                 (reduce set/union #{} (map :ops validated-relation)))]
        (swap! subscriptions-state
               (fn [s]
                 (-> s
                     (apply-data-track     identity-key data-live?         records-by-sid      all-operations)
                     (apply-entity-track   identity-key validated-entity   all-entity-names    all-entity-ops)
                     (apply-relation-track identity-key validated-relation all-relation-names  all-relation-ops))))
        (replace-model-state! identity-key model-types principal)
        (recompute-data-subscription!     identity-key)
        (recompute-entity-subscription!   identity-key)
        (recompute-relation-subscription! identity-key)
        (traffic/count! :subscriptions)
        (let [[user-xid client-id] identity-key]
          (log/debug {:id ::subscription-set
                     :user-xid user-xid
                     :data {:action :set
                            :subject :subscription
                            :client client-id
                            :record-count   (count all-records)
                            :entity-count   (count all-entity-names)
                            :relation-count (count all-relation-names)
                            :operations (when all-operations (vec all-operations))
                            :model-tracks (when (seq model-types) (vec model-types))}}
                    "Subscription state replaced"))
        (cond
          (and (not data-live?)
               (empty? validated-entity)
               (empty? validated-relation)
               (empty? model-types))
          (if (= 3 (count identity-key))
            (clear-subscriptions! identity-key)
            (cleanup-identity! identity-key))

          :else
          (do (when data-live?               (ensure-delta-loop!          identity-key principal))
              (when (seq validated-entity)   (ensure-entity-delta-loop!   identity-key))
              (when (seq validated-relation) (ensure-relation-delta-loop! identity-key))))
        (cond-> {:ok true}
          (seq verdict) (assoc :sessions verdict)
          raw-refused?  (assoc :refused {"deployed-model" {:code "FORBIDDEN"
                                                           :message "Missing required scope: dataset:subscription"}})))))))

(declare touch-stream!)

(defn set-stream-subscriptions!
  "set-subscriptions!, then drop the session again if its stream closed while the set was applied."
  [session body principal iam]
  (let [result (set-subscriptions! session body principal iam)]
    (touch-stream! session)
    (when (and (= 3 (count session)) (not (contains? @event-streams session)))
      (cleanup-identity! session))
    result))

(defn model-fingerprint
  "Set of visible entity+relation IDs for a principal's access context."
  [model principal]
  (access/with-principal principal
    (let [entity-ids (into #{}
                           (comp (map id/extract)
                                 (filter #(daccess/entity-allows? % #{:read})))
                           (core/get-entities model))
          relation-ids (into #{}
                             (keep (fn [rel]
                                     (let [rid (id/extract rel)
                                           fid (id/extract (:from rel))
                                           tid (id/extract (:to rel))]
                                       (when (or (daccess/relation-allows? rid [fid tid] #{:read})
                                                 (daccess/relation-allows? rid [tid fid] #{:read}))
                                         rid))))
                             (core/get-relations model))]
      (into entity-ids relation-ids))))

(defn ensure-model-chan
  "Get or create the model event channel for an identity; swap-vals! so only the
   installer thread runs async/sub."
  [identity-key]
  (let [[old new] (swap-vals! subscriptions-state update-in
                              [identity-key :model :chan]
                              #(or % (async/chan (async/sliding-buffer 10))))
        ch        (get-in new [identity-key :model :chan])]
    (when-not (get-in old [identity-key :model :chan])
      (async/sub dataset/publisher :model/deployed ch))
    ch))

(defn subscription-status
  "Current subscriptions for identity, grouped by type — an exact echo of what
   the client submitted, name lists sorted for stability."
  [identity-key]
  (let [sub            (get @subscriptions-state identity-key)
        data-state     (:data sub)
        entity-state   (:entity sub)
        relation-state (:relation sub)
        data-subs      (for [[sid records] (:records data-state) :when (seq records)]
                         (cond-> {:type "data"
                                  :records (vec records)}
                           sid (assoc :acting_sid sid)
                           (seq (:operations data-state))
                           (assoc :operations (vec (:operations data-state)))))
        entity-sub     (when (seq (:name-by-xid entity-state))
                         (cond-> {:type "entity"
                                  :entities (vec (sort (vals (:name-by-xid entity-state))))}
                           (seq (:ops entity-state))
                           (assoc :operations (mapv name (:ops entity-state)))))
        relation-sub   (when (seq (:name-by-xid relation-state))
                         (cond-> {:type "relation"
                                  :relations (vec (sort (vals (:name-by-xid relation-state))))}
                           (seq (:ops relation-state))
                           (assoc :operations (mapv name (:ops relation-state)))))
        model-subs     (for [t (get-in sub [:model :types])] {:type t})]
    {:subscriptions (vec (cond->> model-subs
                           (seq data-subs) (concat data-subs)
                           entity-sub   (cons entity-sub)
                           relation-sub (cons relation-sub)))}))

;;; ============================================================================
;;; Delta → Event Translation
;;; ============================================================================

(declare destroy-event-stream destroy-identity-stream)

(def ^:private stream-max-lifetime-ms
  "Hard lifetime for one SSE stream."
  900000)

(defn evict-oldest-stream!
  "Close identity-key's oldest stream when it already holds max-streams."
  [identity-key]
  (let [streams (get @event-streams identity-key)]
    (when (>= (count streams) max-streams)
      (let [age #(or (some-> ^ScheduledFuture (get @expiries %) (.getDelay TimeUnit/MILLISECONDS)) 0)
            oldest (apply min-key age streams)]
        (log/debug {:id ::sse-evicted
                    :user-xid (first identity-key)
                    :data {:action :evicted :subject :sse-connection :client (second identity-key)}}
                   "SSE stream limit reached; closing the oldest stream")
        (destroy-event-stream identity-key oldest)))))

(defn create-event-stream
  "Create a new SSE output channel for an identity; with a stream id it also gets a session of its own."
  ([identity-key] (create-event-stream identity-key nil))
  ([identity-key stream-id] (create-event-stream identity-key stream-id nil))
  ([identity-key stream-id login-sid]
  (let [ch (async/chan (async/dropping-buffer 1))
        [user-xid client-id] identity-key
        stream-count (inc (count (get @event-streams identity-key)))
        own (when stream-id (stream-session identity-key stream-id))]
    (when own
      (when-let [old (first (get @event-streams own))]
        (destroy-event-stream identity-key old))
      (swap! stream-sessions assoc ch own)
      (swap! event-streams assoc own #{ch}))
    (evict-oldest-stream! identity-key)
    (swap! outboxes assoc ch (pending ch))
    (when login-sid (swap! stream-logins assoc ch [login-sid identity-key]))
    (swap! event-streams update identity-key (fnil conj #{}) ch)
    (when (pos? stream-max-lifetime-ms)
      (swap! expiries assoc ch
             (.schedule timer
                        ^Runnable (fn []
                                    (when (contains? (get @event-streams identity-key) ch)
                                      (log/debug {:id ::sse-expired
                                                  :user-xid user-xid
                                                  :data {:action :expired :subject :sse-connection
                                                         :client client-id}}
                                                 "SSE stream hit max lifetime; closing so the client reconnects")
                                      (destroy-event-stream identity-key ch)))
                        (long stream-max-lifetime-ms) TimeUnit/MILLISECONDS)))
    (traffic/count! :sse)
    (log/debug {:id ::sse-opened
               :user-xid user-xid
               :data {:action :opened
                      :subject :sse-connection
                      :client client-id
                      :stream-count stream-count
                      :stream stream-id}}
              "SSE connection opened")
    ch)))

(defn destroy-event-stream
  "Remove an SSE output channel and its own session; when the last stream for an identity closes,
   immediately tear the identity-wide session down."
  [session stream-chan]
  (let [identity-key [(first session) (second session)]
        [old _] (swap-vals! stream-sessions dissoc stream-chan)]
    (destroy-identity-stream identity-key stream-chan (get old stream-chan))))

(defn destroy-identity-stream
  [identity-key stream-chan own]
  (when-not own (async/close! stream-chan))
  (swap! outboxes dissoc stream-chan)
  (swap! stream-logins dissoc stream-chan)
  (swap! pings dissoc stream-chan)
  (let [[old _] (swap-vals! expiries dissoc stream-chan)]
    (some-> ^ScheduledFuture (get old stream-chan) (.cancel false)))
  (when own (cleanup-identity! own))
  (swap! event-streams update identity-key disj stream-chan)
  (let [[user-xid client-id] identity-key
        remaining (count (get @event-streams identity-key))
        session-final? (zero? remaining)]
    (log/debug {:id ::sse-closed
               :user-xid user-xid
               :data {:action :closed
                      :subject :sse-connection
                      :client client-id
                      :stream-count remaining
                      :session-final? session-final?}}
              "SSE connection closed")
    (when session-final?
      (swap! event-streams dissoc identity-key)
      (cleanup-identity! identity-key))))

(defn ping-stream!
  "Record a liveness ping for a stream session; the first ping moves the stream from the lifetime close to the silence sweep."
  [session]
  (when-let [ch (first (get @event-streams session))]
    (let [[old _] (swap-vals! pings assoc ch [[(first session) (second session)] (System/currentTimeMillis)])]
      (when-not (contains? old ch)
        (let [[old-expiries _] (swap-vals! expiries dissoc ch)]
          (some-> ^ScheduledFuture (get old-expiries ch) (.cancel false)))))
    true))

(defn touch-stream!
  "Count a request of a stream's session as a ping, if that stream has pinged before."
  [session]
  (when-let [ch (first (get @event-streams session))]
    (swap! pings (fn [m] (if-let [[identity-key _] (get m ch)]
                           (assoc m ch [identity-key (System/currentTimeMillis)])
                           m)))))

(defn sweep-silent-streams!
  "Close every stream that pinged before and has been silent longer than ping-timeout-ms."
  []
  (let [cutoff (- (System/currentTimeMillis) ping-timeout-ms)]
    (doseq [[ch [identity-key last-ping]] @pings
            :when (< last-ping cutoff)]
      (log/debug {:id ::sse-silent
                  :user-xid (first identity-key)
                  :data {:action :expired :subject :sse-connection :client (second identity-key)}}
                 "SSE stream stopped pinging; closing it")
      (destroy-event-stream identity-key ch))))

(defonce ^:private sweeper
  (.scheduleWithFixedDelay timer
                           ^Runnable (fn []
                                       (try (sweep-silent-streams!)
                                            (catch Throwable e
                                              (log/error! {:id ::sweep-failed
                                                           :msg "Silent stream sweep failed"
                                                           :data {:action :expired :subject :sse-connection}}
                                                          e))))
                           30000 30000 TimeUnit/MILLISECONDS))

(defn fan-out!
  "Merge events into the outbox of every SSE stream of a session and wake its writer; a stream past max-outbox is closed."
  [identity-key events]
  (doseq [stream (get @event-streams identity-key)
          :let [ob (get @outboxes stream)]
          :when ob]
    (doseq [ev events
            :let [k (event-key ev)]]
      (pending-put! ob k ev (fold-event k)))
    (when (> (pending-size ob) max-outbox)
      (log/warn {:id ::sse-outbox-full
                 :data {:action :closed :subject :sse-connection :entries (pending-size ob)}}
                "SSE reader too far behind; closing the stream so the client reconnects")
      (destroy-event-stream identity-key stream))))

(defn take-events
  "Every event pending for an SSE stream, merged per record since the last take; nil when there is none."
  [stream-chan]
  (some-> (get @outboxes stream-chan) pending-drain! not-empty))

(defn take-sse
  "take-events, formatted as one SSE payload."
  [stream-chan]
  (when-let [evs (take-events stream-chan)]
    (let [sb (StringBuilder.)]
      (doseq [{:keys [event data]} evs]
        (.append sb "event: ") (.append sb ^String event)
        (.append sb "\ndata: ") (.append sb ^String (json/write-str data))
        (.append sb "\n\n"))
      (.toString sb))))

;; deprecated, not called: kept on Robert's request, see docs/core/synthigy/server/subscription.md
(def readable-ttl-ms 10000)

(defn record-visible
  "The envelope as the bound principal may see it: nil outside its read guards; a delete of a record never checked carries no values."
  [envelope readable]
  (let [{:keys [type data]} (:delta envelope)]
    (if (not= "entity" (some-> type namespace))
      envelope
      (let [k [(:entity-xid data) (:record-xid data)]
            delete? (= "delete" (name type))
            now (System/currentTimeMillis)
            {:keys [ok at]} (get @readable k)
            known (when (and (some? ok) (or delete? (< (- now at) readable-ttl-ms))) ok)]
        (cond
          delete? (do (swap! readable dissoc k)
                      (cond
                        (true? known) envelope
                        (nil? known) (update-in envelope [:delta :data] dissoc :before :after)))
          (some? known) (when known envelope)
          :else (let [ok (boolean (sql-query/row-readable? (:entity-xid data) (:record-xid data)))]
                  (swap! readable assoc k {:ok ok :at now})
                  (when ok envelope)))))))

(defn prune-readable!
  [readable]
  (let [cutoff (- (System/currentTimeMillis) readable-ttl-ms)]
    (swap! readable #(into {} (filter (fn [[_ {:keys [at]}]] (>= at cutoff))) %))))

(defn record-groups
  "The identity's own records and those held under a session id; a record can be in both."
  [identity-key]
  (let [by-sid (get-in @subscriptions-state [identity-key :data :records])]
    {:own    (get by-sid nil #{})
     :acting (apply set/union #{} (vals (dissoc by-sid nil)))}))

(defn signal-only
  [event]
  (update event :data dissoc :before :after))

(defn with-seq*
  [envelope events]
  (let [seq-no (:seq envelope)]
    (cond->> events
      seq-no             (map #(assoc-in % [:data :seq] seq-no))
      (:merged envelope) (map #(assoc-in % [:data :merged] true)))))

(defn envelope-events
  "SSE events for one envelope: own records keep their values, acting-only records go signal-only."
  [envelope attr-key-idx {:keys [own acting]} roles]
  (let [records   (set/union own acting)
        translate #(trans/translate-delta % attr-key-idx records roles)
        with-seq  (partial with-seq* envelope)]
    (if (= "entity" (some-> envelope :delta :type namespace))
      (let [rx (get-in envelope [:delta :data :record-xid])]
        (if (contains? own rx)
          (with-seq (translate envelope))
          (when (contains? acting rx)
            (map signal-only (with-seq (translate envelope))))))
      (with-seq (translate envelope)))))

(defn ensure-delta-loop!
  "Per-session flush loop translating drained record changes into SSE events under the principal's roles."
  [identity-key principal]
  (let [p        (get-in @subscriptions-state [identity-key :data :pending])
        roles    (access/project-role-xids principal)]
    (when p
      (flush-loop! identity-key :data p
                   (fn [batch]
                     (let [attr-key-idx (sql-query/attribute-key-index)
                           groups       (record-groups identity-key)
                           events       (access/with-principal principal
                                          (into [] (mapcat #(envelope-events % attr-key-idx groups roles)) batch))]
                       (when (seq events)
                         (fan-out! identity-key events))))))))

(defn ensure-model-loop!
  "Model event go-loop for an identity; closes over the principal for per-user
   model filtering."
  [identity-key principal]
  (when-let [token (claim-loop! identity-key :model)]
    (let [model-chan (get-in @subscriptions-state [identity-key :model :chan])
          superuser? (access/with-principal principal
                       (daccess/superuser?))
          fingerprint (atom (when-not superuser?
                              (model-fingerprint (dataset/deployed-model) principal)))]
      (async/go-loop []
        (if-let [{:keys [model] :as event} (async/<! model-chan)]
          (let [lock? (contains? event :busy)
                notify? (cond
                          lock? true
                          superuser? true
                          :else (let [new-fp (model-fingerprint model principal)
                                      old-fp @fingerprint]
                                  (when (not= new-fp old-fp)
                                    (reset! fingerprint new-fp)
                                    true)))]
            (when notify?
              (let [types (get-in @subscriptions-state [identity-key :model :types])
                    ts    (str (Instant/now))
                    data  (cond
                            (not lock?) {:action "deploy" :timestamp ts}
                            (:busy event) {:action "busy" :busy (:busy event) :timestamp ts}
                            :else {:action "idle" :timestamp ts})]
                (when (seq types)
                  (fan-out! identity-key (mapv (fn [t] {:event t :data data}) types)))))
            (recur))
          (end-loop! identity-key :model token))))))

(comment
  (require '[synthigy.transit :refer [->transit]])
  (fan-out!
   ["admin" "SYNTHIGYCOMPONENTSPUBLICCLIENTFOROAUTHFLOWPOPUPWIN"]
   [{:event "deployed-model"
     :data {:action "deploy"
            :timestamp (str (Instant/now))
            :model (->transit (dataset/deployed-model))}}]))

(defn clear-subscriptions!
  "Drop every subscription resource of a session — delta subscriptions, batch + model channels, loop state — keeping its streams."
  [identity-key]
  (delta/unsubscribe! (data-sub-key     identity-key))
  (delta/unsubscribe! (entity-sub-key   identity-key))
  (delta/unsubscribe! (relation-sub-key identity-key))
  (doseq [track-key [:data :entity :relation]]
    (some-> (get-in @subscriptions-state [identity-key track-key :pending :wake]) async/close!))
  (when-let [model-chan (get-in @subscriptions-state [identity-key :model :chan])]
    (async/unsub dataset/publisher :model/deployed model-chan)
    (async/close! model-chan))
  (swap! subscriptions-state dissoc identity-key)
  (swap! loops               dissoc identity-key))

(defn cleanup-identity!
  "Tear down every resource owned by a session, its open SSE streams included."
  [identity-key]
  (let [[old _] (swap-vals! event-streams dissoc identity-key)]
    (clear-subscriptions! identity-key)
    (doseq [stream (get old identity-key)]
      (async/close! stream))))

(defn cleanup-all! []
  (doseq [identity-key (keys @subscriptions-state)]
    (cleanup-identity! identity-key)))

(def acting-codes
  #{"CLIENT_REQUIRED" "CLIENT_NOT_FOUND" "CLIENT_INACTIVE" "PUBLIC_CLIENT_FORBIDDEN" "USER_TOKEN_FORBIDDEN"
    "SESSION_NOT_FOUND" "SESSION_INACTIVE" "SESSION_CLIENT_MISMATCH"
    "USER_INACTIVE" "TARGET_FORBIDDEN" "RECORD_NOT_READABLE"})

(defn error-body
  "The wire error for a refused subscription, with the same detail /data errors carry."
  [e]
  {:error (engine/with-doc (merge {:message (ex-message e) :code (:code (ex-data e))}
                                  (engine/error-passthrough (ex-data e))))})

(defn set-handler
  "Ring handler for POST /data/subscription/set — replaces the full subscription
   state for the request's identity."
  [request]
  (let [iam-active? (lifecycle/started? :synthigy/iam)
        iam         (when iam-active? (auth/authenticate-request request))]
    (if (and iam-active? (not iam))
      (-> (data/json-response 401 {:error {:message "Unauthorized" :code "UNAUTHORIZED"}})
          (assoc-in [:headers "WWW-Authenticate"] (auth/challenge request)))
      (let [body (data/parse-request-body request)]
        (if-not body
          (data/json-response 400 {:error {:message "Invalid or missing JSON body"
                                           :code "INVALID_BODY"}})
          (try
            (access/with-principal (:principal iam)
              (data/json-response 200 (set-stream-subscriptions!
                                       (session-key (request-identity request iam)
                                                    (or (request-stream request) (body-stream body)))
                                       body (:principal iam) iam)))
            (catch clojure.lang.ExceptionInfo e
              (let [code (:code (ex-data e))]
                (data/json-response (cond
                                      (= code "FORBIDDEN") 403
                                      (= code "USER_NOT_FOUND") 404
                                      (contains? acting-codes code) 403
                                      :else 400)
                                    (error-body e))))))))))

(defn ping-handler
  "Ring handler for POST /data/subscription/ping?stream=<id> — a client's liveness ping for its stream."
  [request]
  (let [iam-active? (lifecycle/started? :synthigy/iam)
        iam         (when iam-active? (auth/authenticate-request request))
        stream-id   (request-stream request)]
    (cond
      (and iam-active? (not iam))
      (-> (data/json-response 401 {:error {:message "Unauthorized" :code "UNAUTHORIZED"}})
          (assoc-in [:headers "WWW-Authenticate"] (auth/challenge request)))

      (nil? stream-id)
      (data/json-response 400 {:error {:message "A ping names its stream: ?stream=<id>" :code "STREAM_REQUIRED"}})

      (ping-stream! (stream-session (request-identity request iam) stream-id))
      (data/json-response 200 {:ok true})

      :else
      (data/json-response 404 {:error {:message "No open event stream with that id; open /data/events?stream=<id> first"
                                       :code "STREAM_NOT_FOUND" :stream stream-id}}))))

(defn status-handler
  "Ring handler for GET /data/subscription/status"
  [request]
  (let [iam-active? (lifecycle/started? :synthigy/iam)
        iam         (when iam-active? (auth/authenticate-request request))]
    (if (and iam-active? (not iam))
      (-> (data/json-response 401 {:error {:message "Unauthorized" :code "UNAUTHORIZED"}})
          (assoc-in [:headers "WWW-Authenticate"] (auth/challenge request)))
      (try
        (data/json-response 200 (subscription-status (session-key (request-identity request iam)
                                                                  (request-stream request))))
        (catch clojure.lang.ExceptionInfo e
          (data/json-response 400 (error-body e)))))))

(def keepalive-msg ": keepalive\n\n")

(lifecycle/register-module!
 :synthigy/subscriptions
 ;; never drop :synthigy/plug — it runs the delta drainer; without it subscribers silently get nothing
 {:depends-on [:synthigy/dataset :synthigy/plug]
  :doc "Live /data subscriptions — record/stats deltas over SSE"
  :start (fn []
           (log/info {:id ::lifecycle-start
                      :data {:action :starting :subject :subscriptions}}
                     "Starting subscription system"))
  :stop  (fn []
           (log/info {:id ::lifecycle-stop
                      :data {:action :stopping :subject :subscriptions}}
                     "Stopping subscription system")
           (cleanup-all!)
           (log/info {:id ::lifecycle-stopped
                      :data {:action :stopped :subject :subscriptions}}
                     "All subscriptions cleaned up"))})

(defmethod oauth/session-kill-hook 10
  [_ session]
  (when-let [sid (oauth/session-sid session)]
    (let [[old new] (swap-vals! subscriptions-state
                                (fn [state]
                                  (reduce-kv (fn [m k v]
                                               (if (contains? (get-in v [:data :records]) sid)
                                                 (let [m (update-in m [k :data :records] dissoc sid)]
                                                   (if (empty? (get-in m [k :data :records]))
                                                     (update-in m [k :data] dissoc :records :operations)
                                                     m))
                                                 m))
                                             state state)))]
      (doseq [k (keys new)
              :when (not= (get-in old [k :data :records]) (get-in new [k :data :records]))]
        (recompute-data-subscription! k)
        (fan-out! k [{:event "data" :data {:type "session/ended" :sid sid}}]))
      (doseq [[ch [login identity-key]] @stream-logins
              :when (= sid login)]
        (destroy-event-stream identity-key ch)))))
