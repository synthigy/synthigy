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

(ns synthigy.engine.history
  "Audit-plug query engine — five ops, xid-native wire, no transport. Split
   out of the handler ns so requiring the engine doesn't drag in
   server.auth/OAuth."
  (:require
    [clojure.string :as str]
    [synthigy.audit.protocol :as audit]
    [synthigy.dataset :as dataset]
    [synthigy.dataset.access :as daccess]
    [synthigy.dataset.core :as core]
    [synthigy.dataset.enhance :as enhance]
    [synthigy.dataset.id :as id]
    [synthigy.dataset.sql.query :as sql-query]
    [synthigy.iam.access :as access]
    [synthigy.log :as log]))

(defn wire-get
  "Pull wire-key (kebab-case) from a string-keyed opts map, falling back to its
   snake_case wire variant."
  [opts wire-key]
  (or (get opts wire-key)
      (get opts (str/replace wire-key #"-" "_"))))

(def ^:private default-limit 100)
(def ^:private max-limit 10000)
(def ^:private default-lower-window-ms (* 30 24 60 60 1000)) ;; 30 days

(defn now-iso []
  (.toString (java.time.Instant/now)))

(defn ->iso
  "Coerce a timestamp-shaped value to an ISO-8601 string for TEXT-column
   comparisons."
  [v]
  (cond
    (nil? v) nil
    (string? v) v
    (instance? java.util.Date v) (.toString (.toInstant ^java.util.Date v))
    (instance? java.time.Instant v) (.toString v)
    :else (str v)))

(defn thirty-days-ago-iso []
  (.toString (.minusMillis (java.time.Instant/now) default-lower-window-ms)))

(defn coerce-limit
  [n]
  (-> (or n default-limit) long
      (max 1)
      (min max-limit)))

(defn normalize-between
  "[t1 t2] strings; upper bound required by contract, lower defaults to now-30d."
  [between]
  (let [[t1 t2] (if (sequential? between) between [nil nil])
        t1 (->iso t1)
        t2 (->iso t2)]
    (cond
      (nil? t2)
      (throw (ex-info "between upper bound is required"
                      {:code "BETWEEN_UPPER_REQUIRED"}))

      :else
      [(or t1 (thirty-days-ago-iso)) t2])))

(defmulti execute-op
  "Dispatch on the wire op string; each method invokes the bound
   audit/*audit-provider*."
  (fn [_provider op _opts] op))

(defmethod execute-op :default
  [_ op _]
  (throw (ex-info (str "Unknown history op: " op)
                  {:code "UNKNOWN_OP" :op op})))

(defmethod execute-op "get-at"
  [provider _ opts]
  (let [record-xid       (wire-get opts "record-xid")
        at               (wire-get opts "at")
        tenant           (wire-get opts "tenant")
        include-deleted? (wire-get opts "include-deleted?")]
    (when (str/blank? (str record-xid))
      (throw (ex-info "record-xid is required" {:code "RECORD_XID_REQUIRED"})))
    (audit/get-at provider {:record-xid record-xid
                            :at (or (->iso at) (now-iso))
                            :tenant tenant
                            :include-deleted? include-deleted?})))

(defmethod execute-op "events"
  [provider _ opts]
  (let [record-xid (wire-get opts "record-xid")
        between    (wire-get opts "between")
        tenant     (wire-get opts "tenant")
        limit      (wire-get opts "limit")
        track      (wire-get opts "track")
        [t1 t2]    (normalize-between between)]
    (audit/events provider {:record-xid record-xid
                            :between [t1 t2]
                            :tenant tenant
                            :limit (coerce-limit limit)
                            :track (some-> track keyword)})))

(defmethod execute-op "diff"
  [provider _ opts]
  (let [record-xid (wire-get opts "record-xid")
        from-ts    (->iso (wire-get opts "from-ts"))
        to-ts      (->iso (wire-get opts "to-ts"))
        tenant     (wire-get opts "tenant")]
    (when (str/blank? (str record-xid))
      (throw (ex-info "record-xid is required" {:code "RECORD_XID_REQUIRED"})))
    (when (or (str/blank? (str from-ts)) (str/blank? (str to-ts)))
      (throw (ex-info "from-ts and to-ts are required"
                      {:code "DIFF_TIMESTAMPS_REQUIRED"})))
    (audit/diff provider {:record-xid record-xid
                          :from-ts from-ts
                          :to-ts to-ts
                          :tenant tenant})))

(defmethod execute-op "timeline"
  [provider _ opts]
  (let [between  (wire-get opts "between")
        group-by (wire-get opts "group-by")
        tenant   (wire-get opts "tenant")
        limit    (wire-get opts "limit")
        [t1 t2]  (normalize-between between)]
    (audit/timeline provider {:between [t1 t2]
                              :group-by (or (some-> group-by keyword) :request)
                              :tenant tenant
                              :limit (coerce-limit limit)})))

(defn whole-changes
  "End a seq page on a whole change: a full page drops its last, possibly cut, seq, or completes it when it is the only one."
  [provider {:keys [limit] :as opts} rows]
  (let [last-seq (:seq (last rows))]
    (cond
      (< (count rows) limit) rows
      (not= last-seq (:seq (first rows))) (into [] (remove #(= last-seq (:seq %))) rows)
      :else (into [] (take-while #(= last-seq (:seq %)))
                  (audit/since provider (assoc opts :seq (dec last-seq) :limit max-limit))))))

(defmethod execute-op "since"
  [provider _ opts]
  (let [cursor (->iso (wire-get opts "cursor"))
        sq     (wire-get opts "seq")
        tenant (wire-get opts "tenant")
        limit  (wire-get opts "limit")
        track  (wire-get opts "track")]
    (when (and (str/blank? (str cursor)) (nil? sq))
      (throw (ex-info "cursor or seq is required" {:code "CURSOR_REQUIRED"})))
    (when (and (some? sq) (not (integer? sq)))
      (throw (ex-info "seq must be an integer" {:code "INVALID_SEQ" :seq sq})))
    (let [opts {:cursor (when-not (str/blank? (str cursor)) cursor)
                :seq (some-> sq long)
                :tenant tenant
                :limit (coerce-limit limit)
                :track (keyword (or track "entity"))}
          rows (audit/since provider opts)]
      (if sq (whole-changes provider opts rows) rows))))

(defmethod execute-op "erase"
  [provider _ opts]
  (let [record-xid (wire-get opts "record-xid")]
    (when-not (daccess/superuser?)
      (throw (ex-info "Only a superuser can erase history" {:code "FORBIDDEN" :status 403})))
    (when (str/blank? (str record-xid))
      (throw (ex-info "record-xid is required" {:code "RECORD_XID_REQUIRED"})))
    (let [n (try
              (audit/erase! provider {:record-xid (str record-xid) :tenant (wire-get opts "tenant")})
              (catch AbstractMethodError _
                (throw (ex-info "This audit provider cannot erase history"
                                {:code "ERASE_UNSUPPORTED" :status 501}))))]
      (log/warn {:id ::erased
                 :data {:action :deleted :subject :history :record-xid (str record-xid)
                        :actor (some-> (daccess/current-principal) id/extract str) :rows n}}
                "Record history erased")
      n)))

(defn stringify-opt-keys
  "Shallow-convert an opts map's keys to strings so in-process callers can pass
   keyword opts; nested values are left untouched."
  [opts]
  (reduce-kv (fn [m k v] (assoc m (if (keyword? k) (name k) (str k)) v))
             {} (or opts {})))

(defn denied
  "Entity xids and attribute-xid keywords the bound principal may not read; nil for a superuser."
  []
  (when-not (daccess/superuser?)
    (reduce (fn [acc entity]
              (let [eid   (id/extract entity)
                    attrs (:attributes entity)
                    ->key (comp keyword str id/extract)]
                (if (daccess/entity-allows? eid #{:read})
                  (update acc :attributes into
                          (comp (remove #(daccess/attribute-allows? eid (id/extract %) :read)) (map ->key))
                          attrs)
                  (-> acc
                      (update :entities conj (str eid))
                      (update :attributes into (map ->key) attrs)))))
            {:entities #{} :attributes #{}}
            (core/get-entities (dataset/deployed-model)))))

(defn readable-row?
  [{:keys [entities attributes]} {:keys [entity-xid attribute-xid]}]
  (not (or (contains? entities entity-xid)
           (contains? attributes (some-> attribute-xid keyword)))))

(defn strip-attributes
  [m attributes]
  (when m
    (let [kept (apply dissoc m attributes)]
      (when (or (seq kept) (empty? m)) kept))))

(defn attribute-entity
  "Entity xid owning attribute key `k`."
  [k]
  (some (fn [e] (when (some #(= (name k) (str (id/extract %))) (:attributes e)) (str (id/extract e))))
        (core/get-entities (dataset/deployed-model))))

(defn result-subject
  [record-xid m]
  (when (seq m)
    {:entity-xid (attribute-entity (first (keys m))) :record-xid record-xid}))

(defn subjects
  "The rows `filter-result` will ask visibility about for an op's result."
  [op result record-xid]
  (case op
    "get-at"           (keep #(result-subject record-xid %) [result])
    "diff"             (keep #(result-subject record-xid %) [(merge (:before result) (:after result))])
    "timeline"         (mapcat val result)
    ("events" "since") result
    nil))

(defn record-refs
  [{:keys [entity-xid record-xid relation-xid from-xid to-xid]}]
  (if relation-xid
    (when-let [rel (dataset/deployed-relation relation-xid)]
      [[(str (id/extract (:from rel))) from-xid] [(str (id/extract (:to rel))) to-xid]])
    [[(some-> entity-xid str) record-xid]]))

(defn record-visibility
  "Whether the bound principal may see each of `subjects`' records or links now, one guard query per entity; a deleted record of a guarded entity is hidden."
  [subjects]
  (let [readable (into #{}
                       (mapcat (fn [[e refs]] (map #(vector e %) (sql-query/readable-rows e (map second refs)))))
                       (group-by first (filter #(every? some? %) (mapcat record-refs subjects))))]
    (fn [{:keys [relation-xid] :as row}]
      (let [refs (record-refs row)]
        (boolean (and (seq refs)
                      (or (nil? relation-xid) (daccess/relation-allows? relation-xid #{:read}))
                      (every? readable refs)))))))

(defn record-result-visible?
  [visible? record-xid m]
  (or (empty? m) (visible? (result-subject record-xid m))))

(defn filter-result
  "Drop what `denied` hides from an op's result, and with `visible?` every record the principal's read guards exclude."
  ([op result denied] (filter-result op result denied nil nil))
  ([op result {:keys [attributes] :as denied} visible? record-xid]
  (if (nil? denied)
    result
    (let [rows (fn [rs] (filterv #(and (readable-row? denied %) (or (nil? visible?) (visible? %))) rs))
          shown? #(or (nil? visible?) (record-result-visible? visible? record-xid %))]
      (case op
        "get-at"   (when (shown? result) (strip-attributes result attributes))
        "diff"     (when (and result (shown? (merge (:before result) (:after result))))
                     (-> result
                         (update :before strip-attributes attributes)
                         (update :after strip-attributes attributes)
                         (update :changed #(filterv (complement attributes) %))))
        "timeline" (into {} (keep (fn [[k rs]] (when-let [kept (not-empty (rows rs))] [k kept]))) result)
        ("events" "since") (rows result)
        result)))))

(defn hidden-cells
  "{record-xid #{attribute key}} that `enhance/history` hides among `subjects`."
  [subjects]
  (reduce-kv (fn [acc e rows] (merge acc (enhance/apply-history e (set (map :record-xid rows)))))
             {}
             (group-by :entity-xid (filter #(and (:entity-xid %) (:record-xid %)) subjects))))

(defn hide-cells
  "Null the values `hidden` names in an op's result; the change itself stays."
  [result op hidden record-xid]
  (if (empty? hidden)
    result
    (let [blank (fn [m ks] (when m (reduce (fn [m k] (if (contains? m k) (assoc m k nil) m)) m ks)))
          row (fn [r] (if (contains? (get hidden (:record-xid r)) (some-> (:attribute-xid r) keyword))
                        (assoc r :value nil)
                        r))
          ks (get hidden record-xid)]
      (case op
        "get-at"           (blank result ks)
        "diff"             (some-> result (update :before blank ks) (update :after blank ks))
        "timeline"         (update-vals result #(mapv row %))
        ("events" "since") (mapv row result)
        result))))

(defn execute
  "Run a /history request body and return {:op op :result …} — the
   transport-free core shared by the HTTP handler and embedded."
  [body principal]
  (when (nil? audit/*audit-provider*)
    (throw (ex-info "No audit provider loaded — history is not available"
                    {:code "HISTORY_UNAVAILABLE" :status 404})))
  (let [op   (some-> (or (get body "op") (get body :op)) str)
        opts (stringify-opt-keys (or (get body "opts") (get body :opts)))]
    (when (str/blank? op)
      (throw (ex-info "op is required" {:code "OP_REQUIRED" :status 400})))
    (access/with-principal principal
      (let [denied     (denied)
            result     (execute-op audit/*audit-provider* op opts)
            record-xid (some-> (wire-get opts "record-xid") str)
            subjects  (subjects op result record-xid)]
        {:op op :result (-> (filter-result op result denied
                                           (when denied (record-visibility subjects))
                                           record-xid)
                            (hide-cells op (hidden-cells subjects) record-xid))}))))

