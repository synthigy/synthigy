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

(ns synthigy.audit.policy
  "Entity/relation opt-in policy and the envelope-to-row flattening every audit provider shares."
  (:require
   [patcho.lifecycle :as lifecycle]
   [synthigy.dataset.classification :as classification]
   [synthigy.json :as json]))

(defonce audit-policy
  (atom {:audit-all? false :entities #{} :relations #{} :redact {}}))

(defn audit-all?
  "Whether every entity and relation is audited regardless of the model; tests turn it on."
  []
  false)

(defn audit-policy-snapshot
  "Return the currently-compiled audit policy."
  []
  @audit-policy)

(defn audited-entity?
  "True iff envelopes for the given entity-xid should be persisted."
  [entity-xid]
  (let [p @audit-policy]
    (boolean (or (:audit-all? p)
                 (contains? (:entities p) entity-xid)))))

(defn audited-relation?
  "True iff envelopes for the given relation-xid should be persisted."
  [relation-xid]
  (let [p @audit-policy]
    (boolean (or (:audit-all? p)
                 (contains? (:relations p) relation-xid)))))

(defn attribute-pairs
  "Changed attributes of an insert/update as [attribute-xid json-value] pairs, diffed raw and redacted after."
  [op before after]
  (let [redact (:redact @audit-policy)
        pair   (fn [[k v]] [(name k) (json/->json (or (get redact (name k)) v))])]
    (case op
      "insert" (mapv pair after)
      "update" (into [] (comp (remove (fn [[k v]] (= v (get before k)))) (map pair)) after)
      [])))

(defn str-or-nil [v] (when (some? v) (str v)))

(defn row-seq
  [row]
  (nth row (- (count row) 2)))

(defn entity-rows
  "Flatten entity envelopes to [ts tenant record entity attribute value op actor request scope txid seq via-client] rows; `ts-fn` converts the envelope ts."
  [envelopes ts-fn]
  (into []
        (mapcat
         (fn [env]
           (let [data (-> env :delta :data)]
             (when-let [record-xid (str-or-nil (:record-xid data))]
               (let [op   (-> env :delta :type name)
                     base [(ts-fn (:ts data)) (str-or-nil (:tenant data)) record-xid
                           (str-or-nil (:entity-xid data))]
                     tail [op (str-or-nil (:actor data)) (str-or-nil (:request data))
                           (str-or-nil (:scope data)) (:txid data) (:seq env)
                           (str-or-nil (:via-client data))]]
                 (if (= op "delete")
                   [(-> base (conj "__delete__" "null") (into tail))]
                   (map (fn [[attr value]] (-> base (conj attr value) (into tail)))
                        (attribute-pairs op (:before data) (:after data)))))))))
        envelopes))

(defn relation-rows
  "Flatten relation envelopes to [ts tenant relation from to op actor request scope txid seq via-client] rows."
  [envelopes ts-fn]
  (into []
        (keep (fn [env]
                (let [data     (-> env :delta :data)
                      from-xid (str-or-nil (:from-xid data))
                      to-xid   (str-or-nil (:to-xid data))]
                  (when (and from-xid to-xid)
                    [(ts-fn (:ts data)) (str-or-nil (:tenant data)) (str-or-nil (:element env))
                     from-xid to-xid (-> env :delta :type name) (str-or-nil (:actor data))
                     (str-or-nil (:request data)) (str-or-nil (:scope data)) (:txid data) (:seq env)
                     (str-or-nil (:via-client data))]))))
        envelopes))

(defn persistence-enabled?
  "Runtime gate for audit persistence: true when `:synthigy/iam` is started."
  []
  (boolean (lifecycle/started? :synthigy/iam)))

;; Must move together with synthigy.dataset.core/audit-persist? — inlined so
;; this ns stays a leaf.
(defn persist?
  [entity]
  (boolean (get-in entity [:configuration :audit/persist])))

(defn coerce-coll
  [coll]
  (cond
    (nil? coll)        nil
    (sequential? coll) coll
    (map? coll)        (vals coll)
    :else              (seq coll)))

(defn recompile-policy!
  "Recompute the opt-in entity/relation xid sets and redaction map from `model`
   and swap the policy atom."
  [model]
  (let [entities  (coerce-coll (some-> model :entities))
        relations (coerce-coll (some-> model :relations))
        audit-entities    (filter persist? entities)
        audit-entity-xids (into #{} (keep :xid) audit-entities)
        audit-relation-xids
        (into #{}
              (comp (filter (fn [rel]
                              (or (contains? audit-entity-xids (:from rel))
                                  (contains? audit-entity-xids (:to rel)))))
                    (keep :xid))
              relations)
        redact (into {}
                     (for [entity entities
                           attr   (:attributes entity)
                           :when  (and (:xid attr) (classification/redact? attr))]
                       [(str (:xid attr)) (classification/redaction-marker attr)]))]
    (reset! audit-policy
            {:audit-all? (audit-all?)
             :entities  audit-entity-xids
             :relations audit-relation-xids
             :redact    redact})))
