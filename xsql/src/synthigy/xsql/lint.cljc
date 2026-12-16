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

(ns synthigy.xsql.lint
  "Schema-aware linter, producing `[{:severity :from :to :message} …]`."
  (:require [clojure.string :as str]
            [synthigy.xsql.ast :as ast]
            [synthigy.xsql.compile :as compile-impl]
            [synthigy.xsql.parser :as parser]
            [synthigy.xsql.sql-params :as sql-params]
            [synthigy.timestamp :as ts]))

(declare lint-statement lint-scalar lint-relation lint-aggregate
         lint-args-of-parens lint-or-expr lint-arg-predicate
         lint-pred-op-against-type classify-pred-op)

(def ^:private ops-by-type
  {"string"    #{"_eq" "_neq" "_lt" "_le" "_gt" "_ge"
                 "_like" "_ilike" "_in" "_not_in"
                 "is_null" "is_not_null"}
   "number"    #{"_eq" "_neq" "_lt" "_le" "_gt" "_ge"
                 "_in" "_not_in" "is_null" "is_not_null"}
   "boolean"   #{"_eq" "_neq" "is_null" "is_not_null"}
   "timestamp" #{"_eq" "_neq" "_lt" "_le" "_gt" "_ge"
                 "_in" "_not_in" "is_null" "is_not_null"}
   "enum"      #{"_eq" "_neq" "_like" "_ilike" "_in" "_not_in" "is_null" "is_not_null"}})

(def ^:private structural-recovery
  #{:newline :statement :block :relation :scalar :aggregate})

(defn error-diag [node msg]
  {:severity :error
   :from (first (:span node))
   :to   (second (:span node))
   :message msg})

(defn warning-diag [node msg]
  {:severity :warning
   :from (first (:span node))
   :to   (second (:span node))
   :message msg})

(defn entity-name-of
  "Reverse lookup of entity name from an entity-def, for error messages."
  [entity-def schema]
  (or (some (fn [[name def]] (when (= def entity-def) name))
            (:entities schema))
      "entity"))

;; ── Syntax error coalescing ─────────────────────────────────────────────

(defn last-content-offset
  "Offset just past the last non-whitespace char; errors past it are suppressed."
  [^String source]
  (let [n (count source)]
    (loop [i (dec n)]
      (cond
        (< i 0) 0
        (re-matches #"\s" (subs source i (inc i))) (recur (dec i))
        :else (inc i)))))

(defn slice-nearby [source from to max]
  (let [n (count source)
        end (min (if (> to from) to (+ from max)) n)
        nl (str/index-of source "\n" from)
        end (if (and nl (< nl end)) nl end)
        out (str/trim (subs source from end))]
    (when (pos? (count out)) out)))

(defn describe-syntax-error
  "Heuristic message for a parser :error node, mirroring lint.js."
  [err-node ^String source parent]
  (let [from (first (:span err-node))
        to   (second (:span err-node))
        snippet (slice-nearby source from to 24)
        leading (when (< from (count source)) (subs source from (inc from)))]
    (cond
      (= "(" leading)
      "Inside `attr(…)` write operator-first predicates joined with and/or: `xid(= \"a\" or = \"b\")`, `priority(>= 3 and <= 9)`."

      (= :parens (:node parent))
      "Missing `)`"

      (= :block (:node parent))
      "Empty indented block — add a child or dedent."

      :else
      (if snippet
        (str "Syntax error near `" snippet "`")
        "Syntax error"))))

(defn collect-syntax-errors
  "Walk the AST, emitting one diagnostic per error-run (coalesced)."
  [ast ^String source]
  (let [last-content (last-content-offset source)
        diags (volatile! [])
        suppressing? (volatile! false)]
    (letfn [(walk [n parent]
              (cond
                (= :error (:node n))
                (when (and (not @suppressing?)
                           (< (first (:span n)) last-content))
                  (vswap! diags conj
                          (assoc (error-diag n
                                             (or (:message n)
                                                 (describe-syntax-error n source parent)))
                                 :severity :error))
                  (vreset! suppressing? true))

                (structural-recovery (:node n))
                (do (vreset! suppressing? false)
                    (when (ast/container? n)
                      (run! #(walk % n) (:children n))))

                (ast/container? n)
                (run! #(walk % n) (:children n))))]
      (walk ast nil))
    @diags))

;; ── Statement dispatch ───────────────────────────────────────────────────

(defn lint-statement [stmt-node entity-def ctx]
  (let [inner (first (:children stmt-node))]
    (case (:node inner)
      :scalar    (lint-scalar inner entity-def ctx)
      :relation  (lint-relation inner entity-def ctx)
      :aggregate (lint-aggregate inner entity-def ctx)
      nil)))

;; ── Scalar ──────────────────────────────────────────────────────────────

(defn within? [node diag]
  (let [[from to] (:span node)]
    (and from (<= from (:from diag)) (< (:from diag) to))))

(defn get-bare-identifiers
  [parent]
  (filterv #(= :identifier (:node %)) (:children parent)))

(defn lint-scalar [scalar-node entity-def ctx]
  (let [ids (get-bare-identifiers scalar-node)]
    (when (seq ids)
      (let [field-id (first ids)
            field-name (:text field-id)
            attr-def (get-in entity-def [:attributes field-name])
            rel-def  (get-in entity-def [:relations field-name])]
        (cond
          (= "_args" field-name)
          (vswap! (:diags ctx) conj
                  (error-diag field-id
                              (str "`_args` was removed — put args in parens on the "
                                   "root or relation line: `entity (…)` / `-rel (…)`. "
                                   "Parens may span multiple lines.")))

          (and attr-def (:none-scope ctx)
               (not (ast/find-child scalar-node :pred-op))
               (not (ast/find-child scalar-node :scalar-filter)))
          (vswap! (:diags ctx) conj
                  (error-diag field-id
                              (str "`!" (:none-scope ctx) "` selects nothing — it keeps parents with no "
                                   "matching row, so '" field-name "' has no value; filter it "
                                   "(`" field-name " = …`) or drop it")))

          attr-def
          (when-let [pred-op (ast/find-child scalar-node :pred-op)]
            (lint-pred-op-against-type pred-op attr-def field-name ctx))

          rel-def
          (vswap! (:diags ctx) conj
                  (error-diag field-id
                              (str "'" field-name
                                   "' is a relation; prefix with '-' or '->' to select it")))

          (and (compile-impl/aggregate-fns field-name) (ast/find-child scalar-node :scalar-filter))
          (do (vswap! (:diags ctx) (fn [ds] (filterv #(not (within? scalar-node %)) ds)))
              (vswap! (:diags ctx) conj
                      (error-diag field-id
                                  (str "An operation needs an alias — <alias>: " field-name "(…)"))))

          :else
          (vswap! (:diags ctx) conj
                  (error-diag field-id
                              (str "Unknown attribute '" field-name
                                   "' on " (entity-name-of entity-def (:schema ctx))))))))))

;; ── Relation ────────────────────────────────────────────────────────────

(defn has-statement-child? [block]
  (boolean (some #(= :statement (:node %)) (:children block))))

(defn lint-redundant-alias
  "Warn when `alias:rel` equals the relation name — bare `rel` is identical."
  [node ctx]
  (when-let [alias-node (ast/find-child node :alias)]
    (let [alias-id (first (filter #(= :identifier (:node %)) (:children alias-node)))
          rel-id   (first (get-bare-identifiers node))]
      (when (and alias-id rel-id (= (:text alias-id) (:text rel-id)))
        (vswap! (:diags ctx) conj
                (warning-diag alias-id
                              (str "Redundant alias — '" (:text alias-id) ":"
                                   (:text rel-id) "' is the same as bare '"
                                   (:text rel-id) "'")))))))

(defn lint-relation [rel-node entity-def ctx]
  (lint-redundant-alias rel-node ctx)
  (let [ids (get-bare-identifiers rel-node)]
    (when (seq ids)
      (let [rel-id (first ids)
            rel-name (:text rel-id)
            rel-def (get-in entity-def [:relations rel-name])
            attr-def (get-in entity-def [:attributes rel-name])
            join (compile-impl/relation-join rel-node)
            none-scope (or (:none-scope ctx) (when (= "none" join) rel-name))]
        (when-not (#{"left" "inner" "none"} join)
          (vswap! (:diags ctx) conj
                  (error-diag rel-id (str "Unknown join '" join "' on '" rel-name "' — use left, inner or none"))))
        (cond
          (and rel-def (:none-scope ctx) (= "left" join))
          (vswap! (:diags ctx) conj
                  (error-diag rel-id
                              (str "`->" rel-name "` under `!" (:none-scope ctx) "` projects nothing — "
                                   "use `-" rel-name "` or `!" rel-name "` to constrain")))

          rel-def
          (let [target-def (get-in (:schema ctx) [:entities (:target rel-def)])
                parens (ast/find-child rel-node :parens)
                block  (ast/find-child rel-node :block)
                ctx'   (cond-> ctx none-scope (assoc :none-scope none-scope))]
            (when (and parens target-def)
              (lint-args-of-parens parens target-def
                                   (assoc ctx :order-aliases (some-> block compile-impl/scope-aggregate-aliases))))
            (cond
              (and (not none-scope)
                   (or (nil? block) (not (has-statement-child? block))))
              (vswap! (:diags ctx) conj
                      (error-diag rel-id
                                  (str "Relation '" rel-name "' must have at least one child selection — or filter the parents with "
                                       rel-name ".<field> = …, or keep only parents without one with !" rel-name)))

              (and block target-def)
              (doseq [c (:children block)
                      :when (= :statement (:node c))]
                (lint-statement c target-def ctx'))))

          attr-def
          (vswap! (:diags ctx) conj
                  (error-diag rel-id
                              (str "'" rel-name
                                   "' is an attribute; drop the '-' prefix to select it")))

          :else
          (vswap! (:diags ctx) conj
                  (error-diag rel-id
                              (str "Unknown relation '" rel-name
                                   "' on " (entity-name-of entity-def (:schema ctx))))))))))

;; ── Aggregate (`alias: count(rel)`) ────────────────────────────────────

(defn has-error-node? [n]
  (boolean (some #(= :error (:node %)) (tree-seq :children :children n))))

(defn aggregate-path-ids [agg-node]
  (some->> (ast/find-child agg-node :call) (#(ast/find-child % :path)) get-bare-identifiers))

(defn aggregate-shape-diags
  "Schema-free diagnostics for one :aggregate node."
  [agg-node]
  (let [{:keys [target filter distinct?] f :fn :as parts} (compile-impl/aggregate-parts agg-node)
        fn-id    (first (get-bare-identifiers agg-node))
        call     (ast/find-child agg-node :call)
        path-ids (aggregate-path-ids agg-node)
        rel      (compile-impl/aggregate-relation parts)
        count?   (= "count" f)]
    (cond
      (or (nil? call) (has-error-node? agg-node)) []

      (not (compile-impl/aggregate-fns f))
      [(error-diag fn-id (str "Unknown operation '" f "' — use count, sum, avg, min or max"))]

      (and (nil? target) (nil? filter))
      [(error-diag call (if count?
                          "`count` needs a relation — count(<relation>)"
                          (str "`" f "` needs a field — " f "(<relation>.<field>)")))]

      :else
      (vec
       (concat
        (when (and distinct? (not count?))
          [(error-diag (first (get-bare-identifiers call))
                       "`distinct` only applies to count — count(distinct <relation>.<field>)")])
        (cond
          (and distinct? (nil? target))
          [(error-diag call "count(distinct …) needs a field — count(distinct <relation>.<field>)")]

          (and (nil? target) (not count?))
          [(error-diag call (str "`" f "` takes a field, then an optional filter — "
                                 f "(<relation>.<field>, <filter>)"))]

          (and count? (not distinct?) (> (count path-ids) 1))
          [(error-diag (second path-ids)
                       "`count` takes a relation — count(<relation>); count values with count(distinct <relation>.<field>)")]

          (and (or distinct? (not count?)) (= 1 (count path-ids)))
          [(error-diag (first path-ids) (str "`" f "` needs a field — " f "(" rel ".<field>)"))]

          (and (or distinct? (not count?)) (> (count path-ids) 2))
          [(error-diag (nth path-ids 2) "An operation reads one hop — <relation>.<field>; deeper paths belong in its filter")])
        (keep (fn [p]
                (let [segs (get-bare-identifiers p)
                      head (first segs)]
                  (cond
                    (nil? head) nil
                    (not= rel (:text head))
                    (error-diag head (str "Every filter path starts with the operation's relation — " rel ".<field>"))
                    (= 1 (count segs))
                    (error-diag head (str "'" rel "' alone is not a field — " rel ".<field>")))))
              (compile-impl/filter-paths filter)))))))

(defn or-list [xs]
  (let [xs (vec (sort xs))]
    (if (< (count xs) 2)
      (str/join xs)
      (str (str/join ", " (pop xs)) " or " (peek xs)))))

(defn collect-aggregate-shape-errors
  [ast]
  (into []
        (comp (filter #(= :aggregate (:node %))) (mapcat aggregate-shape-diags))
        (tree-seq :children :children ast)))

(def or-forms
  {:or-expr        [:and-expr :primary-expr]
   :scalar-or-expr [:scalar-and-expr :scalar-prim]})

(defn optional-ref? [n]
  (and (= :param-ref (:node n)) (:optional? n)))

(defn value-optional? [value-node]
  (optional-ref? (first (:children value-node))))

(defn pred-op-droppable?
  "True when an absent `?name?` drops the predicate, as compile does."
  [pred-op]
  (let [children (:children pred-op)
        word     (:text (first children))]
    (cond
      (nil? pred-op)            false
      (= "is" word)             false
      (#{"in" "not"} word)      (let [vs (some-> (ast/find-child pred-op :list-literal)
                                                 (ast/find-children :value))]
                                  (boolean (and (seq vs) (every? value-optional? vs))))
      (#{"like" "ilike"} word)  (boolean (some optional-ref? children))
      :else                     (boolean (some-> (ast/find-child pred-op :value) value-optional?)))))

(declare or-droppable?)

(defn prim-droppable? [prim]
  (if (= :scalar-prim (:node prim))
    (if-let [p (ast/find-child prim :pred-op)]
      (pred-op-droppable? p)
      (or-droppable? (ast/find-child prim :scalar-or-expr)))
    (let [inner (first (:children prim))]
      (case (:node inner)
        :arg-predicate (pred-op-droppable? (ast/find-child inner :pred-op))
        :grouped-expr  (or-droppable? (ast/find-child inner :or-expr))
        false))))

(defn and-droppable? [and-node prim-tag]
  (let [prims (ast/find-children and-node prim-tag)]
    (boolean (and (seq prims) (every? prim-droppable? prims)))))

(defn or-droppable? [or-node]
  (boolean
   (when-let [[and-tag prim-tag] (get or-forms (:node or-node))]
     (let [ands (ast/find-children or-node and-tag)]
       (and (seq ands) (every? #(and-droppable? % prim-tag) ands))))))

(defn optional-names [node]
  (into #{} (keep #(when (optional-ref? %) (:param-name %))) (tree-seq :children :children node)))

(defn collect-optional-in-or-warnings
  "Warns at each `or` a run could leave with only some of its sides, which compile refuses."
  [ast]
  (into []
        (keep
         (fn [n]
           (when-let [[and-tag prim-tag] (get or-forms (:node n))]
             (let [ands  (ast/find-children n and-tag)
                   sides (filter #(and-droppable? % prim-tag) ands)]
               (when (and (< 1 (count ands))
                          (seq sides)
                          (or (< (count sides) (count ands))
                              (apply not= (map optional-names sides))))
                 (let [names (->> (mapcat #(tree-seq :children :children %) sides)
                                  (keep #(when (optional-ref? %) (str "?" (:param-name %) "?")))
                                  distinct)
                       them  (if (next names) "them" "it")]
                   (warning-diag n (str "Optional " (str/join ", " names) " under `or`: a run that empties only some of its sides is refused"
                                        " — pass " them ", make " them " required, or move " them " out of the `or`"))))))))
        (tree-seq :children :children ast)))

(defn collect-optional-in-delete-errors
  "Refuses an `?name?` parameter in a purge or slice (PARAM_OPTIONAL_IN_DELETE), which compile refuses too."
  [op ast]
  (when (compile-impl/delete-ops op)
    (for [ref (compile-impl/optional-params ast)]
      (assoc (error-diag ref (str "@" op " can't take optional ?" (:param-name ref) "? (PARAM_OPTIONAL_IN_DELETE): a left-out parameter drops its condition and the "
                                  op " would act on more than was asked."))
             :hint "Make it required: ?name:type, without the second ?."))))

(defn lint-aggregate
  "Schema checks for one aggregate: a to-many relation, a field of the right type, a filter over the relation's target."
  [agg-node entity-def ctx]
  (let [{:keys [alias filter distinct?] f :fn :as parts} (compile-impl/aggregate-parts agg-node)
        alias-id   (some-> (ast/find-child agg-node :alias) :children first)
        path-ids   (aggregate-path-ids agg-node)
        rel-id     (or (first path-ids)
                       (some-> (first (compile-impl/filter-paths filter)) get-bare-identifiers first))
        rel-name   (:text rel-id)
        rel-def    (get-in entity-def [:relations rel-name])
        target-def (when rel-def (get-in (:schema ctx) [:entities (:target rel-def)]))
        ename      (entity-name-of entity-def (:schema ctx))
        diag!      (fn [node msg] (vswap! (:diags ctx) conj (error-diag node msg)))]
    (cond
      (or (has-error-node? agg-node) (not (compile-impl/aggregate-fns f)) (nil? rel-id)) nil

      (:none-scope ctx)
      (diag! agg-node (str "`" alias ": " f "(…)` under `!" (:none-scope ctx) "` aggregates nothing — `!"
                           (:none-scope ctx) "` keeps parents with no matching row"))

      :else
      (do
        (when (get-in entity-def [:attributes alias])
          (diag! alias-id (str "Alias '" alias "' is already a field of " ename " — pick another name")))
        (cond
          (get-in entity-def [:attributes rel-name])
          (diag! rel-id (str "'" rel-name "' is an attribute — `" f "` reads a to-many relation"))

          (nil? rel-def)
          (diag! rel-id (str "Unknown relation '" rel-name "' on " ename))

          (not= "many" (:cardinality rel-def))
          (diag! rel-id (str "'" rel-name "' is to-one — `" f "` reads a to-many relation"))

          target-def
          (do
            (when-let [field-id (when (= 2 (count path-ids)) (second path-ids))]
              (let [field   (:text field-id)
                    attr    (get-in target-def [:attributes field])
                    allowed (compile-impl/aggregate-field-types f)]
                (cond
                  (nil? attr)
                  (diag! field-id (str "Unknown attribute '" field "' on " (:target rel-def)))

                  distinct?
                  (when (compile-impl/uncountable-types (:type attr))
                    (diag! field-id (str "count(distinct …) can't compare " (:type attr) " attribute '" field "'")))

                  (and allowed (not (allowed (:type attr))))
                  (diag! field-id (str "`" f "` needs a " (or-list allowed) " attribute; '"
                                       field "' is " (:type attr))))))
            (when (and filter (compile-impl/filter-paths-on-relation? filter rel-name))
              (lint-or-expr (compile-impl/drop-path-heads filter) target-def
                            (assoc ctx :path-prefix (str rel-name "."))))))))))

(defn lint-aggregate-aliases
  "An aggregate alias must be the only key of its name at its scope."
  [tree ctx]
  (letfn [(key-of [inner]
            (case (:node inner)
              :scalar   (:text (first (get-bare-identifiers inner)))
              :relation (or (some-> (ast/find-child inner :alias) :children first :text)
                            (:text (first (get-bare-identifiers inner))))
              nil))
          (walk [node]
            (when (ast/container? node)
              (when (#{:query :block} (:node node))
                (let [stmts  (keep #(when (= :statement (:node %)) (first (:children %))) (:children node))
                      others (into #{} (keep key-of) stmts)]
                  (reduce (fn [seen inner]
                            (if-let [alias-id (when (= :aggregate (:node inner))
                                                (some-> (ast/find-child inner :alias) :children first))]
                              (let [a (:text alias-id)]
                                (when (or (seen a) (others a))
                                  (vswap! (:diags ctx) conj
                                          (error-diag alias-id (str "Duplicate key '" a "' at this scope — "
                                                                    "every operation needs its own alias"))))
                                (conj seen a))
                              seen))
                          #{}
                          stmts)))
              (run! walk (:children node))))]
    (walk tree)))

(defn lint-relation-aliases
  "A relation alias must not reuse a field, a bare relation or an earlier relation alias of its scope."
  [tree ctx]
  (letfn [(alias-id [inner]
            (when (= :relation (:node inner))
              (some-> (ast/find-child inner :alias) :children first)))
          (walk [node]
            (when (ast/container? node)
              (when (#{:query :block} (:node node))
                (let [stmts (keep #(when (= :statement (:node %)) (first (:children %))) (:children node))
                      plain (into #{}
                                  (keep #(when (and (#{:scalar :relation} (:node %)) (not (alias-id %)))
                                           (:text (first (get-bare-identifiers %)))))
                                  stmts)]
                  (reduce (fn [seen inner]
                            (if-let [id (alias-id inner)]
                              (let [a (:text id)]
                                (when (or (seen a) (plain a))
                                  (vswap! (:diags ctx) conj
                                          (error-diag id (str "Duplicate key '" a "' at this scope — "
                                                              "give this relation its own alias"))))
                                (conj seen a))
                              seen))
                          #{}
                          stmts)))
              (run! walk (:children node))))]
    (walk tree)))

;; ── Args inside parens ──────────────────────────────────────────────────

(defn lint-order-restriction-set
  "Each column of a `?name:order(cols…)` restriction set must be a scalar attribute of `entity-def`."
  [param-ref-node entity-def ctx]
  (doseq [col (:param-type-args param-ref-node)
          :when (not (or (contains? (:attributes entity-def) col)
                         (contains? (:order-aliases ctx) col)))]
    (vswap! (:diags ctx) conj
            (error-diag param-ref-node
                        (str "Unknown order column '" col "' on "
                             (entity-name-of entity-def (:schema ctx)))))))

(defn lint-order-path
  "Each segment of an `order by` column but the last is a relation; the last an attribute of where it lands, or an alias of this level."
  [ids entity-def ctx]
  (let [diag! (fn [node msg] (vswap! (:diags ctx) conj (error-diag node msg)))]
    (loop [[id & more] ids
           ent entity-def
           first? true]
      (let [t (:text id)
            ename (entity-name-of ent (:schema ctx))]
        (if (empty? more)
          (when-not (or (contains? (:attributes ent) t)
                        (and first? (contains? (:order-aliases ctx) t)))
            (diag! id (if (contains? (:relations ent) t)
                        (str "'" t "' is a relation — sort by one of its attributes: " t ".<attribute>")
                        (str "Unknown order column '" t "' on " ename))))
          (if-let [rel (get-in ent [:relations t])]
            (recur more (get-in (:schema ctx) [:entities (:target rel)]) false)
            (diag! id (if (contains? (:attributes ent) t)
                        (str "'" t "' is an attribute, not a relation — it can't be followed by `.`")
                        (str "Unknown relation '" t "' on " ename)))))))))

(defn lint-meta-key [meta-node entity-def ctx]
  (when (and entity-def
             (= "_order_by" (parser/normalize-meta-kw (some-> meta-node :children first :text))))
    (if-let [pref (first (filter #(= :param-ref (:node %)) (:children meta-node)))]
      (lint-order-restriction-set pref entity-def ctx)
      (doseq [spec (ast/find-children meta-node :order-spec)
              :let [head (first (:children spec))
                    ids (case (:node head)
                          :path (get-bare-identifiers head)
                          :identifier [head]
                          [])]
              :when (seq ids)]
        (lint-order-path ids entity-def ctx)))))

(defn lint-args-of-parens [parens-node entity-def ctx]
  (when-let [list (ast/find-child parens-node :arg-list)]
    (doseq [stmt (ast/find-children list :arg-stmt)]
      (let [inner (first (:children stmt))]
        (case (:node inner)
          :or-expr  (lint-or-expr inner entity-def ctx)
          :meta-key (lint-meta-key inner entity-def ctx)
          nil)))))

(defn lint-or-expr [or-node entity-def ctx]
  (doseq [a (ast/find-children or-node :and-expr)]
    (doseq [p (ast/find-children a :primary-expr)]
      (let [inner (first (:children p))]
        (case (:node inner)
          :arg-predicate (lint-arg-predicate inner entity-def ctx)
          :grouped-expr  (when-let [nested (ast/find-child inner :or-expr)]
                           (lint-or-expr nested entity-def ctx))
          nil)))))

(defn reference-filter-fields [attr]
  (distinct (concat (:label attr) ["xid"])))

(defn lint-arg-predicate [pred-node entity-def ctx]
  (let [path (ast/find-child pred-node :path)
        pred-op (ast/find-child pred-node :pred-op)]
    (when path
      (let [segs (filterv #(= :identifier (:node %)) (:children path))
            schema (:schema ctx)]
        (loop [i 0
               current entity-def
               last-attr nil
               last-name nil]
          (if (>= i (count segs))
            (when (and pred-op last-attr)
              (lint-pred-op-against-type pred-op last-attr last-name ctx))
            (let [seg (nth segs i)
                  seg-name (:text seg)
                  is-last? (= i (dec (count segs)))
                  attr (get-in current [:attributes seg-name])
                  rel  (get-in current [:relations seg-name])]
              (cond
                (and attr (not is-last?) (:label attr))
                (let [via (nth segs (inc i))
                      fields (reference-filter-fields attr)]
                  (cond
                    (not (contains? (set fields) (:text via)))
                    (vswap! (:diags ctx) conj
                            (error-diag via
                                        (str "'" seg-name "' is a reference; filter through "
                                             (str/join ", " fields))))

                    (< (+ i 2) (count segs))
                    (vswap! (:diags ctx) conj
                            (error-diag (nth segs (+ i 2))
                                        (str "'" seg-name "." (:text via)
                                             "' is a field of the reference — path cannot continue past it")))

                    pred-op
                    (lint-pred-op-against-type pred-op {:type "string"} (:text via) ctx)))

                attr
                (if is-last?
                  (recur (inc i) current attr seg-name)
                  (vswap! (:diags ctx) conj
                          (error-diag seg
                                      (str "'" seg-name
                                           "' is an attribute — path cannot continue past a scalar"))))

                rel
                (let [target (get-in schema [:entities (:target rel)])]
                  (cond
                    (nil? target) nil
                    is-last? (when-not (#{"is_null" "is_not_null"} (first (classify-pred-op pred-op)))
                               (let [p (str (:path-prefix ctx) (str/join "." (map :text segs)))]
                                 (vswap! (:diags ctx) conj
                                         (error-diag seg
                                                     (str "'" p "' is a relation: test it with `" p " is null` / `"
                                                          p " is not null`, or compare its xid: `" p ".xid = …`")))))
                    :else (recur (inc i) target last-attr last-name)))

                :else
                (vswap! (:diags ctx) conj
                        (error-diag seg
                                    (str "Unknown attribute/relation '" seg-name
                                         "' on " (entity-name-of current schema))))))))))))

;; ── Operator / type compatibility ───────────────────────────────────────

(defn classify-pred-op
  "[kind op-key] for a :pred-op node, or [nil nil] for incomplete input."
  [pred-op-node]
  (let [children (:children pred-op-node)
        first-text (-> children first :text)
        second-text (some-> children second :text)
        texts (mapv :text children)]
    (cond
      (= ["is" "null"] texts)              ["is_null" "is_null"]
      (= ["is" "not" "null"] texts)        ["is_not_null" "is_not_null"]
      (and (= "not" first-text)
           (= "in" second-text))           ["not_in" "_not_in"]
      (= "in" first-text)                  ["in" "_in"]
      (= "ilike" first-text)               ["ilike" "_ilike"]
      (= "like" first-text)                ["like" "_like"]

      :else
      (if-let [bin-op (ast/find-child pred-op-node :binary-op)]
        (let [tok (-> bin-op :children first :node)
              wire (case tok
                     :eq "_eq" :neq "_neq" :lt "_lt" :le "_le"
                     :gt "_gt" :ge "_ge" nil)]
          ["binop" wire])
        [nil nil]))))

(def ^:private op-key->human
  {"_eq" "=" "_neq" "!=" "_lt" "<" "_le" "<="
   "_gt" ">" "_ge" ">=" "_like" "like" "_ilike" "ilike"
   "_in" "in" "_not_in" "not in"
   "is_null" "is null" "is_not_null" "is not null"})

(defn lint-enum-literals
  "A literal outside an enum's stored labels matches no row."
  [pred-op-node attr-def field-name ctx]
  (when-let [members (seq (map #(str/replace % #"-|\s" "_") (:enum attr-def)))]
    (doseq [v (concat (ast/find-children pred-op-node :value)
                      (some-> (ast/find-child pred-op-node :list-literal) (ast/find-children :value)))
            :let [lit (first (:children v))
                  x   (when (#{:string :identifier} (:node lit)) (compile-impl/compile-value v))]
            :when (and (string? x) (not (some #{x} members)))]
      (vswap! (:diags ctx) conj
              (error-diag lit
                          (str "'" x "' is not a value of enum '" field-name "'"
                               (if-let [m (some #(when (= (str/lower-case %) (str/lower-case x)) %) members)]
                                 (str " — values are case-sensitive: \"" m "\"")
                                 (str " (" (str/join ", " members) ")"))))))))

(defn lint-timestamp-literals
  "A string compared with a timestamp attribute must be one the engine parses; otherwise the run fails."
  [pred-op-node attr-def field-name ctx]
  (when (= "timestamp" (:type attr-def))
    (doseq [v (concat (ast/find-children pred-op-node :value)
                      (some-> (ast/find-child pred-op-node :list-literal) (ast/find-children :value)))
            :let [lit (first (:children v))
                  x   (when (= :string (:node lit)) (compile-impl/compile-value v))]
            :when (and (string? x) (not (ts/valid? x)))]
      (vswap! (:diags ctx) conj
              (error-diag lit
                          (str "\"" x "\" is not a timestamp for '" field-name "' — use ISO-8601, UTC unless an offset"
                               " is given: \"2026-10-01\", \"2026-10-01 14:30\", \"2026-10-01T14:30:00Z\""))))))

(defn lint-pred-op-against-type
  "Check operator/type compatibility and empty-list cases."
  [pred-op-node attr-def field-name ctx]
  (let [[kind op-key] (classify-pred-op pred-op-node)]
    (when-not (#{"_like" "_ilike"} op-key)
      (lint-enum-literals pred-op-node attr-def field-name ctx))
    (when-not (#{"_like" "_ilike"} op-key)
      (lint-timestamp-literals pred-op-node attr-def field-name ctx))
    (when op-key
      (when (#{"in" "not_in"} kind)
        (when-let [list-node (ast/find-child pred-op-node :list-literal)]
          (when (zero? (count (ast/find-children list-node :value)))
            (vswap! (:diags ctx) conj
                    (error-diag list-node
                                (str "Empty list for '" field-name "' — "
                                     (str/replace kind "_" " ") " () is invalid"))))))
      ;; Type compatibility
      (when-let [allowed (ops-by-type (:type attr-def))]
        (when-not (allowed op-key)
          (vswap! (:diags ctx) conj
                  (error-diag pred-op-node
                              (str "Operator '" (op-key->human op-key op-key)
                                   "' is not valid on " (:type attr-def)
                                   " attribute '" field-name "'"))))))))

;; ── Op-specific rules (multimethod) ─────────────────────────────────────

(defmulti op-lint-rules
  "Apply op-specific lint rules, dispatched on the wire op string."
  (fn [op _tree _ctx] (or op :default)))

(defmethod op-lint-rules :default [_ _ _] nil)

(defn lint-get-root-scalar
  "Get-mode root scalar: only a bare projection or `=` on a unique attr is valid."
  [scalar-node entity-def ctx]
  (let [pred-op  (ast/find-child scalar-node :pred-op)
        filter   (ast/find-child scalar-node :scalar-filter)
        field-id (some (fn [c] (when (= :identifier (:node c)) c))
                       (:children scalar-node))
        field-name (or (:text field-id) "field")
        attr-def (when (and entity-def field-name)
                   (get-in entity-def [:attributes field-name]))]
    (cond
      pred-op
      (let [[_ op-key] (classify-pred-op pred-op)]
        (cond
          (and op-key (not= "_eq" op-key))
          (vswap! (:diags ctx) conj
                  (error-diag pred-op
                              (str "`get` only accepts `=` at the root for identity. `"
                                   (op-key->human op-key op-key)
                                   "` on '" field-name "' is not allowed.")))

          (and (= "_eq" op-key)
               attr-def
               (not (:unique attr-def))
               (some (fn [[_ a]] (:unique a)) (:attributes entity-def)))
          (vswap! (:diags ctx) conj
                  (error-diag scalar-node
                              (str "`get` requires identity on a unique-constrained attribute. '"
                                   field-name "' is not unique.")))))

      filter
      (let [or-expr     (first (:children filter))
            and-exprs   (ast/find-children or-expr :scalar-and-expr)
            single-and? (= 1 (count and-exprs))
            prims       (when single-and? (ast/find-children (first and-exprs) :scalar-prim))
            single?     (and prims (= 1 (count prims)))
            sole-prim   (when single? (first prims))
            sole-op     (when sole-prim (ast/find-child sole-prim :pred-op))
            [_ ok]      (when sole-op (classify-pred-op sole-op))]
        (when-not (= "_eq" ok)
          (vswap! (:diags ctx) conj
                  (error-diag filter
                              (str "`get` only accepts `=` at the root. "
                                   "Compound or non-`=` predicates on '"
                                   field-name "' are not allowed."))))))))

(defn attr-identity?
  "True when `=` on `field-name` is a valid get identity (unique, or no unique info in the schema)."
  [field-name pred-op entity-def]
  (let [attr-def (when (and entity-def field-name)
                   (get-in entity-def [:attributes field-name]))]
    (when (and pred-op attr-def)
      (let [[_ op-key] (classify-pred-op pred-op)]
        (and (= "_eq" op-key)
             (or (:unique attr-def)
                 (not (some (fn [[_ a]] (:unique a)) (:attributes entity-def)))))))))

(defn root-parens-has-identity?
  "True if the root parens carry a `=` predicate on a unique attribute."
  [tree entity-def]
  (boolean
    (when-let [parens (:root-parens tree)]
      (some
       (fn [n]
         (when (= :arg-predicate (:node n))
           (let [path     (ast/find-child n :path)
                 field-id (some #(when (= :identifier (:node %)) %) (:children path))]
             (attr-identity? (some-> field-id :text)
                             (ast/find-child n :pred-op)
                             entity-def))))
       (tree-seq :children :children parens)))))

(defn root-statement-has-identity?
  "True if any root :statement carries a `=` predicate on a unique attribute."
  [tree entity-def]
  (boolean
    (some
      (fn [c]
        (when (= :statement (:node c))
          (let [inner (first (:children c))]
            (when (= :scalar (:node inner))
              (let [pred-op  (ast/find-child inner :pred-op)
                    field-id (some #(when (= :identifier (:node %)) %)
                                   (:children inner))
                    field-name (some-> field-id :text)
                    attr-def (when (and entity-def field-name)
                               (get-in entity-def [:attributes field-name]))]
                (when (and pred-op attr-def)
                  (let [[_ op-key] (classify-pred-op pred-op)]
                    (and (= "_eq" op-key)
                         (or (:unique attr-def)
                             (not (some (fn [[_ a]] (:unique a))
                                        (:attributes entity-def))))))))))))
      (:children tree))))

(defmethod op-lint-rules "get"
  [_ tree ctx]
  (let [entity-def (:root-entity-def ctx)]
    (doseq [c (:children tree)]
      (case (:node c)
        :statement
        (let [inner (first (:children c))]
          (when (= :scalar (:node inner))
            (lint-get-root-scalar inner entity-def ctx)))

        nil))
    (when (and entity-def
               (seq (:children tree))
               (not (root-statement-has-identity? tree entity-def))
               (not (root-parens-has-identity? tree entity-def)))
      (vswap! (:diags ctx) conj
              (assoc (error-diag tree
                                 "`get` requires identity. Add at least one root predicate like `xid = \"…\"` on a unique-constrained attribute.")
                     :from 0
                     :to   (max 1 (count (:source ctx ""))))))))

;; ── Tree ops (@search-tree / @get-tree) ─────────────────────────────────

(def ^:private tree-ops #{"search-tree" "get-tree"})

(defn on-meta-node?
  [n]
  (and (= :meta-key (:node n))
       (= "_on" (parser/normalize-meta-kw (some-> (first (:children n)) :text)))))

(defn root-on-nodes
  "All `_on` :meta-key nodes inside the root parens."
  [tree]
  (if-let [p (:root-parens tree)]
    (filterv on-meta-node? (tree-seq :children :children p))
    []))

(defn on-relation-id
  "The relation identifier of an `_on` meta-key node."
  [on-node]
  (some #(when (= :identifier (:node %)) %) (rest (:children on-node))))

(defn lint-on-placement
  "`_on` is only valid in the root parens of a tree op."
  [op tree ctx]
  (let [root-spans (into #{} (map :span) (root-on-nodes tree))
        all-on     (concat (filter on-meta-node? (tree-seq :children :children tree))
                           (root-on-nodes tree))]
    (doseq [n all-on]
      (cond
        (not (contains? root-spans (:span n)))
        (vswap! (:diags ctx) conj
                (error-diag n "`on` belongs in the ROOT parens — it names the relation a tree op recurses over"))

        (and op (not (tree-ops op)))
        (vswap! (:diags ctx) conj
                (error-diag n (str "`on` is only valid on @search-tree / @get-tree — not @" op)))))))

(defn lint-tree-on
  "Tree-op rule: exactly one root-parens `_on <rel>`, naming a self-relation of the root entity."
  [op tree ctx]
  (let [entity-def (:root-entity-def ctx)
        ons (root-on-nodes tree)]
    (cond
      (empty? ons)
      (vswap! (:diags ctx) conj
              {:severity :error
               :from 0 :to (max 1 (count (:source ctx "")))
               :message (str "`" op "` requires `on <relation>` in the root parens — "
                             "the self-relation to recurse over.")})

      (> (count ons) 1)
      (vswap! (:diags ctx) conj
              (error-diag (second ons) "Only one `on` per tree op"))

      :else
      (when entity-def
        (let [n         (first ons)
              rel-id    (on-relation-id n)
              rel-name  (:text rel-id)
              rel-def   (get-in entity-def [:relations rel-name])
              root-name (entity-name-of entity-def (:schema ctx))]
          (cond
            (nil? rel-def)
            (vswap! (:diags ctx) conj
                    (error-diag (or rel-id n)
                                (str "Unknown relation '" rel-name "' on " root-name)))

            (not= (:target rel-def) root-name)
            (vswap! (:diags ctx) conj
                    (error-diag (or rel-id n)
                                (str "`on " rel-name "` must be a SELF-relation of "
                                     root-name " — it targets " (:target rel-def))))

            (= "many" (:cardinality rel-def))
            (vswap! (:diags ctx) conj
                    (error-diag (or rel-id n)
                                (str "`on " rel-name "` must be a tree (single-parent) relation — "
                                     "it is to-many")))))))))

(defn root-parens-id-identity?
  "True if the root parens carry `xid = …` (or `euuid = …`)."
  [tree]
  (boolean
    (when-let [parens (:root-parens tree)]
      (some (fn [n]
              (when (= :arg-predicate (:node n))
                (let [path  (ast/find-child n :path)
                      field (some #(when (= :identifier (:node %)) (:text %))
                                  (:children path))
                      pred  (ast/find-child n :pred-op)]
                  (and (#{"xid" "euuid"} field)
                       pred
                       (= "_eq" (second (classify-pred-op pred)))))))
            (tree-seq :children :children parens)))))

(defmethod op-lint-rules "search-tree"
  [op tree ctx]
  (lint-tree-on op tree ctx))

(defn identity-arg-stmt?
  "True for a root arg-stmt that is exactly one `xid = …` / `euuid = …` predicate."
  [stmt]
  (let [preds (filter #(= :arg-predicate (:node %)) (tree-seq :children :children stmt))]
    (and (= 1 (count preds))
         (let [n     (first preds)
               field (some #(when (= :identifier (:node %)) (:text %))
                           (:children (ast/find-child n :path)))
               pred  (ast/find-child n :pred-op)]
           (and (#{"xid" "euuid"} field) pred (= "_eq" (second (classify-pred-op pred))))))))

(defn on-arg-stmt? [stmt]
  (let [m (first (:children stmt))]
    (and (= :meta-key (:node m))
         (= "_on" (parser/normalize-meta-kw (some-> m :children first :text))))))

(defn lint-get-tree-root-args
  "get-tree's root is fixed by its identity, so any other root filter or modifier means nothing."
  [tree ctx]
  (let [msg "`get-tree` fixes its root by identity — only `xid = …` and `on` belong in the root parens; filter relations instead"]
    (doseq [stmt (some->> (:root-parens tree) (tree-seq :children :children) (filter #(= :arg-stmt (:node %))))
            :when (not (or (identity-arg-stmt? stmt) (on-arg-stmt? stmt)))]
      (vswap! (:diags ctx) conj (error-diag stmt msg)))
    (doseq [c (:children tree)
            :let [inner (first (:children c))]
            :when (and (= :statement (:node c))
                       (= :scalar (:node inner))
                       (or (ast/find-child inner :pred-op) (ast/find-child inner :scalar-filter)))]
      (vswap! (:diags ctx) conj
              (error-diag inner "`get-tree` ignores filters on root fields — filter relations instead")))))

(defmethod op-lint-rules "get-tree"
  [op tree ctx]
  (lint-tree-on op tree ctx)
  (lint-get-tree-root-args tree ctx)
  (when-not (root-parens-id-identity? tree)
    (vswap! (:diags ctx) conj
            {:severity :error
             :from 0 :to (max 1 (count (:source ctx "")))
             :message "`get-tree` requires the tree root's identity in the root parens: `xid = …`"})))

;; ── Named-parameter validation (schema-independent) ────────────────────

(defn order-default-diags
  "Validate an :order param's inline `=\"col dir, …\"` default, textually so lint stays throw-free."
  [n]
  (when-let [d (:param-default n)]
    (let [raw     (str/trim d)
          s       (if (and (str/starts-with? raw "\"")
                           (str/ends-with? raw "\"")
                           (> (count raw) 1))
                    (subs raw 1 (dec (count raw)))
                    raw)
          allowed (not-empty (set (:param-type-args n)))
          pieces  (remove str/blank? (map str/trim (str/split s #",")))]
      (if (empty? pieces)
        [(error-diag n "An `:order` default must name at least one column")]
        (vec (keep
              (fn [p]
                (let [[col dir & extra] (str/split p #"\s+")]
                  (cond
                    (seq extra)
                    (error-diag n (str "Malformed order spec \"" p "\" in default"))
                    (not (re-matches #"[a-z_][a-z0-9_]*" (or col "")))
                    (error-diag n (str "Invalid order column \"" col "\" in default"))
                    (and dir (not (#{"asc" "desc"} dir)))
                    (error-diag n (str "Invalid direction \"" dir "\" in default (asc|desc)"))
                    (and allowed (not (allowed col)))
                    (error-diag n (str "Default orders by \"" col
                                       "\" — outside its restriction set ("
                                       (str/join ", " (sort allowed)) ")")))))
              pieces))))))

(defn collect-param-ref-errors
  [ast]
  (let [diags (volatile! [])]
    (letfn [(walk [n in-order-by?]
              (when (= :param-ref (:node n))
                (let [raw    (some-> (:param-type-raw n) str/lower-case)
                      order? (or (= "order" raw) (and in-order-by? (nil? raw)))]
                  (cond
                    (and raw (not= "order" raw)
                         (not (contains? sql-params/type-aliases raw)))
                    (vswap! diags conj
                            (error-diag n
                                        (str "Unknown parameter type `:" raw
                                             "`. Expected one of: "
                                             (str/join ", "
                                                       (sort (conj (set (keys sql-params/type-aliases))
                                                                   "order"))))))

                    (and (= "order" raw) (not in-order-by?))
                    (vswap! diags conj
                            (error-diag n "The `:order` parameter type is only valid in `order by` position"))

                    (and in-order-by? raw (not= "order" raw))
                    (vswap! diags conj
                            (error-diag n (str "An order-by parameter's type is inferred — drop `:"
                                               raw "` (or declare `:order`)")))

                    order?
                    (run! #(vswap! diags conj %) (order-default-diags n)))
                  (when (and (:param-type-args n) (not order?))
                    (vswap! diags conj
                            (error-diag n "A restriction set `( … )` is only valid on order parameters")))))
              (when (ast/container? n)
                (let [order-meta? (and (= :meta-key (:node n))
                                       (#{"_order_by" "order"}
                                        (some-> n :children first :text)))]
                  (run! #(walk % order-meta?) (:children n)))))]
      (walk ast false))
    @diags))

;; ── Legacy meta-key spellings ──────────────────────────────────────────

(def ^:private legacy-meta-spelling
  {"_limit" "limit" "_offset" "offset" "_order_by" "order by"
   "_distinct" "distinct" "_join" "join" "_on" "on"})

(defn collect-legacy-meta-key-warnings
  [ast]
  (let [diags (volatile! [])]
    (letfn [(walk [n]
              (when (= :meta-key (:node n))
                (let [kw (some-> n :children first)]
                  (when-let [bare (legacy-meta-spelling (:text kw))]
                    (vswap! diags conj
                            (assoc (warning-diag kw
                                                 (str "`" (:text kw) "` is the wire spelling — prefer `"
                                                      bare "`"))
                                   :severity :info)))))
              (when (ast/container? n)
                (run! walk (:children n))))]
      (walk ast))
    @diags))

;; ── Duplicate-sibling warnings ─────────────────────────────────────────

(defn statement-bare-name
  "`[:scalar|:relation id-node]` for a bare scalar or relation statement, else nil."
  [stmt-node]
  (let [inner (first (:children stmt-node))]
    (cond
      (= :scalar (:node inner))
      (when-let [id (some #(when (= :identifier (:node %)) %)
                          (:children inner))]
        [:scalar id])

      (= :relation (:node inner))
      (when-not (some #(= :alias (:node %)) (:children inner))
        (when-let [id (some #(when (= :identifier (:node %)) %)
                            (:children inner))]
          [:relation id])))))

(defn lint-duplicate-siblings
  "Warn on each duplicate bare attribute/relation at a scope after the first."
  [tree ctx]
  (letfn [(walk [node]
            (when (ast/container? node)
              (when (#{:query :block} (:node node))
                (let [seen (volatile! {})]
                  (doseq [child (:children node)
                          :when (= :statement (:node child))
                          :let [hit (statement-bare-name child)]
                          :when hit]
                    (let [[kind id] hit
                          name (:text id)]
                      (if-let [first-pos (get @seen name)]
                        (vswap! (:diags ctx) conj
                                (warning-diag
                                  id
                                  (str "Duplicate "
                                       (clojure.core/name kind)
                                       " '" name "' at this scope "
                                       "(first listed at offset "
                                       first-pos
                                       "). "
                                       (if (= kind :relation)
                                         (str "Add an alias (e.g. `-other:" name "`) to project it again under a different key.")
                                         "XSQL has no scalar aliases; remove the duplicate."))))
                        (vswap! seen assoc name (first (:span id))))))))
              (run! walk (:children node))))]
    (walk tree)))

;; ── Public entry ────────────────────────────────────────────────────────

(defn with-id-attribute
  "`schema` with its id key (`xid` unless it says otherwise) as a read-only attribute of every entity."
  [schema]
  (let [k (or (:id-key schema) "xid")
        attr {:type (if (= "euuid" k) "uuid" "string") :read-only true}]
    (update schema :entities update-vals #(update % :attributes (fn [as] (merge {k attr} as))))))

(defn lint
  "Lint an XSQL source against a schema and root entity into diagnostic maps; `op` adds op-specific rules."
  ([source]
   (lint source nil nil nil))
  ([source schema root-entity]
   (lint source schema root-entity nil))
  ([source schema root-entity op]
   (let [schema   (some-> schema with-id-attribute)
         tree     (parser/parse source)
         root-tok (:root-entity tree)
         root     (or (some-> root-tok :text) root-entity)
         ;; root parens hang off :root-parens, not :children — every collector must also walk them
         rp       (:root-parens tree)
         diags    (volatile! (vec
                              (concat (collect-syntax-errors tree source)
                                      (when rp (collect-syntax-errors rp source))
                                      (collect-param-ref-errors tree)
                                      (when rp (collect-param-ref-errors rp))
                                      (collect-legacy-meta-key-warnings tree)
                                      (when rp (collect-legacy-meta-key-warnings rp))
                                      (collect-aggregate-shape-errors tree)
                                      (collect-optional-in-or-warnings tree)
                                      (when rp (collect-optional-in-or-warnings rp))
                                      (collect-optional-in-delete-errors op tree))))
         root-def (when (and schema root)
                    (get-in schema [:entities root]))
         ctx      {:source source
                   :schema schema
                   :root-entity-def root-def
                   :diags diags}]
     (when (and schema root-tok (not root-def))
       (vswap! diags conj
               (error-diag root-tok
                           (str "Unknown entity '" root "' — not found in the deployed model."))))
     (when root-def
       (when-let [p (:root-parens tree)]
         (lint-args-of-parens p root-def (assoc ctx :order-aliases (compile-impl/scope-aggregate-aliases tree))))
       (doseq [c (:children tree)]
         (case (:node c)
           :statement
           (lint-statement c root-def ctx)

           nil)))
     ;; Duplicate detection is schema-independent — runs without root-def.
     (lint-duplicate-siblings tree ctx)
     (lint-aggregate-aliases tree ctx)
     (lint-relation-aliases tree ctx)
     (lint-on-placement op tree ctx)
     (op-lint-rules op tree ctx)
     @diags)))
