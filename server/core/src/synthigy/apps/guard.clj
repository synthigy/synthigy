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

(ns synthigy.apps.guard
  "App State is written by the engine alone, an App holds a version once and keeps the images in use, an App with clients stays; a person's rotation of an App's secret restarts the running App with one the engine mints; a sensitive App Variable's Value reads back only to its App; a variable name is set once per App."
  (:require
   [clojure.string :as str]
   [synthigy.apps.deploy :as deploy]
   [synthigy.apps.volumes :as volumes]
   [synthigy.apps.model]
   [synthigy.iam.access :as access]
   [synthigy.dataset :as dataset]
   [synthigy.dataset.access :as daccess]
   [synthigy.dataset.core :as core]
   [synthigy.dataset.enhance :as enhance]
   [synthigy.dataset.id :as id]
   [synthigy.dataset.sql.naming :as naming]
   [synthigy.dataset.sql.query :as query]
   [synthigy.json :as json]))

(defn table-of [entity]
  (some-> (core/get-entity (dataset/deployed-model) (id/entity entity)) naming/entity->table-name))

(defn link-ends
  "[tmp id on `table`'s side, tmp id on the other side] for each link the write makes through `relation`."
  [analysis relation table]
  (for [[{r :relation :as rel} pairs] (concat (:relations/one analysis) (:relations/many analysis))
        :when (= r (id/relation relation))
        [from to] pairs]
    (if (= table (:from/table rel)) [from to] [to from])))

(defn stored-xid
  "The xid of the stored row a written row names by xid or by one of the unique `ks`; nil for a new row."
  [entity row ks]
  (let [k (id/key)]
    (some (fn [[f v]] (get (access/with-principal nil (dataset/get-entity entity {f v} {k nil})) k))
          (keep #(when-some [v (get row %)] [% v]) (cons k ks)))))

(defn assert-engine-only!
  "Refuse a principal's write or delete of App State: only the engine writes it."
  [x]
  (when-not (dataset/engine-write?)
    (throw (ex-info "An App State is written by the engine; read its Status and Last Error"
                    {:code "ENGINE_OWNED" :rule "apps_state"})))
  x)

(defmethod enhance/write [Object (id/entity :apps/state :xid)] [_ _ analysis _]
  (assert-engine-only! analysis))

(defmethod enhance/delete [Object (id/entity :apps/state :xid)] [_ _ data _]
  (assert-engine-only! data))

(defn app-of-image
  "The App an image belongs to, read from the App's side."
  [image-key]
  (let [k (id/key)]
    (some (fn [a] (when (some #(= image-key (get % k)) (:images a)) (get a k)))
          (access/with-principal nil
            (dataset/search-entity :apps/app nil {k nil :images [{:selections {k nil}}]})))))

(defn assert-image-versions!
  "Refuse a principal's write that leaves an App with two images of one version."
  [analysis]
  (when-not (dataset/engine-write?)
    (let [table (table-of :apps/image)
          app-table (table-of :apps/app)
          k (id/key)
          rows (get-in analysis [:entity table])]
      (when (seq rows)
        (let [linked (into {} (for [[i a] (link-ends analysis :apps/app->images table)
                                    :let [ax (get-in analysis [:entity app-table a k])]
                                    :when ax]
                                [i ax]))
              written (for [[tmp row] rows
                            :let [x (get row k)
                                  stored (when x (access/with-principal nil
                                                   (dataset/get-entity :apps/image {k x} {:version nil})))
                                  app (or (linked tmp) (when x (app-of-image x)))
                                  v (if (contains? row :version) (:version row) (:version stored))]
                            :when (and app v)]
                        {:app app :version v :id x})]
          (doseq [[app ws] (group-by :app written)
                  :let [mine (set (keep :id ws))
                        others (remove #(mine (get % k))
                                       (:images (access/with-principal nil
                                                  (dataset/get-entity :apps/app {k app} {:images [{:selections {k nil :version nil}}]}))))
                        twice (keep (fn [[v c]] (when (> c 1) v)) (frequencies (concat (map :version ws) (keep :version others))))]
                  :when (seq twice)]
            (throw (ex-info (str "Version " (str/join ", " twice) " is already an image of this App; publish it under a new version")
                            {:code "IMAGE_VERSION_TAKEN" :rule "apps_image" :app app :versions (vec twice)})))))))
  analysis)

(defn assert-image-delete!
  "Refuse a principal's delete of an App's active image or of an image a client runs."
  [data]
  (when-not (dataset/engine-write?)
    (let [k (id/key)
          x (get data k)]
      (when-not x
        (throw (ex-info "Delete App Images one at a time, by id" {:code "DELETE_FORBIDDEN" :rule "apps_image"})))
      (when (or (some #(= x (get-in % [:active_image k]))
                      (access/with-principal nil (dataset/search-entity :apps/app nil {k nil :active_image [{:selections {k nil}}]})))
                (some #(= x (get-in % [:running_image k]))
                      (access/with-principal nil (dataset/search-entity :apps/state nil {k nil :running_image [{:selections {k nil}}]}))))
        (throw (ex-info "This image is the App's active image or runs on a client; switch to another one first"
                        {:code "IMAGE_IN_USE" :rule "apps_image" :image x})))))
  data)

(defn cap-problem
  "Why an image's manifest asks more than a client's limits allow, or nil."
  [manifest c]
  (or (try (deploy/limits manifest c) nil (catch clojure.lang.ExceptionInfo e (ex-message e)))
      (when-let [ask (deploy/manifest-value manifest :volumeMB)]
        (volumes/limit-error (get-in c [:configuration :volume_limit_mb]) [{:size_mb ask}]))))

(defn manifest-of [m]
  (cond (map? m) m
        (some? m) (json/<-json (str m))))

(defn assert-image-caps!
  "Refuse a principal's image whose manifest asks more memory, CPU or volume than a client of its App may use."
  [analysis]
  (when-not (dataset/engine-write?)
    (let [table (table-of :apps/image)
          app-table (table-of :apps/app)
          k (id/key)
          linked (into {} (for [[i a] (link-ends analysis :apps/app->images table)
                                :let [ax (stored-xid :apps/app (get-in analysis [:entity app-table a]) [:name])]
                                :when ax]
                            [i ax]))]
      (doseq [[tmp row] (get-in analysis [:entity table])
              :let [x (get row k)
                    app (or (linked tmp) (when x (app-of-image x)))
                    manifest (manifest-of (if (contains? row :manifest)
                                            (:manifest row)
                                            (when x (:manifest (access/with-principal nil
                                                                 (dataset/get-entity :apps/image {k x} {:manifest nil}))))))]
              :when (and app manifest)
              {cx :xid} (deploy/clients-of app)
              :let [c (deploy/client cx)
                    why (cap-problem manifest c)]
              :when why]
        (throw (ex-info (str "Client " (:name c) ": " why)
                        {:code "IMAGE_OVER_CAP" :rule "apps_image" :client cx :app app})))))
  analysis)

(defmethod enhance/write [Object (id/entity :apps/image :xid)] [_ _ analysis _]
  (-> analysis assert-image-versions! assert-image-caps!))

(defmethod enhance/delete [Object (id/entity :apps/image :xid)] [_ _ data _]
  (assert-image-delete! data))

(defn assert-app-delete!
  "Refuse a principal's delete of an App that still has clients."
  [data]
  (when-not (dataset/engine-write?)
    (let [k (id/key)
          x (get data k)]
      (when-not x
        (throw (ex-info "Delete Apps one at a time, by id" {:code "DELETE_FORBIDDEN" :rule "apps_app"})))
      (when (seq (:oauth_clients (access/with-principal nil
                                   (dataset/get-entity :apps/app {k x} {:oauth_clients [{:selections {k nil}}]}))))
        (throw (ex-info "This App still has clients; move or delete them first"
                        {:code "APP_IN_USE" :rule "apps_app" :app x})))))
  data)

(defmethod enhance/delete [Object (id/entity :apps/app :xid)] [_ _ data _]
  (assert-app-delete! data))

(defn assert-client-app-links!
  "Refuse a principal's link between a client and an App unless the principal may change both."
  [analysis]
  (when-not (dataset/engine-write?)
    (let [client-table (table-of :iam/app)
          app-table (table-of :apps/app)]
      (doseq [[c a] (link-ends analysis :apps/client->app client-table)
              :let [cx (stored-xid :iam/app (get-in analysis [:entity client-table c]) [:id :name])
                    ax (stored-xid :apps/app (get-in analysis [:entity app-table a]) [:name])]
              :when (or (and cx (not (query/row-writable? (id/entity :iam/app) cx)))
                        (and ax (not (query/row-writable? (id/entity :apps/app) ax))))]
        (throw (ex-info "A client goes into an App only when you may change both the client and the App"
                        {:code "ROW_FORBIDDEN" :rule "apps_client_app" :client cx :app ax})))))
  analysis)

(defn default-owner
  "Make the principal the Owner of each App it creates with neither Owner nor owner groups."
  [analysis]
  (let [me (daccess/principal-eid)
        table (table-of :apps/app)
        owned (into (set (for [[_ ends] (:reference analysis)
                               [t tmp attr] ends
                               :when (and (= t table) (= :owner attr))]
                           tmp))
                    (map first)
                    (link-ends analysis :apps/app->owner-groups table))]
    (if (or (dataset/engine-write?) (nil? me) (empty? (get-in analysis [:entity table])))
      analysis
      (update-in analysis [:entity table]
                 (fn [rows]
                   (reduce-kv (fn [rows tmp row]
                                (if (or (owned tmp) (contains? row :owner)
                                        (stored-xid :apps/app row [:name]))
                                  rows
                                  (assoc-in rows [tmp :owner] me)))
                              rows rows))))))

(defn listed?
  "Whether the principal is on the `rel` user list of the `entity` row `xid`."
  [entity xid rel]
  (when-let [me (and xid (daccess/principal-eid))]
    (boolean (some #(= me (:_eid %))
                   (get (access/with-principal nil (dataset/get-entity entity {:xid xid} {rel [{:selections {:_eid nil}}]})) rel)))))

(defn operator-of? [client-xid] (listed? :iam/app client-xid :operators))

(defn deployer-of? [app-xid] (listed? :apps/app app-xid :deployers))

(defn owner-of?
  "Whether the principal owns the App: superuser, its Owner, or in one of its owner groups."
  [app-xid]
  (or (access/superuser?)
      (let [me (daccess/principal-eid)
            {:keys [owner owner_groups]} (access/with-principal nil
                                           (dataset/get-entity :apps/app {:xid app-xid}
                                                               {:owner [{:selections {:_eid nil}}]
                                                                :owner_groups [{:selections {:_eid nil}}]}))]
        (boolean (or (and me (= me (:_eid owner)))
                     (some (set (daccess/group-eids)) (map :_eid owner_groups)))))))

(defmethod enhance/write [Object (id/entity :apps/app :xid)] [_ _ analysis _]
  (-> analysis assert-client-app-links! default-owner))

(defn linked-clients
  "Tmp id of each row the write links to an App through `relation`, to that App's xid."
  [analysis relation]
  (let [client-table (table-of :iam/app)]
    (into {} (for [[c other] (link-ends analysis relation client-table)
                   :let [cx (get-in analysis [:entity client-table c :xid])]
                   :when cx]
               [other cx]))))

(defn written-sandboxes
  "App xid to the sandbox type this write gives it, for each configuration row the write sets one on."
  [analysis]
  (when-let [table (table-of :apps/configuration)]
    (let [k (id/key)
          linked (linked-clients analysis :apps/app->configuration)]
      (into {} (for [[tmp row] (get-in analysis [:entity table])
                     :when (contains? row :sandbox_type)
                     :let [cx (or (linked tmp)
                                  (when-let [x (get row k)]
                                    (get-in (access/with-principal nil (dataset/get-entity :apps/configuration {k x} {:app [{:selections {:xid nil}}]}))
                                            [:app :xid])))]
                     :when cx]
                 [cx (some-> (:sandbox_type row) name)])))))

(def hostname-shape #"[a-z0-9]([a-z0-9.-]{0,251}[a-z0-9])?")

(defn tenant? [c] (= "relaxed" (some-> (get-in c [:configuration :sandbox_type]) name)))

(defn hostname-problem
  "Why a hostname row cannot be the client's: a name the engine would refuse, a second name for a tenant, or one that collides with another App's names; nil when it can."
  [client-xid row-xid n custom {:keys [tenant siblings]}]
  (when-let [apps (try (deploy/apps-domain) (catch Exception _ nil))]
    (let [engine (deploy/box-host)]
      (try
        (let [full (deploy/full-name apps engine {:name n :custom custom})
              full-of #(try (deploy/full-name apps engine %) (catch Exception _ nil))
              clients (access/with-principal nil
                        (dataset/search-entity :iam/app nil {:xid nil :name nil
                                                             :configuration [{:selections {:sandbox_type nil}}]
                                                             :hostnames [{:selections {:xid nil :name nil :custom nil}}]}))
              me (some #(when (= client-xid (:xid %)) %) clients)
              tenant (if (some? tenant) tenant (tenant? me))]
          (if (and tenant (or (some #(and (not= row-xid (:xid %)) (not= n (:name %))) (:hostnames me))
                              (some #(not= n %) siblings)))
            ["HOSTNAME_REFUSED" "A relaxed App (a tenant) answers on one hostname: change the one it has"]
            (first
             (for [c clients :when (not= client-xid (:xid c))
                   h (:hostnames c)
                   :let [f (full-of h)]
                   :when f
                   :let [why (cond
                               (= f full) (str full " is already the hostname of App " (:name c))
                               (and (tenant? c) (str/ends-with? full (str "." f))) (str full " is inside the names of tenant " (:name c))
                               (and tenant (str/ends-with? f (str "." full))) (str "a tenant at " full " would take " f " of App " (:name c)))]
                   :when why]
               ["HOSTNAME_TAKEN" why]))))
        (catch clojure.lang.ExceptionInfo e
          ["HOSTNAME_REFUSED" (ex-message e)])))))

(defn assert-hostname-write!
  "Refuse a principal's hostname that is not one lowercase ASCII name, and giving a hostname to an App the principal neither changes nor deploys."
  [analysis]
  (when-not (dataset/engine-write?)
    (let [table (table-of :apps/hostname)
          client-table (table-of :iam/app)]
      (when table
        (doseq [[_ row] (get-in analysis [:entity table])
                :let [n (get row :name ::absent)]
                :when (not= ::absent n)]
          (when-not (and (string? n) (re-matches hostname-shape n))
            (throw (ex-info (str "A hostname is lowercase letters, digits, dots and dashes, nothing else: " (pr-str n))
                            {:code "HOSTNAME_INVALID" :rule "apps_hostname" :name n}))))
        (doseq [[client _] (link-ends analysis :apps/app->hostnames client-table)
                :let [xid (get-in analysis [:entity client-table client :xid])]
                :when (and xid (not (query/row-writable? (id/entity :iam/app) xid)) (not (operator-of? xid)))]
          (throw (ex-info "A hostname goes only to an App you may change"
                          {:code "ROW_FORBIDDEN" :rule "apps_hostname" :client xid})))
        (let [k (id/key)
              linked (linked-clients analysis :apps/app->hostnames)
              sandboxes (written-sandboxes analysis)
              rows (vec (for [[tmp row] (get-in analysis [:entity table])
                              :when (or (contains? row :name) (contains? row :custom) (linked tmp))
                              :let [x (get row k)
                                    stored (when x (access/with-principal nil
                                                     (dataset/get-entity :apps/hostname {k x} {:name nil :custom nil :app [{:selections {:xid nil}}]})))
                                    cx (or (linked tmp) (get-in stored [:app :xid]))
                                    n (if (contains? row :name) (:name row) (:name stored))
                                    custom (if (contains? row :custom) (:custom row) (:custom stored))]
                              :when (and cx (string? n))]
                          {:tmp tmp :xid x :cx cx :name n :custom custom}))]
          (doseq [{:keys [tmp xid cx custom] n :name} rows
                  :let [[code why] (hostname-problem cx xid n custom
                                                     {:tenant (when (contains? sandboxes cx) (= "relaxed" (sandboxes cx)))
                                                      :siblings (keep #(when (and (= cx (:cx %)) (not= tmp (:tmp %))) (:name %)) rows)})]
                  :when why]
            (throw (ex-info why {:code code :rule "apps_hostname" :name n})))))))
  analysis)

(defn assert-tenant-flip!
  "Refuse making an App a tenant while its stored hostnames are more than one, or overlap another App's names."
  [analysis]
  (when-not (dataset/engine-write?)
    (doseq [[cx sandbox] (written-sandboxes analysis)
            :when (= "relaxed" sandbox)
            {:keys [xid custom] n :name} (:hostnames (access/with-principal nil
                                                    (dataset/get-entity :iam/app {:xid cx} {:hostnames [{:selections {:xid nil :name nil :custom nil}}]})))
            :let [[code why] (hostname-problem cx xid n custom {:tenant true})]
            :when why]
      (throw (ex-info why {:code code :rule "apps_hostname" :name n}))))
  analysis)

(defmethod enhance/write [Object (id/entity :apps/configuration :xid)] [_ _ analysis _]
  (assert-tenant-flip! analysis))

(defmethod enhance/write [Object (id/entity :apps/hostname :xid)] [_ _ analysis _]
  (assert-hostname-write! analysis))

(defn note-rotations!
  "Mark the OAuth Clients whose secret a person writes; the value is already hashed here."
  [analysis]
  (when-not (dataset/engine-write?)
    (when-let [e (core/get-entity (dataset/deployed-model) (id/entity :iam/app))]
      (doseq [[_ row] (get-in analysis [:entity (naming/entity->table-name e)])
              :let [secret (:secret row)]
              :when (some? secret)
              :let [xid (or (:xid row)
                            (when-let [cid (:id row)]
                              (:xid (access/with-principal nil (dataset/get-entity :iam/app {:id cid} {:xid nil})))))]
              :when xid]
        (deploy/mark-rotated! xid))))
  analysis)

(defmethod enhance/write [Object (id/entity :iam/app :xid)] [_ _ analysis _]
  (note-rotations! analysis))

(defn sensitive-owners
  "_eid of each sensitive App Variable among `eids`, to the _eid of its App's service user."
  [eids]
  (into {}
        (for [{:keys [_eid sensitive app]} (access/with-principal nil
                                             (dataset/search-entity :apps/variable {:_eid {:_in (vec eids)}}
                                                                    {:_eid nil :sensitive nil
                                                                     :app [{:selections {:service_user [{:selections {:_eid nil}}]}}]}))
              :when sensitive]
          [_eid (get-in app [:service_user :_eid])])))

(defn hide-sensitive
  "Null the Value of sensitive App Variables in `rows`, except for the App's own service user."
  [rows]
  (if-let [asked (seq (keep (fn [[eid row]] (when (contains? row :value) eid)) rows))]
    (let [me (daccess/principal-eid)]
      (reduce-kv (fn [rows eid owner]
                   (if (and (some? me) (= me owner)) rows (assoc-in rows [eid :value] nil)))
                 rows
                 (sensitive-owners asked)))
    rows))

(defmethod enhance/read [Object (id/entity :apps/variable :xid)] [_ _ rows]
  (hide-sensitive rows))

(defmethod enhance/history [Object (id/entity :apps/variable :xid)] [_ _ record-xids]
  (let [sensitive (into {}
                        (map (juxt :xid :sensitive))
                        (access/with-principal nil
                          (dataset/search-entity :apps/variable {:xid {:_in (vec record-xids)}} {:xid nil :sensitive nil})))
        value #{(keyword (id/data :apps.variable/value :xid))}]
    (into {} (for [x record-xids :when (get sensitive x true)] [x value]))))

(defn assert-sensitive-stays!
  "Refuse a principal's write that turns a sensitive App Variable back to plain."
  [analysis]
  (when-not (dataset/engine-write?)
    (when-let [e (core/get-entity (dataset/deployed-model) (id/entity :apps/variable))]
      (doseq [[_ row] (get-in analysis [:entity (naming/entity->table-name e)])
              :when (and (contains? row :sensitive) (not (:sensitive row)))
              :let [k (get row (id/key))]
              :when (and k (:sensitive (access/with-principal nil
                                         (dataset/get-entity :apps/variable {(id/key) k} {:sensitive nil}))))]
        (throw (ex-info "A sensitive App Variable stays sensitive; set a new value or delete it"
                        {:code "SENSITIVE_STAYS" :rule "apps_sensitive" :variable k})))))
  analysis)

(defn assert-variable-names!
  "Refuse a principal's write that leaves an App with two variables of one name."
  [analysis]
  (when-not (dataset/engine-write?)
    (let [table (table-of :apps/variable)
          client-table (table-of :iam/app)
          k (id/key)
          rows (get-in analysis [:entity table])]
      (when (seq rows)
        (let [linked (into {} (for [[v c] (link-ends analysis :apps/app->variables table)
                                    :let [row (get-in analysis [:entity client-table c])
                                          cx (or (get row k)
                                                 (when-let [cid (:id row)]
                                                   (get (access/with-principal nil (dataset/get-entity :iam/app {:id cid} {k nil})) k)))]
                                    :when cx]
                                [v cx]))
              stored (fn [row]
                       (when-let [x (get row k)]
                         (access/with-principal nil
                           (dataset/get-entity :apps/variable {k x} {:name nil :app [{:selections {k nil}}]}))))
              written (for [[tmp row] rows
                            :let [old (stored row)
                                  app (or (linked tmp) (get-in old [:app k]))
                                  n (if (contains? row :name) (:name row) (:name old))]
                            :when (and app n)]
                        {:app app :name n :id (get row k)})]
          (doseq [[app ws] (group-by :app written)
                  :let [mine (set (keep :id ws))
                        others (remove #(mine (get % k))
                                       (:variables (access/with-principal nil
                                                     (dataset/get-entity :iam/app {k app} {:variables [{:selections {k nil :name nil}}]}))))
                        named (set (map :name ws))
                        twice (keep (fn [[n c]] (when (and (named n) (> c 1)) n)) (frequencies (concat (map :name ws) (keep :name others))))]
                  :when (seq twice)]
            (throw (ex-info (str "Variable " (str/join ", " twice) " is already set on this App; change that one or delete it")
                            {:code "VARIABLE_TWICE" :rule "apps_variable" :client app :names (vec twice)})))))))
  analysis)

(defmethod enhance/write [Object (id/entity :apps/variable :xid)] [_ _ analysis _]
  (-> analysis assert-sensitive-stays! assert-variable-names!))

(def volume-engine-columns #{:state :used_mb :last_error :delete_after})

(defn assert-volume-write!
  "Refuse a principal's volume write that sets what the engine reports, or leaves an App's volumes over its limit, on a system path or two at one path."
  [analysis]
  (when-not (dataset/engine-write?)
    (let [table (table-of :apps/volume)
          client-table (table-of :iam/app)
          rows (get-in analysis [:entity table])]
      (when (seq rows)
        (doseq [[_ row] rows
                column (keys row)
                :when (volume-engine-columns column)]
          (throw (ex-info (str "`" (name column) "` of an App Volume is written by the engine; set Size MB and Mount Path")
                          {:code "ENGINE_OWNED" :rule "apps_volume" :attribute (name column)})))
        (let [linked (into {} (for [[v c] (link-ends analysis :apps/app->volumes table)
                                    :let [cx (get-in analysis [:entity client-table c :xid])]
                                    :when cx]
                                [v cx]))
              app-of (fn [tmp row]
                       (or (linked tmp)
                           (when-let [x (:xid row)]
                             (get-in (access/with-principal nil (dataset/get-entity :apps/volume {:xid x} {:app [{:selections {:xid nil}}]}))
                                     [:app :xid]))))
              by-app (group-by first (keep (fn [[tmp row]] (when-let [c (app-of tmp row)] [c row])) rows))]
          (doseq [[client written] by-app
                  :let [limit (:volume_limit_mb (:configuration (access/with-principal nil
                                                                  (dataset/get-entity :iam/app {:xid client}
                                                                                      {:configuration [{:selections {:volume_limit_mb nil}}]}))))
                        written (map second written)
                        current (into {} (map (juxt :xid identity)) (volumes/live (volumes/of-app client)))
                        merged (vals (reduce (fn [m row] (update m (or (:xid row) (gensym)) merge (select-keys row [:xid :size_mb :mount_path])))
                                             current written))]]
            (when-let [e (volumes/limit-error limit merged)]
              (throw (ex-info e {:code "VOLUME_REFUSED" :rule "apps_volume" :client client}))))))))
  analysis)

(defmethod enhance/write [Object (id/entity :apps/volume :xid)] [_ _ analysis _]
  (assert-volume-write! analysis))
