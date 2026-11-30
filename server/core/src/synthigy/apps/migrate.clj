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

(ns synthigy.apps.migrate
  "From App Package (Synthigy Apps before 0.3.9) to App, App Image and App State, once, around the model's deploy."
  (:require
   [synthigy.dataset :as dataset]
   [synthigy.dataset.id :as id]
   [synthigy.iam.access :as access]
   [synthigy.log :as log]))

(def first-image-version
  "The Synthigy Apps version that replaced App Package with App and App Image."
  "0.3.9")

(defn capture
  "The packages as the App Package model holds them; read before the new model is deployed."
  []
  (access/with-principal nil
    (vec (dataset/search-entity :apps/image nil
                                {:xid nil :name nil :status nil :active nil :last_error nil :uploaded_on nil
                                 :app [{:selections {:xid nil :name nil}}]
                                 :archive [{:selections {:xid nil}}]}))))

(defn groups
  "Clients whose packages share an image file, together: [[client-xid ...] ...]."
  [packages]
  (let [by-file (group-by #(get-in % [:archive :xid]) (filter #(get-in % [:archive :xid]) packages))
        clients (distinct (keep #(get-in % [:app :xid]) packages))
        parent (atom (zipmap clients clients))
        root (fn root [x] (let [p (@parent x)] (if (= p x) x (root p))))
        join! (fn [a b] (swap! parent assoc (root a) (root b)))]
    (doseq [[_ ps] by-file
            :let [cs (distinct (keep #(get-in % [:app :xid]) ps))]
            [a b] (partition 2 1 cs)]
      (join! a b))
    (vals (group-by root clients))))

(defn status [p] (some-> (:status p) name))

(defn newest [ps] (last (sort-by :uploaded_on ps)))

(defn free-name
  "An App name nobody has yet: `n`, else `n (2)`, `n (3)` …"
  [n]
  (let [taken (into #{} (map :name) (access/with-principal nil (dataset/search-entity :apps/app nil {:name nil})))]
    (first (remove taken (cons n (map #(str n " (" % ")") (iterate inc 2)))))))

(defn migrate-group!
  "One App for clients that share image files: one image per file, the newest active package's image active, a state per client."
  [client-xids packages]
  (let [ps (filter #(contains? (set client-xids) (get-in % [:app :xid])) packages)
        by-file (group-by #(get-in % [:archive :xid]) ps)
        keep-of (into {} (for [[f same] by-file :when f]
                           [f (or (some #(when (= "running" (status %)) %) same)
                                  (some #(when (:active %) %) same)
                                  (newest same))]))
        kept (vals keep-of)
        image-of (fn [p] (if-let [f (get-in p [:archive :xid])] (:xid (keep-of f)) (:xid p)))
        active (or (newest (filter #(= "running" (status %)) ps)) (newest (filter :active ps)) (newest ps))
        first-client (or (get-in active [:app :name]) (some #(get-in % [:app :name]) ps) "App")
        app-xid (id/generate)]
    (access/with-principal nil
      (let [seen (atom #{})
            images (vec (for [p (concat kept (remove #(get-in % [:archive :xid]) ps))
                              :let [v (str (:name p))
                                    v (if (@seen v) (str v "-" (subs (:xid p) 0 6)) v)]]
                          (do (swap! seen conj v) {:xid (:xid p) :version v})))
            clients (vec (for [cx client-xids
                               :let [mine (filter #(= cx (get-in % [:app :xid])) ps)
                                     running (newest (filter #(= "running" (status %)) mine))
                                     current (or running (newest (filter :active mine)) (newest mine))
                                     s (or (status current) "stopped")]]
                           {:xid cx
                            :state (cond-> {:status (keyword (if (#{"running" "failed" "stopped"} s) s "stopped"))
                                            :last_error (:last_error current)}
                                     running (assoc :running_image {:xid (image-of running)}))}))]
        (dataset/stack-entity :apps/app (cond-> {:xid app-xid :name (free-name first-client) :images images :oauth_clients clients}
                                          active (assoc :active_image {:xid (image-of active)}))))
      (doseq [p (remove #(some #{%} kept) (filter #(get-in % [:archive :xid]) ps))]
        (dataset/delete-entity :apps/image {:xid (:xid p)})))
    app-xid))

(defn apply!
  "Write Apps, image links and App States for packages captured before the new model was deployed."
  [packages]
  (let [gs (groups packages)
        moved (count (filter (fn [g]
                               (try (migrate-group! g packages) true
                                    (catch Throwable t
                                      (log/error! {:id ::group-failed
                                                   :msg "App Packages of these clients were not moved to an App"
                                                   :data {:action :migrating :subject :apps-model :clients (vec g)}}
                                                  t)
                                      false)))
                             gs))]
    (log/info {:id ::migrated :data {:action :migrated :subject :apps-model :apps moved :failed (- (count gs) moved)
                                     :images (count packages)}}
              (str "App Packages moved to " moved " Apps"))))
