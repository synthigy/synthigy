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

(ns synthigy.apps.setup
  "The Synthigy Apps model and App roles the module ships."
  (:require
   [patcho.patch :as patch]
   [synthigy.apps.migrate :as migrate]
   [synthigy.apps.model]
   [synthigy.dataset :as dataset]
   [synthigy.dataset.id :as id]
   [synthigy.dataset.patch :as dataset.patch]
   [synthigy.iam.access :as access]
   [synthigy.iam.transfer :as transfer]
   [synthigy.log :as log]
   [version-clj.core :as version]))

(def model-resource "dataset/synthigy_apps.json")

(def role-resources
  ["exports/role_app_deployer.json"
   "exports/role_app_program.json"
   "exports/role_app_developer.json"])

(defn shipped-version [] (dataset/<-resource model-resource))

(def owner-groups-version "0.3.15")

(defn import-roles!
  "Import each shipped App role that does not exist yet and reload IAM's rules; an existing role keeps the grants an admin gave it."
  []
  (access/with-principal nil
    (doseq [r role-resources
            :let [p (transfer/read-payload r)
                  x (or (:xid p) (get p "xid"))]
            :when (nil? (dataset/get-entity :iam/user-role {(id/key) x} {(id/key) nil}))]
      (transfer/import-role r)
      (log/info {:id ::role-imported :data {:action :importing :subject :role-access :role x :resource r}}
                (str "Imported the shipped role " r))))
  (access/load-rules))

(def developer-role "WpET587T1WTUG2di3J4BXQ")

(def deployer-role "C9myrHx3HXke5F15mVym8P")

(def program-role "QzM4DheVDJC86jBHCTaQCE")

(defn grant!
  "Add grants to an existing role, once, as a logged upgrade step: {:read_entities [entity-xid ...] ...}."
  [role grants why]
  (access/with-principal nil
    (when (dataset/get-entity :iam/user-role {(id/key) role} {(id/key) nil})
      (dataset/stack-entity :iam/user-role (into {(id/key) role}
                                                 (for [[k xs] grants] [k (mapv (fn [x] {(id/key) x}) xs)])))
      (log/info {:id ::role-granted :data {:action :upgraded :subject :role-access :role role :grants grants}} why)))
  (access/load-rules))

(defn level-model!
  "Deploy the shipped Synthigy Apps version when none is deployed or the deployed one is older, then stack the client roles onto it; packages of a model before App Image move to Apps."
  []
  (access/with-principal nil
    (let [{shipped :name :as v} (shipped-version)
          {deployed :name} (dataset/latest-deployed-version (id/data :apps/dataset))]
      (when (or (nil? deployed) (version/newer? shipped deployed))
        (log/info {:id ::deploying :data {:action :deploying :subject :apps-model
                                          :shipped shipped :deployed deployed}}
                  "Deploying the Synthigy Apps model")
        (let [packages (when (and deployed (version/newer? migrate/first-image-version deployed))
                         (migrate/capture))
              owners (when (and deployed (version/newer? owner-groups-version deployed))
                       (dataset.patch/capture-owner-groups :apps/app))]
          (dataset/deploy! v)
          (dataset/reload)
          (import-roles!)
          (when (seq packages)
            (migrate/apply! packages))
          (when (seq owners)
            (dataset.patch/restore-owner-groups! :apps/app owners)))))))

(patch/current-version :synthigy/apps "1.7.0")

(defn upgrade-1-6-0!
  "Bring roles shipped before App Image to the grants the role files ship now, without touching what an admin added."
  []
  (let [{:keys [client api hostname volume app image state variable configuration file folder]}
        {:client "1ubBUFuDpcpqxY94TECvMw" :api "3vhKU5p1QK9KPoyLoYkYW9" :hostname "48ttr3UJwRPRv5RMHxLQhD"
         :volume "2kBjxvzeLMG4v2bSrTcv3z" :app "MRMCqeANX8Bs3izzH6ywKs" :image "SibsLcBKQStgE3nnix9Kfv"
         :state "9B2aznxH7HJ9HsoKFMV9Go" :variable "MCsKVzxJgzPhaq7JUZHhoQ" :configuration "VHs8edb4LphZJ8X3DviL8s"
         :file "DK41BPRFuMKYtMzdomVQLU" :folder "WfcjKW6boVAH5LFGehEgKr"}]
    (when (access/with-principal nil (dataset/get-entity :iam/user-role {(id/key) developer-role} {(id/key) nil}))
      (access/with-principal nil
        (dataset/sync-entity :iam/user-role {(id/key) developer-role :browse_entities []}))
      (log/info {:id ::role-browse-dropped :data {:action :upgraded :subject :role-access :role developer-role}}
                "App Developer no longer browses: the row rules decide what it sees"))
    (grant! developer-role {:read_entities [client api hostname volume app image state variable configuration file folder]
                            :create_entities [variable app image file] :update_entities [variable app image]
                            :delete_entities [variable app image]}
            "App Developer reads through the row rules, makes its Apps and images, and manages its clients' variables")
    (grant! deployer-role {:read_entities [app state] :update_entities [app image hostname]
                           :create_entities [image hostname] :delete_entities [image hostname]}
            "App Deployer publishes images, chooses the active one and names the Apps it deploys")
    (grant! program-role {:read_entities [state]}
            "App Program reads its own App State")))

(patch/upgrade :synthigy/apps "1.6.0" (upgrade-1-6-0!))

(defn upgrade-1-7-0!
  "App Developer reads User Group, so it can give its Apps owner groups."
  []
  (grant! developer-role {:read_entities ["KV4seQm27gTAUHCxWERS12"]}
          "App Developer reads User Group, to give its Apps owner groups"))

(patch/upgrade :synthigy/apps "1.7.0" (upgrade-1-7-0!))
