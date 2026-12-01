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

(ns synthigy.apps.ops
  "The App operations on /data: restart a client, hard-reset it, read its state."
  (:require
   [clojure.string :as str]
   [synthigy.apps.deploy :as deploy]
   [synthigy.apps.guard :as guard]
   [synthigy.apps.volumes :as volumes]
   [synthigy.dataset :as dataset]
   [synthigy.engine :as engine]
   [synthigy.iam.access :as access])
  (:import
   [java.security MessageDigest]))

(defn not-found []
  (ex-info "No such App client, or you may not see it" {:code "APP_NOT_FOUND"}))

(defn client-xid
  "The client an operation names, or a refusal; never `client`, which the engine sets to the caller's OAuth client."
  [{:keys [oauth_client]}]
  (if (and (string? oauth_client) (not (str/blank? oauth_client)))
    oauth_client
    (throw (ex-info "Name the client: {\"oauth_client\": \"<xid>\"}" {:code "INVALID_ARGS"}))))

(defn state-visible?
  "Whether the principal may read the client's App State: its operators and service user, the App's owners and deployers."
  [cx]
  (or (access/superuser?)
      (when-let [sx (get-in (deploy/client cx) [:state :xid])]
        (some? (dataset/get-entity :apps/state {:xid sx} {:xid nil})))
      (some? (dataset/get-entity :iam/app {:xid cx} {:xid nil}))))

(defn app-owner?
  "Whether the principal owns the client's App: its Owner, its Owner Group, an admin."
  [cx]
  (or (access/superuser?)
      (boolean (some-> (get-in (deploy/client cx) [:app :xid]) guard/owner-of?))))

(defn refused [what]
  (ex-info (str "You may not " what " this App client") {:code "APP_FORBIDDEN" :rule "apps_ops"}))

(defn sha256 [^String s]
  (let [d (.digest (MessageDigest/getInstance "SHA-256") (.getBytes s "UTF-8"))]
    (apply str (map #(format "%02x" (bit-and % 0xff)) d))))

(defn restart-needed
  "What changed since the running container started: variable names, and whether the limits did."
  [c entry img]
  (when (and entry img)
    (let [now (try (into {} (map (fn [[k v]] [k (sha256 v)])) (deploy/environment (:variables c)))
                   (catch Exception _ nil))
          was (into {} (map (fn [[k v]] [(name k) v])) (:envHashes entry))
          names (when now (sort (filter #(not= (now %) (was %)) (into (set (keys now)) (keys was)))))
          limits (try (deploy/limits (:manifest img) c) (catch Exception _ nil))]
      {:variables (vec names)
       :limits (boolean (and limits (:memoryMB entry)
                             (or (not= (:memoryMB limits) (:memoryMB entry))
                                 (not= (:cpuMillicores limits) (:cpuMillicores entry)))))})))

(defn app-state
  "A client's state as the engine and the portal know it, for whoever may read it."
  [ctx]
  (let [cx (client-xid ctx)]
    (when-not (state-visible? cx) (throw (not-found)))
    (let [c (deploy/client cx)
          _ (when-not c (throw (not-found)))
          entry (try (deploy/portal-app cx) (catch Throwable _ nil))
          running (deploy/image (deploy/running-image c))
          active (deploy/active-image c)
          landing (deploy/landing-path (:manifest (or running active)))]
      {:oauth_client cx
       :status (deploy/state-status c)
       :written_on (get-in c [:state :written_on])
       :last_error (get-in c [:state :last_error])
       :crash (not-empty (into {} (filter (comp some? val)) (select-keys (:state c) [:restarts :retry_at :exit_code :oom_killed])))
       :volumes (mapv #(select-keys % [:xid :mount_path :size_mb :used_mb :state]) (volumes/live (volumes/of-app cx)))
       :running (when running {:image (:xid running) :version (:version running) :startedAt (:startedAt entry) :endpoint (:endpoint entry)})
       :limits (when entry {:memory_mb (:memoryMB entry) :cpu_millicores (:cpuMillicores entry)})
       :active (when active {:image (:xid active) :version (:version active)})
       :restartNeeded (restart-needed c entry running)
       :hosts (vec (for [{:keys [name certificate error]} (:hosts entry)]
                     (cond-> {:name name :url (deploy/app-url name) :landing_url (str (deploy/app-url name) landing) :certificate certificate}
                       error (assoc :error error))))})))

(defn switched-on! [c]
  (when (false? (:active c))
    (throw (ex-info "This App client is switched off; switch it on to start it" {:code "APP_SWITCHED_OFF"}))))

(defn app-restart
  "Restart a client on the image it runs — a crashed one with a secret the engine mints, since its container is gone — or start its App's active image when it never ran; the client's operators, the App's owners and admins."
  [ctx]
  (let [cx (client-xid ctx)]
    (when-not (state-visible? cx) (throw (not-found)))
    (when-not (or (app-owner? cx) (guard/operator-of? cx)) (throw (refused "restart")))
    (let [c (deploy/client cx)
          live (deploy/live? (try (deploy/portal-app cx) (catch Throwable _ nil)))]
      (switched-on! c)
      (cond
        (and (deploy/running-image c) live) (deploy/submit! #(deploy/restart-client! cx :requested))
        (deploy/running-image c) (deploy/submit! #(deploy/restart-client! cx :requested (deploy/client-secret! (deploy/client cx))))
        (deploy/active-image c) (deploy/submit! #(deploy/deploy-client! cx))
        :else (throw (ex-info "This App client runs nothing to restart" {:code "APP_NOT_RUNNING"}))))
    {:oauth_client cx :queued true}))

(defn app-hard-reset
  "Stop a client, empty all its volumes and start it again; the App's owners and admins."
  [ctx]
  (let [cx (client-xid ctx)]
    (when-not (state-visible? cx) (throw (not-found)))
    (when-not (app-owner? cx) (throw (refused "hard-reset")))
    (let [c (deploy/client cx)]
      (switched-on! c)
      (when-not (or (deploy/running-image c) (deploy/active-image c))
        (throw (ex-info "This App client has no image to start" {:code "APP_NOT_RUNNING"}))))
    (deploy/submit! #(deploy/hard-reset! cx))
    {:oauth_client cx :queued true}))

(defmethod engine/execute-operation "app-state" [ctx] (assoc ctx :result (app-state ctx)))

(defmethod engine/execute-operation "app-restart" [ctx] (assoc ctx :result (app-restart ctx)))

(defmethod engine/execute-operation "app-hard-reset" [ctx] (assoc ctx :result (app-hard-reset ctx)))
