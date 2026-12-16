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

(ns synthigy.main
  "The entry point of every bundle."
  (:require
   [clojure.string :as str]
   synthigy.core
   synthigy.audit
   synthigy.log.store
   synthigy.server
   synthigy.server.console
   synthigy.files
   synthigy.files.probe
   synthigy.apps
   [synthigy.boot :as boot]
   [synthigy.log :as log]
   [synthigy.supervisor :as supervisor]
   synthigy.supervisor.probe
   synthigy.supervisor.verbs)
  (:gen-class))

(def profiles
  {"full" [:synthigy/server :synthigy/console :synthigy/files :synthigy/apps]
   "bare" [:synthigy/bare-server]})

(def shutdown-timeout-ms 8000)

(defn run
  "Serve the portal when it launched this engine, otherwise start `modules` here; parks the calling thread."
  [modules]
  (.addShutdownHook (Runtime/getRuntime)
                    (Thread. ^Runnable (fn [] (deref (future (boot/stop! modules)) shutdown-timeout-ms nil))
                             "synthigy-shutdown"))
  (if (log/portal?)
    (supervisor/serve! {:modules modules})
    (boot/start-standalone! modules))
  @(promise))

(defn -main [& [profile]]
  (let [modules (profiles (or profile "full"))]
    (when-not modules
      (binding [*out* *err*]
        (println (str "Unknown profile " profile "; valid: " (str/join ", " (sort (keys profiles))))))
      (System/exit 2))
    (try
      (run modules)
      (catch Throwable t
        (.printStackTrace t)
        (System/exit 1)))))
