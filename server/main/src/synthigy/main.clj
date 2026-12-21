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

(defn carriers!
  "Gives virtual threads 8 more carriers than SQLite connections unless the launcher set them; a SQLite query holds its carrier for its whole run."
  []
  (when-not (System/getProperty "jdk.virtualThreadScheduler.parallelism")
    (let [pool (or (some-> (System/getenv "SQLITE_POOL_SIZE") parse-long) 16)]
      (System/setProperty "jdk.virtualThreadScheduler.parallelism"
                          (str (max (.availableProcessors (Runtime/getRuntime)) (+ pool 8)))))))

(defn launch
  "Run the modules `profiles` names for `profile` (default \"full\"); exits 2 on an unknown profile, 1 on a failed start."
  [profiles profile]
  (carriers!)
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

(defn -main [& [profile]]
  (launch profiles profile))
