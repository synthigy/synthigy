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

(ns synthigy.apps.deploy
  "Runs each client of an App on the App's active image through the local portal, and writes back the client's App State."
  (:require
   [clojure.string :as str]
   [synthigy.apps.model]
   [synthigy.apps.volumes :as volumes]
   [synthigy.dataset :as dataset]
   [synthigy.dataset.delta :as delta]
   [synthigy.dataset.id :as id]
   [synthigy.env :as env]
   [synthigy.files :as files]
   [synthigy.files.http :as files-http]
   [synthigy.files.links :as links]
   [synthigy.files.storage :as storage]
   [synthigy.iam :as iam]
   [synthigy.iam.access :as access]
   [synthigy.iam.gen :as gen]
   [synthigy.log :as log]
   [synthigy.supervisor :as supervisor])
  (:import
   [java.util.concurrent ExecutorService Executors]))

(def deploy-timeout-ms (* 10 60 1000))

(defonce ^ExecutorService executor (Executors/newSingleThreadExecutor))

;; never the deploy executor: a rollout's health window waits there for the crash these events write
(defonce ^ExecutorService events (Executors/newSingleThreadExecutor))

(def image-selection
  {:xid nil :version nil :manifest nil :uploaded_on nil :file [{:selections {:xid nil}}]})

(def client-selection
  {:xid nil :id nil :name nil :type nil :active nil :settings nil
   :configuration [{:selections {:memory_limit_mb nil :cpu_limit_millicores nil :volume_limit_mb nil :sandbox_type nil}}]
   :variables [{:selections {:name nil :value nil :type nil}}]
   :hostnames [{:selections {:name nil :custom nil}}]
   :app [{:selections {:xid nil :name nil :active_image [{:selections image-selection}]}}]
   :state [{:selections {:xid nil :status nil :last_error nil :restarts nil :retry_at nil :exit_code nil :oom_killed nil :written_on nil
                         :running_image [{:selections {:xid nil :version nil}}]}}]})

(defn client
  "A client with its App, the App's active image and the client's App State, as the engine reads them."
  [client-xid]
  (access/with-principal nil
    (dataset/get-entity :iam/app {:xid client-xid} client-selection)))

(defn image [xid]
  (when xid
    (access/with-principal nil
      (dataset/get-entity :apps/image {:xid xid} image-selection))))

(defn write-state!
  "Write a client's App State (Status, Last Error, the image it runs, when it was written), creating it on the first write."
  [client-xid data]
  (access/with-principal nil
    (let [state (:state (dataset/get-entity :iam/app {:xid client-xid} {:state [{:selections {:xid nil}}]}))]
      (dataset/stack-entity :apps/state (merge (if-let [x (:xid state)] {:xid x} {:client {:xid client-xid}})
                                               (assoc data :written_on (java.util.Date.)))))))

(def crash-cleared {:restarts nil :retry_at nil :exit_code nil :oom_killed nil})

(defn state-status [c] (some-> (get-in c [:state :status]) name))

(defn running-image [c] (get-in c [:state :running_image :xid]))

(defn active-image [c] (get-in c [:app :active_image]))

(defn unit
  "An image as it runs for one client: what deploy-request, archive-source and prepare-volumes! read."
  [c img]
  (assoc img :app c))

(defn manifest-value [manifest k]
  (or (get manifest k) (get manifest (name k))))

(defn app-key
  "The portal's name for a client's app: its xid, which neither a rename nor a namesake can change."
  [client-xid]
  (str/lower-case client-xid))

(defn kebab
  "A client name as a hostname label: lowercase, every other run of characters one dash."
  [s]
  (-> (str s)
      (java.text.Normalizer/normalize java.text.Normalizer$Form/NFD)
      (str/replace #"\p{M}" "")
      str/lower-case
      (str/replace #"[^a-z0-9]+" "-")
      (str/replace #"^-+|-+$" "")))

(def label #"[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?")

(def domain #"(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z](?:[a-z0-9-]{0,61}[a-z0-9])?")

(defn reserved-labels []
  (into #{} (keep #(not-empty (str/lower-case (str/trim %))))
        (str/split (or (not-empty (env/setting :synthigy-apps-reserved-names)) "www") #",")))

(defn root-uri []
  (or (some-> env/iam-root-url not-empty java.net.URI.)
      (throw (ex-info "SYNTHIGY_IAM_ROOT_URL is not set, so the app has no address" {}))))

(defn box-host
  "The engine's own host name."
  []
  (let [h (some-> (root-uri) .getHost str/lower-case)]
    (when (or (str/blank? h) (re-matches #"[0-9.]+|\[.*\]" h))
      (throw (ex-info "SYNTHIGY_IAM_ROOT_URL has no host name, so apps have no address under it" {})))
    h))

(defn nested?
  "This engine runs as a relaxed App of another one: a tenant."
  []
  (= "1" (env/setting :synthigy-apps-nested)))

(defn apps-domain
  "The domain an app's label rows live under: SYNTHIGY_APPS_DOMAIN, else the engine's own host; a tenant's Apps always live under the tenant's host."
  []
  (if-let [d (when-not (nested?) (some-> (env/setting :synthigy-apps-domain) str/trim not-empty str/lower-case))]
    (if (re-matches domain d)
      d
      (throw (ex-info (str "SYNTHIGY_APPS_DOMAIN " (pr-str d) " is not a domain name: give a host name, no scheme or port") {})))
    (box-host)))

(defn under? [n parent]
  (or (= n parent) (str/ends-with? n (str "." parent))))

(defn reserved
  "Reserved labels, plus the engine's own when its host is a label under the apps domain."
  [apps engine]
  (let [own (when (and (not= apps engine) (under? engine apps))
              (subs engine 0 (- (count engine) (count apps) 1)))]
    (cond-> (reserved-labels)
      (and own (re-matches label own)) (conj own))))

(defn full-name
  "A hostname row as a full name: a label under the apps domain, or a custom domain outside it and the engine's host."
  [apps engine {:keys [name custom]}]
  (let [n (str name)]
    (cond
      (not custom)
      (cond
        (not (re-matches label n))
        (throw (ex-info (str "The hostname " (pr-str name) " is not a label of letters, digits and dashes") {}))
        ((reserved apps engine) n)
        (throw (ex-info (str "The hostname " n " is reserved on this engine") {}))
        :else (str n "." apps))

      (nested?)
      (throw (ex-info (str "The custom hostname " n " is refused inside a tenant: only names under " apps " reach it") {}))

      (or (> (count n) 253) (not (re-matches domain n)))
      (throw (ex-info (str "The hostname " (pr-str name) " is not a domain name") {}))

      (under? n apps)
      (throw (ex-info (str "The custom hostname " n " is under " apps ", where an app's hostname is a label row") {}))

      (under? n engine)
      (throw (ex-info (str "The custom hostname " n " is under the engine's own name " engine) {}))

      :else n)))

(defn row-names
  "Full names of hostname rows, label rows first."
  [apps engine rows]
  (->> rows
       (sort-by (juxt #(boolean (:custom %)) #(str/lower-case (str (:name %)))))
       (map #(full-name apps engine %))
       distinct
       vec))

(defn hostname-rows [client-xid]
  (access/with-principal nil
    (:hostnames (dataset/get-entity :iam/app {:xid client-xid} {:hostnames [{:selections {:xid nil :name nil :custom nil}}]}))))

(defn generated-hostname!
  "Write an app's first hostname row, its client name as a label; a label another app holds is refused."
  [{:keys [xid name]}]
  (let [l (kebab name)]
    (when-not (re-matches label l)
      (throw (ex-info (str "The client name \"" name "\" gives no usable hostname; use letters or digits, or an admin sets one") {})))
    (when ((reserved (apps-domain) (box-host)) l)
      (throw (ex-info (str "The client name \"" name "\" gives the hostname " l ", which is reserved on this engine; an admin sets another") {})))
    (access/with-principal nil
      (let [held (first (dataset/search-entity :apps/hostname {:name {:_eq l}}
                                               {:xid nil :app [{:selections {:xid nil :name nil}}]}))
            owner (get-in held [:app :xid])]
        (when (and owner (not= owner xid))
          (throw (ex-info (str "The hostname " l " belongs to app \"" (get-in held [:app :name]) "\"; an admin gives this app another") {})))
        (dataset/stack-entity :apps/hostname {:xid (or (:xid held) (id/generate)) :name l :app {:xid xid}})
        {:name l}))))

(defn hosts
  "A service's full hostnames; its first deploy writes the generated row."
  [client]
  (row-names (apps-domain) (box-host) (or (seq (hostname-rows (:xid client))) [(generated-hostname! client)])))

(defn app-url
  "The URL an app is reached on: the root URL's scheme and port on the app's hostname."
  [host]
  (let [u (root-uri)]
    (str (.getScheme u) "://" host (when (pos? (.getPort u)) (str ":" (.getPort u))))))

(defn split-uri
  "[origin path] of a redirect entry, the path with its query and \"/\" when empty; nil when it is no absolute URI."
  [entry]
  (try
    (let [u (java.net.URI. entry)]
      (when (and (.getScheme u) (.getHost u))
        [(str (.getScheme u) "://" (.getHost u) (when (pos? (.getPort u)) (str ":" (.getPort u))))
         (str (if (str/blank? (.getRawPath u)) "/" (.getRawPath u))
              (when (.getRawQuery u) (str "?" (.getRawQuery u))))]))
    (catch Exception _ nil)))

(defn own-origin?
  "Whether an origin is one the engine serves for a name under one of its domains."
  [domains origin]
  (when-let [h (some-> origin java.net.URI. .getHost str/lower-case)]
    (and (some #(str/ends-with? h (str "." %)) domains)
         (= origin (app-url h)))))

(defn followed-redirections
  "An App's redirect entries once its hostnames move from `before` to `after`: every path it used on its own hosts and every callback path, on each host in `after`; an entry on another name the engine serves under `domains` is dropped, other origins stay."
  ([entries before after] (followed-redirections entries before after nil nil))
  ([entries before after callbacks] (followed-redirections entries before after callbacks nil))
  ([entries before after callbacks domains]
   (let [ours (set (map app-url (concat before after)))
         split (map (juxt identity split-uri) entries)
         mine? (fn [[_ [origin]]] (or (contains? ours origin) (and origin (own-origin? domains origin))))
         paths (distinct (concat ["/"] callbacks (keep (fn [[_ [_ path] :as e]] (when (mine? e) path)) split)))]
     (vec (distinct (concat (keep (fn [[entry :as e]] (when-not (mine? e) entry)) split)
                            (for [h after p paths] (str (app-url h) p))))))))

(defn left-hosts
  "Hosts of the entries that are gone after a follow and are not one of the App's hosts now."
  [before-entries after-entries after]
  (let [host #(some-> % split-uri first java.net.URI. .getHost str/lower-case)
        now (set (map str/lower-case after))]
    (->> (remove (set after-entries) before-entries) (keep host) (remove now) distinct sort vec)))

(defn callback-path? [p]
  (and (string? p) (str/starts-with? p "/") (not (str/starts-with? p "//")) (not (re-find #"\s|#" p))))

(defn sign-in
  "An image's sign-in as its manifest declares it: {:callbacks [path ...]}, or nil for a backend-only App."
  [manifest]
  (when-let [s (manifest-value manifest :signIn)]
    {:callbacks (vec (distinct (filter callback-path? (manifest-value s :callbackPaths))))}))

(def sign-in-grants ["authorization_code" "refresh_token"])

(def followed-hosts-key "followedHosts")

(defn follow-hosts!
  "Move an App's redirect entries from the hostnames it had to the ones it has; an image that signs people in adds its callbacks and the grants they need."
  [client-xid before after manifest]
  (when (seq after)
    (access/with-principal nil
      (when-let [id (:id (dataset/get-entity :iam/app {:xid client-xid} {:id nil}))]
        (let [{:keys [callbacks] :as signs-in} (sign-in manifest)]
          (when signs-in
            (iam/update-client-settings! id update "allowed-grants" #(vec (distinct (concat % sign-in-grants)))))
          (let [domains (distinct (keep #(try (%) (catch Throwable _ nil)) [apps-domain box-host]))
                result (atom nil)]
            (iam/update-client-settings! id
                                         (fn [settings]
                                           (let [entries (get settings "redirections" [])
                                                 known (distinct (concat before (get settings followed-hosts-key)))
                                                 out (followed-redirections entries known after callbacks domains)]
                                             (reset! result {:changed (not= entries out) :gone (left-hosts entries out after)})
                                             (assoc settings "redirections" out followed-hosts-key (vec (sort (distinct after)))))))
            (when (:changed @result)
              (log/info {:id ::redirections-followed :data {:action :modified :subject :app :client client-xid :hosts (vec after)
                                                            :callbacks callbacks}}
                        "App redirect entries follow its hostnames"))
            (when-let [old (seq (:gone @result))]
              (log/warn {:id ::callbacks-left-on-old-names :data {:action :modified :subject :app :client client-xid
                                                                 :old (vec old) :hosts (vec after)}}
                        (str "The App left " (str/join ", " old) "; sign-in callback URLs registered outside Synthigy "
                             "(identity providers, other sites, mobile apps) may still use them")))))))))

(defn hosts-error
  "Last Error for an app's certificates: each failed one, or nil."
  [hosts]
  (some->> (seq (filter #(= "failed" (some-> (:certificate %) name)) hosts))
           (map #(str "certificate for " (:name %) ": " (or (:error %) "failed")))
           (str/join "; ")))

(def default-memory-mb 256)

(def default-cpu-millicores 500)

(defn positive [what v]
  (when (some? v)
    (if (and (integer? v) (pos? v))
      v
      (throw (ex-info (str "The image's " what " must be a positive whole number, got " (pr-str v)) {})))))

(defn limits
  "The App Configuration's cap when set, else the manifest's ask, else the engine's defaults; an ask above the configuration is refused."
  [manifest {:keys [configuration]}]
  (let [ask (manifest-value manifest :resources)
        memory (positive "memoryMB" (manifest-value ask :memoryMB))
        cpu (positive "cpuMillicores" (manifest-value ask :cpuMillicores))
        {conf-memory :memory_limit_mb conf-cpu :cpu_limit_millicores} configuration
        cap-memory (or conf-memory default-memory-mb)
        cap-cpu (or conf-cpu default-cpu-millicores)]
    (when (and memory (> memory cap-memory))
      (throw (ex-info (str "The image asks for " memory " MB of memory; this app may use " cap-memory " MB") {})))
    (when (and cpu (> cpu cap-cpu))
      (throw (ex-info (str "The image asks for " cpu " millicores of CPU; this app may use " cap-cpu) {})))
    {:memoryMB (or conf-memory memory default-memory-mb)
     :cpuMillicores (or conf-cpu cpu default-cpu-millicores)}))

(def variable-name #"^[A-Za-z_][A-Za-z0-9_]*$")

(def max-variables 200)

(def max-variable-bytes (* 64 1024))

(def max-variables-bytes (* 256 1024))

(defn environment
  "An app's `environment`-type App Variables as env; a retired `file` one, a name set twice, a name the engine sets itself or an oversized value refuses the deploy."
  [variables]
  (when-let [retired (seq (keep #(when (= "file" (some-> (:type %) clojure.core/name)) (:name %)) variables))]
    (throw (ex-info (str "File variables are retired (" (str/join ", " retired) "); use environment or sdk") {})))
  (when-let [twice (seq (keep (fn [[n c]] (when (> c 1) n)) (frequencies (keep :name variables))))]
    (throw (ex-info (str "Variable " (str/join ", " twice) " is set more than once on this app") {})))
  (let [vars (into {} (for [{:keys [name value type]} variables
                            :when (and name (= "environment" (some-> type clojure.core/name)))]
                        [name (str value)]))
        size #(alength (.getBytes ^String % "UTF-8"))]
    (when (> (count vars) max-variables)
      (throw (ex-info (str "An App may carry " max-variables " variables, this one has " (count vars)) {})))
    (doseq [[k v] vars]
      (when (or (not (re-matches variable-name k)) (= "PORT" k) (str/starts-with? k "SYNTHIGY_"))
        (throw (ex-info (str "Variable \"" k "\": a name of letters, digits and _, not PORT or SYNTHIGY_*") {})))
      (when (> (size v) max-variable-bytes)
        (throw (ex-info (str "Variable " k " is larger than " (quot max-variable-bytes 1024) " KB") {}))))
    (when (> (reduce + (map (comp size val) vars)) max-variables-bytes)
      (throw (ex-info (str "The App's variables are larger than " (quot max-variables-bytes 1024) " KB together") {})))
    vars))

(defn health-path [manifest]
  (when-let [p (manifest-value manifest :healthCheckPath)]
    (if (and (string? p) (re-matches #"^/[^/#\\\s][^#\\\s]*$|^/$" p))
      p
      (throw (ex-info (str "healthCheckPath " (pr-str p) " must be a path starting with /") {})))))

(defn landing-path
  "Where an App's domain links land: the manifest's landingPath, or / when it has none or a bad one."
  [manifest]
  (let [p (manifest-value manifest :landingPath)]
    (if (and (callback-path? p) (not (re-find #"\\" p))) p "/")))

(defn archive-source
  "A local path the portal can read: the blob itself on local storage, else a spooled copy to delete afterwards."
  [{:keys [file manifest]}]
  (let [file-xid (or (:xid file) (throw (ex-info "The image has no file" {})))
        store files/*storage*
        f (files-http/fields)
        key (or (files-http/storage-key f file-xid)
                (throw (ex-info "The image's file has no stored version" {})))]
    (when-let [want (manifest-value manifest :archiveSha256)]
      (let [have (get (access/with-principal nil (files-http/file-row f file-xid)) (:hash f))]
        (when (not= want have)
          (throw (ex-info (str "The image's file changed after it was published (sha256 " have ", the image names " want ")") {})))))
    (if-let [f (when (satisfies? storage/FileBacked store) (storage/blob-file store key))]
      {:path (.getPath ^java.io.File f)}
      (let [{:keys [file]} (with-open [in (storage/open-blob store key)] (storage/spool! in))]
        {:path (.getPath ^java.io.File file) :spooled file}))))

(defn client-secret!
  "Grant client_credentials if missing and set a fresh secret; answers it in plain text."
  [{:keys [id type]}]
  (when (and id (= "confidential" (name (or type ""))))
    (access/with-principal nil
      (iam/update-client-settings! id update "allowed-grants" (fnil (comp vec distinct conj) []) "client_credentials")
      (let [secret (gen/client-secret)]
        (dataset/stack-entity :iam/app {:id id :secret secret})
        secret))))

(defn relaxed? [client]
  (= "relaxed" (some-> (get-in client [:configuration :sandbox_type]) name)))

(defn deploy-request
  "The portal request for an image on a client; a client that runs something keeps its secret, which the portal carries over, so a failed switch never breaks the running one."
  ([pkg running?] (deploy-request pkg running? nil))
  ([{:keys [xid manifest] client :app} running? secret]
  (let [_ (when (and (relaxed? client) (nested?))
            (throw (ex-info "A relaxed sandbox is refused inside a tenant" {})))
        endpoint (or (not-empty env/iam-root-url)
                     (throw (ex-info "SYNTHIGY_IAM_ROOT_URL is not set, so the app cannot be told where the engine is" {})))
        kind (or (manifest-value manifest :kind) "service")
        names (when (= "service" kind) (hosts client))
        _ (when (and (relaxed? client) (next names))
            (throw (ex-info (str "A tenant answers on one hostname, its own name; this one has " (count names) ": " (str/join ", " names)) {})))
        env (cond-> (assoc (environment (:variables client)) "SYNTHIGY_ENDPOINT" endpoint)
              (:id client) (assoc "SYNTHIGY_CLIENT_ID" (:id client))
              (seq names) (assoc "SYNTHIGY_APP_URL" (app-url (first names))))
        vols (volumes/live (volumes/of-app (:xid client)))
        _ (volumes/assert-ready! vols)
        request (merge {:app (app-key (:xid client))
                        :package xid
                        :kind kind
                        :healthCheckPath (health-path manifest)}
                       (when names {:hosts names})
                       (when (relaxed? client) {:sandbox "relaxed"})
                       (when (seq vols) {:volumes (volumes/request vols)})
                       (limits manifest client))]
    (cond
      secret (assoc request :env (assoc env "SYNTHIGY_CLIENT_SECRET" secret))
      running? (assoc request :env env :inheritEnv ["SYNTHIGY_CLIENT_SECRET"])
      :else (let [secret (client-secret! client)]
              (assoc request :env (cond-> env secret (assoc "SYNTHIGY_CLIENT_SECRET" secret))))))))

(defn portal-apps []
  (:apps (supervisor/call-portal "app.status" {} 30000)))

(defn portal-app
  "What the portal runs for a client: its app.status entry, or nil."
  [client-xid]
  (some #(when (= (app-key client-xid) (:app %)) %) (portal-apps)))

(defn live?
  "Whether a portal app.status entry runs, counting a crashed App the portal is restarting."
  [entry]
  (contains? #{"running" "restarting"} (some-> (:status entry) name)))

(defonce keyed-clients (atom {}))

(defn client-xid-of-key
  "The client behind a portal key (its lowercase xid)."
  [k]
  (when (string? k)
    (or (@keyed-clients k)
        (let [m (into {} (map (juxt (comp app-key :xid) :xid))
                      (access/with-principal nil (dataset/search-entity :iam/app nil {:xid nil})))]
          (reset! keyed-clients m)
          (m k)))))

(defn took-over!
  "Record that a client runs an image: Status running, Last Error the crash or failed certificates; its redirect entries follow its hosts."
  [client-xid image-xid hosts error]
  (write-state! client-xid (merge crash-cleared
                                  {:status :running :running_image {:xid image-xid}
                                   :last_error (or (not-empty error) (hosts-error hosts))}))
  (follow-hosts! client-xid [] (map :name hosts) (:manifest (image image-xid))))

(def keep-images 10)

(defn prune-images!
  "Delete an App's images beyond the newest `keep-images`, never its active image or one a client runs, with their files."
  [app-xid]
  (access/with-principal nil
    (let [{:keys [images active_image oauth_clients]}
          (dataset/get-entity :apps/app {:xid app-xid}
                              {:active_image [{:selections {:xid nil}}]
                               :images [{:selections {:xid nil :uploaded_on nil :file [{:selections {:xid nil}}]}}]
                               :oauth_clients [{:selections {:state [{:selections {:running_image [{:selections {:xid nil}}]}}]}}]})
          kept (into #{(:xid active_image)} (keep #(get-in % [:state :running_image :xid])) oauth_clients)
          doomed (remove #(kept (:xid %)) (drop keep-images (sort-by :uploaded_on #(compare %2 %1) images)))]
      (when (seq doomed)
        (doseq [{:keys [xid file]} doomed]
          (dataset/delete-entity :apps/image {:xid xid})
          (when-let [f (:xid file)]
            (dataset/delete-entity :files/file {(id/key) f})
            (links/delete-of-file! f)))
        (log/info {:id ::pruned :data {:action :deleted :subject :app :app app-xid :images (count doomed)}}
                  "Old App images deleted")))))

(defn mounted
  "What the container of a portal app.status entry mounts, as #{[id path]}; path nil where the portal names ids only."
  [entry]
  (set (for [v (:volumes entry)] (if (map? v) [(:id v) (:path v)] [v nil]))))

(defn remount?
  "Whether a container mounting `now` must restart to mount `wanted`, both #{[id path]}."
  [wanted now]
  (if (some (comp nil? second) now)
    (not= (set (map first wanted)) (set (map first now)))
    (not= wanted now)))

(def volume-wait-ms (* 3 60 1000))

(defn await-volumes
  "The App's volumes once none is pending any more, or as they are when the wait runs out."
  [client-xid]
  (let [until (+ (System/currentTimeMillis) volume-wait-ms)]
    (loop []
      (let [vols (volumes/live (volumes/of-app client-xid))]
        (if (and (some #(= "pending" (volumes/state %)) vols) (< (System/currentTimeMillis) until))
          (do (Thread/sleep 500) (recur))
          vols)))))

(defn prepare-volumes!
  "Create the volume the image's manifest asks for when the client has none, tell the portal the client's volumes and wait until they are ready."
  [{:keys [manifest] client :app}]
  (let [limit (get-in client [:configuration :volume_limit_mb])
        ask (positive "volumeMB" (manifest-value manifest :volumeMB))]
    (when (and ask (empty? (volumes/live (volumes/of-app (:xid client)))))
      (when-let [e (volumes/limit-error limit [{:size_mb ask}])]
        (throw (ex-info e {})))
      (access/with-principal nil
        (dataset/stack-entity :apps/volume {:size_mb ask :app {:xid (:xid client)}})))
    (let [vols (volumes/live (volumes/of-app (:xid client)))]
      (when (seq vols)
        (when-let [e (volumes/limit-error limit vols)]
          (throw (ex-info e {})))
        (volumes/sync! (:xid client) (app-key (:xid client)))
        (await-volumes (:xid client))))))

(defn run-image!
  "Start an image for a client through the portal, beside whatever it runs now; answers :running or :failed."
  [c img]
  (let [client-xid (:xid c)
        asked (try {:entry (portal-app client-xid)} (catch Throwable _ nil))
        live (:entry asked)]
    (if (and (live? live) (= (:xid img) (:package live)))
      (do (took-over! client-xid (:xid img) (:hosts live) (when (= "restarting" (some-> (:status live) name)) (:error live)))
          :running)
      (let [u (unit c img)
            source (atom nil)]
        (write-state! client-xid {:status :starting :last_error nil})
        (try
          (prepare-volumes! u)
          (let [request (deploy-request u (if asked (live? live) (some? (running-image c))))
                archive (reset! source (archive-source u))
                answer (supervisor/call-portal "app.deploy" (assoc request :archive (select-keys archive [:path])) deploy-timeout-ms)]
            (took-over! client-xid (:xid img) (:hosts answer) nil)
            (log/info {:id ::deployed :data {:action :deployed :subject :app :client client-xid
                                             :image (:xid img) :version (:version img)}}
                      "App image running")
            :running)
          (catch Throwable t
            (write-state! client-xid (merge crash-cleared {:status :failed :last_error (or (ex-message t) (str (class t)))}))
            (log/warn {:id ::deploy-failed :data {:action :deploying :subject :app :client client-xid
                                                  :image (:xid img) :version (:version img) :error (ex-message t)}}
                      "App image did not start")
            :failed)
          (finally
            (some-> @source :spooled storage/discard!)))))))

(defn stop-client!
  "Stop what the portal runs for a client and mark it stopped."
  [client-xid]
  (when (try (portal-app client-xid) (catch Throwable _ nil))
    (supervisor/call-portal "app.stop" {:app (app-key client-xid)} deploy-timeout-ms)
    (log/info {:id ::stopped :data {:action :stopped :subject :app :client client-xid}} "App stopped"))
  (when (#{"running" "starting"} (state-status (client client-xid)))
    (write-state! client-xid {:status :stopped})))

(defn deploy-client!
  "Run the client's App's active image, or nothing when the client is switched off or its App has none; answers what happened."
  [client-xid]
  (let [c (client client-xid)
        img (active-image c)]
    (cond
      (nil? c) :skipped
      (or (false? (:active c)) (nil? img)) (do (stop-client! client-xid) :stopped)
      :else (run-image! c img))))

(defn clients-of [app-xid]
  (access/with-principal nil
    (sort-by (juxt :name :xid)
             (:oauth_clients (dataset/get-entity :apps/app {:xid app-xid} {:oauth_clients [{:selections {:xid nil :name nil}}]})))))

(defonce health-window-ms (atom 60000))

(defn stays-up?
  "Whether a client that just started keeps running, with no crash, through the health window."
  [cx]
  (let [until (+ (System/currentTimeMillis) @health-window-ms)]
    (loop []
      (cond
        (= "failed" (state-status (client cx))) false
        (>= (System/currentTimeMillis) until) true
        :else (do (Thread/sleep (min 1000 (max 1 @health-window-ms))) (recur))))))

(defn rollout!
  "Move an App's clients onto its active image one after another, each staying up through the health window before the next, and stop at the first that fails or crashes; `fresh?` retries clients that failed before."
  [app-xid fresh?]
  (let [live (into {} (map (juxt :app identity)) (or (try (portal-apps) (catch Throwable _ nil)) []))]
    (loop [[{cx :xid} & more] (clients-of app-xid)]
      (if-not cx
        (prune-images! app-xid)
        (let [c (client cx)
              img (active-image c)
              entry (live (app-key cx))]
          (cond
            (or (nil? img) (false? (:active c)))
            (recur more)

            (and (live? entry) (= (:xid img) (:package entry)) (= "running" (state-status c)))
            (recur more)

            (and (not fresh?) (= "failed" (state-status c)))
            (log/info {:id ::rollout-halted :data {:action :stopped :subject :app :app app-xid :client cx :image (:xid img)}}
                      "Rollout waits: a client failed on the App's image")

            (and (= :running (run-image! c img)) (or (empty? more) (stays-up? cx)))
            (recur more)

            :else
            (log/warn {:id ::rollout-halted :data {:action :stopped :subject :app :app app-xid :client cx :image (:xid img)}}
                      "Rollout stopped: a client failed on the App's image")))))))

(defn restart-client!
  "Start the image a client runs again, with its current variables and limits and its secret kept, or a new secret when given; answers :running or :failed."
  ([client-xid why] (restart-client! client-xid why nil))
  ([client-xid why secret]
   (let [c (client client-xid)
         img (image (running-image c))]
     (when-not img
       (throw (ex-info "This App runs nothing to restart" {:code "APP_NOT_RUNNING"})))
     (let [source (atom nil)]
       (try
         (let [request (deploy-request (unit c img) true secret)
               archive (reset! source (archive-source (unit c img)))
               answer (supervisor/call-portal "app.deploy"
                                              (assoc request :archive (select-keys archive [:path]) :restart true)
                                              deploy-timeout-ms)]
           (took-over! client-xid (:xid img) (:hosts answer) nil)
           (log/info {:id ::restarted :data {:action :restarted :subject :app :client client-xid :image (:xid img) :why why}}
                     "App restarted")
           :running)
         (catch Throwable t
           (let [msg (or (ex-message t) (str (class t)))
                 still (try (live? (portal-app client-xid)) (catch Throwable _ false))]
             (write-state! client-xid (if still
                                         {:last_error (str "The App still runs as it was: " msg)}
                                         (merge crash-cleared {:status :failed
                                                               :last_error (str "The App did not start: " msg)}))))
           (log/warn {:id ::restart-failed :data {:action :restarting :subject :app :client client-xid :image (:xid img)
                                                  :why why :error (ex-message t)}}
                     "App did not restart")
           :failed)
         (finally
           (some-> @source :spooled storage/discard!)))))))

(defn hard-reset!
  "Stop a client, empty all its volumes and start it again on the image it ran."
  [client-xid]
  (let [c (client client-xid)
        img (or (image (running-image c)) (active-image c))]
    (when-not img
      (throw (ex-info "This App has no image to start" {:code "APP_NOT_RUNNING"})))
    (stop-client! client-xid)
    (doseq [v (volumes/live (volumes/of-app client-xid))]
      (volumes/delete-data! (:xid v)))
    (log/info {:id ::hard-reset :data {:action :deleted :subject :app :client client-xid :image (:xid img)}}
              "App volumes emptied for a hard reset")
    (run-image! (client client-xid) img)))

(def rotation-ms (* 10 60 1000))

(defonce rotations (atom {}))

(defn mark-rotated!
  "Note that a person wrote an App's secret, for the reactor to act on once the write commits."
  [client-xid]
  (swap! rotations assoc client-xid (System/currentTimeMillis)))

(defn take-rotation!
  "True once for an App a person rotated recently."
  [client-xid]
  (let [[old _] (swap-vals! rotations dissoc client-xid)
        at (get old client-xid)]
    (boolean (and at (< (- (System/currentTimeMillis) at) rotation-ms)))))

(defn restart-with-new-secret!
  "Give the App's running image a secret the engine mints and restart it; a person's rotation leaves it a dead one."
  [client-xid]
  (let [c (client client-xid)]
    (when (running-image c)
      (if-let [secret (client-secret! c)]
        (when (= :failed (restart-client! client-xid :secret secret))
          (write-state! client-xid {:last_error "The App still runs with its old secret, which no longer works"}))
        (write-state! client-xid {:last_error "The App is not a confidential client, so it has no secret to restart with"})))))

(declare submit!)

(defn on-secret-change [env]
  (when-let [xid (some-> env :delta :data :record-xid)]
    (submit! (fn [] (when (take-rotation! xid) (restart-with-new-secret! xid))))))

(defonce failed-renames (atom {}))

(defn rename-client!
  "Restart a client under the hostnames its rows name now, for a tenant (its Apps are named after it) and for an App inside a tenant (its env names it); answers the portal's hosts."
  [c img]
  (let [source (atom nil)]
    (try
      (let [request (deploy-request (unit c img) true)
            archive (reset! source (archive-source (unit c img)))
            answer (supervisor/call-portal "app.deploy"
                                           (assoc request :archive (select-keys archive [:path]) :restart true)
                                           deploy-timeout-ms)]
        (log/info {:id ::tenant-renamed :data {:action :restarted :subject :app :client (:xid c) :image (:xid img)
                                               :hosts (mapv :name (:hosts answer))}}
                  "App restarted under its new hostname")
        (:hosts answer))
      (finally
        (some-> @source :spooled storage/discard!)))))

(defn sync-hosts!
  "Give each running service the hostnames its rows name, every App giving names up before any takes one, and keep its client's Last Error on its certificates; a tenant restarts to change its name."
  []
  (when-let [apps (seq (try (portal-apps) (catch Throwable _ nil)))]
    (let [live (for [{:keys [app package status hosts sandbox]} apps
                     :when (= "running" (some-> status name))
                     :let [cx (client-xid-of-key app)
                           c (some-> cx client)
                           img (image package)]
                     :when (and c img (= package (running-image c))
                                (= "service" (or (manifest-value (:manifest img) :kind) "service")))]
                 (let [wanted (try (row-names (apps-domain) (box-host) (:hostnames c))
                                   (catch Throwable t t))]
                   {:app app :c c :img img :hosts hosts :wanted wanted
                    :tenant (or (= "relaxed" (some-> sandbox name)) (nested?))}))
          state (atom (into {} (map (fn [{:keys [app hosts]}] [app {:hosts hosts}])) live))
          call! (fn [app f]
                  (try (swap! state assoc app {:hosts (f)})
                       (catch Throwable t (swap! state assoc-in [app :error] (or (ex-message t) (str (class t)))))))
          send! (fn [app names]
                  (call! app #(:hosts (supervisor/call-portal "app.hosts" {:app app :hosts names} deploy-timeout-ms))))]
      (doseq [{:keys [app hosts wanted tenant]} live
              :when (and (vector? wanted) (not tenant))
              :let [keep (filterv (set wanted) (map :name hosts))]
              :when (< (count keep) (count hosts))]
        (send! app keep))
      (doseq [{:keys [app c img wanted tenant]} (sort-by (comp not :tenant) live)
              :when (and (vector? wanted) (not= (set wanted) (set (map :name (get-in @state [app :hosts])))))]
        (if tenant
          (let [target [(:xid c) (:xid img) (set wanted)]]
            (if-let [e (get @failed-renames target)]
              (swap! state assoc-in [app :error] e)
              (call! app #(try (rename-client! c img)
                               (catch Throwable t
                                 (swap! failed-renames assoc target (or (ex-message t) (str (class t))))
                                 (throw t))))))
          (send! app wanted)))
      (swap! failed-renames select-keys
             (for [{:keys [c img wanted]} live :when (vector? wanted)] [(:xid c) (:xid img) (set wanted)]))
      (doseq [{:keys [c img hosts wanted]} live
              :when (vector? wanted)]
        (follow-hosts! (:xid c) (map :name hosts) wanted (:manifest img)))
      (doseq [{:keys [app c wanted]} live
              :when (= "running" (state-status c))
              :let [{:keys [hosts error]} (@state app)
                    error (cond (instance? Throwable wanted) (or (ex-message wanted) (str (class wanted)))
                                error error
                                :else (hosts-error hosts))]]
        (when (not= error (get-in c [:state :last_error]))
          (write-state! (:xid c) {:last_error error}))))))

(defn delete-orphans!
  "Delete the rows a deleted client leaves behind: hostnames (their names are free again), variables, configuration and App State."
  []
  (access/with-principal nil
    (doseq [[entity field] [[:apps/hostname :app] [:apps/variable :app] [:apps/configuration :app] [:apps/state :client]]
            {xid :xid owner field} (dataset/search-entity entity nil {:xid nil field [{:selections {:xid nil}}]})
            :when (nil? owner)]
      (dataset/delete-entity entity {:xid xid}))))

(defn submit!
  ([f] (submit! executor f))
  ([^ExecutorService ex f]
   (.submit ex ^Runnable
            (fn []
              (try (f)
                   (catch Throwable t
                     (log/error! {:id ::task-failed :msg "App deploy task failed" :data {:action :deploying :subject :app}} t)))))))

(defonce sync-queued (atom false))

(defn queue-sync!
  "Run one hostname sync after whatever is queued; changes arriving meanwhile join it."
  []
  (when (compare-and-set! sync-queued false true)
    (submit! (fn [] (reset! sync-queued false) (sync-hosts!)))))

(defn on-client-change [env]
  (when-let [xid (some-> env :delta :data :record-xid)]
    (submit! #(deploy-client! xid))))

(defn instant [s]
  (when (and (string? s) (not (str/blank? s)))
    (try (java.util.Date/from (java.time.Instant/parse s)) (catch Exception _ nil))))

(defn app-event!
  "Put a portal's report of a crashed, recovered or vanished App, or of its certificates, on its client's App State."
  [{image-xid :package :keys [app status error exitCode oomKilled restarts retryAt hosts] :as params}]
  (when-let [cx (client-xid-of-key app)]
    (let [c (client cx)
          current (and image-xid (= image-xid (running-image c)))
          up (and current (#{"running" "failed"} (state-status c)))
          running (and current (= "running" (state-status c)))]
      (case (some-> status name)
        "restarting" (when up
                       (write-state! cx {:status :failed
                                         :last_error (or (not-empty error) "The App crashed; the portal is restarting it")
                                         :restarts (max 1 (or restarts 1)) :retry_at (instant retryAt)
                                         :exit_code exitCode :oom_killed (boolean oomKilled)}))
        "unknown" (when up
                    (write-state! cx {:status :failed
                                      :last_error (str "The portal cannot reach Podman, so the App's real state is unknown: " error)
                                      :restarts (or (get-in c [:state :restarts]) 0)}))
        "running" (when (and up (get-in c [:state :restarts]))
                    (write-state! cx (merge {:status :running :last_error nil} crash-cleared))
                    (queue-sync!))
        "missing" (when current (submit! #(deploy-client! cx)))
        nil (when (and running (contains? params :hosts))
              (let [e (hosts-error hosts)]
                (when (not= e (get-in c [:state :last_error])) (write-state! cx {:last_error e}))))
        nil)
      (log/info {:id ::app-event :data {:action :modified :subject :app :app cx :app-key app :image image-xid :status status
                                        :exit-code exitCode :oom-killed oomKilled :restarts restarts :error error}}
                "App event from the portal"))))

(defn apply-volumes!
  "Tell the portal an App's volumes, then restart its running image when what it mounts changed."
  [client-xid]
  (volumes/sync! client-xid (app-key client-xid))
  (let [entry (try (portal-app client-xid) (catch Throwable _ nil))]
    (when (and (live? entry) (running-image (client client-xid)))
      (let [vols (await-volumes client-xid)
            wanted (set (map (juxt :id :path) (volumes/request vols)))]
        (when (remount? wanted (mounted entry))
          (restart-client! client-xid :volumes))))))

(defn on-volume-change [env]
  (when-let [xid (some-> env :delta :data :record-xid)]
    (submit! #(when-let [client (get-in (access/with-principal nil
                                          (dataset/get-entity :apps/volume {:xid xid} {:app [{:selections {:xid nil}}]}))
                                        [:app :xid])]
                (apply-volumes! client)))))

(defonce ^java.util.concurrent.ScheduledExecutorService sweeper
  (java.util.concurrent.Executors/newSingleThreadScheduledExecutor))

(def delete-retries-s [10 60 300 1800])

(defn delete-volume-data!
  "Delete a volume's data on the portal, retrying later while the portal refuses it (still mounted, root busy)."
  [xid retries]
  (try
    (volumes/delete-data! xid)
    (log/info {:id ::volume-data-deleted :data {:action :deleted :subject :app :volume xid}} "Volume data deleted")
    (catch Throwable t
      (log/warn {:id ::volume-delete-failed :data {:action :deleting :subject :app :volume xid :error (ex-message t)
                                                   :retry-in-s (first retries)}}
                "Volume data not deleted")
      (when-let [delay-s (first retries)]
        (.schedule sweeper ^Runnable (fn [] (submit! #(delete-volume-data! xid (rest retries))))
                   (long delay-s) java.util.concurrent.TimeUnit/SECONDS)))))

(defn volume-deleted!
  "A volume row a person deleted: restart the App whose container mounts it, as the portal reports, then delete its data."
  [xid]
  (when-let [entry (some #(when (contains? (set (map first (mounted %))) xid) %)
                         (try (portal-apps) (catch Throwable _ nil)))]
    (when-let [cx (client-xid-of-key (:app entry))]
      (when (running-image (client cx))
        (try (restart-client! cx :volumes)
             (catch Throwable t
               (log/warn {:id ::volume-restart-failed :data {:action :deleting :subject :volume :volume xid :client cx :error (ex-message t)}}
                         "The App mounting a deleted volume did not restart; its data is deleted anyway"))))))
  (delete-volume-data! xid delete-retries-s))

(defonce sweep-task (atom nil))

(defonce active-images (atom {}))

(defn reconcile-now!
  "Make the portal run each switched-on client of an App on the App's active image, and nothing else; an App seen for the first time since start, or whose active image changed, rolls out afresh."
  []
  (when-let [apps (try (or (portal-apps) [])
                       (catch Throwable t
                         (log/warn {:id ::reconcile-skipped :data {:action :stopped :subject :app :error (ex-message t)}}
                                   "Apps not reconciled: the portal did not list them")
                         nil))]
    (let [clients (access/with-principal nil
                    (dataset/search-entity :iam/app nil {:xid nil :active nil
                                                         :app [{:selections {:xid nil :active_image [{:selections {:xid nil}}]}}]}))
          wanted (into {} (for [c clients
                                :when (and (get-in c [:app :active_image :xid]) (not= false (:active c)))]
                            [(app-key (:xid c)) c]))
          now (into {} (for [c clients :let [a (get-in c [:app :xid])] :when a] [a (get-in c [:app :active_image :xid])]))
          [before _] (swap-vals! active-images merge now)]
      (doseq [{:keys [app package]} apps :when (not (contains? wanted app))]
        (supervisor/call-portal "app.stop" {:app app} deploy-timeout-ms)
        (when-let [cx (client-xid-of-key app)]
          (write-state! cx {:status :stopped}))
        (log/info {:id ::stopped :data {:action :stopped :subject :app :app app :image package}}
                  "App with nothing to run stopped"))
      (doseq [[app-xid img] now :when img]
        (rollout! app-xid (or (not (contains? before app-xid)) (not= img (before app-xid))))))
    (sync-hosts!)
    (volumes/release-orphans!)
    (volumes/sweep!)))

(defn reconcile!
  "Run reconcile-now! on the deploy thread."
  []
  (submit! reconcile-now!))

(defonce reconcile-queued (atom false))

(defn queue-reconcile!
  "Run one reconcile after whatever is queued; changes arriving meanwhile join it."
  []
  (when (compare-and-set! reconcile-queued false true)
    (submit! (fn [] (reset! reconcile-queued false) (reconcile-now!)))))

(defn on-apps-change
  "Reconcile after an App's active image or a client's App changed; setting an active image, the same one too, rolls it out afresh."
  [env]
  (when (= (str (id/relation :apps/app->active-image)) (:element env))
    (when-let [a (get-in env [:delta :data :from-xid])]
      (swap! active-images dissoc a)))
  (queue-reconcile!))

(defn on-app-event
  "The portal's app.event: volume reports at once, the App State on the events thread."
  [params]
  (when (seq (:volumes params))
    (volumes/report! (:volumes params)))
  (submit! events #(app-event! params))
  nil)

(defn start! []
  (reset! active-images {})
  (supervisor/register-method! "app.event" on-app-event)
  (delta/subscribe! ::apps
                    {:relation-xids #{(str (id/relation :apps/app->active-image)) (str (id/relation :apps/client->app))}}
                    on-apps-change
                    (fn [_] (queue-reconcile!)))
  (delta/subscribe! ::clients
                    {:entity-xids #{(str (id/entity :iam/app))}
                     :attribute-xids #{(str (id/data :apps.client/active))}
                     :ops #{:update}}
                    on-client-change)
  (delta/subscribe! ::secrets
                    {:entity-xids #{(str (id/entity :iam/app))}
                     :attribute-xids #{(str (id/data :apps.client/secret))}
                     :ops #{:update}}
                    on-secret-change)
  (delta/subscribe! ::client-deletes
                    {:entity-xids #{(str (id/entity :iam/app))} :ops #{:delete}}
                    (fn [env] (when-let [xid (some-> env :delta :data :record-xid)]
                                (submit! #(do (when (some (fn [{:keys [app]}] (= (app-key xid) app))
                                                          (try (portal-apps) (catch Throwable _ nil)))
                                                (supervisor/call-portal "app.stop" {:app (app-key xid)} deploy-timeout-ms))
                                              (swap! keyed-clients dissoc (app-key xid))
                                              (delete-orphans!)
                                              (volumes/release-orphans!))))))
  (delta/subscribe! ::volumes
                    {:entity-xids #{(str (id/entity :apps/volume))}
                     :attribute-xids #{(str (id/data :apps.volume/size-mb)) (str (id/data :apps.volume/mount-path))}
                     :ops #{:insert :update}}
                    on-volume-change)
  (delta/subscribe! ::volume-deletes
                    {:entity-xids #{(str (id/entity :apps/volume))} :ops #{:delete}}
                    (fn [env] (when-let [xid (some-> env :delta :data :record-xid)]
                                (submit! #(volume-deleted! xid)))))
  (reset! sweep-task (.scheduleAtFixedRate sweeper ^Runnable (fn [] (submit! volumes/sweep!)) 1 1 java.util.concurrent.TimeUnit/HOURS))
  (delta/subscribe! ::hostnames
                    {:entity-xids #{(str (id/entity :apps/hostname))}
                     :relation-xids #{(str (id/relation :apps/app->hostnames))}}
                    (fn [_] (queue-sync!))
                    (fn [_] (queue-sync!)))
  (when (log/portal?)
    (reconcile!)))

(defn stop! []
  (supervisor/unregister-method! "app.event")
  (some-> @sweep-task (.cancel false))
  (reset! sweep-task nil)
  (doseq [k [::apps ::clients ::secrets ::client-deletes ::hostnames ::volumes ::volume-deletes]]
    (delta/unsubscribe! k)))
