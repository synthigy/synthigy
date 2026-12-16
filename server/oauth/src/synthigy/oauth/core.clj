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

(ns synthigy.oauth.core
  (:require
   [buddy.hashers :as hashers]
   [clojure.core.cache :as cache]
   [clojure.edn :as edn]
   [clojure.java.io :as io]
   [synthigy.json :as json]
   clojure.pprint
   [clojure.spec.alpha :as s]
   [clojure.string :as str]
   [synthigy.transit :as transit]
   [synthigy.log :as log]
   [clojure.walk :refer [keywordize-keys]]
   [hiccup2.core :as hiccup]
   [nano-id.core :as nano-id]
   [ring.util.codec :as codec]
   [synthigy.dataset :as dataset]
   [synthigy.dataset.core :as core]
   [synthigy.dataset.delta :as delta]
   [synthigy.dataset.encryption :as dataset-encryption]
   [synthigy.dataset.id :as id]
   [synthigy.env :as env]
   [synthigy.iam :as iam]
   [synthigy.iam.access :as access]
   [synthigy.iam.context :as iam.context]
   [synthigy.iam.connector :as connector]
   [synthigy.iam.encryption :as encryption]
   [synthigy.oauth.page.custom :as custom]
   [synthigy.oauth.page.error :as error-page]
   [synthigy.util :as util])
  (:import
   [java.util Base64]))

(defn pprint [data] (with-out-str (clojure.pprint/pprint data)))

(defonce ^:dynamic *domain* nil)

(def ^:private client-cache-ttl-ms (* 30 1000))

(defonce ^:private client-cache
  (atom (cache/ttl-cache-factory {} :ttl client-cache-ttl-ms)))

(defonce browser-origins (atom nil))

(defn evict-clients!
  "Drop every cached client — delta invalidation and lifecycle stop."
  []
  (reset! client-cache (cache/ttl-cache-factory {} :ttl client-cache-ttl-ms))
  (reset! browser-origins nil)
  nil)

(defn domain+
  ([] (domain+ ""))
  ([path]
   (str (or env/iam-root-url *domain*) path)))

;; Rides the dataset DEK — fails closed when sealed; never add a node-local fallback.
(defn encrypt
  [data]
  (json/write-str (dataset-encryption/encrypt-data (json/write-str data))))

(defn decrypt [encrypted-data]
  (try
    (json/read-str (dataset-encryption/decrypt-data (json/read-str encrypted-data)))
    (catch Throwable _ nil)))

; (comment
;   (time
;    (decrypt
;     (encrypt
;      {:device-code 100
;       :user-code 200
;       :ip "a"
;       :user-agent "jfioq"}))))
;
(let [alphabet "ACDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"]
  (def gen-session-id (nano-id/custom alphabet 30)))

(defn short-id
  "First 6 chars of an opaque id for log correlation; nil for nil/blank."
  [s]
  (when (and (string? s) (pos? (count s)))
    (subs s 0 (min 6 (count s)))))

;; SECONDS — never util/hours|days (milliseconds): that was the ~83-day-token bug.
(let [default (* 60 15)]
  (defn access-token-expiry
    [{{{expiry "access"} "token-expiry"} :settings}]
    (or expiry default)))

(let [default (* 60 60 24)]
  (defn refresh-token-expiry
    [{{{expiry "refresh"} "token-expiry"} :settings}]
    (long (or expiry default))))

(defn expired?
  [token]
  (try
    (let [{:keys [exp]} (encryption/unsign-data token)]
      (if (some? exp)
        (< (* 1000 exp) (System/currentTimeMillis))
        true))
    (catch clojure.lang.ExceptionInfo ex
      (let [{:keys [cause]} (ex-data ex)]
        (if (= cause :exp)
          true
          (throw ex))))))

(defn expires-at
  [token]
  (try
    (let [{:keys [exp]} (encryption/unsign-data token)]
      (java.util.Date. (* 1000 exp)))
    (catch clojure.lang.ExceptionInfo ex
      (let [{:keys [cause]} (ex-data ex)]
        (if (= cause :exp)
          (java.util.Date. 0)
          (throw ex))))))

(def not-revoked
  "Match token rows where revoked is explicitly false OR NULL (default state)."
  {:_or [{:revoked {:_eq false}} {:revoked {:_is_null true}}]})

(def ^:private no-audience
  "json object keys can't be nil — nil audience is keyed as empty string."
  "")

(defn audience-key [audience] (or audience no-audience))

(def oidc-audience
  "Universal identity audience every client gets without an :apis link; carries no capability scopes."
  "https://synthigy.com/id")

(def platform-audience
  "Audience a bearer token must carry to be answered; must equal `synthigy.engine/platform-audience`."
  "https://synthigy.com")

(defn session-row
  [session selections]
  (when session
    (dataset/get-entity (id/entity :oauth/session) {:id session} selections)))

(defn session-sid
  "Public id of `session` for token `sid` claims; the session id is the cookie and stays in the engine."
  [session]
  (get (session-row session {(id/key) nil}) (id/key)))

(defonce sid-sessions
  (atom (cache/lru-cache-factory {} :threshold 4096)))

(defn sid-session
  "Session id behind a token's public `sid`, or nil."
  [sid]
  (when (some? sid)
    (or (cache/lookup @sid-sessions sid)
        (when-let [session (:id (dataset/get-entity (id/entity :oauth/session) {(id/key) sid} {:id nil}))]
          (swap! sid-sessions cache/miss sid session)
          session))))

(defonce acting-sessions
  (atom (cache/lru-cache-factory {} :threshold 4096)))

(defn acting-session
  "{:id :active :user :client} behind a public `sid`, cached until the session row changes; nil when unknown."
  [sid]
  (when (some? sid)
    (let [hit (cache/lookup @acting-sessions sid ::miss)]
      (if (not= ::miss hit)
        hit
        (let [row (dataset/get-entity (id/entity :oauth/session) {(id/key) sid}
                                      {:id nil
                                       :active nil
                                       :user [{:selections {(id/key) nil}}]
                                       :client [{:selections {:id nil}}]})
              acting (when row
                       {:id (:id row)
                        :active (boolean (:active row))
                        :user (get-in row [:user (id/key)])
                        :client (get-in row [:client :id])})]
          (when acting (swap! acting-sessions cache/miss sid acting))
          acting)))))

(defn forget-acting-session!
  [sid]
  (when sid (swap! acting-sessions cache/evict sid))
  nil)

(defn session-context
  [session]
  (:context (session-row session {:context nil})))

(defn session-exists?
  "Whether a row for `session` is present at all; stamps upsert, so guard them."
  [session]
  (some? (session-row session {:id nil})))

(defn decode-stored-request
  "Rehydrate an authorization request stored in a `data` json column."
  [m]
  (when m
    (-> (into {} (map (fn [[k v]] [(keyword k) v])) m)
        (update :scope #(some-> % not-empty set))
        (update :response_type #(some-> % not-empty set)))))

(defn update-session-context!
  "Read-modify-write of the session's context json."
  [session f & args]
  (when (and session (session-exists? session))
    (dataset/stack-entity
     (id/entity :oauth/session)
     {:id session :context (apply f (session-context session) args)})
    nil))

(defmulti sign-token (fn [_ token-key _] token-key))

(defmethod sign-token :default
  [session token-key data]
  (log/error {:id ::sign-token-no-method
              :data {:session (short-id session) :token-key token-key}}
             "Couldn't sign token (no method)")
  data)

(defn get-session-client [session]
  (:client
   (session-row session
                {:client [{:selections {(id/key) nil :id nil :name nil :type nil
                                        :secret nil :active nil :settings nil}}]})))

(defn resolve-resource-owner
  "Full resource-owner (person_info, roles/groups as xid sets) for any identifier."
  [identifier]
  (when-let [xid (:xid (iam.context/get-user-context identifier))]
    (some-> (iam.context/get-user-details {:xid xid})
            (update :roles  #(set (keys %)))
            (update :groups #(set (keys %))))))

(defn get-resource-owner
  "Resolve a resource-owner by any identifier (id/xid/username) through IAM."
  [identifier]
  (resolve-resource-owner identifier))

(comment
  (def identifier "rgersak"))

(defn get-session-resource-owner [session]
  (when-let [user-id (-> (session-row session {:user [{:selections {(id/key) nil}}]})
                         :user
                         (get (id/key)))]
    (get-resource-owner user-id)))

(defn live-session-owner
  "Resource owner of `session` while it is active; nil once killed."
  [session]
  (when (:active (session-row session {:active nil}))
    (get-session-resource-owner session)))

(defmulti process-scope (fn [_ _ scope] scope))

(defmethod process-scope :default
  [{:keys [roles api-scopes]} tokens scope]
  (let [user-scopes (access/roles-scopes roles)]
    (if (and (contains? user-scopes scope)
             (or (nil? api-scopes) (contains? api-scopes scope)))
      (update-in tokens [:access_token :scope] (fnil conj []) scope)
      tokens)))

(defmethod process-scope "offline_access"
  [_ tokens scope]
  (update-in tokens [:access_token :scope] (fnil conj []) scope))

(defmulti claims-for
  "Scope descriptor {:claims :resolve}; nil :resolve reads person_info."
  identity)

(defmethod claims-for :default [_] nil)

(defmacro defscope
  "Define an OIDC scope: generates its claims-for and process-scope methods."
  [scope-name claims & {:keys [resolve description token] :or {token :id_token}}]
  (let [scope-str (name scope-name)
        tokens (if (coll? token) token #{token})
        claims-vec (vec (map keyword claims))]
    `(do
       (defmethod claims-for ~scope-str [~'_]
         (hash-map :claims ~claims-vec
                   :token ~tokens
                   ~@(when resolve [:resolve resolve])
                   ~@(when description [:description description])))

       (defmethod process-scope ~scope-str [~'ctx ~'tokens ~'_]
         (let [~'claims (resolve-scope-claims ~scope-str (:session ~'ctx))]
           (-> ~'tokens
               ~@(for [t tokens]
                   `(update ~t merge ~'claims))
               (update-in [:access_token :scope] (fnil conj []) ~scope-str)))))))

(def ^:private public-profile-claims
  "Claims that moved to user-public-profile in OAuth 0.1.8, as claim → attribute key."
  {:name               :name
   :given_name         :given_name
   :family_name        :family_name
   :nickname           :nickname
   :preferred_username :preferred_username
   :profile            :profile
   :picture            :picture
   :website            :website
   :zoneinfo           :zone_info})

(defn user-claims
  "A user's OIDC claims; public-profile wins over person-info."
  [{:keys [person_info public_profile]}]
  (merge person_info
         (reduce-kv (fn [m claim k]
                      (if-some [v (get public_profile k)]
                        (assoc m claim v)
                        m))
                    {}
                    public-profile-claims)))

(defn resolve-scope-claims
  "Resolve claims for a scope via its :resolve fn or the user-claims lookup."
  [scope session]
  (when-let [{:keys [claims resolve]} (claims-for scope)]
    (if resolve
      (resolve session)
      (select-keys (user-claims (get-session-resource-owner session))
                   claims))))

(defn all-supported-scopes []
  (vec (remove #{:default} (keys (methods claims-for)))))

(defn all-supported-claims []
  (into #{}
        (mapcat (comp :claims claims-for)
                (all-supported-scopes))))

(defn scope-info-for-consent
  "Scope info for the consent UI."
  [requested-scopes]
  (for [scope requested-scopes
        :let [{:keys [claims description]} (claims-for scope)]
        :when claims]
    {:scope scope
     :description (or description scope)
     :claims claims}))

(defn token-error [code & description]
  {:status 400
   :headers {"Content-Type" "application/json;charset=UTF-8"
             "Pragma" "no-cache"
             "Cache-Control" "no-store"}
   :body (json/write-str
          {:error code
           :error_description (str/join "\n" description)})})

(defn get-base-uri
  "Returns the base URI without query parameters from the given URL; nil when malformed."
  [url]
  (when (not-empty url)
    (try
      (let [uri (java.net.URI. url)]
        (str (java.net.URI. (.getScheme uri) (.getAuthority uri) (.getPath uri) nil nil)))
      (catch java.net.URISyntaxException _ nil))))

(defn localhost-redirect?
  "Returns true if the URI is a loopback redirect (localhost or 127.0.0.1)."
  [url]
  (when (not-empty url)
    (try
      (let [uri (java.net.URI. url)
            host (.getHost uri)]
        (or (= host "localhost") (= host "127.0.0.1")))
      (catch Exception _ false))))

(defn strip-port
  "scheme://host/path with the port dropped; nil on a blank/malformed URI."
  [uri]
  (when (not-empty uri)
    (try
      (let [u (java.net.URI. uri)]
        (str (java.net.URI. (.getScheme u) nil (.getHost u) -1 (.getPath u) nil nil)))
      (catch Exception _ nil))))

(defn port-free?
  "Whether a URI names no port, the RFC 8252 §7.3 form of a loopback registration."
  [uri]
  (try (= -1 (.getPort (java.net.URI. uri)))
       (catch Exception _ false)))

(defn local-engine?
  "True when the engine runs on loopback: its root URL, else the bound request origin; unknown counts as local."
  []
  (let [origin (or (not-empty (str env/iam-root-url)) *domain*)]
    (or (nil? origin) (boolean (localhost-redirect? origin)))))

(defn port-free-registrations
  "Registrations whose loopback port is exempt: all of a native client's, a web client's port-less ones on a local engine."
  [redirections native?]
  (cond
    native?         redirections
    (local-engine?) (filter port-free? redirections)))

(defn loopback-redirect-matches?
  "RFC 8252 §7.3: loopback redirect_uri matches a port-exempt registration on scheme+host+path."
  [redirect-uri redirections native?]
  (when (localhost-redirect? redirect-uri)
    (when-let [target (strip-port redirect-uri)]
      (boolean (some #(= target (strip-port %)) (port-free-registrations redirections native?))))))

(defn redirect-allowed?
  "Exact match against registered redirections, or a loopback match ignoring the port where RFC 8252 allows it."
  [uri redirections native?]
  (boolean (or (some #{uri} redirections)
               (loopback-redirect-matches? uri redirections native?))))

(defn uri-origin
  "scheme://host[:port] of a URI, or nil."
  [uri]
  (when (not-empty uri)
    (try
      (let [u (java.net.URI. uri)]
        (when (and (.getScheme u) (.getHost u))
          (str (.getScheme u) "://" (.getHost u) (when (pos? (.getPort u)) (str ":" (.getPort u))))))
      (catch Exception _ nil))))

(def native-app-origins
  "Tauri webview origins (macOS/Linux, Windows) — no web page can claim them."
  ["tauri://localhost" "http://tauri.localhost"])

(defn native-client?
  "OIDC Registration application_type native: its redirects return to the app itself and are never browser origins."
  [client]
  (= "native" (get-in client [:settings "application-type"])))

(defn load-browser-origins
  []
  (let [redirects (->> (dataset/search-entity :iam/app {} {:active nil :settings nil})
                       (filter :active)
                       (remove native-client?)
                       (mapcat #(get-in % [:settings "redirections"])))]
    {:exact (into #{} (keep uri-origin) (concat redirects native-app-origins env/allowed-origins [env/iam-root-url (domain+)]))
     :loopback (into #{} (comp (filter localhost-redirect?) (filter port-free?) (keep strip-port) (keep uri-origin)) redirects)
     :loaded-at (System/currentTimeMillis)}))

(defn origin-allowed?
  "True for an origin of an active client's redirect URI (any port for a port-less loopback one on a local engine) or SYNTHIGY_SERVER_ALLOWED_ORIGINS."
  [origin]
  (let [{:keys [exact loopback loaded-at]} @browser-origins
        {:keys [exact loopback]} (if (and loaded-at (< (- (System/currentTimeMillis) loaded-at) client-cache-ttl-ms))
                                   {:exact exact :loopback loopback}
                                   (reset! browser-origins (load-browser-origins)))]
    (boolean
     (or (contains? exact origin)
         (and (localhost-redirect? origin)
              (local-engine?)
              (contains? loopback (some-> (strip-port origin) uri-origin)))))))

(defn validate-resource-owner
  "Verify resource-owner credentials via the connector chain; nil on deny."
  [username password]
  (connector/authenticate {:username username :password password}))

(defn client-info
  "Client IP + user-agent, for recording where a session was minted from."
  [request]
  {:ip (:remote-addr request)
   :agent (not-empty (get-in request [:headers "user-agent"]))})

(defn create-session!
  "DB-first session create: one row write carrying relations + context."
  [session {:keys [client user flow code authorized-at amr acr audience scope ip agent]}]
  (let [client-id (if (map? client) (id/extract client) client)
        user-id (when user (id/extract user))]
    (dataset/stack-entity
     (id/entity :oauth/session)
     (cond-> {:id session
              :active true
              :started (java.util.Date.)
              :context (cond-> {"flow" flow}
                         code (assoc "code" code)
                         amr (assoc "amr" (vec amr))
                         acr (assoc "acr" acr)
                         ip (assoc "ip" ip)
                         agent (assoc "agent" agent)
                         (seq scope) (assoc "scopes" {(audience-key audience) (vec scope)}))}
       authorized-at (assoc :authorized_at authorized-at)
       client-id (assoc :client {(id/key) client-id})
       user-id (assoc :user {(id/key) user-id})))
    nil))

(defn set-session-audience-scope
  ([session scope] (set-session-audience-scope session nil scope))
  ([session audience scope]
   (update-session-context! session assoc-in ["scopes" (audience-key audience)] (vec scope))))

(defn get-session-audience-scope
  ([session] (get-session-audience-scope session nil))
  ([session audience]
   (some-> (session-context session)
           (get-in ["scopes" (audience-key audience)])
           set
           not-empty)))

(defn clients-match?
  "Validate client credentials against the session's client."
  [session {:keys [client_id client_secret]}]
  (let [{known-id :id
         known-secret :secret} (get-session-client session)]
    (cond
      (not= client_id known-id)
      false

      (nil? known-secret)
      true

      (nil? client_secret)
      false

      :else
      (hashers/check client_secret known-secret))))

(def clients-doesnt-match? (complement clients-match?))

(defn get-client
  "Resolve an OAuth client by client_id through the TTL cache."
  [id]
  (when id
    (let [c @client-cache]
      (if (cache/has? c id)
        (do (swap! client-cache cache/hit id)
            (cache/lookup c id))
        (when-some [client (iam/get-client id)]
          (swap! client-cache assoc id client)
          client)))))

(defn inactive-client
  "`id` when that client exists and is deactivated, else nil."
  [id]
  (when (false? (:active (get-client id))) id))

(defn get-client-login-url
  "Client login URL: its bundle, else the default bundle, else built-in; a non-bundle-name setting throws."
  [client]
  (let [page (not-empty (get-in client [:settings "login-page"]))
        client-name (:name client)]
    (cond
      (and page (not (custom/valid-name? page)))
      (throw
       (ex-info
        (str "Client '" client-name "' has invalid login-page setting. "
             "It must name a login page bundle.")
        {:type "invalid_login_page"
         :client-name client-name
         :invalid-value page}))

      (and page (custom/active? page)) (custom/page-url page)
      (custom/active? custom/default-name) (custom/page-url custom/default-name)
      :else "/oauth/login")))

(defn login-hint
  "An OIDC login_hint as the login pages use it: trimmed, at most 256 characters, nil when blank."
  [s]
  (when-let [h (some-> s str str/trim not-empty)]
    (subs h 0 (min 256 (count h)))))

(defn get-session
  "Legacy session map from the row; keys are absent (not nil) when unset."
  [id]
  (when id
    (when-let [row (session-row id
                                {:id nil :active nil :authorized_at nil :context nil
                                 :last_seen nil
                                 :user [{:selections {(id/key) nil :name nil} :args {:_join :left}}]
                                 :client [{:selections {(id/key) nil} :args {:_join :left}}]})]
      (let [{amr "amr" acr "acr" flow "flow" code "code" scopes "scopes"} (:context row)]
        (cond-> {:active (:active row)}
          (:authorized_at row) (assoc :authorized-at (:authorized_at row))
          (:last_seen row) (assoc :last-seen (:last_seen row))
          (:client row) (assoc :client (get-in row [:client (id/key)]))
          (:user row) (assoc :resource-owner (get-in row [:user (id/key)])
                             :resource-owner/name (get-in row [:user :name]))
          flow (assoc :flow flow)
          code (assoc :code code)
          amr (assoc :amr (vec amr))
          acr (assoc :acr acr)
          scopes (assoc :scopes scopes))))))

(defn remove-session
  "Hard-delete a session row; authenticated sessions go through kill-session."
  [id]
  (when id
    (dataset/delete-entity (id/entity :oauth/session) {:id id})
    nil))

(defn get-redirection-uris [session]
  (let [{{:strs [redirections]} :settings} (get-session-client session)]
    redirections))

(def request-errors
  (reduce-kv
   (fn [r k v]
     (assoc r k (str/join "\n" v)))
   nil
   {"invalid_request"
    ["The request is missing a required parameter, includes an"
     "invalid parameter value, includes a parameter more than"
     "once, or is otherwise malformed."]
     ;;
    "unauthorized_client"
    ["The client is not authorized to request an authorization"
     "code using this method."]
     ;;
    "access_denied"
    ["The resource owner or authorization server denied the"
     "request."]
     ;;
    "unsupported_response_type"
    ["The authorization server does not support obtaining an"
     "authorization code using this method."]
     ;;
    "invalid_scope"
    ["The requested scope is invalid, unknown, or malformed."]
     ;;
    "server_error"
    ["The authorization server encountered an unexpected"
     "condition that prevented it from fulfilling the request."]
     ;;
    "temporarily_unavailable"
    ["The authorization server is currently unable to handle"
     "the request due to a temporary overloading or maintenance"
     "of the server."]}))

(defn render-error-page
  "Render the OAuth error page directly (400) when redirecting would be unsafe."
  ([error-type] (render-error-page error-type nil))
  ([error-type context]
   (error-page/render-error-page error-type context)))

(defn handle-request-error
  "Handle OAuth authorization errors per RFC 6749."
  [{t :type
    session :session
    request :request
    description :description
    :as error-data}]
  (let [{:keys [state redirect_uri]} (or
                                      request
                                      (:request (get-session session)))
        base-redirect-uri (get-base-uri redirect_uri)
        context (select-keys error-data [:client-name :invalid-value :redirect-uri])]
    (when session (remove-session session))
    (case t
      ;; RFC 6749 §4.1.2.1: invalid/missing redirect_uri MUST NOT redirect — render error page
      ("no_redirections"
       "missing_redirect"
       "redirect_mismatch"
       "redirect_missmatch"
       "missing_response_type"
       "client_not_registered"
       "corrupt_session"
       "unsupported_grant_type"
       "invalid_login_page")
      (render-error-page t context)

      {:status 302
       :headers {"Location" (str base-redirect-uri "?"
                                 (codec/form-encode
                                  (cond->
                                   {:error t
                                    :iss (domain+)}
                                    description (assoc :error_description description)
                                    state (assoc :state state))))
                 "Cache-Control" "no-cache"}})))

(def form-post-script "document.forms[0].submit();")

(def form-post-csp
  (str "default-src 'none'; base-uri 'none'; script-src 'sha256-"
       (.encodeToString (Base64/getEncoder)
                        (.digest (java.security.MessageDigest/getInstance "SHA-256")
                                 (.getBytes ^String form-post-script "UTF-8")))
       "'"))

(defn form-post-page
  [redirect-uri params]
  (str "<!DOCTYPE html>\n"
       (hiccup/html
        [:html
         [:head [:meta {:charset "utf-8"}] [:title "Submitting Authorization"]]
         [:body
          [:form {:method "post" :action redirect-uri}
           (for [[k v] params]
             [:input {:type "hidden" :name (name k) :value (str v)}])
           [:noscript
            [:p "JavaScript is required. Please click the button below."]
            [:button {:type "submit"} "Continue"]]] ; tyrell-ignore: <noscript> fallback, the CSP allows no scripts
          [:script (hiccup/raw form-post-script)]]])))

(defn authorization-response
  "Answer an authorization request in its response_mode: query, fragment or form_post."
  ([redirect-uri params response-mode]
   (authorization-response redirect-uri params response-mode nil))
  ([redirect-uri params response-mode cookies]
   (cond-> (case response-mode
             "form_post"
             {:status 200
              :headers {"Content-Type" "text/html;charset=UTF-8"
                        "Content-Security-Policy" form-post-csp
                        "Cache-Control" "no-cache, no-store"
                        "Pragma" "no-cache"}
              :body (form-post-page redirect-uri params)}

             "fragment"
             {:status 302
              :headers {"Location" (str redirect-uri "#" (codec/form-encode params))
                        "Cache-Control" "no-cache"}}

             {:status 302
              :headers {"Location" (str redirect-uri "?" (codec/form-encode params))
                        "Cache-Control" "no-cache"}})
     cookies (assoc :cookies cookies))))

(def session-touch-ms
  "How stale `last_seen` may get before a request re-stamps it."
  ;; ponytail: sized off session-idle-ttl — 5m is ~288x the resolution a
  ;; 24h idle window needs; widen it with the TTL, don't tune it by feel
  (util/minutes 5))

(defonce ^:private session-touch-cache
  (atom (cache/ttl-cache-factory {} :ttl session-touch-ms)))

(defn touch-session!
  "Record activity on `session`; throttled, so most calls do no IO at all."
  [session]
  (when (and session (not (cache/has? @session-touch-cache session)))
    ;; record BEFORE the write — a replayed dead cookie costs one existence check per window
    (swap! session-touch-cache cache/miss session true)
    (when (session-exists? session)
      (dataset/stack-entity (id/entity :oauth/session)
                            {:id session :last_seen (java.util.Date.)})
      true)))

(defn set-session-authorized-at
  [session timestamp]
  (when (session-exists? session)
    (dataset/stack-entity (id/entity :oauth/session)
                          {:id session :authorized_at timestamp}))
  nil)

(defn get-session-authorized-at
  [session]
  (:authorized_at (session-row session {:authorized_at nil})))


(def ^:const acr-levels
  "Standard ACR levels; higher = stronger authentication."
  {"0" {:level 0 :name "No assurance" :methods #{}}
   "1" {:level 1 :name "Password-based" :methods #{"pwd"}}
   "2" {:level 2 :name "Multi-factor" :methods #{"pwd" "otp" "sms" "hwk" "bio"}}
   "urn:mace:incommon:iap:bronze" {:level 1 :name "Bronze" :methods #{"pwd"}}
   "urn:mace:incommon:iap:silver" {:level 2 :name "Silver" :methods #{"pwd" "otp"}}
   "urn:mace:incommon:iap:gold"   {:level 3 :name "Gold" :methods #{"pwd" "hwk"}}})

(defn set-session-amr
  [session amr]
  (update-session-context! session assoc "amr" (vec amr)))

(defn get-session-amr
  [session]
  (or (some-> (session-context session) (get "amr") vec) ["pwd"]))

(defn set-session-acr
  [session acr]
  (update-session-context! session assoc "acr" acr))

(defn get-session-acr
  [session]
  (or (get (session-context session) "acr") "1"))

(defn derive-acr-from-amr
  "Derive ACR level from AMR methods."
  [amr]
  (let [methods (set amr)]
    (cond
      (and (contains? methods "pwd")
           (some methods #{"otp" "sms" "hwk" "bio" "mfa"}))
      "2"

      (contains? methods "hwk")
      "2"

      (contains? methods "bio")
      "2"

      (contains? methods "pwd")
      "1"

      :else
      "0")))

(defmulti session-kill-hook (fn [priority _] priority))

(defn kill-session
  [session]
  (when-let [session-data (get-session session)]
    (let [resource-owner (get-session-resource-owner session)
          {client-id :id} (get-session-client session)]
      (dataset/stack-entity (id/entity :oauth/session)
                            {:id session :active false :finished (java.util.Date.)})
      (forget-acting-session! (session-sid session))
      (doseq [p (sort (keys (methods session-kill-hook)))]
        (session-kill-hook p session))
      (log/info {:id ::session-killed
                 :user-xid (:xid resource-owner)
                 :data {:action :killed
                        :subject :session
                        :session (short-id session)
                        :client client-id
                        :flow (:flow session-data)}}
                "OAuth session killed")
      (iam/publish
       :oauth.session/killed
       {:session session
        :data session-data}))))

(defn active-sessions
  "Ids of all active session rows."
  []
  (map :id (dataset/search-entity (id/entity :oauth/session)
                                  {:active {:_eq true}}
                                  {:id nil})))

(defn kill-sessions
  []
  (doseq [session (active-sessions)]
    (kill-session session)))

(s/def ::authorization-code-grant #{"authorization_code"})
(s/def ::password-grant #{"password"})
(s/def ::implict-grant #{"implicit"})
(s/def ::refresh-token-grant #{"refresh_token"})
(s/def ::client-credentials-grant #{"client_credentials"})

(s/def ::grant_type
  (s/or
   :authorization-code ::authorization-code-grant
   :password ::password-grant
   :refresh-token ::refresh-token-grant
   :implicit ::implict-grant))

(defn json-error
  [status & description]
  (let [_status (if (number? status) status 400)
        [code & description] (if (number? status)
                               description
                               (concat [status] description))]
    {:status _status
     :headers {"Content-Type" "application/json;charset=UTF-8"
               "Pragma" "no-cache"
               "Cache-Control" "no-store"}
     :body (json/write-str
            {:error code
             :error_description (str/join "\n" description)})}))

(defn decode-base64-credentials
  [data]
  (when data
    (let [decoded-bytes (.decode (Base64/getDecoder) (.getBytes data "UTF-8"))
          decoded (String. decoded-bytes)]
      (str/split decoded #":" 2))))

(defn wrap-basic-authorization
  "Ring middleware parsing HTTP Basic Authorization into :client_id/:client_secret params."
  [handler]
  (fn [request]
    (let [authorization (get-in request [:headers "authorization"])]
      (if-not authorization
        (handler request)
        (let [[_ credentials] (re-find #"Basic\s+(.*)" authorization)
              [id secret] (decode-base64-credentials credentials)]
          (handler (update request :params assoc
                           :client_id id
                           :client_secret secret)))))))

(defn original-uri
  "Original absolute URI of the request, honoring X-Forwarded-* headers."
  [{original-uri :uri
    {forwarded-host "x-forwarded-host"
     forwarded-proto "x-forwarded-proto"
     host "host"} :headers
    :keys [scheme]}]
  (format
   "%s://%s"
   (or forwarded-proto (name scheme))
   (or forwarded-host host original-uri)))

(defn public-origin
  "The engine's origin as the browser sees it: the root URL, else the request's original URI, else the bound domain."
  [request]
  (or (not-empty (str env/iam-root-url))
      (when (or (:scheme request) (get-in request [:headers "x-forwarded-proto"]))
        (original-uri request))
      *domain*))

(defn own-origins
  "Origins a browser reaches the engine on: the root URL's and the request's own."
  [request]
  (into #{} (keep uri-origin)
        [env/iam-root-url
         (when (or (:scheme request) (get-in request [:headers "x-forwarded-proto"]))
           (original-uri request))]))

(defn same-origin?
  "True when the browser vouches a request came from the engine's own pages: Sec-Fetch-Site, else Origin, else Referer; no evidence is false."
  [request]
  (let [{site "sec-fetch-site" origin "origin" referer "referer"} (:headers request)]
    (cond
      site    (= "same-origin" site)
      origin  (contains? (own-origins request) origin)
      referer (contains? (own-origins request) (uri-origin referer))
      :else   false)))

(defn cross-origin?
  "True when a browser says the request came from another origin (Sec-Fetch-Site, else Origin); a request with neither came from no browser's page."
  [request]
  (let [{site "sec-fetch-site" origin "origin"} (:headers request)]
    (cond
      site   (not (contains? #{"same-origin" "none"} site))
      origin (not (contains? (own-origins request) origin))
      :else  false)))

(defn wrap-refuse-cross-origin-post
  "Ring middleware refusing a POST another site's page sent, so no page signs a browser in or confirms a device for it."
  [handler]
  (fn [request]
    (if (and (= :post (:request-method request)) (cross-origin? request))
      {:status 403 :headers {"Content-Type" "text/plain"} :body "Cross-origin request refused"}
      (handler request))))

(defn request-cookie
  "Cookie `cookie-name` from the Cookie header, matched as a whole pair and decoded as Ring's wrap-cookies encoded it; a name=value inside another cookie's value is never it."
  [request cookie-name]
  (some-> (get-in request [:headers "cookie"])
          (str/split #";")
          (->> (some (fn [pair]
                       (let [pair (str/triml pair)
                             i (str/index-of pair "=")]
                         (when (and i (= cookie-name (subs pair 0 i)))
                           (not-empty (subs pair (inc i))))))))
          codec/form-decode-str
          not-empty))

(defn loopback-http?
  "True when the engine is reached over plain http on loopback, where Safari drops Secure cookies."
  ([] (loopback-http? nil))
  ([request]
   (let [origin (public-origin request)]
     (boolean (and origin
                   (str/starts-with? origin "http://")
                   (localhost-redirect? origin))))))

(defn session-cookie-name
  "idsrv.session, suffixed with the port off its scheme's default port, and `__Host-` prefixed wherever the cookie is Secure."
  ([] (session-cookie-name nil))
  ([request]
   (let [port (try (let [uri (java.net.URI. (public-origin request))
                         port (.getPort uri)]
                     (when-not (contains? #{-1 ({"http" 80 "https" 443} (.getScheme uri))} port)
                       port))
                   (catch Exception _ nil))]
     (cond->> (cond-> "idsrv.session" port (str "." port))
       (not (loopback-http? request)) (str "__Host-")))))

;; No Max-Age/Expires = browser-session cookie (RFC 6265); never write "Expires=Session", it's malformed.
(defn session-cookie
  "The session cookie for a response; a blank value deletes it, with the attributes a browser needs to accept that for a `__Host-` cookie."
  ([value] (session-cookie value nil))
  ([value request]
   {(session-cookie-name request)
    (cond-> (merge {:value (or value "") :path "/" :http-only true}
                   (if (loopback-http? request)
                     {:secure false :same-site :lax}
                     {:secure true :same-site :none}))
      (str/blank? value) (assoc :max-age 0))}))

(defn parse-body
  "Parse a request body by Content-Type (transit/edn/JSON); nil on any bad body."
  [request]
  (try
    (let [body (or (:raw-body request) (:body request))
          body-str (when body (if (string? body) body (slurp (io/reader body))))
          ctype (some-> (get-in request [:headers "content-type"])
                        (str/split #";") first str/trim str/lower-case)]
      (when-not (str/blank? body-str)
        (case ctype
          "application/transit+json" (transit/<-transit body-str)
          "application/edn" (edn/read-string body-str)
          (json/read-str body-str))))
    (catch Exception e
      (log/debug {:id ::body-parse-failed :error e} "Failed to parse request body")
      nil)))

(defn wrap-keywordize-params
  "Ring middleware keywordizing :params keys."
  [handler]
  (fn [request]
    (handler (update request :params keywordize-keys))))

(defn wrap-scope->set
  "Ring middleware converting the space-separated scope string to a set."
  [handler]
  (fn [request]
    (handler (update-in request [:params :scope]
                        (fn [scope]
                          (when scope
                            (set (str/split scope #"\s+"))))))))

(defn wrap-session-read
  "Ring middleware mapping the session cookie to the :idsrv/session param."
  [handler]
  (fn [request]
    (let [idsrv-session (request-cookie request (session-cookie-name request))]
      (if (empty? idsrv-session)
        (handler request)
        (handler (assoc-in request [:params :idsrv/session] idsrv-session))))))

(def session-idle-ttl
  "Sliding idle window for authorized sessions — last_seen older than this kills."
  ;; ponytail: fixed 24h; make per-deployment configurable when someone asks
  (util/hours 24))

(def session-absolute-ttl
  "Hard cap on any authorized session regardless of activity."
  (util/days 30))

(def console-idle-ttl
  "Sliding idle window for console access; console-login sessions past it are also ended."
  (util/hours 1))

(defn console-idle?
  "True when `session` (a `get-session` map) has seen no activity for `console-idle-ttl`."
  [{:keys [authorized-at last-seen]}]
  (if-let [^java.util.Date since (or last-seen authorized-at)]
    (> (- (util/now) (.getTime since)) console-idle-ttl)
    true))

(defn clean-sessions
  "Kill never-authorized sessions past `timeout` and authorized ones past the idle/absolute TTLs."
  ([] (clean-sessions (util/minutes 1)))
  ([timeout]
   (let [cutoff (java.util.Date. (- (util/now) timeout))
         idle-cutoff (java.util.Date. (- (util/now) session-idle-ttl))
         absolute-cutoff (java.util.Date. (- (util/now) session-absolute-ttl))
         console-cutoff (java.util.Date. (- (util/now) console-idle-ttl))
         candidates (dataset/search-entity
                     (id/entity :oauth/session)
                     {:_and [{:active {:_eq true}}
                             {:_or [{:started {:_is_null true}}
                                    {:started {:_le cutoff}}]}]}
                     {:id nil :authorized_at nil :last_seen nil :context nil})]
     (doseq [{session :id :keys [authorized_at last_seen context]} candidates
             :let [idle-since (or last_seen authorized_at)
                   reason (cond
                            (nil? authorized_at)
                            :never-authorized
                            (.before ^java.util.Date idle-since idle-cutoff)
                            :idle-expired
                            (and (= "console" (get context "flow"))
                                 (.before ^java.util.Date idle-since console-cutoff))
                            :console-idle-expired
                            (.before ^java.util.Date authorized_at absolute-cutoff)
                            :absolute-expired)]
             :when reason]
       (log/debug {:id ::session-timed-out
                   :data {:session (short-id session) :reason reason}}
                  "Session timed out")
       (kill-session session)))))

(def ^:private client-monitor-sub-key ::client-cache-monitor)

(defn monitor-session-change
  "Idempotently subscribe to session row changes, evicting the acting-session cache entry of the changed session."
  []
  (when-let [session-xid (and (not (contains? (delta/subscriptions) ::acting-session-monitor))
                              (some-> (id/entity :oauth/session) str))]
    (delta/subscribe! ::acting-session-monitor
                      {:entity-xids #{session-xid}}
                      (fn [env]
                        (forget-acting-session! (some-> env :delta :data :record-xid str))))))

(defn unmonitor-session-change []
  (delta/unsubscribe! ::acting-session-monitor)
  (reset! acting-sessions (cache/lru-cache-factory {} :threshold 4096))
  nil)

(defn monitor-client-change
  "Idempotently register the App delta subscription that evicts the client cache."
  []
  (when-let [app-xid (and (not (contains? (delta/subscriptions) client-monitor-sub-key))
                          (some-> (id/entity :iam/app) str))]
    (delta/subscribe! client-monitor-sub-key
                      {:entity-xids #{app-xid}}
                      (fn [_env]
                        (log/debug {:id ::client-cache-evicted
                                    :data {:action :cleanup :subject :oauth-clients}}
                                   "App delta — client cache evicted")
                        (evict-clients!)))))
