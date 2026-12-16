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

(ns synthigy.oauth.token
  (:require
   [buddy.core.codecs]
   [buddy.hashers :as hashers]
   [buddy.sign.jwt :as jwt]
   [camel-snake-kebab.core :as csk]
   [synthigy.json :as json]
   clojure.java.io
   clojure.pprint
   [clojure.set :as set]
   [clojure.string :as str]
   [synthigy.log :as log]
   [nano-id.core :as nano-id]
   [synthigy.dataset :as dataset]
   [synthigy.dataset.delta :as delta]
   [synthigy.dataset.id :as id]
   [synthigy.iam :as iam]
   [synthigy.iam.service-user :as service-user]
   [synthigy.iam.access :as access]
   [synthigy.iam.context :as iam.context]
   [synthigy.iam.encryption :as encryption]
   [synthigy.oauth.core :as core
    :refer [get-client
            session-kill-hook
            access-token-expiry
            refresh-token-expiry
            process-scope
            defscope
            sign-token]]))

(let [alphabet "ACDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"]
  (def gen-token (nano-id/custom alphabet 50)))

(defn token-entity [token-key]
  (if (= token-key :access_token)
    (id/entity :oauth/access-token)
    (id/entity :oauth/refresh-token)))

(defn token-relation [token-key]
  (if (= token-key :access_token) :access_tokens :refresh_tokens))

(defn live-token-row
  "Live (non-revoked) token row with its session id, or nil."
  [token-key token]
  (when token
    (let [row (dataset/get-entity (token-entity token-key) {:value token}
                                  {:value nil :audience nil :revoked nil
                                   :session [{:selections {:id nil} :args {:_join :left}}]})]
      (when (and row (not (:revoked row)))
        row))))

(defn find-token
  "Live token as [token-key session-id], trying the `token-key` hint first."
  [token-key token]
  (some (fn [tk]
          (when-some [row (live-token-row tk token)]
            [tk (get-in row [:session :id])]))
        (distinct (filter some? [token-key :access_token :refresh_token]))))

(defn token-revoked?
  "True only when a row exists AND is flagged revoked; row-less tokens pass."
  [token-key token]
  (boolean
   (when token
     (:revoked (dataset/get-entity (token-entity token-key) {:value token}
                                   {:revoked nil})))))

(defn token-error [status code & description]
  {:status (if (number? status) status 400)
   :headers {"Content-Type" "application/json;charset=UTF-8"
             "Pragma" "no-cache"
             "Cache-Control" "no-store"}
   :body (json/write-str
          {:error (if (number? status) code status)
           :error_description (str/join "\n"
                                        (if (number? status) description
                                            (conj description code)))})})

(defn set-session-tokens
  "Persist signed tokens as rows under the session in one stack write."
  [session audience {access-token :access_token
                     refresh-token :refresh_token}]
  (letfn [(token-doc [signed]
            {:value signed
             :audience audience
             :expires_at (core/expires-at signed)
             :signed_by {:kid (:kid (jwt/decode-header signed))}})]
    (dataset/stack-entity
     (id/entity :oauth/session)
     (cond-> {:id session}
       access-token (assoc :access_tokens [(token-doc access-token)])
       refresh-token (assoc :refresh_tokens [(token-doc refresh-token)])))
    nil))

(defn get-token-session
  [token-key token]
  (get-in (live-token-row token-key token) [:session :id]))

(defn get-token-audience
  [token-key token]
  (:audience (live-token-row token-key token)))

(defn session-token-values
  "Live token values of one kind for a session, newest first; nil audience matches NULL, :any skips the filter."
  [session token-key audience]
  (let [rel (token-relation token-key)
        audience-where (case audience
                         :any nil
                         nil {:audience {:_is_null true}}
                         {:audience {:_eq audience}})]
    (->> (core/session-row session
                           {rel [{:selections {:value nil}
                                  :args (assoc (if audience-where
                                                {:_and [core/not-revoked audience-where]}
                                                core/not-revoked)
                                              :_order_by {:expires_at :desc}
                                              :_join :left)}]})
         rel
         (map :value))))

(defn get-session-access-token
  ([session] (get-session-access-token session nil))
  ([session audience]
   (first (session-token-values session :access_token audience))))

(defn get-session-refresh-token
  ([session] (get-session-refresh-token session nil))
  ([session audience]
   (first (session-token-values session :refresh_token audience))))

(defn revoke-token
  [token-key token]
  (when-let [row (live-token-row token-key token)]
    (dataset/stack-entity (token-entity token-key) {:value token :revoked true})
    (iam/publish
     :oauth.revoke/token
     {:token/key token-key
      :token/data token
      :audience (:audience row)
      :session (get-in row [:session :id])}))
  nil)

(defn token-payload
  "A stored token's payload; read without a signature check, the engine wrote it."
  [token]
  (try
    (some-> token (str/split #"\.") second
            (#(String. (.decode (java.util.Base64/getUrlDecoder) ^String %) "UTF-8"))
            json/read-str)
    (catch Exception _ nil)))

(defn token-client [token] (:client_id (token-payload token)))

(defn token-scope
  "The scope a refresh token was granted, or nil for one minted before it carried it."
  [token]
  (some-> (token-payload token) :scope set not-empty))

(defn client-token-values
  "Live token values of one kind that `client-id` holds on a session, newest first."
  [session client-id token-key audience]
  (filter #(= client-id (token-client %)) (session-token-values session token-key audience)))

(defn revoke-client-tokens
  "Revoke one client's live tokens on a session for an audience: its grant, never another client's."
  [session client-id audience]
  (doseq [token-key [:access_token :refresh_token]
          token (client-token-values session client-id token-key audience)]
    (revoke-token token-key token)))

(defn client-gone?
  [client-id]
  (let [client (iam/get-client client-id)]
    (or (nil? client) (false? (:active client)))))

(defn revoke-gone-client-tokens!
  "Revoke the live token rows of every client that is removed or deactivated."
  []
  (let [now (java.util.Date.)
        revoked (for [token-key [:access_token :refresh_token]
                      :let [rows (dataset/search-entity (token-entity token-key)
                                                        {:_and [core/not-revoked {:expires_at {:_gt now}}]}
                                                        {:value nil})
                            gone (into {} (map (juxt identity client-gone?))
                                       (distinct (keep (comp :client_id token-payload :value) rows)))]
                      {:keys [value]} rows
                      :when (gone (:client_id (token-payload value)))]
                  (do (revoke-token token-key value) value))
        n (count (doall revoked))]
    (when (pos? n)
      (log/info {:id ::gone-client-tokens-revoked
                 :data {:action :cleanup :subject :oauth-clients :tokens n}}
                "Revoked the tokens of removed or deactivated clients"))
    n))

(defn watch-client-changes!
  "Idempotently subscribe to App updates and deletes, revoking the tokens of clients left gone."
  []
  (when-let [app-xid (and (not (contains? (delta/subscriptions) ::client-token-watcher))
                          (some-> (id/entity :iam/app) str))]
    (delta/subscribe! ::client-token-watcher
                      {:entity-xids #{app-xid} :ops #{:update :delete}}
                      (fn [_env] (revoke-gone-client-tokens!)))))

(defn unwatch-client-changes! []
  (delta/unsubscribe! ::client-token-watcher))

(defn revoke-session-tokens
  ([session] (revoke-session-tokens session :any))
  ([session audience]
   (doseq [token-key [:access_token :refresh_token]
           token (session-token-values session token-key audience)]
     (revoke-token token-key token))
   nil))

(defmethod session-kill-hook 0
  [_ session]
  (revoke-session-tokens session))

(defmethod sign-token :refresh_token
  [session _ {:keys [value client_id scope]}]
  (let [client (or (some-> client_id core/get-client) (core/get-session-client session))]
    (encryption/sign-data
     {:value value
      :client_id client_id
      :scope (vec scope)
      :exp (-> (System/currentTimeMillis)
               (quot 1000)
               (+ (refresh-token-expiry client)))}
     {:alg :rs256})))

(defmethod sign-token :access_token
  [_ _ data]
  (encryption/sign-data data {:alg :rs256}))

(def unsupported (core/json-error 500 "unsupported" "This feature isn't supported at the moment"))

(def client-id-missmatch
  (token-error
   "unauthorized_client"
   "Refresh token that you have provided"
   "doesn't belong to given client"))

(def owner-not-authorized
  (token-error
   "invalid_grant"
   "The grant's resource owner is no longer active"))

(def refresh-not-supported
  (token-error
   "unauthorized_client"
   "The client configuration does not support"
   "token refresh requests."))

(def authorization-code-not-supported
  (token-error
   "unauthorized_client"
   "The client configuration does not support"
   "token authorization code requests"))

(def device-code-not-supported
  (token-error
   "unauthorized_client"
   "The client configuration does not support"
   "token device code requests"))

(def client-credentials-not-supported
  (token-error
   "unauthorized_client"
   "The client configuration does not support"
   "token client credentials requests"))

(def cookie-session-missmatch
  (token-error
   "invalid_grant"
   "You session is not provided by this server."
   "This action will be logged and processed!"))

(defmulti grant-token (fn [{:keys [grant_type]}] grant_type))

(defmethod grant-token :default [_] unsupported)

(defn confidential-only-live?
  []
  (boolean
   (some #(and (:active %) (= "Confidential Only" (:name %)))
         (:attributes (dataset/deployed-entity (id/entity :iam/scope))))))

;; Never cache — a stale flag set leaks privileged scopes to public clients.
(defn confidential-only-scope-names
  []
  (if-not (confidential-only-live?)
    #{}
    (into #{} (keep :name)
          (dataset/search-entity :iam/scope
                                 {:confidential_only {:_eq true}}
                                 {:name nil}))))

(defn confidential-client?
  [client]
  (boolean (#{:confidential "confidential"} (:type client))))

;; Confidential-only scopes never enter a PUBLIC client's token — silently narrowed, not an error.
(defn filter-public-client-scopes
  [client scopes]
  (if (confidential-client? client)
    scopes
    (let [privileged (confidential-only-scope-names)
          dropped (set/intersection (set scopes) privileged)]
      (when (seq dropped)
        (log/info {:id ::scopes-narrowed-for-public-client
                   :data {:action :denied
                          :subject :request
                          :client (:id client)
                          :dropped (vec dropped)}}
                  "Confidential-only scopes dropped from public-client token"))
      (set/difference (set scopes) privileged))))

(defn resolve-client-api-scopes
  "{scope-id scope-name} for the client's API at `audience` (by id — names aren't unique), or nil."
  [client-id audience]
  (let [{[api] :apis} (dataset/get-entity
                       :iam/app
                       {:id client-id}
                       {:apis [{:selections
                                {:audience [{:args {:_eq audience}}]
                                 :scopes [{:selections {(id/key) nil
                                                        :name nil}}]}}]})]
    (when api
      (into {} (map (juxt id/extract :name)) (:scopes api)))))

(defn client-linked-audiences
  "Audiences the client is linked to via :apis, as a vector."
  [client-id]
  (let [{:keys [apis]} (dataset/get-entity
                        :iam/app
                        {:id client-id}
                        {:apis [{:selections {:audience nil}}]})]
    (mapv :audience apis)))

(defn resolve-audience
  "Effective token audience: nil or oidc-audience → oidc-audience, else a linked API's audience, else nil (reject)."
  [client-id requested]
  (cond
    (or (nil? requested) (= requested core/oidc-audience)) core/oidc-audience
    (resolve-client-api-scopes client-id requested) requested
    :else nil))

(defn invalid-target-error
  "RFC 8707 `invalid_target` response naming the client's links and how to add one."
  [client-id requested]
  (token-error
   400
   "invalid_target"
   (let [linked (client-linked-audiences client-id)
         api (when requested
               (dataset/get-entity :iam/api {:audience requested} {:name nil}))]
     (cond-> (str "Client is not authorized for audience " requested)
       (seq linked) (str " (linked to: " (str/join ", " linked) ")")
       (nil? api) (str " — no API is registered with that audience")
       api (str " — link the client to the \"" (:name api) "\" API: "
                "synthigy iam add-client --api \"" (:name api) "\", "
                "or the console Apps page")))))

(defn generate-client-token
  "Stateless client_credentials token; `audience` must already be resolved, never nil."
  [client service-user {:keys [audience scope client_id]}]
  (let [roles (:roles service-user)
        ;; `{}` never nil — a nil id->name would grant every role scope unfiltered.
        id->name (or (resolve-client-api-scopes client_id audience) {})
        user-scopes (into #{} (keep id->name) (access/roles-scope-ids roles))
        granted-scopes (cond-> user-scopes
                         (seq scope) (set/intersection scope))
        access-exp (-> (System/currentTimeMillis)
                       (quot 1000)
                       (+ (access-token-expiry client)))
        access-token {:aud audience
                      :exp access-exp
                      :iss (core/domain+)
                      :sub (:name service-user)
                      :xid (id/extract service-user)
                      :iat (quot (System/currentTimeMillis) 1000)
                      :jti (gen-token)
                      :client_id client_id
                      :scope (str/join " " granted-scopes)}
        signed (sign-token nil :access_token access-token)]
    (log/info {:id ::cc-tokens-generated
               :data {:action :issued
                      :subject :access-token
                      :flow "client_credentials"
                      :client client_id
                      :jti (:jti access-token)
                      :audience audience}}
              "Client credentials tokens issued")
    (iam/publish
     :oauth.grant/tokens
     {:tokens {:access_token signed}
      :session nil})
    {:access_token signed
     :token_type "Bearer"
     :scope (str/join " " granted-scopes)
     :expires_in (access-token-expiry client)}))

(defn generate
  "Mint session tokens; throws ex-info with :requested-audience when the client isn't linked to the audience."
  [{{allowed-grants "allowed-grants"} :settings
    :as client} session {:keys [audience scope client_id sub nonce ::refresh-scope]}]
  (let [audience (or (resolve-audience client_id audience)
                     (throw (ex-info "invalid_target: client not authorized for requested audience"
                                      {:client_id client_id :requested-audience audience})))
        ;; Narrow before ANY use of scope.
        scope (filter-public-client-scopes client scope)
        access-exp (->
                    (System/currentTimeMillis)
                    (quot 1000)
                    (+ (access-token-expiry client)))
        resource-owner (core/get-session-resource-owner session)
        user-name (or sub (:name resource-owner))
        ;; api-scopes is #{} when unlinked, never nil — nil reads as "no filter, grant everything".
        ctx {:session session
             :client client
             :audience audience
             :roles (:roles resource-owner)
             :api-scopes (set (vals (resolve-client-api-scopes client_id audience)))}
        access-token {:aud audience
                      :exp access-exp
                      :iss (core/domain+)
                      :sub user-name
                      :xid (id/extract resource-owner)
                      :iat (quot (System/currentTimeMillis) 1000)
                      :jti (gen-token)
                      :client_id client_id
                      :sid (core/session-sid session)
                      ;; Seeded empty — process-scope is the sole writer; a string seed breaks `conj`.
                      :scope []}
        refresh? (some #(= "refresh_token" %) allowed-grants)]
    (log/info {:id ::generated-access-token
               :data {:action :generated
                      :subject :access-token
                      :token-key :access_token
                      :client client_id
                      :session (when session (core/short-id session))
                      :jti (:jti access-token)
                      :audience audience}}
              "Generated access token")
    (let [refresh-token (when (and refresh? session (contains? (set (or refresh-scope scope)) "offline_access"))
                          (log/debug {:id ::creating-refresh-token
                                      :data {:action :generated
                                             :subject :access-token
                                             :token-key :refresh_token
                                             :client client_id
                                             :session (core/short-id session)}}
                                     "Creating refresh token")
                          {:value (gen-token) :client_id client_id})
          tokens (reduce
                  (fn [tokens scope]
                    (process-scope ctx tokens scope))
                  (if refresh-token
                    {:access_token access-token
                     :refresh_token refresh-token}
                    {:access_token access-token})
                  scope)
          tokens (cond-> tokens
                   ;; aud is the client the token goes to — console sessions carry no client
                   (and client_id (:id_token tokens)) (assoc-in [:id_token :aud] client_id)
                   (and nonce (:id_token tokens)) (assoc-in [:id_token :nonce] nonce))
          granted (get-in tokens [:access_token :scope])
          granted-str (str/join " " granted)
          tokens (cond-> (assoc-in tokens [:access_token :scope] granted-str)
                   ;; GRANTED, not requested — a refresh must never widen past what cleared process-scope.
                   (:refresh_token tokens) (assoc-in [:refresh_token :scope] (or refresh-scope granted)))
          signed-tokens (reduce-kv
                         (fn [tokens token data]
                           (assoc tokens token (sign-token session token data)))
                         tokens
                         tokens)]
      (when session
        (revoke-client-tokens session client_id audience)
        (set-session-tokens session audience signed-tokens))
      (iam/publish
       :oauth.grant/tokens
       {:tokens signed-tokens
        :session session})
      (assoc signed-tokens
             :token_type "Bearer"
             :scope granted-str
             :expires_in (access-token-expiry client)))))

(def ^:dynamic *refresh-reuse-grace-ms* 10000)

(defn token-grant-client
  "The client a refresh token belongs to: its own client_id, else the session's client."
  [token session]
  (or (some-> (token-client token) core/get-client) (core/get-session-client session)))

(defn reused-refresh-grant
  "{:session :client-id :audience} of a revoked refresh token presented after the grace window, or nil."
  [token]
  (when token
    (let [row (dataset/get-entity (token-entity :refresh_token) {:value token}
                                  {:revoked nil :audience nil
                                   :session [{:selections {:id nil} :args {:_join :left}}]})
          session (get-in row [:session :id])
          client-id (token-client token)]
      (when (and (:revoked row) session)
        (let [current (first (client-token-values session client-id :refresh_token (:audience row)))
              rotated-at (when current
                           (- (inst-ms (core/expires-at current))
                              (* 1000 (refresh-token-expiry (token-grant-client token session)))))]
          (when (or (nil? rotated-at)
                    (> (- (System/currentTimeMillis) rotated-at) *refresh-reuse-grace-ms*))
            {:session session :client-id client-id :audience (:audience row)}))))))

(defmethod grant-token "refresh_token"
  [{:keys [refresh_token scope audience client_id client_secret]
    cookie-session :idsrv/session
    :as request}]
  (let [token-client-id (token-client refresh_token)]
    (cond
      ;; RFC 6749 §6: a refresh token is bound to the client it was issued to
      (and (not-empty client_id) token-client-id (not= client_id token-client-id))
      (token-error 400 "invalid_grant" "Provided refresh token was issued to another client")

      (core/expired? refresh_token)
      (do
        (when-let [session (get-token-session :refresh_token refresh_token)]
          (revoke-client-tokens session token-client-id (get-token-audience :refresh_token refresh_token)))
        (token-error
         400
         "invalid_grant"
         "Provided token is expired!"))

      :else
      (if-let [session (get-token-session :refresh_token refresh_token)]
        (let [{{:strs [allowed-grants]} :settings
               :as client} (token-grant-client refresh_token session)
              client-id (or token-client-id (:id client))
              {:keys [active]} (core/get-session-resource-owner session)
              audience (or
                        audience
                        (get-token-audience :refresh_token refresh_token))
              ;; Narrow only (RFC 6749 §6) — never widen past the stored granted scope.
              original-scope (or (token-scope refresh_token)
                                 (core/get-session-audience-scope session audience))
              scope (if scope
                      (set/intersection (set scope) (set original-scope))
                      original-scope)
              current-refresh-token (first (client-token-values session token-client-id :refresh_token audience))
              grants (set allowed-grants)]
          (cond
            ;; RFC 6749 §6: a confidential client authenticates its refresh; never burn the token here
            (and (not= :public (:type client))
                 (some? (:secret client))
                 (or (empty? client_secret) (not (hashers/check client_secret (:secret client)))))
            (token-error 401 "invalid_client" "Client authentication failed")

            (not (contains? grants "refresh_token"))
            (do
              (revoke-client-tokens session token-client-id audience)
              refresh-not-supported)

            (not active)
            (do
              (core/kill-session session)
              owner-not-authorized)

            (and cookie-session (not= cookie-session session))
            cookie-session-missmatch

            (not= refresh_token current-refresh-token)
            (token-error
             400
             "invalid_grant"
             "Provided token doesn't match session refresh token"
             "Your request will be logged and processed")

            ;; Rotate only after every check passed — earlier burns a valid token on a rejected request.
            :else
            (let [resource-owner (core/get-session-resource-owner session)]
              (revoke-client-tokens session token-client-id audience)
              (core/touch-session! session)
              (log/info {:id ::token-refreshed
                         :user-xid (:xid resource-owner)
                         :data {:action :refreshed
                                :subject :access-token
                                :session (core/short-id session)
                                :client client-id
                                :audience audience
                                :scope (when scope (str/join " " scope))}}
                        "Access token refreshed")
              {:status 200
               :headers {"Content-Type" "application/json;charset=UTF-8"
                         "Pragma" "no-cache"
                         "Cache-Control" "no-store"}
               :body (json/write-str (generate client session (-> request
                                                                  (dissoc :nonce)
                                                                  (assoc :scope scope :client_id client-id :audience audience
                                                                         ::refresh-scope original-scope))))})))
        (do
          (when-let [{:keys [session client-id audience]} (reused-refresh-grant refresh_token)]
            (log/warn {:id ::refresh-token-reused
                       :data {:action :rejected
                              :subject :refresh-token
                              :reason :reuse-detected
                              :client client-id
                              :session (core/short-id session)}}
                      "Rotated refresh token presented again — that client's grant revoked")
            (revoke-client-tokens session client-id audience))
          (token-error
           400
           "invalid_grant"
           "There is no valid session for refresh token that"
           "was provided"))))))

(defn validate-client-credentials
  "Validate client_credentials auth; public clients are always refused."
  [{:keys [client_id client_secret]}]
  (when-let [client (get-client client_id)]
    (let [{client-secret :secret
           client-type :type
           {allowed-grants "allowed-grants"} :settings} client
          grants (set allowed-grants)]
      (cond
        (#{:public "public"} client-type)
        (do
          (log/debug {:id ::cc-public-client-rejected
                      :data {:action :rejected
                             :subject :access-token
                             :flow "client_credentials"
                             :reason :public-client
                             :client client_id}}
                     "Public clients cannot use client_credentials grant")
          nil)

        (not (contains? grants "client_credentials"))
        (do
          (log/debug {:id ::cc-grant-not-allowed
                      :data {:action :rejected
                             :subject :access-token
                             :flow "client_credentials"
                             :reason :grant-not-allowed
                             :client client_id}}
                     "Client credentials grant not allowed for client")
          nil)

        (and (some? client-secret) (empty? client_secret))
        (do
          (log/debug {:id ::cc-secret-missing
                      :data {:action :rejected
                             :subject :access-token
                             :flow "client_credentials"
                             :reason :secret-missing
                             :client client_id}}
                     "Client secret required but not provided")
          nil)

        (and (some? client-secret)
             (not (hashers/check client_secret client-secret)))
        (do
          (log/debug {:id ::cc-secret-invalid
                      :data {:action :rejected
                             :subject :access-token
                             :flow "client_credentials"
                             :reason :secret-invalid
                             :client client_id}}
                     "Invalid client secret provided")
          nil)

        :else
        (do
          (log/debug {:id ::cc-validated
                      :data {:action :validated
                             :subject :access-token
                             :flow "client_credentials"
                             :client client_id}}
                     "Client credentials validated successfully")
          client)))))

(defmethod grant-token "client_credentials"
  [{:keys [client_id client_secret audience]
    :as request}]
  (log/debug {:id ::cc-grant-request
              :data {:action :requested
                     :subject :access-token
                     :flow "client_credentials"
                     :client client_id
                     :audience audience}}
             "Processing client credentials grant request")
  (if-let [client (validate-client-credentials request)]
    (let [service-user (some-> (service-user/get-service-user (id/extract client))
                               id/extract
                               (as-> x (iam.context/get-user-details {(id/key) x}))
                               (update :roles #(set (keys %)))
                               (update :groups #(set (keys %))))
          resolved-audience (resolve-audience client_id audience)]
      (cond
        (nil? service-user)
        (do
          (log/warn {:id ::cc-service-user-missing
                     :data {:action :rejected
                            :subject :access-token
                            :flow "client_credentials"
                            :reason :service-user-missing
                            :client client_id}}
                    "Service user not found for client")
          (token-error
           401
           "invalid_client"
           "Service user not configured for this client"))

        (not (:active service-user))
        (do
          (log/warn {:id ::cc-service-user-inactive
                     :data {:action :rejected
                            :subject :access-token
                            :flow "client_credentials"
                            :reason :service-user-inactive
                            :client client_id}}
                    "Service user inactive for client")
          (token-error
           401
           "invalid_client"
           "Service user for this client is inactive"))

        (nil? resolved-audience)
        (do
          (log/warn {:id ::cc-audience-not-authorized
                     :data {:action :rejected
                            :subject :access-token
                            :flow "client_credentials"
                            :reason :audience-not-authorized
                            :client client_id
                            :audience audience}}
                    "Client not authorized for audience")
          (invalid-target-error client_id audience))

        :else
        (try
          (let [tokens (generate-client-token client service-user
                                               (assoc request :audience resolved-audience))
                response (json/write-str tokens)]
            {:status 200
             :headers {"Content-Type" "application/json;charset=UTF-8"
                       "Pragma" "no-cache"
                       "Cache-Control" "no-store"}
             :body response})
          (catch Exception e
            (log/error! {:id ::cc-token-generation-failed
                         :msg "Error generating tokens for client credentials"
                         :data {:action :failed
                                :subject :access-token
                                :flow "client_credentials"
                                :reason :generation-failed
                                :client client_id
                                :audience resolved-audience}}
                        e)
            (token-error
             500
             "server_error"
             "An error occurred while generating tokens")))))

    (do
      (log/warn {:id ::cc-validation-failed
                 :data {:action :rejected
                        :subject :access-token
                        :flow "client_credentials"
                        :reason :validation-failed
                        :client client_id}}
                "Client credentials validation failed")
      (token-error
       401
       "invalid_client"
       "Client authentication failed"))))

(defn token-endpoint
  [{{:keys [grant_type client_id refresh_token]
     :as oauth-request} :params
    :as request}]
  (log/debug {:id ::token-endpoint-request
              :data {:action :requested
                     :subject :access-token
                     :flow grant_type}}
             "Received token endpoint request")
  (binding [core/*domain* (core/original-uri request)]
    (case grant_type
      ("authorization_code" "refresh_token" "urn:ietf:params:oauth:grant-type:device_code" "client_credentials")
      (try
        (if-let [inactive (core/inactive-client (or (not-empty client_id) (some-> refresh_token token-client)))]
          (do
            (log/warn {:id ::client-inactive
                       :data {:action :rejected
                              :subject :access-token
                              :flow grant_type
                              :reason :client-inactive
                              :client inactive}}
                      "Token request from an inactive client")
            (token-error 401 "invalid_client" "Client is inactive"))
          (grant-token oauth-request))
        (catch clojure.lang.ExceptionInfo ex
          (let [{:keys [client_id requested-audience]} (ex-data ex)]
            (if-not requested-audience
              (throw ex)
              (do
                (log/warn {:id ::audience-denied
                           :data {:action :denied
                                  :subject :token
                                  :client client_id
                                  :audience requested-audience
                                  :flow grant_type}}
                          "Token request denied — client not authorized for requested audience")
                (invalid-target-error client_id requested-audience))))))

      (core/handle-request-error
       {:type "unsupported_grant_type"
        :grant_type grant_type}))))

(defn token-handler
  "OAuth 2.0 token endpoint handler for all grant types."
  [request]
  (token-endpoint request))

(defn revoke-token-handler
  "OAuth 2.0 token revocation endpoint (RFC 7009)."
  [request]
  (let [invalid-client (core/json-error "invalid_client" "Client ID is not valid")
        invalid-request (core/json-error "invalid_request" "Missing required parameter: token")
        {:keys [token_type_hint token] :as params} (:params request)
        ok-response {:status 200
                     :body ""
                     :headers {"Content-Type" "application/json"
                               "Cache-Control" "no-store"
                               "Pragma" "no-cache"}}]
    (cond
      (or (nil? token) (empty? token))
      (do
        (log/debug {:id ::revoke-missing-token
                    :data {:action :rejected
                           :subject :access-token
                           :reason :missing-token}}
                   "Missing required token parameter")
        invalid-request)

      :else
      (let [[token-key session] (find-token (when token_type_hint (keyword token_type_hint))
                                            token)]
        (cond
          (nil? session)
          (do
            (log/debug {:id ::revoke-token-not-found
                        :data {:action :revoked
                               :subject :access-token
                               :status :not-found}}
                       "Token not found (already revoked or never existed); returning 200 per RFC 7009")
            ok-response)

          (core/clients-doesnt-match? session params)
          (do
            (log/error {:id ::revoke-client-mismatch
                        :data {:action :rejected
                               :subject :access-token
                               :reason :client-mismatch
                               :session (core/short-id session)}}
                       "Couldn't revoke token — client mismatch")
            invalid-client)

          :else
          (do
            (log/info {:id ::revoke-token
                       :data {:action :revoked
                              :subject :access-token
                              :session (core/short-id session)
                              :token-key token-key}}
                      "Token revoked")
            (revoke-token token-key token)
            ok-response))))))

(defscope roles [:roles]
  :token :access_token
  :description "Your assigned roles"
  :resolve (fn [session]
             (let [{:keys [roles]} (core/get-session-resource-owner session)
                   dataset-roles (dataset/search-entity
                                  :iam/user-role
                                  {(id/key) {:_in (or roles [])}}
                                  {:name nil})]
               {:roles (map (comp csk/->snake_case_keyword :name) dataset-roles)})))

(defscope groups [:groups]
  :token :access_token
  :description "Your group memberships"
  :resolve (fn [session]
             (let [{:keys [groups]} (core/get-session-resource-owner session)
                   dataset-groups (dataset/search-entity
                                   :iam/user-group
                                   {(id/key) {:_in (or groups [])}}
                                   {:name nil})]
               {:groups (map (comp csk/->snake_case_keyword :name) dataset-groups)})))

(defscope permissions [:permissions]
  :token :access_token
  :description "Your permissions"
  :resolve (fn [session]
             (let [{:keys [roles]} (core/get-session-resource-owner session)]
               {:permissions (access/roles-scopes roles)})))

(defscope super [:super]
  :token :access_token
  :description "Superuser status"
  :resolve (fn [session]
             (let [owner (core/get-session-resource-owner session)]
               {:super (binding [access/*principal* (or owner {})]
                         (access/superuser? (:roles owner)))})))

(defn scope-roles-xid
  "Resolve the session's roles to user-role entities and emit their XIDs."
  [ctx tokens scope]
  (let [{:keys [roles]} (core/get-session-resource-owner (:session ctx))
        role-xids (->> (dataset/search-entity :iam/user-role
                                              {(id/key) {:_in (or roles [])}}
                                              {(id/key) nil})
                       (mapv (id/key)))]
    (-> tokens
        (assoc-in [:access_token :roles] role-xids)
        (update-in [:access_token :scope] (fnil conj []) scope))))

(defn scope-groups-xid
  "Resolve the session's groups to user-group entities and emit their XIDs."
  [ctx tokens scope]
  (let [{:keys [groups]} (core/get-session-resource-owner (:session ctx))
        group-xids (->> (dataset/search-entity :iam/user-group
                                               {(id/key) {:_in (or groups [])}}
                                               {(id/key) nil})
                        (mapv (id/key)))]
    (-> tokens
        (assoc-in [:access_token :groups] group-xids)
        (update-in [:access_token :scope] (fnil conj []) scope))))

(defmethod process-scope "roles:xid"   [ctx tokens scope] (scope-roles-xid ctx tokens scope))
(defmethod process-scope "roles:uuid"  [ctx tokens scope] (scope-roles-xid ctx tokens scope))  ; legacy alias → xid
(defmethod process-scope "groups:xid"  [ctx tokens scope] (scope-groups-xid ctx tokens scope))
(defmethod process-scope "groups:uuid" [ctx tokens scope] (scope-groups-xid ctx tokens scope)) ; legacy alias → xid

(comment
  (def tokens nil)
  (access/roles-scopes #{#uuid "8ebc60f1-8df0-48c8-a9b6-747a140df021"})
  (def session "RkJDHRzznXwlkatsVQnLWMmJHRWdyg"))
