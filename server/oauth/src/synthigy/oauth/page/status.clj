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

(ns synthigy.oauth.page.status
  "Terminal status page for interactive OAuth flows with no client redirect."
  (:require
   [clojure.string :as str]
   [synthigy.dataset.id :as id]
   [synthigy.iam :as iam]
   [synthigy.oauth.federated.registry :as registry]
   [synthigy.oauth.page.assets :as assets]
   [synthigy.oauth.page.custom :as login-page]))

(def status-errors
  "Every `error` code /oauth/status can receive, as [kind text]; :retry means the
   person can start again, :support means only an admin can fix it."
  {"cancelled"                [:retry "You cancelled the sign-in."]
   "broken_flow"              [:retry "The authorization flow is broken."]
   "expired_code"             [:retry "Your login grace period has expired."]
   "device_code_expired"      [:retry "The code you entered has expired."]
   "already_authorized"       [:retry "Someone already authenticated using this code."]
   "ip_address"               [:retry "A potentially malicious IP-address change was detected."]
   "user_agent"               [:retry "A potentially malicious app change was detected."]
   "challenge"                [:retry "A potentially malicious challenge change was detected."]
   "not_linked"               [:retry "This external identity isn't linked to any account."]
   "link_requires_login"      [:retry "You must be signed in to link an external account."]
   "link_reauth_required"     [:retry "For your security, please sign in again before linking a new login method."]
   "email_exists"             [:retry "An account with this email already exists. Sign in with your existing method, then link this identity."]
   "state_invalid"            [:retry "That sign-in link expired."]
   "no_code"                  [:retry "The identity provider sent no authorization code."]
   "provider_unsupported"     [:retry "Could not reach that identity provider."]
   "claim_invalid"            [:retry "This invitation link is invalid or has already been used."]
   "reauth_identity_mismatch" [:retry "You verified with a different account than the one signed in."]
   "access_denied"            [:support "Access was denied."]
   "provider_unknown"         [:support "That sign-in method doesn't exist."]
   "provider_disabled"        [:support "That sign-in method is switched off."]
   "claim_method_not_allowed" [:support "This invitation doesn't allow that sign-in method."]
   "no_flow"                  [:support "The sign-in request carried no flow to continue."]
   "provision_failed"         [:support "We couldn't create your account."]
   "token_invalid"            [:support "The identity provider's response couldn't be verified."]
   "callback_error"           [:support "The identity provider returned an error."]
   "link_session_mismatch"    [:support "Account-link verification failed. Please try linking again."]
   "identity_already_linked"  [:support "This external identity is already linked to an account."]})

(def guidance
  {:retry   "Start the sign-in again from your application."
   :support "Contact your administrator or the application's support."
   :invite  "Ask for a new invitation."})

(defn error-kind
  [error]
  (or (first (status-errors error))
      (when (str/starts-with? (str error) "idp_") :retry)))

(defn error-text
  "The reason an error code stands for; never blank."
  [{:keys [error error_description]}]
  (or (second (status-errors error))
      (when (str/starts-with? (str error) "idp_")
        (str "The identity provider refused: " (str/replace (subs error 4) "_" " ") "."))
      (not-empty error_description)
      (str "Authentication error: " error)))

(defn outcome
  [{:keys [value error]}]
  (cond
    (or (= value "canceled") (= error "cancelled")) :canceled
    (or error (= value "error")) (if (= :support (error-kind error)) :support :retry)
    (= value "success") :success
    :else :unknown))

(def error-glyphs
  "An icon that says what went wrong, by error code."
  {"expired_code"             :timer-off
   "device_code_expired"      :timer-off
   "state_invalid"            :timer-off
   "broken_flow"              :unlink
   "no_flow"                  :unlink
   "no_code"                  :unlink
   "ip_address"               :shield-alert
   "user_agent"               :shield-alert
   "challenge"                :shield-alert
   "link_session_mismatch"    :shield-alert
   "already_authorized"       :shield-alert
   "not_linked"               :user-x
   "identity_already_linked"  :user-x
   "reauth_identity_mismatch" :user-x
   "provision_failed"         :user-x
   "email_exists"             :mail-warning
   "access_denied"            :ban
   "claim_method_not_allowed" :ban
   "claim_invalid"            :ticket-x
   "link_requires_login"      :log-in
   "link_reauth_required"     :key-round
   "provider_unknown"         :plug-zap
   "provider_disabled"        :plug-zap
   "provider_unsupported"     :plug-zap
   "token_invalid"            :plug-zap
   "callback_error"           :plug-zap})

(defn provider-label
  [provider]
  (or (some (fn [{:keys [name label]}] (when (= name provider) label))
            (registry/list-providers))
      provider))

(defn device? [{:keys [flow user_code]}]
  (or (= flow "device_code") (some? user_code)))

(defn onboarding? [{:keys [flow]}]
  (contains? #{"onboarding" "onboarding_claim"} flow))

(defn view
  "What the status page shows for `params`: caption, eyebrow, title, lead, tone, tile, receipt rows, foot."
  [{:keys [error provider user client_name user_code flow] :as params}]
  (let [kind (outcome params)
        app ["App" client_name]
        code-row (fn [tone] ["Error" error (str "sy-code tone-" (name tone))])]
    (case kind
      :success
      (cond
        (= flow "onboarding_claim")
        {:caption "Your account on" :eyebrow "Account ready" :title "You're all set."
         :lead (if (or (nil? provider) (= provider "password"))
                 "Your password is set. Use it to sign in from now on."
                 (str "Your " provider " account is linked. Use it to sign in from now on."))
         :rows [["Account" user] ["Sign in with" (if (or (nil? provider) (= provider "password")) "Password" provider)]]
         :flare? true}

        provider
        {:caption "Your account on" :eyebrow "Sign-in methods" :title "Account linked."
         :lead (str "Your " provider " account is now linked.") :rows [app] :flare? true}

        (device? params)
        {:caption "Device connected to" :eyebrow "Device connected" :title "You're in."
         :lead (if client_name
                 (str "Go back to " client_name " — it's signing in now.")
                 "Go back to your device — it's signing in now.")
         :rows [["Device" user_code "sy-code"] app ["Signed in as" user]]
         :flare? true}

        :else
        {:caption "Signed in to" :eyebrow "Sign in" :title "Signed in."
         :lead "You may now return to your application." :rows [app ["Signed in as" user]] :flare? true})

      :canceled
      (if (device? params)
        {:caption "Not connected to" :eyebrow "Device refused" :title "Nothing connected."
         :lead "You refused the device. It has no access to this instance."
         :rows [["Device" user_code "sy-code"] app ["Outcome" "Refused"]]}
        {:caption "You were signing in to" :eyebrow "Sign in" :title "Sign-in cancelled."
         :lead "You cancelled the sign-in." :rows [app]
         :foot "Nothing was shared with the application. You can close this window."})

      (:retry :support)
      (let [tone (if (= kind :support) :error :warn)
            denied? (= error "access_denied")]
        {:caption (if (onboarding? params) "Your account on" "You were signing in to")
         :eyebrow (cond denied? "Access denied"
                        (onboarding? params) "Setup failed"
                        (= flow "federated_link") "Sign-in methods"
                        :else "Sign-in error")
         :title (cond denied? "Access was denied."
                      (= error "claim_invalid") "This link is used up."
                      (onboarding? params) "Setup failed."
                      (= flow "federated_link") "Linking failed."
                      :else "Sign-in failed.")
         :lead (if denied? (guidance :support) (error-text params))
         :tone tone
         :glyph (get error-glyphs error (if (= tone :error) :circle-alert :triangle-alert))
         :rows [(when error (code-row tone)) app]
         :foot-glyph (if denied? :check :rotate-ccw)
         :foot (cond denied? "You can close this window."
                     (onboarding? params) (guidance :invite)
                     :else (guidance kind))})

      {:caption "Signing in to" :eyebrow "Status" :title "Nothing to show."
       :lead "There is no sign-in result to show." :rows []})))

(defn status
  "Render the status page from a plain params map."
  [{:keys [provider] :as params}]
  (let [params (cond-> params
                 (and provider (not= provider "password")) (assoc :provider (provider-label provider)))
        {:keys [caption eyebrow title lead tone glyph rows foot foot-glyph flare?]} (view params)]
    (assets/document
     {:title (str title " · Synthigy")
      :css "status.css"
      :caption caption
      :flare? flare?}
     [:div {:class (str "sy-card" (when tone (str " tone-" (name tone))))}
      (assets/head {:eyebrow eyebrow :title title :lead lead
                    :tile-glyph glyph :tile-tone tone})
      (assets/receipt rows)
      (assets/foot (assets/note (or foot-glyph :check) (or foot "You can close this window.")))])))

(defn status-params
  [request]
  (let [{:keys [value error error_description user client provider flow user_code]} (:params request)]
    (cond-> {}
      user_code (assoc :user_code user_code)
      value (assoc :value value)
      error (assoc :error error)
      error_description (assoc :error_description error_description)
      user (assoc :user user)
      client (assoc :client client
                    :client_name (:name (iam/get-client-by-key (id/coerce-arg client))))
      provider (assoc :provider provider)
      flow (assoc :flow flow))))

(defn status-handler
  "Ring handler for /oauth/status and /oauth/device/status; always 200 — a
   terminal user-facing outcome, not an API."
  [request]
  (let [params (status-params request)]
    (or (login-page/custom-page-redirect "status.html" params)
        {:status 200
         :headers {"Content-Type" "text/html; charset=utf-8"
                   "Cache-Control" "no-cache, no-store, must-revalidate"}
         :body (str (status params))})))
