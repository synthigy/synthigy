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

(ns synthigy.oauth.page.login
  (:require
    [clojure.string :as str]
    [ring.util.codec :as codec]
    [synthigy.oauth.authorization-code :as ac]
    [synthigy.oauth.core :as core]
    [synthigy.oauth.device-code :as dc]
    [synthigy.oauth.federated.registry :as registry]
    [synthigy.oauth.page.assets :as assets]))

(defn label-row
  [id label slot]
  [:div.sy-label-row
   [:label.sy-label {:for id} label]
   [:span.sy-slot slot]])

(defn text-field
  [{:keys [id label slot] :as attrs}]
  [:div.sy-field
   (label-row id label slot)
   [:div.sy-control
    [:input.sy-input (dissoc attrs :label :icon :slot)]]])

(defn password-field
  "Password input with a reveal toggle; the label row's slot holds the Caps Lock tag over any `slot` text."
  [{:keys [id label slot] :as attrs}]
  [:div.sy-field
   (label-row id label
              (list (when slot [:span.sy-slot-text slot])
                    [:span.sy-tag {:data-sy-caps id} "Caps Lock"]))
   [:div.sy-control
    [:input.sy-input (-> attrs (dissoc :label :icon :slot) (assoc :type "password"))]
    [:button.sy-input-btn {:type "button"
                           :data-sy-reveal id
                           :aria-label "Show password"
                           :aria-pressed "false"}
     (assets/icon :eye "when-hidden")
     (assets/icon :eye-off "when-shown")]]])

(defn submit-button [label]
  (assets/button {:label label :glyph :arrow-right}))

(defn branded?
  [{:keys [provider]}]
  (contains? assets/brand-icons provider))

(defn provider-buttons
  "Federated sign-in: one to three brands with names, four or more as icons, custom OIDC providers as labelled rows."
  [providers href-fn]
  (let [brands (filter branded? providers)
        custom (remove branded? providers)
        named? (<= (count brands) 3)]
    [:div.sy-fed
     (when (seq brands)
       [:div {:class (str "sy-fed-brands" (when-not named? " is-icons"))
              :style (str "--n:" (count brands))}
        (for [{:keys [label] :as p} brands]
          [:a.sy-btn.sy-btn--secondary.sy-fed-btn
           (cond-> {:href (href-fn p)}
             (not named?) (assoc :title (str "Continue with " label) :aria-label (str "Continue with " label)))
           (assets/provider-mark p)
           (when named? [:span.sy-btn-label label])])])
     (for [{:keys [label] :as p} custom]
       [:a.sy-btn.sy-btn--secondary.sy-fed-row {:href (href-fn p)}
        (assets/provider-mark p)
        [:span.sy-btn-label "Continue with " label]])]))

(defn divider []
  [:div.sy-divider [:span "or"]])

(defn federated-buttons
  "\"Continue with X\" per active federation provider, carrying the same opaque `state` the login page was handed."
  [raw-state]
  (when raw-state
    (when-let [providers (seq (registry/list-providers))]
      (list
        (divider)
        (provider-buttons
          providers
          (fn [{:keys [name]}]
            (str "/oauth/federated/start?"
                 (codec/form-encode {:provider name :state raw-state}))))))))

(def federated-errors
  "Codes `oauth.federated` redirects back here with, in words."
  {"idp_access_denied"     "Sign-in was cancelled. Try again, or use your password."
   "idp_consent_required"  "Sign-in was cancelled. Try again, or use your password."
   "idp_login_required"    "Sign-in was cancelled. Try again, or use your password."
   "idp_interaction_required" "Sign-in was cancelled. Try again, or use your password."
   "provider_unknown"      "That sign-in method is no longer available."
   "provider_disabled"     "That sign-in method is switched off."
   "provider_unsupported"  "Could not reach that provider. Try again."
   "token_invalid"         "That provider's response could not be verified."
   "no_code"               "That provider sent no authorization code."
   "state_invalid"         "That sign-in link expired. Try again."
   "expired_code"          "This sign-in took too long. Start again from the app."
   "not_linked"            "That account isn't linked here. Use another method."
   "email_exists"          "An account already uses that email address."
   "provision_failed"      "Could not create an account from that provider."
   "callback_error"        "Something went wrong signing in. Try again."})

(defn error-text
  "Render an error however it arrived: a keyword from the password POST, or a
   federated code from a `?error=` redirect."
  [error]
  (cond
    (nil? error) ""
    (keyword? error) (case error
                       :credentials "Wrong username or password."
                       :already-authorized "This device is already authorized."
                       "Something went wrong. Try again.")
    :else (or (federated-errors (str error))
              (when (str/starts-with? (str error) "idp_")
                (str "The provider refused: "
                     (str/replace (subs (str error) 4) "_" " ") "."))
              "Could not sign in. Try again.")))


(def done-text
  {"password" "Password changed. Sign in with your new password."})

(def credential-errors #{:credentials})

(def account-errors
  "Federated codes that mean this way in won't work, so the title asks for another."
  #{"not_linked" "email_exists" "provision_failed" "identity_already_linked"})

(defn login-html
  [{error     :synthigy.oauth.login/error
    done      :synthigy.oauth.login/done
    username  :synthigy.oauth.login/username
    raw-state :synthigy.oauth.login/raw-state
    {:keys [authorization-code device-code flow]} :synthigy.oauth.login/state}]
  (let [client (cond
                 authorization-code (ac/get-code-client authorization-code)
                 device-code (dc/get-code-client device-code))
        client-name (not-empty (str (:name client)))
        account? (= "account" flow)
        invalid (when (credential-errors error) "true")
        notice (done-text (str done))
        [tone text] (cond
                      error [:error (error-text error)]
                      notice [:success notice]
                      (nil? raw-state) [:warn "Open this page from the app you are signing in to."])]
    (assets/document
      {:title (str "Sign in · " (or client-name "Synthigy"))
       :css "login.css"
       :caption "You are signing in to"
       :scripts ["/oauth/js/login.js"]}
      [:div.sy-card
       (assets/head {:eyebrow "Sign in"
                     :title (cond
                              (credential-errors error) "Try that again."
                              (account-errors (str error)) "Try another way."
                              :else "Welcome back.")
                     :voice-id "voice"
                     :tone tone
                     :text text
                     :lead (cond
                             client-name (list "Continue to " [:b client-name])
                             account? (list "Continue to " [:b "your account"])
                             :else "Enter your credentials to continue.")})
       [:form.sy-form {:method "post" :data-sy-busy ""}
        (text-field
          {:id "username"
           :name "username"
           :label "Username"
           :value (or username
                      (some-> authorization-code ac/get-code-request :login_hint core/login-hint)
                      "")
           :autocomplete "username"
           :autocapitalize "off"
           :spellcheck "false"
           :aria-invalid invalid})
        (password-field
          {:id "password"
           :name "password"
           :label "Password"
           :autocomplete "current-password"
           :autocorrect "off"
           :spellcheck "false"
           :aria-invalid invalid})
        (submit-button "Sign in")]
       (federated-buttons raw-state)
       (when (or authorization-code device-code)
         (assets/foot
           (when raw-state
             [:a.sy-link.sy-cancel
              {:href (str "/oauth/login?" (codec/form-encode {:state raw-state :cancel 1}))}
              (assets/icon :x)
              [:span "Cancel this sign-in"]])
           (if device-code "RFC 8628" "OAuth 2.1 · PKCE")))])))

(defn claim-html
  "Onboarding claim page: the invited user finishes the account `token` targets
   by linking an IdP or setting a password, whichever `providers`/`password?` allow."
  [token providers password? & [error]]
  (assets/document
    {:title "Set up your account · Synthigy"
     :css "login.css"
     :caption "Your account on"
     :scripts ["/oauth/js/login.js"]}
    [:div.sy-card
     (assets/head {:eyebrow "Invitation"
                   :title "Set up your account."
                   :voice-id "claim-msg"
                   :lead "Choose how you'll sign in from now on."
                   :text error})
     (when password?
       [:form.sy-form {:method "post"
                       :action "/oauth/claim/password"
                       :id "claim-password-form"
                       :data-sy-busy ""}
        [:input {:type "hidden" :name "token" :value token}]
        (password-field
          {:id "claim-password"
           :name "password"
           :label "New password"
           :slot "8+ characters"
           :placeholder "Choose a password"
           :autocomplete "new-password"
           :autocorrect "off"
           :spellcheck "false"})
        (password-field
          {:id "claim-password-confirm"
           :label "Confirm password"
           :placeholder "Repeat it"
           :autocomplete "new-password"
           :autocorrect "off"
           :spellcheck "false"})
        (submit-button "Set password")])
     (when (seq providers)
       (list
         (when password? (divider))
         (provider-buttons
           providers
           (fn [{:keys [name]}]
             (str "/oauth/federated/start?"
                  (codec/form-encode {:provider name :mode "claim" :state token}))))))
     (assets/foot (assets/note :ticket "This invitation works once.") "One-time link")]))
