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

(ns synthigy.server.console.pages.login
  (:require
   [ring.util.codec :as codec]
   [synthigy.oauth.federated.registry :as registry]
   [synthigy.oauth.page.assets :as assets]
   [synthigy.oauth.page.login :as oauth.login]))

(defn render
  [& [{:keys [error tone username invalid? logged-out?]}]]
  (str
   (assets/document
    {:title "Sign in · Console"
     :css "login.css"
     :caption "You are signing in to"
     :scripts ["/oauth/js/login.js"]}
    [:div.sy-card
     (assets/head {:eyebrow "Console"
                   :title (if invalid? "Try that again." "Welcome back.")
                   :voice-id "voice"
                   :tone tone
                   :text error
                   :lead (list "Continue to " [:b "Console"])})
     [:form.sy-form {:method "post" :data-sy-busy ""}
      (oauth.login/text-field
       {:id "username"
        :name "username"
        :label "Username"
        :value (or username "")
        :autocomplete "username"
        :autocapitalize "off"
        :spellcheck "false"
        :aria-invalid (when invalid? "true")})
      (oauth.login/password-field
       {:id "password"
        :name "password"
        :label "Password"
        :autocomplete "current-password"
        :autocorrect "off"
        :spellcheck "false"
        :aria-invalid (when invalid? "true")})
      (oauth.login/submit-button "Sign in")]
     (when-let [providers (seq (registry/list-providers))]
       (list
        (oauth.login/divider)
        (oauth.login/provider-buttons
         providers
         (fn [{:keys [name]}]
           (str "/oauth/federated/start?"
                (codec/form-encode
                 (cond-> {:provider name :mode "console"}
                   logged-out? (assoc :prompt "select_account"))))))))])))
