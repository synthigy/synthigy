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

(ns synthigy.oauth.page.logout
  "Sign-out confirmation for a logout request that carries no id_token_hint, and the signed-out page."
  (:require
   [synthigy.oauth.page.assets :as assets]))

(defn html-response
  [body]
  {:status 200
   :headers {"Content-Type" "text/html; charset=utf-8"
             "Cache-Control" "no-store"
             "Referrer-Policy" "no-referrer"}
   :body (str body)})

(defn confirm-html
  [fields client-name]
  (assets/document
   {:title "Sign out · Synthigy"
    :css "status.css"
    :caption "You are signed in to"}
   [:div.sy-card
    (assets/head {:eyebrow "Sign out"
                  :title "Sign out?"
                  :lead (if client-name
                          (list [:b client-name] " asked to end your session on this server.")
                          "An application asked to end your session on this server.")})
    [:form.sy-form {:method "post" :action "/oauth/logout" :data-sy-busy ""}
     (for [[k v] fields
           :when (not-empty v)]
       [:input {:type "hidden" :name (name k) :value v}])
     [:div.sy-actions
      [:button.sy-btn.sy-btn--secondary {:type "button" :data-sy-stay ""}
       [:span.sy-btn-label "Stay signed in"]]
      (assets/button {:label "Sign out" :glyph :log-out})]]
    (assets/foot (assets/note :x "If you didn't ask to sign out, close this window and stay signed in."))]))

(defn confirm-page
  [fields client-name]
  (html-response (confirm-html fields client-name)))

(defn signed-out-html
  [{:keys [client-name user]}]
  (assets/document
   {:title "Signed out · Synthigy"
    :css "status.css"
    :caption "Signed out of"}
   [:div.sy-card
    (assets/head {:eyebrow "Session ended"
                  :title "Signed out."
                  :lead "Your session on this server has ended."})
    (assets/receipt [["App" client-name] ["Signed out" user]])
    (assets/foot (assets/note :check "You can close this window."))]))

(defn signed-out-page
  [info]
  (html-response (signed-out-html info)))
