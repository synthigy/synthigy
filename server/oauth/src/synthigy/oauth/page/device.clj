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

(ns synthigy.oauth.page.device
  "Device activation page: code entry, then confirmation of a code that arrived in the link."
  (:require
   [clojure.string :as str]
   [synthigy.oauth.page.assets :as assets]))

(def errors
  "Every `::error` device_code.clj hands the page, as [status-line code, message]."
  {:expired                   ["code_expired" "This code has expired. Get a new one on your device."]
   :malicous-code             ["code_mismatch" "This code doesn't match the sign-in. Enter it again."]
   :malicous-ip               ["host_mismatch" "This code can't be entered from this network."]
   :malicious-user-agent      ["agent_mismatch" "This code can't be entered from this app."]
   :not-available             ["code_unknown" "This code doesn't exist. Check your device and try again."]
   :device-code/not-available ["code_unknown" "This code doesn't exist. Check your device and try again."]
   :no-confirm-session        ["session_expired" "Your confirmation timed out. Enter the code again."]
   :unknown-action            ["unknown_action" "Something went wrong. Try again."]})

(def fallback-error ["error" "Something went wrong. Try again."])

(def code-errors
  #{:expired :malicous-code :not-available :device-code/not-available})

(def code-length 8)

(defn code-chars
  [user-code]
  (vec (take code-length (str/replace (str/upper-case (str user-code)) #"[^A-Z0-9]" ""))))

(defn dashed
  [chars]
  (let [v (apply str chars)]
    (if (> (count v) 4) (str (subs v 0 4) "-" (subs v 4)) v)))

(defn code-box
  [chars readonly? invalid? i]
  [:input (cond-> {:class "code-box"
                   :type "text"
                   :value (str (get chars i ""))
                   :maxlength 1
                   :inputmode "text"
                   :autocomplete "off"
                   :autocapitalize "characters"
                   :autocorrect "off"
                   :spellcheck "false"
                   :aria-label (str "Character " (inc i))}
            readonly? (assoc :readonly true :tabindex "-1")
            invalid? (assoc :aria-invalid "true"))])

(def hints
  "Errors the person fixes somewhere else; the foot says where."
  {:malicous-ip "Use the device's network, then try again."
   :malicious-user-agent "Open it in the browser the device opened."})

(defn code-field
  [chars readonly? invalid? slot]
  (let [box (partial code-box chars readonly? invalid?)]
    [:div.sy-field
     [:div.sy-label-row
      [:span.sy-label {:id "code-label"} "Device code"]
      [:span.sy-slot [:span.sy-slot-text {:id "code-slot"} slot]]]
     [:div.sy-otp {:role "group" :aria-labelledby "code-label"}
      [:div.sy-otp-group (map box (range 0 4))]
      [:span.sy-otp-sep {:aria-hidden "true"}]
      [:div.sy-otp-group (map box (range 4 code-length))]]]))

(defn expired-card
  [code text]
  [:div.sy-card.tone-warn
   (assets/head {:eyebrow "Session expired"
                 :title "Timed out."
                 :tile-glyph :timer-off
                 :tile-tone :warn
                 :lead (str/replace text "Enter the code again." "Nothing was connected.")})
   (assets/receipt [["Error" code "sy-code tone-warn"]])
   [:a.sy-btn.sy-btn--primary {:href "/oauth/device/activate"}
    [:span.sy-btn-label "Enter the code again"]
    [:span.sy-btn-glyph (assets/icon :arrow-right)]]
   (assets/foot (assets/note :shield "Only enter codes from your own devices.") "RFC 8628")])

(defn authorize
  "Device activation page: editable code boxes, or the read-only code to confirm when `::complete?`."
  ([] (authorize nil))
  ([{error :synthigy.oauth.device-code/error
     user-code :synthigy.oauth.device-code/user-code
     client-name :synthigy.oauth.device-code/client-name
     complete? :synthigy.oauth.device-code/complete?}]
   (let [chars (code-chars user-code)
         [code text] (when error (get errors error fallback-error))]
     (assets/document
      {:title (str (if complete? "Confirm device" "Connect a device") " · Synthigy")
       :css "device.css"
       :caption "Device will connect to"
       :scripts ["/oauth/js/device.js"]}
      (cond
        (= error :no-confirm-session)
        (expired-card code text)

        complete?
        [:div.sy-card
         (assets/head {:eyebrow "Confirm device"
                       :title "Is this your device?"
                       :voice-id "voice"
                       :lead "The code must match the one on its screen."})
         ;; never post to the page's own URL — a stray ?action= there would win over the pressed button
         [:form.sy-form {:method "post" :action "/oauth/device/activate" :id "device-form" :data-sy-busy ""}
          [:input {:type "hidden" :name "user_code" :value user-code}]
          (code-field chars true false "matches?")
          (assets/receipt [["App" client-name]])
          [:div.sy-actions
           (assets/button {:tone :secondary :label "Not mine"} {:name "action" :value "cancel"})
           (assets/button {:label "Confirm" :glyph :check} {:name "action" :value "confirm"})]]
         (assets/foot (assets/note :shield "Didn't start this? Choose Not mine.") "RFC 8628")]

        :else
        [:div.sy-card
         (assets/head {:eyebrow "Device sign-in"
                       :title "Connect a device."
                       :voice-id "voice"
                       :lead "Enter the code shown on your device."
                       :text text})
         ;; never drop :action — a ?user_code= left in the URL would win over the typed code
         [:form.sy-form {:method "post"
                         :action "/oauth/device/activate"
                         :id "device-form"
                         :data-sy-busy ""}
          [:input {:type "hidden" :name "user_code" :id "user_code" :value (dashed chars)}]
          (code-field chars false (contains? code-errors error)
                      (or code (str (count chars) " / " code-length)))
          (assets/button {:label "Continue" :glyph :arrow-right})]
         (assets/foot (assets/note :shield (or (hints error) "Only codes from a device you're holding."))
                      "RFC 8628")])))))
