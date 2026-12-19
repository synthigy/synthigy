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

(ns synthigy.server.admission
  "A fair gate in front of database-bound routes: requests run in arrival order; 503 only when the estimated wait exceeds the budget."
  (:require
   [synthigy.db :as db]
   [synthigy.json :as json])
  (:import
   [java.util.concurrent ConcurrentHashMap Semaphore TimeUnit]
   [java.util.concurrent.atomic AtomicBoolean AtomicInteger AtomicLong]
   [java.util.function BiFunction]))

(def wait-ms 10000)

(def budget-ms 5000)

(def fallback-permits 40)

(def heavy-ms 25.0)

(def client-share 4)

(def ^:dynamic *door* nil)

(defn busy-response
  ([] (busy-response 1))
  ([retry-after-s]
   {:status 503
    :headers {"Content-Type" "application/json"
              "Retry-After" (str retry-after-s)}
    :body (json/write-str {:error {:code "SERVER_BUSY"
                                   :message "The server is busy; retry shortly"
                                   :retryable true}})}))

(defn pool-size [datasource]
  (when datasource
    (try (.getMaximumPoolSize datasource)
         (catch Exception _ nil))))

(defn make-gate
  "`permits` requests run at once; the rest wait in arrival order while their estimated wait stays within the budget."
  ([permits] (make-gate permits (* 64 permits)))
  ([permits max-waiting]
   {:semaphore (Semaphore. (int permits) true)
    :permits permits
    :waiting (AtomicInteger. 0)
    :max-waiting max-waiting
    :service-ns (AtomicLong. 0)}))

(defn estimated-wait-ms
  "How long the request at queue `position` should wait, from the running average time a request holds a slot."
  [{:keys [permits ^AtomicLong service-ns]} position]
  (/ (* (double position) (.get service-ns)) (* (double permits) 1e6)))

(defn record-service!
  [{:keys [^AtomicLong service-ns]} ns]
  (let [old (.get service-ns)]
    (.set service-ns (if (zero? old) ns (+ old (quot (- ns old) 16))))))

(defonce gate (atom nil))

(defonce heavy-gate (atom nil))

(defn pool-gate
  "The gate held in atom `a`, sized by `permits-of` the current database pool size (nil when unknown); a new pool gets a new gate."
  [a permits-of]
  (let [ds (some-> db/*db* :datasource)
        current? #(and % (identical? ds (:datasource %)))]
    (or (when (current? @a) @a)
        (let [fresh (assoc (make-gate (permits-of (pool-size ds))) :datasource ds)]
          (swap! a #(if (current? %) % fresh))))))

(defn the-gate
  "The door: every database-bound request, at twice the database pool."
  []
  (pool-gate gate #(if % (* 2 %) fallback-permits)))

(defn the-heavy-gate
  "The heavy lane: half the database pool, so the other half is always left for light requests."
  []
  (pool-gate heavy-gate #(if % (max 1 (quot % 2)) (quot fallback-permits 4))))

(defn enter?
  ([gate wait-ms budget-ms] (enter? gate 1 wait-ms budget-ms))
  ([{:keys [^Semaphore semaphore ^AtomicInteger waiting max-waiting] :as gate} n wait-ms budget-ms]
   (try
     (or (.tryAcquire semaphore (int n) 0 TimeUnit/MILLISECONDS)
         (let [position (.incrementAndGet waiting)]
           (try
             (boolean (and (<= position max-waiting)
                           (<= (estimated-wait-ms gate position) budget-ms)
                           (.tryAcquire semaphore (int n) (long wait-ms) TimeUnit/MILLISECONDS)))
             (finally (.decrementAndGet waiting)))))
     (catch InterruptedException _ false))))

(defn retry-after-s
  [{:keys [^AtomicInteger waiting] :as gate}]
  (-> (estimated-wait-ms gate (inc (.get waiting))) (/ 1000) Math/ceil long (max 1) (min 10)))

(defn admit
  "Run `handler` once `gate` lets the request in within `wait-ms`; answer busy at once when the estimated wait exceeds `budget-ms`."
  ([gate wait-ms handler request] (admit gate wait-ms budget-ms handler request))
  ([gate wait-ms budget-ms handler request] (admit gate 1 wait-ms budget-ms handler request))
  ([gate n wait-ms budget-ms handler request]
   (if (enter? gate n wait-ms budget-ms)
     (let [t0 (System/nanoTime)
           held (AtomicBoolean. true)]
       (try (binding [*door* {:gate gate :held held}]
              (handler request))
            (finally
              (when (.compareAndSet held true false)
                (record-service! gate (- (System/nanoTime) t0))
                (.release ^Semaphore (:semaphore gate) (int n))))))
     (busy-response (retry-after-s gate)))))

(defn leave-door!
  "Gives the running request's door slot back, at most once."
  []
  (when-let [{:keys [gate ^AtomicBoolean held]} *door*]
    (when (.compareAndSet held true false)
      (.release ^Semaphore (:semaphore gate)))))

(defonce in-flight (ConcurrentHashMap.))

(defonce heavy-in-flight (ConcurrentHashMap.))

(def ^:dynamic *client* nil)

(def ^BiFunction add (reify BiFunction (apply [_ a b] (+ (long a) (long b)))))

(defn contended?
  [{:keys [^Semaphore semaphore ^AtomicInteger waiting]}]
  (or (pos? (.get waiting)) (zero? (.availablePermits semaphore))))

(defn client-cap
  [gate]
  (max 1 (quot (:permits gate) client-share)))

(defn admit-share
  "Runs `handler` through `gate` holding `n` slots as `client`, counted in `counts`: while the gate is contended, a client already holding its quarter is refused."
  [gate ^ConcurrentHashMap counts client n handler request]
  (let [client (or client ::unknown)
        k (long (.merge counts client (long n) add))]
    (try
      (if (and (> k (client-cap gate)) (> k (long n)) (contended? gate))
        (busy-response (retry-after-s gate))
        (binding [*client* client]
          (admit gate n wait-ms budget-ms handler request)))
      (finally
        (.computeIfPresent counts client (reify BiFunction (apply [_ _ v] (let [x (- (long v) (long n))] (when (pos? x) x)))))))))

(defn admit-as
  "Runs `handler` through the door as `client`: while the door is contended, one client has at most a quarter of it in flight."
  ([client handler request] (admit-as (the-gate) client handler request))
  ([gate client handler request] (admit-share gate in-flight client 1 handler request)))

(defn heavy
  "Runs `handler` in the heavy lane holding one slot per heavy read, at most the whole lane; the door slot goes back first."
  ([handler request] (heavy 1 handler request))
  ([n handler request]
   (leave-door!)
   (let [gate (the-heavy-gate)]
     (admit-share gate heavy-in-flight *client* (min (max 1 n) (:permits gate)) handler request))))

(defn wrap
  "Ring handler that admits requests through the shared gate."
  [handler]
  (fn [request]
    (admit (the-gate) wait-ms handler request)))
