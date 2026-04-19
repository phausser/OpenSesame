(ns open-sesame.handler
  (:require [open-sesame.db :as db]
            [ring.util.codec :as codec]))

(defn- parse-positive-int [raw default-value]
  (if raw
    (try
      (let [value (Integer/parseInt raw)]
        (if (pos? value) value default-value))
      (catch Exception _
        default-value))
    default-value))

(defn- query-param [req k]
  (when-let [query-string (:query-string req)]
    (get (codec/form-decode query-string) k)))

(defn health [_req]
  {:status 200
   :body   {:status "ok"}})

(defn echo [req]
  {:status 200
   :body   (:body-params req)})

(defn mqtt-messages [req]
  (let [limit (parse-positive-int (query-param req "limit") 50)
        messages (db/list-mqtt-messages limit)]
    {:status 200
     :body {:count (count messages)
            :limit limit
            :messages messages}}))

(defn audit-events [req]
  (let [limit (parse-positive-int (query-param req "limit") 50)
        events (db/list-audit-events limit)]
    {:status 200
     :body {:count (count events)
            :limit limit
            :events events}}))
