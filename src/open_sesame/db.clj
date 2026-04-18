(ns open-sesame.db
  (:require [cheshire.core :as json]
            [clojure.edn :as edn]
            [clojure.java.io :as io]
            [datomic.api :as d]
            [taoensso.timbre :as log]))

(def default-datomic-uri "datomic:mem://open-sesame")
(def schema-resource "datomic/schema.edn")

(defonce conn (atom nil))

(defn- getenv [k]
  (System/getenv k))

(defn- datomic-uri []
  (or (getenv "DATOMIC_URI") default-datomic-uri))

(defn- load-schema []
  (when-let [resource (io/resource schema-resource)]
    (-> resource slurp edn/read-string)))

(defn start! []
  (if @conn
    (log/info "Datomic already initialized")
    (let [uri (datomic-uri)]
      (d/create-database uri)
      (let [connection (d/connect uri)
            schema (load-schema)]
        (when (seq schema)
          @(d/transact connection schema))
        (reset! conn connection)
        (log/info "Datomic initialized"
                  {:uri uri :schema-loaded (boolean (seq schema))})))))

(defn stop! []
  (when @conn
    (reset! conn nil)
    (log/info "Datomic connection released")))

(defn store-mqtt-message! [{:keys [topic qos retained payload json-payload json-error received-at]}]
  (if-let [connection @conn]
    (let [tx (cond-> {:mqtt.message/id (str (random-uuid))
                      :mqtt.message/topic topic
                      :mqtt.message/qos (long (or qos 0))
                      :mqtt.message/retained (boolean retained)
                      :mqtt.message/payload-raw payload
                      :mqtt.message/json-valid (boolean json-payload)
                      :mqtt.message/received-at (or received-at (java.util.Date.))}
               json-payload (assoc :mqtt.message/payload-json
                                   (json/generate-string json-payload))
               (some-> json-payload :deviceId) (assoc :mqtt.message/device-id
                                                      (str (:deviceId json-payload)))
               json-error (assoc :mqtt.message/json-error json-error))]
      (try
        @(d/transact connection [tx])
        true
        (catch Exception ex
          (log/error ex "Failed to store MQTT message in Datomic" {:topic topic})
          false)))
    (do
      (log/warn "Skipping MQTT persistence because Datomic is not initialized")
      false)))