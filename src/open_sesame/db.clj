(ns open-sesame.db
  (:require [cheshire.core :as json]
            [clojure.edn :as edn]
            [clojure.java.io :as io]
            [datomic.client.api :as d]
            [taoensso.timbre :as log]))

(def default-datomic-storage-dir ".datomic/local")
(def default-datomic-system "open-sesame")
(def default-datomic-db-name "open-sesame")
(def schema-resource "datomic/schema.edn")

(defonce conn (atom nil))

(defn- getenv [k]
  (System/getenv k))

(defn- datomic-storage-dir []
  (or (getenv "DATOMIC_STORAGE_DIR") default-datomic-storage-dir))

(defn- datomic-system []
  (or (getenv "DATOMIC_SYSTEM") default-datomic-system))

(defn- datomic-db-name []
  (or (getenv "DATOMIC_DB_NAME") default-datomic-db-name))

(defn- ensure-storage-dir! [storage-dir]
  (let [dir (io/file storage-dir)]
    (when-not (.exists dir)
      (.mkdirs dir))
    (.getAbsolutePath dir)))

(defn- load-schema []
  (when-let [resource (io/resource schema-resource)]
    (-> resource slurp edn/read-string)))

(defn start! []
  (if @conn
    (log/info "Datomic already initialized")
    (let [storage-dir (datomic-storage-dir)
          system (datomic-system)
          db-name (datomic-db-name)
          storage-dir-abs (ensure-storage-dir! storage-dir)
          client (d/client {:server-type :datomic-local
                            :system system
                            :storage-dir storage-dir-abs})
          _ (d/create-database client {:db-name db-name})
          connection (d/connect client {:db-name db-name})
          schema (load-schema)]
      (when (seq schema)
        (d/transact connection {:tx-data schema}))
      (reset! conn connection)
      (log/info "Datomic initialized"
                {:server-type :datomic-local
                 :storage-dir storage-dir-abs
                 :system system
                 :db-name db-name
                 :schema-loaded (boolean (seq schema))}))))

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
        (d/transact connection {:tx-data [tx]})
        true
        (catch Exception ex
          (log/error ex "Failed to store MQTT message in Datomic" {:topic topic})
          false)))
    (do
      (log/warn "Skipping MQTT persistence because Datomic is not initialized")
      false)))

(defn- parse-json-safe [raw]
  (when raw
    (try
      (json/parse-string raw true)
      (catch Exception _
        raw))))

(defn list-mqtt-messages [limit]
  (if-let [connection @conn]
    (let [safe-limit (-> (or limit 50) (max 1) (min 500))
          rows (d/q {:query '[:find
                              (pull ?e [:mqtt.message/id
                                        :mqtt.message/topic
                                        :mqtt.message/qos
                                        :mqtt.message/retained
                                        :mqtt.message/payload-raw
                                        :mqtt.message/payload-json
                                        :mqtt.message/device-id
                                        :mqtt.message/json-valid
                                        :mqtt.message/json-error
                                        :mqtt.message/received-at])
                              ?received-at
                              :in $
                              :where
                              [?e :mqtt.message/received-at ?received-at]]
                     :args [(d/db connection)]})]
      (->> rows
           (sort-by (fn [[_ received-at]] (.getTime ^java.util.Date received-at)) >)
           (take safe-limit)
           (mapv (fn [[entity _]]
                   (cond-> entity
                     (:mqtt.message/payload-json entity)
                     (update :mqtt.message/payload-json parse-json-safe))))))
    []))