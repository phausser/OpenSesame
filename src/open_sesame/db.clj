(ns open-sesame.db
  (:require [cheshire.core :as json]
            [clojure.edn :as edn]
            [clojure.java.io :as io]
            [clojure.string :as str]
            [datomic.client.api :as d]
            [taoensso.timbre :as log]))

(def default-datomic-storage-dir ".datomic/local")
(def default-datomic-system "open-sesame")
(def default-datomic-db-name "open-sesame")
(def schema-resource "datomic/schema.edn")

(def conn (atom nil))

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

(defn store-audit-event! [{:keys [device-id tag-id event-timestamp received-at
                                  decision reason source-topic correlation-id
                                  decided-at raw-payload]}]
  (if-let [connection @conn]
    (let [tx {:audit.event/id (random-uuid)
              :audit.event/device-id device-id
              :audit.event/tag-id tag-id
              :audit.event/event-timestamp (str event-timestamp)
              :audit.event/received-at (or received-at (java.util.Date.))
              :audit.event/decision (name decision)
              :audit.event/reason (name reason)
              :audit.event/source-topic source-topic
              :audit.event/correlation-id correlation-id
              :audit.event/decided-at decided-at
              :audit.event/raw-payload raw-payload}]
      (try
        (d/transact connection {:tx-data [tx]})
        true
        (catch Exception ex
          (log/warn ex "Failed to store audit event in Datomic"
                    {:device-id device-id :correlation-id correlation-id})
          false)))
    (do
      (log/warn "Skipping audit event persistence because Datomic is not initialized")
      false)))

(defn- parse-json-safe [raw]
  (when raw
    (try
      (json/parse-string raw true)
      (catch Exception _
        raw))))

(defn- valid-id? [value]
  (and (string? value)
       (not (str/blank? value))))

(defn is-authorized? [device-id tag-id]
  (if-let [connection @conn]
    (if (and (valid-id? device-id) (valid-id? tag-id))
      (try
        (let [rows (d/q {:query '[:find ?rule
                                  :in $ ?device-id ?tag-id
                                  :where
                                  [?rule :access.rule/device-id ?device-id]
                                  [?rule :access.rule/tag-id ?tag-id]
                                  [?rule :access.rule/active true]]
                         :args [(d/db connection) device-id tag-id]})]
          (boolean (seq rows)))
        (catch Exception ex
          (log/error ex "Failed to query authorization rule"
                     {:device-id device-id :tag-id tag-id})
          false))
      (do
        (log/warn "Skipping authorization query because inputs are invalid"
                  {:device-id device-id :tag-id tag-id})
        false))
    (do
      (log/warn "Skipping authorization query because Datomic is not initialized")
      false)))

(defn access-rule-active-flags [device-id tag-id]
  (if-let [connection @conn]
    (if (and (valid-id? device-id) (valid-id? tag-id))
      (try
        (let [rows (d/q {:query '[:find ?active
                                  :in $ ?device-id ?tag-id
                                  :where
                                  [?rule :access.rule/device-id ?device-id]
                                  [?rule :access.rule/tag-id ?tag-id]
                                  [?rule :access.rule/active ?active]]
                         :args [(d/db connection) device-id tag-id]})]
          (mapv first rows))
        (catch Exception ex
          (log/error ex "Failed to query access rule facts"
                     {:device-id device-id :tag-id tag-id})
          []))
      (do
        (log/warn "Skipping access rule facts query because inputs are invalid"
                  {:device-id device-id :tag-id tag-id})
        []))
    (do
      (log/warn "Skipping access rule facts query because Datomic is not initialized")
      [])))

(defn create-access-rule!
  ([device-id tag-id]
   (create-access-rule! device-id tag-id true))
  ([device-id tag-id active]
   (if-let [connection @conn]
     (if (and (valid-id? device-id)
              (valid-id? tag-id)
              (boolean? active))
       (let [tx {:access.rule/id (random-uuid)
                 :access.rule/device-id device-id
                 :access.rule/tag-id tag-id
                 :access.rule/active active}]
         (try
           (d/transact connection {:tx-data [tx]})
           true
           (catch Exception ex
             (log/error ex "Failed to store access rule in Datomic"
                        {:device-id device-id :tag-id tag-id :active active})
             false)))
       (do
         (log/warn "Skipping access rule creation because inputs are invalid"
                   {:device-id device-id :tag-id tag-id :active active})
         false))
     (do
       (log/warn "Skipping access rule creation because Datomic is not initialized")
       false))))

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

(defn list-audit-events [limit]
  (if-let [connection @conn]
    (let [safe-limit (-> (or limit 50) (max 1) (min 500))
          rows (d/q {:query '[:find
                              (pull ?e [:audit.event/id
                                        :audit.event/device-id
                                        :audit.event/tag-id
                                        :audit.event/event-timestamp
                                        :audit.event/received-at
                                        :audit.event/decision
                                        :audit.event/reason
                                        :audit.event/source-topic
                                        :audit.event/correlation-id
                                        :audit.event/decided-at
                                        :audit.event/raw-payload])
                              ?decided-at
                              :in $
                              :where
                              [?e :audit.event/decided-at ?decided-at]]
                     :args [(d/db connection)]})]
      (->> rows
           (sort-by (fn [[_ decided-at]] decided-at) #(compare %2 %1))
           (take safe-limit)
           (mapv first)))
    []))
