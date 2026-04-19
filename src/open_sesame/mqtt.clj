(ns open-sesame.mqtt
  (:require [cheshire.core :as json]
            [clojure.string :as str]
            [open-sesame.db :as db]
            [open-sesame.decision :as decision]
            [taoensso.timbre :as log])
  (:import (java.nio.charset StandardCharsets)
           (java.time Instant)
           (org.eclipse.paho.client.mqttv3 MqttCallback MqttClient
                                           MqttConnectOptions MqttMessage)
           (org.eclipse.paho.client.mqttv3.persist MemoryPersistence)))

(def default-broker-uri "tcp://localhost:1883")
(def default-topic "/devices/#")
(def default-qos 0)
(def command-qos 2)
(def command-publish-max-attempts 2)

(def ^:private nfc-topic-pattern #"^/?devices/([^/]+)/events/nfc$")

(def mqtt-client (atom nil))

(defn- getenv [k]
  (System/getenv k))

(defn- client-id []
  (str "open-sesame-" (System/currentTimeMillis)))

(defn- message->string [^MqttMessage message]
  (String. (.getPayload message) StandardCharsets/UTF_8))

(defn- env-blank->nil [s]
  (when-not (str/blank? s) s))

(defn- parse-int [raw default-value]
  (if-let [value (some-> raw env-blank->nil)]
    (try
      (Integer/parseInt value)
      (catch Exception _
        default-value))
    default-value))

(defn- parse-bool [raw default-value]
  (if-let [value (some-> raw env-blank->nil str/lower-case)]
    (contains? #{"1" "true" "yes" "on"} value)
    default-value))

(defn- bounded-qos [qos]
  (-> qos (max 0) (min 2)))

(defn- parse-json-payload [payload]
  (try
    {:json (json/parse-string payload true)}
    (catch Exception ex
      {:json-error (.getMessage ex)})))

(defn- nfc-topic-device-id [topic]
  (some->> (re-matches nfc-topic-pattern topic)
           second
           env-blank->nil))

(defn- valid-tag-id? [tag-id]
  (and (string? tag-id)
       (not (str/blank? tag-id))))

(defn- valid-iso-8601? [timestamp]
  (when (string? timestamp)
    (try
      (Instant/parse timestamp)
      true
      (catch Exception _
        false))))

(defn- valid-epoch-millis? [timestamp]
  (and (integer? timestamp)
       (<= timestamp Long/MAX_VALUE)
       (>= timestamp Long/MIN_VALUE)))

(defn- validate-nfc-event [json]
  (cond
    (not (map? json))
    {:valid? false :reason :invalid_json}

    (not (contains? json :tag_id))
    {:valid? false :reason :missing_tag_id}

    (not (valid-tag-id? (:tag_id json)))
    {:valid? false :reason :invalid_tag_id}

    (not (contains? json :timestamp))
    {:valid? false :reason :missing_timestamp}

    (or (valid-iso-8601? (:timestamp json))
        (valid-epoch-millis? (:timestamp json)))
    {:valid? true}

    :else
    {:valid? false :reason :invalid_timestamp}))

(defn- do-publish! [client topic message]
  (.publish client topic message))

(defn publish-door-command!
  [{:keys [device-id correlation-id decided-at]}]
  (let [topic (str "devices/" device-id "/commands/door")
        payload (json/generate-string {:action "open"
                                       :correlation_id correlation-id
                                       :decided_at decided-at})
        message (doto (MqttMessage. (.getBytes payload StandardCharsets/UTF_8))
                  (.setQos command-qos)
                  (.setRetained false))]
    (if-let [client @mqtt-client]
      (loop [attempt 1]
        (let [result (try
                       (do-publish! client topic message)
                       {:ok? true}
                       (catch Exception ex
                         {:ok? false :exception ex}))]
          (if (:ok? result)
            (do
              (log/info "MQTT door command published"
                        {:topic topic
                         :qos command-qos
                         :device-id device-id
                         :correlation-id correlation-id
                         :attempt attempt
                         :max-attempts command-publish-max-attempts})
              :published)
            (if (< attempt command-publish-max-attempts)
              (do
                (log/warn (:exception result) "MQTT door command publish retry"
                          {:topic topic
                           :device-id device-id
                           :correlation-id correlation-id
                           :attempt attempt
                           :max-attempts command-publish-max-attempts
                           :reason :publish-exception})
                (recur (inc attempt)))
              (do
                (log/error (:exception result) "MQTT door command publish failed"
                           {:topic topic
                            :device-id device-id
                            :correlation-id correlation-id
                            :attempt attempt
                            :max-attempts command-publish-max-attempts
                            :reason :publish-exception})
                :failed)))))
      (do
        (log/error "MQTT door command publish failed"
                   {:topic topic
                    :device-id device-id
                    :correlation-id correlation-id
                    :reason :mqtt-client-not-running})
        :failed))))

(defn process-message! [{:keys [msg-topic qos retained? payload ignore-retained? received-at]}]
  (let [device-id (nfc-topic-device-id msg-topic)
        nfc-topic? (some? device-id)
        base-log {:topic msg-topic
                  :qos qos
                  :retained retained?}]
    (if (and ignore-retained? retained?)
      (do
        (log/info "MQTT retained message ignored" base-log)
        :ignored)
      (let [{:keys [json json-error]} (parse-json-payload payload)]
        (db/store-mqtt-message!
         {:topic msg-topic
          :qos qos
          :retained retained?
          :payload payload
          :json-payload json
          :json-error json-error
          :received-at received-at})
        (cond
          nfc-topic?
          (let [{:keys [valid? reason]} (validate-nfc-event json)]
            (if valid?
              (let [result (decision/decide {:device-id device-id
                                             :tag-id (:tag_id json)
                                             :timestamp (:timestamp json)})]
                (db/store-audit-event! {:device-id (:device-id result)
                                        :tag-id (:tag-id result)
                                        :event-timestamp (:timestamp result)
                                        :received-at received-at
                                        :decision (:decision result)
                                        :reason (:reason result)
                                        :source-topic msg-topic
                                        :correlation-id (:correlation-id result)
                                        :decided-at (:decided-at result)
                                        :raw-payload payload})
                (if (= :allow (:decision result))
                  (do
                    (publish-door-command! {:device-id (:device-id result)
                                            :correlation-id (:correlation-id result)
                                            :decided-at (:decided-at result)})
                    (log/info "MQTT NFC event allowed" (assoc base-log :decision result)))
                  (log/warn "MQTT NFC event denied" (assoc base-log :decision result)))
                result)
              (do
                (log/warn "MQTT NFC event rejected"
                          (assoc base-log
                                 :device-id device-id
                                 :reason reason
                                 :payload payload
                                 :json-error json-error))
                :processed)))

          json
          (do
            (log/info "MQTT message" (assoc base-log :payload json))
            :processed)

          :else
          (do
            (log/warn "MQTT payload is not valid JSON"
                      (assoc base-log
                             :payload payload
                             :json-error json-error))
            :processed))))))

(defn- mqtt-callback [ignore-retained?]
  (reify MqttCallback
    (connectionLost [_ cause]
      (log/error cause "MQTT connection lost"))
    (messageArrived [_ msg-topic message]
      (let [received-at (java.util.Date.)
            payload (message->string message)]
        (process-message!
         {:msg-topic msg-topic
          :qos (.getQos message)
          :retained? (.isRetained message)
          :payload payload
          :ignore-retained? ignore-retained?
          :received-at received-at})))
    (deliveryComplete [_ _token])))

(defn start! []
  (if @mqtt-client
    (log/info "MQTT listener already running")
    (let [broker-uri (or (getenv "MQTT_BROKER_URI") default-broker-uri)
          topic      (or (getenv "MQTT_TOPIC") default-topic)
          username   (some-> (getenv "MQTT_USERNAME") env-blank->nil)
          password   (some-> (getenv "MQTT_PASSWORD") env-blank->nil)
          qos        (bounded-qos (parse-int (getenv "MQTT_QOS") default-qos))
          ignore-retained? (parse-bool (getenv "MQTT_IGNORE_RETAINED") false)
          client     (MqttClient. broker-uri (client-id) (MemoryPersistence.))
          options    (doto (MqttConnectOptions.)
                       (.setAutomaticReconnect true)
                       (.setCleanSession true))]
      (when username
        (.setUserName options username))
      (when password
        (.setPassword options (.toCharArray password)))
      (.setCallback client (mqtt-callback ignore-retained?))
      (.connect client options)
      (.subscribe client topic qos)
      (reset! mqtt-client client)
      (log/info "MQTT listener started"
                {:broker-uri broker-uri
                 :topic topic
                 :qos qos
                 :auth-enabled (boolean username)
                 :ignore-retained ignore-retained?}))))

(defn stop! []
  (when-let [client @mqtt-client]
    (when (.isConnected client)
      (.disconnect client))
    (.close client)
    (reset! mqtt-client nil)
    (log/info "MQTT listener stopped")))