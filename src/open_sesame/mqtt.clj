(ns open-sesame.mqtt
  (:require [cheshire.core :as json]
            [clojure.java.io :as io]
            [clojure.string :as str]
            [open-sesame.auth :as auth]
            [open-sesame.db :as db]
            [open-sesame.decision :as decision]
            [taoensso.timbre :as log])
  (:import (java.nio.charset StandardCharsets)
           (java.security KeyStore)
           (java.security.cert CertificateFactory)
           (java.time Instant)
           (javax.net.ssl SSLContext TrustManagerFactory)
           (org.eclipse.paho.client.mqttv3 MqttCallback MqttClient
                                           MqttConnectOptions MqttMessage)
           (org.eclipse.paho.client.mqttv3.persist MemoryPersistence)))

(def default-broker-uri "tcp://localhost:1883")
(def default-secure-broker-uri "ssl://localhost:8883")
(def default-topic "/devices/#")
(def default-tls-protocol "TLSv1.3")
(def default-ca-cert-path "docker/mosquitto/certs/ca.crt")
(def default-qos 0)
(def command-qos 2)
(def command-publish-max-attempts 2)
(def hmac-secret-separator #",")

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

(declare bounded-qos)

(defn- mqtt-tls-enabled? []
  (parse-bool (getenv "MQTT_TLS_ENABLED") false))

(defn- mqtt-broker-uri [tls-enabled?]
  (or (some-> (getenv "MQTT_BROKER_URI") env-blank->nil)
      (if tls-enabled?
        default-secure-broker-uri
        default-broker-uri)))

(defn- mqtt-topic-filter []
  (or (some-> (getenv "MQTT_TOPIC") env-blank->nil)
      default-topic))

(defn- mqtt-ca-cert-path []
  (or (some-> (getenv "MQTT_CA_CERT_PATH") env-blank->nil)
      default-ca-cert-path))

(defn- parse-hmac-secrets [raw]
  (->> (str/split (or raw "") hmac-secret-separator)
       (keep (fn [entry]
               (let [[device-id secret] (mapv str/trim (str/split entry #":" 2))]
                 (when (and (not (str/blank? device-id))
                            (not (str/blank? secret)))
                   [device-id secret]))))
       (into {})))

(defn- mqtt-hmac-config []
  (let [enabled? (parse-bool (getenv "MQTT_HMAC_ENABLED") false)]
    {:enabled? enabled?
     :secrets (if enabled?
                (parse-hmac-secrets (getenv "MQTT_HMAC_SECRETS"))
                {})}))

(defn- validate-hmac-config! [{:keys [enabled? secrets]}]
  (when (and enabled? (empty? secrets))
    (throw (ex-info "MQTT HMAC is enabled but MQTT_HMAC_SECRETS is empty"
                    {:env "MQTT_HMAC_SECRETS"}))))

(defn- load-certificates [ca-cert-path]
  (let [cert-file (io/file ca-cert-path)]
    (when-not (.exists cert-file)
      (throw (ex-info "MQTT CA certificate file does not exist"
                      {:path (.getPath cert-file)})))
    (with-open [stream (io/input-stream cert-file)]
      (let [certificates (seq (.generateCertificates (CertificateFactory/getInstance "X.509")
                                                     stream))]
        (when-not certificates
          (throw (ex-info "MQTT CA certificate file did not contain any certificates"
                          {:path (.getPath cert-file)})))
        certificates))))

(defn- ssl-socket-factory [ca-cert-path]
  (let [certificates (load-certificates ca-cert-path)
        trust-store (doto (KeyStore/getInstance (KeyStore/getDefaultType))
                      (.load nil nil))
        _ (loop [remaining certificates
                 idx 0]
            (when-let [certificate (first remaining)]
              (.setCertificateEntry trust-store
                                    (str "mqtt-ca-" idx)
                                    certificate)
              (recur (rest remaining) (inc idx))))
        trust-manager-factory (TrustManagerFactory/getInstance (TrustManagerFactory/getDefaultAlgorithm))
        ssl-context (SSLContext/getInstance default-tls-protocol)]
    (.init trust-manager-factory trust-store)
    (.init ssl-context nil (.getTrustManagers trust-manager-factory) nil)
    (.getSocketFactory ssl-context)))

(defn- mqtt-config []
  (let [tls-enabled? (mqtt-tls-enabled?)]
    {:broker-uri (mqtt-broker-uri tls-enabled?)
     :topic (mqtt-topic-filter)
     :username (some-> (getenv "MQTT_USERNAME") env-blank->nil)
     :password (some-> (getenv "MQTT_PASSWORD") env-blank->nil)
     :qos (bounded-qos (parse-int (getenv "MQTT_QOS") default-qos))
     :ignore-retained? (parse-bool (getenv "MQTT_IGNORE_RETAINED") false)
     :tls-enabled? tls-enabled?
     :ca-cert-path (mqtt-ca-cert-path)
     :hmac (mqtt-hmac-config)}))

(defn- build-connect-options [{:keys [username password tls-enabled? ca-cert-path]}]
  (let [options (doto (MqttConnectOptions.)
                  (.setAutomaticReconnect true)
                  (.setCleanSession true))]
    (when username
      (.setUserName options username))
    (when password
      (.setPassword options (.toCharArray password)))
    (when tls-enabled?
      (.setSocketFactory options (ssl-socket-factory ca-cert-path)))
    options))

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

(defn- deny-nfc-event [{:keys [device-id tag-id timestamp reason msg-topic payload
                               received-at base-log]}]
  (let [result {:decision :deny
                :reason reason
                :device-id device-id
                :tag-id tag-id
                :timestamp timestamp
                :correlation-id (str (random-uuid))
                :decided-at (str (Instant/now))}]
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
    (log/warn "MQTT NFC event denied" (assoc base-log :decision result))
    result))

(defn- verify-nfc-event-signature [hmac-config device-id json]
  (if (:enabled? hmac-config)
    (auth/verify-nfc-signature
     (get-in hmac-config [:secrets device-id])
     {:device-id device-id
      :tag-id (:tag_id json)
      :timestamp (:timestamp json)}
     (:signature json))
    {:valid? true}))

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

(defn process-message! [{:keys [msg-topic qos retained? payload ignore-retained?
                                received-at hmac]}]
  (let [device-id (nfc-topic-device-id msg-topic)
        nfc-topic? (some? device-id)
        hmac-config (or hmac (mqtt-hmac-config))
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
              (let [{signature-valid? :valid? signature-reason :reason}
                    (verify-nfc-event-signature hmac-config device-id json)]
                (if signature-valid?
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
                  (deny-nfc-event {:device-id device-id
                                   :tag-id (:tag_id json)
                                   :timestamp (:timestamp json)
                                   :reason signature-reason
                                   :msg-topic msg-topic
                                   :payload payload
                                   :received-at received-at
                                   :base-log base-log})))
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

(defn- mqtt-callback [ignore-retained? hmac]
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
          :hmac hmac
          :received-at received-at})))
    (deliveryComplete [_ _token])))

(defn start! []
  (if @mqtt-client
    (log/info "MQTT listener already running")
    (let [{:keys [broker-uri topic username qos ignore-retained? tls-enabled? ca-cert-path]
           :as config} (mqtt-config)
          _          (validate-hmac-config! (:hmac config))
          client     (MqttClient. broker-uri (client-id) (MemoryPersistence.))
          options    (build-connect-options config)]
      (.setCallback client (mqtt-callback ignore-retained? (:hmac config)))
      (.connect client options)
      (.subscribe client topic qos)
      (reset! mqtt-client client)
      (log/info "MQTT listener started"
                {:broker-uri broker-uri
                 :topic topic
                 :qos qos
                 :auth-enabled (boolean username)
                 :tls-enabled tls-enabled?
                 :ca-cert-path (when tls-enabled? ca-cert-path)
                 :hmac-enabled (get-in config [:hmac :enabled?])
                 :ignore-retained ignore-retained?}))))

(defn stop! []
  (when-let [client @mqtt-client]
    (when (.isConnected client)
      (.disconnect client))
    (.close client)
    (reset! mqtt-client nil)
    (log/info "MQTT listener stopped")))
