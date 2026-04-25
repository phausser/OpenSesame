(ns open-sesame.simulator
  (:require [cheshire.core :as json]
            [clojure.java.io :as io]
            [clojure.string :as str]
            [open-sesame.auth :as auth]
            [taoensso.timbre :as log])
  (:import (java.nio.charset StandardCharsets)
           (java.security KeyStore)
           (java.security.cert CertificateFactory)
           (java.time Instant)
           (javax.net.ssl SSLContext TrustManagerFactory)
           (org.eclipse.paho.client.mqttv3 MqttCallback MqttClient MqttConnectOptions MqttMessage)
           (org.eclipse.paho.client.mqttv3.persist MemoryPersistence)))

(def default-broker-uri "tcp://localhost:1883")
(def default-secure-broker-uri "ssl://localhost:8883")
(def default-ca-cert-path "docker/mosquitto/certs/ca.crt")
(def default-qos 0)
(def default-mode :single)
(def default-device-id "front-door")
(def default-tag-id "tag-123")
(def default-device-count 1)
(def default-tag-count 1)
(def default-events-per-second 1.0)
(def default-duration-seconds 60)
(def default-loop-duration-seconds 0)

(defn- getenv [k]
  (System/getenv k))

(defn- env-blank->nil [s]
  (when-not (str/blank? s) s))

(defn- parse-int [raw default-value]
  (if-let [value (some-> raw env-blank->nil)]
    (try
      (Integer/parseInt value)
      (catch Exception _
        default-value))
    default-value))

(defn- parse-decimal [raw default-value]
  (if-let [value (some-> raw env-blank->nil)]
    (try
      (Double/parseDouble value)
      (catch Exception _
        default-value))
    default-value))

(defn- parse-bool [raw default-value]
  (if-let [value (some-> raw env-blank->nil str/lower-case)]
    (contains? #{"1" "true" "yes" "on"} value)
    default-value))

(defn- parse-mode [raw]
  (case (some-> raw env-blank->nil str/lower-case)
    "single" :single
    "loop" :loop
    "load" :load
    default-mode))

(defn- bounded-qos [qos]
  (-> qos (max 0) (min 2)))

(defn- bounded-ratio [ratio]
  (-> ratio (max 0.0) (min 1.0)))

(defn- positive-int [value default-value]
  (if (pos? value) value default-value))

(defn- positive-double [value default-value]
  (if (pos? value) value default-value))

(defn- tls-enabled? []
  (parse-bool (getenv "MQTT_TLS_ENABLED") false))

(defn- broker-uri [tls-enabled?]
  (or (some-> (getenv "MQTT_BROKER_URI") env-blank->nil)
      (if tls-enabled?
        default-secure-broker-uri
        default-broker-uri)))

(defn- ca-cert-path []
  (or (some-> (getenv "MQTT_CA_CERT_PATH") env-blank->nil)
      default-ca-cert-path))

(defn config
  ([args]
   (let [tls? (tls-enabled?)
         cli-mode (first args)
         mode (parse-mode (or (getenv "SIM_MODE") cli-mode))]
     {:mode mode
      :broker-uri (broker-uri tls?)
      :tls-enabled? tls?
      :ca-cert-path (ca-cert-path)
      :username (some-> (getenv "MQTT_USERNAME") env-blank->nil)
      :password (some-> (getenv "MQTT_PASSWORD") env-blank->nil)
      :qos (bounded-qos (parse-int (getenv "SIM_QOS") default-qos))
      :device-id (or (some-> (getenv "SIM_DEVICE_ID") env-blank->nil)
                     default-device-id)
      :tag-id (or (some-> (getenv "SIM_TAG_ID") env-blank->nil)
                  default-tag-id)
      :hmac-secret (some-> (getenv "SIM_HMAC_SECRET") env-blank->nil)
      :device-count (positive-int (parse-int (getenv "SIM_DEVICE_COUNT") default-device-count)
                                  default-device-count)
      :tag-count (positive-int (parse-int (getenv "SIM_TAG_COUNT") default-tag-count)
                               default-tag-count)
      :events-per-second (positive-double (parse-decimal (getenv "SIM_EVENTS_PER_SECOND")
                                                         default-events-per-second)
                                          default-events-per-second)
      :duration-seconds (case mode
                          :loop (max 0 (parse-int (getenv "SIM_DURATION_SECONDS")
                                                  default-loop-duration-seconds))
                          (positive-int (parse-int (getenv "SIM_DURATION_SECONDS")
                                                   default-duration-seconds)
                                        default-duration-seconds))
      :invalid-ratio (bounded-ratio (parse-decimal (getenv "SIM_INVALID_RATIO") 0.0))
      :command-listen-enabled? (parse-bool (getenv "SIM_COMMAND_LISTEN_ENABLED") false)})))

(defn device-id-for-index [{:keys [device-id device-count]} idx]
  (if (= 1 device-count)
    device-id
    (format "%s-%03d" device-id (inc (mod idx device-count)))))

(defn tag-id-for-index [{:keys [tag-id tag-count]} idx]
  (if (= 1 tag-count)
    tag-id
    (format "%s-%03d" tag-id (inc (mod idx tag-count)))))

(defn nfc-topic [device-id]
  (str "devices/" device-id "/events/nfc"))

(defn command-topic [device-id]
  (str "devices/" device-id "/commands/door"))

(defn invalid-event? [{:keys [invalid-ratio]} idx]
  (and (pos? invalid-ratio)
       (< (/ (mod (* idx 997) 1000) 1000.0) invalid-ratio)))

(defn event-for-index
  ([cfg idx]
   (event-for-index cfg idx (str (Instant/now))))
  ([cfg idx timestamp]
   (let [device-id (device-id-for-index cfg idx)]
     {:device-id device-id
      :tag-id (tag-id-for-index cfg idx)
      :timestamp timestamp
      :invalid-signature? (invalid-event? cfg idx)})))

(defn nfc-payload [{:keys [hmac-secret]} {:keys [device-id tag-id timestamp invalid-signature?]}]
  (cond-> {:tag_id tag-id
           :timestamp timestamp}
    hmac-secret
    (assoc :signature
           (if invalid-signature?
             "invalid-signature"
             (auth/hmac-sha256-hex hmac-secret
                                   (auth/canonical-nfc-message {:device-id device-id
                                                                :tag-id tag-id
                                                                :timestamp timestamp}))))))

(defn planned-events [{:keys [mode events-per-second duration-seconds]}]
  (case mode
    :single 1
    :loop (if (pos? duration-seconds)
            (long (Math/ceil (* events-per-second duration-seconds)))
            Long/MAX_VALUE)
    :load (long (Math/ceil (* events-per-second duration-seconds)))))

(defn interval-millis [{:keys [events-per-second]}]
  (long (max 1.0 (/ 1000.0 events-per-second))))

(defn summary [{:keys [started-at stopped-at sent publish-failed commands-received]}]
  (let [duration-ms (max 1 (- stopped-at started-at))
        effective-eps (/ (* sent 1000.0) duration-ms)]
    {:sent sent
     :publish-failed publish-failed
     :commands-received commands-received
     :duration-ms duration-ms
     :events-per-second effective-eps}))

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
        ssl-context (SSLContext/getInstance "TLSv1.3")]
    (.init trust-manager-factory trust-store)
    (.init ssl-context nil (.getTrustManagers trust-manager-factory) nil)
    (.getSocketFactory ssl-context)))

(defn- connect-options [{:keys [username password tls-enabled? ca-cert-path]}]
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

(defn- client-id []
  (str "open-sesame-simulator-" (System/currentTimeMillis)))

(defn- make-client [broker-uri client-id]
  (MqttClient. broker-uri client-id (MemoryPersistence.)))

(defn- current-time-millis []
  (System/currentTimeMillis))

(defn- sleep! [millis]
  (Thread/sleep millis))

(defn- add-shutdown-hook! [f]
  (.addShutdownHook (Runtime/getRuntime) (Thread. f)))

(defn- mqtt-message [payload qos]
  (doto (MqttMessage. (.getBytes payload StandardCharsets/UTF_8))
    (.setQos qos)
    (.setRetained false)))

(defn- command-callback [commands-received]
  (reify MqttCallback
    (connectionLost [_ cause]
      (log/warn cause "Simulator MQTT connection lost"))
    (messageArrived [_ topic message]
      (swap! commands-received inc)
      (log/info "Simulator received door command"
                {:topic topic
                 :payload (String. (.getPayload message) StandardCharsets/UTF_8)}))
    (deliveryComplete [_ _token])))

(defn- subscribe-commands! [^MqttClient client cfg commands-received]
  (when (:command-listen-enabled? cfg)
    (.setCallback client (command-callback commands-received))
    (let [topic (if (= 1 (:device-count cfg))
                  (command-topic (:device-id cfg))
                  "devices/+/commands/door")]
      (.subscribe client topic 0)
      (log/info "Simulator listening for door commands" {:topic topic}))))

(defn publish-event! [^MqttClient client cfg event]
  (let [topic (nfc-topic (:device-id event))
        payload (json/generate-string (nfc-payload cfg event))
        message (mqtt-message payload (:qos cfg))]
    (.publish client topic message)
    {:topic topic
     :payload payload}))

(defn run-simulation! [cfg]
  (let [client (make-client (:broker-uri cfg) (client-id))
        commands-received (atom 0)
        sent (atom 0)
        publish-failed (atom 0)
        running? (atom true)
        started-at (current-time-millis)
        max-events (planned-events cfg)
        interval-ms (interval-millis cfg)]
    (.connect client (connect-options cfg))
    (subscribe-commands! client cfg commands-received)
    (add-shutdown-hook! #(reset! running? false))
    (log/info "Simulator started"
              (select-keys cfg [:mode :broker-uri :qos :device-id :device-count
                                :tag-id :tag-count :events-per-second
                                :duration-seconds :invalid-ratio
                                :command-listen-enabled?]))
    (loop [idx 0]
      (when (and @running? (< idx max-events))
        (let [result (try
                       (publish-event! client cfg (event-for-index cfg idx))
                       {:ok? true}
                       (catch Exception ex
                         (log/warn ex "Simulator failed to publish NFC event" {:idx idx})
                         {:ok? false}))]
          (if (:ok? result)
            (swap! sent inc)
            (swap! publish-failed inc)))
        (when (< (inc idx) max-events)
          (sleep! interval-ms))
        (recur (inc idx))))
    (let [stopped-at (current-time-millis)
          result (summary {:started-at started-at
                           :stopped-at stopped-at
                           :sent @sent
                           :publish-failed @publish-failed
                           :commands-received @commands-received})]
      (when (.isConnected client)
        (.disconnect client))
      (.close client)
      result)))

(defn -main [& args]
  (let [result (run-simulation! (config args))]
    (println (json/generate-string result))))
