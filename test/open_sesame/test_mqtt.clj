(ns open-sesame.test-mqtt
  (:import (io.moquette.broker Server)
           (java.net ServerSocket)
           (java.nio.charset StandardCharsets)
           (java.util Properties)
           (org.eclipse.paho.client.mqttv3 MqttClient MqttConnectOptions MqttMessage)
           (org.eclipse.paho.client.mqttv3.persist MemoryPersistence)))

(defn free-port []
  (with-open [socket (ServerSocket. 0)]
    (.getLocalPort socket)))

(defn connect-options
  ([]
   (doto (MqttConnectOptions.)
     (.setCleanSession true)))
  ([username password]
   (let [options (connect-options)]
     (when username
       (.setUserName options username))
     (when password
       (.setPassword options (.toCharArray password)))
     options)))

(defn mqtt-connectable? [broker-uri username password]
  (let [client (MqttClient. broker-uri (str "readiness-" (random-uuid)) (MemoryPersistence.))
        options (doto (connect-options username password)
                  (.setConnectionTimeout 1)
                  (.setKeepAliveInterval 1))]
    (try
      (.connect client options)
      true
      (catch Exception e
        e)
      (finally
        (try
          (when (.isConnected client)
            (.disconnect client))
          (catch Exception _))
        (try
          (.close client)
          (catch Exception _))))))

(defn wait-for-mqtt-ready!
  ([broker-uri username password timeout-ms]
   (wait-for-mqtt-ready! broker-uri username password timeout-ms (constantly nil)))
  ([broker-uri username password timeout-ms failure-context]
   (let [deadline (+ (System/currentTimeMillis) timeout-ms)]
     (loop [last-error nil]
       (let [result (mqtt-connectable? broker-uri username password)]
         (if (true? result)
           true
           (if (< (System/currentTimeMillis) deadline)
             (do
               (Thread/sleep 100)
               (recur result))
             (let [context (merge {:broker-uri broker-uri
                                   :timeout-ms timeout-ms
                                   :last-error-class (some-> result class str)
                                   :last-error-message (some-> result ex-message)}
                                  (failure-context))]
               (throw (ex-info (str "MQTT broker did not become ready before timeout "
                                    (pr-str context))
                               context
                               (or result last-error)))))))))))

(defn start-broker! [port]
  (let [props (doto (Properties.)
                (.setProperty "host" "127.0.0.1")
                (.setProperty "port" (str port))
                (.setProperty "allow_anonymous" "true")
                (.setProperty "persistence_enabled" "false"))
        broker (Server.)
        broker-uri (str "tcp://127.0.0.1:" port)]
    (.startServer broker props)
    (try
      (wait-for-mqtt-ready! broker-uri nil nil 5000)
      broker
      (catch Exception e
        (.stopServer broker)
        (throw e)))))

(defn publish-json!
  ([broker-uri topic client-id payload retained?]
   (publish-json! broker-uri topic client-id payload 0 retained?))
  ([broker-uri topic client-id payload qos retained?]
   (let [client (MqttClient. broker-uri client-id (MemoryPersistence.))
         options (doto (MqttConnectOptions.)
                   (.setCleanSession true))
         message (MqttMessage. (.getBytes payload StandardCharsets/UTF_8))]
     (.setQos message qos)
     (.setRetained message retained?)
     (.connect client options)
     (try
       (.publish client topic message)
       (finally
         (when (.isConnected client)
           (.disconnect client))
         (.close client))))))
