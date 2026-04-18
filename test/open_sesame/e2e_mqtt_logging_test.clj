(ns open-sesame.e2e-mqtt-logging-test
  (:require [clojure.test :refer [deftest is run-tests]]
            [open-sesame.core :as core]
            [open-sesame.mqtt :as mqtt]
            [taoensso.timbre :as log])
  (:import (io.moquette.broker Server)
           (java.net ServerSocket)
           (java.nio.charset StandardCharsets)
           (java.util Properties)
           (org.eclipse.paho.client.mqttv3 MqttClient MqttConnectOptions MqttMessage)
           (org.eclipse.paho.client.mqttv3.persist MemoryPersistence)))

(defn- free-port []
  (with-open [socket (ServerSocket. 0)]
    (.getLocalPort socket)))

(defn- start-broker! [port]
  (let [props (doto (Properties.)
                (.setProperty "host" "127.0.0.1")
                (.setProperty "port" (str port))
                (.setProperty "allow_anonymous" "true")
                (.setProperty "persistence_enabled" "false"))
        broker (Server.)]
    (.startServer broker props)
    broker))

(defn- publish-json! [broker-uri topic client-id payload]
  (let [client (MqttClient. broker-uri client-id (MemoryPersistence.))
        options (doto (MqttConnectOptions.)
                  (.setCleanSession true))
        message (MqttMessage. (.getBytes payload StandardCharsets/UTF_8))]
    (.setQos message 0)
    (.connect client options)
    (try
      (.publish client topic message)
      (finally
        (when (.isConnected client)
          (.disconnect client))
        (.close client)))))

(defn- wait-until [pred timeout-ms]
  (let [deadline (+ (System/currentTimeMillis) timeout-ms)]
    (loop []
      (if (pred)
        true
        (if (< (System/currentTimeMillis) deadline)
          (do
            (Thread/sleep 50)
            (recur))
          false)))))

(deftest e2e-logs-mqtt-messages-from-10-devices
  (let [broker-port (free-port)
        http-port (free-port)
        broker-uri (str "tcp://127.0.0.1:" broker-port)
        topic-base "/devices"
        topic-filter "/devices/#"
        log-events (atom [])
        appender-id :e2e-capture
        original-config log/*config*
        broker (start-broker! broker-port)]
    (log/merge-config!
     {:appenders
      {appender-id
       {:enabled? true
        :async? false
        :min-level :info
        :fn (fn [{:keys [vargs]}]
              (swap! log-events conj vargs))}}})
    (try
      (with-redefs [mqtt/getenv
                    (fn [k]
                      (case k
                        "MQTT_BROKER_URI" broker-uri
                        "MQTT_TOPIC" topic-filter
                        "MQTT_QOS" "0"
                        "MQTT_IGNORE_RETAINED" "false"
                        nil))]
        (core/start! http-port)
        (doseq [idx (range 1 11)]
          (let [device-id (str "device-" idx)
                topic (str topic-base "/" device-id)
                payload (str "{\"deviceId\":\"" device-id "\",\"temperature\":" (+ 20 idx) "}")]
            (publish-json! broker-uri topic (str "publisher-" idx) payload))))

      (is (wait-until
           #(>= (count (filter (fn [entry]
                                 (= "MQTT message" (first entry)))
                               @log-events))
                10)
           5000)
          "Expected 10 MQTT message logs within timeout")

      (let [mqtt-log-entries (filter (fn [entry]
                                       (= "MQTT message" (first entry)))
                                     @log-events)
            device-ids (set (map (fn [entry]
                                   (get-in entry [1 :payload :deviceId]))
                                 mqtt-log-entries))]
        (is (= 10 (count mqtt-log-entries)) "Expected exactly 10 MQTT message log entries")
        (is (= (set (map #(str "device-" %) (range 1 11)))
               device-ids)
            "Expected all 10 device IDs in logged payloads"))

      (finally
        (core/stop!)
        (.stopServer broker)
        (alter-var-root #'log/*config* (constantly original-config))))))

(defn -main [& _args]
  (let [{:keys [fail error]} (run-tests 'open-sesame.e2e-mqtt-logging-test)]
    (when (pos? (+ fail error))
      (System/exit 1))))