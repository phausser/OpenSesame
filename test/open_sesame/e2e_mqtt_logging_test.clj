(ns open-sesame.e2e-mqtt-logging-test
  (:require [clojure.set :as set]
            [clojure.test :refer [deftest is run-tests]]
            [open-sesame.core :as core]
            [open-sesame.db :as db]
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

(defn- publish-json! [broker-uri topic client-id payload retained?]
  (let [client (MqttClient. broker-uri client-id (MemoryPersistence.))
        options (doto (MqttConnectOptions.)
                  (.setCleanSession true))
        message (MqttMessage. (.getBytes payload StandardCharsets/UTF_8))]
    (.setQos message 0)
    (.setRetained message retained?)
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
        (let [before-count (count (db/list-mqtt-messages 500))]
          (doseq [idx (range 1 11)]
            (let [device-id (str "device-" idx)
                  topic (str topic-base "/" device-id)
                  payload (str "{\"deviceId\":\"" device-id "\",\"temperature\":" (+ 20 idx) "}")]
              (publish-json! broker-uri topic (str "publisher-" idx) payload false)))

          (is (wait-until
               #(>= (count (filter (fn [entry]
                                     (= "MQTT message" (first entry)))
                                   @log-events))
                    10)
               5000)
              "Expected 10 MQTT message logs within timeout")

          (is (wait-until
               #(>= (- (count (db/list-mqtt-messages 500)) before-count) 10)
               5000)
              "Expected 10 persisted MQTT messages within timeout"))

        (let [mqtt-log-entries (filter (fn [entry]
                                         (= "MQTT message" (first entry)))
                                       @log-events)
              device-ids (set (map (fn [entry]
                                     (get-in entry [1 :payload :deviceId]))
                                   mqtt-log-entries))
              persisted-messages (db/list-mqtt-messages 500)
              persisted-device-ids (set (keep :mqtt.message/device-id persisted-messages))
              expected-device-ids (set (map #(str "device-" %) (range 1 11)))]
          (is (= 10 (count mqtt-log-entries)) "Expected exactly 10 MQTT message log entries")
          (is (= expected-device-ids
                 device-ids)
              "Expected all 10 device IDs in logged payloads")
          (is (set/subset? expected-device-ids persisted-device-ids)
              "Expected all 10 device IDs to be persisted")
          (is (every? (fn [message]
                        (contains? message :mqtt.message/received-at))
                      (filter (fn [message]
                                (contains? expected-device-ids (:mqtt.message/device-id message)))
                              persisted-messages))
              "Expected persisted messages to include received-at timestamp")))

      (finally
        (core/stop!)
        (.stopServer broker)
        (alter-var-root #'log/*config* (constantly original-config))))))

(deftest processing-ignores-retained-messages-when-enabled
  (let [store-calls (atom 0)
        result (with-redefs [db/store-mqtt-message!
                             (fn [_]
                               (swap! store-calls inc)
                               true)]
                 (mqtt/process-message!
                  {:msg-topic "/devices/retained-device"
                   :qos 0
                   :retained? true
                   :payload "{\"deviceId\":\"retained-device\"}"
                   :ignore-retained? true
                   :received-at (java.util.Date.)}))]
    (is (= :ignored result) "Expected retained message to be ignored")
    (is (zero? @store-calls) "Expected ignored retained message to skip persistence")))

(deftest e2e-nfc-allow-stores-audit-event
  (let [audit-stored (atom [])]
    (with-redefs [db/store-mqtt-message! (fn [_] true)
                  db/store-audit-event! (fn [ev]
                                          (swap! audit-stored conj ev)
                                          true)
                  db/is-authorized? (fn [_ _] true)]
      (mqtt/process-message! {:msg-topic "devices/audit-door/events/nfc"
                              :qos 1
                              :retained? false
                              :payload "{\"tag_id\":\"tag-e2e-audit\",\"timestamp\":\"2026-04-19T12:00:00Z\"}"
                              :ignore-retained? false
                              :received-at (java.util.Date.)})
      (is (= 1 (count @audit-stored)) "Genau ein Audit-Event gespeichert")
      (let [ev (first @audit-stored)]
        (is (= "audit-door" (:device-id ev)))
        (is (= "tag-e2e-audit" (:tag-id ev)))
        (is (= :allow (:decision ev)))
        (is (= :authorized (:reason ev)))
        (is (= "devices/audit-door/events/nfc" (:source-topic ev)))
        (is (string? (:correlation-id ev)))
        (is (string? (:decided-at ev)))
        (is (string? (:raw-payload ev)))))))

(defn -main [& _args]
  (let [{:keys [fail error]} (run-tests 'open-sesame.e2e-mqtt-logging-test)]
    (when (pos? (+ fail error))
      (System/exit 1))))