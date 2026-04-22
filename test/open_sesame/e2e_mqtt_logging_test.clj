(ns open-sesame.e2e-mqtt-logging-test
  (:require [clojure.set :as set]
            [clojure.test :refer [deftest is run-tests]]
            [open-sesame.core :as core]
            [open-sesame.db :as db]
            [open-sesame.mqtt :as mqtt]
            [open-sesame.test-mqtt :as test-mqtt]
            [taoensso.timbre :as log]))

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

(defn- delete-recursively! [path]
  (let [root (java.io.File. path)]
    (when (.exists root)
      (doseq [file (reverse (file-seq root))]
        (.delete file)))))

(deftest e2e-logs-mqtt-messages-from-10-devices
  (let [broker-port (test-mqtt/free-port)
        http-port (test-mqtt/free-port)
        broker-uri (str "tcp://127.0.0.1:" broker-port)
        datomic-storage-dir (str "target/e2e-datomic-" (random-uuid))
        datomic-system (str "open-sesame-e2e-" (random-uuid))
        datomic-db-name "open-sesame-e2e"
        topic-base "/devices"
        topic-filter "/devices/#"
        log-events (atom [])
        appender-id :e2e-capture
        original-config log/*config*
        broker (test-mqtt/start-broker! broker-port)]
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
                        nil))
                    db/getenv
                    (fn [k]
                      (case k
                        "DATOMIC_STORAGE_DIR" datomic-storage-dir
                        "DATOMIC_SYSTEM" datomic-system
                        "DATOMIC_DB_NAME" datomic-db-name
                        nil))]
        (core/start! http-port)
        (let [before-count (count (db/list-mqtt-messages 500))]
          (doseq [idx (range 1 11)]
            (let [device-id (str "device-" idx)
                  topic (str topic-base "/" device-id)
                  payload (str "{\"deviceId\":\"" device-id "\",\"temperature\":" (+ 20 idx) "}")]
              (test-mqtt/publish-json! broker-uri topic (str "publisher-" idx) payload false)))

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
        (delete-recursively! datomic-storage-dir)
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

(deftest process-message-nfc-allow-builds-audit-event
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
