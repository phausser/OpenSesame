(ns open-sesame.simulator-test
  (:require [cheshire.core :as json]
            [clojure.test :refer [deftest is]]
            [open-sesame.auth :as auth]
            [open-sesame.simulator :as simulator]))

(deftest config-uses-env-defaults-and-bounds-load-settings
  (with-redefs [simulator/getenv (fn [k]
                                   (case k
                                     "SIM_MODE" nil
                                     "MQTT_TLS_ENABLED" "true"
                                     "MQTT_BROKER_URI" nil
                                     "MQTT_CA_CERT_PATH" "/tmp/ca.crt"
                                     "MQTT_USERNAME" "device-user"
                                     "MQTT_PASSWORD" "device-password"
                                     "SIM_QOS" "9"
                                     "SIM_DEVICE_ID" "door"
                                     "SIM_TAG_ID" "tag"
                                     "SIM_HMAC_SECRET" "device-secret"
                                     "SIM_DEVICE_COUNT" "3"
                                     "SIM_TAG_COUNT" "2"
                                     "SIM_EVENTS_PER_SECOND" "25.5"
                                     "SIM_DURATION_SECONDS" "30"
                                     "SIM_INVALID_RATIO" "1.5"
                                     "SIM_COMMAND_LISTEN_ENABLED" "yes"
                                     nil))]
    (is (= {:mode :load
            :broker-uri simulator/default-secure-broker-uri
            :tls-enabled? true
            :ca-cert-path "/tmp/ca.crt"
            :username "device-user"
            :password "device-password"
            :qos 2
            :device-id "door"
            :tag-id "tag"
            :hmac-secret "device-secret"
            :device-count 3
            :tag-count 2
            :events-per-second 25.5
            :duration-seconds 30
            :invalid-ratio 1.0
            :command-listen-enabled? true}
           (simulator/config ["load"]))))

  (with-redefs [simulator/getenv (constantly nil)]
    (is (= {:mode :single
            :broker-uri simulator/default-broker-uri
            :tls-enabled? false
            :ca-cert-path simulator/default-ca-cert-path
            :username nil
            :password nil
            :qos simulator/default-qos
            :device-id simulator/default-device-id
            :tag-id simulator/default-tag-id
            :hmac-secret nil
            :device-count simulator/default-device-count
            :tag-count simulator/default-tag-count
            :events-per-second simulator/default-events-per-second
            :duration-seconds simulator/default-duration-seconds
            :invalid-ratio 0.0
            :command-listen-enabled? false}
           (simulator/config [])))))

(deftest config-allows-loop-to-run-until-interrupted
  (with-redefs [simulator/getenv (fn [k]
                                   (case k
                                     "SIM_MODE" "loop"
                                     "SIM_DURATION_SECONDS" nil
                                     nil))]
    (is (= :loop (:mode (simulator/config []))))
    (is (= 0 (:duration-seconds (simulator/config []))))
    (is (nil? (simulator/planned-events (simulator/config []))))))

(deftest topics-and-generated-identifiers-are-deterministic
  (let [cfg {:device-id "door"
             :device-count 2
             :tag-id "tag"
             :tag-count 3
             :invalid-ratio 0.0}]
    (is (= "door-001" (simulator/device-id-for-index cfg 0)))
    (is (= "door-002" (simulator/device-id-for-index cfg 1)))
    (is (= "door-001" (simulator/device-id-for-index cfg 2)))
    (is (= "tag-001" (simulator/tag-id-for-index cfg 0)))
    (is (= "tag-003" (simulator/tag-id-for-index cfg 2)))
    (is (= "devices/door/events/nfc" (simulator/nfc-topic "door")))
    (is (= "devices/door/commands/door" (simulator/command-topic "door")))))

(deftest nfc-payload-signs-canonical-event-and-can-produce-invalid-signature
  (let [cfg {:hmac-secret "device-secret"}
        event {:device-id "front-door"
               :tag-id "tag-123"
               :timestamp "2026-04-25T15:30:00Z"
               :invalid-signature? false}
        payload (simulator/nfc-payload cfg event)
        expected-signature (auth/hmac-sha256-hex
                            "device-secret"
                            (auth/canonical-nfc-message event))]
    (is (= {:tag_id "tag-123"
            :timestamp "2026-04-25T15:30:00Z"
            :signature expected-signature}
           payload))
    (is (= "invalid-signature"
           (:signature (simulator/nfc-payload cfg (assoc event :invalid-signature? true)))))
    (is (= {:tag_id "tag-123"
            :timestamp "2026-04-25T15:30:00Z"}
           (simulator/nfc-payload {:hmac-secret nil} event)))))

(deftest event-planning-and-rate-calculation-support-load-mode
  (let [cfg {:mode :load
             :device-id "door"
             :device-count 2
             :tag-id "tag"
             :tag-count 2
             :events-per-second 2.5
             :duration-seconds 3
             :invalid-ratio 0.5}
        first-event (simulator/event-for-index cfg 0 "2026-04-25T15:30:00Z")
        second-event (simulator/event-for-index cfg 1 "2026-04-25T15:30:01Z")]
    (is (= 8 (simulator/planned-events cfg)))
    (is (= 400 (simulator/interval-millis cfg)))
    (is (= {:device-id "door-001"
            :tag-id "tag-001"
            :timestamp "2026-04-25T15:30:00Z"
            :invalid-signature? true}
           first-event))
    (is (= {:device-id "door-002"
            :tag-id "tag-002"
            :timestamp "2026-04-25T15:30:01Z"
            :invalid-signature? false}
           second-event))))

(deftest publish-event-sends-json-payload-to-nfc-topic
  (let [published (atom nil)
        client (proxy [org.eclipse.paho.client.mqttv3.MqttClient]
                   ["tcp://localhost:1883" "test-client" (org.eclipse.paho.client.mqttv3.persist.MemoryPersistence.)]
                 (publish [topic message]
                   (reset! published
                           {:topic topic
                            :qos (.getQos message)
                            :retained (.isRetained message)
                            :payload (String. (.getPayload message)
                                              java.nio.charset.StandardCharsets/UTF_8)})))
        cfg {:qos 1
             :hmac-secret nil}
        event {:device-id "door"
               :tag-id "tag"
               :timestamp "2026-04-25T15:30:00Z"
               :invalid-signature? false}]
    (is (= {:topic "devices/door/events/nfc"
            :payload "{\"tag_id\":\"tag\",\"timestamp\":\"2026-04-25T15:30:00Z\"}"}
           (select-keys (simulator/publish-event! client cfg event) [:topic :payload])))
    (is (= {:topic "devices/door/events/nfc"
            :qos 1
            :retained false
            :payload "{\"tag_id\":\"tag\",\"timestamp\":\"2026-04-25T15:30:00Z\"}"}
           @published))
    (is (= {:tag_id "tag"
            :timestamp "2026-04-25T15:30:00Z"}
           (json/parse-string (:payload @published) true)))))

(deftest summary-reports-effective-rate
  (let [result (simulator/summary {:started-at 1000
                                   :stopped-at 3000
                                   :sent 10
                                   :publish-failed 1
                                   :commands-received 2})]
    (is (= 10 (:sent result)))
    (is (= 1 (:publish-failed result)))
    (is (= 2 (:commands-received result)))
    (is (= 2000 (:duration-ms result)))
    (is (= 5.0 (:events-per-second result)))))
