(ns open-sesame.simulator-test
  (:require [cheshire.core :as json]
            [clojure.test :refer [deftest is]]
            [open-sesame.auth :as auth]
            [open-sesame.mqtt-test :as mqtt-test]
            [open-sesame.simulator :as simulator])
  (:import (java.nio.charset StandardCharsets)
           (org.eclipse.paho.client.mqttv3 MqttCallback MqttClient MqttMessage)
           (org.eclipse.paho.client.mqttv3.persist MemoryPersistence)))

(deftest helper-functions-parse-and-bound-inputs
  (is (= (System/getenv "PATH") (#'simulator/getenv "PATH")))
  (is (nil? (#'simulator/env-blank->nil "   ")))
  (is (= "x" (#'simulator/env-blank->nil "x")))
  (is (= 7 (#'simulator/parse-int "7" 0)))
  (is (= 0 (#'simulator/parse-int "bad" 0)))
  (is (= 0 (#'simulator/parse-int nil 0)))
  (is (= 7.5 (#'simulator/parse-decimal "7.5" 0.0)))
  (is (= 0.0 (#'simulator/parse-decimal "bad" 0.0)))
  (is (= 0.0 (#'simulator/parse-decimal nil 0.0)))
  (is (true? (#'simulator/parse-bool "YES" false)))
  (is (false? (#'simulator/parse-bool "no" true)))
  (is (true? (#'simulator/parse-bool nil true)))
  (is (= :single (#'simulator/parse-mode "single")))
  (is (= :loop (#'simulator/parse-mode "loop")))
  (is (= :load (#'simulator/parse-mode "load")))
  (is (= :single (#'simulator/parse-mode "bad")))
  (is (= 0 (#'simulator/bounded-qos -1)))
  (is (= 2 (#'simulator/bounded-qos 9)))
  (is (= 0.0 (#'simulator/bounded-ratio -1.0)))
  (is (= 0.5 (#'simulator/bounded-ratio 0.5)))
  (is (= 1.0 (#'simulator/bounded-ratio 2.0)))
  (is (= 3 (#'simulator/positive-int 3 1)))
  (is (= 1 (#'simulator/positive-int 0 1)))
  (is (= 3.5 (#'simulator/positive-double 3.5 1.0)))
  (is (= 1.0 (#'simulator/positive-double 0.0 1.0))))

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

(deftest config-uses-explicit-broker-uri-and-falls-back-for-bad-numeric-values
  (with-redefs [simulator/getenv (fn [k]
                                   (case k
                                     "SIM_MODE" "other"
                                     "MQTT_TLS_ENABLED" "false"
                                     "MQTT_BROKER_URI" "tcp://broker.example:1883"
                                     "MQTT_CA_CERT_PATH" " "
                                     "SIM_DEVICE_COUNT" "0"
                                     "SIM_TAG_COUNT" "-1"
                                     "SIM_EVENTS_PER_SECOND" "bad"
                                     "SIM_DURATION_SECONDS" "0"
                                     "SIM_INVALID_RATIO" "bad"
                                     nil))]
    (let [cfg (simulator/config [])]
      (is (= :single (:mode cfg)))
      (is (= "tcp://broker.example:1883" (:broker-uri cfg)))
      (is (= simulator/default-ca-cert-path (:ca-cert-path cfg)))
      (is (= simulator/default-device-count (:device-count cfg)))
      (is (= simulator/default-tag-count (:tag-count cfg)))
      (is (= simulator/default-events-per-second (:events-per-second cfg)))
      (is (= simulator/default-duration-seconds (:duration-seconds cfg)))
      (is (= 0.0 (:invalid-ratio cfg))))))

(deftest config-allows-loop-to-run-until-interrupted
  (with-redefs [simulator/getenv (fn [k]
                                   (case k
                                     "SIM_MODE" "loop"
                                     "SIM_DURATION_SECONDS" nil
                                     nil))]
    (is (= :loop (:mode (simulator/config []))))
    (is (= 0 (:duration-seconds (simulator/config []))))
    (is (= Long/MAX_VALUE (simulator/planned-events (simulator/config []))))))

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
    (is (= "door" (simulator/device-id-for-index (assoc cfg :device-count 1) 0)))
    (is (= "tag" (simulator/tag-id-for-index (assoc cfg :tag-count 1) 0)))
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
           second-event))
    (is (= 1 (simulator/planned-events {:mode :single})))
    (is (= 5 (simulator/planned-events {:mode :loop
                                         :events-per-second 2.5
                                         :duration-seconds 2})))
    (is (= Long/MAX_VALUE
           (simulator/planned-events {:mode :loop
                                      :events-per-second 2.5
                                      :duration-seconds 0})))
    (is (thrown? IllegalArgumentException
                 (simulator/planned-events {:mode :unknown
                                            :events-per-second 2.5
                                            :duration-seconds 0})))
    (is (= 1 (simulator/interval-millis {:events-per-second 5000.0})))
    (is (false? (simulator/invalid-event? (assoc cfg :invalid-ratio 0.0) 0)))
    (is (string? (:timestamp (simulator/event-for-index cfg 0))))))

(deftest certificates-and-connect-options-follow-mqtt-security-config
  (let [cert-file (doto (java.io.File/createTempFile "open-sesame-sim-ca" ".crt")
                    (.deleteOnExit))
        multi-cert-file (doto (java.io.File/createTempFile "open-sesame-sim-multi-ca" ".crt")
                          (.deleteOnExit))
        empty-file (doto (java.io.File/createTempFile "open-sesame-sim-empty-ca" ".crt")
                     (.deleteOnExit))
        fake-socket-factory (javax.net.SocketFactory/getDefault)]
    (spit cert-file mqtt-test/test-ca-cert)
    (spit multi-cert-file (str mqtt-test/test-ca-cert mqtt-test/test-ca-cert))
    (spit empty-file "")

    (is (= 1 (count (#'simulator/load-certificates (.getPath cert-file)))))
    (is (= 2 (count (#'simulator/load-certificates (.getPath multi-cert-file)))))
    (is (instance? javax.net.SocketFactory
                   (#'simulator/ssl-socket-factory (.getPath multi-cert-file))))
    (is (thrown-with-msg? clojure.lang.ExceptionInfo
                          #"does not exist"
                          (#'simulator/load-certificates "/tmp/open-sesame-sim-missing-ca.crt")))
    (is (thrown-with-msg? clojure.lang.ExceptionInfo
                          #"did not contain any certificates"
                          (#'simulator/load-certificates (.getPath empty-file))))

    (with-redefs [simulator/ssl-socket-factory (fn [path]
                                                 (is (= (.getPath cert-file) path))
                                                 fake-socket-factory)]
      (let [options (#'simulator/connect-options {:username "device-user"
                                                  :password "device-password"
                                                  :tls-enabled? true
                                                  :ca-cert-path (.getPath cert-file)})]
        (is (= "device-user" (.getUserName options)))
        (is (= "device-password" (String. (.getPassword options))))
        (is (identical? fake-socket-factory (.getSocketFactory options)))
        (is (.isAutomaticReconnect options))
        (is (.isCleanSession options))))

    (let [options (#'simulator/connect-options {:username nil
                                                :password nil
                                                :tls-enabled? false
                                                :ca-cert-path nil})]
      (is (nil? (.getUserName options)))
      (is (nil? (.getPassword options)))
      (is (nil? (.getSocketFactory options))))))

(deftest mqtt-client-helpers-build-client-id-message-and-command-subscriptions
  (is (.startsWith (#'simulator/client-id) "open-sesame-simulator-"))
  (let [client (#'simulator/make-client "tcp://localhost:1883" "sim-test-client")]
    (is (instance? MqttClient client))
    (.close client))
  (is (integer? (#'simulator/current-time-millis)))
  (is (nil? (#'simulator/sleep! 0)))
  (is (nil? (#'simulator/add-shutdown-hook! (fn [] nil))))
  (let [message (#'simulator/mqtt-message "{\"ok\":true}" 2)]
    (is (= 2 (.getQos message)))
    (is (false? (.isRetained message)))
    (is (= "{\"ok\":true}" (String. (.getPayload message) StandardCharsets/UTF_8))))

  (let [calls (atom [])
        callback-ref (atom nil)
        client (proxy [MqttClient]
                   ["tcp://localhost:1883" "test-client" (MemoryPersistence.)]
                 (setCallback [callback]
                   (reset! callback-ref callback)
                   (swap! calls conj [:set-callback]))
                 (subscribe [topic qos]
                   (swap! calls conj [:subscribe topic qos])))
        commands-received (atom 0)]
    (is (nil? (#'simulator/subscribe-commands!
               client
               {:command-listen-enabled? false
                :device-count 1
                :device-id "door"}
               commands-received)))
    (is (empty? @calls))
    (#'simulator/subscribe-commands!
     client
     {:command-listen-enabled? true
      :device-count 1
      :device-id "door"}
     commands-received)
    (is (= [[:set-callback]
            [:subscribe "devices/door/commands/door" 0]]
           @calls))
    (.messageArrived ^MqttCallback @callback-ref
                     "devices/door/commands/door"
                     (MqttMessage. (.getBytes "{\"action\":\"open\"}" StandardCharsets/UTF_8)))
    (.connectionLost ^MqttCallback @callback-ref (ex-info "lost" {}))
    (.deliveryComplete ^MqttCallback @callback-ref nil)
    (is (= 1 @commands-received)))

  (let [calls (atom [])
        client (proxy [MqttClient]
                   ["tcp://localhost:1883" "test-client" (MemoryPersistence.)]
                 (setCallback [_])
                 (subscribe [topic qos]
                   (swap! calls conj [:subscribe topic qos])))]
    (#'simulator/subscribe-commands!
     client
     {:command-listen-enabled? true
      :device-count 2
      :device-id "door"}
     (atom 0))
    (is (= [[:subscribe "devices/+/commands/door" 0]]
           @calls))))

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

(deftest run-simulation-publishes_events_and_reports_failures
  (let [published (atom [])
        calls (atom [])
        times (atom [1000 3000])
        client (proxy [MqttClient]
                   ["tcp://localhost:1883" "test-client" (MemoryPersistence.)]
                 (connect [_]
                   (swap! calls conj :connect))
                 (setCallback [_]
                   (swap! calls conj :set-callback))
                 (subscribe [topic qos]
                   (swap! calls conj [:subscribe topic qos]))
                 (publish [topic message]
                   (swap! published conj
                          {:topic topic
                           :payload (String. (.getPayload message) StandardCharsets/UTF_8)})
                   (when (= 2 (count @published))
                     (throw (ex-info "publish failed" {}))))
                 (isConnected []
                   true)
                 (disconnect []
                   (swap! calls conj :disconnect))
                 (close []
                   (swap! calls conj :close)))]
    (with-redefs [simulator/make-client (fn [broker-uri client-id]
                                          (is (= "tcp://localhost:1883" broker-uri))
                                          (is (.startsWith client-id "open-sesame-simulator-"))
                                          client)
                  simulator/current-time-millis (fn []
                                                  (let [value (first @times)]
                                                    (swap! times rest)
                                                    value))
                  simulator/sleep! (fn [millis]
                                     (swap! calls conj [:sleep millis]))
                  simulator/add-shutdown-hook! (fn [f]
                                                 (is (fn? f))
                                                 (swap! calls conj :shutdown-hook))]
      (let [result (simulator/run-simulation! {:mode :load
                                               :broker-uri "tcp://localhost:1883"
                                               :tls-enabled? false
                                               :username nil
                                               :password nil
                                               :qos 0
                                               :device-id "door"
                                               :tag-id "tag"
                                               :hmac-secret nil
                                               :device-count 1
                                               :tag-count 1
                                               :events-per-second 2.0
                                               :duration-seconds 1
                                               :invalid-ratio 0.0
                                               :command-listen-enabled? true})]
        (is (= 1 (:sent result)))
        (is (= 1 (:publish-failed result)))
        (is (= 0 (:commands-received result)))
        (is (= 2000 (:duration-ms result)))
        (is (= 0.5 (:events-per-second result)))
        (is (= ["devices/door/events/nfc"
                "devices/door/events/nfc"]
               (mapv :topic @published)))
        (is (= [:connect
                :set-callback
                [:subscribe "devices/door/commands/door" 0]
                :shutdown-hook
                [:sleep 500]
                :disconnect
                :close]
               @calls))))))

(deftest run-simulation-stops-before-publishing-when-shutdown-hook-runs
  (let [calls (atom [])
        times (atom [1000 1000])
        client (proxy [MqttClient]
                   ["tcp://localhost:1883" "test-client" (MemoryPersistence.)]
                 (connect [_]
                   (swap! calls conj :connect))
                 (publish [_ _]
                   (swap! calls conj :publish))
                 (isConnected []
                   false)
                 (disconnect []
                   (swap! calls conj :disconnect))
                 (close []
                   (swap! calls conj :close)))]
    (with-redefs [simulator/make-client (fn [_ _] client)
                  simulator/current-time-millis (fn []
                                                  (let [value (first @times)]
                                                    (swap! times rest)
                                                    value))
                  simulator/add-shutdown-hook! (fn [f]
                                                 (f)
                                                 (swap! calls conj :shutdown-hook))]
      (is (= {:sent 0
              :publish-failed 0
              :commands-received 0
              :duration-ms 1
              :events-per-second 0.0}
             (simulator/run-simulation! {:mode :single
                                         :broker-uri "tcp://localhost:1883"
                                         :tls-enabled? false
                                         :username nil
                                         :password nil
                                         :qos 0
                                         :device-id "door"
                                         :tag-id "tag"
                                         :hmac-secret nil
                                         :device-count 1
                                         :tag-count 1
                                         :events-per-second 1.0
                                         :duration-seconds 1
                                         :invalid-ratio 0.0
                                         :command-listen-enabled? false})))
      (is (= [:connect :shutdown-hook :close] @calls)))))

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
    (is (= 5.0 (:events-per-second result))))
  (is (= 1 (:duration-ms (simulator/summary {:started-at 1000
                                             :stopped-at 1000
                                             :sent 1
                                             :publish-failed 0
                                             :commands-received 0})))))

(deftest main-prints-json-summary
  (with-redefs [simulator/config (fn [args]
                                  (is (= ["single"] args))
                                  {:mode :single})
                simulator/run-simulation! (fn [cfg]
                                            (is (= {:mode :single} cfg))
                                            {:sent 1
                                             :publish-failed 0
                                             :commands-received 0
                                             :duration-ms 1
                                             :events-per-second 1000.0})]
    (is (= "{\"sent\":1,\"publish-failed\":0,\"commands-received\":0,\"duration-ms\":1,\"events-per-second\":1000.0}\n"
           (with-out-str (simulator/-main "single"))))))
