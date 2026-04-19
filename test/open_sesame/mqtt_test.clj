(ns open-sesame.mqtt-test
  (:require [clojure.test :refer [deftest is use-fixtures]]
            [open-sesame.db :as db]            [open-sesame.decision :as decision]            [open-sesame.mqtt :as mqtt])
  (:import (io.moquette.broker Server)
           (java.net ServerSocket)
           (java.nio.charset StandardCharsets)
           (java.util Date Properties)
           (org.eclipse.paho.client.mqttv3 MqttClient MqttMessage)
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

(use-fixtures :each
  (fn [f]
    (reset! mqtt/mqtt-client nil)
    (try
      (f)
      (finally
        (when (instance? MqttClient @mqtt/mqtt-client)
          (mqtt/stop!))))))

(deftest getenv-matches-system-getenv
  (is (= (System/getenv "PATH") (#'mqtt/getenv "PATH"))))

(deftest helper-functions-covered
  (is (nil? (#'mqtt/env-blank->nil "   ")))
  (is (= "x" (#'mqtt/env-blank->nil "x")))

  (is (= 7 (#'mqtt/parse-int "7" 0)))
  (is (= 0 (#'mqtt/parse-int "bad" 0)))
  (is (= 0 (#'mqtt/parse-int " " 0)))
  (is (= 0 (#'mqtt/parse-int nil 0)))

  (is (true? (#'mqtt/parse-bool "true" false)))
  (is (true? (#'mqtt/parse-bool "YES" false)))
  (is (false? (#'mqtt/parse-bool "no" true)))
  (is (true? (#'mqtt/parse-bool nil true)))

  (is (= 0 (#'mqtt/bounded-qos -1)))
  (is (= 1 (#'mqtt/bounded-qos 1)))
  (is (= 2 (#'mqtt/bounded-qos 9)))

  (is (= {:json {:a 1}} (#'mqtt/parse-json-payload "{\"a\":1}")))
  (is (string? (:json-error (#'mqtt/parse-json-payload "{bad"))))

  (is (= "door-1" (#'mqtt/nfc-topic-device-id "devices/door-1/events/nfc")))
  (is (= "door-2" (#'mqtt/nfc-topic-device-id "/devices/door-2/events/nfc")))
  (is (nil? (#'mqtt/nfc-topic-device-id "/devices/door-1/events/temp")))

  (is (= {:valid? true}
         (#'mqtt/validate-nfc-event {:tag_id "abc-123"
                                     :timestamp "2026-04-19T12:00:00Z"})))
  (is (= {:valid? true}
         (#'mqtt/validate-nfc-event {:tag_id "abc-123"
                                     :timestamp 1760000000000})))
  (is (= {:valid? false :reason :missing_tag_id}
         (#'mqtt/validate-nfc-event {:timestamp "2026-04-19T12:00:00Z"})))
  (is (= {:valid? false :reason :invalid_tag_id}
         (#'mqtt/validate-nfc-event {:tag_id 123
                                     :timestamp "2026-04-19T12:00:00Z"})))
  (is (= {:valid? false :reason :missing_timestamp}
         (#'mqtt/validate-nfc-event {:tag_id "abc-123"})))
  (is (= {:valid? false :reason :invalid_timestamp}
         (#'mqtt/validate-nfc-event {:tag_id "abc-123"
                                     :timestamp "not-a-ts"})))

  (is (false? (#'mqtt/valid-epoch-millis? (inc (bigint Long/MAX_VALUE)))))
  (is (false? (#'mqtt/valid-epoch-millis? (dec (bigint Long/MIN_VALUE))))))

(deftest message-to-string-and-client-id
  (let [msg (MqttMessage. (.getBytes "{\"a\":1}" StandardCharsets/UTF_8))]
    (is (= "{\"a\":1}" (#'mqtt/message->string msg))))
  (is (.startsWith (#'mqtt/client-id) "open-sesame-")))

(deftest process-message-handles-all-branches
  (let [stored (atom [])]
    (with-redefs [db/store-mqtt-message! (fn [m]
                                           (swap! stored conj m)
                                           true)]
      (is (= :ignored
             (mqtt/process-message! {:msg-topic "/devices/x"
                                     :qos 0
                                     :retained? true
                                     :payload "{\"x\":1}"
                                     :ignore-retained? true
                                     :received-at (Date.)})))
      (is (empty? @stored))

      (is (= :processed
             (mqtt/process-message! {:msg-topic "/devices/d1"
                                     :qos 1
                                     :retained? false
                                     :payload "{\"deviceId\":\"d1\"}"
                                     :ignore-retained? false
                                     :received-at (Date.)})))

      (is (= :processed
             (mqtt/process-message! {:msg-topic "/devices/d2"
                                     :qos 1
                                     :retained? false
                                     :payload "{bad"
                                     :ignore-retained? false
                                     :received-at (Date.)})))

      (is (= 2 (count @stored)))
      (is (= "d1" (get-in @stored [0 :json-payload :deviceId])))
      (is (string? (get-in @stored [1 :json-error]))))))

(deftest process-message-handles-nfc-topic-contract
  (let [stored (atom [])]
    (with-redefs [db/store-mqtt-message! (fn [m]
                                           (swap! stored conj m)
                                           true)
                  decision/decide (fn [_] {:decision :allow
                                           :reason :authorized
                                           :device-id "front-door"
                                           :tag-id "a1"
                                           :timestamp "2026-04-19T12:00:00Z"})]
      (let [result (mqtt/process-message! {:msg-topic "devices/front-door/events/nfc"
                                           :qos 1
                                           :retained? false
                                           :payload "{\"tag_id\":\"a1\",\"timestamp\":\"2026-04-19T12:00:00Z\"}"
                                           :ignore-retained? false
                                           :received-at (Date.)})]
        (is (= :allow (:decision result)))
        (is (= :authorized (:reason result))))

      (is (= :processed
             (mqtt/process-message! {:msg-topic "/devices/back-door/events/nfc"
                                     :qos 1
                                     :retained? false
                                     :payload "{\"tag_id\":123,\"timestamp\":\"2026-04-19T12:00:00Z\"}"
                                     :ignore-retained? false
                                     :received-at (Date.)})))

      (is (= :processed
             (mqtt/process-message! {:msg-topic "/devices/back-door/events/nfc"
                                     :qos 1
                                     :retained? false
                                     :payload "{bad"
                                     :ignore-retained? false
                                     :received-at (Date.)})))

      (is (= 3 (count @stored)))
      (is (= "a1" (get-in @stored [0 :json-payload :tag_id])))
      (is (= 123 (get-in @stored [1 :json-payload :tag_id])))
      (is (string? (get-in @stored [2 :json-error]))))))

(deftest process-message-nfc-allow-and-deny
  (let [stored (atom [])]
    (with-redefs [db/store-mqtt-message! (fn [m]
                                           (swap! stored conj m)
                                           true)
                  decision/decide (fn [_] {:decision :allow
                                           :reason :authorized
                                           :device-id "front-door"
                                           :tag-id "tag-allow"
                                           :timestamp "2026-04-19T12:00:00Z"})]
      (let [result (mqtt/process-message! {:msg-topic "devices/front-door/events/nfc"
                                           :qos 1
                                           :retained? false
                                           :payload "{\"tag_id\":\"tag-allow\",\"timestamp\":\"2026-04-19T12:00:00Z\"}"
                                           :ignore-retained? false
                                           :received-at (Date.)})]
        (is (= :allow (:decision result)))
        (is (= :authorized (:reason result)))
        (is (= "front-door" (:device-id result)))
        (is (= "tag-allow" (:tag-id result)))))

    (with-redefs [db/store-mqtt-message! (fn [m]
                                           (swap! stored conj m)
                                           true)
                  decision/decide (fn [_] {:decision :deny
                                           :reason :not-authorized
                                           :device-id "front-door"
                                           :tag-id "tag-deny"
                                           :timestamp "2026-04-19T12:00:00Z"})]
      (let [result (mqtt/process-message! {:msg-topic "devices/front-door/events/nfc"
                                           :qos 1
                                           :retained? false
                                           :payload "{\"tag_id\":\"tag-deny\",\"timestamp\":\"2026-04-19T12:00:00Z\"}"
                                           :ignore-retained? false
                                           :received-at (Date.)})]
        (is (= :deny (:decision result)))
        (is (= :not-authorized (:reason result)))
        (is (= "front-door" (:device-id result)))
        (is (= "tag-deny" (:tag-id result)))))))

(deftest start-and-stop-with-auth-and-bounded-qos
  (let [port (free-port)
        broker-uri (str "tcp://127.0.0.1:" port)
        broker (start-broker! port)]
    (try
      (with-redefs [mqtt/getenv (fn [k]
                                  (case k
                                    "MQTT_BROKER_URI" broker-uri
                                    "MQTT_TOPIC" "/devices/#"
                                    "MQTT_USERNAME" "user"
                                    "MQTT_PASSWORD" "secret"
                                    "MQTT_QOS" "9"
                                    "MQTT_IGNORE_RETAINED" "yes"
                                    nil))]
        (mqtt/start!)
        (is (some? @mqtt/mqtt-client))
        (mqtt/stop!)
        (is (nil? @mqtt/mqtt-client)))
      (finally
        (.stopServer broker)))))

(deftest start-uses-default-topic-when-env-missing
  (let [port (free-port)
        broker-uri (str "tcp://127.0.0.1:" port)
        broker (start-broker! port)]
    (try
      (with-redefs [mqtt/getenv (fn [k]
                                  (case k
                                    "MQTT_BROKER_URI" broker-uri
                                    "MQTT_TOPIC" nil
                                    "MQTT_USERNAME" nil
                                    "MQTT_PASSWORD" nil
                                    "MQTT_QOS" nil
                                    "MQTT_IGNORE_RETAINED" nil
                                    nil))
                    mqtt/default-topic "/devices/#"]
        (mqtt/start!)
        (is (some? @mqtt/mqtt-client))
        (mqtt/stop!)
        (is (nil? @mqtt/mqtt-client)))
      (finally
        (.stopServer broker)))))

(deftest start-uses-default-broker-uri-when-env-missing
  (let [port (free-port)
        broker-uri (str "tcp://127.0.0.1:" port)
        broker (start-broker! port)]
    (try
      (with-redefs [mqtt/getenv (fn [k]
                                  (case k
                                    "MQTT_BROKER_URI" nil
                                    "MQTT_TOPIC" "/devices/#"
                                    "MQTT_USERNAME" nil
                                    "MQTT_PASSWORD" nil
                                    "MQTT_QOS" nil
                                    "MQTT_IGNORE_RETAINED" nil
                                    nil))
                    mqtt/default-broker-uri broker-uri]
        (mqtt/start!)
        (is (some? @mqtt/mqtt-client))
        (mqtt/stop!)
        (is (nil? @mqtt/mqtt-client)))
      (finally
        (.stopServer broker)))))

(deftest callback-connection-lost-logs-error
  (let [cause (ex-info "lost" {})
        cb (#'mqtt/mqtt-callback false)]
    (is (nil? (.connectionLost cb cause)))))

(deftest start-when-already-running
  (let [sentinel (Object.)]
    (reset! mqtt/mqtt-client sentinel)
    (mqtt/start!)
    (is (identical? sentinel @mqtt/mqtt-client))))

(deftest stop-when-no-client
  (reset! mqtt/mqtt-client nil)
  (mqtt/stop!)
  (is (nil? @mqtt/mqtt-client)))

(deftest stop-with-disconnected-client
  (let [client (MqttClient. "tcp://127.0.0.1:1883"
                            (str "open-sesame-test-" (System/currentTimeMillis))
                            (MemoryPersistence.))]
    (reset! mqtt/mqtt-client client)
    (mqtt/stop!)
    (is (nil? @mqtt/mqtt-client))))