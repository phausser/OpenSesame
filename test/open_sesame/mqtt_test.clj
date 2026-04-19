(ns open-sesame.mqtt-test
  (:require [cheshire.core :as json]
            [clojure.test :refer [deftest is use-fixtures]]
            [open-sesame.db :as db]
            [open-sesame.decision :as decision]
            [open-sesame.mqtt :as mqtt])
  (:import (io.moquette.broker Server)
           (java.net ServerSocket)
           (java.nio.charset StandardCharsets)
           (java.util Date Properties)
           (java.util.concurrent CountDownLatch TimeUnit)
           (org.eclipse.paho.client.mqttv3 MqttCallback MqttClient MqttConnectOptions MqttMessage)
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

(defn- publish-json! [broker-uri topic client-id payload qos retained?]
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
        (.close client)))))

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
                  mqtt/publish-door-command! (fn [_] :published)
                  decision/decide (fn [_] {:decision :allow
                                           :reason :authorized
                                           :device-id "front-door"
                                           :tag-id "a1"
                                           :timestamp "2026-04-19T12:00:00Z"
                                           :correlation-id "11111111-1111-1111-1111-111111111111"
                                           :decided-at "2026-04-19T12:00:00Z"})]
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
                  mqtt/publish-door-command! (fn [_] :published)
                  decision/decide (fn [_] {:decision :allow
                                           :reason :authorized
                                           :device-id "front-door"
                                           :tag-id "tag-allow"
                                           :timestamp "2026-04-19T12:00:00Z"
                                           :correlation-id "22222222-2222-2222-2222-222222222222"
                                           :decided-at "2026-04-19T12:00:00Z"})]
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
                                           :timestamp "2026-04-19T12:00:00Z"
                                           :correlation-id "33333333-3333-3333-3333-333333333333"
                                           :decided-at "2026-04-19T12:00:00Z"})]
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

(deftest process-message-allow-publishes-door-command
  (let [published (atom nil)]
    (with-redefs [db/store-mqtt-message! (fn [_] true)
                  decision/decide (fn [_] {:decision :allow
                                           :reason :authorized
                                           :device-id "front-door"
                                           :tag-id "tag-allow"
                                           :timestamp "2026-04-19T12:00:00Z"
                                           :correlation-id "44444444-4444-4444-4444-444444444444"
                                           :decided-at "2026-04-19T12:00:00Z"})
                  mqtt/publish-door-command! (fn [command]
                                               (reset! published command)
                                               :published)]
      (let [result (mqtt/process-message! {:msg-topic "devices/front-door/events/nfc"
                                           :qos 1
                                           :retained? false
                                           :payload "{\"tag_id\":\"tag-allow\",\"timestamp\":\"2026-04-19T12:00:00Z\"}"
                                           :ignore-retained? false
                                           :received-at (Date.)})]
        (is (= :allow (:decision result)))
        (is (= {:device-id "front-door"
                :correlation-id "44444444-4444-4444-4444-444444444444"
                :decided-at "2026-04-19T12:00:00Z"}
               @published))))))

(deftest process-message-deny-does-not-publish-door-command
  (let [publish-calls (atom 0)]
    (with-redefs [db/store-mqtt-message! (fn [_] true)
                  decision/decide (fn [_] {:decision :deny
                                           :reason :not-authorized
                                           :device-id "front-door"
                                           :tag-id "tag-deny"
                                           :timestamp "2026-04-19T12:00:00Z"
                                           :correlation-id "55555555-5555-5555-5555-555555555555"
                                           :decided-at "2026-04-19T12:00:00Z"})
                  mqtt/publish-door-command! (fn [_]
                                               (swap! publish-calls inc)
                                               :published)]
      (let [result (mqtt/process-message! {:msg-topic "devices/front-door/events/nfc"
                                           :qos 1
                                           :retained? false
                                           :payload "{\"tag_id\":\"tag-deny\",\"timestamp\":\"2026-04-19T12:00:00Z\"}"
                                           :ignore-retained? false
                                           :received-at (Date.)})]
        (is (= :deny (:decision result)))
        (is (zero? @publish-calls))))))

(deftest process-message-nfc-stores-audit-event-for-allow-and-deny
  (let [audit-stored (atom [])]
    (with-redefs [db/store-mqtt-message! (fn [_] true)
                  db/store-audit-event! (fn [ev]
                                          (swap! audit-stored conj ev)
                                          true)
                  mqtt/publish-door-command! (fn [_] :published)
                  decision/decide (fn [_] {:decision :allow
                                           :reason :authorized
                                           :device-id "front-door"
                                           :tag-id "tag-audit"
                                           :timestamp "2026-04-19T12:00:00Z"
                                           :correlation-id "aaaa0001-0000-0000-0000-000000000000"
                                           :decided-at "2026-04-19T12:00:01Z"})]
      (mqtt/process-message! {:msg-topic "devices/front-door/events/nfc"
                              :qos 1
                              :retained? false
                              :payload "{\"tag_id\":\"tag-audit\",\"timestamp\":\"2026-04-19T12:00:00Z\"}"
                              :ignore-retained? false
                              :received-at (Date.)})
      (is (= 1 (count @audit-stored)))
      (let [ev (first @audit-stored)]
        (is (= "front-door" (:device-id ev)))
        (is (= "tag-audit" (:tag-id ev)))
        (is (= "2026-04-19T12:00:00Z" (:event-timestamp ev)))
        (is (inst? (:received-at ev)))
        (is (= :allow (:decision ev)))
        (is (= :authorized (:reason ev)))
        (is (= "devices/front-door/events/nfc" (:source-topic ev)))
        (is (= "aaaa0001-0000-0000-0000-000000000000" (:correlation-id ev)))
        (is (= "2026-04-19T12:00:01Z" (:decided-at ev)))
        (is (string? (:raw-payload ev)))))

    (with-redefs [db/store-mqtt-message! (fn [_] true)
                  db/store-audit-event! (fn [ev]
                                          (swap! audit-stored conj ev)
                                          true)
                  decision/decide (fn [_] {:decision :deny
                                           :reason :not-authorized
                                           :device-id "back-door"
                                           :tag-id "tag-denied"
                                           :timestamp "2026-04-19T12:00:00Z"
                                           :correlation-id "bbbb0002-0000-0000-0000-000000000000"
                                           :decided-at "2026-04-19T12:00:02Z"})]
      (mqtt/process-message! {:msg-topic "/devices/back-door/events/nfc"
                              :qos 0
                              :retained? false
                              :payload "{\"tag_id\":\"tag-denied\",\"timestamp\":\"2026-04-19T12:00:00Z\"}"
                              :ignore-retained? false
                              :received-at (Date.)})
      (is (= 2 (count @audit-stored)))
      (let [ev (second @audit-stored)]
        (is (= :deny (:decision ev)))
        (is (= :not-authorized (:reason ev)))
        (is (= "/devices/back-door/events/nfc" (:source-topic ev)))))))

(deftest publish-door-command-retries-and-succeeds
  (let [attempts (atom 0)]
    (with-redefs [mqtt/mqtt-client (atom (Object.))
                  mqtt/do-publish! (fn [_ _ _]
                                     (swap! attempts inc)
                                     (when (= 1 @attempts)
                                       (throw (ex-info "temporary publish failure" {}))))]
      (is (= :published
             (mqtt/publish-door-command! {:device-id "front-door"
                                          :correlation-id "77777777-7777-7777-7777-777777777777"
                                          :decided-at "2026-04-19T12:00:00Z"})))
      (is (= 2 @attempts)))))

(deftest publish-door-command-fails-after-max-attempts
  (let [attempts (atom 0)]
    (with-redefs [mqtt/mqtt-client (atom (Object.))
                  mqtt/do-publish! (fn [_ _ _]
                                     (swap! attempts inc)
                                     (throw (ex-info "publish failure" {})))]
      (is (= :failed
             (mqtt/publish-door-command! {:device-id "front-door"
                                          :correlation-id "88888888-8888-8888-8888-888888888888"
                                          :decided-at "2026-04-19T12:00:00Z"})))
      (is (= mqtt/command-publish-max-attempts @attempts)))))

(deftest publish-door-command-fails-when-client-not-running
  (with-redefs [mqtt/mqtt-client (atom nil)]
    (is (= :failed
           (mqtt/publish-door-command! {:device-id "front-door"
                                        :correlation-id "99999999-9999-9999-9999-999999999999"
                                        :decided-at "2026-04-19T12:00:00Z"})))))

(deftest e2e-nfc-allow-publishes-door-command
  (let [port (free-port)
        broker-uri (str "tcp://127.0.0.1:" port)
        broker (start-broker! port)
        command-topic "devices/front-door/commands/door"
        latch (CountDownLatch. 1)
        received-topic (atom nil)
        received-payload (atom nil)
        subscriber (MqttClient. broker-uri "open-sesame-test-subscriber" (MemoryPersistence.))]
    (try
      (.setCallback subscriber
                    (reify MqttCallback
                      (connectionLost [_ _])
                      (messageArrived [_ topic message]
                        (reset! received-topic topic)
                        (reset! received-payload (String. (.getPayload message) StandardCharsets/UTF_8))
                        (.countDown latch))
                      (deliveryComplete [_ _])))
      (.connect subscriber)
      (.subscribe subscriber command-topic mqtt/command-qos)

      (with-redefs [mqtt/getenv (fn [k]
                                  (case k
                                    "MQTT_BROKER_URI" broker-uri
                                    "MQTT_TOPIC" "devices/#"
                                    "MQTT_QOS" "0"
                                    "MQTT_IGNORE_RETAINED" "false"
                                    nil))
                    db/store-mqtt-message! (fn [_] true)
                    decision/decide (fn [_] {:decision :allow
                                             :reason :authorized
                                             :device-id "front-door"
                                             :tag-id "tag-e2e"
                                             :timestamp "2026-04-19T12:00:00Z"
                                             :correlation-id "66666666-6666-6666-6666-666666666666"
                                             :decided-at "2026-04-19T12:00:00Z"})]
        (mqtt/start!)
        (publish-json! broker-uri
                       "devices/front-door/events/nfc"
                       "open-sesame-test-publisher"
                       "{\"tag_id\":\"tag-e2e\",\"timestamp\":\"2026-04-19T12:00:00Z\"}"
                       0
                       false)

        (is (.await latch 5000 TimeUnit/MILLISECONDS)
            "Expected command message to be published for allow decision")
        (is (= command-topic @received-topic))
        (let [command (json/parse-string @received-payload true)]
          (is (= "open" (:action command)))
          (is (= "66666666-6666-6666-6666-666666666666" (:correlation_id command)))
          (is (= "2026-04-19T12:00:00Z" (:decided_at command)))))

      (finally
        (mqtt/stop!)
        (when (.isConnected subscriber)
          (.disconnect subscriber))
        (.close subscriber)
        (.stopServer broker)))))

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