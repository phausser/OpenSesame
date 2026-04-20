(ns open-sesame.mqtt-test
  (:require [cheshire.core :as json]
            [clojure.java.shell :as sh]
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

(defn- connect-options
  ([]
   (doto (MqttConnectOptions.)
     (.setCleanSession true)))
  ([username password]
   (doto (connect-options)
     (.setUserName username)
     (.setPassword (.toCharArray password)))))

(defn- docker-available? []
  (zero? (:exit (sh/sh "docker" "info"))))

(defn- delete-recursively! [path]
  (let [root (java.io.File. path)]
    (when (.exists root)
      (doseq [file (reverse (file-seq root))]
        (.delete file)))))

(defn- create-acl-test-dir! []
  (let [dir (str "target/mosquitto-acl-test-" (random-uuid))]
    (.mkdirs (java.io.File. dir))
    (.getAbsolutePath (java.io.File. dir))))

(defn- build-mosquitto-conf [port]
  (str "allow_anonymous false\n"
       "password_file /mosquitto/config/passwords\n"
       "acl_file /mosquitto/config/mosquitto.acl\n"
       "persistence false\n"
       "listener " port " 0.0.0.0\n"
       "log_dest stdout\n"))

(defn- build-mosquitto-acl []
  (str "pattern write devices/%u/events/#\n"
       "\n"
       "user backend\n"
       "topic read devices/+/events/#\n"))

(defn- docker-run! [& args]
  (apply sh/sh "docker" args))

(def test-ca-cert
  (str "-----BEGIN CERTIFICATE-----\n"
       "MIIDHTCCAgWgAwIBAgIUQzamD9Mh4EvwdHV30ndx15+bc8IwDQYJKoZIhvcNAQEL\n"
       "BQAwHjEcMBoGA1UEAwwTb3Blbi1zZXNhbWUtdGVzdC1jYTAeFw0yNjA0MTkxODU4\n"
       "MTJaFw0yNjA0MjAxODU4MTJaMB4xHDAaBgNVBAMME29wZW4tc2VzYW1lLXRlc3Qt\n"
       "Y2EwggEiMA0GCSqGSIb3DQEBAQUAA4IBDwAwggEKAoIBAQDvcL6aA5va7t7igsS2\n"
       "j6m1VgZjFvupIXd0T+682d0y3EjTW44BDrD6iuKknJ0EeEHAbOTarCjJOJPx9ipR\n"
       "I+r7LbovyepJyzMkQiLx+PukMnJf7EHlJfgzTTGe+ddTPJT+8P+HIvYuuaotx3qn\n"
       "Tx2ntrtUN7l+M/wPEX0AoSodsat28B6uWJzf6gqtdswQUUjTHzXartfB16/TLnP6\n"
       "s+YHbAO5BuxyzUw8wRNQit98Zvp7MamKwJ+YI8AhiTuNCOVgGOwqykdZAgevlGFn\n"
       "eLAHt+mOQ4KXVyfW/IcwB/O1xBiEYER5fS90GVjUHkL3txzU2YtWL/HME1mTghvr\n"
       "wvcBAgMBAAGjUzBRMB0GA1UdDgQWBBTBB7IVS9KmzzCAQ/VFFkHaOs2zsjAfBgNV\n"
       "HSMEGDAWgBTBB7IVS9KmzzCAQ/VFFkHaOs2zsjAPBgNVHRMBAf8EBTADAQH/MA0G\n"
       "CSqGSIb3DQEBCwUAA4IBAQAIX2y2jAzSNs9LdIpKvFMsYCOMm6OaEkRD5t4gyDfR\n"
       "WthrYNT8yOJ7E83g6nposhNwlsw8PfGfwhG+s+KOp4+OO0WSYJQnC3/ylJbAknW2\n"
       "5J0iGuZ3V+NjqsaUs2K5YISKXJTCFrqzslfC+dohnubXKQ8XZ15D54fzoeqmgtFm\n"
       "464tJOL7S+C77faEdITbWdzXGOJfwEO0qEDlqD4QIXhEkpkX0+s+LGWSMpusNjFY\n"
       "CLGzR8kFaNNg1Z8WUJ/mdZGSW5PS7GXK0TpAXxhGoMxZ/cZBq+TpNvLISzGBeGZt\n"
       "mDtb9P2++lzJI9vi1yw8PWwW32ZFGi3taUADC4C2it/m\n"
       "-----END CERTIFICATE-----\n"))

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

(deftest mqtt-security-config-helpers
  (with-redefs [mqtt/getenv (fn [k]
                              (case k
                                "MQTT_TLS_ENABLED" "true"
                                "MQTT_BROKER_URI" nil
                                "MQTT_TOPIC" "devices/#"
                                "MQTT_USERNAME" "open-sesame-backend"
                                "MQTT_PASSWORD" "backend-secret"
                                "MQTT_QOS" "2"
                                "MQTT_IGNORE_RETAINED" "yes"
                                "MQTT_CA_CERT_PATH" "/tmp/ca.crt"
                                nil))]
    (let [config (#'mqtt/mqtt-config)]
      (is (true? (#'mqtt/mqtt-tls-enabled?)))
      (is (= mqtt/default-secure-broker-uri (:broker-uri config)))
      (is (= "devices/#" (:topic config)))
      (is (= "open-sesame-backend" (:username config)))
      (is (= "backend-secret" (:password config)))
      (is (= 2 (:qos config)))
      (is (true? (:ignore-retained? config)))
      (is (true? (:tls-enabled? config)))
      (is (= "/tmp/ca.crt" (:ca-cert-path config)))))

  (with-redefs [mqtt/getenv (fn [k]
                              (case k
                                "MQTT_TLS_ENABLED" nil
                                "MQTT_BROKER_URI" nil
                                "MQTT_TOPIC" nil
                                "MQTT_CA_CERT_PATH" nil
                                nil))]
    (is (= mqtt/default-broker-uri (#'mqtt/mqtt-broker-uri false)))
    (is (= mqtt/default-topic (#'mqtt/mqtt-topic-filter)))
    (is (= mqtt/default-ca-cert-path (#'mqtt/mqtt-ca-cert-path)))))

(deftest load-certificates-and-build-connect-options
  (let [cert-file (doto (java.io.File/createTempFile "open-sesame-ca" ".crt")
                    (.deleteOnExit))
        multi-cert-file (doto (java.io.File/createTempFile "open-sesame-multi-ca" ".crt")
                          (.deleteOnExit))
        empty-file (doto (java.io.File/createTempFile "open-sesame-empty-ca" ".crt")
                     (.deleteOnExit))
        fake-socket-factory (javax.net.SocketFactory/getDefault)]
    (spit cert-file test-ca-cert)
    (spit multi-cert-file (str test-ca-cert test-ca-cert))
    (spit empty-file "")

    (is (= 1 (count (#'mqtt/load-certificates (.getPath cert-file)))))
    (is (= 2 (count (#'mqtt/load-certificates (.getPath multi-cert-file)))))
    (is (instance? javax.net.SocketFactory
                   (#'mqtt/ssl-socket-factory (.getPath multi-cert-file))))
    (is (thrown-with-msg? clojure.lang.ExceptionInfo
                          #"does not exist"
                          (#'mqtt/load-certificates "/tmp/open-sesame-missing-ca.crt")))
    (is (thrown-with-msg? clojure.lang.ExceptionInfo
                          #"did not contain any certificates"
                          (#'mqtt/load-certificates (.getPath empty-file))))

    (with-redefs [mqtt/ssl-socket-factory (fn [path]
                                            (is (= (.getPath cert-file) path))
                                            fake-socket-factory)]
      (let [options (#'mqtt/build-connect-options {:username "open-sesame-backend"
                                                   :password "backend-secret"
                                                   :tls-enabled? true
                                                   :ca-cert-path (.getPath cert-file)})]
        (is (= "open-sesame-backend" (.getUserName options)))
        (is (= "backend-secret" (String. (.getPassword options))))
        (is (identical? fake-socket-factory (.getSocketFactory options)))
        (is (.isAutomaticReconnect options))
        (is (.isCleanSession options))))

    (let [options (#'mqtt/build-connect-options {:username nil
                                                 :password nil
                                                 :tls-enabled? false
                                                 :ca-cert-path nil})]
      (is (nil? (.getUserName options)))
      (is (nil? (.getPassword options)))
      (is (nil? (.getSocketFactory options))))))

(deftest start-and-stop-with-auth-and-tls-configured
  (let [port (free-port)
        broker-uri (str "tcp://127.0.0.1:" port)
        broker (start-broker! port)
        ca-path (str "/tmp/open-sesame-ca-" (System/currentTimeMillis) ".crt")
        seen-ca-path (atom nil)]
    (spit ca-path test-ca-cert)
    (try
      (with-redefs [mqtt/getenv (fn [k]
                                  (case k
                                    "MQTT_BROKER_URI" broker-uri
                                    "MQTT_TOPIC" "devices/#"
                                    "MQTT_USERNAME" "open-sesame-backend"
                                    "MQTT_PASSWORD" "backend-secret"
                                    "MQTT_TLS_ENABLED" "true"
                                    "MQTT_CA_CERT_PATH" ca-path
                                    "MQTT_QOS" "1"
                                    "MQTT_IGNORE_RETAINED" "false"
                                    nil))
                    mqtt/ssl-socket-factory (fn [path]
                                              (reset! seen-ca-path path)
                                              nil)]
        (mqtt/start!)
        (is (some? @mqtt/mqtt-client))
        (is (= ca-path @seen-ca-path))
        (mqtt/stop!)
        (is (nil? @mqtt/mqtt-client)))
      (finally
        (.stopServer broker)
        (.delete (java.io.File. ca-path))))))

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

(deftest e2e-acl-blocks-foreign-device-topic
  (if-not (docker-available?)
    (is true "Skipping ACL integration test because Docker is not available")
    (let [port (free-port)
          broker-uri (str "tcp://127.0.0.1:" port)
          test-dir (create-acl-test-dir!)
          conf-path (str test-dir "/mosquitto.conf")
          acl-path (str test-dir "/mosquitto.acl")
          passwords-path (str test-dir "/passwords")
          container-name (str "open-sesame-mosquitto-acl-" (random-uuid))
          subscriber (MqttClient. broker-uri (str "backend-sub-" (random-uuid)) (MemoryPersistence.))
          publisher (MqttClient. broker-uri (str "device-a-pub-" (random-uuid)) (MemoryPersistence.))
          allowed-latch (CountDownLatch. 1)
          forbidden-latch (CountDownLatch. 1)
          allowed-topic "devices/device-a/events/nfc"
          forbidden-topic "devices/device-b/events/nfc"
          allowed-msg (MqttMessage. (.getBytes "{\"tag_id\":\"a\",\"timestamp\":\"2026-04-19T12:00:00Z\"}" StandardCharsets/UTF_8))
          forbidden-msg (MqttMessage. (.getBytes "{\"tag_id\":\"b\",\"timestamp\":\"2026-04-19T12:00:00Z\"}" StandardCharsets/UTF_8))]
      (spit conf-path (build-mosquitto-conf port))
      (spit acl-path (build-mosquitto-acl))
      ;; Override the entrypoint so mosquitto_passwd runs as root (UID 0) rather
      ;; than being su-exec'd to the mosquitto user (UID 1883) by
      ;; docker-entrypoint.sh.  Without this, UID 1883 cannot write to the
      ;; host-owned directory and the passwords file is never created.  Docker
      ;; then silently mounts a directory (not a file) at the container path,
      ;; causing Mosquitto to report "Unable to open pwfile".
      ;; The broker's own entrypoint later chowns the file to mosquitto:mosquitto,
      ;; so Mosquitto can read it even with the default 0600 mode.
      (let [create-backend (docker-run! "run" "--rm"
                                        "--entrypoint" "mosquitto_passwd"
                                        "-v" (str test-dir ":/work")
                                        "eclipse-mosquitto:2"
                                        "-b" "-c" "/work/passwords" "backend" "backend-secret")
            create-device-a (docker-run! "run" "--rm"
                                         "--entrypoint" "mosquitto_passwd"
                                         "-v" (str test-dir ":/work")
                                         "eclipse-mosquitto:2"
                                         "-b" "/work/passwords" "device-a" "device-a-secret")]
        (is (zero? (:exit create-backend)) (:err create-backend))
        (is (zero? (:exit create-device-a)) (:err create-device-a)))

      (try
        (let [start-broker (docker-run! "run" "-d"
                                        "--name" container-name
                                        "-p" (str port ":" port)
                                        ;; Do NOT use :ro — the eclipse-mosquitto 2.x
                                        ;; docker-entrypoint.sh runs
                                        ;;   find /mosquitto … -exec chown mosquitto:mosquitto {} +
                                        ;; to fix ownership before dropping privileges via su-exec.
                                        ;; chown on a read-only bind-mount fails, which triggers
                                        ;; set -e in the entrypoint and kills the container before
                                        ;; mosquitto even starts.
                                        "-v" (str conf-path ":/mosquitto/config/mosquitto.conf")
                                        "-v" (str acl-path ":/mosquitto/config/mosquitto.acl")
                                        "-v" (str passwords-path ":/mosquitto/config/passwords")
                                        "eclipse-mosquitto:2")]
          (is (zero? (:exit start-broker)) (:err start-broker)))

        (.setCallback subscriber
                      (reify MqttCallback
                        (connectionLost [_ _])
                        (messageArrived [_ topic _message]
                          (cond
                            (= topic allowed-topic) (.countDown allowed-latch)
                            (= topic forbidden-topic) (.countDown forbidden-latch)))
                        (deliveryComplete [_ _])))

        ;; Give the container time to start listening before connect attempts.
        ;; Use a short per-attempt connection timeout so a "black-hole" port
        ;; (Docker port-mapping set up but Mosquitto not yet bound) does not
        ;; silently eat the full Paho 30-second default timeout per retry.
        (let [max-retries 60
              retry-delay 1000
              readiness-opts (doto (connect-options "backend" "backend-secret")
                               (.setConnectionTimeout 3))]
          (loop [attempt 0]
            (let [ready? (try
                           (let [test-client (MqttClient. broker-uri (str "connectivity-test-" (random-uuid)) (MemoryPersistence.))]
                             (.connect test-client readiness-opts)
                             (.disconnect test-client)
                             (.close test-client)
                             true)
                           (catch Exception ex
                             (if (< attempt max-retries)
                               false
                               (throw (Exception. (str "Broker failed to become ready after "
                                                       max-retries " attempts: " (.getMessage ex)
                                                       "\nContainer logs:\n"
                                                       (:out (docker-run! "logs" container-name))))))))]
              (when-not ready?
                (Thread/sleep retry-delay)
                (recur (inc attempt))))))

        (.connect subscriber (connect-options "backend" "backend-secret"))
        (.subscribe subscriber "devices/+/events/#" 1)

        (.setQos allowed-msg 1)
        (.setQos forbidden-msg 1)

        (.connect publisher (connect-options "device-a" "device-a-secret"))
        (.publish publisher allowed-topic allowed-msg)
        (is (.await allowed-latch 5000 TimeUnit/MILLISECONDS)
            "Expected backend to receive allowed device-a event")

        (try
          (.publish publisher forbidden-topic forbidden-msg)
          (catch Exception _
            nil))

        (is (not (.await forbidden-latch 1500 TimeUnit/MILLISECONDS))
            "Expected ACL to block publishing to foreign device topic")

        (finally
          (when (.isConnected publisher)
            (.disconnect publisher))
          (.close publisher)
          (when (.isConnected subscriber)
            (.disconnect subscriber))
          (.close subscriber)
          (docker-run! "rm" "-f" container-name)
          (delete-recursively! test-dir))))))