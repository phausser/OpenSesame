(ns open-sesame.mqtt-test
  (:require [clojure.test :refer [deftest is use-fixtures]]
            [cheshire.core :as json]
            [open-sesame.auth :as auth]
            [open-sesame.db :as db]
            [open-sesame.decision :as decision]
            [open-sesame.mqtt :as mqtt])
  (:import (java.nio.charset StandardCharsets)
           (java.util Date)
           (org.eclipse.paho.client.mqttv3 MqttClient MqttMessage)
           (org.eclipse.paho.client.mqttv3.persist MemoryPersistence)))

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

(deftest helper-functions-parse-bound-and-validate-inputs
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

(deftest mqtt-config-uses-security-env-and-defaults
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
                                "MQTT_HMAC_ENABLED" "true"
                                "MQTT_HMAC_SECRETS" "front-door:front-secret,side-door:side-secret"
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
      (is (= "/tmp/ca.crt" (:ca-cert-path config)))
      (is (= {:enabled? true
              :secrets {"front-door" "front-secret"
                        "side-door" "side-secret"}}
             (:hmac config)))))

  (with-redefs [mqtt/getenv (fn [k]
                              (case k
                                "MQTT_TLS_ENABLED" nil
                                "MQTT_BROKER_URI" nil
                                "MQTT_TOPIC" nil
                                "MQTT_CA_CERT_PATH" nil
                                "MQTT_HMAC_ENABLED" nil
                                nil))]
    (is (= mqtt/default-broker-uri (#'mqtt/mqtt-broker-uri false)))
    (is (= mqtt/default-topic (#'mqtt/mqtt-topic-filter)))
    (is (= mqtt/default-ca-cert-path (#'mqtt/mqtt-ca-cert-path))))

  (with-redefs [mqtt/getenv (fn [k]
                              (case k
                                "MQTT_TLS_ENABLED" "false"
                                "MQTT_BROKER_URI" "tcp://broker.example:1883"
                                "MQTT_TOPIC" "   "
                                "MQTT_USERNAME" "   "
                                "MQTT_PASSWORD" "   "
                                "MQTT_QOS" nil
                                "MQTT_IGNORE_RETAINED" nil
                                "MQTT_CA_CERT_PATH" nil
                                "MQTT_HMAC_ENABLED" "false"
                                "MQTT_HMAC_SECRETS" "ignored-door:ignored-secret"
                                nil))]
    (let [config (#'mqtt/mqtt-config)]
      (is (= "tcp://broker.example:1883" (:broker-uri config)))
      (is (= mqtt/default-topic (:topic config)))
      (is (nil? (:username config)))
      (is (nil? (:password config)))
      (is (= mqtt/default-qos (:qos config)))
      (is (false? (:ignore-retained? config)))
      (is (false? (:tls-enabled? config)))
      (is (= {:enabled? false :secrets {}} (:hmac config))))))

(deftest hmac-config-parses-device-secrets-and-rejects-empty-enabled-config
  (is (= {"front-door" "front-secret"
          "side-door" "side:secret"}
         (#'mqtt/parse-hmac-secrets " front-door : front-secret , bad-entry ,side-door:side:secret,:missing-device,missing-secret: ")))
  (is (= {} (#'mqtt/parse-hmac-secrets nil)))
  (is (nil? (#'mqtt/validate-hmac-config! {:enabled? false :secrets {}})))
  (is (nil? (#'mqtt/validate-hmac-config! {:enabled? true :secrets {"front-door" "secret"}})))
  (is (thrown-with-msg? clojure.lang.ExceptionInfo
                        #"MQTT HMAC is enabled"
                        (#'mqtt/validate-hmac-config! {:enabled? true :secrets {}}))))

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

(deftest message-to-string-and-client-id
  (let [msg (MqttMessage. (.getBytes "{\"a\":1}" StandardCharsets/UTF_8))]
    (is (= "{\"a\":1}" (#'mqtt/message->string msg))))
  (is (.startsWith (#'mqtt/client-id) "open-sesame-")))

(deftest process-message-ignores-retained-and-stores-valid-or-invalid-json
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

(defn- signed-nfc-payload [device-id tag-id timestamp secret]
  (let [signature (auth/hmac-sha256-hex secret
                                        (auth/canonical-nfc-message
                                         {:device-id device-id
                                          :tag-id tag-id
                                          :timestamp timestamp}))]
    (json/generate-string {:tag_id tag-id
                           :timestamp timestamp
                           :signature signature})))

(deftest process-message-nfc-validates-hmac-when-enabled
  (let [published (atom 0)
        audit-stored (atom [])
        payload (signed-nfc-payload "front-door"
                                    "tag-allow"
                                    "2026-04-19T12:00:00Z"
                                    "front-secret")]
    (with-redefs [db/store-mqtt-message! (fn [_] true)
                  db/store-audit-event! (fn [ev]
                                          (swap! audit-stored conj ev)
                                          true)
                  decision/decide (fn [_] {:decision :allow
                                           :reason :authorized
                                           :device-id "front-door"
                                           :tag-id "tag-allow"
                                           :timestamp "2026-04-19T12:00:00Z"
                                           :correlation-id "cccc0001-0000-0000-0000-000000000000"
                                           :decided-at "2026-04-19T12:00:00Z"})
                  mqtt/publish-door-command! (fn [_]
                                               (swap! published inc)
                                               :published)]
      (let [result (mqtt/process-message! {:msg-topic "devices/front-door/events/nfc"
                                           :qos 1
                                           :retained? false
                                           :payload payload
                                           :ignore-retained? false
                                           :hmac {:enabled? true
                                                  :secrets {"front-door" "front-secret"}}
                                           :received-at (Date.)})]
        (is (= :allow (:decision result)))
        (is (= :authorized (:reason result)))
        (is (= 1 @published))
        (is (= :authorized (:reason (first @audit-stored))))))))

(deftest process-message-nfc-denies-missing-invalid-or-unconfigured-hmac
  (let [published (atom 0)
        audit-stored (atom [])]
    (with-redefs [db/store-mqtt-message! (fn [_] true)
                  db/store-audit-event! (fn [ev]
                                          (swap! audit-stored conj ev)
                                          true)
                  decision/decide (fn [_]
                                    (throw (ex-info "Decision should not run when HMAC fails" {})))
                  mqtt/publish-door-command! (fn [_]
                                               (swap! published inc)
                                               :published)]
      (let [missing-result
            (mqtt/process-message! {:msg-topic "devices/front-door/events/nfc"
                                    :qos 1
                                    :retained? false
                                    :payload "{\"tag_id\":\"tag-1\",\"timestamp\":\"2026-04-19T12:00:00Z\"}"
                                    :ignore-retained? false
                                    :hmac {:enabled? true
                                           :secrets {"front-door" "front-secret"}}
                                    :received-at (Date.)})
            invalid-result
            (mqtt/process-message! {:msg-topic "devices/front-door/events/nfc"
                                    :qos 1
                                    :retained? false
                                    :payload "{\"tag_id\":\"tag-1\",\"timestamp\":\"2026-04-19T12:00:00Z\",\"signature\":\"bad\"}"
                                    :ignore-retained? false
                                    :hmac {:enabled? true
                                           :secrets {"front-door" "front-secret"}}
                                    :received-at (Date.)})
            missing-secret-result
            (mqtt/process-message! {:msg-topic "devices/front-door/events/nfc"
                                    :qos 1
                                    :retained? false
                                    :payload (signed-nfc-payload "front-door"
                                                                 "tag-1"
                                                                 "2026-04-19T12:00:00Z"
                                                                 "front-secret")
                                    :ignore-retained? false
                                    :hmac {:enabled? true
                                           :secrets {"side-door" "side-secret"}}
                                    :received-at (Date.)})]
        (is (= :deny (:decision missing-result)))
        (is (= :missing-signature (:reason missing-result)))
        (is (= :deny (:decision invalid-result)))
        (is (= :invalid-signature (:reason invalid-result)))
        (is (= :deny (:decision missing-secret-result)))
        (is (= :missing-device-secret (:reason missing-secret-result)))
        (is (zero? @published))
        (is (= [:missing-signature :invalid-signature :missing-device-secret]
               (mapv :reason @audit-stored)))))))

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

(deftest process-message-nfc-allow-builds-audit-event
  (let [audit-stored (atom [])]
    (with-redefs [db/store-mqtt-message! (fn [_] true)
                  db/store-audit-event! (fn [ev]
                                          (swap! audit-stored conj ev)
                                          true)
                  db/is-authorized? (fn [_ _] true)
                  db/access-rule-active-flags (fn [_ _] [])]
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

(deftest callback-connection-lost-logs-error
  (let [cause (ex-info "lost" {})
        cb (#'mqtt/mqtt-callback false {:enabled? false :secrets {}})]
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
