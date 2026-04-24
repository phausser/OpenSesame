(ns open-sesame.e2e-mqtt-test
  (:require [cheshire.core :as json]
            [clojure.java.shell :as sh]
            [clojure.string :as str]
            [clojure.test :refer [deftest is use-fixtures]]
            [open-sesame.db :as db]
            [open-sesame.decision :as decision]
            [open-sesame.mqtt :as mqtt]
            [open-sesame.test-mqtt :as test-mqtt])
  (:import (java.nio.charset StandardCharsets)
           (java.util.concurrent CountDownLatch TimeUnit)
           (org.eclipse.paho.client.mqttv3 MqttCallback MqttClient MqttMessage)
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

(defn- docker-result-context [result]
  {:exit (:exit result)
   :out (:out result)
   :err (:err result)})

(defn- require-docker-success! [description result]
  (when-not (zero? (:exit result))
    (throw (ex-info (str description " failed " (pr-str (docker-result-context result)))
                    (docker-result-context result)))))

(defn- docker-run! [& args]
  (apply sh/sh "docker" args))

(defn- docker-container-running? [container-name]
  (= "true"
     (str/trim (:out (docker-run! "inspect" "-f" "{{.State.Running}}" container-name)))))

(defn- docker-logs [container-name]
  (let [result (docker-run! "logs" container-name)]
    (str (:out result) (:err result))))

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

(use-fixtures :each
  (fn [f]
    (reset! mqtt/mqtt-client nil)
    (try
      (f)
      (finally
        (when (instance? MqttClient @mqtt/mqtt-client)
          (mqtt/stop!))))))

(deftest start-and-stop-with-auth-and-tls-configured
  (let [port (test-mqtt/free-port)
        broker-uri (str "tcp://127.0.0.1:" port)
        broker (test-mqtt/start-broker! port)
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

(deftest mqtt-listener-publishes-door-command-for-allowed-nfc-event
  (let [port (test-mqtt/free-port)
        broker-uri (str "tcp://127.0.0.1:" port)
        broker (test-mqtt/start-broker! port)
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
        (test-mqtt/publish-json! broker-uri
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
  (let [port (test-mqtt/free-port)
        broker-uri (str "tcp://127.0.0.1:" port)
        broker (test-mqtt/start-broker! port)]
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
  (let [port (test-mqtt/free-port)
        broker-uri (str "tcp://127.0.0.1:" port)
        broker (test-mqtt/start-broker! port)]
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
  (let [port (test-mqtt/free-port)
        broker-uri (str "tcp://127.0.0.1:" port)
        broker (test-mqtt/start-broker! port)]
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

(deftest e2e-acl-blocks-foreign-device-topic
  (if-not (docker-available?)
    (is true "Skipping ACL integration test because Docker is not available")
    (let [port (test-mqtt/free-port)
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
      (let [create-backend (docker-run! "run" "--rm"
                                        "-v" (str test-dir ":/work")
                                        "eclipse-mosquitto:2"
                                        "mosquitto_passwd" "-b" "-c" "/work/passwords" "backend" "backend-secret")
            create-device-a (docker-run! "run" "--rm"
                                         "-v" (str test-dir ":/work")
                                         "eclipse-mosquitto:2"
                                         "mosquitto_passwd" "-b" "/work/passwords" "device-a" "device-a-secret")]
        (is (zero? (:exit create-backend)) (:err create-backend))
        (require-docker-success! "Creating backend password entry" create-backend)
        (is (zero? (:exit create-device-a)) (:err create-device-a))
        (require-docker-success! "Creating device-a password entry" create-device-a))

      (try
        (let [start-broker (docker-run! "run" "-d"
                                        "--name" container-name
                                        "-p" (str port ":" port)
                                        "-v" (str conf-path ":/mosquitto/config/mosquitto.conf:ro")
                                        "-v" (str acl-path ":/mosquitto/config/mosquitto.acl:ro")
                                        "-v" (str passwords-path ":/mosquitto/config/passwords:ro")
                                        "eclipse-mosquitto:2")]
          (is (zero? (:exit start-broker)) (:err start-broker))
          (require-docker-success! "Starting Mosquitto ACL broker" start-broker))

        (.setCallback subscriber
                      (reify MqttCallback
                        (connectionLost [_ _])
                        (messageArrived [_ topic _message]
                          (cond
                            (= topic allowed-topic) (.countDown allowed-latch)
                            (= topic forbidden-topic) (.countDown forbidden-latch)))
                        (deliveryComplete [_ _])))

        (test-mqtt/wait-for-mqtt-ready! broker-uri "backend" "backend-secret" 10000
                                        (fn []
                                          {:container-running (docker-container-running? container-name)
                                           :container-logs (docker-logs container-name)}))

        (.connect subscriber (test-mqtt/connect-options "backend" "backend-secret"))
        (.subscribe subscriber "devices/+/events/#" 1)

        (.setQos allowed-msg 1)
        (.setQos forbidden-msg 1)

        (.connect publisher (test-mqtt/connect-options "device-a" "device-a-secret"))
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
