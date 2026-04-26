(ns open-sesame.core-test
  (:require [clojure.test :refer [deftest is]]
            [open-sesame.core :as core]
            [open-sesame.db :as db]
            [open-sesame.mqtt :as mqtt]
            [open-sesame.router :as router]
            [ring.adapter.jetty :as jetty])
  (:import (org.eclipse.jetty.server Server)))

(deftest env-port-parses-and-falls-back-to-nil
  (with-redefs [core/getenv (constantly "5051")]
    (is (= 5051 (#'core/env-port))))
  (with-redefs [core/getenv (constantly nil)]
    (is (nil? (#'core/env-port))))
  (with-redefs [core/getenv (constantly "abc")]
    (is (nil? (#'core/env-port)))))

(deftest mqtt-startup-required-parses-env-with-safe-default
  (with-redefs [core/getenv (constantly "true")]
    (is (true? (#'core/mqtt-startup-required?))))
  (with-redefs [core/getenv (constantly "YES")]
    (is (true? (#'core/mqtt-startup-required?))))
  (with-redefs [core/getenv (constantly "false")]
    (is (false? (#'core/mqtt-startup-required?))))
  (with-redefs [core/getenv (constantly nil)]
    (is (false? (#'core/mqtt-startup-required?)))))

(deftest start-mqtt-continues-when-broker-is-unavailable-by-default
  (with-redefs [core/getenv (constantly nil)
                mqtt/start! (fn []
                              (throw (java.net.ConnectException. "Connection refused")))]
    (is (false? (#'core/start-mqtt!)))))

(deftest start-mqtt-rethrows-when-startup-is-required
  (with-redefs [core/getenv (fn [k]
                              (case k
                                "MQTT_STARTUP_REQUIRED" "true"
                                nil))
                mqtt/start! (fn []
                              (throw (java.net.ConnectException. "Connection refused")))]
    (is (thrown-with-msg? java.net.ConnectException
                          #"Connection refused"
                          (#'core/start-mqtt!)))))

(deftest start-uses-explicit-port
  (let [calls (atom [])
        fake-server (Server.)]
    (with-redefs [db/start! (fn [] (swap! calls conj :db-start))
                  mqtt/start! (fn [] (swap! calls conj :mqtt-start))
                  jetty/run-jetty (fn [handler opts]
                                    (is (= #'router/app handler))
                                    (is (= {:port 4242 :join? false} opts))
                                    (swap! calls conj :jetty-start)
                                    fake-server)]
      (reset! core/server nil)
      (core/start! 4242)
      (is (= [:db-start :mqtt-start :jetty-start] @calls))
      (is (some? @core/server))
      (core/stop!))))

(deftest start-uses-env-then-default-port
  (let [seen-ports (atom [])
        fake-server (Server.)]
    (with-redefs [db/start! (fn [] nil)
                  mqtt/start! (fn [] nil)
                  jetty/run-jetty (fn [_ opts]
                                    (swap! seen-ports conj (:port opts))
                                    fake-server)
                  core/env-port (constantly 5050)]
      (reset! core/server nil)
      (core/start!)
      (core/stop!))
    (with-redefs [db/start! (fn [] nil)
                  mqtt/start! (fn [] nil)
                  jetty/run-jetty (fn [_ opts]
                                    (swap! seen-ports conj (:port opts))
                                    fake-server)
                  core/env-port (constantly nil)]
      (reset! core/server nil)
      (core/start!)
      (core/stop!))
    (is (= [5050 core/default-port] @seen-ports))))

(deftest stop-handles-both-server-states
  (let [mqtt-stop-called (atom 0)
        db-stop-called (atom 0)
        fake-server (Server.)]
    (with-redefs [mqtt/stop! (fn [] (swap! mqtt-stop-called inc))
                  db/stop! (fn [] (swap! db-stop-called inc))]
      (reset! core/server fake-server)
      (core/stop!)
      (is (nil? @core/server))
      (core/stop!)
      (is (= 2 @mqtt-stop-called))
      (is (= 2 @db-stop-called)))))

(deftest getenv-matches-system-getenv
  (is (= (System/getenv "PATH") (#'core/getenv "PATH"))))

(deftest main-delegates-to-start
  (let [called (atom false)]
    (with-redefs [core/start! (fn [& _] (reset! called true))]
      (core/-main))
    (is @called)))
