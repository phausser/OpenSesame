(ns open-sesame.core
  (:require [clojure.string :as str]
            [ring.adapter.jetty :as jetty]
            [open-sesame.db :as db]
            [open-sesame.mqtt :as mqtt]
            [open-sesame.router :as router]
            [taoensso.timbre :as log])
  (:gen-class))

(def default-port 3000)

(def server (atom nil))

(defn- getenv [k]
  (System/getenv k))

(defn- env-port []
  (some-> (getenv "PORT") parse-long))

(defn- parse-bool [raw default-value]
  (if-let [value (when-not (str/blank? raw)
                   (str/lower-case (str/trim raw)))]
    (contains? #{"1" "true" "yes" "on"} value)
    default-value))

(defn- mqtt-startup-required? []
  (parse-bool (getenv "MQTT_STARTUP_REQUIRED") false))

(defn- start-mqtt! []
  (try
    (mqtt/start!)
    true
    (catch Exception ex
      (if (mqtt-startup-required?)
        (throw ex)
        (do
          (log/warn "MQTT listener did not start; continuing without MQTT"
                    {:required false
                     :error-class (.getName (class ex))
                     :error-message (.getMessage ex)})
          false)))))

(defn start! [& [port]]
  (let [port (or port (env-port) default-port)]
    (db/start!)
    (start-mqtt!)
    (log/info "Starting server on port" port)
    (reset! server
            (jetty/run-jetty #'router/app
                             {:port  port
                              :join? false}))
    (log/info "Server started")))

(defn stop! []
  (when @server
    (log/info "Stopping server")
    (.stop @server)
    (reset! server nil))
  (mqtt/stop!)
  (db/stop!))

(defn -main [& _args]
  (start!))
