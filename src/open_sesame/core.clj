(ns open-sesame.core
  (:require [ring.adapter.jetty :as jetty]
            [open-sesame.db :as db]
            [open-sesame.mqtt :as mqtt]
            [open-sesame.router :as router]
            [taoensso.timbre :as log])
  (:gen-class))

(def default-port 3000)

(defonce server (atom nil))

(defn- getenv [k]
  (System/getenv k))

(defn- env-port []
  (some-> (getenv "PORT") parse-long))

(defn start! [& [port]]
  (let [port (or port (env-port) default-port)]
    (db/start!)
    (mqtt/start!)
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
