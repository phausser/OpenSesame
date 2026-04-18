(ns open-sesame.router
  (:require [reitit.ring :as reitit]
            [muuntaja.middleware :as muuntaja]
            [open-sesame.handler :as handler]))

(def app
  (reitit/ring-handler
   (reitit/router
    ["/api"
     ["/health" {:get handler/health}]
     ["/mqtt/messages" {:get handler/mqtt-messages}]
     ["/echo"   {:post handler/echo}]])
   (reitit/create-default-handler
    {:not-found          (constantly {:status 404 :body "Not found"})
     :method-not-allowed (constantly {:status 405 :body "Method not allowed"})})
   {:middleware [muuntaja/wrap-format]}))
