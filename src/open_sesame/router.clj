(ns open-sesame.router
  (:require [reitit.ring :as reitit]
            [muuntaja.middleware :as muuntaja]
            [open-sesame.handler :as handler]))

(def app
  (reitit/ring-handler
   (reitit/router
    ["/api"
     ["/health" {:get handler/health}]
     ["/mqtt/messages" {:get handler/mqtt-messages}]     ["/audit" {:get handler/audit-events}]     ["/echo"   {:post handler/echo}]])
   (reitit/create-default-handler
    {:not-found          (constantly {:status 404 :body {:error "not_found"}})
     :method-not-allowed (constantly {:status 405 :body {:error "method_not_allowed"}})})
   {:middleware [muuntaja/wrap-format]}))
