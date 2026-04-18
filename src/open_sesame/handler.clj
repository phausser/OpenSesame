(ns open-sesame.handler)

(defn health [_req]
  {:status 200
   :body   {:status "ok"}})

(defn echo [req]
  {:status 200
   :body   (:body-params req)})
