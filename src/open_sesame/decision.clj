(ns open-sesame.decision
  (:require [open-sesame.db :as db]))

(defn decide [{:keys [device-id tag-id timestamp]}]
  (if (db/is-authorized? device-id tag-id)
    {:decision :allow
     :reason :authorized
     :device-id device-id
     :tag-id tag-id
     :timestamp timestamp}
    {:decision :deny
     :reason :not-authorized
     :device-id device-id
     :tag-id tag-id
     :timestamp timestamp}))
