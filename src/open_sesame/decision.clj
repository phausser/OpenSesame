(ns open-sesame.decision
  (:import (java.time Instant))
  (:require [open-sesame.db :as db]))

(defn decide [{:keys [device-id tag-id timestamp]}]
  (let [base-result {:device-id device-id
                     :tag-id tag-id
                     :timestamp timestamp
                     :correlation-id (str (random-uuid))
                     :decided-at (str (Instant/now))}]
    (if (db/is-authorized? device-id tag-id)
      (assoc base-result
             :decision :allow
             :reason :authorized)
      (let [active-flags (db/access-rule-active-flags device-id tag-id)]
        (assoc base-result
               :decision :deny
               :reason (if (seq active-flags)
                         :inactive-rule
                         :no-matching-rule))))))
