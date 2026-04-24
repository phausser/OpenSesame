(ns open-sesame.test-runner
  (:require [clojure.test :refer [run-tests]]
            [open-sesame.core-test]
            [open-sesame.db-test]
            [open-sesame.decision-test]
            [open-sesame.e2e-mqtt-test]
            [open-sesame.e2e-mqtt-logging-test]
            [open-sesame.handler-test]
            [open-sesame.mqtt-test])
  (:gen-class))

(defn -main [& _args]
  (let [{:keys [fail error]}
        (run-tests 'open-sesame.core-test
                   'open-sesame.db-test
                   'open-sesame.decision-test
                   'open-sesame.e2e-mqtt-test
                   'open-sesame.e2e-mqtt-logging-test
                   'open-sesame.handler-test
                   'open-sesame.mqtt-test)]
    (when (pos? (+ fail error))
      (System/exit 1))))
