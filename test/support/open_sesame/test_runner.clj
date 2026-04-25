(ns open-sesame.test-runner
  (:require [clojure.test :refer [run-tests]]
            [open-sesame.auth-test]
            [open-sesame.core-test]
            [open-sesame.db-test]
            [open-sesame.decision-test]
            [open-sesame.e2e-mqtt-test]
            [open-sesame.e2e-mqtt-logging-test]
            [open-sesame.handler-test]
            [open-sesame.mqtt-test]
            [open-sesame.simulator-test])
  (:gen-class))

(defn -main [& _args]
  (let [{:keys [fail error]}
        (run-tests 'open-sesame.auth-test
                   'open-sesame.core-test
                   'open-sesame.db-test
                   'open-sesame.decision-test
                   'open-sesame.e2e-mqtt-test
                   'open-sesame.e2e-mqtt-logging-test
                   'open-sesame.handler-test
                   'open-sesame.mqtt-test
                   'open-sesame.simulator-test)]
    (shutdown-agents)
    (System/exit (if (pos? (+ fail error)) 1 0))))
