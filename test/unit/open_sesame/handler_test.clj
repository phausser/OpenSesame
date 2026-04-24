(ns open-sesame.handler-test
  (:require [clojure.test :refer [deftest is]]
            [open-sesame.db :as db]
            [open-sesame.handler :as handler]))

(deftest parse-positive-int-returns-default-for-non-positive-invalid-or-missing-values
  (is (= 9 (#'handler/parse-positive-int "9" 50)))
  (is (= 50 (#'handler/parse-positive-int "0" 50)))
  (is (= 50 (#'handler/parse-positive-int "-1" 50)))
  (is (= 50 (#'handler/parse-positive-int "abc" 50)))
  (is (= 50 (#'handler/parse-positive-int nil 50))))

(deftest query-param-returns-requested-value-or-nil
  (is (= "10" (#'handler/query-param {:query-string "limit=10"} "limit")))
  (is (nil? (#'handler/query-param {:query-string "x=1"} "limit")))
  (is (nil? (#'handler/query-param {} "limit"))))

(deftest health-and-echo-return-success-responses
  (is (= {:status 200 :body {:status "ok"}}
         (handler/health {})))
  (is (= {:status 200 :body {:a 1}}
         (handler/echo {:body-params {:a 1}}))))

(deftest mqtt-messages-uses-default-and-parsed-limit
  (let [seen-limits (atom [])]
    (with-redefs [db/list-mqtt-messages (fn [limit]
                                          (swap! seen-limits conj limit)
                                          (vec (repeat (min limit 3) {:id 1})))]
      (let [res-default (handler/mqtt-messages {})
            res-valid (handler/mqtt-messages {:query-string "limit=2"})
            res-invalid (handler/mqtt-messages {:query-string "limit=abc"})]
        (is (= [50 2 50] @seen-limits))
        (is (= 200 (:status res-default)))
        (is (= 3 (get-in res-default [:body :count])))
        (is (= 2 (get-in res-valid [:body :limit])))
        (is (= 50 (get-in res-invalid [:body :limit])))))))

(deftest audit-events-uses-default-and-parsed-limit
  (let [seen-limits (atom [])]
    (with-redefs [db/list-audit-events (fn [limit]
                                         (swap! seen-limits conj limit)
                                         (vec (repeat (min limit 2) {:audit.event/id "x"})))]
      (let [res-default (handler/audit-events {})
            res-valid (handler/audit-events {:query-string "limit=1"})
            res-invalid (handler/audit-events {:query-string "limit=abc"})]
        (is (= [50 1 50] @seen-limits))
        (is (= 200 (:status res-default)))
        (is (= 2 (get-in res-default [:body :count])))
        (is (= 1 (get-in res-valid [:body :limit])))
        (is (= 50 (get-in res-invalid [:body :limit])))
        (is (contains? (get-in res-default [:body]) :events))))))
