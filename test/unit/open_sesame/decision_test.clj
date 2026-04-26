(ns open-sesame.decision-test
  (:require [clojure.test :refer [deftest is]]
            [open-sesame.db :as db]
            [open-sesame.decision :as decision])
  (:import (java.time Instant)
           (java.util UUID)))

(deftest decide-returns-allow-when-authorized
  (with-redefs [db/is-authorized? (fn [_ _] true)
                db/access-rule-active-flags (fn [_ _]
                                              (throw (ex-info "should not query facts for allow" {})))]
    (let [result (decision/decide {:device-id "door-1"
                                   :tag-id "tag-1"
                                   :timestamp "2026-04-19T12:00:00Z"})]
      (is (= :allow (:decision result)))
      (is (= :authorized (:reason result)))
      (is (= "door-1" (:device-id result)))
      (is (= "tag-1" (:tag-id result)))
      (is (= "2026-04-19T12:00:00Z" (:timestamp result)))
      (is (instance? UUID (UUID/fromString (:correlation-id result))))
      (is (instance? Instant (Instant/parse (:decided-at result)))))))

(deftest decide-returns-deny-with-no-matching-rule-reason
  (with-redefs [db/is-authorized? (fn [_ _] false)
                db/access-rule-active-flags (fn [_ _] [])]
    (let [result (decision/decide {:device-id "door-1"
                                   :tag-id "unknown-tag"
                                   :timestamp "2026-04-19T12:00:00Z"})]
      (is (= :deny (:decision result)))
      (is (= :no-matching-rule (:reason result)))
      (is (= "door-1" (:device-id result)))
      (is (= "unknown-tag" (:tag-id result)))
      (is (= "2026-04-19T12:00:00Z" (:timestamp result)))
      (is (instance? UUID (UUID/fromString (:correlation-id result))))
      (is (instance? Instant (Instant/parse (:decided-at result)))))))

(deftest decide-returns-deny-with-inactive-rule-reason
  (with-redefs [db/is-authorized? (fn [_ _] false)
                db/access-rule-active-flags (fn [_ _] [false])]
    (let [result (decision/decide {:device-id "door-1"
                                   :tag-id "inactive-tag"
                                   :timestamp "2026-04-19T12:00:00Z"})]
      (is (= :deny (:decision result)))
      (is (= :inactive-rule (:reason result))))))

(deftest decide-passes-correct-args-to-is-authorized
  (let [auth-calls (atom [])
        facts-calls (atom [])]
    (with-redefs [db/is-authorized? (fn [device-id tag-id]
                                      (swap! auth-calls conj [device-id tag-id])
                                      false)
                  db/access-rule-active-flags (fn [device-id tag-id]
                                                (swap! facts-calls conj [device-id tag-id])
                                                [])]
      (decision/decide {:device-id "door-2"
                        :tag-id "tag-abc"
                        :timestamp 1760000000000})
      (is (= [["door-2" "tag-abc"]] @auth-calls))
      (is (= [["door-2" "tag-abc"]] @facts-calls)))))
