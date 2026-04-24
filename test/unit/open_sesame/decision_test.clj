(ns open-sesame.decision-test
  (:require [clojure.test :refer [deftest is]]
            [open-sesame.db :as db]
            [open-sesame.decision :as decision])
  (:import (java.time Instant)
           (java.util UUID)))

(deftest decide-returns-allow-when-authorized
  (with-redefs [db/is-authorized? (fn [_ _] true)]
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

(deftest decide-returns-deny-when-not-authorized
  (with-redefs [db/is-authorized? (fn [_ _] false)]
    (let [result (decision/decide {:device-id "door-1"
                                   :tag-id "unknown-tag"
                                   :timestamp "2026-04-19T12:00:00Z"})]
      (is (= :deny (:decision result)))
      (is (= :not-authorized (:reason result)))
      (is (= "door-1" (:device-id result)))
      (is (= "unknown-tag" (:tag-id result)))
      (is (= "2026-04-19T12:00:00Z" (:timestamp result)))
      (is (instance? UUID (UUID/fromString (:correlation-id result))))
      (is (instance? Instant (Instant/parse (:decided-at result)))))))

(deftest decide-passes-correct-args-to-is-authorized
  (let [calls (atom [])]
    (with-redefs [db/is-authorized? (fn [device-id tag-id]
                                      (swap! calls conj [device-id tag-id])
                                      true)]
      (decision/decide {:device-id "door-2"
                        :tag-id "tag-abc"
                        :timestamp 1760000000000})
      (is (= [["door-2" "tag-abc"]] @calls)))))