(ns open-sesame.db-test
  (:require [clojure.java.io :as io]
            [clojure.test :refer [deftest is use-fixtures]]
            [datomic.client.api :as d]
            [open-sesame.db :as db])
  (:import (java.util Date)))

(use-fixtures :each
  (fn [f]
    (let [old @db/conn]
      (reset! db/conn nil)
      (try
        (f)
        (finally
          (reset! db/conn old))))))

(deftest getenv-matches-system-getenv
  (is (= (System/getenv "PATH") (#'db/getenv "PATH"))))

(deftest env-derived-values-use-overrides-or-defaults
  (with-redefs [db/getenv (fn [k]
                            (case k
                              "DATOMIC_STORAGE_DIR" "x-dir"
                              "DATOMIC_SYSTEM" "x-system"
                              "DATOMIC_DB_NAME" "x-db"
                              nil))]
    (is (= "x-dir" (#'db/datomic-storage-dir)))
    (is (= "x-system" (#'db/datomic-system)))
    (is (= "x-db" (#'db/datomic-db-name))))

  (with-redefs [db/getenv (constantly nil)]
    (is (= db/default-datomic-storage-dir (#'db/datomic-storage-dir)))
    (is (= db/default-datomic-system (#'db/datomic-system)))
    (is (= db/default-datomic-db-name (#'db/datomic-db-name)))))

(deftest ensure-storage-dir-returns-absolute-path
  (let [dir-name (str "target/test-datomic-dir-" (random-uuid))
        path (#'db/ensure-storage-dir! dir-name)]
    (is (.isAbsolute (io/file path)))
    (is (.exists (io/file path)))
    (is (= path (#'db/ensure-storage-dir! dir-name)))))

(deftest load-schema-returns-schema-or-nil-when-resource-missing
  (is (vector? (#'db/load-schema)))
  (with-redefs [db/schema-resource "datomic/missing-schema.edn"]
    (is (nil? (#'db/load-schema)))))

(deftest start-initializes-with-and-without-schema-and-is-idempotent
  (let [calls (atom [])]
    (with-redefs [db/datomic-storage-dir (constantly ".datomic/local")
                  db/datomic-system (constantly "open-sesame")
                  db/datomic-db-name (constantly "open-sesame")
                  db/ensure-storage-dir! (fn [_] "/tmp/datomic")
                  d/client (fn [cfg]
                             (swap! calls conj [:client cfg])
                             :client)
                  d/create-database (fn [client arg]
                                      (swap! calls conj [:create client arg]))
                  d/connect (fn [client arg]
                              (swap! calls conj [:connect client arg])
                              :conn)
                  db/load-schema (constantly [{:db/ident :x}])
                  d/transact (fn [connection tx]
                               (swap! calls conj [:transact connection tx]))]
      (db/start!)
      (is (= :conn @db/conn))
      (is (= 4 (count @calls)))))

  (reset! db/conn nil)
  (let [transact-called (atom 0)]
    (with-redefs [db/datomic-storage-dir (constantly ".datomic/local")
                  db/datomic-system (constantly "open-sesame")
                  db/datomic-db-name (constantly "open-sesame")
                  db/ensure-storage-dir! (fn [_] "/tmp/datomic")
                  d/client (fn [_] :client)
                  d/create-database (fn [_ _] nil)
                  d/connect (fn [_ _] :conn)
                  db/load-schema (constantly [])
                  d/transact (fn [_ _] (swap! transact-called inc))]
      (db/start!)
      (is (zero? @transact-called))))

  (let [client-called (atom false)]
    (reset! db/conn :existing)
    (with-redefs [d/client (fn [_]
                             (reset! client-called true)
                             :client)]
      (db/start!)
      (is (false? @client-called)))))

(deftest stop-resets-connection
  (reset! db/conn :x)
  (db/stop!)
  (is (nil? @db/conn))
  ;; Covers the no-op branch when no connection is present.
  (db/stop!)
  (is (nil? @db/conn)))

(deftest store-mqtt-message-handles-no-conn-transact-payloads-and-failure
  (is (false? (db/store-mqtt-message! {:topic "/t"
                                       :qos 0
                                       :retained false
                                       :payload "{}"})))

  (reset! db/conn :conn)
  (let [tx-seen (atom nil)
        now (Date.)]
    (with-redefs [d/transact (fn [_ {:keys [tx-data]}]
                               (reset! tx-seen (first tx-data))
                               :ok)]
      (is (true? (db/store-mqtt-message! {:topic "/t"
                                          :qos 1
                                          :retained true
                                          :payload "{\"deviceId\":\"d1\"}"
                                          :json-payload {:deviceId "d1"}
                                          :json-error nil
                                          :received-at now})))
      (is (= "/t" (:mqtt.message/topic @tx-seen)))
      (is (= 1 (:mqtt.message/qos @tx-seen)))
      (is (= true (:mqtt.message/retained @tx-seen)))
      (is (= "d1" (:mqtt.message/device-id @tx-seen)))
      (is (= now (:mqtt.message/received-at @tx-seen)))
      (is (string? (:mqtt.message/payload-json @tx-seen)))))

  (let [tx-seen (atom nil)]
    (with-redefs [d/transact (fn [_ {:keys [tx-data]}]
                               (reset! tx-seen (first tx-data))
                               :ok)]
      (is (true? (db/store-mqtt-message! {:topic "/t"
                                          :qos nil
                                          :retained false
                                          :payload "{bad}"
                                          :json-payload nil
                                          :json-error "bad-json"})))
      (is (= 0 (:mqtt.message/qos @tx-seen)))
      (is (= "bad-json" (:mqtt.message/json-error @tx-seen)))))

  (let [tx-seen (atom nil)]
    (with-redefs [d/transact (fn [_ {:keys [tx-data]}]
                               (reset! tx-seen (first tx-data))
                               :ok)]
      (is (true? (db/store-mqtt-message! {:topic "/t"
                                          :qos 0
                                          :retained false
                                          :payload "{}"
                                          :json-payload {:temperature 21}
                                          :json-error nil})))
      (is (nil? (:mqtt.message/device-id @tx-seen)))))

  (with-redefs [d/transact (fn [& _]
                             (throw (ex-info "boom" {})))]
    (is (false? (db/store-mqtt-message! {:topic "/t"
                                         :qos 1
                                         :retained false
                                         :payload "{bad"})))))

(deftest parse-json-safe-and-list-mqtt-messages-normalize-results
  (is (nil? (#'db/parse-json-safe nil)))
  (is (= {:a 1} (#'db/parse-json-safe "{\"a\":1}")))
  (is (= "{bad" (#'db/parse-json-safe "{bad")))

  (reset! db/conn :conn)
  (let [d1 (Date. 1000)
        d2 (Date. 2000)]
    (with-redefs [d/db (fn [_] :db)
                  d/q (fn [_]
                        [[{:mqtt.message/id "1"
                           :mqtt.message/topic "/t1"
                           :mqtt.message/qos 0
                           :mqtt.message/retained false
                           :mqtt.message/payload-raw "x"
                           :mqtt.message/json-valid false
                           :mqtt.message/json-error "e"
                           :mqtt.message/received-at d1
                           :mqtt.message/payload-json "{\"a\":1}"}
                          d1]
                         [{:mqtt.message/id "2"
                           :mqtt.message/topic "/t2"
                           :mqtt.message/qos 1
                           :mqtt.message/retained true
                           :mqtt.message/payload-raw "y"
                           :mqtt.message/json-valid true
                           :mqtt.message/json-error nil
                           :mqtt.message/received-at d2
                           :mqtt.message/payload-json "{bad"}
                          d2]
                         [{:mqtt.message/id "3"
                           :mqtt.message/topic "/t3"
                           :mqtt.message/qos 1
                           :mqtt.message/retained false
                           :mqtt.message/payload-raw "z"
                           :mqtt.message/json-valid true
                           :mqtt.message/json-error nil
                           :mqtt.message/received-at (Date. 3000)}
                          (Date. 3000)]])]
      (let [res-min (db/list-mqtt-messages 0)
            res-max (db/list-mqtt-messages 999)
            res-default (db/list-mqtt-messages nil)
            by-id (into {} (map (juxt :mqtt.message/id identity) res-max))]
        (is (= 1 (count res-min)))
        (is (= "3" (:mqtt.message/id (first res-min))))
        (is (= 3 (count res-max)))
        (is (= 3 (count res-default)))
        (is (= "{bad" (get-in by-id ["2" :mqtt.message/payload-json])))
        (is (nil? (get-in by-id ["3" :mqtt.message/payload-json]))))))

  (reset! db/conn nil)
  (is (= [] (db/list-mqtt-messages 10))))

(deftest is-authorized-handles-no-conn-invalid-input-hit-miss-and-query-failure
  (is (false? (db/is-authorized? "door-1" "tag-1")))

  (reset! db/conn :conn)
  (let [db-called (atom 0)
        q-called (atom 0)]
    (with-redefs [d/db (fn [_]
                         (swap! db-called inc)
                         :db)
                  d/q (fn [_]
                        (swap! q-called inc)
                        [[123]])]
      (is (false? (db/is-authorized? "" "tag-1")))
      (is (false? (db/is-authorized? "door-1" "   ")))
      (is (false? (db/is-authorized? nil "tag-1")))
      (is (false? (db/is-authorized? "door-1" nil)))
      (is (zero? @db-called))
      (is (zero? @q-called))))

  (let [query-seen (atom nil)]
    (with-redefs [d/db (fn [_] :db)
                  d/q (fn [query-map]
                        (reset! query-seen query-map)
                        [[42]])]
      (is (true? (db/is-authorized? "door-1" "tag-1")))
      (is (= '[:find ?rule
               :in $ ?device-id ?tag-id
               :where
               [?rule :access.rule/device-id ?device-id]
               [?rule :access.rule/tag-id ?tag-id]
               [?rule :access.rule/active true]]
             (:query @query-seen)))
      (is (= [:db "door-1" "tag-1"] (:args @query-seen)))))

  (with-redefs [d/db (fn [_] :db)
                d/q (fn [_] [])]
    (is (false? (db/is-authorized? "door-1" "tag-1"))))

  (with-redefs [d/db (fn [_] :db)
                d/q (fn [& _]
                      (throw (ex-info "boom" {})))]
    (is (false? (db/is-authorized? "door-1" "tag-1")))))

(deftest access-rule-active-flags-handles-no-conn-invalid-input-hit-miss-and-query-failure
  (is (= [] (db/access-rule-active-flags "door-1" "tag-1")))

  (reset! db/conn :conn)
  (let [db-called (atom 0)
        q-called (atom 0)]
    (with-redefs [d/db (fn [_]
                         (swap! db-called inc)
                         :db)
                  d/q (fn [_]
                        (swap! q-called inc)
                        [[true]])]
      (is (= [] (db/access-rule-active-flags "" "tag-1")))
      (is (= [] (db/access-rule-active-flags "door-1" "   ")))
      (is (= [] (db/access-rule-active-flags nil "tag-1")))
      (is (= [] (db/access-rule-active-flags "door-1" nil)))
      (is (zero? @db-called))
      (is (zero? @q-called))))

  (let [query-seen (atom nil)]
    (with-redefs [d/db (fn [_] :db)
                  d/q (fn [query-map]
                        (reset! query-seen query-map)
                        [[true] [false]])]
      (is (= [true false] (db/access-rule-active-flags "door-1" "tag-1")))
      (is (= '[:find ?active
               :in $ ?device-id ?tag-id
               :where
               [?rule :access.rule/device-id ?device-id]
               [?rule :access.rule/tag-id ?tag-id]
               [?rule :access.rule/active ?active]]
             (:query @query-seen)))
      (is (= [:db "door-1" "tag-1"] (:args @query-seen)))))

  (with-redefs [d/db (fn [_] :db)
                d/q (fn [_] [])]
    (is (= [] (db/access-rule-active-flags "door-1" "tag-1"))))

  (with-redefs [d/db (fn [_] :db)
                d/q (fn [& _]
                      (throw (ex-info "boom" {})))]
    (is (= [] (db/access-rule-active-flags "door-1" "tag-1")))))

(deftest create-access-rule-handles-no-conn-active-flags-invalid-input-and-failure
  (is (false? (db/create-access-rule! "door-1" "tag-1")))

  (reset! db/conn :conn)

  (let [tx-seen (atom nil)]
    (with-redefs [d/transact (fn [_ {:keys [tx-data]}]
                               (reset! tx-seen (first tx-data))
                               :ok)]
      (is (true? (db/create-access-rule! "door-1" "tag-1")))
      (is (uuid? (:access.rule/id @tx-seen)))
      (is (= "door-1" (:access.rule/device-id @tx-seen)))
      (is (= "tag-1" (:access.rule/tag-id @tx-seen)))
      (is (true? (:access.rule/active @tx-seen)))))

  (let [tx-seen (atom nil)]
    (with-redefs [d/transact (fn [_ {:keys [tx-data]}]
                               (reset! tx-seen (first tx-data))
                               :ok)]
      (is (true? (db/create-access-rule! "door-1" "tag-1" false)))
      (is (false? (:access.rule/active @tx-seen)))))

  (let [tx-seen (atom nil)]
    (with-redefs [d/transact (fn [_ {:keys [tx-data]}]
                               (reset! tx-seen (first tx-data))
                               :ok)]
      (is (true? (db/create-access-rule! "door-1" "tag-1" true)))
      (is (true? (:access.rule/active @tx-seen)))))

  (let [transact-called (atom 0)]
    (with-redefs [d/transact (fn [& _]
                               (swap! transact-called inc)
                               :ok)]
      (is (false? (db/create-access-rule! "" "tag-1")))
      (is (false? (db/create-access-rule! "door-1" "")))
      (is (false? (db/create-access-rule! nil "tag-1")))
      (is (false? (db/create-access-rule! "door-1" nil)))
      (is (false? (db/create-access-rule! "door-1" "tag-1" "true")))
      (is (zero? @transact-called))))

  (with-redefs [d/transact (fn [& _]
                             (throw (ex-info "boom" {})))]
    (is (false? (db/create-access-rule! "door-1" "tag-1")))))

(deftest store-audit-event-handles-no-conn-transact-payloads-and-failure
  (is (false? (db/store-audit-event! {:device-id "door-1"
                                      :tag-id "tag-1"
                                      :event-timestamp "2026-04-19T12:00:00Z"
                                      :received-at (java.util.Date.)
                                      :decision :allow
                                      :reason :authorized
                                      :source-topic "devices/door-1/events/nfc"
                                      :correlation-id "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
                                      :decided-at "2026-04-19T12:00:00Z"
                                      :raw-payload "{\"tag_id\":\"tag-1\",\"timestamp\":\"2026-04-19T12:00:00Z\"}"})))

  (reset! db/conn :conn)
  (let [tx-seen (atom nil)
        now (java.util.Date.)]
    (with-redefs [d/transact (fn [_ {:keys [tx-data]}]
                               (reset! tx-seen (first tx-data))
                               :ok)]
      (is (true? (db/store-audit-event! {:device-id "door-1"
                                         :tag-id "tag-1"
                                         :event-timestamp "2026-04-19T12:00:00Z"
                                         :received-at now
                                         :decision :allow
                                         :reason :authorized
                                         :source-topic "devices/door-1/events/nfc"
                                         :correlation-id "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"
                                         :decided-at "2026-04-19T12:00:01Z"
                                         :raw-payload "{\"tag_id\":\"tag-1\",\"timestamp\":\"2026-04-19T12:00:00Z\"}"})))
      (is (uuid? (:audit.event/id @tx-seen)))
      (is (= "door-1" (:audit.event/device-id @tx-seen)))
      (is (= "tag-1" (:audit.event/tag-id @tx-seen)))
      (is (= "2026-04-19T12:00:00Z" (:audit.event/event-timestamp @tx-seen)))
      (is (= now (:audit.event/received-at @tx-seen)))
      (is (= "allow" (:audit.event/decision @tx-seen)))
      (is (= "authorized" (:audit.event/reason @tx-seen)))
      (is (= "devices/door-1/events/nfc" (:audit.event/source-topic @tx-seen)))
      (is (= "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb" (:audit.event/correlation-id @tx-seen)))
      (is (= "2026-04-19T12:00:01Z" (:audit.event/decided-at @tx-seen)))
      (is (string? (:audit.event/raw-payload @tx-seen)))))

  (let [tx-seen (atom nil)]
    (with-redefs [d/transact (fn [_ {:keys [tx-data]}]
                               (reset! tx-seen (first tx-data))
                               :ok)]
      (is (true? (db/store-audit-event! {:device-id "door-2"
                                         :tag-id "tag-2"
                                         :event-timestamp 1760000000000
                                         :received-at nil
                                         :decision :deny
                                         :reason :not-authorized
                                         :source-topic "/devices/door-2/events/nfc"
                                         :correlation-id "cccccccc-cccc-cccc-cccc-cccccccccccc"
                                         :decided-at "2026-04-19T12:00:02Z"
                                         :raw-payload "{\"tag_id\":\"tag-2\",\"timestamp\":1760000000000}"})))
      (is (= "deny" (:audit.event/decision @tx-seen)))
      (is (= "not-authorized" (:audit.event/reason @tx-seen)))
      (is (inst? (:audit.event/received-at @tx-seen)))))

  (with-redefs [d/transact (fn [& _]
                             (throw (ex-info "boom" {})))]
    (is (false? (db/store-audit-event! {:device-id "door-1"
                                        :tag-id "tag-1"
                                        :event-timestamp "2026-04-19T12:00:00Z"
                                        :received-at (java.util.Date.)
                                        :decision :allow
                                        :reason :authorized
                                        :source-topic "devices/door-1/events/nfc"
                                        :correlation-id "dddddddd-dddd-dddd-dddd-dddddddddddd"
                                        :decided-at "2026-04-19T12:00:00Z"
                                        :raw-payload "{}"}))))

  (reset! db/conn nil))

(deftest list-audit-events-handles-no-conn-sorting-and-limit
  (is (= [] (db/list-audit-events 10)))

  (reset! db/conn :conn)
  (let [e1 {:audit.event/id "id-1"
            :audit.event/device-id "door-1"
            :audit.event/tag-id "tag-1"
            :audit.event/event-timestamp "2026-04-19T10:00:00Z"
            :audit.event/received-at (java.util.Date. 1000)
            :audit.event/decision "allow"
            :audit.event/reason "authorized"
            :audit.event/source-topic "devices/door-1/events/nfc"
            :audit.event/correlation-id "e1-corr"
            :audit.event/decided-at "2026-04-19T12:00:01Z"
            :audit.event/raw-payload "{}"}
        e2 {:audit.event/id "id-2"
            :audit.event/device-id "door-2"
            :audit.event/tag-id "tag-2"
            :audit.event/event-timestamp "2026-04-19T11:00:00Z"
            :audit.event/received-at (java.util.Date. 2000)
            :audit.event/decision "deny"
            :audit.event/reason "not-authorized"
            :audit.event/source-topic "/devices/door-2/events/nfc"
            :audit.event/correlation-id "e2-corr"
            :audit.event/decided-at "2026-04-19T12:00:02Z"
            :audit.event/raw-payload "{}"}
        e3 {:audit.event/id "id-3"
            :audit.event/device-id "door-3"
            :audit.event/tag-id "tag-3"
            :audit.event/event-timestamp "2026-04-19T12:00:00Z"
            :audit.event/received-at (java.util.Date. 3000)
            :audit.event/decision "allow"
            :audit.event/reason "authorized"
            :audit.event/source-topic "devices/door-3/events/nfc"
            :audit.event/correlation-id "e3-corr"
            :audit.event/decided-at "2026-04-19T12:00:03Z"
            :audit.event/raw-payload "{}"}]
    (with-redefs [d/db (fn [_] :db)
                  d/q (fn [_]
                        [[e1 "2026-04-19T12:00:01Z"]
                         [e2 "2026-04-19T12:00:02Z"]
                         [e3 "2026-04-19T12:00:03Z"]])]
      (let [res-all (db/list-audit-events 10)
            res-one (db/list-audit-events 1)
            res-min (db/list-audit-events 0)
            res-max (db/list-audit-events 999)
            res-default (db/list-audit-events nil)]
        (is (= 3 (count res-all)))
        (is (= "id-3" (:audit.event/id (first res-all))) "Neuestes zuerst")
        (is (= "id-1" (:audit.event/id (last res-all))))
        (is (= 1 (count res-one)))
        (is (= "id-3" (:audit.event/id (first res-one))))
        (is (= 1 (count res-min)) "Mindest-Limit 1")
        (is (= 3 (count res-max)))
        (is (= 3 (count res-default)))
        (is (= "allow" (:audit.event/decision (first res-all))))
        (is (= "authorized" (:audit.event/reason (first res-all)))))))

  (reset! db/conn nil))
