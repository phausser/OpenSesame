(ns open-sesame.auth-test
  (:require [clojure.test :refer [deftest is]]
            [open-sesame.auth :as auth]))

(deftest canonical-nfc-message-uses-stable-field-order
  (is (= "front-door\ntag-123\n2026-04-25T15:30:00Z"
         (auth/canonical-nfc-message {:device-id "front-door"
                                      :tag-id "tag-123"
                                      :timestamp "2026-04-25T15:30:00Z"}))))

(deftest hmac-sha256-hex-matches-known-test-vector
  (is (= "f7bc83f430538424b13298e6aa6fb143ef4d59a14946175997479dbc2d1a3cd8"
         (auth/hmac-sha256-hex "key"
                               "The quick brown fox jumps over the lazy dog"))))

(deftest valid-signature-checks-expected-hmac
  (let [event {:device-id "front-door"
               :tag-id "tag-123"
               :timestamp "2026-04-25T15:30:00Z"}
        signature (auth/hmac-sha256-hex "device-secret"
                                        (auth/canonical-nfc-message event))]
    (is (true? (auth/valid-signature? "device-secret" event signature)))
    (is (false? (auth/valid-signature? "device-secret" event "bad-signature")))
    (is (nil? (auth/valid-signature? "" event signature)))
    (is (nil? (auth/valid-signature? "device-secret" event " ")))))

(deftest verify-nfc-signature-classifies-failure-reasons
  (let [event {:device-id "front-door"
               :tag-id "tag-123"
               :timestamp "2026-04-25T15:30:00Z"}
        signature (auth/hmac-sha256-hex "device-secret"
                                        (auth/canonical-nfc-message event))]
    (is (= {:valid? true}
           (auth/verify-nfc-signature "device-secret" event signature)))
    (is (= {:valid? false :reason :missing-device-secret}
           (auth/verify-nfc-signature nil event signature)))
    (is (= {:valid? false :reason :missing-device-secret}
           (auth/verify-nfc-signature " " event signature)))
    (is (= {:valid? false :reason :missing-signature}
           (auth/verify-nfc-signature "device-secret" event nil)))
    (is (= {:valid? false :reason :missing-signature}
           (auth/verify-nfc-signature "device-secret" event "")))
    (is (= {:valid? false :reason :invalid-signature}
           (auth/verify-nfc-signature "device-secret" event "bad-signature")))))
