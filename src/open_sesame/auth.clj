(ns open-sesame.auth
  (:require [clojure.string :as str])
  (:import (java.nio.charset StandardCharsets)
           (java.security MessageDigest)
           (javax.crypto Mac)
           (javax.crypto.spec SecretKeySpec)))

(def hmac-algorithm "HmacSHA256")

(defn canonical-nfc-message [{:keys [device-id tag-id timestamp]}]
  (str device-id "\n" tag-id "\n" timestamp))

(defn hmac-sha256-hex [secret message]
  (let [mac (Mac/getInstance hmac-algorithm)
        key (SecretKeySpec. (.getBytes secret StandardCharsets/UTF_8)
                            hmac-algorithm)]
    (.init mac key)
    (->> (.doFinal mac (.getBytes message StandardCharsets/UTF_8))
         (map #(format "%02x" (bit-and 0xff %)))
         (apply str))))

(defn- constant-time= [expected actual]
  (MessageDigest/isEqual
   (.getBytes expected StandardCharsets/UTF_8)
   (.getBytes actual StandardCharsets/UTF_8)))

(defn valid-signature? [secret event signature]
  (when (and (not (str/blank? secret))
             (not (str/blank? signature)))
    (constant-time=
     (hmac-sha256-hex secret (canonical-nfc-message event))
     signature)))

(defn verify-nfc-signature [secret event signature]
  (cond
    (str/blank? secret)
    {:valid? false :reason :missing-device-secret}

    (str/blank? signature)
    {:valid? false :reason :missing-signature}

    (valid-signature? secret event signature)
    {:valid? true}

    :else
    {:valid? false :reason :invalid-signature}))
