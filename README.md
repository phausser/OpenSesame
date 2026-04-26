# Open Sesame
Clojure-Backend basierend auf [Ring](https://github.com/ring-clojure/ring), [reitit](https://github.com/metosin/reitit) und [Muuntaja](https://github.com/metosin/muuntaja).

## Voraussetzungen

- Java 21+
- [Clojure CLI](https://clojure.org/guides/install_clojure)

## Entwicklung

### REPL starten

```bash
clojure -M:dev:nrepl
```

Verbinde deinen Editor (z. B. CIDER, Calva) mit dem gestarteten nREPL-Server (Port wird in `.nrepl-port` geschrieben).

Im REPL steht der `user`-Namespace bereit:

```clojure
(start!)    ; Server starten  (Port 3000 oder $PORT)
(stop!)     ; Server stoppen
(restart!)  ; Neu starten nach Codeänderungen
```

### Server direkt starten

```bash
clojure -M:run
# oder mit eigenem Port:
PORT=8080 clojure -M:run
```

Beim Start versucht die App zusätzlich, sich mit einem MQTT-Broker zu verbinden und auf `/devices/#` zu subscriben.
Wenn der Broker lokal nicht erreichbar ist, startet der HTTP-Server weiter und der MQTT-Listener bleibt inaktiv.
Setze `MQTT_STARTUP_REQUIRED=true`, wenn ein fehlgeschlagener MQTT-Start den gesamten App-Start abbrechen soll.
Eingehende Nachrichten werden als JSON geparst und im Server-Log ausgegeben.
Bei ungültigem JSON wird eine Warnung mit Roh-Payload geloggt.
Zusätzlich werden MQTT-Nachrichten in einer lokalen Datomic-Datenbank gespeichert.

### NFC Topic-Contract (MVP Schritt 1)

Fuer NFC-Events gilt der Topic-Vertrag:

- `devices/{device-id}/events/nfc` (optional mit fuehrendem `/`)

Erwartete Payload-Felder:

- `tag_id` als nicht-leerer String
- `timestamp` als ISO-8601-String (z. B. `2026-04-19T12:00:00Z`) oder Epoch in Millisekunden

Wenn ein NFC-Event den Vertrag nicht erfuellt (ungueltiges JSON, fehlende oder ungueltige Felder), wird es als `rejected` geloggt.
Rejections werden in Schritt 1 nicht separat als eigene NFC-Entitaet persistiert; der bestehende MQTT-Persistenzpfad bleibt unveraendert.

Optional konfigurierbar per Umgebungsvariablen:

- `MQTT_BROKER_URI` (Standard: `tcp://localhost:1883`)
- `MQTT_TOPIC` (Standard: `/devices/#`)
- `MQTT_USERNAME` (optional)
- `MQTT_PASSWORD` (optional)
- `MQTT_TLS_ENABLED` (Standard: `false`; bei `true` wird standardmaessig `ssl://localhost:8883` verwendet)
- `MQTT_CA_CERT_PATH` (Standard: `docker/mosquitto/certs/ca.crt`; nur relevant bei TLS)
- `MQTT_HMAC_ENABLED` (Standard: `false`; bei `true` muessen valide NFC-Events signiert sein)
- `MQTT_HMAC_SECRETS` (Format: `device-id:secret,device-id:secret`; nur relevant bei HMAC)
- `MQTT_QOS` (Standard: `0`, erlaubt: `0`, `1`, `2`)
- `MQTT_IGNORE_RETAINED` (Standard: `false`; akzeptiert z. B. `true`, `1`, `yes`)
- `MQTT_STARTUP_REQUIRED` (Standard: `false`; bei `true` bricht der Serverstart ab, wenn MQTT nicht erreichbar ist)
- `DATOMIC_STORAGE_DIR` (Standard: `.datomic/local`)
- `DATOMIC_SYSTEM` (Standard: `open-sesame`)
- `DATOMIC_DB_NAME` (Standard: `open-sesame`)

## Datomic-Persistenz

Die Anwendung initialisiert beim Start automatisch Datomic, lädt das Schema aus `resources/datomic/schema.edn`
und persistiert pro MQTT-Nachricht unter anderem:

- Topic, QoS und Retained-Flag
- Roh-Payload und (falls verfügbar) normalisiertes JSON
- extrahierte `deviceId` (falls im Payload vorhanden)
- JSON-Validitätsstatus und eventuelle Parse-Fehlermeldung
- Empfangszeitpunkt

Standardmäßig verwendet die App Datomic Local mit einem persistenten Verzeichnis unter `.datomic/local`.
Dadurch bleiben gespeicherte MQTT-Nachrichten über App-Neustarts hinweg erhalten.

Wenn du Ort oder Name der Datenbank ändern willst, setze:

- `DATOMIC_STORAGE_DIR` fuer den lokalen Speicherpfad
- `DATOMIC_SYSTEM` fuer den Datomic-Local-Systemnamen
- `DATOMIC_DB_NAME` fuer den Datenbanknamen

Beispiel:

```bash
DATOMIC_STORAGE_DIR=.datomic/prod DATOMIC_DB_NAME=open-sesame-prod clojure -M:run
```

### Access-Whitelist (MVP Schritt 2)

Fuer die Autorisierungsgrundlage wird ein minimales Regelmodell in Datomic verwendet.

Neue Schema-Felder:

- `access.rule/id` (UUID, eindeutig)
- `access.rule/device-id` (String)
- `access.rule/tag-id` (String)
- `access.rule/active` (Boolean)

Die DB-Funktion `is-authorized?` liefert `true`, wenn mindestens eine aktive Regel fuer exakt dieselbe `device-id` und `tag-id` existiert.
Der Vergleich ist bewusst case-sensitiv.

Mit `create-access-rule!` koennen Regeln angelegt werden (standardmaessig `active=true`, optional explizit `false`).

### Decision Engine (MVP Schritt 3)

Bei validen NFC-Events trifft das Backend jetzt eine explizite Entscheidung.

- Input: `device-id`, `tag-id`, `timestamp`
- Output: `:allow` oder `:deny` plus `:reason`

Die Entscheidung nutzt intern `is-authorized?` aus dem Datomic-Layer.

- `:allow` -> reason `:authorized`
- `:deny` -> reason `:inactive-rule`, wenn nur inaktive passende Regeln existieren
- `:deny` -> reason `:no-matching-rule`, wenn keine passende Regel existiert

Die DB-Schicht liefert dafuer nur Regel-Fakten; die fachlichen Entscheidungsgruende werden in der Decision Engine gebildet.
Bei `:allow` wird der Entscheidungs-Record als strukturierte Rueckgabe erzeugt und der Door-Command-Publish angestossen.
Bei `:deny` wird kein Door-Command publiziert.

Die Decision Engine ist im Namespace `open-sesame.decision` gekapselt und wird im NFC-Flow von `open-sesame.mqtt/process-message!` aufgerufen.

### Door Command Publish (MVP Schritt 4)

Bei einer `:allow`-Entscheidung publiziert das Backend einen aktiven Door-Command an das Device.

- Topic: `devices/{device-id}/commands/door`
- QoS: `2`
- Payload-Felder:
    - `action`: immer `open`
    - `correlation_id`: UUID zur Nachverfolgung der Entscheidung
    - `decided_at`: serverseitiger Entscheidungszeitpunkt als ISO-8601

Bei `:deny` wird kein Command publiziert.
Publish-Fehler werden als Fehler geloggt und der Listener bleibt stabil weiterlaufend.
Bei Publish-Fehlern erfolgen maximal 2 Versuche (1 Retry) bevor der Vorgang als fehlgeschlagen geloggt wird.

### Audit-Log (MVP Schritt 5)

Jedes valide NFC-Entscheidungsereignis wird unveraenderlich in Datomic persistiert – unabhaengig davon, ob die Entscheidung `:allow` oder `:deny` ist.

Neue Schema-Felder unter `audit.event/*`:

- `audit.event/id` (UUID, eindeutig)
- `audit.event/device-id` (String) – Tuer-Device
- `audit.event/tag-id` (String) – wer hat gescannt
- `audit.event/event-timestamp` (String) – urspruenglicher Timestamp aus dem NFC-Payload
- `audit.event/received-at` (Instant) – Server-Empfangszeitpunkt
- `audit.event/decision` (String: `"allow"` oder `"deny"`)
- `audit.event/reason` (String: z. B. `"authorized"`, `"inactive-rule"` oder `"no-matching-rule"`)
- `audit.event/source-topic` (String) – MQTT-Topic des eingehenden Events
- `audit.event/correlation-id` (String) – Verbindung zum Door-Command
- `audit.event/decided-at` (String, ISO-8601) – Zeitpunkt der Entscheidung
- `audit.event/raw-payload` (String) – originales Payload zur Unveraenderlichkeit

Die DB-Funktion `store-audit-event!` persistiert ein Audit-Entity robust (Fehler werden als Warnung geloggt, der Listener laeuft weiter).
Mit `list-audit-events` koennen die letzten N Audit-Events abgefragt werden (sortiert nach `decided-at` absteigend).

### MQTT Security Baseline (MVP Schritt 6)

Fuer die lokale Security-Baseline wird Mosquitto mit TLS, deaktiviertem Anonymous-Zugriff und ACLs pro Device betrieben.

Enthaltene Bausteine:

- TLS-Listener auf `8883`
- `allow_anonymous false`
- Passwortdatei fuer Broker-Clients
- ACL-Modell:
    - Device-Username entspricht `device-id`
    - Device darf nur `devices/{device-id}/events/#` schreiben
    - Device darf nur `devices/{device-id}/commands/#` lesen
    - Backend-User darf `devices/+/events/#` lesen und `devices/+/commands/#` schreiben

Vor dem Start des Compose-Brokers muessen die lokalen Security-Artefakte erzeugt werden:

```bash
./docker/mosquitto/bootstrap-dev-security.sh \
    open-sesame-backend:backend-secret \
    front-door:front-door-secret \
    side-door:side-door-secret
```

Das Skript erzeugt lokal und nicht versioniert:

- `docker/mosquitto/certs/ca.crt`
- `docker/mosquitto/certs/server.crt`
- `docker/mosquitto/certs/server.key`
- `docker/mosquitto/config/passwords`
- `docker/mosquitto/config/mosquitto.acl`

Danach kann der Broker ueber Compose gestartet werden:

```bash
cd docker
docker compose up mosquitto
```

Oder bequemer aus dem Repo-Root:

```bash
scripts/start-local-mqtt.sh
```

Das Skript erzeugt fehlende lokale Security-Artefakte mit sicheren Dev-Defaults und startet nur den Mosquitto-Service.

Das Backend verbindet sich dann z. B. so gegen den sicheren Listener:

```bash
MQTT_TLS_ENABLED=true \
MQTT_BROKER_URI=ssl://localhost:8883 \
MQTT_CA_CERT_PATH=docker/mosquitto/certs/ca.crt \
MQTT_USERNAME=open-sesame-backend \
MQTT_PASSWORD=backend-secret \
clojure -M:run
```

Hinweise:

- Zertifikate und Passwortdatei werden bewusst nicht ins Repo eingecheckt.
- Die ACL-Vorlage liegt in `docker/mosquitto/config/mosquitto.acl.template`.
- Die Compose-Konfiguration erwartet, dass das Bootstrap-Skript vor dem ersten sicheren Broker-Start ausgefuehrt wurde.

### Message-Authentizitaet (MVP Schritt 7)

Optional kann das Backend valide NFC-Events per HMAC-SHA256 pruefen, bevor die Access-Entscheidung ausgefuehrt wird.
Der HMAC-Schluessel liegt pro Tuerdevice auf dem Device und im Backend-Secret-Setup; er wird nicht per MQTT gesendet und nicht eingecheckt.

Aktivierung:

```bash
MQTT_HMAC_ENABLED=true \
MQTT_HMAC_SECRETS='front-door:front-door-hmac-secret,side-door:side-door-hmac-secret' \
clojure -M:run
```

Das Device signiert die kanonische NFC-Nachricht:

```text
device-id + "\n" + tag_id + "\n" + timestamp
```

Beispiel fuer `front-door`:

```text
front-door
tag-123
2026-04-25T15:30:00Z
```

Die Payload enthaelt die Signatur als Hex-String im Feld `signature`:

```json
{
  "tag_id": "tag-123",
  "timestamp": "2026-04-25T15:30:00Z",
  "signature": "hex-encoded-hmac-sha256"
}
```

Bei aktiviertem HMAC gilt:

- Korrekte Signatur -> normale Access-Entscheidung.
- Fehlende Signatur -> `deny`, Audit-Reason `missing-signature`, kein Door-Command.
- Falsche Signatur -> `deny`, Audit-Reason `invalid-signature`, kein Door-Command.
- Kein Secret fuer das Device -> `deny`, Audit-Reason `missing-device-secret`, kein Door-Command.

Bei `MQTT_HMAC_ENABLED=false` bleibt der bisherige NFC-Flow unveraendert.

### Device-Simulator und Lasttest (MVP Schritt 8)

Der Simulator ist ein CLI-Werkzeug fuer lokale NFC-Tests und kontrollierte Lasttests. Er publiziert auf
`devices/{device-id}/events/nfc` und kann Payloads mit derselben HMAC-Signatur erzeugen, die das Backend in Schritt 7 prueft.

Startmodi:

- `single`: sendet genau ein NFC-Event
- `loop`: sendet wiederholt Events fuer ein Device; ohne `SIM_DURATION_SECONDS` bis zum Abbruch per Ctrl-C
- `load`: erzeugt eine kontrollierte Event-Rate ueber mehrere simulierte Devices und Tags

Beispiel fuer ein einzelnes gueltiges Event:

```bash
SIM_DEVICE_ID=front-door \
SIM_TAG_ID=tag-123 \
SIM_HMAC_SECRET=front-door-hmac-secret \
clojure -M:simulate single
```

Beispiel fuer einen Lasttest mit 10 simulierten Devices, 100 Events/Sekunde und 60 Sekunden Laufzeit:

```bash
SIM_DEVICE_ID=door \
SIM_TAG_ID=tag \
SIM_HMAC_SECRET=load-test-secret \
SIM_DEVICE_COUNT=10 \
SIM_TAG_COUNT=100 \
SIM_EVENTS_PER_SECOND=100 \
SIM_DURATION_SECONDS=60 \
clojure -M:simulate load
```

Gezielt ungueltige Signaturen koennen ueber `SIM_INVALID_RATIO` erzeugt werden. `0.1` bedeutet, dass ca. 10 Prozent der Events
eine falsche Signatur enthalten:

```bash
SIM_HMAC_SECRET=front-door-hmac-secret \
SIM_INVALID_RATIO=0.1 \
clojure -M:simulate load
```

Optional kann der Simulator Door-Commands abonnieren und in der Abschlussmetrik zaehlen:

```bash
SIM_COMMAND_LISTEN_ENABLED=true clojure -M:simulate single
```

Konfigurierbare Variablen:

- MQTT-Verbindung: `MQTT_BROKER_URI`, `MQTT_TLS_ENABLED`, `MQTT_CA_CERT_PATH`, `MQTT_USERNAME`, `MQTT_PASSWORD`
- Simulator-Basis: `SIM_MODE`, `SIM_DEVICE_ID`, `SIM_TAG_ID`, `SIM_HMAC_SECRET`, `SIM_QOS`
- Lasttest: `SIM_DEVICE_COUNT`, `SIM_TAG_COUNT`, `SIM_EVENTS_PER_SECOND`, `SIM_DURATION_SECONDS`, `SIM_INVALID_RATIO`
- Command-Listener: `SIM_COMMAND_LISTEN_ENABLED`

Am Ende gibt das Tool eine JSON-Zusammenfassung mit `sent`, `publish-failed`, `commands-received`, `duration-ms` und effektiver
`events-per-second` aus. Secrets werden nicht geloggt.

### Docker-Compose-Stack (MVP Schritt 9)

Der lokale MVP-Stack kann mit einem Kommando gestartet werden:

```bash
docker compose -f docker/docker-compose.yml up --build
```

Der Stack enthaelt:

- `mosquitto-init`: erzeugt lokale Dev-Zertifikate, Passwortdatei und ACL aus den ENV-Werten
- `mosquitto`: sicherer MQTT-Broker mit TLS auf `localhost:8883`
- `backend`: Clojure-App auf `localhost:3000` mit Docker-Healthcheck gegen `/api/health`
- `datomic-data`: persistentes Volume fuer Datomic Local

Ohne weitere Konfiguration nutzt Compose sichere lokale Beispielwerte fuer `front-door`, `side-door` und den Backend-User.
Eigene Werte koennen ueber eine ENV-Datei gesetzt werden:

```bash
cp .env.example .env
docker compose --env-file .env -f docker/docker-compose.yml up --build
```

Die erzeugten Security-Artefakte bleiben lokal und werden nicht eingecheckt:

- `docker/mosquitto/certs/ca.crt`
- `docker/mosquitto/certs/server.crt`
- `docker/mosquitto/certs/server.key`
- `docker/mosquitto/config/passwords`
- `docker/mosquitto/config/mosquitto.acl`

Healthcheck:

```bash
curl http://localhost:3000/api/health
```

### Linter ausführen

```bash
clojure -M:lint
```

[clj-kondo](https://github.com/clj-kondo/clj-kondo) analysiert alle Quelldateien unter `src/`. Warnungen und Fehler werden direkt im Terminal ausgegeben.

### Tests lokal ausfuehren

Die normalen Tests erwarten einen MQTT-Broker auf `tcp://127.0.0.1:1883`.
Lokal startet `scripts/test-local.sh` dafuer einen temporaeren Mosquitto-Testbroker, wartet auf Readiness, fuehrt die Tests aus und entfernt den Container anschliessend wieder.

```bash
scripts/test-local.sh
```

Das Skript setzt fuer den Testlauf:

- `MQTT_BROKER_URI=tcp://127.0.0.1:1883`
- `MQTT_TLS_ENABLED=false`

Optional kann ein anderer Host-Port verwendet werden:

```bash
OPEN_SESAME_TEST_MQTT_PORT=1884 scripts/test-local.sh
```

Dann wird automatisch `MQTT_BROKER_URI=tcp://127.0.0.1:1884` fuer den Testprozess gesetzt.

### Coverage lokal ausfuehren

Coverage nutzt dieselben MQTT-Integrationstests. Starte sie deshalb ebenfalls ueber das lokale Testskript:

```bash
scripts/test-local.sh clojure -M:coverage
```

Das Coverage-Ziel ist 100% Forms und 100% Lines.

Der ACL-Negativtest fuer brokerseitige Topic-Rechte startet einen separaten Docker-Mosquitto mit Password-File und ACLs. Er ist in normalen lokalen Testlaeufen deaktiviert und laeuft nur explizit mit:

```bash
OPEN_SESAME_RUN_DOCKER_MQTT_ACL_TESTS=true scripts/test-local.sh
```

## API-Endpunkte

| Methode | Pfad          | Beschreibung                     |
|---------|---------------|----------------------------------|
| GET     | `/api/health` | Gibt `{"status": "ok"}` zurück   |
| GET     | `/api/mqtt/messages` | Liefert persistierte MQTT-Nachrichten (optional `?limit=50`) |
| GET     | `/api/audit` | Liefert Audit-Events der NFC-Entscheidungen (optional `?limit=50`) |
| POST    | `/api/echo`   | Spiegelt den JSON-Request-Body   |

Anfragen und Antworten werden automatisch als JSON serialisiert (via Muuntaja).
Auch Fehlerantworten fuer 404/405 werden als JSON geliefert, z. B. `{"error":"not_found"}`.

Beispiel:

```bash
curl "http://localhost:3000/api/mqtt/messages?limit=10"
```

## Projektstruktur

```
open-sesame/
├── deps.edn                  # Abhängigkeiten & Aliases
├── dev/
│   └── user.clj              # REPL-Helpers
├── scripts/
│   └── test-local.sh         # Startet lokalen MQTT-Testbroker, fuehrt Tests aus, raeumt auf
├── src/open_sesame/
│   ├── core.clj              # Einstiegspunkt & Server-Lifecycle
│   ├── auth.clj              # HMAC-Signaturbildung und -Validierung fuer NFC-Events
│   ├── db.clj                # Datomic-Lifecycle, MQTT-Persistenz & Access-Regeln
│   ├── decision.clj          # Decision Engine (allow|deny)
│   ├── mqtt.clj              # MQTT-Listener & Logging
│   ├── simulator.clj         # CLI-Simulator fuer NFC-Events und Lasttests
│   ├── router.clj            # reitit-Routing
│   └── handler.clj           # Request-Handler
├── resources/
│   └── datomic/
│       └── schema.edn        # Datomic-Schema fuer MQTT-Nachrichten, Access-Regeln und Audit-Events
└── .github/
    ├── dependabot.yml        # Automatische Dependency-Updates
    └── workflows/
        └── ci.yml            # CI: Lint bei Push/PR
```

## CI / Abhängigkeiten

Bei jedem Push und Pull-Request auf `main` fuehrt GitHub Actions Lint, Tests und Coverage aus.
Die Test- und Coverage-Jobs stellen Mosquitto als GitHub-Actions-Service auf `127.0.0.1:1883` bereit und setzen `MQTT_BROKER_URI` fuer die Clojure-Testprozesse.

Dependabot öffnet wöchentlich Pull-Requests für veraltete Maven- und GitHub-Actions-Abhängigkeiten.
