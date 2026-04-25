# SPECS, Copilot Instructions

## Ziel
Diese Regeln helfen dabei, Aenderungen in diesem Repository klein, sicher und konsistent umzusetzen.

## Projektkontext
- Clojure-Backend mit Ring/Jetty, reitit und Muuntaja
- HTTP-API unter /api
- MQTT-Listener mit lokaler Datomic-Persistenz
- Access-Whitelist in Datomic (Schritt 2) fuer Device/Tag-Autorisierung
- Door-Command-Publish in MQTT (Schritt 4) fuer allow-Entscheidungen
- Persistentes Audit-Log in Datomic (Schritt 5) fuer allow/deny-Nachvollziehbarkeit
- MQTT Security Baseline in Schritt 6 abgeschlossen (TLS, allow_anonymous=false, ACL/Credentials)
- Message-Authentizitaet in Schritt 7 abgeschlossen (HMAC-SHA256 pro Device)
- Device-Simulator und kontrollierter Lasttest-Modus in Schritt 8 abgeschlossen
- Einstiegspunkt: open-sesame.core

## Technologie-Stack
- Clojure 1.12
- ring-core, ring-jetty-adapter
- metosin/reitit-ring
- metosin/muuntaja
- taoensso/timbre
- cheshire
- Eclipse Paho MQTT Client
- Datomic Peer (lokal)

## Wichtige Befehle
- REPL: clojure -M:dev:nrepl
- App starten: clojure -M:run
- App mit Port: PORT=8080 clojure -M:run
- Device-Simulator: clojure -M:simulate single|loop|load
- Lint: clojure -M:lint
- Lokale Tests mit MQTT-Broker: scripts/test-local.sh
- Lokale Coverage mit MQTT-Broker: scripts/test-local.sh clojure -M:coverage
- Direkter Testlauf nur wenn ein Broker auf MQTT_BROKER_URI erreichbar ist: clojure -M:test
- Docker-ACL-Test lokal explizit aktivieren: OPEN_SESAME_RUN_DOCKER_MQTT_ACL_TESTS=true scripts/test-local.sh

## Struktur und Verantwortlichkeiten
- Routing nur in open-sesame.router pflegen.
- HTTP-Handler nur in open-sesame.handler erweitern.
- Server-Lifecycle in open-sesame.core belassen.
- MQTT-Logik in open-sesame.mqtt kapseln.
- HMAC-Signaturbildung und -Validierung in open-sesame.auth kapseln.
- Device-Simulator und Lasttest-Logik in open-sesame.simulator kapseln.
- Datomic-Logik in open-sesame.db kapseln.
- Bestehende Namespace-Struktur (open-sesame.*) beibehalten.

## Implementierungsregeln
- Aenderungen auf den angefragten Scope begrenzen.
- Funktionen klein und fokussiert halten.
- Keine grossen Refactorings ohne klaren Auftrag.
- Konfiguration bevorzugt ueber Umgebungsvariablen statt Hardcoding.
- Keine sensitiven Informationen in Code, Logs oder Dokumentation aufnehmen.
- Testnamen verhaltensorientiert formulieren; keine Namen, die nur Coverage-Mechanik beschreiben (z.B. "covers all branches").

## API-Richtlinien
- Neue Endpunkte in open-sesame.router registrieren und in open-sesame.handler implementieren.
- Handler liefern konsistente Ring-Responses mit :status und :body.
- JSON-Parsing und Encoding ueber Muuntaja-Middleware laufen lassen.
- Fuer Audit-Abfragen den bestehenden Endpunkt `GET /api/audit` konsistent halten (limit-Parameter, stabile Response-Struktur).
- Bei API-Aenderungen README-Endpunkte aktualisieren.

## MQTT-Richtlinien
- Unterstuetzte Variablen: MQTT_BROKER_URI, MQTT_TOPIC, MQTT_USERNAME, MQTT_PASSWORD, MQTT_QOS, MQTT_IGNORE_RETAINED, MQTT_TLS_ENABLED, MQTT_CA_CERT_PATH, MQTT_HMAC_ENABLED, MQTT_HMAC_SECRETS.
- QoS strikt auf 0..2 begrenzen.
- Ungueltige Payloads robust behandeln und als Warnung loggen.
- Broker-Unterbrechungen als erwartbaren Fehlerfall behandeln.
- NFC-Contract fuer Schritt 1 respektieren: devices/{device-id}/events/nfc (optional mit fuehrendem /).
- NFC-Payload validieren: tag_id als nicht-leerer String, timestamp als ISO-8601 oder Epoch-Millis.
- Ungueltige NFC-Events als rejected loggen; in Schritt 1 keine separate NFC-Persistenz einführen.
- Fuer Schritt 4 bei allow auf devices/{device-id}/commands/door publizieren.
- Door-Command-Payload in Schritt 4 auf action=open, correlation_id und decided_at begrenzen.
- decided_at als ISO-8601-String halten; correlation_id als UUID erzeugen.
- Door-Command-Publish in Schritt 4 mit QoS 2 senden.
- Publish-Fehler duerfen den Listener nicht abbrechen; Retry/Fallback klar loggen.
- In Schritt 4 hoechstens begrenzte Retries einsetzen; aktueller Standard sind 2 Versuche total.
- In Schritt 5 bei validen NFC-Entscheidungen (allow und deny) ein Audit-Event persistieren.
- Ab Schritt 6 Broker-Sicherheitsbaseline beibehalten: TLS-Listener, allow_anonymous=false, Password-File und ACL aktiv.
- ACLs fuer Devices strikt auf eigene Topic-Praefixe halten (events schreiben, commands lesen).
- Backend-Rolle in ACLs nur fuer notwendige Topics freigeben (events lesen, commands schreiben).
- Ab Schritt 7 bei aktiviertem MQTT_HMAC_ENABLED jedes valide NFC-Event vor der Access-Entscheidung pruefen.
- HMAC-Signaturbasis stabil halten: device-id, tag_id und timestamp, getrennt durch Newlines.
- HMAC-Signatur im Payload-Feld signature erwarten; Algorithmus HMAC-SHA256, Hex-Encoding.
- Device-Secrets aus MQTT_HMAC_SECRETS lesen (Format: device-id:secret,device-id:secret); Secrets nicht loggen und nicht einchecken.
- Bei missing-signature, invalid-signature oder missing-device-secret deny mit Audit-Event schreiben und keinen Door-Command publishen.
- Docker-/Broker-Integrationstests nicht mit festen Sleeps stabilisieren; echte Readiness pruefen, z.B. erfolgreichen MQTT-Connect mit passenden Credentials.
- Bei Broker-Readiness-Timeouts Diagnosekontext mitgeben (letzter Connect-Fehler, Containerstatus, Broker-Logs), damit CI-Fehler nicht blind bleiben.
- Normale lokale MQTT-Integrationstests starten keinen Broker im Testprozess. Verwende scripts/test-local.sh; es startet einen temporaeren Mosquitto-Testbroker, setzt MQTT_BROKER_URI=tcp://127.0.0.1:1883 und MQTT_TLS_ENABLED=false und entfernt den Container nach dem Lauf.
- Der ACL-Negativtest darf weiterhin einen separaten Docker-Mosquitto mit Password-File und ACLs starten, ist lokal aber opt-in ueber OPEN_SESAME_RUN_DOCKER_MQTT_ACL_TESTS=true.

## Device-Simulator-Richtlinien
- Simulator-Code im Namespace open-sesame.simulator getrennt vom Produktionslistener halten.
- Start ueber clojure -M:simulate mit single, loop und load Modus.
- NFC-Events auf devices/{device-id}/events/nfc publishen.
- HMAC-Signaturen ueber open-sesame.auth wiederverwenden.
- Lasttests mit kontrollierter Rate, deterministischer Device-/Tag-Erzeugung und Abschlussmetrik umsetzen.
- Ungueltige Signaturen nur gezielt ueber SIM_INVALID_RATIO erzeugen.
- Loop-Modus ohne SIM_DURATION_SECONDS laeuft bis zum Abbruch; interne Sentinels sind ok, solange das CLI-Verhalten gleich bleibt.
- Secrets aus SIM_HMAC_SECRET, MQTT_PASSWORD oder anderen Env-Variablen nicht loggen.

## Datomic-Richtlinien
- Lokale Konfiguration ueber DATOMIC_STORAGE_DIR, DATOMIC_SYSTEM, DATOMIC_DB_NAME.
- Schema in resources/datomic/schema.edn pflegen und beim Start transacten.
- Persistenzfehler duerfen den MQTT-Listener nicht abstuerzen lassen.
- Bei neuen Feldern immer Schema und README gemeinsam aktualisieren.
- Access-Regeln in Schritt 2 nur ueber access.rule/id, access.rule/device-id, access.rule/tag-id, access.rule/active modellieren.
- Autorisierung in Schritt 2 nur als boolean Query halten (is-authorized?); keine allow/deny-Reason-Engine in db.clj vorziehen.
- Device-ID und Tag-ID in Autorisierungschecks case-sensitiv behandeln.
- Audit-Events in Schritt 5 ausschliesslich ueber audit.event/* Attribute modellieren und unveraenderlich schreiben.

## Validierung vor Abschluss
- clojure -M:lint erfolgreich ausfuehren.
- Startpfad mit clojure -M:run kurz pruefen.
- Bei API-Aenderungen Endpunkte manuell testen.
- Bei Persistenz-Aenderungen Datomic-Start plus Schema-Transact pruefen.
- Dokumentation bei Verhaltensaenderungen aktualisieren.
- Bei lokalen Coverage-Laeufen scripts/test-local.sh clojure -M:coverage verwenden, damit der benoetigte MQTT-Testbroker bereitsteht.
- Bei direkten Coverage-Laeufen ohne Skript immer frisches DATOMIC_STORAGE_DIR und erreichbaren MQTT_BROKER_URI verwenden, um lokale .lock- und Broker-Readiness-Konflikte zu vermeiden.
- Zielwert fuer Coverage bleibt 100% (Forms und Lines).
- Fuer Schritt-2-Aenderungen mindestens Tests fuer Treffer, Nicht-Treffer und inaktive Access-Regel abdecken.
- Fuer Schritt-4-Aenderungen mindestens Tests fuer allow -> command publish, deny -> kein publish und Publish-Fehler/Retry sicherstellen.
- Fuer Schritt-4-Aenderungen Listener-Integrationstest mit externem MQTT-Testbroker fuer NFC -> allow -> Command mitziehen.
- Fuer Schritt-5-Aenderungen mindestens Tests fuer allow -> Audit, deny -> Audit und Query der letzten Audit-Events sicherstellen.
- Fuer Schritt-6-Aenderungen mindestens Tests fuer sichere MQTT-Config und ACL-Negativfall (fremdes Topic geblockt) sicherstellen.
- Fuer Schritt-7-Aenderungen mindestens Tests fuer HMAC disabled, valid, missing, invalid und missing-device-secret sicherstellen.
- Fuer Schritt-8-Aenderungen mindestens Tests fuer Config-Parsing, Topic-/Payload-Erzeugung, HMAC-Signatur, Lasttest-Planung, Command-Listener, Publish-Fehler und CLI-Ausgabe sicherstellen.
- Nach Schritt-8-Aenderungen Coverage ueber scripts/test-local.sh clojure -M:coverage pruefen; open-sesame.simulator muss ebenfalls 100% Forms und 100% Lines halten.
- Docker-basierte Tests duerfen lokal uebersprungen werden, wenn Docker fehlt; in CI soll fehlendes Docker fuer relevante Integrationstests fehlschlagen.
- Tests, die erwartete Warn-/Fehlerpfade pruefen (z.B. Datomic nicht initialisiert), im Namen klar als Fallback-/Fehlerpfad benennen und erwartbare Logs moeglichst stummschalten.
- Tests nur als e2e benennen, wenn sie echte Integrationsgrenzen ohne zentrale Mocks ausueben; bei gemockter Persistenz oder Entscheidung passend als Unit-/Process-/Listener-Test benennen.

## Schrittgrenzen
- Schritt 7 und Schritt 8 nicht vermischen: Schritt 7 ist abgeschlossen; Device-Simulatoren gehoeren erst zu Schritt 8.
- Schritt-8-Aenderungen duerfen den Produktionslistener nicht als Nebenprodukt umbauen.

## Dependency-Aenderungen
- Dependencies nur in deps.edn aendern.
- Versionen gezielt und minimal anpassen.
- Nach Updates Lint- und Start-Workflow pruefen.
- CI-Java ist auf Temurin 25 gepinnt; nicht auf latest oder dynamische Bereiche umstellen, wenn nicht ausdruecklich angefordert.
