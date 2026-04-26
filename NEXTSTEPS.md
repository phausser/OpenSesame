# NEXT STEPS

## Zielbild
Dieses Dokument beschreibt kleine, umsetzbare Schritte, um den aktuellen Stand auf MVP-Niveau zu bringen.

## Arbeitsprinzipien
- Kleine Inkremente, jeweils in 1 PR.
- Jeder Schritt liefert nutzbaren Mehrwert.
- Nach jedem Schritt: Tests, Doku, kurze manuelle Verifikation.
- Keine grossen Refactorings nebenbei.

## Status-Startpunkt (Kurz)
- Vorhanden: MQTT Ingest, JSON Parsing, Persistenz in Datomic, API fuer geloggte Nachrichten.
- Erreicht: NFC-Vertrag, Access-Whitelist, Decision Engine, Door-Command-Publish, Audit-Log, MQTT Security Baseline, Message-Authentizitaet und Device-Simulator.
- Naechster Fokus fuer MVP: Abschluss-MVP-Checkliste gegen LEVELS.md.

## Schritt 1: Topic-Vertrag und Event-Normalisierung
Status:
- Erledigt.

Nachweis:
- Topic-Contract fuer NFC implementiert: devices/{device-id}/events/nfc (optional mit fuehrendem /).
- Payload-Validierung aktiv: tag_id als nicht-leerer String, timestamp als ISO-8601 oder Epoch-Millis.
- Ungueltige NFC-Events werden als rejected geloggt.
- Unit-Tests fuer gueltige/ungueltige NFC-Events erweitert.
- README um NFC-Topic-Contract erweitert.
- Coverage verifiziert: 100% Forms und 100% Lines.

Ziel:
- Eindeutiger Contract fuer NFC-Ereignisse.

Umfang:
- Eingehende Topics nur fuer NFC-Flows auswerten:
  - devices/{device-id}/events/nfc
- Payload-Validierung:
  - tag_id (string)
  - timestamp (ISO-8601 oder epoch)
- Ungueltige Events als rejected loggen.

DoD:
- Unit-Tests fuer gueltige/ungueltige NFC-Events.
- README um Topic-Contract erweitert.

## Schritt 2: Whitelist-Modell in Datomic
Status:
- Erledigt.

Nachweis:
- Datomic-Schema erweitert: access.rule/id, access.rule/device-id, access.rule/tag-id, access.rule/active.
- Query-Funktion is-authorized?(device-id, tag-id) implementiert (boolean, active=true Match).
- Rule-Write-Helper create-access-rule! fuer Regelanlage vorhanden.
- README um Access-Whitelist (MVP Schritt 2) erweitert.
- Unit-Tests fuer Treffer/Nicht-Treffer/inaktive Regel verifiziert.
- Coverage verifiziert: 100% Forms und 100% Lines.

Ziel:
- Minimales Berechtigungsmodell pro Tuer-Device.

Umfang:
- Neues Schema:
  - access.rule/id
  - access.rule/device-id
  - access.rule/tag-id
  - access.rule/active
- Query-Funktion:
  - is-authorized?(device-id, tag-id)

DoD:
- Schema dokumentiert.
- Tests fuer Treffer/Nicht-Treffer/inaktive Regel.

## Schritt 3: Decision Engine (allow/deny)
Status:
- Erledigt.

Nachweis:
- Neuer Namespace `open-sesame.decision` mit `decide` implementiert.
- Entscheidung basiert auf `is-authorized?` und liefert `:allow|:deny` mit `:reason`.
- `open-sesame.mqtt/process-message!` ruft Decision Engine bei validen NFC-Events auf.
- Allow wird als Info geloggt, deny als Warnung.
- Unit-Tests fuer Decision und MQTT-NFC-Integration erweitert.
- Coverage verifiziert: 100% Forms und 100% Lines.

Ziel:
- Backend entscheidet pro NFC-Event.

Umfang:
- Entscheidungsfunktion:
  - Input: device-id, tag-id, timestamp
  - Output: allow|deny + reason
- Bei allow: Rueckgabe fuer Command-Publish vorbereiten.
- Bei deny: nur Audit-Log.

DoD:
- Unit-Tests fuer allow/deny/reason.
- Keine Seiteneffekte ausser klaren Logs/Persistenz.

## Schritt 4: Door Command Publish
Status:
- Erledigt.

Nachweis:
- `publish-door-command!` in `open-sesame.mqtt` implementiert.
- Publish auf `devices/{device-id}/commands/door` mit QoS 2.
- Payload auf `action=open`, `correlation_id`, `decided_at` begrenzt.
- `correlation_id` wird als UUID erzeugt, `decided_at` als ISO-8601-String gesetzt.
- Begrenztes Retry/Fallback bei Publish-Fehlern umgesetzt (2 Versuche total) und klar geloggt.
- Tests: allow -> publish, deny -> kein publish, Publish-Fehler/Retry sowie Embedded-Broker-Flow NFC -> allow -> Command.
- Coverage verifiziert: 100% Forms und 100% Lines.

Ziel:
- Bei Freigabe aktiver Befehl an Device.

Umfang:
- Publish auf:
  - devices/{device-id}/commands/door
- Payload:
  - action: open
  - correlation_id
  - decided_at

DoD:
- Integrationstest mit Embedded Broker:
  - NFC-Event -> allow -> Command gesendet.
- Retry/Fallback fuer Publish-Fehler klar geloggt.

## Schritt 5: Audit-Log vervollstaendigen
Status:
- Erledigt.

Nachweis:
- Datomic-Schema um `audit.event/*` erweitert (11 Felder: id, device-id, tag-id, event-timestamp, received-at, decision, reason, source-topic, correlation-id, decided-at, raw-payload).
- `store-audit-event!` in `open-sesame.db` implementiert (robust, Fehler als Warn-Log).
- `list-audit-events` in `open-sesame.db` implementiert (sortiert nach decided-at absteigend, Limit 1..500).
- `process-message!` speichert Audit-Event nach Decision fuer allow und deny.
- `GET /api/audit` in Handler und Router ergaenzt.
- Tests: db_test (store/list), mqtt_test (allow + deny Audit), handler_test (GET /api/audit), e2e_test (NFC -> allow -> Audit in DB).
- README um Audit-Log, neues Schema und API-Endpunkt erweitert.
- Coverage-Ziel: 100% Forms und 100% Lines.

Ziel:
- Vollstaendige Nachvollziehbarkeit laut MVP.

Umfang:
- Audit-Entity/Felder:
  - who (tag_id)
  - when (event timestamp + server received_at)
  - door (device-id)
  - result (allow|deny)
  - reason
  - source topic
  - raw payload
- Immutable Schreibweise beibehalten.

DoD:
- Query fuer letzte Audit-Events.
- Tests auf Vollstaendigkeit der Felder.

## Schritt 6: MQTT Security Baseline (MVP)
Status:
- Erledigt.

Nachweis:
- Mosquitto auf Security-Baseline konfiguriert: `allow_anonymous false`, TLS-Listener `8883`, `password_file` und `acl_file`.
- Docker-Compose auf sicheren Listener und Security-Artefakte-Mounts angepasst.
- Backend-MQTT-Client in `open-sesame.mqtt` um TLS-ENV-Konfiguration erweitert (`MQTT_TLS_ENABLED`, `MQTT_CA_CERT_PATH`, sicherer Default `ssl://localhost:8883`).
- CA-basierte SSL-SocketFactory fuer den MQTT-Client implementiert.
- Bootstrap-Skript fuer lokale Dev-Artefakte vorhanden: Zertifikate, Passwortdatei, ACL-Datei.
- ACL-Template fuer per-device Rechte modelliert (eigene events schreiben, eigene commands lesen; Backend: events lesen, commands schreiben).
- README um Schritt-6-Setup und sichere Startsequenz erweitert.
- Automatisierter ACL-Negativtest vorhanden: fremdes Topic wird brokerseitig geblockt (Docker-basierter Integrationstest, mit Skip wenn Docker nicht verfuegbar).
- Lokal verifiziert am 2026-04-25:
  - `clojure -M:lint`: 0 Fehler, 0 Warnungen.
  - `scripts/test-local.sh`: 53 Tests, 294 Assertions, 0 Fehler.
  - `OPEN_SESAME_RUN_DOCKER_MQTT_ACL_TESTS=true scripts/test-local.sh`: 53 Tests, 298 Assertions, 0 Fehler.
  - Coverage-Ziel bleibt laut Projektvorgabe 100% Forms und 100% Lines.

Ziel:
- Mindestschutz im lokalen/prod-nahen Betrieb.

Umfang:
- TLS aktivieren (Broker listener + cert config).
- allow_anonymous false.
- Pro-Device Credentials + ACL:
  - Device darf nur eigene events publishen.
  - Device darf nur eigenes commands topic lesen.
- Backend-Client mit eigener Rolle.

DoD:
- Beispiel-ACL-Datei und Dokumentation.
- Negativtest: fremdes Topic wird geblockt.

## Schritt 7: Message-Authentizitaet (leichtgewichtig)
Status:
- Erledigt.

Nachweis:
- Neuer Namespace `open-sesame.auth` fuer HMAC-SHA256, kanonische NFC-Signaturbasis und konstante Signaturpruefung.
- `MQTT_HMAC_ENABLED` und `MQTT_HMAC_SECRETS` in die MQTT-Konfiguration aufgenommen.
- Signaturbasis stabil definiert: `device-id + "\n" + tag_id + "\n" + timestamp`.
- NFC-Payload-Feld `signature` eingefuehrt; Signatur wird als HMAC-SHA256 Hex erwartet.
- `open-sesame.mqtt/process-message!` prueft HMAC bei validen NFC-Events vor der Access-Entscheidung.
- Bei `missing-signature`, `invalid-signature` oder `missing-device-secret`: `deny`, Audit-Event, kein Door-Command.
- HMAC disabled bleibt rueckwaertskompatibel zum bisherigen Flow.
- Tests: Auth-Testvektor, HMAC disabled, valid, missing, invalid, missing-device-secret und Audit-/Publish-Verhalten.
- Lokal verifiziert am 2026-04-25:
  - `clojure -M:lint`: 0 Fehler, 0 Warnungen.
  - `scripts/test-local.sh`: 60 Tests, 325 Assertions, 0 Fehler.
  - `scripts/test-local.sh clojure -M:coverage`: 100% Forms und 100% Lines fuer alle Namespaces.

Ziel:
- Eingehende Nachrichten serverseitig validieren.

Umfang:
- Optionales HMAC-Feld im Payload.
- Server prueft HMAC vor Entscheidung.
- Bei Fehlschlag: deny + Audit-Reason `missing-signature`, `invalid-signature` oder `missing-device-secret`.

DoD:
- Tests fuer valid/invalid/missing HMAC.
- Feature per ENV schaltbar (MVP pragmatisch).

## Schritt 8: 10-Device-Simulator als eigener Baustein
Status:
- Erledigt.

Nachweis:
- Namespace `open-sesame.simulator` als separater CLI-Baustein vorhanden.
- Start ueber `clojure -M:simulate single|loop|load`.
- Simulator erzeugt NFC-Events auf `devices/{device-id}/events/nfc` und kann HMAC-Signaturen bilden.
- Lasttest-Parameter fuer Device-/Tag-Anzahl, Events pro Sekunde, Dauer und Invalid-Signature-Ratio sind per ENV konfigurierbar.
- Optionaler Command-Listener zaehlt empfangene Door-Commands in der Abschlussmetrik.
- README dokumentiert Modi, ENV und Beispielaufrufe.
- Coverage verifiziert: 100% Forms und 100% Lines fuer `open-sesame.simulator`.

Ziel:
- Reproduzierbarer Last-/Flow-Test ausserhalb von Unit-Tests.

Umfang:
- Kleines Clojure Tool/Namespace:
  - startet 10 simulierte Devices
  - sendet NFC-Events im Intervall
- Konfigurierbar per ENV.

DoD:
- Startbefehl dokumentiert.
- End-to-end Nachweis: Events + Entscheidungen + Commands.

## Schritt 9: Compose-Stack ohne Handarbeit
Status:
- Erledigt.

Nachweis:
- `Dockerfile` fuer das Backend vorhanden.
- `docker/docker-compose.yml` startet Mosquitto, Backend und ein persistentes Datomic-Volume.
- `mosquitto-init` erzeugt lokale Dev-Zertifikate, Password-File und ACL vor dem Broker-Start.
- `.env.example` dokumentiert lokale Beispielwerte fuer Broker, Backend, HMAC und Datomic.
- Backend-Container nutzt `/api/health` als Docker-Healthcheck.
- README dokumentiert den Ein-Kommando-Start.

Ziel:
- "Keine manuelle Konfiguration notwendig" praktisch erreichen.

Umfang:
- docker-compose fuer:
  - broker
  - backend
  - datomic storage volume
- .env.example
- Start mit einem Kommando.

DoD:
- Frischer Start auf leerem System mit klarer Anleitung.
- Healthcheck-Endpunkte vorhanden.

## Schritt 10: Abschluss-MVP Checkliste
Ziel:
- Formale Abnahme gegen [LEVELS.md](LEVELS.md).

Umfang:
- Tabelle:
  - Anforderung
  - Status
  - Nachweis (Test/Log/Screenshot/Command)
- Offene Punkte markieren.

DoD:
- MVP-Review ohne unklare Restfragen.

## Reihenfolge (empfohlen)
1. Schritt 1
2. Schritt 2
3. Schritt 3
4. Schritt 4
5. Schritt 5
6. Schritt 6
7. Schritt 7
8. Schritt 8
9. Schritt 9
10. Schritt 10 (naechster offener Fokus)

## Pro Schritt Mindest-Validierung
- clojure -M:lint
- clojure -M:test
- (falls relevant) clojure -M:coverage
- Kurzer manueller Happy-Path gegen lokalen Broker
