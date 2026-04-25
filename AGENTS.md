# AGENTS

## Zweck
Dieses Dokument beschreibt Arbeitsregeln fuer menschliche und KI-Agenten in diesem Repository.

## Leitidee
- Kleine, nachvollziehbare Aenderungen mit klarem Nutzen.
- Stabilitaet vor Cleverness.
- Bestehende Architektur und Patterns respektieren.

## Projektueberblick
- HTTP-Server mit Ring/Jetty
- Routing mit reitit
- JSON via Muuntaja
- MQTT-Listener mit Paho
- Logging mit Timbre
- Lokale Datomic-Persistenz fuer MQTT-Nachrichten
- MVP Schritt 1 aktiv: NFC-Topic-Vertrag und Event-Validierung im MQTT-Ingest
- MVP Schritt 2 aktiv: Access-Whitelist in Datomic fuer Device/Tag-Autorisierung
- MVP Schritt 4 aktiv: Door-Command-Publish bei allow-Entscheidungen
- MVP Schritt 5 aktiv: Persistentes Audit-Log fuer NFC-Entscheidungen (allow/deny)
- MVP Schritt 6 abgeschlossen: MQTT Security Baseline (TLS, allow_anonymous=false, per-device ACL/Credentials)
- MVP Schritt 7 abgeschlossen: HMAC-Signaturvalidierung fuer valide NFC-Events
- MVP Schritt 8 abgeschlossen: Device-Simulator fuer NFC-Events und kontrollierte Lasttests

## Quellstruktur
- src/open_sesame/core.clj: Start, Stop, Main, Server-Lifecycle
- src/open_sesame/router.clj: API-Routen und Middleware
- src/open_sesame/handler.clj: Request-Handler
- src/open_sesame/mqtt.clj: MQTT-Verbindung, Subscription, Payload-Verarbeitung
- src/open_sesame/auth.clj: HMAC-Signaturbildung und -Validierung fuer NFC-Events
- src/open_sesame/simulator.clj: CLI-Simulator fuer NFC-Events und Lasttests
- src/open_sesame/db.clj: Datomic-Initialisierung, Schema-Transact, Persistenz
- dev/user.clj: REPL-Helfer
- resources/datomic/schema.edn: Datomic-Schema

## Arbeitsprinzipien
- Aenderungen auf den angefragten Scope begrenzen.
- Bestehendes Verhalten nicht unbeabsichtigt aendern.
- Konsistent mit vorhandenen Patterns arbeiten.
- Keine unnoetigen Dateiverschiebungen oder grossflaechigen Umbenennungen.
- Keine sensiblen Daten in Code, Logs oder Doku aufnehmen.
- Testnamen muessen das gepruefte Verhalten beschreiben; keine Coverage- oder Mechanik-Namen wie "covers all branches" verwenden.

## Standardablauf fuer Aenderungen
- Relevante Dateien kurz sichten und bestehende Patterns uebernehmen.
- Implementierung im kleinsten sinnvollen Scope.
- Betroffene Stellen lokal validieren (Lint, Startpfad, Tests je nach Aenderung).
- Doku synchron zur Verhaltensaenderung aktualisieren.

## Implementierungsrichtlinien
- Neue API-Features:
  Route in router ergaenzen, Handler in handler implementieren, README aktualisieren.
- MQTT-Features:
  Robust gegenueber ungueltigen Payloads und Broker-Unterbrechungen.
- NFC-Events (Schritt 1):
  Nur devices/{device-id}/events/nfc fachlich validieren; tag_id (nicht-leerer String) und timestamp (ISO-8601 oder Epoch-Millis) pruefen; ungueltige Events als rejected loggen.
- Door-Commands (Schritt 4):
  Nur bei allow auf devices/{device-id}/commands/door publishen.
  Payload auf action=open, correlation_id und decided_at begrenzen.
  decided_at als ISO-8601 halten, correlation_id als UUID erzeugen.
  Publish in Schritt 4 mit QoS 2 und begrenztem Retry/Fallback umsetzen; Fehler nur loggen, Listener stabil halten.
- Audit-Log (Schritt 5):
  Bei validen NFC-Entscheidungen (allow/deny) Audit-Event unveraenderlich in Datomic persistieren.
  Audit-Felder ueber audit.event/* halten und fuer API-Abfragen in open-sesame.db kapseln.
  Bestehenden Endpunkt /api/audit fuer letzte Events konsistent halten (limit, Struktur).
- MQTT Security Baseline (Schritt 6, abgeschlossen):
  Broker mit TLS-Listener und allow_anonymous=false betreiben.
  Credentials ueber Password-File und Topic-Rechte ueber ACLs steuern.
  Device-Rolle nur auf eigene Topics begrenzen (events write, commands read).
  Backend-Rolle nur auf benoetigte Topics begrenzen (events read, commands write).
  Security-Artefakte lokal erzeugen; keine privaten Schluessel oder echten Secrets einchecken.
- Message-Authentizitaet (Schritt 7, abgeschlossen):
  HMAC-SHA256 im Namespace open-sesame.auth kapseln.
  Signaturbasis fuer NFC-Events stabil halten: device-id, tag_id und timestamp mit Newline-Trennung.
  Device-Secrets ueber MQTT_HMAC_SECRETS konfigurieren; keine Secrets einchecken oder loggen.
  HMAC-Pruefung nur bei validen NFC-Events und vor der Access-Entscheidung ausfuehren.
  Bei missing-signature, invalid-signature oder missing-device-secret deny mit Audit-Event schreiben und keinen Door-Command publishen.
- Device-Simulator (Schritt 8, abgeschlossen):
  Simulator im Namespace open-sesame.simulator getrennt vom Produktionslistener halten.
  Start ueber clojure -M:simulate mit single, loop und load Modus.
  NFC-Events auf devices/{device-id}/events/nfc publishen und HMAC-Signaturen ueber open-sesame.auth wiederverwenden.
  Lasttests mit kontrollierter Rate, deterministischer Device-/Tag-Erzeugung und Abschlussmetrik umsetzen.
  Ungueltige Signaturen nur gezielt ueber SIM_INVALID_RATIO erzeugen; keine Secrets loggen.
  Loop-Modus ohne SIM_DURATION_SECONDS laeuft bis zum Abbruch; intern darf ein endlicher Sentinel verwendet werden, solange das CLI-Verhalten gleich bleibt.
- Datomic-Features:
  Schema-Aenderungen explizit in resources/datomic/schema.edn pflegen und in README dokumentieren.
  Access-Whitelist in Schritt 2 ueber access.rule/* Attribute halten und in open-sesame.db kapseln.
  Autorisierung in Schritt 2 als boolean Query (is-authorized?) plus Rule-Write-Helper (create-access-rule!) umsetzen.
  Device-ID und Tag-ID case-sensitiv vergleichen.
- Konfiguration:
  Bevorzugt ueber Umgebungsvariablen statt hardcodierter Werte.
- Fehlerbehandlung:
  Klare Logmeldungen und stabile Fallbacks verwenden.

## Konkrete Guardrails
- Keine Einfuehrung neuer Frameworks ohne expliziten Auftrag.
- Keine API-Inkompatibilitaet ohne klare Anforderung.
- Keine stillen Aenderungen an Default-Werten ohne Doku-Anpassung.
- Keine weitreichenden Refactorings als Nebenprodukt eines kleinen Tasks.
- Integrationstests nicht durch pauschale Sleeps stabilisieren; stattdessen echte Readiness pruefen (z.B. MQTT-Connect) und bei Timeout Diagnosekontext ausgeben.
- Docker-basierte Tests duerfen lokal uebersprungen werden, wenn Docker fehlt; in CI muss fehlendes Docker ein Fehler sein, wenn der Test fuer die CI-Abdeckung relevant ist.
- Keine Vermischung von Schritt 2 und Schritt 3: keine Entscheidungsgruende allow/deny im Datomic-Layer vorziehen.
- Keine Vermischung von Schritt 4 und Schritt 5: in Schritt 4 kein vollstaendiges Audit-/Command-Log-Schema vorziehen.
- Keine Vermischung von abgeschlossenem Schritt 7 und Schritt 8: keinen Device-Simulator als Nebenprodukt von HMAC-Aenderungen einführen.

## Validierung vor Abschluss
- clojure -M:lint ausfuehren
- Startpfad kurz pruefen (clojure -M:run)
- Bei API-Aenderungen Endpunkte manuell testen
- Bei Persistenz-Aenderungen Datomic-Start und Schema-Transact pruefen
- Dokumentation bei Verhaltensaenderungen anpassen
- Lokale Testlaeufe mit MQTT-Integration ueber scripts/test-local.sh ausfuehren; das Skript startet einen temporaeren Mosquitto-Testbroker, setzt MQTT_BROKER_URI/MQTT_TLS_ENABLED und raeumt danach auf.
- Fuer lokale Coverage scripts/test-local.sh clojure -M:coverage verwenden; das Skript versorgt auch Coverage mit dem benoetigten MQTT-Testbroker.
- Fuer direkte clojure -M:coverage-Laeufe ohne Skript ein frisches DATOMIC_STORAGE_DIR und einen erreichbaren MQTT-Broker auf MQTT_BROKER_URI verwenden, um Datomic-.lock- und Broker-Readiness-Konflikte zu vermeiden.
- Coverage-Ziel: 100% Forms und 100% Lines.
- Fuer Schritt-2-Aenderungen Tests fuer Treffer/Nicht-Treffer/inaktive Regel sicherstellen.
- Fuer Schritt-4-Aenderungen Tests fuer allow -> publish, deny -> kein publish und Retry/Fallback sicherstellen.
- Fuer Schritt-4-Aenderungen einen Listener-Integrationstest mit externem MQTT-Testbroker fuer NFC -> allow -> devices/{device-id}/commands/door sicherstellen.
- Fuer Schritt-5-Aenderungen Tests fuer allow -> Audit, deny -> Audit und Audit-Query sicherstellen.
- Fuer Schritt-6-Aenderungen Tests fuer sichere MQTT-Config plus ACL-Negativfall (fremdes Topic geblockt) sicherstellen; der Docker-basierte ACL-Test ist lokal opt-in ueber OPEN_SESAME_RUN_DOCKER_MQTT_ACL_TESTS=true.
- Fuer Schritt-7-Aenderungen Tests fuer HMAC disabled, valid, missing, invalid und missing-device-secret sicherstellen.
- Fuer Schritt-8-Aenderungen Tests fuer Config-Parsing, Topic-/Payload-Erzeugung, HMAC-Signatur, Lasttest-Planung, Command-Listener, Publish-Fehler und CLI-Ausgabe sicherstellen.
- Nach Schritt-8-Aenderungen Coverage ueber scripts/test-local.sh clojure -M:coverage pruefen; open-sesame.simulator muss ebenfalls 100% Forms und 100% Lines halten.
- Tests, die erwartete Warn-/Fehlerpfade ausloesen (z.B. Datomic nicht initialisiert), sollen dies im Testnamen klar machen und erwartbare Logs nach Moeglichkeit im Test stummschalten.
- Tests nur als e2e benennen, wenn sie den echten End-to-End-Pfad mit realen Integrationsgrenzen ausueben; bei gemockten Abhaengigkeiten "process", "unit" oder "listener integration" verwenden.

## Nicht-Ziele
- Kein Wechsel des Framework-Stacks.
- Keine umfassende Architektur-Umstellung ohne expliziten Auftrag.
- Keine Einfuehrung schwergewichtiger neuer Abhaengigkeiten ohne klaren Nutzen.

## Betriebsnotizen
- Standard-Port ist 3000, optional ueber PORT.
- CI verwendet Java 25 via actions/setup-java; lokale neuere JDKs sind ok, CI bleibt aber auf 25 gepinnt.
- MQTT-Default-Broker (ohne TLS): tcp://localhost:1883
- MQTT-Secure-Listener (Schritt 6): ssl://localhost:8883
- MQTT-Default-Topic: /devices/#
- Device-Simulator: clojure -M:simulate single|loop|load
- Datomic-Local-Storage: .datomic/local
- Datomic-Default-System: open-sesame
- Datomic-Default-DB-Name: open-sesame
