# AGENTS

## Zweck
Dieses Dokument beschreibt Arbeitsregeln fuer menschliche und KI-Agenten in diesem Repository.

## Projektueberblick
- HTTP-Server mit Ring/Jetty
- Routing mit reitit
- JSON via Muuntaja
- MQTT-Listener mit Paho
- Logging mit Timbre
- Lokale Datomic-Persistenz fuer MQTT-Nachrichten

## Quellstruktur
- src/open_sesame/core.clj: Start, Stop, Main, Server-Lifecycle
- src/open_sesame/router.clj: API-Routen und Middleware
- src/open_sesame/handler.clj: Request-Handler
- src/open_sesame/mqtt.clj: MQTT-Verbindung, Subscription, Payload-Verarbeitung
- src/open_sesame/db.clj: Datomic-Initialisierung, Schema-Transact, Persistenz
- dev/user.clj: REPL-Helfer
- resources/datomic/schema.edn: Datomic-Schema

## Arbeitsprinzipien
- Aenderungen auf den angefragten Scope begrenzen.
- Bestehendes Verhalten nicht unbeabsichtigt aendern.
- Konsistent mit vorhandenen Patterns arbeiten.
- Keine unnoetigen Dateiverschiebungen oder grossflaechigen Umbenennungen.
- Keine sensiblen Daten in Code, Logs oder Doku aufnehmen.

## Implementierungsrichtlinien
- Neue API-Features:
  Route in router ergaenzen, Handler in handler implementieren, README aktualisieren.
- MQTT-Features:
  Robust gegenueber ungueltigen Payloads und Broker-Unterbrechungen.
- Datomic-Features:
  Schema-Aenderungen explizit in resources/datomic/schema.edn pflegen und in README dokumentieren.
- Konfiguration:
  Bevorzugt ueber Umgebungsvariablen statt hardcodierter Werte.
- Fehlerbehandlung:
  Klare Logmeldungen und stabile Fallbacks verwenden.

## Validierung vor Abschluss
- clojure -M:lint ausfuehren
- Startpfad kurz pruefen (clojure -M:run)
- Bei API-Aenderungen Endpunkte manuell testen
- Bei Persistenz-Aenderungen Datomic-Start und Schema-Transact pruefen
- Dokumentation bei Verhaltensaenderungen anpassen

## Nicht-Ziele
- Kein Wechsel des Framework-Stacks.
- Keine umfassende Architektur-Umstellung ohne expliziten Auftrag.
- Keine Einfuehrung schwergewichtiger neuer Abhaengigkeiten ohne klaren Nutzen.

## Betriebsnotizen
- Standard-Port ist 3000, optional ueber PORT.
- MQTT-Default-Broker: tcp://localhost:1883
- MQTT-Default-Topic: /devices/#
- Datomic-Local-Storage: .datomic/local
- Datomic-Default-System: open-sesame
- Datomic-Default-DB-Name: open-sesame
