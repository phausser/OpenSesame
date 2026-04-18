# Copilot Instructions

## Projektkontext
Dieses Repository ist ein Clojure-Backend auf Basis von Ring, reitit und Muuntaja.
Die Anwendung startet einen HTTP-Server und parallel einen MQTT-Listener.
Hauptnamespace: open-sesame.core.
API-Routen liegen unter /api.

## Technologie-Stack
- Clojure 1.12
- ring-core, ring-jetty-adapter
- metosin/reitit-ring
- metosin/muuntaja
- taoensso/timbre (Logging)
- cheshire (JSON)
- Eclipse Paho MQTT Client
- Datomic Peer (lokale Persistenz)

## Wichtige Befehle
- REPL: clojure -M:dev:nrepl
- App starten: clojure -M:run
- App mit Port: PORT=8080 clojure -M:run
- Lint: clojure -M:lint
- E2E-Test: clojure -M:test

## Code-Konventionen
- Bestehende Namespace-Struktur beibehalten (open-sesame.*).
- Funktionen klein und fokussiert halten.
- Keine unnoetigen Refactorings ausserhalb des eigentlichen Tasks.
- Oeffentliche Handler bleiben in open-sesame.handler.
- Routing-Aenderungen in open-sesame.router vornehmen.
- Server-Lifecycle bleibt in open-sesame.core.
- MQTT-spezifische Logik bleibt in open-sesame.mqtt.
- Datomic-spezifische Logik bleibt in open-sesame.db.
- Kebab-case fuer Funktionsnamen, konsistente Clojure-Formatierung.

## API-Regeln
- Neue Endpunkte unter /api in router ergaenzen.
- Handler sollen Ring-Responses mit status und body liefern.
- JSON-Parsing/Encoding ueber Muuntaja-Middleware laufen lassen.
- Bei API-Aenderungen README-Endpunkttabelle aktualisieren.

## MQTT-Regeln
- Unterstuetzte Umgebungsvariablen:
  MQTT_BROKER_URI, MQTT_TOPIC, MQTT_USERNAME, MQTT_PASSWORD, MQTT_QOS, MQTT_IGNORE_RETAINED.
- Keine Secrets im Klartext loggen.
- Ungueltige Payloads robust behandeln und als Warnung loggen.
- QoS-Werte auf 0..2 begrenzen.

## Datomic-Regeln
- Lokale Datomic-Konfiguration ueber DATOMIC_STORAGE_DIR, DATOMIC_SYSTEM, DATOMIC_DB_NAME.
- Schema liegt in resources/datomic/schema.edn und wird beim Start transacted.
- MQTT-Nachrichten werden robust persistiert; Persistenzfehler duerfen den Listener nicht abstuerzen lassen.
- Bei neuen persistierten Feldern immer Schema und README gemeinsam aktualisieren.

## Qualitaet und Sicherheit
- Vor Abschluss mindestens Lint sauber halten.
- Fehlerfaelle (ungueltiger Input, fehlende Daten, externe Verbindungsprobleme) explizit beruecksichtigen.
- Logging hilfreich, aber ohne sensible Daten.
- Aenderungen klein halten und auf Regressionen achten.

## Dependency-Aenderungen
- Dependencies nur ueber deps.edn aendern.
- Versionen bewusst und minimal anpassen.
- Bei Dependency-Updates auf Kompatibilitaet mit bestehendem Start- und Lint-Workflow achten.
