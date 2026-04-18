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

### Linter ausführen

```bash
clojure -M:lint
```

[clj-kondo](https://github.com/clj-kondo/clj-kondo) analysiert alle Quelldateien unter `src/`. Warnungen und Fehler werden direkt im Terminal ausgegeben.

## API-Endpunkte

| Methode | Pfad          | Beschreibung                     |
|---------|---------------|----------------------------------|
| GET     | `/api/health` | Gibt `{"status": "ok"}` zurück   |
| POST    | `/api/echo`   | Spiegelt den JSON-Request-Body   |

Anfragen und Antworten werden automatisch als JSON serialisiert (via Muuntaja).

## Projektstruktur

```
open-sesame/
├── deps.edn                  # Abhängigkeiten & Aliases
├── dev/
│   └── user.clj              # REPL-Helpers
├── src/open_sesame/
│   ├── core.clj              # Einstiegspunkt & Server-Lifecycle
│   ├── router.clj            # reitit-Routing
│   └── handler.clj           # Request-Handler
└── .github/
    ├── dependabot.yml        # Automatische Dependency-Updates
    └── workflows/
        └── ci.yml            # CI: Lint bei Push/PR
```

## CI / Abhängigkeiten

Bei jedem Push und Pull-Request auf `main` führt GitHub Actions automatisch den Linter aus.

Dependabot öffnet wöchentlich Pull-Requests für veraltete Maven- und GitHub-Actions-Abhängigkeiten.
