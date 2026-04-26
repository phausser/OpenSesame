# Programm Milestones

## Aktueller Stand (April 2026)
- Schritt 1 erreicht: NFC-Topic-Vertrag aktiv (devices/{device-id}/events/nfc) inkl. Payload-Validierung fuer tag_id und timestamp.
- Schritt 2 erreicht: Access-Whitelist in Datomic aktiv (access.rule/*) inkl. is-authorized? und create-access-rule!.
- Schritt 3 erreicht: Decision Engine aktiv (allow|deny + reason) fuer valide NFC-Events.
- Schritt 4 erreicht: Door-Command-Publish auf devices/{device-id}/commands/door bei allow inkl. Retry/Fallback.
- Schritt 5 erreicht: Persistentes Audit-Log in Datomic aktiv inkl. /api/audit.
- Schritt 6 erreicht: MQTT Security Baseline mit TLS, deaktiviertem Anonymous-Zugriff und ACLs pro Device.
- Schritt 7 erreicht: HMAC-SHA256-Validierung fuer valide NFC-Events.
- Schritt 8 erreicht: Clojure-Device-Simulator fuer Single-, Loop- und Load-Modus.
- Schritt 9 erreicht: Docker-Compose-Stack fuer Mosquitto, Backend und persistentes Datomic-Volume mit automatischer lokaler Dev-Security-Initialisierung.
- Teststatus: Suite gruen, Coverage 100% Forms und 100% Lines.
- Naechster Fokus fuer MVP: Schritt 10 Abschluss-MVP-Checkliste gegen dieses Zielbild.

## MVP (Minimum Viable Product)
- Das System muss laufen und sicher sein
- Funktionale Anforderungen:
  - NFC-Scan → MQTT-Event devices/{device-id}/events/nfc mit tag_id und Timestamp
  - Backend prüft: Ist dieser Chip für diese Tür berechtigt? (einfache Whitelist pro Tür Device)
  - Bei Freigabe: MQTT-Befehl devices/{device-id}/commands/door mit action: open
  - Jedes Event wird unveränderlich geloggt
- Sicherheitsanforderungen:
  - MQTT mit TLS 1.3
  - Pro-Device-Broker-ACLs (jedes Device darf nur eigene Topics nutzen)
  - Backend validiert jede eingehende Nachricht (Signature oder HMAC optional)
  - Vollständiges Audit-Log (wer/wann/welcher Chip/welche Tür/Ergebnis)
- Technische / Operative Anforderungen:
  - Clojure-Backend mit machine_head + core.async
  - Einfache DB (Datomic oder PostgreSQL)
  - 10 simulierte Devices (Clojure-Simulator)
  - Mosquitto/EMQX lokal oder auf einem Server
  - Keine manuelle Konfiguration notwendig

## MSP (Minimum Shippable/Sellable Product)
- Produktionsreif und auslieferbar
- Funktionale Anforderungen:
  - Zentrale Verwaltung von Chips, Türen und Berechtigungen (CRUD)
  - Zeitlich begrenzte Berechtigungen (gültig von–bis)
  - Gruppen von Chips/Türen (z. B. „Mitarbeiter EG“, „Reinigung“)
  - Heartbeat der Devices (online/offline-Erkennung)
  - Einfaches Admin-Interface (Reitit + einfaches HTML/HTMX oder externe Tool)
- Sicherheitsanforderungen:
  - Starke Client-Authentifizierung (Username/Password + Client-Zertifikate oder Token)
  - Rate-Limiting auf Broker- und Backend-Ebene
  - Unveränderliche Transaktions-History (Datomic empfohlen)
  - Keine lokalen Whitelists auf Devices ohne Backend-Sync
  - Regelmäßige Security-Updates und Logging von Fehlversuchen
- Technische / Operative Anforderungen:
  - Integrant/Component für Lifecycle
  - Automatischer Reconnect der Devices
  - Docker-Compose für Broker + Backend + DB
  - Monitoring (Prometheus + einfache Alerts bei Ausfall)
  - Backup-Strategie für DB
