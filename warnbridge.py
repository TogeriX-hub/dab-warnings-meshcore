"""
warnbridge.py – WarnBridge Hauptprogramm
asyncio Event-Loop. Verbindet NinaPoller → DedupCache → WarningsDB → MeshSender.
DAB-Listener kommt in Phase 3 dazu.
"""

import asyncio
import logging
import signal
import sys
from datetime import datetime, timezone, timedelta
from pathlib import Path

from typing import Optional

import yaml

from cap_normalizer import NormalizedWarning
from dedup import DedupCache
from warnings_db import WarningsDB
from nina_poller import NinaPoller
from mesh_sender import MeshSender
from bot_handler import BotHandler
from dab_listener import DabListener
from space_weather_poller import SpaceWeatherPoller
import ags_lookup
from version import get_version

logger = logging.getLogger(__name__)

# welle-cli Watchdog: wie oft pro Stunde darf neu gestartet werden
WELLE_RESTART_COOLDOWN_SECONDS = 120   # min. 2 Minuten zwischen Neustarts
BROADCAST_HASH_TTL = timedelta(hours=24)  # Broadcast-Dedup: 24h nach letzter Sichtung
WELLE_WATCHDOG_CHECK_INTERVAL = 5      # alle 5s prüfen ob Watchdog ausgelöst


def load_config(path: str = "config.yaml") -> dict:
    with open(path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


def setup_logging(level: str = "INFO"):
    logging.basicConfig(
        level=getattr(logging, level.upper(), logging.INFO),
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        datefmt="%H:%M:%S",
    )



def _entry_dab_has_text(entry: dict) -> bool:
    """dab_has_text aus einem DB-Eintrag lesen. Ältere Einträge (vor dem Feld)
    ohne dab_has_text: am Text erkennen – die generische Begründung ohne
    Journaline-Inhalt bedeutet „kein Text“."""
    if entry.get("source") != "dab":
        return True  # Feld ist nur für DAB+ relevant
    if "dab_has_text" in entry:
        return bool(entry.get("dab_has_text"))
    desc = (entry.get("description") or "").strip()
    return bool(desc) and not desc.startswith("Offizielle Katastrophenwarnung über DAB+ empfangen")


def _dict_to_warning(entry: dict) -> "NormalizedWarning":
    """Rekonstruiert eine NormalizedWarning aus einem DB-Dict."""
    from datetime import datetime, timezone
    def _dt(s):
        if not s: return None
        try: return datetime.fromisoformat(s)
        except: return None
    return NormalizedWarning(
        source=entry.get("source", ""),
        identifier=entry.get("identifier", ""),
        status=entry.get("status", "actual"),
        msg_type=entry.get("msg_type", "Alert"),
        severity=entry.get("severity", "Minor"),
        urgency=entry.get("urgency", "Expected"),
        headline=entry.get("headline", ""),
        description=entry.get("description", ""),
        instruction=entry.get("instruction", ""),
        area_desc=entry.get("area_desc", ""),
        ags_codes=entry.get("ags_codes", []),
        sent=_dt(entry.get("sent")) or datetime.now(timezone.utc),
        effective=_dt(entry.get("effective")),
        expires=_dt(entry.get("expires")),
        dwd_event_type=entry.get("dwd_event_type"),
        dwd_level=entry.get("dwd_level"),
        dab_has_text=_entry_dab_has_text(entry),
        content_hash=entry.get("content_hash", ""),
    )

class WarnBridge:
    def __init__(self, config: dict):
        self.cfg = config
        self.start_time = datetime.now(timezone.utc)

        # Module initialisieren
        dedup_cfg = config.get("dedup", {})
        self.dedup = DedupCache(
            ttl_hours=dedup_cfg.get("id_cache_ttl_hours", 24),
            use_content_hash=dedup_cfg.get("content_hash", True),
            max_per_hour=dedup_cfg.get("max_per_hour", 5),
        )

        db_cfg = config.get("warnings_db", {})
        self.db = WarningsDB(ttl_hours=db_cfg.get("ttl_hours", 48))

        self.mesh = MeshSender(config.get("meshcore", {}))
        self.nina = NinaPoller(config.get("nina", {}), on_warning=self.handle_warning)
        self.dab = DabListener(config.get("dab", {}), on_warning=self.handle_warning)
        self.sw_poller = SpaceWeatherPoller(config, on_warning=self.handle_warning)
        self.bot = BotHandler(self)

        # web_ui wird in Phase 4 hier eingebunden
        self.web_ui = None

        self._tasks: list[asyncio.Task] = []

        # Broadcasting-Schalter: wird aus config.yaml geladen (broadcasting.enabled).
        # Wird bei Config-Reload automatisch zurückgesetzt.
        self.broadcasting_enabled: bool = bool(
            self.cfg.get("broadcasting", {}).get("enabled", False)
        )
        # In-Memory Cache für Broadcast-Dedup (verhindert gleiche Warnung mehrfach senden)
        # Wird bei Config-Reload geleert damit neue Kreise frisch prüfen können
        # Hash → last time seen. Entries expire BROADCAST_HASH_TTL after the
        # last sighting, so a recurring event weeks later is sent again
        # (previously the set grew forever and blocked it until restart).
        self._broadcast_sent_hashes: dict[str, datetime] = {}

        # Zähler für tatsächlich gesendete Mesh-Nachrichten (letzte 60 Minuten)
        # Unabhängig von Dedup – wird nur bei erfolgreichem mesh.send_warning() befüllt
        self._mesh_sent_timestamps: list[datetime] = []

        # welle-cli Watchdog State
        self._welle_last_restart: Optional[datetime] = None
        self._welle_restart_count: int = 0

    async def handle_warning(self, w: NormalizedWarning):
        """
        Zentraler Handler für alle eingehenden Warnungen (NINA + DAB+).
        Dedup → DB speichern → Mesh senden.
        """
        logger.debug("Neue Warnung: [%s] %s", w.source, w.headline)

        # Test-Warnungen von DAB: ins Dashboard + DB, aber nur ins Mesh wenn forward_tests: true
        # NINA-Simulator-Tests (source != "dab") laufen normal durch
        is_test = w.status == "test"
        forward_tests = self.cfg.get("dab", {}).get("forward_tests", False)
        block_mesh = is_test and w.source == "dab" and not forward_tests

        # Dedup-Prüfung
        if self.dedup.is_duplicate(w.identifier, w.content_hash):
            logger.debug("Duplikat übersprungen: %s", w.identifier)
            self.db.touch(w.identifier)
            return

        # Broadcast-Filter: nur Auto-Alert wenn Kreis in broadcast_districts
        should_broadcast = self._should_broadcast(w) and not block_mesh

        # DAB+ ohne echten Text (Journaline): ASA DE überträgt den Warntext als
        # Radio-Audio. Solche Meldungen sind ein inhaltlicher Hinweis („Radio
        # einschalten“) – aber wiederkehrende ASA-Zyklen derselben Incident-ID
        # würden das Mesh überfluten. Deshalb: broadcast_textless steuert, ob
        # textlose Meldungen gesendet werden (Standard: ja – auch wenn das
        # Internet mal weg ist, bleibt DAB+ als letzte Warnstufe), und pro
        # Incident-ID gilt eine Langsperr (textless_block_hours, Standard
        # 30 Tage): nur einmal senden. Ein echtes neues Ereignis (neue IID)
        # kommt sofort durch.
        textless_dab = w.source == "dab" and not w.dab_has_text
        if should_broadcast and textless_dab:
            if not self.cfg.get("dab", {}).get("broadcast_textless", True):
                logger.info("📦 DAB+ ohne Text – Broadcast ausgeschaltet (nur DB/Dashboard): %s",
                            w.headline)
                should_broadcast = False
            elif self.dedup.is_long_blocked(w.identifier):
                logger.info("📦 DAB+ ohne Text – pro Incident-ID schon gesendet, Sperre aktiv: %s",
                            w.headline)
                should_broadcast = False

        # In DB speichern (immer, für /warnings [Ort] Abfragen)
        db_id = self.db.store(w, broadcast_sent=should_broadcast)

        # Als gesehen markieren
        self.dedup.mark_seen(w.identifier, w.content_hash)

        if should_broadcast:
            w_send = self._prepare_for_broadcast(w)

            # Broadcast-Dedup:
            # - DWD-Warnungen (haben dwd_level): Level-State pro Kreis+Event.
            #   Nur senden wenn Level sich geändert hat (rauf/runter) oder
            #   der State abgelaufen ist (DWD expires erreicht). Cancel geht
            #   immer durch. Das verhindert Mesh-Spam bei andauernden
            #   Gewittern, die DWD alle paar Minuten als neues CAP-Objekt
            #   pro Zelle nachsendet, ohne dass sich an der Lage real etwas
            #   ändert.
            # - Andere Quellen (mowas, dab, space_weather): wie bisher
            #   1x pro Kreis+Ereignis über den alten Hash-Mechanismus,
            #   da hier kein vergleichbares Level-Feld existiert.
            should_send = True
            b_hash = None
            if w.source == "dwd" and w.dwd_level is not None:
                state_key = f"{w_send.area_desc}|{w.dwd_event_type or ''}"
                is_cancel = (w.msg_type or "").lower() == "cancel"
                expires_iso = w.expires.isoformat() if w.expires else None
                should_send = self.dedup.check_broadcast_level(
                    state_key, w.dwd_level, is_cancel, expires_iso
                )
                if not should_send:
                    logger.debug("Broadcast-Level-Duplikat übersprungen: %s | Level %s",
                                 state_key, w.dwd_level)
            else:
                import hashlib as _hl
                broadcast_hash = f"{w.headline.lower()}|{w_send.area_desc}"
                if w.source == "dab" and w.dab_has_text:
                    # All DAB+ alerts share the same headline now, so two
                    # different texts in the same area would collide without this
                    broadcast_hash += "|" + _hl.md5((w.description or "").encode()).hexdigest()
                if is_test and w.identifier.startswith("test-"):
                    # Dashboard test button: every click is its own warning,
                    # otherwise only the first one per TTL window gets through.
                    # Only for dashboard tests – DAB test alerts (e.g. the 5C
                    # loop every 5 min) must stay deduped, or they would eat
                    # the hourly rate limit and block real warnings.
                    broadcast_hash += f"|{w.identifier}"
                b_hash = _hl.md5(broadcast_hash.encode()).hexdigest()
                if self.is_broadcast_duplicate(b_hash):
                    should_send = False
                    logger.info("Broadcast-Duplikat übersprungen: %s | %s",
                                w.headline, w_send.area_desc)

            if not should_send:
                pass
            elif self.dedup.is_rate_limited():
                logger.warning("Rate-Limit – Warnung nicht gesendet: %s", w.headline)
            else:
                logger.info("🚨 WARNUNG [%s] %s → Mesh | Gebiet: %s",
                            w.source.upper(), w.headline, w_send.area_desc)
                success = await self.mesh.send_warning(w_send)
                if success:
                    self.db.mark_broadcast_sent(db_id)
                    # Erst nach erfolgreichem Versand als gesendet merken –
                    # ein fehlgeschlagener Versand darf die Wiederholung nicht blockieren.
                    if b_hash:
                        self.mark_broadcast_seen(b_hash)
                    if textless_dab:
                        # Langsperr pro Incident-ID: textlose ASA-Meldung nur
                        # einmal senden (Dauer: dab.textless_block_hours)
                        self.dedup.mark_long_blocked(
                            w.identifier,
                            int(self.cfg.get("dab", {}).get("textless_block_hours", 720)),
                        )
                    self.dedup.mark_sent()  # Rate-Limit-Zähler: nur echte Sends
                    # Zähler für "gesendet 1h" – nur echte Mesh-Sends
                    now_ts = datetime.now(timezone.utc)
                    self._mesh_sent_timestamps.append(now_ts)
                    # Einträge älter als 60 Minuten rauswerfen
                    self._mesh_sent_timestamps = [
                        t for t in self._mesh_sent_timestamps
                        if (now_ts - t).total_seconds() < 3600
                    ]
                delay = 1 if self.mesh.simulator else 10
                await asyncio.sleep(delay)  # Rate-Limiting: 1s Simulator, 10s Mesh
        else:
            logger.info("📦 Warnung gespeichert (kein Broadcast) [%s] %s | Gebiet: %s",
                        w.source, w.headline, w.area_desc)

        # WebSocket-Broadcast ans Dashboard (neue Warnung in DB)
        if self.web_ui and hasattr(self.web_ui, 'broadcast_warning'):
            await self.web_ui.broadcast_warning(w, should_broadcast)

    def _should_broadcast(self, w: NormalizedWarning) -> bool:
        """
        Prüft ob die Warnung automatisch ins Mesh gesendet werden soll.
        Broadcasting muss im Dashboard aktiv sein (globaler Schalter).
        """
        if not self.broadcasting_enabled:
            return False
        return self._passes_broadcast_filters(w)

    def _passes_broadcast_filters(self, w: NormalizedWarning) -> bool:
        """Kreis- + Quell-Filter ohne Broadcasting-Flag-Check (für Nachsende-Logik)."""
        nina_cfg = self.cfg.get("nina", {})
        broadcast_districts = nina_cfg.get("broadcast_districts", [])
        sources_cfg = nina_cfg.get("sources", {})

        # Kreis-Check – nur für NINA (mowas/dwd/lhp)
        # DAB-Warnungen haben keinen AGS-Code, Geocode-Filter läuft bereits in dab_listener.py
        # Space-Weather-Warnungen sind global – kein Kreis-Check
        if w.source in ("dab", "space_weather"):
            return True

        if broadcast_districts:
            if w.ags_codes:
                # AGS-Codes vorhanden: prüfen ob ein betroffener Kreis in broadcast_districts
                kreis_ok = any(
                    ags.startswith(district[:5])
                    for ags in w.ags_codes
                    for district in broadcast_districts
                )
            else:
                # Keine AGS-Codes (Dashboard-Format): nicht senden
                # Lieber eine echte Warnung verpassen als falsch senden
                kreis_ok = False
            if not kreis_ok:
                return False

        # Quell-Filter
        if w.source == "dwd":
            return self._passes_dwd_filter(w, sources_cfg.get("dwd", {}))
        elif w.source == "mowas":
            return self._passes_mowas_filter(w, sources_cfg.get("mowas", {}))
        return True

    def _passes_dwd_filter(self, w: NormalizedWarning, src_cfg: dict) -> bool:
        """DWD: Event-Typ aktiviert + min_level erreicht."""
        events_cfg = src_cfg.get("events", {})
        event_type = w.dwd_event_type
        if not event_type:
            return False
        event_cfg = events_cfg.get(event_type, {})
        if not event_cfg.get("enabled", False):
            return False
        return (w.dwd_level or 1) >= event_cfg.get("min_level", 2)

    def _passes_mowas_filter(self, w: NormalizedWarning, src_cfg: dict) -> bool:
        """MoWaS: min_severity erreicht."""
        severity_order = ["Minor", "Moderate", "Severe", "Extreme"]
        min_sev = src_cfg.get("min_severity", "Severe")
        try:
            return severity_order.index(w.severity) >= severity_order.index(min_sev)
        except ValueError:
            return False
    def _bot_enabled(self) -> bool:
        """Bot-Befehle aus dem Mesh beantworten?
        Aus über config.yaml (meshcore.bot_enabled: false) oder ohne Neustart
        über eine Datei 'bot_off' im Programmordner (touch bot_off / rm bot_off).
        Sinnvoll z.B. wenn zwei WarnBridge-Instanzen im selben Kanal laufen."""
        if not self.cfg.get("meshcore", {}).get("bot_enabled", True):
            return False
        return not (Path(__file__).resolve().parent / "bot_off").exists()

    def is_broadcast_duplicate(self, b_hash: str) -> bool:
        """Prüft ob diese Warnung für diesen Kreis kürzlich gesendet wurde."""
        now = datetime.now(timezone.utc)
        # expired entries out
        self._broadcast_sent_hashes = {
            h: t for h, t in self._broadcast_sent_hashes.items()
            if now - t < BROADCAST_HASH_TTL
        }
        if b_hash in self._broadcast_sent_hashes:
            self._broadcast_sent_hashes[b_hash] = now  # still active → keep alive
            return True
        return False

    def mark_broadcast_seen(self, b_hash: str):
        """Markiert diese Warnung+Kreis-Kombination als gesendet."""
        self._broadcast_sent_hashes[b_hash] = datetime.now(timezone.utc)

    def _prepare_for_broadcast(self, w: NormalizedWarning) -> NormalizedWarning:
        """
        Bereitet eine Warnung für den Broadcast vor:
        - area_desc wird durch den konfigurierten Broadcast-Kreis ersetzt
          (nicht den zufälligen ersten betroffenen Kreis)
        """
        import copy
        import ags_lookup as _ags
        nina_cfg = self.cfg.get("nina", {})
        broadcast_districts = nina_cfg.get("broadcast_districts", [])
        if not broadcast_districts:
            return w

        # Welcher konfigurierte Kreis ist betroffen?
        matched_district = None
        for district in broadcast_districts:
            if w.ags_codes and any(ags.startswith(district[:5]) for ags in w.ags_codes):
                matched_district = district
                break

        if not matched_district:
            return w

        # Kreisnamen aus AGS-Lookup
        district_name = _ags.district_name(matched_district) or matched_district

        # Kopie mit angepasstem area_desc
        w2 = copy.copy(w)
        w2.area_desc = district_name
        return w2



    async def on_broadcasting_enabled(self):
        """
        Wird aufgerufen wenn Broadcasting eingeschaltet wird.
        Sendet Warnungen nach die in der DB gespeichert aber noch nicht gesendet
        wurden und die aktuellen Filter jetzt passieren würden.
        """
        logger.info("Broadcasting AN – prüfe DB auf ausstehende Warnungen...")
        try:
            pending = self.db.get_unsent(hours=48)
        except Exception as e:
            logger.error("DB-Abfrage fehlgeschlagen: %s", e)
            return

        if not pending:
            logger.info("Keine ausstehenden Warnungen.")
            return

        logger.info("%d ausstehende Warnungen – prüfe Filter...", len(pending))
        sent_count = 0

        for entry in pending:
            try:
                w = _dict_to_warning(entry)
            except Exception as e:
                logger.debug("Warnung nicht rekonstruierbar: %s", e)
                continue

            if not self._passes_broadcast_filters(w):
                continue

            # Wie in handle_warning: DAB+ ohne Text nur senden, wenn
            # broadcast_textless aktiv UND die Incident-ID nicht lang geblockt ist
            if w.source == "dab" and not w.dab_has_text:
                if not self.cfg.get("dab", {}).get("broadcast_textless", True):
                    logger.debug("Nachsenden übersprungen (DAB+ ohne Text, Broadcast aus): %s", w.headline)
                    continue
                if self.dedup.is_long_blocked(w.identifier):
                    logger.debug("Nachsenden übersprungen (DAB+ ohne Text, Incident-ID geblockt): %s", w.headline)
                    continue

            w_send = self._prepare_for_broadcast(w)

            # Gleiches Level-Dedup wie in handle_warning() – verhindert dass
            # beim Einschalten von Broadcasting ein Schwall veralteter
            # DWD-Updates (gleicher Level, längst überholt) rausgeht.
            if w.source == "dwd" and w.dwd_level is not None:
                state_key = f"{w_send.area_desc}|{w.dwd_event_type or ''}"
                is_cancel = (w.msg_type or "").lower() == "cancel"
                expires_iso = w.expires.isoformat() if w.expires else None
                if not self.dedup.check_broadcast_level(state_key, w.dwd_level, is_cancel, expires_iso):
                    logger.debug("Nachsenden übersprungen (Level-Duplikat): %s", state_key)
                    continue

            if self.dedup.is_rate_limited():
                logger.warning("Rate-Limit beim Nachsenden – abgebrochen nach %d Warnungen", sent_count)
                break

            logger.info("📤 Nachsenden [%s] %s → Gebiet: %s",
                        w.source.upper(), w.headline, w_send.area_desc)
            success = await self.mesh.send_warning(w_send)
            if success:
                self.db.mark_broadcast_sent(entry["db_id"])
                if w.source == "dab" and not w.dab_has_text:
                    # Same long block as in handle_warning(), otherwise the
                    # incident could go out a second time on the next ASA cycle
                    self.dedup.mark_long_blocked(
                        w.identifier,
                        int(self.cfg.get("dab", {}).get("textless_block_hours", 720)),
                    )
                self.dedup.mark_sent()
                now_ts = datetime.now(timezone.utc)
                self._mesh_sent_timestamps.append(now_ts)
                self._mesh_sent_timestamps = [
                    t for t in self._mesh_sent_timestamps
                    if (now_ts - t).total_seconds() < 3600
                ]
                sent_count += 1
                delay = 1 if self.mesh.simulator else 10
                await asyncio.sleep(delay)  # Rate-Limiting: 1s Simulator, 10s Mesh

        logger.info("Broadcasting-Start: %d Warnungen nachgesendet.", sent_count)

    async def _systemd_watchdog_loop(self):
        """
        Sendet alle 20s einen Heartbeat an systemd (WatchdogSec=60s im Service).
        Wenn WarnBridge einfriert und dieser Loop nicht mehr läuft,
        startet systemd den Prozess nach 60s automatisch neu.
        Funktioniert nur auf dem Pi (systemd) – auf dem Mac still ignoriert.
        """
        try:
            import sdnotify
            n = sdnotify.SystemdNotifier()
            n.notify("READY=1")
            logger.info("systemd watchdog aktiv")
        except ImportError:
            # sdnotify nicht installiert (Mac) – einfach via Umgebungsvariable prüfen
            import os
            if not os.environ.get("WATCHDOG_USEC"):
                logger.debug("systemd watchdog nicht aktiv (kein systemd)")
                return
            # Manueller notify ohne Library
            watchdog_socket = os.environ.get("NOTIFY_SOCKET")
            if not watchdog_socket:
                return
            import socket
            n = None
        
        while True:
            await asyncio.sleep(20)
            try:
                import sdnotify
                sdnotify.SystemdNotifier().notify("WATCHDOG=1")
            except Exception:
                # Fallback ohne sdnotify
                import os, socket
                notify_socket = os.environ.get("NOTIFY_SOCKET")
                if notify_socket:
                    with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as s:
                        s.connect(notify_socket)
                        s.sendall(b"WATCHDOG=1")

    async def start(self):
        logger.info("WarnBridge %s startet...", get_version())

        # AGS-Lookup laden (einmalig, cached lokal)
        await asyncio.get_event_loop().run_in_executor(None, ags_lookup.load)

        # MeshCore verbinden
        await self.mesh.connect()

        # Web-UI starten (wenn konfiguriert)
        if self.web_ui:
            self._tasks.append(asyncio.create_task(self.web_ui.run(), name="web_ui"))

        # NINA Poller starten
        self._tasks.append(asyncio.create_task(self.nina.run(), name="nina_poller"))

        # DAB-Listener starten
        self._tasks.append(asyncio.create_task(self.dab.run(), name="dab_listener"))

        # Space-Weather-Poller starten
        self._tasks.append(asyncio.create_task(self.sw_poller.run(), name="sw_poller"))

        # MeshCore Listen-Loop starten (Bot-Befehle empfangen)
        async def _mesh_send(text: str) -> bool:
            return await self.mesh.send_text(text, msg_type="reply")

        async def _mesh_command(cmd: str):
            if not self._bot_enabled():
                logger.info("MeshCore Befehl ignoriert (Bot aus): %s", cmd)
                return
            await self.bot.handle(cmd, _mesh_send)

        self.mesh.start_listen_loop(_mesh_command)

        # Täglicher Cleanup
        self._tasks.append(asyncio.create_task(self._cleanup_loop(), name="cleanup"))

        # Mesh Reconnect-Wächter
        self._tasks.append(asyncio.create_task(self._mesh_reconnect_loop(), name="mesh_reconnect"))

        # welle-cli Watchdog
        self._tasks.append(asyncio.create_task(self._welle_watchdog_loop(), name="welle_watchdog"))

        # systemd Watchdog Heartbeat
        self._tasks.append(asyncio.create_task(self._systemd_watchdog_loop(), name="systemd_watchdog"))

        logger.info("WarnBridge läuft. Simulator: %s, DAB+: %s",
                    self.cfg.get("meshcore", {}).get("simulator", True),
                    "an" if self.dab.enabled else "aus")

        try:
            await asyncio.gather(*self._tasks)
        except asyncio.CancelledError:
            logger.info("WarnBridge wird beendet...")

    async def stop(self):
        logger.info("WarnBridge stoppt...")
        for task in self._tasks:
            task.cancel()
        self.nina.stop()
        self.dab.stop()
        self.sw_poller.stop()

    async def _cleanup_loop(self):
        """Täglich expired entries löschen."""
        while True:
            await asyncio.sleep(3600 * 6)
            try:
                self.dedup.cleanup_expired()
                self.db.cleanup_expired()
            except Exception as e:
                logger.error("Cleanup Fehler: %s", e)

    async def _mesh_reconnect_loop(self):
        """Alle 30s reconnecten wenn Mesh getrennt und nicht im Simulator-Modus."""
        while True:
            await asyncio.sleep(30)
            try:
                if not self.mesh.simulator and not self.mesh._connected:
                    logger.info("MeshCore getrennt – versuche Reconnect...")
                    await self.mesh.connect()
            except Exception as e:
                logger.error("Mesh Reconnect Fehler: %s", e)

    async def _welle_watchdog_loop(self):
        """
        Überwacht den DAB-Listener auf eingefrorenes welle-cli.
        Reagiert auf watchdog_triggered (gesetzt bei Timeouts UND Connection-Fehlern).
        Nutzt web_ui.restart_welle() damit PID-Tracking und Binary-Suche korrekt laufen.
        Aktiv sobald web_ui verfügbar ist – kein extra config-Flag nötig.
        """
        # Kurz warten bis web_ui vollständig gestartet ist
        await asyncio.sleep(10)

        logger.info("welle-cli Watchdog aktiv (Cooldown: %ds, Check-Intervall: %ds)",
                    WELLE_RESTART_COOLDOWN_SECONDS, WELLE_WATCHDOG_CHECK_INTERVAL)

        while True:
            await asyncio.sleep(WELLE_WATCHDOG_CHECK_INTERVAL)

            # Nur aktiv wenn web_ui verfügbar (hat die Start/Stop-Logik)
            if not self.web_ui:
                continue

            # DAB+ switched off (no SDR stick) → never (re)start welle-cli
            if not self.dab.enabled:
                if self.dab.watchdog_triggered:
                    self.dab.reset_watchdog()
                continue

            if not self.dab.watchdog_triggered:
                continue

            # Nicht neu starten wenn User manuell gestoppt hat
            if self.web_ui and getattr(self.web_ui, '_welle_manually_stopped', False):
                logger.debug("welle-cli Watchdog: manuell gestoppt – kein Neustart")
                self.dab.reset_watchdog()
                continue

            # Cooldown prüfen – verhindert Restart-Schleife
            now = datetime.now(timezone.utc)
            if self._welle_last_restart:
                elapsed = (now - self._welle_last_restart).total_seconds()
                if elapsed < WELLE_RESTART_COOLDOWN_SECONDS:
                    remaining = int(WELLE_RESTART_COOLDOWN_SECONDS - elapsed)
                    logger.debug("welle-cli Watchdog: Cooldown aktiv, noch %ds", remaining)
                    continue

            # Neustart durchführen
            self._welle_restart_count += 1
            self._welle_last_restart = now
            logger.warning(
                "welle-cli Watchdog: %d Fehler/Timeouts – Neustart #%d...",
                self.dab._error_count, self._welle_restart_count
            )

            success = await self.web_ui.restart_welle()

            if success:
                # DAB-Listener erst zurücksetzen wenn welle-cli hochgefahren ist
                await asyncio.sleep(5)
                self.dab.reset_watchdog()
                logger.info("welle-cli Watchdog: Neustart #%d erfolgreich, DAB-Listener zurückgesetzt",
                            self._welle_restart_count)
            else:
                # Neustart fehlgeschlagen – trotzdem Watchdog zurücksetzen damit
                # der nächste Versuch nach Cooldown stattfinden kann
                self.dab.reset_watchdog()
                logger.error("welle-cli Watchdog: Neustart #%d fehlgeschlagen",
                             self._welle_restart_count)

    def status(self) -> dict:
        uptime_seconds = int((datetime.now(timezone.utc) - self.start_time).total_seconds())
        # Einträge älter als 60 Minuten aus dem Zähler entfernen
        now_ts = datetime.now(timezone.utc)
        self._mesh_sent_timestamps = [
            t for t in self._mesh_sent_timestamps
            if (now_ts - t).total_seconds() < 3600
        ]
        return {
            "version": get_version(),
            "uptime_seconds": uptime_seconds,
            "uptime_human": _format_uptime(uptime_seconds),
            "mesh_sent_1h": len(self._mesh_sent_timestamps),
            "nina": self.nina.status(),
            "mesh": self.mesh.status(),
            "dedup": self.dedup.stats(),
            "db": self.db.stats(),
            "dab": self.dab.status(),
            "space_weather": self.sw_poller.status(),
            "welle_watchdog": {
                "restart_count": self._welle_restart_count,
                "last_restart": self._welle_last_restart.isoformat() if self._welle_last_restart else None,
            },
        }


def _format_uptime(seconds: int) -> str:
    h = seconds // 3600
    m = (seconds % 3600) // 60
    s = seconds % 60
    if h > 0:
        return f"{h}h {m}m"
    elif m > 0:
        return f"{m}m {s}s"
    return f"{s}s"


async def main():
    setup_logging("INFO")

    config_path = "config.yaml"
    example_path = "config.example.yaml"
    if not Path(config_path).exists():
        # config.yaml is not part of the repo, so updates never touch it.
        # On the very first start it is created from the template.
        if Path(example_path).exists():
            import shutil
            shutil.copyfile(example_path, config_path)
            logger.info("config.yaml aus config.example.yaml angelegt")
        else:
            logger.error("config.yaml nicht gefunden (und keine config.example.yaml)!")
            sys.exit(1)

    config = load_config(config_path)
    app = WarnBridge(config)

    # Web-UI einbinden (Phase 4)
    try:
        from web_ui import WebUI
        app.web_ui = WebUI(app, config)
        app.mesh.set_ws_broadcast(app.web_ui.ws_broadcast)
        logger.info("WebUI geladen (Port 8080)")
    except ImportError:
        logger.info("web_ui.py nicht gefunden – ohne Dashboard")

    # Graceful shutdown
    loop = asyncio.get_running_loop()

    def _shutdown():
        logger.info("Signal empfangen, beende...")
        asyncio.create_task(app.stop())

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, _shutdown)
        except NotImplementedError:
            pass  # Windows

    await app.start()


if __name__ == "__main__":
    asyncio.run(main())
