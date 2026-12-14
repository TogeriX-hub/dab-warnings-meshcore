# Konfiguration – config.yaml

Alle Einstellungen werden in `config.yaml` im Repo-Root gespeichert. Die Datei gehört nicht zum Repo: WarnBridge legt sie beim ersten Start aus `config.example.yaml` an, Updates lassen sie unverändert. Änderungen können im Dashboard (Konfiguration-Tab) vorgenommen werden und werden sofort ohne Neustart übernommen.

---

## meshcore

```yaml
meshcore:
  host: 192.168.4.2       # IP des Heltec im Pi-Hotspot-Netz
  port: 5000              # TCP-Port (meshcomod: 5000, Standard-MeshCore: 4403)
  simulator: false        # true = Simulator-Modus (Mac-Entwicklung)
  channel_idx: 0          # MeshCore-Kanal (0–7)
  scope: 'de-bw-str'      # * = Flood (ganzes Mesh), #Name = regionaler Scope
  bot_enabled: true       # Bot-Befehle (/status, /help …) im Kanal beantworten
  test_label: ''          # eigenes Kennzeichen für TEST-Warnungen im /details-Kopf; leer = Severity
```

**Simulator-Modus** (`simulator: true`): Alle Nachrichten erscheinen im Dashboard statt ins Mesh gesendet zu werden. Für Mac-Entwicklung ohne Heltec.

**test_label**: Optionaler Name statt der Severity im `/details`-Kopf von TEST-Warnungen, z.B. `ka-mesh.de`. Leer (Standard) = die Severity wird wie gehabt angezeigt.

**Scope**: Mit MeshCore-Firmware ab v1.10.0 kann ein regionaler Scope gesetzt werden. `*` flutet das gesamte Mesh.

**channel_idx vs. scope**: `channel_idx` ist der Kanal-Slot im Companion-Node (Name + Schlüssel sind dort hinterlegt). `scope` ist die Region für das Flood-Routing – kein Kanal.

**Bot-Befehle** (`/details [n]`, `/warnings [Ort]`, `/status`, `/swdetails`, `/help`):
- werden nur aus Kanalnachrichten im Slot `channel_idx` angenommen, nicht per Direktnachricht
- der Befehl muss am Anfang der Nachricht stehen (`/status` oder `Name: /status`)
- Antworten gehen öffentlich in denselben Kanal, max. 120 Zeichen pro Nachricht, 10 s Abstand bei mehrteiligen Antworten
- abschalten: `bot_enabled: false` (Dashboard → Konfiguration → Bot-Befehle) oder ohne Neustart per Datei `touch bot_off` im Programmordner (`rm bot_off` schaltet wieder ein). Empfohlen, wenn zwei WarnBridge-Instanzen im selben Kanal laufen – sonst können sich die Bots gegenseitig auslösen.
- Voraussetzung: meshcore-Library mit `start_auto_message_fetching()`; beim Verbinden steht im Log `MeshCore: Auto-Message-Fetching aktiv`.

---

## dab

```yaml
dab:
  enabled: true                          # false = DAB+ aus (kein SDR-Stick), nur NINA
  service_label: ''                      # optionaler Zusatz im Headline, z.B. 'ASA DE' für den Bundesmux 5C
  broadcast_textless: true               # ASA-Meldungen ohne Text senden? true = nur 1× pro Incident-ID; false = nie
  textless_block_hours: 720              # Langsperr pro Incident-ID bei textlosen Meldungen (720 h = 30 Tage)
  gain: ''                               # RTL-SDR-Verstärkung (dB) für welle-cli; leer = Automatik
  welle_cli_url: http://localhost:7979   # HTTP-API von welle-cli
  channel: 9D                            # Aktiver DAB+-Kanal (Label, wird per API gesetzt)
  welle_cli_path: ''                     # Leer = auto-detect, oder absoluter Pfad
  asa_geocode: 1257-1533-2371            # Standort-Code für regionale ASA-Filterung
  forward_tests: false                   # [TEST]-Meldungen ins Mesh senden?
  journaline_keywords:                   # Keywords für Warnerkennung im Journaline-Text
    - katastrophenwarnung
    - hochwasserwarnung
    - evakuierung
    - unwetterwarnung
    - sturmwarnung
    - notfallwarnung
    - zivilschutz
    - alarm
```

**enabled**: Mit `false` läuft WarnBridge ohne DAB+-Empfang, also nur mit NINA und Weltraumwetter. welle-cli wird nicht gestartet, der welle-cli-Watchdog bleibt ruhig und im Log stapeln sich keine Verbindungsfehler. Praktisch, wenn der RTL-SDR-Stick (noch) nicht steckt. Umschalten geht auch live im Dashboard unter Konfiguration → DAB+ → „DAB+ verwenden“, ohne Neustart. Fehlt der Eintrag, ist DAB+ an.

**ASA Geocode**: Standort-Code nach ETSI TS 104 089 Annex F. Ermittelbar über [asa.radio](https://www.asa.radio). Leer lassen = kein Geocode-Filter (alle ASA-Alerts werden verarbeitet).

Auf Kanal 5C (DLF) läuft dauerhaft ein Testbetrieb mit dem Paris-Code `1253-3513-3668` – mit korrektem Geocode wird dieser ignoriert.

**forward_tests**: Bei `false` werden Meldungen mit `status=test` nicht ins Mesh gesendet (aber gespeichert). Für den Bundesweiten Warntag ggf. auf `true` setzen.

**service_label**: Optional. Zusatz im Headline der DAB+-Warnung, z.B. `ASA DE` – der Warn-Service auf dem ersten Bundesmux (Kanal 5C, Ensemble „DR Deutschland“). Mit `service_label: "ASA DE"` erscheint `[!] DAB+ | Katastrophenwarnung (ASA DE)`. Leer (Standard) = kein Zusatz – welches Label passt, hängt vom Ensemble bzw. Deployment ab und soll nicht vermutet werden.

**broadcast_textless** + **textless_block_hours**: ASA-Meldungen **ohne** Text (Journaline) werden standardmäßig gesendet (`true`) – auch wenn das Internet einmal weg ist, bleibt DAB+ als letzte Warnstufe, und der Hinweis „Katastrophenwarnung, Radio einschalten“ hat auch ohne Text Wert. Wiederkehrende ASA-Zyklen **derselben Incident-ID** dürfen das Mesh aber nicht überfluten (auf dem Bundesmux 5C gab es in der Einführungsphase genau das): pro Incident-ID wird eine textlose Meldung deshalb nur **einmal** gesendet, danach für `textless_block_hours` (Standard 720 h = 30 Tage) unterdrückt. Ein echtes neues Ereignis (neue Incident-ID) kommt sofort durch. `false` schaltet textlose Meldungen komplett ab – sie bleiben dann nur in Dashboard, `/warnings` und `/details` erhalten.

**gain**: Verstärkung in dB für den RTL-SDR-Dongle; wird als `-g`-Argument an welle-cli übergeben (erster Start, Dashboard-Neustart und Watchdog-Neustart). Leer (Standard) = Automatik. Hilfreich, wenn der Pegel schwankt, z.B. bei DX-Empfang weit entfernter Sender.

**Warnungen mit Text als Teile**: DAB+-Warnungen, die einen echten Text (Journaline) enthalten, werden als höchstens **4 nummerierte Nachrichten** gesendet: `[1/N]` mit dem Warnkopf, danach `[2/N]` … `[N/N]` mit dem Originaltext (jede Nachricht ≤ 120 Zeichen, 10 s Pause zwischen den Teilen). Längerer Text wird im letzten Teil mit „…“ markiert gekürzt – der vollständige Text bleibt in der Datenbank (`/details`). Der Warnkopf enthält kein Gebiet: Die ASA-Region-/Cluster-Codes sind für Empfänger kryptisch; technische Details (Ensemble, Region, Incident-ID) stehen im Log und im Dashboard. Welche Alerts überhaupt verarbeitet werden, steuert der optionale Geocode-Filter (`asa_geocode`).

---

## nina

```yaml
nina:
  poll_interval_minutes: 15

  region_state: '08'         # Bundesland (08 = Baden-Württemberg)

  broadcast_districts:       # Nur diese Kreise lösen automatischen Mesh-Alert aus
    - '08115'                # Böblingen (Sindelfingen)
    - '08111'                # Stuttgart

  sources:
    mowas:
      enabled: true
      min_severity: Severe   # Extreme oder Severe

    dwd:
      enabled: true
      events:
        gewitter:
          enabled: true
          min_level: 2       # 1=Vorabinfo, 2=Stark, 3=Sehr stark, 4=Extrem
        sturm_orkan:
          enabled: true
          min_level: 2
        starkregen:
          enabled: true
          min_level: 2
        hochwasser:
          enabled: true
          min_level: 1
        schnee_schneesturm:
          enabled: true
          min_level: 2
        glaette_frost:
          enabled: false
          min_level: 3
        hitze:
          enabled: false
          min_level: 2
        nebel:
          enabled: false
          min_level: 3

    lhp:
      enabled: false         # Hochwasserpegel (länderübergreifendes Portal)
```

**region_state**: Bestimmt welches Bundesland vollständig in die SQLite-DB gespeichert wird. Alle Kreise des Bundeslandes sind per `/warnings <Ort>` abrufbar.

**broadcast_districts**: Nur Warnungen die diese AGS-Schlüssel betreffen lösen automatisch einen Mesh-Alert aus. Andere Kreise werden nur gespeichert.

AGS-Schlüssel (5-stellig): Die ersten zwei Stellen sind der Bundesland-Code (08 = BW), die restlichen drei der Kreis.

---

## dedup

```yaml
dedup:
  id_cache_ttl_hours: 24    # Wie lange eine Meldungs-ID als bekannt gilt
  content_hash: true        # Gleicher Inhalt, andere ID = trotzdem ignorieren
  max_per_hour: 5           # Max. Mesh-Nachrichten pro Stunde (Sicherheitsanker)
```

---

## warnings_db

```yaml
warnings_db:
  ttl_hours: 48    # Warnungen werden 48h in SQLite aufbewahrt
```

---

## broadcasting

```yaml
broadcasting:
  enabled: true    # Broadcasting-Status (wird automatisch gespeichert)
```

Dieser Wert wird automatisch gesetzt wenn der Broadcasting-Schalter im Dashboard umgelegt wird. Beim nächsten Start von WarnBridge wird der gespeicherte Status wiederhergestellt.

---

## terminal

```yaml
terminal:
  enabled: false       # Terminal im Dashboard
  allowed_hosts: []    # zusätzliche Hostnamen, z.B. ['warnbridge.fritz.box']
```

Ein Terminal auf dem WarnBridge-Rechner direkt im Dashboard, für Wartung und Fehlersuche. Öffnen mit **Shift+T** im Dashboard (nicht, während der Cursor in einem Eingabefeld steht).

**Einschalten geht nur hier in der `config.yaml`**, nicht über das Dashboard. Danach WarnBridge neu starten (`sudo systemctl restart warnbridge`).

Das Dashboard hat keinen Login. Wer es im Netz erreicht, bekommt mit eingeschaltetem Terminal eine Shell als der Benutzer, unter dem WarnBridge läuft, inklusive dessen `sudo`-Rechten. Schalte es nur ein, wenn du allen Geräten in deinem Netz vertraust, oder greif nur über Tailscale zu. Zwei Schutzmaßnahmen sind immer aktiv:

- Nur die Dashboard-Seite selbst darf das Terminal öffnen. Eine fremde Webseite in deinem Browser kann sich nicht damit verbinden.
- Das Dashboard muss über eine IP-Adresse, `localhost`, einen `.local`-Namen, einen Tailscale-Namen (`.ts.net`) oder einen Namen aus `allowed_hosts` aufgerufen werden. Das verhindert Angriffe, bei denen eine fremde Domain auf die IP des Pi umgebogen wird.

**Sitzungen bleiben erhalten**, wenn `tmux` installiert ist (`sudo apt install tmux`, auf neuen Installationen schon dabei). Dann läuft die Shell in einer tmux-Sitzung `warnbridge`: Tab schließen oder neu laden beendet nichts, beim nächsten Öffnen bist du wieder drin. Auf dem Pi läuft die Sitzung zusätzlich außerhalb des WarnBridge-Dienstes und übersteht auch dessen Neustart. Darum kannst du `./update.sh` direkt hier starten: Die Verbindung bricht beim Neustart kurz ab, nach „Neu verbinden“ siehst du die restliche Ausgabe. `exit` beendet die Sitzung. Per SSH kommst du in dieselbe Sitzung mit `tmux -L warnbridge attach`.

Ohne tmux ist es eine einfache Shell, die mit dem Tab endet.
