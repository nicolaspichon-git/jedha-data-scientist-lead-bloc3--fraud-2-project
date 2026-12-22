"""The reads behind the dashboard of B3-S6. NOTHING HERE IMPORTS STREAMLIT.

Block: B3.
Lot: B3-R1.
Competency: B32-C4.
Covers: B32-EE3-02, B32-EC4-03, B32-EC4-06.

THE DASHBOARD DECIDES NOTHING. Every decision it shows was taken elsewhere and
persisted (B3-P5): the alert by the scoring, the notification by B3-N5, the report by
B3-S4. So almost every function here is a delegation to the definition another
process already uses -- report.alerts() for the alerts of a day, so the page
shows by construction the alerts the document of the same day lists;
report.window_for() for the day; report.check_document() for the digest;
notify.window() and notify.budget() for the capacity; s4_absence.sql for the
missing mornings. A dashboard that recomputed any of them would be a second
answer to a question that already has one (P12).

WHY PURE FUNCTIONS. Streamlit cannot be installed where this is developed (no
access to the package index). Everything a page needs is therefore here, tested
by pytest, and the pages only display it. Their first real run is in the
container.

WHO IT RUNS AS. connect() refuses to serve under any role but fd_dashboard, and
under any superuser: the one container open to a browser must not quietly run
with the owner's credentials because somebody reused the wrong anchor in
docker-compose.yml.
"""
from __future__ import annotations

import datetime as dt
import zoneinfo
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

from fraud import checks, db, health, notify, report

ROLE = "fd_dashboard"
REPORTS_SQL = "dashboard/reports.sql"
ABSENCE_SQL = "checks/s4_absence.sql"
RUNS_SQL = "dashboard/recent_runs.sql"
RUNS_LISTED = 30
REJECTS_SQL = "dashboard/rejects_of_day.sql"
REJECTS_TOTAL_SQL = "dashboard/rejects_total_of_day.sql"
STREAM_RATE_SQL = "dashboard/stream_rate_of_day.sql"
REPORTS_LISTED = 90

# WHAT THE ALERTS PAGE SHOWS, and nothing else. A whitelist and not a
# blacklist, for the reason fraud/health.py gives: a field added to a query
# tomorrow must be DECIDED onto the page, not leak onto it. client_key is
# absent on purpose -- a pseudonym, but the analyst has no use for it, and what
# is not displayed is not copied (B32-EC4-06).
FRAUD_FIELDS = ("txn_ts", "amt", "merchant", "category", "score", "threshold",
                "model_version", "raised_at", "notified", "notified_at",
                "channel", "attempts", "last_error", "f_tx_count",
                "f_avg_amount", "times_usual", "expected_loss", "txn_id")


class WrongIdentity(RuntimeError):
    """The dashboard is connected as somebody it must not be."""


# --- the connection -----------------------------------------------------------

def assert_identity(conn) -> str:
    """Refuse to serve unless the session is fd_dashboard and not a superuser.

    Checked on the SESSION and not on the configuration: what matters is who
    PostgreSQL thinks we are, whatever the environment claimed.
    """
    with conn.cursor() as cur:
        cur.execute("SELECT current_user::text, r.rolsuper "
                    "  FROM pg_roles r WHERE r.rolname = current_user")
        user, superuser = cur.fetchone()
    if superuser:
        raise WrongIdentity(
            "le tableau de bord est connecte en SUPER-UTILISATEUR (%s). Le "
            "service doit recevoir les identifiants de fd_dashboard, jamais "
            "ceux du proprietaire : verifier qu'il n'herite pas de "
            "x-airflow-common dans docker-compose.yml." % user)
    if user != ROLE:
        raise WrongIdentity(
            "le tableau de bord est connecte en %s et non en %s : il ne sert "
            "rien sous un autre role." % (user, ROLE))
    return user


@contextmanager
def connect(settings):
    """A connection as fd_dashboard, verified before anything is read.

    No SET ROLE: the service logs in as fd_dashboard directly (B3-S6/B3-R0), so the
    role argument of db.connect() is None and nothing can be RESET.
    """
    with db.connect(None, settings) as conn:
        assert_identity(conn)
        yield conn


# --- the day ------------------------------------------------------------------

def today(settings, now: dt.datetime | None = None) -> dt.date:
    """Today, in the zone the reports count days in (report.timezone).

    Not the server's date: a page that counted in UTC would not find the same
    alerts as the document of the same day.
    """
    zone = zoneinfo.ZoneInfo(settings.report_timezone)
    local = (now or dt.datetime.now(dt.timezone.utc)).astimezone(zone)
    # The day IN PROGRESS, as the reports count days: in demo mode a day runs
    # from noon to noon, so at 09:00 the current one is still yesterday's.
    begins = report.day_start(settings)
    shift = dt.timedelta(hours=begins.hour, minutes=begins.minute)
    return (local.replace(tzinfo=None) - shift).date()


# THE LONGEST PERIOD A PAGE ACCEPTS. The quarantine is purged at 90 days, so a
# longer period of rejections would be silently incomplete; and the alerts of a
# season are a query, not a page.
MAX_PERIOD_DAYS = 92


def period_of(chosen, fallback: dt.date) -> tuple[dt.date, dt.date]:
    """(first, last) from what a date-range widget returns.

    Streamlit's range picker returns ONE date while the second click is still
    awaited, two once it is made, and the reader may click them in either
    order. Nothing selected falls back to `fallback`.
    """
    if chosen is None:
        return fallback, fallback
    if isinstance(chosen, dt.date):
        return chosen, chosen
    days = [d for d in chosen if d is not None]
    if not days:
        return fallback, fallback
    return min(days), max(days)


def bounded(first: dt.date, last: dt.date) -> tuple[dt.date, dt.date, bool]:
    """Clip a period to MAX_PERIOD_DAYS, keeping its END. Says if it did."""
    if (last - first).days + 1 > MAX_PERIOD_DAYS:
        return last - dt.timedelta(days=MAX_PERIOD_DAYS - 1), last, True
    return first, last, False

def _formatted_day_bounds(settings, begins=None):
    bounds = report.day_bounds(settings, begins)
    return f" ({bounds})" if bounds else ""

def period_label(first: dt.date, last: dt.date, settings=None) -> str:
    """Return a string describing the period first..last, with the following format: 
        - first == last -> "le 2026-11-23"
            - settings -> "le 2026-11-23 (de 12:00 à 12:00)"
        - first != last -> "du 2026-11-23 au 2026-11-23"
            - settings -> "du 2026-11-23 au 2026-11-23 (de 12:00 à 12:00)"
    """
    bounds = _formatted_day_bounds(settings)
    if first == last:
        return "le %s%s" % (report._day(first), bounds)
    return "du %s au %s%s" % (report._day(first), report._day(last), bounds)


# --- the morning report (B3-R2) --------------------------------------------------

def reports(conn, limit: int = REPORTS_LISTED) -> list[dict]:
    """The reports on record, most recent first, with their counts."""
    return report._rows(conn, REPORTS_SQL, {"limit": limit})


def missing_mornings(conn) -> list[dict]:
    """The mornings with no report -- B3-S4's own definition, not a second one.

    A wrong report is seen; an absent one is not (B32-EC4-03).
    """
    return report._rows(conn, ABSENCE_SQL, {})


@dataclass(frozen=True)
class Morning:
    """One report row, and its document as judged on this container's disk."""
    row: dict
    check: report.DocumentCheck
    relocated: bool

    @property
    def day(self) -> dt.date:
        return self.row["report_date"]


def morning(settings, row: dict) -> Morning:
    """The document of one report row, and whether it is the one recorded.

    The path is report.path_for()'s -- the rule that chose where to write --
    and NOT fd_reports.path, which is a path of the Airflow container.
    `relocated` says the two differ: the containers do not mount reports/ at
    the same place, which is the defect that has already cost this project 28
    observations and a whole dataset.
    """
    here = report.path_for(settings, row["report_date"])
    # From the bucket if this container lacks it (B32-L5K); a no-op without a
    # remote root, which is the PC, where reports/ is mounted read-only.
    from fraud import storage
    storage.store(settings, storage.REPORTS).fetch(here)
    check = report.check_document(here, row["content_digest"])
    # The row records a path relative to report.root since B32-L5K: resolved
    # against this container's root, it is where the document should be.
    recorded = storage.store(settings, storage.REPORTS).resolve(row["path"])
    return Morning(row=row, check=check,
                   relocated=Path(recorded) != Path(here))


# --- the alerts (B3-R3) ----------------------------------------------------------

def frauds_of_span(conn, settings, first: dt.date, last: dt.date) -> list[dict]:
    """The alerts of calendar days first..last, projected onto FRAUD_FIELDS.

    report.alerts() over report.span_for(): the report's own query, over the
    days the report would cover one by one. Ordered as the report orders them,
    by expected loss.
    """
    rows = report.alerts(conn, report.span_for(settings, first, last))
    return [{name: row.get(name) for name in FRAUD_FIELDS} for row in rows]


def frauds_of_day(conn, settings, day: dt.date) -> list[dict]:
    """The alerts of one calendar day: the document of that day lists them."""
    return frauds_of_span(conn, settings, day, day)


def capacity(conn, settings) -> dict:
    """The notification capacity, as B3-N5 counts it: a ROLLING 24 hours.

    Not the calendar day of the page, and the page must say so: B3-N5 enforces
    the capacity over a rolling window so that 60 alerts at 23:50 and 60 more
    at 00:10 cannot both go out. Read with notify's own functions.
    """
    state = notify.window(conn)
    limit = settings.alert_capacity_per_day
    remaining = notify.budget(conn, limit)
    return {"capacity": limit,
            "notified_24h": state["notified_24h"],
            "pending": state["pending"],
            "pending_failed": state["pending_failed"],
            "remaining": remaining,
            "reached": remaining == 0}


def summary_of(alerts: list[dict]) -> dict:
    """Three numbers for the head of the page, from the rows it shows."""
    notified = sum(1 for a in alerts if a["notified"])
    return {"alerts": len(alerts), "notified": notified,
            "not_notified": len(alerts) - notified}


# --- the morning report, as a page shows it (B3-R2) ------------------------------
#
# WHAT THE PAGE DISPLAYS IS DECIDED HERE, and in this order, so that pytest can
# hold it: the page itself only maps each notice to a Streamlit call. Notices
# come FIRST and the document LAST -- a warning under a long document is a
# warning nobody reads.
#
# The figures are read from the fd_reports row, never from the document's
# prose: a decision of B3-S4, so that a reworded sentence cannot change
# a number. Numbers and dates are written by the report's own formatters, so
# the page and the document agree to the character.

ERROR, WARNING, SUCCESS, INFO = "error", "warning", "success", "info"


@dataclass(frozen=True)
class Notice:
    level: str
    text: str


def _zoned(settings, value: dt.datetime) -> dt.datetime:
    """An instant on the clock of the declared zone (report.timezone)."""
    return value.astimezone(zoneinfo.ZoneInfo(settings.report_timezone))


def _clipped_notice(first: dt.date, last: dt.date, why: str = "") -> Notice:
    """Said by every page whose period bounded() had to shorten."""
    return Notice(INFO, "Période ramenée à %d jours, du %s au %s%s." % (
        MAX_PERIOD_DAYS, report._day(first), report._day(last), why))


def _local(settings, value: dt.datetime | None) -> str:
    """An instant in the declared zone. PostgreSQL hands timestamps back in the
    SESSION's zone, which is UTC in the postgres image: shown as such, the
    production time of a 06:00 report would read 05:00."""
    if value is None:
        return "n/a"
    return report._instant(_zoned(settings, value))


def _short(digest: str | None) -> str:
    return digest[:12] if digest else "--"


def morning_view(conn, settings, day: dt.date | None = None) -> dict:
    """Everything the morning page shows, for one day, in display order.

    `day` defaults to the most recent report on record; a day with no report is
    not invented -- the most recent one is shown instead and the selector says
    which.
    """
    rows = reports(conn)
    missing = [r["journee_sans_rapport"] for r in missing_mornings(conn)]
    notices: list[Notice] = []

    # ABSENCES FIRST, before any date is chosen: they concern the whole series,
    # and a reader who looks only at today's report would never learn that
    # Saturday's was never produced (B32-EC4-03).
    if missing:
        notices.append(Notice(WARNING, "%d %s sans rapport : %s." % (
            len(missing), report._plural(len(missing), "matin"),
            ", ".join(report._day(d) for d in missing))))

    if not rows:
        notices.append(Notice(INFO,
            "Aucun rapport n'a encore été produit. Il est écrit chaque jour "
            "par dag_daily, à l'heure déclarée (%s) : le DAG est-il activé ?"
            % getattr(settings, "report_schedule", "report.schedule")))
        return {"dates": [], "selected": None, "notices": notices,
                "figures": [], "document": None, "title": None}

    bounds = _formatted_day_bounds(settings)
    if bounds:
        notices.append(Notice(INFO,
            "Mode %s : rapport produit à %s sur la dernière journée%s"
            % (getattr(settings, "report_mode", "demo"),
               getattr(settings, "report_schedule", "?"),
               bounds)))
    by_day = {r["report_date"]: r for r in rows}
    selected = day if day in by_day else rows[0]["report_date"]
    m = morning(settings, by_day[selected])

    # THE DIGEST, before the document it judges.
    if m.check.verdict == report.ABSENT:
        notices.append(Notice(ERROR,
            "Le document du %s est enregistré mais introuvable sur ce disque "
            "(%s). Les chiffres ci-dessous viennent de fd_reports ; le texte "
            "n'est pas affichable." % (report._day(selected), m.check.path)))
    elif m.check.verdict == report.DIFFERENTE:
        notices.append(Notice(ERROR,
            "Ce document NE CORRESPOND PAS à son empreinte enregistrée : il a "
            "été modifié après sa production. Empreinte enregistrée %s…, "
            "empreinte du fichier %s…. Le texte affiché plus bas est celui du "
            "fichier, pas celui qui a été produit."
            % (_short(m.check.expected), _short(m.check.actual))))
    else:
        notices.append(Notice(SUCCESS,
            "Document conforme à son empreinte enregistrée (sha256 %s…)."
            % _short(m.check.expected)))

    if m.relocated:
        notices.append(Notice(WARNING,
            "Le document a été enregistré à %s et ce tableau de bord le lit à "
            "%s : les deux conteneurs ne montent pas reports/ au même endroit."
            % (m.row["path"], m.check.path)))

    r = m.row
    figures = [
        ("Paiements", report._count(r["n_payments"])),
        ("Alertes", report._count(r["n_alerts"])),
        ("Verdicts échus", report._count(r["n_verdicts"])),
        ("En attente de verdict", report._count(r["n_pending"])),
        ("Modèle", f"v{r['model_version']}" if r["model_version"] else "--"),
        ("Seuil", report._ratio(r["threshold"]) if r["threshold"] is not None else "--"),
        ("Connaissance au", _local(settings, r["knowledge_date"])),
        ("Produit le", _local(settings, r["produced_at"])),
    ]
    return {"dates": [r["report_date"] for r in rows], "selected": selected,
            "notices": notices, "figures": figures,
            "document": m.check.text,
            "title": "Rapport du %s%s" % (
                report._day(selected),
                # The row's own start: a report keeps the day it covered.
                _formatted_day_bounds(settings, by_day[selected].get("day_start")))}


# --- the alerts of a day, as a page shows them (B3-R3) ---------------------------
#
# Same division as the morning page: what is shown, and in what order, is
# decided here. Two clocks meet on this page and must not be confused: the DAY
# shown is a calendar day in the declared zone, like the report's; the
# CAPACITY is B3-N5's rolling 24 hours. A capacity reached is a DECISION of the
# notifier -- alerts still raised, notification withheld -- and the page must
# say so, or it reads as an outage.

# The columns of the table, in order, with the French header the analyst reads.
# Each one is a field of FRAUD_FIELDS: nothing reaches the table that the
# whitelist did not let through.
FRAUD_COLUMNS = (
    ("txn_ts", "Date et heure"),
    ("amt", "Montant"),
    ("merchant", "Commerçant"),
    ("category", "Catégorie"),
    ("score", "Score"),
    ("threshold", "Seuil"),
    ("times_usual", "× habituel"),
    ("expected_loss", "Perte attendue"),
    ("notified_at", "Notifiée le"),
    ("channel", "Canal"),
    ("attempts", "Tentatives"),
    ("last_error", "Dernière erreur"),
    ("model_version", "Modèle"),
    ("txn_id", "Transaction"),
)


def _hour(settings, value: dt.datetime | None) -> str:
    """Date AND time: over a period, an hour alone does not say which day."""
    if value is None:
        return "n/a"
    return _zoned(settings, value).strftime("%Y-%m-%d %H:%M:%S")


def _cell(settings, name: str, value) -> str:
    """One cell, written as the report writes the same quantity."""
    if name == "txn_ts":
        return _hour(settings, value)
    if name in ("amt", "expected_loss"):
        return report._amount(value)
    if name in ("score", "threshold"):
        return report._ratio(value)
    if name == "times_usual":
        return "n/a" if value is None else str(value).replace(".", ",")
    if name == "notified_at":
        # "non" and not "n/a": a notification that has not happened is a state
        # of the alert, not a missing measurement.
        return "non" if value is None else _hour(settings, value)
    if name == "attempts":
        return report._count(value)
    return "" if value is None else str(value)


def frauds_view(conn, settings, first: dt.date | None = None,
                last: dt.date | None = None,
                now: dt.datetime | None = None) -> dict:
    """Everything the alerts page shows, for calendar days first..last.

    Both default to today in the declared zone. The rows are the report's own,
    through frauds_of_span(): the page lists what the documents of those days
    list, in the same order -- by expected loss.
    """
    first = first or today(settings, now)
    last = last or first
    first, last, clipped = bounded(first, last)
    rows = frauds_of_span(conn, settings, first, last)
    head = summary_of(rows)
    cap = capacity(conn, settings)
    period = period_label(first, last, settings)
    notices: list[Notice] = []

    if clipped:
        notices.append(_clipped_notice(first, last))
    # FAILURES FIRST: an alert that could not be sent is the one thing on this
    # page somebody must act on.
    if cap["pending_failed"]:
        notices.append(Notice(ERROR,
            "%d %s en échec d'envoi, toutes journées confondues : le canal a "
            "refusé, la notification sera retentée au prochain passage. "
            "Certaines peuvent être hors de la période affichée ; voir la "
            "colonne « Dernière erreur »."
            % (cap["pending_failed"],
               report._plural(cap["pending_failed"], "alerte"))))
    if cap["reached"]:
        notices.append(Notice(WARNING,
            "Plafond de notification atteint : %s sur les dernières 24 heures "
            "glissantes, pour une capacité de %s. Les alertes suivantes sont "
            "levées mais leur notification est retenue (B3-N5) : c'est une "
            "décision, pas une panne. Un réentraînement qui sur-alerte se "
            "voit ici."
            % (report._count(cap["notified_24h"]), report._count(cap["capacity"]))))
    if not rows:
        notices.append(Notice(INFO, "Aucune alerte levée %s." % period))

    figures = [
        ("Alertes de la période", report._count(head["alerts"])),
        ("Notifiées", report._count(head["notified"])),
        ("Non notifiées", report._count(head["not_notified"])),
        ("Notifiées sur 24 h glissantes",
         "%s / %s" % (report._count(cap["notified_24h"]),
                      report._count(cap["capacity"]))),
    ]
    table = [{label: _cell(settings, name, row.get(name))
              for name, label in FRAUD_COLUMNS} for row in rows]
    return {"first": first, "last": last, "notices": notices,
            "figures": figures, "table": table,
            "capacity_note": (
                "Canal déclaré : « %s » (governance.yml, notifications.channel). "
                "La colonne « Canal » porte celui qu'a enregistré l'envoi : "
                "vide, la notification n'est pas encore partie. La capacité se "
                "compte sur 24 heures glissantes, comme le notifieur, et non "
                "sur la période affichée. %s alerte(s) en attente de "
                "notification, toutes journées confondues."
                % (settings.alert_channel, report._count(cap["pending"]))),
            "title": "Alertes %s" % period}


# --- the state of the chain, as a page shows it (B3-R6) --------------------------
#
# THE CONTROLS ARE B3-N9's, NOT A SECOND SET. health.check() is what dag_watch
# runs every five minutes (B32-L3): the same facts, the same four
# judgements, the same declared limits, compared with the same recorded state.
# It reads and raises nothing -- a red control is its normal output -- so the
# page can call it as often as it is opened. What the page shows is therefore
# what the control task would say at that instant (P9: an absence is watched
# as closely as an error).

CONTROL_LABELS = {"freshness": "Freshness check",
                  "empty_run": "Empty run",
                  "rejection_rate": "Rejection rate",
                  "volume_invariant": "Volume invariant",
                  "backlog": "Backlog",                   # B32-L4B
                  "disk": "Disk usage",                   # B32-L3
                  # Not one of the four controls: the producer's own signals,
                  # sent by the poll (health.notify_stream, B32-L1B).
                  "stream": "Producer stream"}


def _limit(settings, control: str) -> str:
    """The DECLARED limit of a control, as governance.yml states it."""
    if control == "freshness":
        return "%d min sans réussite" % settings.ops_freshness_minutes
    if control == "empty_run":
        return "%s des exécutions" % report._share(settings.ops_max_empty_share, 0)
    if control == "rejection_rate":
        return "%s des lignes lues" % report._share(settings.ops_max_rejection_share, 0)
    if control == "backlog":
        return "%d min d'attente" % settings.ops_max_waiting_minutes
    if control == "disk":
        return "%s occupés" % report._share(settings.ops_max_disk_share, 0)
    return "0 lot"


def _since(seconds) -> str:
    if seconds is None:
        return "aucune réussite enregistrée"
    minutes = int(seconds // 60)
    if minutes < 1:
        return "il y a moins d'une minute"
    if minutes < 60:
        return "il y a %d min" % minutes
    return "il y a %d h %02d min" % (minutes // 60, minutes % 60)


def recent_runs(conn, limit: int = RUNS_LISTED) -> list[dict]:
    return report._rows(conn, RUNS_SQL, {"dag_id": health.WATCHED_DAG,
                                         "limit": limit})


def _state_label(state: str) -> str:
    return "ALERTE" if state == health.ALERT else "ok"


def _control_row(settings, name: str, state: str, finding: str, limit: str,
                 kept: dict | None) -> dict:
    """One line of the controls table; `kept` is the recorded state, or None."""
    return {"Contrôle": CONTROL_LABELS[name],
            "État": _state_label(state),
            "Constat": finding,
            "Seuil déclaré": limit,
            "Dernier état notifié": kept["state"] if kept else "jamais",
            "Depuis": _local(settings, kept["since"]) if kept else "--"}


def _stream_row(settings, kept: dict | None) -> dict:
    """The producer's signal, below the controls and not one of them (B32-L3).

    dag_ingest's poll sees it and records it (health.notify_stream); nothing
    measures it now, so the row shows the LAST RECORDED state. No record means
    the producer never signalled anything: that is the normal case, said as
    such rather than left out.
    """
    return _control_row(
        settings, health.STREAM,
        kept["state"] if kept else health.OK,
        kept["detail"] if kept else "aucun signal reçu du producteur",
        "signal du producteur (422, 410)", kept)


def operations_view(conn, settings) -> dict:
    """Everything the operations page shows, in display order."""
    checked = health.check(conn, settings, health.WATCHED_DAG)
    recorded = {row["control"]: row for row in health.stored_rows(conn)}
    facts = checked["facts"]
    window = checked["window_minutes"]
    notices: list[Notice] = []

    red = [c for c in checked["controls"] if c["state"] == health.ALERT]
    for control in red:
        notices.append(Notice(ERROR, "%s : %s." % (
            CONTROL_LABELS[control["control"]], control["detail"])))
    if checked["transitions"]:
        names = ", ".join(CONTROL_LABELS[t["control"]].lower()
                          for t in checked["transitions"])
        notices.append(Notice(WARNING,
            "Changement d'état pas encore notifié (%s) : la prochaine exécution "
            "de %s l'enverra au canal d'exploitation. Si ce message persiste, "
            "le DAG ne tourne plus." % (names, "dag_watch")))
    if not red:
        notices.append(Notice(SUCCESS,
            "Les contrôles sont positifs sur les %d dernières minutes."
            % window))

    controls = [_control_row(settings, c["control"], c["state"], c["detail"],
                             _limit(settings, c["control"]),
                             recorded.get(c["control"]))
                for c in checked["controls"]]
    controls.append(_stream_row(settings, recorded.get(health.STREAM)))

    figures = [
        ("Dernière réussite", _since(facts.get("seconds_since_success"))),
        ("Exécutions terminées", report._count(facts["runs_ended"])),
        ("En échec", report._count(facts["runs_failed"])),
        ("Vides", report._count(facts["runs_empty"])),
        ("Lignes lues", report._count(facts["lines_read"])),
        ("Lignes rejetées", report._count(facts["lines_rejected"])),
    ]

    runs = [{"Début": _local(settings, r["started_at"]),
             "Durée (s)": "--" if r["seconds"] is None
                          else "%.0f" % float(r["seconds"]),
             "État": r["state"],
             "Lues": report._count(r["n_read"]),
             "Valides": report._count(r["n_valid"]),
             "Rejetées": report._count(r["n_rejected"]),
             "Exécution": r["run_id"]}
            for r in recent_runs(conn)]

    return {"notices": notices, "figures": figures, "controls": controls,
            "runs": runs,
            "note": ("Fenêtre glissante de %d minutes, à l'horloge du serveur "
                     "PostgreSQL. Ce sont les contrôles que dag_watch "
                     "exécute sur %s : même définition, mêmes "
                     "seuils, lus dans governance.yml." % (window,
                                                         health.WATCHED_DAG))}


# --- the chain's speed (B32-L3) ---------------------------------------------------
#
# How long the journalled DAGs take, and how long after a payment the chain
# knows of it. Two sliding windows, on the server's clock like the controls: a
# week for the durations, so the daily and weekly DAGs have runs to show, and
# a day for the stream, which is what an operator compares with this morning.

DURATIONS_SQL = "dashboard/run_durations.sql"
LATENCY_SQL = "dashboard/stream_latency.sql"
DURATION_WINDOW_HOURS = 7 * 24
LATENCY_WINDOW_HOURS = 24

# The stages of the end-to-end latency, in the order a payment goes through
# them: (label, prefix of the query's columns).
LATENCY_STAGES = (("Paiement → stockée", "stored"),
                  ("Paiement → scorée", "scored"),
                  ("Paiement → alerte levée", "raised"),
                  ("Paiement → alerte notifiée", "notified"))


def _seconds(value) -> str:
    """A duration as an operator reads it: seconds, then minutes, then hours."""
    if value is None:
        return "n/a"
    value = float(value)
    if value < 10:
        return "%.1f s" % value
    if value < 120:
        return "%.0f s" % value
    if value < 3600:
        return "%d min %02d s" % (value // 60, value % 60)
    return "%d h %02d min" % (value // 3600, (value % 3600) // 60)


def chain_view(conn, settings) -> dict:
    """The chain's speed: durations per DAG, throughput, end-to-end latency.

    Lot: B32-L3.
    Competency: B32-C4.
    Covers: B32-EC3-05.
    """
    durations = [{"DAG": r["dag_id"],
                  "Exécutions": report._count(r["runs"]),
                  "En échec": report._count(r["failed"]),
                  "Médiane": _seconds(r["median_s"]),
                  "p95": _seconds(r["p95_s"]),
                  "Dernière": _seconds(r["last_s"]),
                  "Terminée le": (_local(settings, r["last_ended_at"])
                                  if r["last_ended_at"] else "--")}
                 for r in report._rows(conn, DURATIONS_SQL,
                                       {"hours": DURATION_WINDOW_HOURS})]
    flow = report._rows(conn, LATENCY_SQL, {"hours": LATENCY_WINDOW_HOURS})[0]
    payments = int(flow["payments"] or 0)
    throughput = [
        ("Paiements (24 h)", report._count(payments)),
        ("Par heure, en moyenne",
         report._count(round(payments / LATENCY_WINDOW_HOURS))),
        ("Heure la plus chargée", report._count(flow["peak_hour"])),
    ]
    latency = [{"Étape": label,
                "Transactions": report._count(flow[prefix]),
                "Médiane": _seconds(flow[prefix + "_median_s"]),
                "p95": _seconds(flow[prefix + "_p95_s"])}
               for label, prefix in LATENCY_STAGES]
    return {"durations": durations, "throughput": throughput,
            "latency": latency,
            "note": ("Durées : exécutions réussies des DAG qui tiennent le journal (`fd_pipeline_runs`), "
                     "sur %d jours ; `dag_train`, `dag_ingest_verdicts` et `dag_watch` n'y écrivent pas, "
                     "leurs durées sont dans *Airflow*. Une exécution relancée compte "
                     "du premier démarrage à la dernière fin : la médiane et le "
                     "p95 n'en sont presque pas touchés, un maximum le serait. "
                     "Latence : transactions du flux "
                     "payées dans les %d dernières heures, de l'heure du "
                     "paiement à chaque étape, à l'horloge du serveur. Au-delà "
                     "de la capacité déclarée (%d alertes par jour), une "
                     "alerte est levée mais retenue : sa notification mesure "
                     "alors la capacité, pas la chaîne."
                     % (DURATION_WINDOW_HOURS // 24, LATENCY_WINDOW_HOURS,
                        settings.alert_capacity_per_day))}


# --- the chain's history, hour by hour (B32-L3, 22 December 2026) ------------------
#
# The tables above say how the chain does today; these charts say how it did --
# an incident, its repair, an optimisation. Nothing is stored for them: every
# point is read from the instants the pipeline already keeps.

STREAM_HISTORY_SQL = "dashboard/stream_history.sql"
RUN_HISTORY_SQL = "dashboard/run_history.sql"

# (label, hours); None: since the stream's first instant (realtime.start_since).
HISTORY_PERIODS = (("24 heures", 24), ("7 jours", 7 * 24),
                   ("Depuis le début du flux", None))
HISTORY_DEFAULT = 1

# B32-EC1-02, decided on 22 December 2026 (D1, 1.1.3): 95 % of the alerts
# notified within two minutes of the payment.
LATENCY_TARGET_S = 120
# dag_ingest's dagrun_timeout; a test ties the two.
INGEST_LIMIT_S = 120

# Vega's own labels would read "3,600": the axis speaks as _seconds() does.
_DURATION_AXIS = {
    "values": [1, 5, 10, 30, 60, 120, 600, 3600, 21600, 86400],
    "labelExpr": "datum.value < 60 ? datum.value + ' s' : datum.value < 3600 "
                 "? datum.value / 60 + ' min' : datum.value / 3600 + ' h'"}


_HOUR_TOOLTIP = {"field": "Heure", "type": "temporal", "format": "%d/%m/%Y %Hh"}


def _history_x(settings) -> dict:
    return {"field": "Heure", "type": "temporal",
            "title": "Heure (%s)" % settings.report_timezone,
            "axis": {"format": "%d/%m %Hh", "labelAngle": 0,
                     "labelOverlap": True}}


def _duration_chart(settings, rows: list[dict], series, title: str,
                    target_s: float | None = None) -> dict:
    """A line per series, on a LOGARITHMIC axis: an outage counts in hours and a
    normal minute in seconds, and a linear axis would flatten the second.

    A null is kept, so an hour without a value breaks the line.
    """
    values = [{"Heure": row["Heure"], "Mesure": label,
               "Secondes": None if row[key] is None or float(row[key]) <= 0
               else round(float(row[key]), 1),
               "Durée": _seconds(row[key])}
              for row in rows for label, key in series]
    lines = {"data": {"values": values},
             "mark": {"type": "line", "point": {"size": 12}},
             "encoding": {
                 "x": _history_x(settings),
                 "y": {"field": "Secondes", "type": "quantitative",
                       "title": title, "scale": {"type": "log"},
                       "axis": _DURATION_AXIS},
                 "color": {"field": "Mesure", "type": "nominal", "title": None,
                           "sort": [label for label, _ in series],
                           "legend": {"orient": "top"}},
                 "tooltip": [_HOUR_TOOLTIP,
                             {"field": "Mesure", "type": "nominal"},
                             {"field": "Durée", "type": "nominal"}]}}
    layers = [lines]
    if target_s is not None:
        layers.append({"data": {"values": [{"Secondes": target_s}]},
                       "mark": {"type": "rule", "strokeDash": [6, 4],
                                "color": "#888888"},
                       "encoding": {"y": {"field": "Secondes",
                                          "type": "quantitative"}}})
    return {"height": 260, "layer": layers}


def _volume_chart(settings, rows: list[dict]) -> dict:
    return {"height": 200,
            "data": {"values": [{"Heure": row["Heure"],
                                 "Paiements": int(row["payments"])}
                                for row in rows]},
            "mark": {"type": "area", "interpolate": "step-after",
                     "opacity": 0.6},
            "encoding": {
                "x": _history_x(settings),
                "y": {"field": "Paiements", "type": "quantitative",
                      "title": "Paiements par heure"},
                "tooltip": [_HOUR_TOOLTIP,
                            {"field": "Paiements", "type": "quantitative"}]}}


def history_view(conn, settings, period: str,
                 now: dt.datetime | None = None) -> dict:
    """The history charts of the operations page, for one of HISTORY_PERIODS.

    Returns [(title, Vega-Lite spec)] and the note below them. The specs are
    built here, where pytest can hold them; the page only draws.

    Lot: B32-L3.
    Competency: B32-C4.
    Covers: B32-EC3-05.
    """
    hours = dict(HISTORY_PERIODS)[period]
    now = now or dt.datetime.now(dt.timezone.utc)
    start = settings.stream_start
    if hours is not None:
        start = max(start, now - dt.timedelta(hours=hours))

    def local(row: dict) -> dict:
        # WALL-CLOCK TIME IN THE DECLARED ZONE, without an offset: Vega would
        # otherwise convert to the zone of the reader's browser.
        return {**row, "Heure": _zoned(settings, row["hour"]).strftime(
            "%Y-%m-%dT%H:%M:%S")}

    stream = [local(r) for r in report._rows(conn, STREAM_HISTORY_SQL,
                                             {"start": start})]
    runs = [local(r) for r in report._rows(
        conn, RUN_HISTORY_SQL, {"start": start, "dag_id": health.WATCHED_DAG,
                                "limit_s": INGEST_LIMIT_S})]
    set_aside = sum(int(r["set_aside"]) for r in runs)
    charts = []
    if stream:
        charts = [
            ("Volume des paiements", _volume_chart(settings, stream)),
            ("Latences à reception du paiement", _duration_chart(
                settings, stream,
                (("Stockée, médiane", "stored_median_s"),
                 ("Stockée, p95", "stored_p95_s"),
                 ("Alerte notifiée, médiane", "notified_median_s")),
                "Délai (échelle logarithmique)", LATENCY_TARGET_S)),
            ("Durée d'exécution de `%s`" % health.WATCHED_DAG, _duration_chart(
                settings, runs, (("Médiane", "median_s"), ("p95", "p95_s")),
                "Durée (échelle logarithmique)"))]
    return {"charts": charts,
            "note": ("Heures entières, l'heure en cours exclue."
                     "Trait pointillé : objectif de latence (95 %% des alertes "
                     "notifiées en moins de %d minutes), à comparer au p95 "
                     "du tableau ci-dessus. %s exécution(s) de plus de %d minutes "
                     "écartée(s) des durées (relancées après coup, elles ne "
                     "mesurent pas une exécution)."
                     % (LATENCY_TARGET_S // 60, report._count(set_aside),
                        INGEST_LIMIT_S // 60))}


# --- the operations channel, as a page shows it (B3-R9) --------------------------
#
# What the channel was TOLD, from fd_ops_notifications -- one row per message
# sent, written by notify_ops after the send. Not what the controls say now:
# that is the Exploitation page, and the two can differ for one run, between a
# transition seen and its message sent.

OPS_SQL = "dashboard/ops_notifications.sql"


def _lasted(seconds) -> str:
    """The length of an incident, in the largest units that say it."""
    if seconds is None:
        return "--"
    minutes = int(float(seconds) // 60)
    if minutes < 1:
        return "moins d'une minute"
    if minutes < 60:
        return "%d min" % minutes
    hours = minutes // 60
    if hours < 24:
        return "%d h %02d min" % (hours, minutes % 60)
    return "%d j %d h" % (hours // 24, hours % 24)


def ops_view(conn, settings, first: dt.date | None = None,
             last: dt.date | None = None,
             now: dt.datetime | None = None) -> dict:
    """Everything the operations-channel page shows, for days first..last."""
    first = first or today(settings, now)
    last = last or first
    first, last, clipped = bounded(first, last)
    period = period_label(first, last, settings)
    window = report.span_for(settings, first, last)
    sent = report._rows(conn, OPS_SQL, window.params())
    recorded = health.stored_rows(conn)
    notices: list[Notice] = []

    if clipped:
        notices.append(_clipped_notice(first, last))
    # WHAT IS STILL RED comes first, from the recorded state: a control whose
    # alert was sent before the period is still red, and silent in the period.
    for row in recorded:
        if row["state"] == health.ALERT:
            notices.append(Notice(ERROR,
                "%s en alerte depuis le %s : %s." % (
                    CONTROL_LABELS.get(row["control"], row["control"]),
                    _local(settings, row["since"]), row["detail"])))
    if not sent:
        notices.append(Notice(INFO,
            "Aucun message envoyé %s. Le canal ne parle qu'aux changements "
            "d'état : un silence veut dire qu'aucun contrôle n'a changé, pas "
            "que le canal est muet." % period))

    raised = sum(1 for r in sent if r["state"] == health.ALERT)
    cleared = sum(1 for r in sent if r["state"] == health.OK)
    lengths = [float(r["incident_seconds"]) for r in sent
               if r["incident_seconds"] is not None]
    figures = [
        ("Messages envoyés", report._count(len(sent))),
        ("Passages en alerte", report._count(raised)),
        ("Retours au vert", report._count(cleared)),
        ("Incident le plus long", _lasted(max(lengths)) if lengths else "--"),
    ]
    table = [{"Envoyé le": _local(settings, r["sent_at"]),
              "Contrôle": CONTROL_LABELS.get(r["control"], r["control"]),
              "Devenu": _state_label(r["state"]),
              "Constat": r["detail"],
              "Durée de l'incident": _lasted(r["incident_seconds"]),
              "Canal": r["channel"],
              "Exécution": r["run_id"] or "--"}
             for r in sent]
    return {"first": first, "last": last, "notices": notices,
            "figures": figures, "table": table,
            "title": "Messages %s" % period,
            "note": ("Canal déclaré : « %s » (governance.yml, ops.channel). "
                     "Un message par changement d'état de %s, envoyé par "
                     "dag_watch puis journalisé : ce journal "
                     "dit ce qui est PARTI, pas ce qui a été lu. La durée "
                     "d'un incident va du message d'alerte au message de "
                     "retour au vert." % (settings.ops_channel,
                                          health.WATCHED_DAG))}


# --- the performance of the model, as a page shows it (B3-R10) -------------------
#
# Section 3 of the report over a period: the verdicts that BECAME KNOWN in it,
# judged against what B3-M5 measured on the test set. report.verdicts() and
# report.reference() are the report's own functions -- the page and the
# documents compare the same numbers with the same reference.

PERF_BY_MODEL_SQL = "dashboard/performances_by_model.sql"
PERF_BY_DAY_SQL = "dashboard/verdicts_by_day.sql"

# A month by default: verdicts arrive a few a day, and one day says little.
PERF_DEFAULT_DAYS = 30


def _ratio_value(value) -> float | None:
    """A ratio as a percentage for a chart; None stays None -- a gap, not a 0."""
    return None if value is None else round(100 * float(value), 2)


def performances_view(conn, settings, first: dt.date | None = None,
                     last: dt.date | None = None,
                     now: dt.datetime | None = None) -> dict:
    """Everything the performance page shows, for days first..last."""
    last = last or today(settings, now)
    first = first or last - dt.timedelta(days=PERF_DEFAULT_DAYS - 1)
    first, last, clipped = bounded(first, last)
    period = period_label(first, last, settings)
    window = report.span_for(settings, first, last)
    seen = report.verdicts(conn, window)
    ref = report.reference(conn, settings)
    models = report._rows(conn, PERF_BY_MODEL_SQL, window.params())
    days = report._rows(conn, PERF_BY_DAY_SQL, {**window.params(), "zone": settings.report_timezone})
    notices: list[Notice] = []

    if clipped:
        notices.append(_clipped_notice(first, last))
    if ref is None:
        notices.append(Notice(WARNING,
            "Référence indisponible : la recette la plus récente n'a pas "
            "de mesure enregistrée en base. Si elle a été entraînée avant B3-R10 : "
            ".\\fd-manager.ps1 reference"))
    if not seen["verdicts"]:
        notices.append(Notice(INFO,
            "Aucun verdict reçu %s. Un verdict arrive quand le porteur "
            "conteste, environ %d jours après le paiement : une période récente "
            "est vide tant que ses paiements n'ont pas mûri."
            % (period, settings.verdict_delay_days)))
    if len(models) > 1:
        notices.append(Notice(INFO,
            "%d versions du modèle ont décidé de ces paiements : le détail par "
            "version est sous le graphique." % len(models)))

    figures = [
        ("Verdicts reçus", report._count(seen["verdicts"])),
        ("Fraudes confirmées", report._count(seen["frauds"])),
        ("Fraudes manquées", report._count(seen["false_negatives"])),
        ("Fausses alertes", report._count(seen["false_positives"])),
    ]

    def compared(label: str, observed: str, measured) -> dict:
        """One indicator, observed and as training measured it. `measured` is
        called only when there is a reference to read."""
        return {"Indicateur": label, "Observé": observed,
                "Mesuré (training test dataset)": (measured(ref) if ref
                                                   else "indisponible")}

    comparison = [
        compared("Fraudes retrouvées (rappel)",
                 report._percent(seen["recall_observed"]),
                 lambda r: report._percent(r["recall"])),
        compared("Alertes justes (précision)",
                 report._percent(seen["precision_observed"]),
                 lambda r: report._percent(r["precision"])),
        compared("Part de fraudes",
                 report._share(seen["base_rate_observed"], 3),
                 lambda r: report._share(r["base_rate_test"], 3)),
    ]
    matrix = [
        {"": "Alertée", "Confirmée": report._count(seen["true_positives"]),
         "Non confirmée": report._count(seen["false_positives"])},
        {"": "Non alertée", "Confirmée": report._count(seen["false_negatives"]),
         "Non confirmée": report._count(seen["true_negatives"])},
    ]
    series = [{"Jour": report._day(d["day"]),
               "Rappel (%)": _ratio_value(d["recall_observed"]),
               "Précision (%)": _ratio_value(d["precision_observed"])}
              for d in days]
    by_model = [{"Version du modèle": m["model_version"],
                 "Recette": m["dataset_version"] or "inconnue",
                 "Verdicts": report._count(m["verdicts"]),
                 "Fraudes": report._count(m["frauds"]),
                 "Rappel observé": report._percent(m["recall_observed"]),
                 "Rappel mesuré ": report._percent(m["test_recall"]),
                 "Précision observée": report._percent(m["precision_observed"]),
                 "Précision mesurée ": report._percent(m["test_precision"])}
                for m in models]

    if seen["verdicts"]:
        scope = ("Verdicts reçus %s : ils portent sur des paiements du %s au "
                 "%s, pas sur ceux de la période." % (
                     period, report._day(seen["payments_from"]),
                     report._day(seen["payments_to"])))
    else:
        scope = "Verdicts reçus %s." % period
    note = (scope + " Les deux séries ne sont comparables qu'avec des parts de fraudes voisines : "
            "un écart sur la part suffit à expliquer un écart sur le rappel et la précision.")
    if ref is not None:
        note += " Référence : recette %s." % ref["version"]
    return {"first": first, "last": last, "notices": notices,
            "figures": figures, "comparison": comparison, "matrix": matrix,
            "series": series, "by_model": by_model, "note": note,
            "title": "Verdicts reçus %s" % period}


# --- the rejections of a day, as a page shows them (B3-R7) -----------------------
#
# B32-EC5-03: the breakdown of the quarantine by reason. COUNTS ONLY -- fd_dashboard
# reads five columns of fd_quarantine and neither payload nor reason_detail.
# The vocabulary is closed (fraud/checks.py), so every row carries a label and
# no free text reaches the page.
#
# Two scopes, named on the page: the BREAKDOWN covers the whole quarantine of
# the day, historical reloads included; the RATE is the stream's, from the run
# counters of the watched DAG -- the one the operations control judges.


def rejects_view(conn, settings, first: dt.date | None = None,
                 last: dt.date | None = None,
                 now: dt.datetime | None = None) -> dict:
    """Everything the rejections page shows, for days first..last, in order."""
    first = first or today(settings, now)
    last = last or first
    first, last, clipped = bounded(first, last)
    period = period_label(first, last, settings)
    window = report.span_for(settings, first, last)
    rows = report._rows(conn, REJECTS_SQL, window.params())
    total = report._rows(conn, REJECTS_TOTAL_SQL, window.params())[0]
    stream = report._rows(conn, STREAM_RATE_SQL,
                          {**window.params(), "dag_id": health.WATCHED_DAG})[0]
    read, rejected = int(stream["lues"]), int(stream["rejetees"])
    rate = rejected / read if read else None
    notices: list[Notice] = []

    if clipped:
        notices.append(_clipped_notice(
            first, last, " : la quarantaine est purgée à 90 jours"))
    unknown = sorted({r["reason_code"] for r in rows}
                     - set(checks.REASON_LABELS))
    if unknown:
        # Cannot happen while checks.py is the only writer; said if it does,
        # because a code nobody labelled is a code nobody decided.
        notices.append(Notice(WARNING,
            "Motif(s) hors du vocabulaire déclaré : %s." % ", ".join(unknown)))
    if rate is not None and rate > settings.ops_max_rejection_share:
        notices.append(Notice(WARNING,
            "Le flux a rejeté %s des lignes lues sur la période, au-dessus du seuil "
            "déclaré de %s : la forme du flux a changé (un champ renommé, une "
            "horloge qui dérive), et les transactions concernées n'ont pas été "
            "scorées." % (report._share(rate), report._share(
                settings.ops_max_rejection_share, 0))))
    if not rows:
        notices.append(Notice(INFO,
            "Aucune ligne rejetée %s." % period))

    figures = [
        ("Lignes rejetées", report._count(total["lignes"])),
        ("Motifs relevés", report._count(total["motifs"])),
        ("Lots touchés", report._count(total["lots"])),
        ("Taux de rejet du flux",
         report._share(rate) if rate is not None else "aucune lecture"),
    ]
    table = [{"Classe": checks.CLASS_LABELS.get(r["reason_class"],
                                                r["reason_class"]),
              "Motif": checks.REASON_LABELS.get(r["reason_code"],
                                                r["reason_code"]),
              "Code": r["reason_code"],
              "Motifs": report._count(r["motifs"]),
              "Lignes": report._count(r["lignes"]),
              "Lots": report._count(r["lots"])}
             for r in rows]
    return {"first": first, "last": last, "notices": notices,
            "figures": figures, "table": table,
            "note": ("Une ligne peut être rejetée pour plusieurs motifs : la "
                     "colonne « Lignes » ne s'additionne pas, le total est "
                     "compté à part. La ventilation couvre toute la quarantaine "
                     "de la période, rechargements historiques compris ; le taux est "
                     "celui du flux (%s), d'après ses compteurs. Ni le contenu "
                     "d'une ligne rejetée ni le détail du motif ne sont lisibles "
                     "ici." % health.WATCHED_DAG),
            "title": "Rejets %s" % period}

