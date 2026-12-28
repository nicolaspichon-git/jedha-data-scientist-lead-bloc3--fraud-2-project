"""Assembling the morning report, and writing it as one dated document.

Block: B3.
Lot: B3-P2.
Competency: B32-C2.
Covers: B32-EE1-02, B32-EI2-03, B32-EI4-01, B32-EC4-03, B32-EC4-06.

Two axes of time, and confusing them would make the report false. A transaction
carries the date of the payment (txn_ts) and the date its verdict became known
(label_ts = txn_ts + delay, thirty days in nominal mode). A report built on the
payment axis alone shows a permanent zero in its "frauds" column, since no
transaction of yesterday has a verdict; one built on the knowledge axis alone
shows month-old frauds under the heading "yesterday". Both readings are wrong
and neither raises an error -- which is why the document names its axis above
every section, and why section 3 prints the payment dates it actually covers.

The document carries no production timestamp, and that is a decision rather than
an omission. B3-S4 requires that two runs on the same window produce the same
document "to the character, bar the production timestamp". Keeping that
timestamp out of the body makes the property ABSOLUTE instead of modulo a line:
the document is byte-identical, its digest is stable, and a diff between two
mornings shows only what the data did. produced_at belongs to fd_reports (B3-P3),
which is where one asks when a document was made.

MARKDOWN ONLY, decided 2026-11-16. A Streamlit server will present the report at
the end of B3-S5 and renders Markdown natively, so a derived HTML would be a third
format to produce, test and keep consistent for a reader who would never read
it.

The B3-M5 comparison degrades rather than fails. Section 3 compares the observed
recall with the one measured on the test set, which fit_model copies into
fd_datasets beside run.json (B3-S6/B3-R10; until then it was read from run.json on
disk). If the latest recipe has no figures -- never fitted, or registered
before B3-R10 and not yet backfilled -- the section still renders and says the
reference is unavailable. A morning report that refuses to exist
because a comparison is missing has failed at its one job.

Nothing here needs the raw zone, so every query runs under fd_report, which has
no access to it. The raw payloads still carry names, addresses and card numbers;
the exploited layer carries none (B32-EC4-06), and that is what makes a report safe to
hand to a human.
"""
from __future__ import annotations

import collections
import datetime as dt
import hashlib
import logging
import zoneinfo
from dataclasses import dataclass
from pathlib import Path

from fraud import db

__all__ = [
    "CONTROL_LABELS", "CONFORME", "DIFFERENTE", "ABSENT", "DocumentCheck",
    "ingestion_covers", "window_for", "span_for", "day_start", "day_bounds",
    "query_rows", "volumes", "alerts", "verdicts", "pending", "reference",
    "format_amount", "format_count", "format_percent", "format_ratio",
    "format_share", "format_delay", "format_day", "format_instant",
    "plural_of", "path_for", "check_document", "stored_document", "preview",
    "produce", "Window",
]

# Internal, read by the unit tests, not exported:
#   _FRAUDS_SQL, _VERDICTS_SQL, _REFERENCE_SQL, _COVERED_SQL, _gather,
#   _chain_health, _render, _digest, _write, _recorded_path, _record

log = logging.getLogger(__name__)

# --- local constants ---------------------------------------------------------

_VOLUMES_SQL = "reports/daily_volumes.sql"
_PENDING_SQL = "reports/daily_pending.sql"
_RECORD_SQL = "reports/record_report.sql"

_FRAUDS_SQL = "reports/daily_frauds.sql"
_VERDICTS_SQL = "reports/daily_verdicts.sql"
_REFERENCE_SQL = "reports/reference.sql"
_COVERED_SQL = "reports/ingestion_covered.sql"

# --- exported constants ------------------------------------------------------

# The control names an analyst reads, against the identifiers the code uses.
# health.CONTROLS holds the identifiers -- freshness, empty_run,
# rejection_rate, volume_invariant -- which are the right names in a module and
# the wrong ones in a document. An unknown identifier falls through unchanged
# rather than being hidden: a control nobody translated must still be visible.
CONTROL_LABELS = {
    "freshness": "Fraîcheur de l'ingestion",
    "empty_run": "Minutes sans transaction",
    "rejection_rate": "Taux de rejet",
    "volume_invariant": "Concordance des compteurs",
    # The queue of stream batches (B32-L4B).
    "backlog": "Lots en attente",
    # The disks (B32-L3): not measured for a past day, said so in the detail.
    "disk": "Espace disque",
    # The producer's signals, sent by the poll (health.notify_stream, B32-L1B).
    "stream": "Flux du producteur",
}

CONFORME, DIFFERENTE, ABSENT = "conforme", "differente", "absent"


# --- the window ---------------------------------------------------------------

@dataclass(frozen=True)
class Window:
    """The two instants that bound the report, and the one that dates its
    knowledge. All three come from the DAG's interval and never from the clock.
    """
    start: dt.datetime
    end: dt.datetime
    knowledge_at: dt.datetime
    zone: str

    def __post_init__(self) -> None:
        for name in ("start", "end", "knowledge_at"):
            value = getattr(self, name)
            if value.tzinfo is None:
                raise ValueError(
                    "Window.%s is naive (%s). A report window without a time "
                    "zone cannot say which calendar day it covers, and the two "
                    "runs that ought to produce the same document would differ "
                    "by the offset of whoever ran them." % (name, value))
        if self.end <= self.start:
            raise ValueError("the window ends before it starts: %s -> %s"
                             % (self.start, self.end))
        if self.knowledge_at < self.end:
            raise ValueError(
                "the knowledge date (%s) precedes the end of the window (%s): "
                "the report would be asked what was known before the day it "
                "covers was over" % (self.knowledge_at, self.end))

    @property
    def day(self) -> dt.date:
        """The calendar day covered, read at the START of the window.

        At the end, a half-open window ending at midnight would name the next
        day -- the classic off-by-one of a daily report.
        """
        return self.start.date()

    def params(self, knowledge: bool = False, zone: bool = False) -> dict:
        out = {"window_start": self.start, "window_end": self.end}
        if knowledge:
            out["knowledge_at"] = self.knowledge_at
        if zone:
            out["zone"] = self.zone
        return out


def ingestion_covers(conn, window: Window) -> tuple[bool, dt.datetime | None]:
    """Whether the stored transactions reach past the end of the window.

    Returns (covered, latest): covered is True once a transaction later than or
    equal to window.end is stored -- the stream delivering in time order,
    nothing of the covered day can still arrive. latest is the latest txn_ts
    stored, None on an empty table, for the message of whoever waits.

    The defect of 15 December 2026: a report caught up on restart, before the
    stream had caught up the end of its day, counted 3,160 payments of a day
    that held 3,885. See sql/reports/ingestion_covered.sql.

    Lot: B32-L4.
    Competency: B32-C4, B32-C5.
    Covers: B32-EC1-06, B32-EE3-02.
    """
    latest = db.query_file(conn, _COVERED_SQL)[0][0]
    return (latest is not None and latest >= window.end), latest


def window_for(settings, day: dt.date,
               knowledge_at: dt.datetime | None = None,
               day_start: dt.time | None = None) -> Window:
    """THE calendar day covered by a report: midnight to midnight, in the
    declared zone. One definition.

    It was written three times -- dag_daily, tools/daily_report.py,
    tools/check_s4.py -- and the dashboard of B3-S6 would have been the fourth.
    Three copies agreeing today is not a guarantee; it is a coincidence that
    survives until one of them is edited.

    `start + timedelta(days=1)` on an aware datetime is WALL-CLOCK arithmetic:
    the window runs to the next local midnight, which makes it 23 hours long on
    the spring change and 25 on the autumn one (2026-03-29 and 2026-10-25 in
    Europe/Paris, measured). That is the calendar day, which is what a report
    covers. Adding 86,400 seconds would not be.

    knowledge_at defaults to the end of the window: what was known when the
    day was over. dag_daily passes the end of its interval instead.

    Lot: B3-R1.
    Competency: B32-C4.
    Covers: B32-EE3-02.
    """
    return span_for(settings, day, day, knowledge_at, day_start)


def span_for(settings, first: dt.date, last: dt.date,
             knowledge_at: dt.datetime | None = None,
             day_start: dt.time | None = None) -> Window:
    """Calendar days `first` to `last` INCLUDED: midnight of the first to
    midnight after the last, in the declared zone. window_for() is the case
    first == last, so there is still one rule for what a day is.

    "Midnight" is the nominal mode. In demo mode the day starts at
    report.demo.day_start -- noon -- and so does every bound here (day_start()).
    `day_start`, when given, overrides the mode in force: a recorded report is
    rebuilt with the start it was produced with (fd_reports.day_start).

    Read by the dashboard's period selector (B3-S6, lot B3-R8). Every day in between
    is a calendar day, 23 or 25 hours long on a clock change, for the reason
    window_for() gives.
    """
    if last < first:
        raise ValueError("the period ends (%s) before it starts (%s)"
                         % (last, first))
    zone = zoneinfo.ZoneInfo(settings.report_timezone)
    begins = day_start if day_start is not None else _start_of(settings)
    start = dt.datetime.combine(first, begins, tzinfo=zone)
    end = dt.datetime.combine(last + dt.timedelta(days=1), begins, tzinfo=zone)
    return Window(start=start, end=end, knowledge_at=knowledge_at or end,
                  zone=settings.report_timezone)


def _start_of(settings) -> dt.time:
    """day_start() under a name span_for()'s parameter does not shadow."""
    return day_start(settings)


def day_start(settings) -> dt.time:
    """The hour the reported day starts at: midnight in nominal mode, noon in
    demo mode (governance.yml, report.mode). Read with a default, so that a
    configuration that does not carry it is the calendar day.

    The day D then runs from D at that hour to D+1 at that hour. It is still
    NAMED by its first date, which Window.day reads at the start.
    """
    return getattr(settings, "report_day_start", None) or dt.time(0, 0)


def day_bounds(settings, begins: dt.time | None = None) -> str:
    """" "de 12:00 à 12:00" when the day does not start at midnight, else "".

    Said wherever a day is named, so that a noon-to-noon report is never read
    as a calendar day.
    """
    # `begins`: a recorded row's own start, which outlives a change of mode.
    begins = begins if begins is not None else day_start(settings)
    if begins == dt.time(0, 0):
        return ""
    hour = begins.strftime("%H:%M")
    return "de %s à %s" % (hour, hour)


# --- gathering ----------------------------------------------------------------

def query_rows(conn, relative: str, params: dict) -> list[dict]:
    """Run a report query and return its rows as dicts, named by the cursor.

    By name and not by position: four queries with twelve columns between them
    would otherwise shift a rejected count into a read count on an edit to a
    SELECT, which is the defect to_alert() was guarded against in B3-N5.
    """
    rows, names = db.query_file_columns(conn, relative, **params)
    return [dict(zip(names, row)) for row in rows]


def volumes(conn, window: Window) -> dict:
    """Section 1, split by the axis column GROUPING SETS returns."""
    rows = query_rows(conn, _VOLUMES_SQL, window.params(zone=True))
    out = {"total": None, "category": [], "hour": []}
    for row in rows:
        axis = row.pop("axis")
        if axis == "total":
            out["total"] = row
        else:
            out[axis].append(row)
    if out["total"] is None:
        # An empty day is a legitimate answer and must render: a window with no
        # payment is what a Sunday outage looks like, and section 4 says why.
        out["total"] = {"bucket": "total", "transactions": 0, "amount": 0,
                        "cardholders": 0, "median_amount": None}
    return out


def alerts(conn, window: Window) -> list[dict]:
    return query_rows(conn, _FRAUDS_SQL, window.params())


def verdicts(conn, window: Window) -> dict:
    return query_rows(conn, _VERDICTS_SQL, window.params())[0]


def pending(conn, window: Window) -> dict:
    return query_rows(conn, _PENDING_SQL, window.params(knowledge=True))[0]


def reference(conn, settings) -> dict | None:
    """What B3-M5 measured on the test set, for section 3 to compare against.

    Read from fd_datasets (B3-S6/B3-R10) -- the copy fit_model writes beside run.json
    -- and not from MLflow: a tracking server that is down must not stop the
    morning report. Returns None when the latest recipe carries no figures, and
    the section then says the reference is unavailable rather than disappearing.
    The same function serves the dashboard: one reference, two readers.
    """
    rows = query_rows(conn, _REFERENCE_SQL, {})
    if not rows:
        return None
    row = rows[0]
    if row["test_recall"] is None:
        log.warning("recette %s sans reference de B3-M5 en base : section 3 sans "
                    "comparaison. Remede : .\\fd-manager.ps1 reference",
                    row["version"])
        return None
    return {"version": row["version"],
            "recall": float(row["test_recall"]),
            "precision": float(row["test_precision"]),
            "alerts_per_day": float(row["test_alerts_per_day"]),
            "threshold": (None if row["test_threshold"] is None
                          else float(row["test_threshold"])),
            "measured_at": row["measured_at"],
            "base_rate_test": float(row["base_rate_test"])}


def _gather(conn, settings, window: Window) -> dict:
    """Everything the document needs, in one dict. No rendering here."""
    return {"window": window,
            "volumes": volumes(conn, window),
            "alerts": alerts(conn, window),
            "verdicts": verdicts(conn, window),
            "pending": pending(conn, window),
            "reference": reference(conn, settings),
            "capacity": settings.alert_capacity_per_day}


def _chain_health(conn, settings, window: Window) -> dict:
    """Section 4: the state of the chain over the day the report covers.

    The window is the report's and the instant of reference is its knowledge
    date, so a replay reports the health of the day replayed. That the same
    query serves B3-N9's rolling hour is the reason it takes bounds rather than a
    duration -- see sql/checks/pipeline_health.sql.
    """
    from fraud import config, health

    facts = health.facts_of(conn, health.WATCHED_DAG, window.start, window.end,
                            as_of=window.knowledge_at)
    controls = health.controls_for(facts, settings)
    return {"facts": facts.as_dict(),
            "controls": [control.as_dict() for control in controls],
            "in_alert": sum(1 for control in controls if control.alert),
            "expected_runs": config.runs_per_day(settings.realtime_schedule),
            # The producer's rate, the one the threshold is calibrated on
            # (realtime.expected_txn_per_day, B32-L2B).
            "expected_transactions": round(settings.expected_txn_per_day)}


# --- rendering ----------------------------------------------------------------

def format_amount(value) -> str:
    """French formatting, deterministic: thin space thousands, decimal comma."""
    if value is None:
        return "n/a"
    whole = "{:,.2f}".format(float(value)).replace(",", " ")
    return whole.replace(".", ",")


def format_count(value) -> str:
    if value is None:
        return "n/a"
    return "{:,}".format(int(value)).replace(",", " ")


def format_percent(value, digits: int = 1) -> str:
    """A proportion as a percentage, which is how a reader reads one.

    0,7586 asks to be converted; 75,9 pour cent does not. The ratios stay in
    the queries and in fd_reports, where they are compared by code.
    """
    if value is None:
        return "non mesurable"
    return ("%%.%df" % digits % (100 * float(value))).replace(".", ",") + " %"


def format_ratio(value, digits: int = 3) -> str:
    """None renders as "non mesurable" and never as zero.

    A day with no fraud among the fallen verdicts gives a null recall. "No
    fraud to catch" and "caught none of the frauds" are opposite findings.
    """
    if value is None:
        return "non mesurable"
    return ("%%.%df" % digits % float(value)).replace(".", ",")


def format_share(value, digits: int = 2) -> str:
    if value is None:
        return "n/a"
    return ("%%.%df" % digits % (100 * float(value))).replace(".", ",") + " %"


def format_delay(value: dt.timedelta) -> str:
    """The verdict delay as a reader says it: 24 heures, 30 jours, 5 minutes."""
    seconds = int(value.total_seconds())
    # Two days at least to be told in days: "1 jour" would suggest the next
    # calendar day, where the delay runs from the payment's own instant.
    for size, unit, least in ((86400, "jour", 2), (3600, "heure", 1),
                              (60, "minute", 1)):
        if seconds % size == 0 and seconds >= least * size:
            return "%s %s" % (format_count(seconds // size),
                              plural_of(seconds // size, unit))
    return "%d secondes" % seconds


def format_day(value) -> str:
    return value.strftime("%Y-%m-%d") if value is not None else "n/a"


def format_instant(value) -> str:
    return value.strftime("%Y-%m-%d %H:%M %Z").strip() if value else "n/a"


def plural_of(count: int, singular: str, plural: str | None = None) -> str:
    """A document read by a human agrees in number.

    The log lines of this project write "lecture(s)" because a console is not
    prose. A morning report is prose: "1 alertes" is the kind of detail a
    reader notices and a test does not.
    """
    if abs(count) <= 1:
        return singular
    return plural if plural is not None else singular + "s"

def _formatted_day_bounds(settings, begins: dt.time | None = None):
    bounds = day_bounds(settings, begins)
    return f" ({bounds})" if bounds else ""


def _render(data: dict, settings) -> str:
    """The document, as Markdown. No production timestamp -- see the module
    docstring: two runs on the same window produce the same bytes.

    ACCENTED FRENCH, and deliberately, where the rest of this project writes
    ASCII. The log messages avoid accents because a Windows console mangles
    them; this is a document, written as UTF-8, read by a human and rendered by
    Streamlit. "journee" in a report an analyst opens every morning is a defect
    of care.
    """
    window = data["window"]
    volumes_ = data["volumes"]
    alerts_ = data["alerts"]
    verdicts_ = data["verdicts"]
    pending_ = data["pending"]
    reference_ = data["reference"]
    health_ = data.get("health")

    versions = sorted({row["model_version"] for row in alerts_})
    thresholds = sorted({row["threshold"] for row in alerts_})

    out = []
    add = out.append

    # The bounds of this window, not of the mode in force: a replay of a
    # nominal day after a switch to demo still renders the same bytes.
    bounds = _formatted_day_bounds(settings, window.start.time())
    add("# Revue : journée du %s%s" % (format_day(window.day), bounds))
    add("")
    add("| | |")
    add("|---|---|")
    add("| Journée couverte | %s \u2192 %s |" % (format_instant(window.start), format_instant(window.end)))
    add("| Informations arrêtées au | %s |" % format_instant(
        window.knowledge_at.astimezone(zoneinfo.ZoneInfo(window.zone))))
    add("| Fuseau horaire | %s |" % window.zone)
    add("| Version(s) de modèle | %s |"
        % (", ".join(versions) or "aucune alerte, donc aucune version"))
    add("| Seuil appliqué | %s |"
        % (", ".join(format_ratio(value, 2) for value in thresholds) or "n/a"))
    add("| Alertes du jour | %s (plafond : %s) |"
        % (format_count(len(alerts_)), format_count(data["capacity"])))
    add("")

    # The sentence B32-G2 needs: how many verdicts are still unknown.
    waiting = pending_["pending"]
    add("> **%s %s de cette journée %s encore leur verdict.**"
        % (format_count(waiting), plural_of(waiting, "transaction"),
           plural_of(waiting, "attend", "attendent")))
    if pending_["last_due_at"] is not None:
        add("> (au plus tard le %s)." % format_day(pending_["last_due_at"]))
    if pending_["without_verdict_row"]:
        add("> **%s n'%s aucune ligne de verdict** : `dag_ingest_verdicts` n'a "
            "pas tourné, et l'échéance ne peut donc pas être annoncée."
            % (format_count(pending_["without_verdict_row"]),
               plural_of(pending_["without_verdict_row"], "a", "ont")))
    add("")

    # --- 1
    total = volumes_["total"]
    add("## 1. Paiements du %s" % format_day(window.day))
    add("")
    add("- Transactions : **%s**" % format_count(total["transactions"]))
    add("- Montant total : **%s USD**" % format_amount(total["amount"]))
    add("- Montant médian : %s USD" % format_amount(total["median_amount"]))
    add("- Porteurs distincts : %s" % format_count(total["cardholders"]))
    add("")
    # The alerts beside the payments, and not the frauds: the day's verdicts
    # are not known yet. The hour is that of the payment, not of the alert: a
    # night peak shows only against the hour's own traffic.
    zone = zoneinfo.ZoneInfo(window.zone)
    by_category = collections.Counter(row["category"] for row in alerts_)
    by_hour = collections.Counter(
        row["txn_ts"].astimezone(zone).strftime("%H") for row in alerts_)
    if volumes_["category"]:
        add("| Catégorie | Transactions | Montant (USD) | Alertes |")
        add("|---|---:|---:|---:|")
        for row in volumes_["category"]:
            add("| %s | %s | %s | %s |" % (row["bucket"],
                                           format_count(row["transactions"]),
                                           format_amount(row["amount"]),
                                           format_count(by_category[row["bucket"]])))
        add("")
    if volumes_["hour"]:
        add("| Heure locale | Transactions | Montant (USD) | Alertes |")
        add("|---|---:|---:|---:|")
        for row in sorted(volumes_["hour"], key=lambda r: r["bucket"]):
            add("| %sh | %s | %s | %s |" % (row["bucket"],
                                            format_count(row["transactions"]),
                                            format_amount(row["amount"]),
                                            format_count(by_hour[row["bucket"]])))
        add("")

    # --- 2
    add("## 2. Alertes sur les paiements du %s" % format_day(window.day))
    add("")
    if not alerts_:
        add("Aucune alerte sur cette journée.")
        add("")
    else:
        scores = [row["score"] for row in alerts_]
        add("**%s %s, %s de la perte attendue la plus forte à la plus "
            "faible** — la perte attendue étant le score multiplié par le "
            "montant. Scores de la journée : %s à %s."
            % (format_count(len(alerts_)), plural_of(len(alerts_), "alerte"),
               plural_of(len(alerts_), "classée", "classées"),
               format_ratio(min(scores)), format_ratio(max(scores))))
        add("")
        add("| # | Heure | Marchand | Catégorie | Montant (USD) | Score | "
            "Perte attendue (USD) | Paiements passés | Montant habituel (USD) | "
            "Écart à l'habitude | Notifiée |")
        add("|---:|---|---|---|---:|---:|---:|---:|---:|---:|---|")
        for rank, row in enumerate(alerts_, 1):
            add("| %d | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s |"
                % (rank,
                   # In the declared zone, like every other time in the
                   # document: PostgreSQL hands timestamps back in the
                   # session's zone, UTC, and the 2026-11-22 report showed
                   # 09:50 for a payment made at 10:50 in Paris.
                   row["txn_ts"].astimezone(
                       zoneinfo.ZoneInfo(window.zone)).strftime("%H:%M"),
                   row["merchant"], row["category"],
                   format_amount(row["amt"]), format_ratio(row["score"]),
                   format_amount(row["expected_loss"]),
                   format_count(row["f_tx_count"]), format_amount(row["f_avg_amount"]),
                   ("%s\u00d7" % format_ratio(row["times_usual"], 1))
                   if row["times_usual"] is not None else "première",
                   "oui" if row["notified"] else "NON"))
        add("")
        add("Montant total alerté : %s USD."
            % format_amount(sum(row["amt"] for row in alerts_)))
        add("")

    # --- 3
    # the title carries both dates, and that is what replaces the vocabulary
    # of "axes" this module reasons in. An analyst does not read "axe de la
    # connaissance"; two dates thirty days apart say the same thing and need no
    # glossary. The axes stay in the docstrings, where engineers read them.
    add("## 3. Verdicts reçus le %s sur les paiements du %s"
        % (format_day(window.day),
           format_day(verdicts_["payments_from"]) if verdicts_["verdicts"]
           else "(aucun)"))
    add("")
    if not verdicts_["verdicts"]:
        add("Aucun verdict n'a été reçu dans cette journée.")
        add("")
    else:
        add("Un verdict est connu %s après le paiement : le temps, pour "
            "l'analyste et le porteur, de le confirmer ou de le contester. "
            "Ceux reçus dans la journée portent donc sur des paiements du %s "
            "au %s, et non sur ceux de la section 1."
            % (format_delay(settings.verdict_delay()),
               format_day(verdicts_["payments_from"]), format_day(verdicts_["payments_to"])))
        add("")
        add("- Verdicts reçus : **%s**" % format_count(verdicts_["verdicts"]))
        add("- Fraudes confirmées : **%s**, soit %s des paiements concernés"
            % (format_count(verdicts_["frauds"]),
               format_share(verdicts_["base_rate_observed"], 3)))
        add("")
        add("| | Confirmée | Non confirmée |")
        add("|---|---:|---:|")
        add("| Alertée | %s | %s |" % (format_count(verdicts_["true_positives"]),
                                       format_count(verdicts_["false_positives"])))
        add("| Non alertée | %s | %s |" % (format_count(verdicts_["false_negatives"]),
                                           format_count(verdicts_["true_negatives"])))
        add("")
        add("- Fraudes retrouvées par le modèle : **%s** d'entre elles "
            "*(rappel)*" % format_percent(verdicts_["recall_observed"]))
        add("- Alertes qui étaient de vraies fraudes : **%s** "
            "*(précision)*" % format_percent(verdicts_["precision_observed"]))
        if reference_ is None:
            add("- Référence de B3-M5 : **indisponible** \u2014 la recette n'a "
                "pas de mesure enregistrée en base, la comparaison est "
                "impossible sur cette édition.")
        else:
            add("- Pour comparaison, mesuré à la mise en service sur des "
                "données d'archive : **%s** de fraudes retrouvées et **%s** "
                "d'alertes justes, sur une part de fraudes de %s "
                "*(recette %s)*"
                % (format_percent(reference_["recall"]),
                   format_percent(reference_["precision"]),
                   format_share(reference_["base_rate_test"], 3),  # 3 digits
                   reference_["version"]))
            add("")
            add("Ces deux séries ne se comparent que si la **part de fraudes** "
                "est voisine : %s dans la journée contre %s à la mise en "
                "service. Un écart important sur cette part suffit à expliquer "
                "un écart sur les deux autres chiffres."
                % (format_share(verdicts_["base_rate_observed"], 3),
                   format_share(reference_["base_rate_test"], 3)))
        add("")

    # --- 4
    if health_ is not None:
        facts = health_["facts"]
        add("## 4. Bon fonctionnement du %s" % format_day(window.day))
        add("")
        add("- Exécutions : %s attendues, %s terminées, %s en échec"
            % (format_count(health_["expected_runs"]), format_count(facts["runs_ended"]),
               format_count(facts["runs_failed"])))
        add("- Exécutions sans transaction, en échec : %s (%s)"
            % (format_count(facts["runs_empty"]), format_share(facts["empty_share"])))
        add("- Transactions lues : %s sur %s attendues"
            % (format_count(facts["lines_read"]),
               format_count(health_["expected_transactions"])))
        add("- Transactions écartées à la validation : %s (%s)"
            % (format_count(facts["lines_rejected"]), format_share(facts["rejection_share"])))
        add("- Lots dont les comptages ne concordent pas : %s"
            % format_count(facts["batches_breaking_invariant"]))
        add("")
        add("Cette section s'adresse à l'exploitant du pipeline ; son "
            "détail reprend les messages des contrôles.")
        add("")
        add("| Contrôle | État | Détail |")
        add("|---|---|---|")
        for control in health_["controls"]:
            add("| %s | %s | %s |"
                % (CONTROL_LABELS.get(control["control"], control["control"]),
                   "ALERTE" if control["state"] == "alert" else "ok",
                   control["detail"]))
        add("")

    add("---")
    add("")
    # The provenance in the reader's terms. What an analyst needs to know is
    # whether this document can be compared with yesterday's; the mechanism
    # that makes it so -- the interval, the absent timestamp, the byte-identical
    # replay -- belongs to the docstrings and to the plan.
    add("Ce document couvre une journée fixe et ne dépend pas de l'heure à laquelle il a été produit : "
        "relancé plus tard, il donne exactement le même contenu.")
    return "\n".join(out) + "\n"


# --- writing ------------------------------------------------------------------

def path_for(settings, day: dt.date) -> Path:
    """One file per covered day, named by that day. report.root is declared."""
    return Path(settings.report_root) / ("%s.md" % day.isoformat())


def _digest(text: str) -> str:
    """sha256 of the document, which fd_reports stores (B3-P3) so that a file on
    disk can be checked against the row describing it -- the same reasoning as
    run.json beside a dataset in B3-M8."""
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class DocumentCheck:
    """A document on the disk, judged against the digest its row records."""
    path: Path
    verdict: str                 # CONFORME, DIFFERENTE or ABSENT
    expected: str
    actual: str | None
    text: str | None

    @property
    def conforms(self) -> bool:
        return self.verdict == CONFORME


def check_document(path: Path, expected: str) -> DocumentCheck:
    """Is the file at `path` the document `expected` vouches for? One rule.

    tools/check_s4.py computed it with hashlib on its own; the dashboard of B3-S6
    would have done it a third way. The digest is _digest(), the function
    that produced the recorded value -- a check written with another function
    agrees with the producer only for as long as nobody changes either.

    The caller decides which path. check_s4.py
    runs in the Airflow container and follows the path the row RECORDS, which
    is the evidence of where the document was written. The dashboard runs in
    another container and asks path_for(), the rule that chose where to write.

    The text is returned even when the digest differs: a reader must be able to
    see what differs. Whoever displays it must say so first.
    """
    path = Path(path)
    if not path.is_file():
        return DocumentCheck(path, ABSENT, expected, None, None)
    text = path.read_text(encoding="utf-8")
    actual = _digest(text)
    return DocumentCheck(path, CONFORME if actual == expected else DIFFERENTE,
                         expected, actual, text)


def _write(settings, day: dt.date, text: str) -> Path:
    """Write the document, creating its directory rather than assuming it.

    Created and not assumed: this project has lost 28 real observations and a
    whole dataset to directories that were not mounted, twice for the same
    reason. A report nobody can find has not been produced.
    """
    target = path_for(settings, day)
    try:
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(text, encoding="utf-8", newline="\n")
    except OSError as problem:
        # A failure met several times in this project. /opt/project
        # is a directory of the image and not a volume, so a path declared in
        # governance.yml without a matching mount in docker-compose.yml fails
        # here with a bare "Permission denied" that names neither the
        # declaration nor the mount. 28 real observations went that way, then a
        # whole dataset, then this.
        raise OSError(
            "cannot write the report to %s: %s. The path comes from "
            "report.root in governance.yml; inside the container it must ALSO "
            "be mounted by docker-compose.yml (- ./reports:/opt/project/"
            "reports), because /opt/project belongs to the image and not to a "
            "volume. Declared and mounted are two different things, and both "
            "are needed." % (target, problem)) from problem
    log.info("rapport ecrit : %s (%d octets)", target,
             len(text.encode("utf-8")))
    # To the bucket at once (B32-L5K): the dashboard of the instance reads it
    # from there, not from this container's disk. No-op without a remote root.
    from fraud import storage
    storage.store(settings, storage.REPORTS).publish(target)
    return target


def _recorded_path(settings, target: Path) -> str:
    """The path fd_reports records: relative to report.root (B32-L5K), so the
    same row names the document on a disk and in the bucket."""
    from fraud import storage
    return storage.store(settings, storage.REPORTS).relative(target)


def stored_document(settings, stored: str) -> Path:
    """The local path of the document a row records -- relative since
    B32-L5K, absolute before -- fetched from the bucket if this container
    lacks it."""
    from fraud import storage
    store = storage.store(settings, storage.REPORTS)
    return store.fetch(store.resolve(stored))


def _record(conn, row: dict) -> None:
    """Record a produced report in fd_reports. After the document, never before.

    The order is B3-N5's, turned around: recording first would leave the table
    claiming a document nobody wrote, and the absence check -- which reads this
    table -- would then report a healthy morning. A crash between the write and
    the record leaves a document with no row, which the absence check DOES
    catch. One failure is silent, the other loud; the order picks the loud one.

    Lot: B3-P3.
    Competency: B32-C2.
    Covers: B32-EC4-03, B32-EC5-04.
    """
    db.execute_file(conn, _RECORD_SQL, **row)


def preview(conn, settings, window: Window) -> str:
    """Render the document and RETURN it. Writes nothing, records nothing.

    The defect this replaced, found by the acceptance of B3-S4 on 17 November.
    produce() took a journal=False switch that skipped the table and wrote the
    file anyway -- so a dry run overwrote the document whose sha256 fd_reports
    vouches for, and the criterion "empreinte du document egale
    content_digest" failed on a day nobody had touched on purpose.
    
    A mode that writes is not a dry run. The project already holds that rule
    twice -- `abandoned` and `digests` list without touching -- and B3-S5 holds it
    a third time with plan() beside execute(). Two names, no flag: a writing
    command one flag away from a reading one gets typed by mistake.
    """
    data = _gather(conn, settings, window)
    data["health"] = _chain_health(conn, settings, window)
    return _render(data, settings)


def produce(conn, settings, window: Window) -> dict:
    """Gather, render, write, record. Returns the row fd_reports holds.

    The document and its row go together, always: a file written without its
    row leaves the absence check announcing a sound morning for a document
    nobody vouches for, and a row without its file describes what is not
    there. preview() is how one looks without writing either.
    """
    data = _gather(conn, settings, window)
    data["health"] = _chain_health(conn, settings, window)
    text = _render(data, settings)
    target = _write(settings, window.day, text)
    # "recorded" and not "row": the comprehensions below iterate over the
    # alerts with a variable of their own, and two things called row in one
    # expression is how a reader loses track even where Python does not.
    alerts_ = data["alerts"]
    recorded = {
        "report_date": window.day,
        "knowledge_date": window.knowledge_at,
        "path": _recorded_path(settings, target),
        "content_digest": _digest(text),
        "n_payments": data["volumes"]["total"]["transactions"],
        "n_alerts": len(alerts_),
        "n_verdicts": data["verdicts"]["verdicts"],
        "n_pending": data["pending"]["pending"],
        # Several versions in one day travel as a list, which is itself a
        # finding: the model changed while the day was running.
        "model_version": ",".join(
            sorted({alert["model_version"] for alert in alerts_})) or None,
        "threshold": min((alert["threshold"] for alert in alerts_),
                         default=None),
        # The start of the day covered, as the window was built: the row says
        # which window it describes, whatever the mode becomes afterwards.
        "day_start": window.start.time(),
    }
    # After the document, always: recording first would leave the table
    # describing a file nobody wrote, and the absence check would announce a
    # sound morning. Not conditional any more -- the row and the file go
    # together or neither goes.
    _record(conn, recorded)
    conn.commit()
    return recorded
