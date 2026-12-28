"""Telling somebody a transaction was flagged, and recording that it happened.

Block: B3.
Lot: B3-N5.
Competency: B32-C3, B32-C4.
Covers: B32-EE1-03, B32-EI2-04, B32-EC3-02, B32-EC4-03, B32-EC4-06.

What a notification may carry, and this is the part worth getting right. An
alert is exactly the message where one wants to put the cardholder's name. It
cannot: fd_transactions holds no identifying column at all (B32-EC4-06, decided in
B3-S1), so a notification physically cannot leak one. The analyst resolves identity
inside the system, never from the message.

client_key is excluded on purpose, and it is the only judgement call here. It is
an HMAC, so a stable PSEUDONYM linking a cardholder's whole history: a set of
them would let somebody group transactions by person without ever knowing a
name. It stays available to a channel that does not leave this system and is
never put in an outbound payload. _EXTERNAL_FIELDS and _INTERNAL_FIELDS say which
is which, and the SQL of sql/frauds/pending.sql does not even select it.

THE ORDER: send, then record. With an external channel the two cannot be made
atomic, so the choice is which failure to prefer. A crash between them re-sends
on the next run, and txn_id travels as an idempotency key so a receiver can
discard the duplicate. The reverse order loses a fraud notification in silence
while the table claims it went out. A fraud notified twice is better than a
fraud never notified.

The capacity is enforced here. governance.yml declares 100 alerts a day, and
until this module nothing applied it -- the figure only ever picked a threshold.
Beyond 100 in a rolling 24 hours the alerts are still raised, and notification
stops with a loud line. A bad retrain then becomes visible instead of drowning
the analyst, which is what the capacity policy exists for.

THE CHANNELS. `log` writes a structured line to the service journal and `file`
appends a JSON line to a declared path; neither can fail for a reason outside
this stack. `webhook` (B32-L3) is the real one: it posts a short message to a
Discord channel, then writes the same JSON line as `file`, which stays the
journal of what went out. It plugged into the same interface without touching
the lifecycle below -- which is what that interface was for.

The webhook URL is a secret, and no error may carry it. Whoever holds it can
write in the channel. requests puts the URL in the text of its exceptions, and
that text would reach the task log and fd_alerts.last_error. post_webhook
therefore raises its own WebhookError, built from the status or the exception's
type only, `from None` so that the original is not chained into the traceback.
"""
from __future__ import annotations

import datetime as dt
import json
import logging
from dataclasses import dataclass, fields as dataclass_fields
import time
from pathlib import Path

import requests

from fraud import db

__all__ = [
    "WebhookError", "append_json_line", "post_webhook", "readable",
    "channel_of", "raise_alerts", "window", "budget", "notify", "render",
]

# Internal, read by the unit tests, not exported:
#   _RAISE_SQL, _PENDING_SQL, _MARK_SQL, _FAILURE_SQL, _WINDOW_SQL,
#   _EXTERNAL_FIELDS, _INTERNAL_FIELDS, _Alert, _to_alert, _send_file,
#   _WEBHOOK_MAX_CHARS, _retry_after, _fraud_message, _send_webhook, _CHANNELS,
#   _pending

log = logging.getLogger(__name__)

# --- local constants ---------------------------------------------------------

_RAISE_SQL = "frauds/raise_from_scores.sql"
_PENDING_SQL = "frauds/pending.sql"
_MARK_SQL = "frauds/mark_notified.sql"
_FAILURE_SQL = "frauds/record_failure.sql"
_WINDOW_SQL = "frauds/notified_last_day.sql"

# The triage facts, none of them personal: a merchant, a category, an amount, an
# instant, and the model's own figures.
_EXTERNAL_FIELDS = ("txn_id", "txn_ts", "merchant", "category", "amt",
                    "score", "threshold", "model_version")

# Available to a channel that stays inside this system. client_key is a stable
# pseudonym over a cardholder's whole history, so it belongs here and nowhere
# else -- see the module docstring.
_INTERNAL_FIELDS = _EXTERNAL_FIELDS + ("raised_at", "attempts")

# The columns that are `numeric` in PostgreSQL and `float` in Alert.
_NUMERIC_FIELDS = ("score", "threshold", "amt")

# Discord refuses a message over 2,000 characters. Ours are a few hundred; the
# cut is a bound against a detail that grew, not an expected case.
_WEBHOOK_MAX_CHARS = 2000

# A 429 asking to wait this long or less is waited once, inside the call: a
# burst of alerts after a catch-up would otherwise fail one in two. Longer, the
# send fails and the next run retries -- a run must stay inside its timeout.
_WEBHOOK_MAX_WAIT_S = 5.0


@dataclass(frozen=True)
class _Alert:
    """One pending alert, as sql/frauds/pending.sql returns it."""
    txn_id: str
    score: float
    threshold: float
    model_version: str
    raised_at: object
    attempts: int
    txn_ts: object
    merchant: str
    category: str
    amt: float

    def payload(self, forbidden: tuple[str, ...], external: bool = True) -> dict:
        """What the channel is handed.

        forbidden is settings.forbidden_fields (governance.yml, personal_data):
        the fields a payload may never hold, whatever _EXTERNAL_FIELDS becomes.

        external=True keeps only _EXTERNAL_FIELDS. The filter is applied here,
        once, rather than left to each channel: a channel that forgot would leak
        the field with no error on our side.
        """
        fields = _EXTERNAL_FIELDS if external else _INTERNAL_FIELDS
        out = {}
        for name in fields:
            value = getattr(self, name, None)
            out[name] = (value.isoformat()
                         if isinstance(value, (dt.datetime, dt.date))
                         else value)
        leaked = [name for name in out if name in forbidden]
        if leaked:
            raise AssertionError(
                "the notification payload holds %s, which must never leave "
                "this system" % ", ".join(leaked))
        # The same guard as the operations payload (health.payload_of): what a
        # channel receives is JSON-native, asserted here rather than
        # discovered in the channel. A Decimal arriving here is a defect of
        # _to_alert(), and this message names the field instead of the channel
        # reporting "not JSON serializable" once a minute.
        for name, value in out.items():
            if value is not None and not isinstance(value, (str, int, float, bool)):
                raise AssertionError(
                    "the notification payload field %s is a %s, which no "
                    "channel can send: convert it in to_alert()"
                    % (name, type(value).__name__))
        return out


def _to_alert(row) -> _Alert:
    """Build an Alert from a row of sql/frauds/pending.sql, by POSITION.

    The order is the SELECT's, and tests/test_notify.py compares the two so an
    edit to the query cannot silently shift the amount into the category.

    The numbers are converted here, at the boundary where a row becomes an
    Alert, so that the types Alert declares are true. psycopg returns a
    `numeric` column as decimal.Decimal, and json.dumps refuses one. The defect
    of 2026-11-17: `TypeError: Object of type Decimal is not JSON
    serializable`, raised in the channel, recorded as a failure in last_error,
    and retried every minute -- an alert raised, retried for ever, never sent.
    The tests built their alerts from floats, which is why they never saw it;
    the same class of defect XCom met in B3-S4 (dag_daily, 16 November).

    numeric(9,8) and numeric(12,2) fit a double exactly enough for a
    notification: 0.97000000 becomes 0.97, 1204.50 becomes 1204.5.
    """
    values = dict(zip((f.name for f in dataclass_fields(_Alert)), row))
    for name in _NUMERIC_FIELDS:
        if values.get(name) is not None:
            values[name] = float(values[name])
    if values.get("attempts") is not None:
        values["attempts"] = int(values["attempts"])
    return _Alert(**values)


# --- the channels -------------------------------------------------------------

def _send_log(payload: dict, settings) -> None:
    """A structured line in the service journal. Cannot fail on anything
    outside this stack, which is what makes the demonstration reproducible."""
    log.warning("ALERTE %s", json.dumps(payload, sort_keys=True,
                                        ensure_ascii=False))


def append_json_line(path, payload: dict) -> None:
    """Append one JSON object as a line, creating the parent directory.

    Created rather than assumed: this project has already lost 28 real
    observations to a directory that was not mounted, and an alert is worth
    more than an observation.

    Shared with the operations channel of B3-N9, which writes to a different path
    -- the one thing the two channels must not have in common. One
    implementation, two destinations.
    """
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    with open(target, "a", encoding="utf-8") as handle:
        handle.write(json.dumps(payload, sort_keys=True, ensure_ascii=False)
                     + "\n")


def _send_file(payload: dict, settings) -> None:
    """One JSON line appended to the declared alert path."""
    append_json_line(settings.alert_file, payload)


# --- the webhook (B32-L3) ------------------------------------------------------


class WebhookError(RuntimeError):
    """A webhook call that failed. Its text never holds the URL."""


def post_webhook(url: str, content: str, timeout_s: float,
                 session=None, sleep=time.sleep) -> None:
    """Post one message to a Discord webhook. RAISES WebhookError on failure.

    allowed_mentions is empty: a merchant name or a detail containing
    "@everyone" must not page a whole server.
    """
    if not url:
        raise WebhookError(
            "aucune URL de webhook : renseigner FRAUDS_WEBHOOK_URL et "
            "OPS_WEBHOOK_URL dans .env, puis relancer la pile")
    body = {"content": content[:_WEBHOOK_MAX_CHARS],
            "allowed_mentions": {"parse": []}}
    poster = session.post if session is not None else requests.post
    for attempt in (1, 2):
        try:
            answer = poster(url, json=body, timeout=timeout_s)
        except requests.RequestException as problem:
            # The type only: str(problem) holds the URL.
            raise WebhookError("webhook injoignable (%s)"
                               % type(problem).__name__) from None
        if answer.status_code < 300:
            return
        if answer.status_code == 429 and attempt == 1:
            wait = _retry_after(answer)
            if wait is not None and wait <= _WEBHOOK_MAX_WAIT_S:
                sleep(wait)
                continue
        raise WebhookError("webhook refuse : HTTP %d" % answer.status_code)


def _retry_after(answer) -> float | None:
    """The wait a 429 asks for, in seconds: the body's retry_after, else the
    header. None when neither is readable."""
    try:
        return float(answer.json()["retry_after"])
    except Exception:                       # noqa: BLE001
        pass
    try:
        return float(answer.headers.get("Retry-After"))
    except (TypeError, ValueError):
        return None


def _fraud_message(payload: dict) -> str:
    """The analyst's message: the triage facts, nothing personal.

    Built from the EXTERNAL payload only, so it cannot hold more than the
    payload's guard let through. The txn_id is there for the analyst to find
    the transaction inside the system -- the identity never travels.
    """
    return ("\N{POLICE CARS REVOLVING LIGHT} **Fraude suspectée** -- score "
            "%.2f (seuil %.2f)\n"
            "%s, catégorie %s, montant %.2f $\n"
            "transaction du %s -- `%s` -- modèle %s"
            % (payload["score"], payload["threshold"], payload["merchant"],
               payload["category"], payload["amt"], readable(payload["txn_ts"]),
               payload["txn_id"], payload["model_version"]))


def readable(instant) -> str:
    """An ISO instant as a reader expects it: '2026-12-14 08:12:03 UTC'."""
    try:
        moment = dt.datetime.fromisoformat(str(instant))
    except ValueError:
        return str(instant)
    if moment.tzinfo is not None:
        moment = moment.astimezone(dt.timezone.utc)
    return moment.strftime("%Y-%m-%d %H:%M:%S") + (
        " UTC" if moment.tzinfo is not None else "")


def _send_webhook(payload: dict, settings) -> None:
    """Post to the analyst's Discord channel, THEN journal the line.

    In that order: a post that failed writes nothing, so the file keeps
    meaning "what went out". A crash between the two leaves a message without
    its line, and the next run sends it again -- at least once, as declared.
    """
    post_webhook(settings.fraud_webhook_url, _fraud_message(payload),
                 settings.webhook_timeout_s)
    append_json_line(settings.alert_file, payload)


_CHANNELS = {"log": _send_log, "file": _send_file, "webhook": _send_webhook}


def channel_of(name: str):
    """The channel a name designates, refusing an unknown one.

    Refused and not defaulted: a typo in governance.yml would otherwise send
    every alert to whichever channel happened to be first, and nothing in the
    log would say so.
    """
    if name not in _CHANNELS:
        raise ValueError(
            "notifications.channel is %r; known channels are %s. Another "
            "channel (mail, Slack) plugs into the same interface -- a function "
            "taking (payload, settings) -- and is declared here."
            % (name, ", ".join(sorted(_CHANNELS))))
    return _CHANNELS[name]


# --- the lifecycle ------------------------------------------------------------

def raise_alerts(conn) -> int:
    """Raise an alert for every flagged score that has none. Returns the count.

    Lot: B3-N5.
    Competency: B32-C3.
    Covers: B32-EI2-04, B32-EC5-04.
    """
    raised = db.execute_file(conn, _RAISE_SQL)
    if raised:
        log.info("%d alerte(s) levee(s)", raised)
    return raised


def window(conn) -> dict:
    """Notifications of the last rolling 24 hours, and what is waiting."""
    notified, pending, failed, total = db.query_file(conn, _WINDOW_SQL)[0]
    return {"notified_24h": notified, "pending": pending,
            "pending_failed": failed, "total": total}


def budget(conn, capacity: int) -> int:
    """How many notifications may still go out in this rolling 24 hours."""
    return max(0, capacity - window(conn)["notified_24h"])


def _pending(conn, limit: int) -> list[_Alert]:
    rows = db.query_file(conn, _PENDING_SQL, limit=limit)
    return [_to_alert(row) for row in rows]


def notify(conn, settings, now_budget: int | None = None) -> dict:
    """Notify what is waiting, within the declared capacity.

    Commits after each successful send: it
    bounds a crash to at most one duplicated notification instead of re-sending
    everything the run had already delivered.

    Lot: B3-N5.
    Competency: B32-C3, B32-C4.
    Covers: B32-EI2-04, B32-EC3-02, B32-EC4-03.
    """
    channel_name = settings.alert_channel
    send = channel_of(channel_name)
    external = channel_name not in ("log", "file")

    state = window(conn)
    allowance = (now_budget if now_budget is not None
                 else max(0, settings.alert_capacity_per_day
                          - state["notified_24h"]))

    report = {"sent": 0, "failed": 0, "channel": channel_name,
              "pending_before": state["pending"],
              "pending_failed": state["pending_failed"],
              "notified_24h": state["notified_24h"],
              "capacity": settings.alert_capacity_per_day,
              "withheld": 0}

    if not state["pending"]:
        return report

    if allowance <= 0:
        report["withheld"] = state["pending"]
        log.error(
            "PLAFOND DE CAPACITE ATTEINT : %d notification(s) sur les 24 "
            "dernieres heures pour une capacite declaree de %d. %d alerte(s) "
            "restent LEVEES mais NON notifiees. Ce n'est pas une panne du "
            "canal : c'est la politique de capacite qui s'applique, et un "
            "volume a ce niveau signale un seuil mal place ou un "
            "reentrainement rate.",
            state["notified_24h"], settings.alert_capacity_per_day,
            state["pending"])
        return report

    waiting = _pending(conn, allowance)
    report["withheld"] = max(0, state["pending"] - len(waiting))

    for alert in waiting:
        payload = alert.payload(settings.forbidden_fields, external=external)
        try:
            send(payload, settings)
        except Exception as problem:            # noqa: BLE001
            # The alert stays raised with notified_at null: the next run picks
            # it up. Counted, not logged one by one -- 1,440 runs a day would
            # make one stuck alert unreadable.
            db.execute_file(conn, _FAILURE_SQL, txn_id=alert.txn_id,
                            reason="%s: %s" % (type(problem).__name__, problem))
            conn.commit()
            report["failed"] += 1
            continue
        db.execute_file(conn, _MARK_SQL, txn_id=alert.txn_id,
                        channel=channel_name)
        conn.commit()
        report["sent"] += 1

    return report


def render(report: dict) -> str:
    """One line per run, never one per alert."""
    parts = ["canal %s" % report["channel"],
             "%d notifiee(s)" % report["sent"]]
    if report["failed"]:
        parts.append("%d en echec" % report["failed"])
    if report["withheld"]:
        parts.append("%d retenue(s) par le plafond" % report["withheld"])
    if report["pending_failed"]:
        parts.append("%d en attente avaient deja echoue"
                     % report["pending_failed"])
    parts.append("%d/%d sur 24 h" % (report["notified_24h"] + report["sent"],
                                     report["capacity"]))
    return ", ".join(parts)
