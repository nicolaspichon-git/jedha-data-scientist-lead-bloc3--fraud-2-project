"""The Discord webhook channel of both audiences (B32-L3), without a network.

Block: B3.
Lot: B32-L3.
Competency: B32-C3, B32-C4.
Covers: B32-EI2-04, B32-EC4-03, B32-EC4-06.

What is checked here is what a live test cannot show: that the URL -- a
secret -- never reaches an error, that a failed post writes nothing, that a
message holds nothing the payload guard did not let through, and that the two
audiences post to two different webhooks.
"""
from __future__ import annotations

import datetime as dt
import json
import types

import pytest
import requests
import yaml

from fraud import config, health, notify

FORBIDDEN = config._forbidden_fields(yaml.safe_load(
    config.governance_path().read_text(encoding="utf-8"))["personal_data"])

FRAUD_URL = "https://discord.com/api/webhooks/111/secret-fraud-token"
OPS_URL = "https://discord.com/api/webhooks/222/secret-ops-token"


class _Answer:
    def __init__(self, status, body=None, headers=None):
        self.status_code = status
        self._body = body
        self.headers = headers or {}

    def json(self):
        if self._body is None:
            raise ValueError("no body")
        return self._body


class _Session:
    """Answers in order, and remembers what was posted where."""

    def __init__(self, *answers):
        self.answers = list(answers)
        self.posts = []

    def post(self, url, json=None, timeout=None):
        self.posts.append({"url": url, "json": json, "timeout": timeout})
        answer = self.answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer


def _settings(tmp_path, fraud_url=FRAUD_URL, ops_url=OPS_URL):
    return types.SimpleNamespace(
        fraud_webhook_url=fraud_url, ops_webhook_url=ops_url,
        webhook_timeout_s=10.0,
        alert_file=str(tmp_path / "frauds" / "frauds.jsonl"),
        ops_file=str(tmp_path / "ops" / "ops.jsonl"),
        forbidden_fields=FORBIDDEN)


def _fraud_payload():
    alert = notify._Alert(
        txn_id="abc123-r0", score=0.97, threshold=0.62, model_version="7",
        raised_at=dt.datetime(2026, 12, 14, 8, 13, tzinfo=dt.timezone.utc),
        attempts=0,
        txn_ts=dt.datetime(2026, 12, 14, 8, 12, 3, tzinfo=dt.timezone.utc),
        merchant="fraud_Kirlin and Sons", category="shopping_net", amt=1204.5)
    return alert.payload(FORBIDDEN, external=True)


def _ops_payload(became=health.ALERT):
    transition = health.Transition("freshness", became,
                                   "derniere execution reussie il y a 12 min")
    return health.payload_of(transition, {
        "run_id": "scheduled__2026-12-14T08:15:00+00:00",
        "dag_id": "dag_ingest", "window_minutes": 60,
        "facts": {"runs_ended": 48}}, FORBIDDEN)


@pytest.fixture
def capture(monkeypatch):
    """Route requests.post to a session the test controls."""
    def install(*answers):
        session = _Session(*answers)
        monkeypatch.setattr(notify.requests, "post", session.post)
        return session
    return install


# --- the post itself ----------------------------------------------------------

def test_a_post_sends_the_content_and_mentions_nobody():
    session = _Session(_Answer(204))
    notify.post_webhook(FRAUD_URL, "bonjour @everyone", 10.0, session=session)
    sent = session.posts[0]
    assert sent["url"] == FRAUD_URL
    assert sent["json"]["content"] == "bonjour @everyone"
    # A merchant name holding @everyone must not page the whole server.
    assert sent["json"]["allowed_mentions"] == {"parse": []}
    assert sent["timeout"] == 10.0


def test_a_long_message_is_cut_to_what_discord_accepts():
    session = _Session(_Answer(204))
    notify.post_webhook(FRAUD_URL, "x" * 5000, 10.0, session=session)
    assert len(session.posts[0]["json"]["content"]) == notify._WEBHOOK_MAX_CHARS


def test_no_url_is_refused_with_the_fix():
    with pytest.raises(notify.WebhookError, match="FRAUDS_WEBHOOK_URL"):
        notify.post_webhook("", "x", 10.0, session=_Session())


def test_a_refusal_names_the_status_and_not_the_url():
    session = _Session(_Answer(404))
    with pytest.raises(notify.WebhookError) as raised:
        notify.post_webhook(FRAUD_URL, "x", 10.0, session=session)
    assert "404" in str(raised.value)
    assert "secret" not in str(raised.value)


def test_a_network_error_never_carries_the_url():
    """requests writes the URL into its exceptions. The error raised here, its
    text and its chain, must not hold it: the text goes to fd_alerts.last_error
    and the traceback to the task log."""
    problem = requests.ConnectionError(
        "HTTPSConnectionPool: Max retries exceeded with url: %s" % FRAUD_URL)
    session = _Session(problem)
    with pytest.raises(notify.WebhookError) as raised:
        notify.post_webhook(FRAUD_URL, "x", 10.0, session=session)
    assert "secret" not in str(raised.value)
    assert "ConnectionError" in str(raised.value)
    assert raised.value.__cause__ is None
    assert raised.value.__suppress_context__


def test_a_short_429_is_waited_once_then_sent():
    waited = []
    session = _Session(_Answer(429, {"retry_after": 0.8}), _Answer(204))
    notify.post_webhook(FRAUD_URL, "x", 10.0, session=session,
                        sleep=waited.append)
    assert waited == [0.8]
    assert len(session.posts) == 2


def test_a_long_429_fails_and_leaves_the_retry_to_the_next_run():
    waited = []
    session = _Session(_Answer(429, {"retry_after": 30}))
    with pytest.raises(notify.WebhookError, match="429"):
        notify.post_webhook(FRAUD_URL, "x", 10.0, session=session,
                            sleep=waited.append)
    assert waited == []


def test_a_second_429_is_not_waited_again():
    session = _Session(_Answer(429, {"retry_after": 1}),
                       _Answer(429, {"retry_after": 1}))
    with pytest.raises(notify.WebhookError, match="429"):
        notify.post_webhook(FRAUD_URL, "x", 10.0, session=session,
                            sleep=lambda _: None)
    assert len(session.posts) == 2


def test_the_wait_falls_back_on_the_header():
    answer = _Answer(429, None, {"Retry-After": "2"})
    assert notify._retry_after(answer) == 2.0
    assert notify._retry_after(_Answer(429)) is None


# --- the analyst's channel ----------------------------------------------------

def test_the_webhook_is_a_declared_channel_of_both_audiences():
    assert notify.channel_of("webhook") is notify._send_webhook
    assert health.channel_of("webhook") is health._send_webhook


def test_the_fraud_message_holds_the_triage_facts():
    text = notify._fraud_message(_fraud_payload())
    for fact in ("0.97", "0.62", "fraud_Kirlin and Sons", "shopping_net",
                 "1204.50", "abc123-r0", "2026-12-14 08:12:03 UTC"):
        assert fact in text


def test_the_fraud_message_is_built_from_the_external_payload_only():
    """The message reads the payload, which the guard has already filtered:
    nothing personal can reach Discord without going through Alert.payload."""
    payload = _fraud_payload()
    assert "client_key" not in payload
    assert set(payload) == set(notify._EXTERNAL_FIELDS)


def test_the_analyst_post_goes_to_the_fraud_webhook_then_the_file(
        tmp_path, capture):
    session = capture(_Answer(204))
    settings = _settings(tmp_path)
    notify._send_webhook(_fraud_payload(), settings)
    assert session.posts[0]["url"] == FRAUD_URL
    lines = open(settings.alert_file, encoding="utf-8").read().splitlines()
    assert json.loads(lines[0])["txn_id"] == "abc123-r0"


def test_a_failed_post_writes_no_line(tmp_path, capture):
    """The file is the journal of what WENT OUT: a failed post writes nothing,
    or the retry at the next run would leave two lines for one message."""
    capture(_Answer(500))
    settings = _settings(tmp_path)
    with pytest.raises(notify.WebhookError):
        notify._send_webhook(_fraud_payload(), settings)
    assert not (tmp_path / "frauds" / "frauds.jsonl").exists()


def test_a_failed_post_is_recorded_without_the_url(monkeypatch):
    """The lifecycle stores the exception's text in fd_alerts.last_error."""
    recorded = []

    def execute_file(conn, name, **params):
        recorded.append((name, params))
        return 0

    monkeypatch.setattr(notify.db, "execute_file", execute_file)
    monkeypatch.setattr(notify, "window", lambda conn: {
        "notified_24h": 0, "pending": 1, "pending_failed": 0, "total": 1})
    alert = notify._Alert("abc123-r0", 0.97, 0.62, "7", None, 0,
                          dt.datetime(2026, 12, 14, tzinfo=dt.timezone.utc),
                          "m", "c", 10.0)
    monkeypatch.setattr(notify, "_pending", lambda conn, limit: [alert])

    def refused(*args, **kwargs):
        raise requests.ConnectionError("Max retries with url: %s" % FRAUD_URL)

    monkeypatch.setattr(notify.requests, "post", refused)
    settings = types.SimpleNamespace(
        alert_channel="webhook", alert_capacity_per_day=60,
        fraud_webhook_url=FRAUD_URL, webhook_timeout_s=10.0,
        alert_file="/nonexistent/never-written.jsonl",
        forbidden_fields=FORBIDDEN)
    conn = types.SimpleNamespace(commit=lambda: None)
    report = notify.notify(conn, settings)
    assert report["failed"] == 1 and report["sent"] == 0
    reasons = [p["reason"] for name, p in recorded if name == notify._FAILURE_SQL]
    assert reasons and all("secret" not in reason for reason in reasons)


# --- the pipeline owner's channel ---------------------------------------------

def test_the_ops_message_names_the_control_and_the_direction():
    alert = health._ops_message(_ops_payload(health.ALERT))
    back = health._ops_message(_ops_payload(health.OK))
    assert "Fraîcheur de l'ingestion" in alert and "alerte" in alert
    assert "retour à la normale" in back
    assert "dag_ingest" in alert


def test_the_ops_post_goes_to_the_ops_webhook_then_the_file(tmp_path, capture):
    session = capture(_Answer(204))
    settings = _settings(tmp_path)
    health._send_webhook(_ops_payload(), settings)
    assert session.posts[0]["url"] == OPS_URL
    line = json.loads(open(settings.ops_file, encoding="utf-8").readline())
    assert line["control"] == "freshness"


def test_the_two_audiences_never_share_a_webhook(tmp_path, capture):
    session = capture(_Answer(204), _Answer(204))
    settings = _settings(tmp_path)
    notify._send_webhook(_fraud_payload(), settings)
    health._send_webhook(_ops_payload(), settings)
    assert [post["url"] for post in session.posts] == [FRAUD_URL, OPS_URL]


# --- the configuration --------------------------------------------------------

def test_governance_declares_the_webhook_for_both_audiences():
    settings = config.load()
    assert settings.alert_channel == "webhook"
    assert settings.ops_channel == "webhook"
    assert settings.webhook_timeout_s > 0


def test_one_webhook_for_both_audiences_is_refused():
    with pytest.raises(ValueError, match="distinct"):
        config._distinct_webhooks(FRAUD_URL, FRAUD_URL)
    assert config._distinct_webhooks(FRAUD_URL, OPS_URL) == OPS_URL
    assert config._distinct_webhooks("", "") == ""


def test_the_urls_come_from_the_environment_and_are_never_shown(monkeypatch):
    monkeypatch.setenv("FRAUDS_WEBHOOK_URL", FRAUD_URL)
    monkeypatch.setenv("OPS_WEBHOOK_URL", OPS_URL)
    settings = config.load()
    assert settings.fraud_webhook_url == FRAUD_URL
    assert settings.ops_webhook_url == OPS_URL
    shown = json.dumps(settings.redacted())
    assert "secret" not in shown and "<set>" in shown


def test_a_timeout_must_be_positive():
    with pytest.raises(ValueError, match="positive"):
        config._timeout(0, "notifications.webhook_timeout_seconds")
