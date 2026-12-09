"""Collecting the stream. No network, no database: the decode, the text
contract, the clock bound and the failure handling are all pure.

The payload used throughout is a REAL response, observed on 2026-11-16."""
import json

import pytest

from fraud import checks, stream

# A real body, with the names replaced: the shape is what matters here, and a
# test file in the repository has no business carrying someone's address.
COLUMNS = ["cc_num", "merchant", "category", "amt", "first", "last", "gender",
           "street", "city", "state", "zip", "lat", "long", "city_pop", "job",
           "dob", "trans_num", "merch_lat", "merch_long", "is_fraud",
           "current_time"]
VALUES = [4777065439639721, "fraud_Schmeler and Price", "shopping_net", 106.96,
          "A", "B", "M", "1 rue", "Oaks", "PA", 19456, 40.1334, -75.4536, 737,
          "Job", "1987-04-24", "6f867781597c53009e68655f5cab70aa", 39.675388,
          -76.184247, 0, 1794792372826]

# The longest card measured in the source. 2**53 = 9007199254740992, so this
# one does NOT fit a float64.
LONG_CARD = 4992346398065154184


def body(columns=None, values=None, index=436602, rows=None):
    """A double-encoded body, as the API really sends."""
    inner = {"columns": list(columns or COLUMNS),
             "index": [index] * len(rows if rows is not None else [0]),
             "data": rows if rows is not None else [list(values or VALUES)]}
    return json.dumps(json.dumps(inner))


def decode(text):
    """One row, through the multi-row decoder of the `since` contract."""
    columns, rows = stream.decode_rows(text)
    assert len(rows) == 1, rows
    return columns, rows[0]


def read_reading(text, our_ms, latency, since_ms=None):
    return stream.read_readings(text, our_ms, latency, since_ms)[0]


# --- the double decode ----------------------------------------------------

def test_a_double_encoded_body_decodes():
    """Measured on 57 responses: always a JSON string holding JSON."""
    columns, values = decode(body())
    assert "cc_num" in columns
    assert len(columns) == len(values)


def test_a_single_decode_would_have_given_characters():
    """The defect this guards against: json.loads once yields a string, and
    indexing it returns characters instead of fields."""
    once = json.loads(body())
    assert isinstance(once, str)


def test_a_single_encoded_body_is_accepted_not_refused():
    """Not what the API does today. If its shape changed, a single decode would
    be correct, and refusing it would be the wrong answer."""
    inner = json.dumps({"columns": COLUMNS, "index": [1], "data": [VALUES]})
    columns, values = decode(inner)
    assert len(columns) == len(values)


def test_a_body_that_is_not_json_is_refused():
    with pytest.raises(ValueError, match="not JSON"):
        decode("<html>503 Service Unavailable</html>")


# --- the alignment check, THE one that matters ----------------------------

def test_misaligned_columns_and_values_are_refused():
    """A misalignment would put an amount in the category column and nothing
    would raise. It is refused rather than truncated."""
    with pytest.raises(ValueError, match="misaligned row"):
        decode(body(columns=COLUMNS[:-1]))


def test_a_payload_with_two_rows_gives_two_rows():
    """The `since` contract: 0 to n rows a response (B32-L1B)."""
    columns, rows = stream.decode_rows(body(rows=[VALUES, VALUES]))
    assert len(rows) == 2 and all(len(r) == len(columns) for r in rows)


def test_an_empty_payload_gives_no_row():
    columns, rows = stream.decode_rows(body(rows=[]))
    assert rows == [] and "cc_num" in columns


def test_a_payload_without_columns_is_refused():
    with pytest.raises(ValueError, match="no columns/data pair"):
        decode(json.dumps(json.dumps({"data": [VALUES]})))


# --- every value is text --------------------------------------------------

def test_every_value_comes_out_as_text():
    """B3-S1's contract for the CSV, applied to the stream: both sources reach the
    raw zone in the same shape."""
    row = stream.to_row(*decode(body()))
    assert all(isinstance(v, str) for v in row.values())


def test_a_nineteen_digit_card_crosses_intact():
    """THE criterion of this lot. 7 of the 924 cards exceed 2**53; through a
    float, 4992346398065154184 becomes 4992346398065154048 -- a different
    client_key, therefore a different cardholder, therefore history features
    computed against an empty past."""
    values = list(VALUES)
    values[COLUMNS.index("cc_num")] = LONG_CARD
    row = stream.to_row(*decode(body(values=values)))
    assert row["cc_num"] == "4992346398065154184"
    assert int(row["cc_num"]) == LONG_CARD
    assert LONG_CARD > 2 ** 53          # the premise of the test itself


def test_the_float_path_would_have_lost_digits():
    """Stated as a test so the risk is not taken on trust."""
    assert int(float(LONG_CARD)) != LONG_CARD
    assert int(float(LONG_CARD)) == 4992346398065154048


def test_an_amount_keeps_its_decimals_as_text():
    row = stream.to_row(*decode(body()))
    assert row["amt"] == "106.96"


def test_the_source_index_is_carried_as_a_field():
    row = stream.to_row(*decode(body(index=436602)))
    assert row["index"] == "436602"


# --- the Reading ----------------------------------------------------------

def reading(server_ms=1794792372826, our_ms=1794792367000, latency=5.8,
            values=None):
    return read_reading(
        body(values=values or _with_time(server_ms)), our_ms, latency)


def _with_time(server_ms):
    values = list(VALUES)
    values[COLUMNS.index("current_time")] = server_ms
    return values


def test_current_time_is_read_as_milliseconds():
    """Read as seconds it is out of range; as microseconds it lands in 1970."""
    assert reading().server_time().year == 2026
    assert reading().server_time().isoformat().startswith("2026-11-16T01:26")


def test_the_clock_gap_is_the_server_stamp_less_ours():
    assert reading(server_ms=1_000_000, our_ms=994_000).clock_gap_s == 6.0


def test_a_response_without_current_time_is_refused():
    values = list(VALUES)
    values[COLUMNS.index("current_time")] = None
    with pytest.raises(ValueError, match="no current_time"):
        read_reading(body(values=values), 0, 0.0)


def test_a_current_time_that_is_not_an_integer_is_refused():
    values = list(VALUES)
    values[COLUMNS.index("current_time")] = "hier"
    with pytest.raises(ValueError, match="not an integer"):
        read_reading(body(values=values), 0, 0.0)


# --- the clock bound, now in checks.py -----------------------------------

def clock_rejects(server_ms, our_ms, latency, tolerance=120):
    r = reading(server_ms=server_ms, our_ms=our_ms, latency=latency)
    return checks.check_clock(r.row, 1, r.our_ms, r.latency_s, tolerance)


def test_a_gap_of_the_order_of_the_latency_is_plausible():
    """Measured median in B3-N0: +5.1 s, which IS the latency -- the server stamps
    when it answers, we when we call."""
    assert clock_rejects(1_000_000, 994_200, 5.8) == []


def test_the_measured_818_second_gap_is_refused():
    """The real anomaly of 2026-11-16, call 55 of 60."""
    rejects = clock_rejects(1_818_400, 1_000_000, 7.5)
    assert len(rejects) == 1
    assert rejects[0].reason_code == checks.CLOCK_IMPLAUSIBLE
    assert "818 s after our call" in rejects[0].reason_detail


def test_a_timestamp_long_before_our_call_is_normal_under_since():
    """The catch-up delivers days of rows: only since bounds them below."""
    assert clock_rejects(1_000_000, 1_300_000, 5.0) == []


def test_the_bound_does_not_attribute_a_cause():
    """The 818 s gap was our own suspended process, not the server. The remedy
    is the same either way, so the reason names neither."""
    detail = clock_rejects(1_818_400, 1_000_000, 7.5)[0].reason_detail.lower()
    assert "server" not in detail and "suspend" not in detail


def test_the_rule_lives_in_one_place_only():
    """stream.py carried its own copy for an hour. One rule, one place."""
    assert not hasattr(stream, "clock_implausible")


# --- validation under the stream profile ---------------------------------

def test_a_valid_reading_is_accepted():
    accepted, items = stream.validate([reading()], 50_000, 120)
    assert len(accepted) == 1 and items == []


def test_the_absent_trans_date_trans_time_is_not_a_defect_here():
    """It is mandatory on the CSV and absent by design on the stream. The
    validation is parameterised by the SOURCE, not by the absence."""
    accepted, _ = stream.validate([reading()], 50_000, 120)
    assert accepted
    assert "trans_date_trans_time" not in accepted[0].row


def test_the_same_trans_num_twice_is_a_duplicate_under_the_since_contract():
    """Decision 1c of B32-L1B: the producer suffixes every replay cycle, so a
    trans_num names ONE event and a second copy in a batch is a duplicate."""
    accepted, items = stream.validate([reading(), reading()], 50_000, 120)
    assert len(accepted) == 1
    assert [[r.reason_code for r in rej] for _, _, rej in items] == [
        [checks.DUPLICATE_TXN_ID]]


def test_an_implausible_clock_sends_the_reading_to_quarantine():
    r = reading(server_ms=1_818_400, our_ms=1_000_000, latency=7.5)
    accepted, items = stream.validate([r], 50_000, 120)
    assert accepted == []
    codes = [x.reason_code for _, _, rejects in items for x in rejects]
    assert checks.CLOCK_IMPLAUSIBLE in codes


def test_an_implausible_amount_sends_the_reading_to_quarantine():
    values = list(VALUES)
    values[COLUMNS.index("amt")] = 99_999_999
    r = read_reading(body(values=values), 1794792367000, 5.8)
    accepted, items = stream.validate([r], 50_000, 120)
    assert accepted == []
    codes = [x.reason_code for _, _, rejects in items for x in rejects]
    assert checks.AMT_IMPLAUSIBLE in codes


def test_the_reasons_point_at_the_rank_that_caused_them():
    good, bad = reading(), reading(server_ms=1_818_400, our_ms=1_000_000,
                                   latency=7.5)
    accepted, items = stream.validate([good, bad], 50_000, 120)
    assert len(accepted) == 1
    assert [rank for rank, _, _ in items] == [2]


def test_the_items_are_the_shape_quarantine_write_consumes():
    """(line_no, payload, rejects) -- the writer B3-S1 already has, unmodified."""
    _, items = stream.validate(
        [reading(server_ms=1_818_400, our_ms=1_000_000, latency=7.5)],
        50_000, 120)
    rank, payload, rejects = items[0]
    assert isinstance(rank, int)
    assert "row" in payload and "trans_num" in payload
    assert rejects and hasattr(rejects[0], "reason_code")


def test_the_ranks_are_the_same_in_all_three_tables():
    """The raw zone, the quarantine and fd_transactions must speak about the
    same record by the same number."""
    readings = [reading(), reading()]
    assert [rank for rank, _ in stream.valid_records(readings)] == [1, 2]


# --- what goes to the raw zone -------------------------------------------

def test_the_payload_carries_the_row_and_the_provenance():
    payload = reading().as_payload()
    assert set(payload) == {"row", "source_index", "trans_num", "server_ms",
                            "our_ms", "latency_ms"}
    assert payload["row"]["cc_num"] == "4777065439639721"


def test_the_payload_is_json_serialisable():
    """It is written to a jsonb column."""
    assert json.loads(json.dumps(reading().as_payload()))


def test_the_payload_keeps_the_nominative_fields():
    """The raw zone holds what arrived. Minimisation happens in B3-L3, under a role
    that cannot read this table."""
    payload = reading().as_payload()
    assert "first" in payload["row"] and "street" in payload["row"]


# --- the event identity, which is not the record's own -------------------

def test_two_cycles_of_the_same_source_row_get_distinct_ids():
    """THE defect the time once guarded against: the same source row served
    twice must not collide on fd_transactions' primary key, where ON CONFLICT
    DO NOTHING would drop the second silently. The producer's cycle suffix now
    keeps them apart (B32-L1B, decision 1c)."""
    from fraud import transform

    first = {"trans_num": "abc-r0", "current_time": "1794792372826",
             "cc_num": "4777065439639721", "merchant": "m",
             "category": "shopping_net", "amt": "106.96", "is_fraud": "0"}
    second = dict(first, trans_num="abc-r1", current_time="1802654772826")
    pepper = "x" * 32
    a = transform.to_transaction(first, pepper, checks.STREAM_PROFILE)
    b = transform.to_transaction(second, pepper, checks.STREAM_PROFILE)
    assert a["txn_id"] != b["txn_id"]


def test_the_same_event_read_twice_keeps_one_id():
    """The identifier no longer depends on current_time: the trans_num received
    is the event, as decision 1c set it."""
    record = {"trans_num": "abc-r0", "current_time": "1794792372826"}
    later = dict(record, current_time="1794792372999")
    assert checks.STREAM_PROFILE.event_id(record) \
        == checks.STREAM_PROFILE.event_id(later) == "abc-r0"


def test_the_csv_profile_still_keys_on_trans_num_alone():
    """B3-S1 is unchanged: one line, one transaction."""
    record = {"trans_num": "abc", "trans_date_trans_time": "2020-06-21 12:14:25"}
    assert checks.CSV_PROFILE.event_id(record) == "abc"


def test_the_event_id_is_the_trans_num_received():
    """Readable, not hashed: it says which source row and which replay cycle."""
    record = {"trans_num": "abc-r0", "current_time": "1794792372826"}
    assert checks.STREAM_PROFILE.event_id(record) == "abc-r0"


def test_a_profile_that_adds_the_time_still_refuses_to_truncate():
    """The switch remains for a source that would need it, with its refusal."""
    import dataclasses
    timed = dataclasses.replace(checks.STREAM_PROFILE,
                                event_id_includes_time=True)
    assert timed.event_id({"trans_num": "a", "current_time": "5"}) == "a:5"
    with pytest.raises(ValueError, match="current_time"):
        timed.event_id({"trans_num": "a"})


def test_transform_and_truth_derive_the_same_id():
    """The foreign key from fd_ground_truth to fd_transactions is on txn_id, so
    two derivations would break every verdict of the stream."""
    import datetime as dt

    from fraud import transform, truth

    record = {"trans_num": "abc", "current_time": "1794792372826",
              "cc_num": "4777065439639721", "merchant": "m",
              "category": "shopping_net", "amt": "106.96", "is_fraud": "0"}
    typed = transform.to_transaction(record, "x" * 32, checks.STREAM_PROFILE)
    verdict = truth.to_ground_truth(record, dt.timedelta(days=30), "stream",
                                    checks.STREAM_PROFILE)
    assert typed["txn_id"] == verdict["txn_id"]
    assert typed["txn_ts"] == verdict["txn_ts"]


def test_a_stream_record_no_longer_raises_on_its_timestamp():
    """Hard-coded to trans_date_trans_time, to_transaction raised on every
    stream record."""
    from fraud import transform

    record = {"trans_num": "abc", "current_time": "1794792372826",
              "cc_num": "4777065439639721", "merchant": "m",
              "category": "shopping_net", "amt": "106.96", "is_fraud": "0"}
    typed = transform.to_transaction(record, "x" * 32, checks.STREAM_PROFILE)
    assert typed["txn_ts"].year == 2026


def test_the_error_names_the_field_it_could_not_read():
    from fraud import transform

    with pytest.raises(ValueError, match="current_time"):
        transform.to_transaction({"trans_num": "a", "current_time": "hier",
                                  "cc_num": "1", "merchant": "m",
                                  "category": "c", "amt": "1"},
                                 "x" * 32, checks.STREAM_PROFILE)


# --- les deux portes de la validation doivent rendre le meme verdict ----------

def _with_amount(amount):
    values = list(VALUES)
    values[COLUMNS.index("amt")] = amount
    values[COLUMNS.index("current_time")] = 1794792372826
    return values


def test_the_two_validation_doors_agree():
    """THE test that keeps the two adapters honest.

    validate() works on Readings held in memory, validate_raw() on the
    envelopes the raw zone gives back -- two shapes, one rule. B3-N7's first draft
    had the DAG call checks.validate_batch alone, which dropped the clock bound
    while the manual runner kept it: the pipeline validated differently
    depending on which door the record came through.
    """
    readings = [reading(), reading(values=_with_amount("beaucoup"))]

    accepted, items = stream.validate(readings, 5000.0, 120.0)
    envelopes = [(rank, r.as_payload())
                 for rank, r in enumerate(readings, start=1)]
    raw_accepted, raw_items = stream.validate_raw(envelopes, 5000.0, 120.0)

    assert len(accepted) == len(raw_accepted)
    assert len(items) == len(raw_items)
    # The same lines, with the same coded reasons, in the same order.
    assert [line for line, _, _ in items] == [line for line, _, _ in raw_items]
    for (_, _, left), (_, _, right) in zip(items, raw_items):
        assert [r.reason_code for r in left] == [r.reason_code for r in right]


def test_the_raw_door_applies_the_clock_bound():
    """Not merely the field rules: a reading whose clock is implausible must be
    quarantined whichever door it came through."""
    envelope = reading().as_payload()
    # Our clock half an hour behind the server's: beyond any sane tolerance.
    envelope["our_ms"] = envelope["server_ms"] - 1_800_000
    _, items = stream.validate_raw([(1, envelope)], 5000.0, 120.0)
    assert items
    assert any(r.reason_code == checks.CLOCK_IMPLAUSIBLE
               for _, _, rejects in items for r in rejects)


def test_the_raw_door_stores_the_envelope_with_the_reason():
    """As validate() does: a quarantined line reads without joining anything."""
    envelope = reading(values=_with_amount("beaucoup")).as_payload()
    _, items = stream.validate_raw([(7, envelope)], 5000.0, 120.0)
    assert items[0][0] == 7
    assert items[0][1] is envelope



# --- the budget of the whole poll (18 November 2026) ----------------------------
#
# The Space stopped answering, five calls of 35 s exceeded dag_ingest's
# two-minute dagrun_timeout, and every run was killed by a SIGTERM before poll
# could record one failure. The bound itself is tested with fetch_since, in
# tests/test_fetch_since.py; these hold the declaration.

from pathlib import Path  # noqa: E402


def test_the_budget_fits_inside_the_dagrun_timeout():
    """The point of the budget. A run took 47 s at worst in B3-S3's measurements,
    polling included; the budget must leave the tasks after poll their time."""
    import re

    import yaml
    root = Path(__file__).resolve().parents[1]
    realtime = yaml.safe_load((root / "governance.yml").read_text(
        encoding="utf-8"))["realtime"]
    dag = (root / "airflow" / "dags" / "dag_ingest.py").read_text(encoding="utf-8")
    minutes = int(re.search(r"dagrun_timeout=dt\.timedelta\(minutes=(\d+)\)",
                            dag).group(1))
    assert realtime["poll_budget_seconds"] + 47 <= 60 * minutes
    assert realtime["poll_budget_seconds"] >= realtime["timeout_seconds"]
    assert "budget_s=settings.poll_budget_s" in dag


def test_a_budget_below_one_call_is_refused():
    from fraud import config
    with pytest.raises(ValueError, match="poll_budget_seconds"):
        config._poll_budget(20, 35)
