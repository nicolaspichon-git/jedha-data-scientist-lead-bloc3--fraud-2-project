"""The batch identifier: what makes a retry harmless (B32-EC5-04).

Block: B3.
Lot: B3-L1.
Competency: B32-C2, B32-C5.
Covers: B32-EC5-04.
"""
import uuid

from fraud import raw

RUN = "manual__2026-11-15T20:00:00+00:00"


def test_a_run_always_yields_the_same_batch_id():
    """A retried task must not ingest the same lines twice."""
    assert raw.batch_id_for(RUN, dag_id="dag_ingest") == \
        raw.batch_id_for(RUN, dag_id="dag_ingest")


def test_two_run_ids_yield_different_batch_ids():
    a = raw.batch_id_for("manual__2026-11-15T20:00:00+00:00", dag_id="dag_ingest")
    b = raw.batch_id_for("manual__2026-11-15T21:00:00+00:00", dag_id="dag_ingest")
    assert a != b


def test_the_same_run_id_in_two_dags_yields_two_batches():
    """B32-L3, 21 December 2026: a run_id is unique within its DAG only --
    scheduled__<date> names a run of every DAG scheduled at that instant."""
    run = "scheduled__2026-12-16T05:00:00+00:00"
    assert raw.batch_id_for(run, dag_id="dag_ingest") != \
        raw.batch_id_for(run, dag_id="dag_load_history")


def test_the_dag_cannot_be_forgotten_nor_swapped():
    import pytest
    with pytest.raises(TypeError):
        raw.batch_id_for(RUN)                               # noqa
    with pytest.raises(TypeError):
        raw.batch_id_for(RUN, "dag_ingest")                 # noqa


def test_the_batch_id_is_a_uuid():
    assert isinstance(raw.batch_id_for("whatever", dag_id="d"), uuid.UUID)


def test_the_derivation_is_stable_across_processes():
    """Pinned value: changing it again would make a retried run write a second
    batch. Changed once, on 21 December 2026, to carry the DAG (B32-L3); the
    batches written before keep their stored identifier."""
    assert str(raw.batch_id_for(RUN, dag_id="dag_ingest")) == \
        str(uuid.uuid5(raw._NAMESPACE,
                       "fraud-detection:raw:dag_ingest:" + RUN))
