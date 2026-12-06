"""Unit & integration tests for Kafka Event Simulator, Controller, and Consumer."""

from __future__ import annotations

from collections import namedtuple
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import patch

import pandas as pd
import pytest
from sqlalchemy import create_engine, text

from depi_project.streaming.common import (
    SIMULATOR_TOPIC,
    SIM_AGG,
    SIM_MESSAGES,
    SIM_RUNS,
    ensure_simulator_objects,
)
from depi_project.streaming.consumer import transform_events_to_hourly_rows
from depi_project.streaming.producer import serialize_event_records
from depi_project.streaming.simulator_consumer import SimulatorConsumerService
from depi_project.streaming.simulator_controller import SimulatorController
from depi_project.streaming.simulator_state import (
    SimulationConflictError,
    SimulationValidationError,
    get_active_simulation,
    get_simulation_by_id,
    get_simulation_message_counts,
    request_pause_simulation,
    request_resume_simulation,
    request_start_simulation,
    request_stop_simulation,
    update_simulation_rate,
)


class _FakeFuture:
    def __init__(self, topic: str, partition: int, offset: int):
        self._meta = SimpleNamespace(topic=topic, partition=partition, offset=offset)

    def get(self, timeout=None):
        return self._meta


class _FakeKafkaProducer:
    """In-memory mock KafkaProducer preserving topic, key, value, and offsets."""

    def __init__(self, bootstrap_servers: str = "mock:9092"):
        self.bootstrap_servers = bootstrap_servers
        self.sent: list[dict] = []
        self.flushed = 0
        self.closed = False

    def send(self, topic: str, key: str, value: dict):
        offset = len(self.sent)
        self.sent.append({"topic": topic, "key": key, "value": value, "partition": 0, "offset": offset})
        return _FakeFuture(topic, 0, offset)

    def flush(self):
        self.flushed += 1

    def close(self):
        self.closed = True


class _FakeKafkaConsumer:
    """In-memory mock KafkaConsumer backed by a list of published records."""

    def __init__(self, records_queue: list[dict]):
        self.records_queue = records_queue
        self.commits = 0
        self.closed = False

    def poll(self, timeout_ms: int = 500, max_records: int = 200):
        if not self.records_queue:
            return {}
        batch = self.records_queue[:max_records]
        del self.records_queue[:max_records]
        tp = namedtuple("TopicPartition", ["topic", "partition"])(SIMULATOR_TOPIC, 0)
        msgs = [
            SimpleNamespace(
                offset=item["offset"],
                partition=item["partition"],
                value=item["value"],
            )
            for item in batch
        ]
        return {tp: msgs}

    def commit(self):
        self.commits += 1

    def close(self):
        self.closed = True


def _sample_events_df(start_id: int, count: int) -> pd.DataFrame:
    base = pd.Timestamp("2020-01-14T15:00:00Z")
    rows = []
    for i in range(count):
        eid = start_id + i
        rows.append(
            {
                "id": str(eid),
                "user_id": "100",
                "sequence_number": 1,
                "session_id": f"sess-{eid}",
                "created_at": base + pd.Timedelta(seconds=i * 10),
                "ip_address": "127.0.0.1",
                "city": "Austin",
                "state": "Texas",
                "postal_code": "78701",
                "browser": "Chrome",
                "traffic_source": "Adwords",
                "uri": "/cart",
                "event_type": "cart",
                "user_type": "Registered",
            }
        )
    return pd.DataFrame(rows)


def _mock_gold_dims():
    dim_date = pd.DataFrame(
        [{"date_key": 20200114, "full_date": datetime(2020, 1, 14).date()}]
    )
    dim_profile = pd.DataFrame(
        [
            {
                "event_profile_key": 7,
                "event_type": "cart",
                "browser": "Chrome",
                "traffic_source": "Adwords",
            }
        ]
    )
    return dim_date, dim_profile


class TestSimulatorPureTransformations:
    def test_serialize_tags_simulated_records_uniquely(self):
        df = _sample_events_df(100, 3)
        recs = serialize_event_records(df, simulated=True, simulation_id="sim-abc", cycle_number=2)
        assert len(recs) == 3
        assert recs[0]["is_simulated"] is True
        assert recs[0]["simulation_id"] == "sim-abc"
        assert recs[0]["cycle_number"] == 2
        assert recs[0]["message_id"] == "sim-abc:2:100"
        assert len({r["message_id"] for r in recs}) == 3

    def test_transform_events_reuses_gold_dimensions_and_rejects_unmatched(self):
        dim_date, dim_profile = _mock_gold_dims()
        df = _sample_events_df(1, 2)
        recs = serialize_event_records(df, simulated=True, simulation_id="sim-1")
        rows = transform_events_to_hourly_rows(recs, dim_date, dim_profile)
        assert rows == [{"date_key": 20200114, "hour": 15, "event_profile_key": 7, "event_count": 2}]

        bad_rec = dict(recs[0], event_type="unknown_bad_type")
        with pytest.raises(ValueError, match="event_profile_key"):
            transform_events_to_hourly_rows([bad_rec], dim_date, dim_profile)


class TestSimulatorControllerAndConsumerPostgresIntegration:
    """Tests controller/consumer lifecycle against PostgreSQL with mocked Kafka broker."""

    @pytest.fixture
    def clean_sim_run(self):
        from depi_project.dbconnection.connection import get_engine

        engine = get_engine()
        ensure_simulator_objects(engine)
        created_ids: list[str] = []

        # Ensure no leftover active run blocks isolated test execution
        active = get_active_simulation(engine)
        if active is not None:
            pytest.skip(f"Active simulation {active['simulation_id']} is running; skipping mutating test.")

        yield engine, created_ids

        if created_ids:
            with engine.begin() as conn:
                for sid in created_ids:
                    conn.execute(text(f"DELETE FROM {SIM_MESSAGES} WHERE simulation_id = :sid"), {"sid": sid})
                    conn.execute(text(f"DELETE FROM {SIM_RUNS} WHERE simulation_id = :sid"), {"sid": sid})

    def test_validation_and_concurrent_prevention(self, clean_sim_run):
        engine, created_ids = clean_sim_run
        with pytest.raises(SimulationValidationError, match="Sending rate"):
            request_start_simulation(engine, mode="continuous", sending_rate=0)
        with pytest.raises(SimulationValidationError, match="replay_limit"):
            request_start_simulation(engine, mode="manual", sending_rate=10, replay_limit=None)

        run1 = request_start_simulation(engine, mode="manual", sending_rate=10.0, replay_limit=5)
        created_ids.append(run1["simulation_id"])

        with pytest.raises(SimulationConflictError, match="already"):
            request_start_simulation(engine, mode="continuous", sending_rate=5.0)

        request_stop_simulation(engine, run1["simulation_id"])

    def test_manual_replay_pause_resume_checkpoint_and_consumer_dedup(self, clean_sim_run):
        engine, created_ids = clean_sim_run
        fake_producer = _FakeKafkaProducer()
        dataset = _sample_events_df(5000, 10)

        def fake_fetch(eng, cursor=None, limit=100, src_table="silver.events"):
            if cursor is None or cursor[1] is None:
                return dataset.iloc[:limit].copy()
            last_id = int(cursor[1])
            remaining = dataset[dataset["id"].astype(int) > last_id]
            return remaining.iloc[:limit].copy()

        run = request_start_simulation(engine, mode="manual", sending_rate=50.0, replay_limit=6)
        sid = run["simulation_id"]
        created_ids.append(sid)

        ctrl = SimulatorController(
            engine=engine,
            batch_cap=3,
            poll_interval=0.05,
            producer_factory=lambda _bs: fake_producer,
        )

        with patch("depi_project.streaming.simulator_controller.fetch_events_batch", side_effect=fake_fetch):
            # Tick 1 sends 3 of 6 events
            res1 = ctrl.run_once()
            assert res1["action"] == "sent"
            assert res1["sent_count"] == 3
            assert len(fake_producer.sent) == 3

            # Pause signal -> transitions to paused preserving checkpoint
            request_pause_simulation(engine, sid)
            res_pause = ctrl.run_once()
            assert res_pause["action"] == "paused"
            paused_run = get_simulation_by_id(engine, sid)
            assert paused_run["status"] == "paused"
            assert paused_run["last_event_id"] == "5002"

            # While paused, run_once does not publish
            res_wait = ctrl.run_once()
            assert res_wait["action"] == "paused_wait"
            assert len(fake_producer.sent) == 3

            # Update rate & Resume -> sends remaining 3 without replaying 5000..5002
            update_simulation_rate(engine, 100.0, sid)
            request_resume_simulation(engine, sid)
            res2 = ctrl.run_once()
            assert res2["action"] == "completed"
            assert res2["sent_count"] == 6
            sent_event_ids = [item["value"]["id"] for item in fake_producer.sent]
            assert sent_event_ids == ["5000", "5001", "5002", "5003", "5004", "5005"]

        # Verify Sent vs Consumed vs Processed before Consumer runs
        counts_before = get_simulation_message_counts(engine, sid)
        assert counts_before["total_sent_records"] == 6
        assert counts_before["total_consumed_records"] == 0
        assert counts_before["total_processed_records"] == 0

        # Snapshot stream.kafka_simulator_hourly before consumer runs so we can verify delta & restore
        with engine.connect() as conn:
            before_cnt = conn.execute(
                text(f"SELECT COALESCE(SUM(event_count), 0) FROM {SIM_AGG} WHERE date_key = 20200114 AND hour = 15 AND event_profile_key = 7")
            ).scalar() or 0

        # Now run Consumer with duplicate redelivery of all 6 messages!
        duplicate_delivery = list(fake_producer.sent) + list(fake_producer.sent)
        fake_consumer = _FakeKafkaConsumer(duplicate_delivery)
        svc = SimulatorConsumerService(
            engine=engine,
            max_records=6,
            consumer_factory=lambda **_kw: fake_consumer,
        )
        with patch("depi_project.streaming.simulator_consumer.load_gold_dimensions", return_value=_mock_gold_dims()):
            c_res1 = svc.run_once()
            assert c_res1["consumed"] == 6
            assert c_res1["processed"] == 6
            assert c_res1["deduped"] == 0

            # Second poll receives redelivered duplicates -> 100% deduplicated!
            c_res2 = svc.run_once()
            assert c_res2["consumed"] == 6
            assert c_res2["processed"] == 0
            assert c_res2["deduped"] == 6

        counts_after = get_simulation_message_counts(engine, sid)
        assert counts_after["total_sent_records"] == 6
        assert counts_after["total_consumed_records"] == 6
        assert counts_after["total_processed_records"] == 6

        with engine.begin() as conn:
            after_cnt = conn.execute(
                text(f"SELECT COALESCE(SUM(event_count), 0) FROM {SIM_AGG} WHERE date_key = 20200114 AND hour = 15 AND event_profile_key = 7")
            ).scalar() or 0
            assert after_cnt - before_cnt == 6
            # Clean up the 6 simulated hourly increments so DB stays pristine
            if before_cnt == 0:
                conn.execute(
                    text(f"DELETE FROM {SIM_AGG} WHERE date_key = 20200114 AND hour = 15 AND event_profile_key = 7")
                )
            else:
                conn.execute(
                    text(f"UPDATE {SIM_AGG} SET event_count = :cnt WHERE date_key = 20200114 AND hour = 15 AND event_profile_key = 7"),
                    {"cnt": before_cnt},
                )

    def test_continuous_mode_wrap_around_stop_and_startup_recovery(self, clean_sim_run):
        engine, created_ids = clean_sim_run
        fake_producer = _FakeKafkaProducer()
        small_dataset = _sample_events_df(9000, 2)

        def fake_fetch(eng, cursor=None, limit=100, src_table="silver.events"):
            if cursor is None or cursor[1] is None:
                return small_dataset.iloc[:limit].copy()
            last_id = int(cursor[1])
            rem = small_dataset[small_dataset["id"].astype(int) > last_id]
            return rem.iloc[:limit].copy()

        run = request_start_simulation(
            engine, mode="continuous", sending_rate=20.0, wrap_around=True
        )
        sid = run["simulation_id"]
        created_ids.append(sid)

        ctrl = SimulatorController(
            engine=engine,
            batch_cap=2,
            poll_interval=0.05,
            producer_factory=lambda _bs: fake_producer,
        )

        with patch("depi_project.streaming.simulator_controller.fetch_events_batch", side_effect=fake_fetch):
            r1 = ctrl.run_once()
            assert r1["action"] == "sent"
            assert r1["cycle_number"] == 1
            assert r1["sent"] == 2

            # End of 2-row dataset reached -> wraps cleanly to cycle 2!
            r2 = ctrl.run_once()
            assert r2["action"] == "sent"
            assert r2["cycle_number"] == 2
            assert r2["sent"] == 2

            # Simulate container restart recovery while running
            ctrl.recover_on_startup()
            recovered = get_simulation_by_id(engine, sid)
            assert recovered["status"] == "running"

            # Stop simulation cleanly
            request_stop_simulation(engine, sid)
            r_stop = ctrl.run_once()
            assert r_stop["action"] == "stopped"
            assert get_simulation_by_id(engine, sid)["status"] == "stopped"
