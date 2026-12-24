# Copyright (c) Microsoft Corporation.
# Licensed under the MIT License.

"""Unit tests for scheduled tasks models, validation, and serialization."""

from datetime import UTC, datetime, timedelta, timezone, tzinfo

import pytest

from durabletask.serialization import JsonDataConverter
from durabletask.scheduled.models import (ScheduleConfiguration,
                                          ScheduleCreationOptions, ScheduleQuery,
                                          ScheduleState, ScheduleUpdateOptions)
from durabletask.scheduled.schedule_status import ScheduleStatus

converter = JsonDataConverter()


class TestCreationOptionsValidation:
    def test_requires_schedule_id(self):
        with pytest.raises(ValueError):
            ScheduleCreationOptions(schedule_id="", orchestration_name="orch",
                                    interval=timedelta(seconds=5))

    def test_requires_orchestration_name(self):
        with pytest.raises(ValueError):
            ScheduleCreationOptions(schedule_id="s1", orchestration_name="",
                                    interval=timedelta(seconds=5))

    def test_interval_must_be_at_least_one_second(self):
        with pytest.raises(ValueError):
            ScheduleCreationOptions(schedule_id="s1", orchestration_name="orch",
                                    interval=timedelta(milliseconds=500))

    def test_interval_must_be_positive(self):
        with pytest.raises(ValueError):
            ScheduleCreationOptions(schedule_id="s1", orchestration_name="orch",
                                    interval=timedelta(seconds=-1))

    def test_valid_options(self):
        options = ScheduleCreationOptions(schedule_id="s1", orchestration_name="orch",
                                          interval=timedelta(seconds=30))
        assert options.schedule_id == "s1"
        assert options.interval == timedelta(seconds=30)


class TestCreationOptionsSerialization:
    @pytest.mark.parametrize("timestamp, expected", [
        ("2026-01-01T12:34:56Z", datetime(2026, 1, 1, 12, 34, 56, tzinfo=UTC)),
        ("2026-01-01T12:34:56+00:00", datetime(2026, 1, 1, 12, 34, 56, tzinfo=UTC)),
        ("2026-01-01T14:34:56+02:00", datetime(2026, 1, 1, 12, 34, 56, tzinfo=UTC)),
        ("2026-01-01T12:34:56", datetime(2026, 1, 1, 12, 34, 56)),
    ])
    def test_parse_iso_timestamps(self, timestamp: str, expected: datetime) -> None:
        options = ScheduleCreationOptions.from_json({
            "schedule_id": "s1",
            "orchestration_name": "orch",
            "interval_seconds": 5,
            "start_at": timestamp,
            "end_at": timestamp,
        })
        assert options.start_at == options.end_at == expected
        assert options.start_at is not None
        assert options.start_at.isoformat() == timestamp.replace("Z", "+00:00")

    def test_round_trip_through_json(self):
        start = datetime(2026, 1, 1, tzinfo=UTC)
        end = datetime(2026, 2, 1, tzinfo=UTC)
        options = ScheduleCreationOptions(
            schedule_id="s1", orchestration_name="orch", interval=timedelta(minutes=5),
            orchestration_input={"key": "value"}, orchestration_instance_id="inst-1",
            start_at=start, end_at=end, start_immediately_if_late=True)

        encoded = converter.serialize(options)
        decoded = converter.deserialize(encoded, ScheduleCreationOptions)

        assert decoded.schedule_id == "s1"
        assert decoded.orchestration_name == "orch"
        assert decoded.interval == timedelta(minutes=5)
        assert decoded.orchestration_input == {"key": "value"}
        assert decoded.orchestration_instance_id == "inst-1"
        assert decoded.start_at == start
        assert decoded.end_at == end
        assert decoded.start_immediately_if_late is True


class TestUpdateOptions:
    def test_interval_validation(self):
        with pytest.raises(ValueError):
            ScheduleUpdateOptions(interval=timedelta(milliseconds=100))

    def test_round_trip_through_json(self):
        options = ScheduleUpdateOptions(orchestration_name="orch2", interval=timedelta(seconds=10))
        decoded = converter.deserialize(converter.serialize(options), ScheduleUpdateOptions)
        assert decoded.orchestration_name == "orch2"
        assert decoded.interval == timedelta(seconds=10)
        assert decoded.start_at is None


class TestScheduleConfiguration:
    def test_naive_tzinfo_bounds_use_utc(self):
        class NaiveTimezone(tzinfo):
            def utcoffset(self, dt):
                return None

            def dst(self, dt):
                return None

        class LocalTimeGuard(datetime):
            def astimezone(self, tz=None):
                assert self.utcoffset() is not None, "naive datetime uses the local timezone"
                return super().astimezone(tz)

        start = LocalTimeGuard(2025, 1, 1, 12, tzinfo=NaiveTimezone())
        options = ScheduleCreationOptions(schedule_id="s1", orchestration_name="orch",
                                          interval=timedelta(seconds=5), start_at=start,
                                          end_at=datetime(2025, 1, 1, 10))
        with pytest.raises(ValueError, match="start_at cannot be later than end_at"):
            ScheduleConfiguration.from_create_options(options)
        options.end_at = datetime(2025, 1, 1, 12, tzinfo=UTC)
        config = ScheduleConfiguration.from_create_options(options)
        assert config.start_at is start
        assert config.to_json()["StartAt"] == start.isoformat()

    @pytest.mark.parametrize("boundary,offset", [
        (datetime.min, timedelta(hours=1)),
        (datetime.max, timedelta(hours=-1)),
    ])
    def test_bounds_outside_representable_utc_range(self, boundary, offset):
        start = boundary.replace(tzinfo=timezone(offset))
        options = ScheduleCreationOptions(schedule_id="s1", orchestration_name="orch",
                                          interval=timedelta(seconds=5), start_at=start, end_at=start)
        config = ScheduleConfiguration.from_create_options(options)
        assert config.start_at is start and config.end_at is start
        other = start + (timedelta(seconds=1) if boundary == datetime.min else -timedelta(seconds=1))
        options.start_at, options.end_at = min(start, other), max(start, other)
        ScheduleConfiguration.from_create_options(options)
        options.start_at, options.end_at = options.end_at, options.start_at
        with pytest.raises(ValueError, match="start_at cannot be later than end_at"):
            ScheduleConfiguration.from_create_options(options)

    @pytest.mark.parametrize("operation", ["create", "update"])
    @pytest.mark.parametrize("reverse", [False, True])
    def test_repeated_hour_compares_instants(self, operation, reverse):
        class RepeatedHour(tzinfo):
            def utcoffset(self, dt):
                return timedelta(hours=-5 if dt.fold else -4)

            def dst(self, dt):
                return timedelta(0)

        zone = RepeatedHour()
        earlier = datetime(2025, 11, 2, 1, 45, tzinfo=zone, fold=0)
        later = datetime(2025, 11, 2, 1, 15, tzinfo=zone, fold=1)
        start, end = (later, earlier) if reverse else (earlier, later)
        options = ScheduleCreationOptions(schedule_id="s1", orchestration_name="orch",
                                          interval=timedelta(seconds=5))

        def apply_bounds():
            if operation == "create":
                options.start_at, options.end_at = start, end
                return ScheduleConfiguration.from_create_options(options)
            config = ScheduleConfiguration.from_create_options(options)
            config.update(ScheduleUpdateOptions(start_at=start, end_at=end))
            return config

        if reverse:
            with pytest.raises(ValueError, match="start_at cannot be later than end_at"):
                apply_bounds()
        else:
            config = apply_bounds()
            assert config.start_at is start and config.end_at is end
            assert config.start_at.fold == 0 and config.end_at.fold == 1
            assert config.to_json()["StartAt"] == start.isoformat()
            assert config.to_json()["EndAt"] == end.isoformat()

    def test_equal_instants_with_different_offsets(self):
        start = datetime(2025, 1, 1, 12, tzinfo=timezone(timedelta(hours=2)))
        end = datetime(2025, 1, 1, 10, tzinfo=UTC)
        config = ScheduleConfiguration.from_create_options(
            ScheduleCreationOptions(schedule_id="s1", orchestration_name="orch",
                                    interval=timedelta(seconds=5), start_at=start, end_at=end))
        assert config.start_at is start and config.end_at is end

    @pytest.mark.parametrize("start,end,valid", [
        (datetime(2026, 1, 1, 10), datetime(2026, 1, 1, 12, tzinfo=timezone(timedelta(hours=1))), True),
        (datetime(2026, 1, 1, 10, tzinfo=timezone(timedelta(hours=2))), datetime(2026, 1, 1, 9), True),
        (datetime(2026, 1, 1, 10), datetime(2026, 1, 1, 11, tzinfo=timezone(timedelta(hours=2))), False),
        (datetime(2026, 1, 1, 10, tzinfo=timezone(timedelta(hours=-2))), datetime(2026, 1, 1, 11), False),
    ])
    @pytest.mark.parametrize("operation", ["create", "update"])
    def test_mixed_timezone_bounds(self, start, end, valid, operation):
        options = ScheduleCreationOptions(schedule_id="s1", orchestration_name="orch",
                                          interval=timedelta(seconds=5))

        def apply_bounds():
            if operation == "create":
                options.start_at, options.end_at = start, end
                return ScheduleConfiguration.from_create_options(options)
            config = ScheduleConfiguration.from_create_options(options)
            config.update(ScheduleUpdateOptions(start_at=start, end_at=end))
            return config

        if not valid:
            with pytest.raises(ValueError, match="start_at cannot be later than end_at"):
                apply_bounds()
            return

        config = apply_bounds()
        assert config.start_at is start
        assert config.end_at is end
        payload = config.to_json()
        assert payload["StartAt"] == start.isoformat()
        assert payload["EndAt"] == end.isoformat()

    def test_partial_update_compares_with_existing_mixed_timezone_bound(self):
        end = datetime(2026, 1, 1, 10)
        config = ScheduleConfiguration.from_create_options(
            ScheduleCreationOptions(schedule_id="s1", orchestration_name="orch",
                                    interval=timedelta(seconds=5), end_at=end))
        start = datetime(2026, 1, 1, 12, tzinfo=timezone(timedelta(hours=2)))

        assert config.update(ScheduleUpdateOptions(start_at=start)) == {"start_at"}
        assert config.start_at is start
        assert config.end_at is end
        with pytest.raises(ValueError, match="start_at cannot be later than end_at"):
            config.update(ScheduleUpdateOptions(start_at=start + timedelta(seconds=1)))

    def test_from_create_options_rejects_start_after_end(self):
        options = ScheduleCreationOptions(
            schedule_id="s1", orchestration_name="orch", interval=timedelta(seconds=5),
            start_at=datetime(2026, 2, 1, tzinfo=UTC),
            end_at=datetime(2026, 1, 1, tzinfo=UTC))
        with pytest.raises(ValueError):
            ScheduleConfiguration.from_create_options(options)

    def test_update_returns_changed_fields(self):
        config = ScheduleConfiguration.from_create_options(
            ScheduleCreationOptions(schedule_id="s1", orchestration_name="orch",
                                    interval=timedelta(seconds=5)))
        changed = config.update(ScheduleUpdateOptions(interval=timedelta(seconds=10),
                                                      orchestration_name="orch2"))
        assert changed == {"interval", "orchestration_name"}
        assert config.interval == timedelta(seconds=10)
        assert config.orchestration_name == "orch2"

    def test_update_no_changes_returns_empty(self):
        config = ScheduleConfiguration.from_create_options(
            ScheduleCreationOptions(schedule_id="s1", orchestration_name="orch",
                                    interval=timedelta(seconds=5)))
        changed = config.update(ScheduleUpdateOptions(orchestration_name="orch"))
        assert changed == set()

    def test_config_round_trip(self):
        config = ScheduleConfiguration.from_create_options(
            ScheduleCreationOptions(schedule_id="s1", orchestration_name="orch",
                                    interval=timedelta(seconds=5),
                                    start_at=datetime(2026, 1, 1, tzinfo=UTC)))
        restored = converter.deserialize(converter.serialize(config), ScheduleConfiguration)
        assert restored.schedule_id == "s1"
        assert restored.interval == timedelta(seconds=5)
        assert restored.start_at == datetime(2026, 1, 1, tzinfo=UTC)

    def test_to_json_uses_dotnet_compatible_shape(self):
        # The Durable Task Scheduler dashboard deserializes the raw entity state
        # into the .NET types, so the persisted JSON must use PascalCase keys and
        # a .NET ``TimeSpan`` string for the interval.
        config = ScheduleConfiguration.from_create_options(
            ScheduleCreationOptions(schedule_id="s1", orchestration_name="orch",
                                    interval=timedelta(hours=1)))
        payload = config.to_json()
        assert payload["ScheduleId"] == "s1"
        assert payload["OrchestrationName"] == "orch"
        assert payload["Interval"] == "01:00:00"
        assert payload["StartImmediatelyIfLate"] is False
        assert "interval_seconds" not in payload

    @pytest.mark.parametrize("interval,expected", [
        (timedelta(seconds=1), "00:00:01"),
        (timedelta(hours=1), "01:00:00"),
        (timedelta(days=1, hours=2, minutes=3, seconds=4), "1.02:03:04"),
        (timedelta(seconds=1, milliseconds=500), "00:00:01.5000000"),
    ])
    def test_interval_timespan_round_trip(self, interval, expected):
        config = ScheduleConfiguration.from_create_options(
            ScheduleCreationOptions(schedule_id="s1", orchestration_name="orch",
                                    interval=interval))
        payload = config.to_json()
        assert payload["Interval"] == expected
        restored = ScheduleConfiguration.from_json(payload)
        assert restored.interval == interval

    def test_from_json_accepts_legacy_snake_case(self):
        legacy = {
            "schedule_id": "s1",
            "orchestration_name": "orch",
            "interval_seconds": 5.0,
            "start_immediately_if_late": True,
        }
        restored = ScheduleConfiguration.from_json(legacy)
        assert restored.schedule_id == "s1"
        assert restored.interval == timedelta(seconds=5)
        assert restored.start_immediately_if_late is True

    def test_orchestration_input_persisted_as_json_string(self):
        # .NET / the DTS dashboard model OrchestrationInput as a string, so the
        # raw input must be serialized to a JSON string in the persisted state.
        config = ScheduleConfiguration.from_create_options(
            ScheduleCreationOptions(schedule_id="s1", orchestration_name="orch",
                                    interval=timedelta(seconds=5),
                                    orchestration_input="hello"))
        payload = config.to_json()
        assert payload["OrchestrationInput"] == '"hello"'
        restored = ScheduleConfiguration.from_json(payload)
        assert restored.orchestration_input == "hello"

    def test_orchestration_input_dict_round_trips(self):
        config = ScheduleConfiguration.from_create_options(
            ScheduleCreationOptions(schedule_id="s1", orchestration_name="orch",
                                    interval=timedelta(seconds=5),
                                    orchestration_input={"key": "value"}))
        payload = config.to_json()
        assert isinstance(payload["OrchestrationInput"], str)
        restored = ScheduleConfiguration.from_json(payload)
        assert restored.orchestration_input == {"key": "value"}

    def test_orchestration_input_none_stays_none(self):
        config = ScheduleConfiguration.from_create_options(
            ScheduleCreationOptions(schedule_id="s1", orchestration_name="orch",
                                    interval=timedelta(seconds=5)))
        payload = config.to_json()
        assert payload["OrchestrationInput"] is None
        restored = ScheduleConfiguration.from_json(payload)
        assert restored.orchestration_input is None


class TestScheduleState:
    def test_round_trip_and_description(self):
        state = ScheduleState()
        state.status = ScheduleStatus.ACTIVE
        state.schedule_created_at = datetime(2026, 1, 1, tzinfo=UTC)
        state.schedule_configuration = ScheduleConfiguration.from_create_options(
            ScheduleCreationOptions(schedule_id="s1", orchestration_name="orch",
                                    interval=timedelta(seconds=5)))

        # The nested ``ScheduleConfiguration`` round-trips automatically.
        restored = converter.deserialize(converter.serialize(state), ScheduleState)
        assert restored.status == ScheduleStatus.ACTIVE
        assert restored.schedule_created_at == datetime(2026, 1, 1, tzinfo=UTC)
        assert restored.schedule_configuration is not None
        assert restored.schedule_configuration.interval == timedelta(seconds=5)

        description = restored.to_description()
        assert description.schedule_id == "s1"
        assert description.status == ScheduleStatus.ACTIVE
        assert description.interval == timedelta(seconds=5)

    def test_to_json_serializes_status_as_dotnet_ordinal(self):
        # System.Text.Json (Web defaults) reads the schedule status as a numeric
        # enum, so the persisted status must be its ordinal, not its name.
        state = ScheduleState()
        state.status = ScheduleStatus.ACTIVE
        state.schedule_configuration = ScheduleConfiguration.from_create_options(
            ScheduleCreationOptions(schedule_id="s1", orchestration_name="orch",
                                    interval=timedelta(seconds=5)))
        payload = state.to_json()
        assert payload["Status"] == 1
        assert payload["ExecutionToken"] == state.execution_token
        assert "status" not in payload

    def test_serialized_schedule_configuration_is_a_plain_mapping(self):
        # The persisted entity state the Durable Task Scheduler dashboard reads
        # must carry ``ScheduleConfiguration`` as a plain, .NET-shaped mapping --
        # never a Python-specific ``{"__class__": ..., "__data__": ...}``
        # envelope. ``to_json`` inlines ``ScheduleConfiguration.to_json()`` so
        # the default converter emits the mapping directly. This pins that wire
        # shape so it cannot silently regress to an object/envelope form.
        state = ScheduleState()
        state.schedule_configuration = ScheduleConfiguration.from_create_options(
            ScheduleCreationOptions(schedule_id="s1", orchestration_name="orch",
                                    interval=timedelta(seconds=5)))

        payload = state.to_json()
        nested = payload["ScheduleConfiguration"]
        assert isinstance(nested, dict)
        assert nested["ScheduleId"] == "s1"
        assert nested["OrchestrationName"] == "orch"

        wire = converter.serialize(state)
        assert wire is not None
        # No Python type metadata may leak into the persisted state.
        assert "__class__" not in wire
        assert "__module__" not in wire
        assert "__data__" not in wire

    def test_from_json_accepts_legacy_string_status(self):
        legacy = {
            "status": "Active",
            "execution_token": "token-abc",
            "schedule_configuration": {
                "schedule_id": "s1",
                "orchestration_name": "orch",
                "interval_seconds": 5.0,
            },
        }
        restored = ScheduleState.from_json(legacy)
        assert restored.status == ScheduleStatus.ACTIVE
        assert restored.execution_token == "token-abc"
        assert restored.schedule_configuration is not None
        assert restored.schedule_configuration.interval == timedelta(seconds=5)

    def test_refresh_execution_token_changes_token(self):
        state = ScheduleState()
        original = state.execution_token
        state.refresh_execution_token()
        assert state.execution_token != original

    def test_from_json_preserves_default_token_when_missing(self):
        # A payload without an execution token must not clobber the token
        # generated by ``__init__``; otherwise every run signal looks stale.
        restored = ScheduleState.from_json({"Status": 1})
        assert restored.execution_token


class TestScheduleQueryNormalization:
    def test_naive_bounds_are_coerced_to_aware_utc(self):
        q = ScheduleQuery(
            created_from=datetime(2026, 1, 1, 0, 0, 0),
            created_to=datetime(2026, 2, 1, 0, 0, 0),
        )
        assert q.created_from is not None and q.created_to is not None
        assert q.created_from == datetime(2026, 1, 1, tzinfo=UTC)
        assert q.created_to == datetime(2026, 2, 1, tzinfo=UTC)
        assert q.created_from.tzinfo is UTC
        assert q.created_to.tzinfo is UTC

    def test_aware_bounds_are_preserved(self):
        start = datetime(2026, 1, 1, tzinfo=UTC)
        q = ScheduleQuery(created_from=start)
        assert q.created_from == start

    def test_none_bounds_stay_none(self):
        q = ScheduleQuery()
        assert q.created_from is None
        assert q.created_to is None
