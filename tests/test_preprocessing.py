"""Silver preprocessing tests on a trimmed real Bronze file (tests/fixtures/bronze/)."""
import json
import sys
from pathlib import Path

import pyarrow.parquet as pq
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from flood_monitor import preprocessing as pp  # noqa: E402
from flood_monitor.text import clean, tokens  # noqa: E402

FIX = Path(__file__).parent / "fixtures" / "bronze" / "texas_flood_sources_20261116_233000.json"
RAW = json.loads(FIX.read_text(encoding="utf-8"))


@pytest.mark.parametrize("topic", list(pp.PROCESSORS))
def test_each_topic_produces_rows_that_fit_the_schema(topic):
    df = pp.PROCESSORS[topic](RAW, source_filename=FIX.name)
    assert not df.empty
    df["is_update"] = False
    df["processed_at_utc"] = "2026-11-16T23:45:00Z"
    table = pp.enforce_schema(topic, df)
    assert table.num_rows == len(df)
    assert set(pp.SCHEMAS[topic]) <= set(table.column_names)


def test_missing_rainfall_is_not_turned_into_zero():
    df = pp.process_nws_observations(RAW, FIX.name)
    assert df["precip_missing"].equals(df["precip_1h_mm"].isna())
    assert df.loc[df["precip_missing"], "severity_level"].isna().all()


def test_only_flood_alerts_are_kept():
    df = pp.process_nws_alerts(RAW, FIX.name)
    assert df["nws_event"].isin(pp.FLOOD_ALERT_EVENTS).all()


def test_text_pipeline_removes_stop_words_and_punctuation():
    c = clean("Water rescues on Hwy 90... see https://weather.gov!")
    assert "https" not in c and "road" in c          # "Hwy 90" is a road identifier (v0.3)
    assert "on" not in tokens(c) and "rescues" in tokens(c)


def test_cross_batch_dedup_is_idempotent(tmp_path):
    df = pp.process_storm_events(RAW, FIX.name)
    first, stats1 = pp.drop_already_in_silver(df, str(tmp_path), "flood_events")
    assert stats1["rows_new"] == len(df)
    first["processed_at_utc"] = "2026-11-16T23:45:00Z"
    table = pp.enforce_schema("flood_events", first)
    pq.write_table(table, tmp_path / "flood_events_test.parquet")
    pp.remember_in_registry(table, str(tmp_path), "flood_events")
    second, stats2 = pp.drop_already_in_silver(df, str(tmp_path), "flood_events")
    assert second.empty and stats2["already_in_silver"] == len(df)


# --------------------------------------------------------------------------- Workshop 3 (v0.3)
def test_metar_rainfall_is_read_from_the_raw_message():
    assert pp.metar_precip_mm("KIAH 171453Z 18012KT 2SM RA BR OVC008 21/20 A2990 RMK AO2 P0012 T02110200") \
        == (3.05, "metar_p_group")
    assert pp.metar_precip_mm("KIAH 162253Z 06010KT 10SM FEW040 17/04 A3029 RMK AO2 SLP258") == (0.0, "metar_no_p_group")
    v, src = pp.metar_precip_mm("KAUS 162253Z 02013KT 10SM A3032 RMK AO2 PNO $")
    assert src == "metar_gauge_down" and v != v          # NaN: gauge not working
    v, src = pp.metar_precip_mm("")
    assert src == "missing" and v != v


def test_five_minute_reports_stay_null_and_metar_hours_get_a_value():
    df = pp.process_nws_observations(RAW, FIX.name)
    assert df.loc[~df["is_metar"], "precip_1h_mm"].isna().all()
    assert df.loc[df["precip_source"] == "metar_no_p_group", "precip_1h_mm"].eq(0).all()
    assert "dq" in df.attrs and df.attrs["dq"]["rows_raw"] >= len(df)


def test_episode_narrative_is_not_concatenated_to_the_event_narrative():
    df = pp.process_storm_events(RAW, FIX.name)
    assert df["narrative_source"].isin(["event", "episode"]).all()
    assert (df["narrative_word_count"] > 0).all()
    assert df["narrative_sentences"].map(len).gt(0).all()


# --------------------------------------------------------------------------- final project: quarantine
def _with_bad_rows():
    """The real fixture plus three broken records: a GHCN day without rainfall, a storm event
    without begin date and an observation outside Texas."""
    raw = json.loads(FIX.read_text(encoding="utf-8"))
    bad_day = dict(raw["ghcnd"][0], PRCP=None, DATE="2026-11-01")
    raw["ghcnd"].append(bad_day)
    bad_event = dict(raw["storm_events_details"]["records"][0], EVENT_ID="999999999", BEGIN_DATE_TIME="??")
    raw["storm_events_details"]["records"].append(bad_event)
    obs = raw["nws_observations"]["KIAH"]
    feats = obs["features"] if isinstance(obs, dict) else obs
    far = json.loads(json.dumps(feats[0]))
    far["geometry"]["coordinates"] = [-80.0, 25.0]                    # Florida
    far["properties"]["timestamp"] = "2026-11-16T23:59:00+00:00"
    feats.append(far)
    return raw


def test_rejected_rows_go_to_quarantine_with_a_reason():
    raw = _with_bad_rows()
    for topic, reason in [("daily_precipitation", "missing or invalid rainfall"),
                          ("flood_events", "begin date"), ("nws_observations", "outside the Texas")]:
        df = pp.PROCESSORS[topic](raw, source_filename=FIX.name)
        q = df.attrs["quarantine"]
        assert q and any(reason in r for part in q for r in part["quarantine_reason"])
        rejected = sum(len(part) for part in q)
        assert len(df) + rejected + df.attrs["dq"].get("batch_duplicates", 0) == df.attrs["dq"]["rows_raw"]


def test_quarantine_is_written_once_and_silver_stays_clean(tmp_path):
    from flood_monitor.silver import process_bronze_file
    bronze = tmp_path / "bronze"
    bronze.mkdir()
    b = bronze / FIX.name
    b.write_text(json.dumps(_with_bad_rows()), encoding="utf-8")
    silver = tmp_path / "silver"
    process_bronze_file(str(b), str(silver))
    qfiles = sorted((silver / "_quarantine").glob("*.parquet"))
    q = pq.read_table(qfiles).to_pandas() if len(qfiles) > 1 else pq.read_table(qfiles[0]).to_pandas()
    assert set(q["topic"]) == {"daily_precipitation", "flood_events", "nws_observations"}
    assert q["bronze_source_file"].eq(FIX.name).all() and q["record_json"].str.startswith("{").all()
    fe = pq.read_table(next(silver.glob("flood_events_*.parquet"))).to_pandas()
    assert "999999999" not in set(fe["storm_event_id"].astype(str))
    # the same Bronze file again (e.g. a replay): nothing new is quarantined
    b2 = bronze / FIX.name.replace("233000", "234500")
    b2.write_text(b.read_text(encoding="utf-8"), encoding="utf-8")
    process_bronze_file(str(b2), str(silver))
    assert len(list((silver / "_quarantine").glob("*.parquet"))) == len(qfiles)
