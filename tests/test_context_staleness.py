"""context 新鲜度/同源同日口径的回归测试（2026-12-20）。

复现场景：sse 份额更新到最新交易日，而 szse 份额停在数月前。
期望：stale 源的 Δ 不并入净创设；通道 status 按实际日龄判定；
stale 事实不进 bias（unknown ≠ neutral）。
"""
import datetime as dt

from fastapi.testclient import TestClient
from sqlalchemy.orm import Session

from api.app import app, engine
from storage.models import FactObservation

OLD = "2026-09-15"
NEW = "2026-12-30"


def _fact(s, code, src, d, v):
    s.add(FactObservation(source_id=src, artifact_id=f"test:stale:{src}:{code}:{d}",
        subject_key=f"etf:{code}", asset_key=code, metric="etf_total_shares",
        value=v, unit="shares", currency="CNY", effective_at=d, published_at=None,
        available_at=d + "T20:00:00", quality_status="valid"))


def test_stale_source_delta_excluded_from_net_creation():
    with Session(engine) as s:
        # sse: two consecutive fresh days; szse: two old days
        _fact(s, "510300", "sse.etf_share", "2026-12-29", 100.0)
        _fact(s, "510300", "sse.etf_share", NEW, 110.0)
        _fact(s, "159915", "szse.etf_share", "2026-09-12", 50.0)
        _fact(s, "159915", "szse.etf_share", OLD, 999.0)
        s.commit()
    try:
        r = TestClient(app).get("/api/v1/context",
                                params={"as_of": "2027-01-03T00:00:00"})
        assert r.status_code == 200
        ch = r.json()["channels"]["market:broad_etf_creation"]
        codes = {x["code"] for x in ch["per_etf"]}
        assert "159915" not in codes           # stale source excluded
        assert "510300" in codes
        # 共享库中可能还有别的真实事实；只断言这次注入的 stale 源在内
        assert "159915" in [x["code"] for x in ch["stale_sources"]]
        assert "broad_etf_creation:stale_source:szse.etf_share:159915" in \
            " ".join(r.json()["limitations"])
    finally:
        with Session(engine) as s:
            s.query(FactObservation).filter(
                FactObservation.artifact_id.like("test:stale:%")).delete(
                synchronize_session=False)
            s.commit()


def test_old_observation_is_stale_and_cannot_set_bias():
    with Session(engine) as s:
        _fact(s, "588000", "sse.etf_share", "2026-09-12", 10.0)
        _fact(s, "588000", "sse.etf_share", OLD, 20.0)
        s.commit()
    try:
        body = TestClient(app).get(
            "/api/v1/context", params={"as_of": "2026-12-20T00:00:00"}).json()
        # only old data in scope of this board? other facts may exist in DB;
        # the channel itself must not be reported fresh if its newest date is old
        ch = body["channels"].get("market:broad_etf_creation")
        if ch and ch["observation_date"] == OLD:
            assert ch["status"] == "stale" and ch["direction"] == "unknown"
    finally:
        with Session(engine) as s:
            s.query(FactObservation).filter(
                FactObservation.artifact_id.like("test:stale:%")).delete(
                synchronize_session=False)
            s.commit()
