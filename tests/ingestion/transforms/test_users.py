from __future__ import annotations

import datetime as dt

from cdp.ingestion.transforms.users import transform


def _rows():
    base = {
        "true_user_id": "U1", "first_name": "A", "last_name": "B",
        "email": "a@x.com", "phone": "123", "registration_date": "2025-06-17",
        "channel": "email", "city": "NY", "archetype": "loyal",
    }
    dup = dict(base)
    blanks = dict(base, true_user_id="U2", email="", phone="  ")
    return [base, dup, blanks]


def test_users_transform(spark):
    out = {r["true_user_id"]: r for r in transform(spark.createDataFrame(_rows())).collect()}
    assert set(out) == {"U1", "U2"}                       # dedup removed the U1 duplicate
    assert out["U1"]["registration_date"] == dt.date(2025, 6, 17)
    assert out["U2"]["email"] is None and out["U2"]["phone"] is None
    assert out["U1"]["email"] == "a@x.com"               # dirty value preserved as-is
