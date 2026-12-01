import csv

import pytest

from pipelines.src import normalize as nz

# Real rows from the CKAN API (2026-11-29), trimmed only where noted.
LEGACY_2026_ROW = {
    "_id": 1,
    "case_enquiry_id": 101006630960,
    "open_dt": "2026-05-02T19:38:43",
    "sla_target_dt": "2026-05-05T08:30:00",
    "closed_dt": None,
    "on_time": "OVERDUE",
    "case_status": "Open",
    "closure_reason": None,
    "case_title": "Parking Enforcement",
    "subject": "Transportation - Traffic Division",
    "reason": "Enforcement & Abandoned Vehicles",
    "type": "Parking Enforcement",
    "queue": "BTDT_Parking Enforcement",
    "department": "BTDT",
    "submitted_photo": None,
    "closed_photo": None,
    "location": "1295-1297 Commonwealth Ave  Allston  MA  02134",
    "fire_district": "11",
    "pwd_district": "04",
    "city_council_district": "9",
    "police_district": "D14",
    "neighborhood": "Allston / Brighton",
    "neighborhood_services_district": "15",
    "ward": "Ward 21",
    "precinct": "2107",
    "location_street_name": "1295-1297 Commonwealth Ave",
    "location_zipcode": 2134,
    "latitude": 42.34928300010078,
    "longitude": -71.13400000088257,
    "geom_4326": "0101000020E6100000185DBD7493C851C0A63D2B4EB52C4540",
    "source": "Citizens Connect App",
}

# Legacy 2025 returns numbers as strings and uses a space in timestamps.
LEGACY_2025_ROW = {
    "_id": 1,
    "case_enquiry_id": "101005839033",
    "open_dt": "2025-01-02 09:50:33.593",
    "sla_target_dt": "2025-01-03 09:50:49",
    "closed_dt": "2025-01-02 10:37:03.13",
    "on_time": "ONTIME",
    "case_status": "Closed",
    "closure_reason": "Case Closed. Closed date : Thu Jan 02 10:37:03 EST 2025 Resolved",
    "case_title": "Requests for Street Cleaning",
    "subject": "Public Works Department",
    "reason": "Street Cleaning",
    "type": "Requests for Street Cleaning",
    "queue": "PWDx_District 10A: Roxbury",
    "department": "PWDx",
    "submitted_photo": None,
    "closed_photo": None,
    "location": "115 Jersey St  Boston  MA  02215",
    "fire_district": "4",
    "pwd_district": "10A",
    "city_council_district": "8",
    "police_district": "D4",
    "neighborhood": "Fenway / Kenmore / Audubon Circle / Longwood",
    "neighborhood_services_district": "14",
    "ward": "Ward 5",
    "precinct": "0502A",
    "location_street_name": "115 Jersey St",
    "location_zipcode": "02215",
    "latitude": "42.34264999984833",
    "longitude": "-71.09711000125674",
    "geom_4326": "0101000020E6100000C8E0DD0C37C651C057A987F4DB2B4540",
    "source": "Citizens Connect App",
}

NEW_ROW = {
    "_id": 2,
    "case_id": "BCS-00240446",
    "open_date": "2026-07-01T10:42:58",
    "case_topic": "Litter & Debris",
    "service_name": "Litter & Debris",
    "assigned_department": "Public Works Department (PWD)",
    "assigned_team": "PWD Highway (BEAM)",
    "case_status": "Closed",
    "closure_reason": "Resolved",
    "closure_comments": "area was sweep",
    "close_date": "2026-07-01T13:54:31",
    "target_close_date": "2026-07-02T10:42:58",
    "on_time": "ONTIME",
    "report_source": "BOS311",
    "full_address": "19 Everton St, Boston, MA 02121",
    "street_number": "19",
    "street_name": "Everton St",
    "zip_code": 2121,
    "neighborhood": "Dorchester",
    "public_works_district": "3",
    "city_council_district": 4,
    "fire_district": 7,
    "police_district": "C11",
    "ward": 15,
    "precinct": 2,
    "submitted_photo": None,
    "closed_photo": None,
    "longitude": -71.07267174,
    "latitude": 42.30491815,
}

NEW_OPEN_ROW = {
    **NEW_ROW,
    "case_id": "BCS-00300001",
    "open_date": "2026-11-29T10:30:53.580262",
    "case_status": "In progress",
    "closure_reason": None,
    "close_date": None,
    "street_number": None,
    "latitude": None,
    "longitude": None,
}


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #


class TestHelpers:
    def test_wkb_matches_legacy_encoding(self):
        # Same lat/lon -> same EWKB string the city publishes.
        for row in (LEGACY_2026_ROW, LEGACY_2025_ROW):
            assert nz.point_wkb_hex(row["latitude"], row["longitude"]) == row["geom_4326"]

    @pytest.mark.parametrize(
        "lat,lon", [(None, -71.0), (42.3, None), ("", ""), ("nan", -71.0), ("abc", -71.0)]
    )
    def test_wkb_missing_or_bad_coords(self, lat, lon):
        assert nz.point_wkb_hex(lat, lon) is None

    @pytest.mark.parametrize(
        "raw,expected",
        [
            ("2025-01-02 09:50:33.593", "2025-01-02T09:50:33.593000"),
            ("2026-05-02T19:38:43", "2026-05-02T19:38:43"),
            ("2026-11-29T10:30:53.580262", "2026-11-29T10:30:53.580262"),
            (None, None),
            ("", None),
            ("not a date", None),
        ],
    )
    def test_to_timestamp(self, raw, expected):
        assert nz.to_timestamp(raw) == expected

    @pytest.mark.parametrize(
        "raw,expected",
        [
            ("Closed", "Closed"),
            ("In progress", "Open"),
            ("Create", "Open"),
            ("Submit", "Open"),
            ("Needs Reallocation", "Open"),
            ("Error", "Open"),
            (None, None),
        ],
    )
    def test_status_map_covers_every_seen_value(self, raw, expected):
        assert nz.map_new_status(raw) == expected

    def test_unknown_status_is_open_and_logged(self, caplog):
        assert nz.map_new_status("Escalated") == "Open"
        assert "Escalated" in caplog.text

    @pytest.mark.parametrize(
        "raw,expected", [("3", "03"), (2, "02"), ("10A", "10A"), ("1C", "1C"), (None, None)]
    )
    def test_pwd_district_padding(self, raw, expected):
        assert nz._pwd_district(raw) == expected

    def test_ward_and_precinct_formats(self):
        assert nz._ward(21) == "Ward 21"
        assert nz._ward(None) is None
        assert nz._precinct(21, 7) == "2107"
        assert nz._precinct(5, 10) == "0510"
        assert nz._precinct(None, 7) is None


class TestUtcConversion:
    @pytest.mark.parametrize(
        ("local", "utc"),
        [
            ("2026-07-15T09:30:00", "2026-07-15T13:30:00Z"),  # EDT, UTC-4
            ("2026-01-15T09:30:00", "2026-01-15T14:30:00Z"),  # EST, UTC-5
            ("2026-11-10T16:20:23.880000", "2026-11-10T21:20:23.880000Z"),  # cutover
            ("2026-03-31T22:00:00", "2026-04-01T02:00:00Z"),  # crosses a month
            # Repeated hour on 2026-11-01: the first (EDT) reading is used.
            ("2026-11-01T01:30:00", "2026-11-01T05:30:00Z"),
            # Skipped hour on 2026-03-08: keeps the pre-change (EST) offset.
            ("2026-03-08T02:30:00", "2026-03-08T07:30:00Z"),
        ],
    )
    def test_local_to_utc(self, local, utc):
        assert nz.local_to_utc(local) == utc

    def test_none(self):
        assert nz.local_to_utc(None) is None
        assert nz.utc_to_local(None) is None

    @pytest.mark.parametrize(
        "local", ["2026-07-15T09:30:00", "2026-01-15T23:59:59.500000", "2026-11-01T01:30:00"]
    )
    def test_round_trip(self, local):
        assert nz.utc_to_local(nz.local_to_utc(local)) == local

    def test_utc_to_local_accepts_offsets(self):
        assert nz.utc_to_local("2026-07-15T13:30:00+00:00") == "2026-07-15T09:30:00"


# --------------------------------------------------------------------------- #
# Legacy adapter
# --------------------------------------------------------------------------- #


class TestLegacy:
    def test_columns_and_source(self):
        out = nz.normalize_legacy(LEGACY_2026_ROW)
        assert tuple(out) == nz.CANONICAL_COLUMNS
        assert out["source_system"] == "legacy"

    def test_values_pass_through(self):
        out = nz.normalize_legacy(LEGACY_2026_ROW)
        for col in (
            "type",
            "reason",
            "subject",
            "department",
            "queue",
            "case_status",
            "neighborhood",
            "ward",
            "precinct",
            "pwd_district",
            "geom_4326",
        ):
            assert out[col] == LEGACY_2026_ROW[col]
        assert out["open_dt"] == "2026-05-02T19:38:43"
        assert out["closed_dt"] is None

    def test_types_consistent_across_years(self):
        a = nz.normalize_legacy(LEGACY_2026_ROW)
        b = nz.normalize_legacy(LEGACY_2025_ROW)
        for col in nz.CANONICAL_COLUMNS:
            if a[col] is not None and b[col] is not None:
                assert type(a[col]) is type(b[col]), col
        assert a["case_enquiry_id"] == "101006630960"
        assert b["case_enquiry_id"] == "101005839033"
        assert b["location_zipcode"] == 2215
        assert b["latitude"] == pytest.approx(42.34264999984833)
        assert b["open_dt"] == "2025-01-02T09:50:33.593000"

    def test_geom_derived_when_missing(self):
        row = {**LEGACY_2026_ROW, "geom_4326": None}
        assert nz.normalize_legacy(row)["geom_4326"] == LEGACY_2026_ROW["geom_4326"]

    def test_missing_columns_become_null(self):
        out = nz.normalize_legacy({"_id": 5, "case_enquiry_id": 1})
        assert out["neighborhood"] is None
        assert out["geom_4326"] is None
        assert out["source_system"] == "legacy"


# --------------------------------------------------------------------------- #
# NEW SYSTEM adapter
# --------------------------------------------------------------------------- #


class TestNew:
    def test_columns_and_source(self):
        out = nz.normalize_new(NEW_ROW)
        assert tuple(out) == nz.CANONICAL_COLUMNS
        assert out["source_system"] == "new"

    def test_field_mapping(self):
        out = nz.normalize_new(NEW_ROW)
        assert out["_id"] == 2
        assert out["case_enquiry_id"] == "BCS-00240446"
        assert out["open_dt"] == "2026-07-01T10:42:58"
        assert out["closed_dt"] == "2026-07-01T13:54:31"
        assert out["sla_target_dt"] == "2026-07-02T10:42:58"
        assert out["on_time"] == "ONTIME"
        assert out["case_status"] == "Closed"
        assert out["closure_reason"] == "Resolved"
        assert out["location"] == "19 Everton St, Boston, MA 02121"
        assert out["location_street_name"] == "19 Everton St"
        assert out["location_zipcode"] == 2121
        assert out["source"] == "BOS311"
        assert out["queue"] == "PWD Highway (BEAM)"
        assert out["neighborhood"] == "Dorchester"
        assert out["police_district"] == "C11"

    def test_district_formats_match_legacy(self):
        out = nz.normalize_new(NEW_ROW)
        assert out["fire_district"] == "7"
        assert out["city_council_district"] == "4"
        assert out["pwd_district"] == "03"
        assert out["ward"] == "Ward 15"
        assert out["precinct"] == "1502"

    def test_unmappable_fields_are_null(self):
        out = nz.normalize_new(NEW_ROW)
        assert out["case_title"] is None
        assert out["neighborhood_services_district"] is None
        assert "closure_comments" not in out
        assert "case_topic" not in out

    def test_geom_from_lat_lon(self):
        out = nz.normalize_new(NEW_ROW)
        assert out["geom_4326"] == nz.point_wkb_hex(42.30491815, -71.07267174)
        assert out["geom_4326"].startswith("0101000020E6100000")

    def test_open_case_without_coords(self):
        out = nz.normalize_new(NEW_OPEN_ROW)
        assert out["case_status"] == "Open"
        assert out["closed_dt"] is None
        assert out["latitude"] is None and out["geom_4326"] is None
        assert out["location_street_name"] == "Everton St"
        assert out["open_dt"] == "2026-11-29T10:30:53.580262"

    def test_without_lookup_keeps_new_labels(self):
        out = nz.normalize_new(NEW_ROW)
        assert out["type"] == "Litter & Debris"
        assert out["department"] == "Public Works Department (PWD)"
        assert out["reason"] is None
        assert out["subject"] is None
        assert out["neighborhood"] == "Dorchester"
        assert out["neighborhood_detail"] == "Dorchester"

    def test_with_lookup_translates_labels(self):
        lookup = nz.CategoryLookup(
            services={"Litter & Debris": ("Requests for Street Cleaning", "Street Cleaning")},
            departments={"Public Works Department (PWD)": ("Public Works Department", "PWDx")},
            neighborhoods={"Brighton": "Allston / Brighton"},
        )
        out = nz.normalize_new({**NEW_ROW, "neighborhood": "Brighton"}, lookup)
        assert out["type"] == "Requests for Street Cleaning"
        assert out["reason"] == "Street Cleaning"
        assert out["subject"] == "Public Works Department"
        assert out["department"] == "PWDx"
        assert out["neighborhood"] == "Allston / Brighton"
        assert out["neighborhood_detail"] == "Brighton"

    def test_lookup_miss_keeps_new_labels(self):
        out = nz.normalize_new(NEW_ROW, nz.CategoryLookup())
        assert out["type"] == "Litter & Debris"
        assert out["department"] == "Public Works Department (PWD)"
        assert out["neighborhood"] == "Dorchester"

    def test_missing_neighborhood(self):
        lookup = nz.CategoryLookup(neighborhoods={"Brighton": "Allston / Brighton"})
        out = nz.normalize_new({**NEW_ROW, "neighborhood": None}, lookup)
        assert out["neighborhood"] is None
        assert out["neighborhood_detail"] is None


def test_legacy_has_no_neighborhood_detail():
    out = nz.normalize_legacy(LEGACY_2026_ROW)
    assert out["neighborhood"] == "Allston / Brighton"
    assert out["neighborhood_detail"] is None


# --------------------------------------------------------------------------- #
# Lookup loading and stream helper
# --------------------------------------------------------------------------- #

LOOKUP_HEADER = [
    "source_field",
    "new_value",
    "new_count",
    "legacy_type",
    "legacy_reason",
    "legacy_subject",
    "legacy_department",
    "legacy_neighborhood",
    "match",
    "note",
]


def test_load_category_lookup(tmp_path):
    path = tmp_path / "lookup.csv"
    rows = [
        ["service_name", "Pothole", 10, "Request for Pothole Repair", "Highway Maintenance"],
        ["assigned_department", "Parks & Recreation", 5, "", "", "Parks & Recreation Department"],
        ["neighborhood", "Allston", 3, "", "", "", "", "Allston / Brighton"],
    ]
    rows[1] += ["PARK"]
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(LOOKUP_HEADER)
        for row in rows:
            w.writerow(row + [""] * (len(LOOKUP_HEADER) - len(row)))
    lookup = nz.load_category_lookup(path)
    assert lookup.services["Pothole"] == ("Request for Pothole Repair", "Highway Maintenance")
    assert lookup.departments["Parks & Recreation"] == ("Parks & Recreation Department", "PARK")
    assert lookup.neighborhoods["Allston"] == "Allston / Brighton"


def test_load_category_lookup_rejects_unknown_field(tmp_path):
    path = tmp_path / "lookup.csv"
    path.write_text("source_field,new_value\nqueue,PWD Highway\n", encoding="utf-8")
    with pytest.raises(ValueError, match="queue"):
        nz.load_category_lookup(path)


@pytest.fixture(scope="module")
def rows():
    with open(nz.CATEGORY_LOOKUP_PATH, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


class TestCommittedLookup:
    """The reviewed seed in pipelines/sql must stay loadable and consistent."""

    def test_header(self, rows):
        assert list(rows[0]) == LOOKUP_HEADER

    def test_loads(self):
        lookup = nz.load_category_lookup()
        assert lookup.services and lookup.departments and lookup.neighborhoods

    def test_every_row_has_its_target(self, rows):
        target = {
            "service_name": ("legacy_type", "legacy_reason"),
            "assigned_department": ("legacy_subject", "legacy_department"),
            "neighborhood": ("legacy_neighborhood",),
        }
        for row in rows:
            for col in target[row["source_field"]]:
                assert row[col], (row["new_value"], col)

    def test_no_duplicate_keys(self, rows):
        keys = [(r["source_field"], r["new_value"]) for r in rows]
        assert len(keys) == len(set(keys))

    def test_reviewed_department_values(self):
        departments = nz.load_category_lookup().departments
        assert departments["Animal Care & Control"] == ("Animal Control", "INFO")


def test_normalize_records_dispatch():
    legacy = list(nz.normalize_records([LEGACY_2026_ROW, LEGACY_2025_ROW], "legacy"))
    new = list(nz.normalize_records([NEW_ROW, NEW_OPEN_ROW], "new"))
    assert [r["source_system"] for r in legacy + new] == ["legacy"] * 2 + ["new"] * 2
    with pytest.raises(ValueError):
        list(nz.normalize_records([NEW_ROW], "crm"))
