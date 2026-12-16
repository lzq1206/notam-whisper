import os
import sys
sys.path.append(os.getcwd())
import fetch_msi


class StubResponse:
    def __init__(self, text, status=200):
        self.text = text
        self.status_code = status


def run_with_stub(stub_get, func, *args):
    old_get = fetch_msi.requests.get
    old_sleep = fetch_msi.time.sleep
    try:
        fetch_msi.requests.get = stub_get
        fetch_msi.time.sleep = lambda *_: None
        return func(*args)
    finally:
        fetch_msi.requests.get = old_get
        fetch_msi.time.sleep = old_sleep


def test_fetch_txt_url_parses_blocks():
    txt = (
        "260853Z FEB 26\n"
        "NAVAREA IV ROCKET LAUNCH AREA 12-30.00N 123-45.00E\n"
        "211200Z TO 221200Z MAR 26\n"
        "\n"
        "SHORT BLOCK\n"
        "\n"
        "260900Z FEB 26\n"
        "NAVAREA IV LAUNCH AREA 13-00.00N 124-00.00E\n"
        "230000Z TO 240000Z MAR 26"
    )

    def stub_get(*args, **kwargs):
        return StubResponse(txt, 200)

    url = fetch_msi.TXT_URLS[0]
    rows = run_with_stub(stub_get, fetch_msi.fetch_txt_url, url)
    assert len(rows) == 2, f"Expected 2 blocks (the 'SHORT BLOCK' is under the {fetch_msi.MIN_BLOCK_LENGTH}-char threshold), got {len(rows)}"
    assert rows[0]['category'] == 'Daily Memo'
    assert rows[0]['msgType'] == 'NavWarning'
    assert 'ROCKET' in rows[0]['msgText']


def test_fetch_txt_url_handles_http_error():
    def stub_get(*args, **kwargs):
        return StubResponse("", 503)

    rows = run_with_stub(stub_get, fetch_msi.fetch_txt_url, fetch_msi.TXT_URLS[0])
    assert rows == [], f"Expected empty list on HTTP error, got {rows}"


def test_fetch_html_url_extracts_text():
    html = (
        "<html><head><title>MSI</title></head><body>"
        "<table>"
        "<tr><td>260853Z FEB 26 NAVAREA IV ROCKET LAUNCH AREA 12-30.00N 123-45.00E "
        "211200Z TO 221200Z MAR 26</td></tr>"
        "</table>"
        "<script>var x = 1;</script>"
        "</body></html>"
    )

    def stub_get(*args, **kwargs):
        return StubResponse(html, 200)

    url = fetch_msi.HTML_URLS[0]
    rows = run_with_stub(stub_get, fetch_msi.fetch_html_url, url)
    assert len(rows) >= 1, f"Expected at least 1 block from HTML, got {rows}"
    assert rows[0]['category'] == '14'
    assert rows[0]['msgType'] == 'NavWarning'
    combined = ' '.join(r['msgText'] for r in rows)
    assert 'ROCKET' in combined or 'LAUNCH' in combined or 'NAVAREA' in combined


def test_fetch_html_url_strips_script_content():
    html = (
        "<html><body>"
        "<script>THIS SHOULD NOT APPEAR IN OUTPUT</script>"
        "<p>260900Z FEB 26\n"
        "NAVAREA IV SATELLITE AREA 13-00.00N 124-00.00E\n"
        "230000Z TO 240000Z MAR 26</p>"
        "</body></html>"
    )

    def stub_get(*args, **kwargs):
        return StubResponse(html, 200)

    rows = run_with_stub(stub_get, fetch_msi.fetch_html_url, fetch_msi.HTML_URLS[0])
    combined = ' '.join(r['msgText'] for r in rows)
    assert 'THIS SHOULD NOT APPEAR IN OUTPUT' not in combined


def test_fetch_html_url_handles_http_error():
    def stub_get(*args, **kwargs):
        return StubResponse("", 503)

    rows = run_with_stub(stub_get, fetch_msi.fetch_html_url, fetch_msi.HTML_URLS[0])
    assert rows == [], f"Expected empty list on HTTP error, got {rows}"


class JsonStubResponse(StubResponse):
    def __init__(self, payload, status=200):
        import json
        super().__init__(json.dumps(payload), status)
        self._payload = payload

    def json(self):
        return self._payload


def test_fetch_sealagom_feed_parses_json_feed():
    payload = {
        "version": "https://jsonfeed.org/version/1.1",
        "items": [
            {
                "id": "https://www.sealagom.com/navarea/12/message/26295/",
                "title": "NAVAREA XII 857/26",
                "date_published": "2026-11-29T16:15:00+00:00",
                "content_text": (
                    "NORTH PACIFIC.\nCALIFORNIA.\n"
                    "1. HAZARDOUS OPERATIONS, ROCKET LAUNCHING 061544Z TO 061629Z DEC\n"
                    "IN AREA BOUND BY 30-20.00N 120-10.00W, 30-00.00N 120-10.00W."
                ),
            },
            {
                "id": "short-item",
                "title": "NAVAREA XII 1/26",
                "content_text": "SHORT",
            },
        ],
    }

    def stub_get(*args, **kwargs):
        return JsonStubResponse(payload, 200)

    rows = run_with_stub(stub_get, fetch_msi.fetch_sealagom_feed, 'NAVAREA XII', fetch_msi.SEALAGOM_FEED_URLS[1][1])
    assert len(rows) == 1, f"Expected 1 valid SeaLagom item, got {len(rows)}"
    assert rows[0]['msgID'] == 'NAVAREA XII 857/26'
    assert rows[0]['category'] == 'SeaLagom'
    assert rows[0]['msgText'].startswith('291615Z NOV 26  NAVAREA XII 857/26.')
    processed = fetch_msi.process_msi_data(rows)
    assert len(processed) == 1
    assert processed[0]['notam_id'] == 'NAVAREA XII 857/26'
    assert processed[0]['from_utc'] == '2026-11-29T16:15:00Z'


def test_collect_msi_sources_falls_back_to_sealagom_on_nga_outage():
    payload = {
        "version": "https://jsonfeed.org/version/1.1",
        "items": [
            {
                "title": "HYDROARC 353/26",
                "date_published": "2026-11-24T01:42:00+00:00",
                "content_text": (
                    "BARENTS SEA. RUSSIA. 1. HAZARDOUS OPERATIONS, ROCKET LAUNCHING "
                    "0930Z TO 1100Z DAILY 28 NOV THRU 30 DEC IN AREA BOUND BY "
                    "74-14.06N 039-11.16E, 73-31.48N 044-22.53E."
                ),
            }
        ],
    }

    def stub_get(url, *args, **kwargs):
        if 'msi.nga.mil' in url:
            return StubResponse("", 503)
        if 'sealagom.com' in url:
            return JsonStubResponse(payload, 200)
        return StubResponse("", 404)

    rows = run_with_stub(stub_get, fetch_msi.collect_msi_sources)
    assert len(rows) == len(fetch_msi.SEALAGOM_FEED_URLS), f"Expected fallback rows from SeaLagom, got {len(rows)}"
    assert rows[0]['category'] == 'SeaLagom'


def test_main_preserves_existing_csv_on_total_failure():
    import tempfile
    old_cwd = os.getcwd()
    old_collect = fetch_msi.collect_msi_sources
    try:
        with tempfile.TemporaryDirectory() as tmpdir:
            os.chdir(tmpdir)
            with open('msi.csv', 'w', encoding='utf-8') as f:
                f.write(','.join(fetch_msi.CSV_HEADERS) + '\n')
                f.write('Maritime,,NAVAREA IV 1/26,MSI,2026-12-01T00:00:00Z,2026-12-10T00:00:00Z,30.0,-78.0,,,ROCKET,"[[[30.0,-78.0]]]"\n')
            fetch_msi.collect_msi_sources = lambda: []
            fetch_msi.main()
            assert fetch_msi._csv_has_data_rows('msi.csv'), "Expected existing msi.csv data rows to be preserved on total upstream failure"
    finally:
        fetch_msi.collect_msi_sources = old_collect
        os.chdir(old_cwd)


def test_fetch_uscg_notmar_supplement_parses_multi_area_and_filters_standing_zones():
    payload = {
        "USCG_NOTMAR_DATA": {
            "CODE": ["NOTMAR 59719", "NOTMAR 40014", "NOTMAR 59348"],
            "TIME": [
                "03 DEC 00:00 2026 UNTIL 17 DEC 23:59 2026",
                "26 MAR 00:00 2026 UNTIL 31 DEC 23:59 2027",
                "01 DEC 00:00 2026 UNTIL 15 DEC 23:59 2026",
            ],
            "GEOMETRY": ["", "", "POINT|C=N452347W1243332"],
            "RAWMESSAGE": [
                (
                    "USCG NOTMAR 59719\nA) USCG\nE) Hazardous operations will be conducted for Space X, NROL-53 Launch operations.\n"
                    "Hazard Area A:\n"
                    "34.46666667N, -120.46666667W\n33.55N, -121.06666667W\n31.3N, -123.6W\n"
                    "101350Z DEC TO 101534Z DEC 2026---- (PRIMARY)\n"
                    "Hazard Area B:\n"
                    "31.65N, -123.98333333W\n31.05N, -123.45W\n30.63333333N, -123.93333333W\n"
                    "161351Z DEC TO 161554Z DEC 2026---- (BACKUP DAY)\n"
                ),
                "USCG NOTMAR 40014\nA) USCG\nE) Space Force standing security zone 33 CFR 334.525.",
                "USCG NOTMAR 59348\nA) USCG\nE) Tillamook UAS Test Range unmanned aircraft operations.",
            ],
        }
    }

    def stub_get(*args, **kwargs):
        return JsonStubResponse(payload, 200)

    rows = run_with_stub(stub_get, fetch_msi.fetch_uscg_notmar_supplement)
    assert len(rows) == 1, f"Expected 1 active space USCG NOTMAR (standing + UAS filtered out), got {len(rows)}"
    assert rows[0]['msgID'] == 'USCG NOTMAR 59719'
    assert len(rows[0]['coords']) == 2, f"Expected 2 Hazard Area rings, got {len(rows[0]['coords'])}"
    processed = fetch_msi.process_msi_data(rows)
    assert len(processed) == 1
    assert processed[0]['notam_id'] == 'USCG NOTMAR 59719'
    assert processed[0]['from_utc'] == '2026-12-10T13:50:00Z'
    assert processed[0]['to_utc'] == '2026-12-16T15:54:00Z'


def test_uscg_coords_dms_dm_and_antimeridian_centroid():
    # 60401: DMS polygon + isolated Tower 2 coordinate in prose
    raw_60401 = (
        "USCG NOTMAR 60401\nA) USCG\nE) Gulf of America - Laguna Madre - Hazardous Space Operations --- "
        "Space reentry operations for Starship Flight 16:\n"
        "A. Reentry Hazard Area: 25-56-00N 097-09-00W, 25-56-00N 097-05-00W, 26-10-00N 096-22-00W, "
        "26-46-00N 097-28-00W and 25-58-00N 097-12-00W.\n"
        "Primary and backup reentry day hazard periods include: • 21/1923Z Dec 26 to 21/2229Z Dec 26\n"
        "• The primary Starship vehicle landing area is Starbase Tower 2, located at approximate position 25-59-49.1N 097-09-29.2W."
    )
    rings_60401 = fetch_msi._parse_uscg_coords_multi(raw_60401)
    assert len(rings_60401) == 1 and len(rings_60401[0]) == 5, f"Expected 1 ring with 5 DMS points, got {rings_60401}"
    assert abs(rings_60401[0][0][0] - 25.933333) < 1e-4 and abs(rings_60401[0][0][1] - (-97.15)) < 1e-4, rings_60401[0][0]

    # 59524: DM polygon crossing the antimeridian (153E -> 179E -> 176W -> 150W)
    raw_59524 = (
        "USCG NOTMAR 59524\nA) USCG\nE) Potential for space debris from Starship Flight 16:\n"
        "09-09N 153-46E, 22-43N 179-15E, 24-51N 176-13W, 30-33N 150-16W, 19-21N 178-12E"
    )
    rings_59524 = fetch_msi._parse_uscg_coords_multi(raw_59524)
    assert len(rings_59524) == 1 and len(rings_59524[0]) == 5, f"Expected 1 ring with 5 DM points, got {rings_59524}"
    assert abs(rings_59524[0][0][0] - 9.15) < 1e-4 and abs(rings_59524[0][0][1] - 153.766667) < 1e-4, rings_59524[0][0]
    assert abs(rings_59524[0][2][0] - 24.85) < 1e-4 and abs(rings_59524[0][2][1] - (-176.216667)) < 1e-4, rings_59524[0][2]
    proc = fetch_msi.process_msi_data([{'msgID': 'USCG NOTMAR 59524', 'msgText': raw_59524, 'category': 'USCG NOTMAR', 'coords': rings_59524}])
    assert len(proc) == 1 and abs(proc[0]['lon']) > 150, f"Expected mid-Pacific antimeridian centroid, got lon={proc[0]['lon']}"


test_fetch_txt_url_parses_blocks()
test_fetch_txt_url_handles_http_error()
test_fetch_html_url_extracts_text()
test_fetch_html_url_strips_script_content()
test_fetch_html_url_handles_http_error()
test_fetch_sealagom_feed_parses_json_feed()
test_collect_msi_sources_falls_back_to_sealagom_on_nga_outage()
test_main_preserves_existing_csv_on_total_failure()
test_fetch_uscg_notmar_supplement_parses_multi_area_and_filters_standing_zones()
test_uscg_coords_dms_dm_and_antimeridian_centroid()
print("test_msi_fetch_single passed")
