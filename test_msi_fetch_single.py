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


test_fetch_txt_url_parses_blocks()
test_fetch_txt_url_handles_http_error()
test_fetch_html_url_extracts_text()
test_fetch_html_url_strips_script_content()
test_fetch_html_url_handles_http_error()
test_fetch_sealagom_feed_parses_json_feed()
test_collect_msi_sources_falls_back_to_sealagom_on_nga_outage()
test_main_preserves_existing_csv_on_total_failure()
print("test_msi_fetch_single passed")
