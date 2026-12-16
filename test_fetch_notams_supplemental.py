#!/usr/bin/env python3
from fetch_notams import (
    COUNTRY_FETCH_RETRIES,
    FAA_SUPPLEMENTAL_FIRS,
    fetch_global_notam_supplement,
    _normalize_notam_number,
    _parse_q_line,
    _passes_filters,
    fetch_country,
    fetch_notammap,
    merge_notams,
    _build_straight_line_corridor_polygon,
    _correlate_silent_launch_notam,
    _load_launch_site_coordinates,
    _resolve_launch_site_coordinates,
)
import datetime


def test_normalize_notam_number():
    assert _normalize_notam_number('A0787/26') == ('A', 787, '2026')
    assert _normalize_notam_number('Q3520/2026') == ('Q', 3520, '2026')
    assert _normalize_notam_number('invalid') == ('', '', '')


def test_parse_q_line():
    raw = (
        "A0787/26 NOTAMN Q) ZXXX/QRDCA/IV/BO/W/000/999/3349N11036E013 "
        "A) ZLHW ZHWH B) 2603252243 C) 2603252305 E) ... F) SFC G) UNL"
    )
    lat, lon, radius, qcode = _parse_q_line(raw)
    assert qcode == 'QRDCA'
    assert abs(lat - 33.816667) < 1e-5
    assert abs(lon - 110.6) < 1e-5
    assert radius == '013'


def test_parse_q_line_accepts_icao_center_radius_separator():
    raw = (
        'K2360/26 NOTAMN Q)UACN/QRDCA/IV/BO/W/000/999/4723N06722E/022 '
        'A)UACN B)2609091545 C)2609131610 E)DANGER AREA UAD26 ACTIVATED F)GND G)UNL'
    )
    lat, lon, radius, qcode = _parse_q_line(raw)
    assert qcode == 'QRDCA'
    assert abs(lat - 47.383333) < 1e-5
    assert abs(lon - 67.366667) < 1e-5
    assert radius == '022'


def test_official_kazakhstan_feed_correlates_baikonur_danger_area(monkeypatch):
    import fetch_notams

    class FakeResponse:
        status_code = 200
        text = (
            '(K2360/26 NOTAMN Q)UACN/QRDCA/IV/BO/W/000/999/4723N06722E/022 '
            'A)UACN B)2609091545 C)2609131610 D)09 1545-1745 '
            'E)DANGER AREA UAD26 ACTIVATED F)GND G)UNL [Published 09 Sep]'
        )

    monkeypatch.setattr(fetch_notams.requests, 'get', lambda *args, **kwargs: FakeResponse())
    monkeypatch.setattr(fetch_notams, '_is_in_time_window', lambda _from, _to: True)
    rows = fetch_notams.fetch_kazakhstan_notams([{
        'mission': 'Progress MS-35',
        'time': datetime.datetime(2026, 9, 9, 16, 15),
        'site': 'Baikonur Cosmodrome',
        'lat': 45.964,
        'lon': 63.305,
    }])

    assert [row['notam']['notam_id'] for row in rows] == ['K2360/26']


def test_local_upcoming_schedule_supplies_baikonur_context(tmp_path):
    import fetch_notams

    path = tmp_path / 'upcoming_launches.csv'
    path.write_text(
        'Launch Date and Time (UTC),Launch Site (Abbrv.),Latitude,Longitude,'
        'Launch Vehicle,Official Payload Name,Launch Site (Full),Launch Pad,'
        'Location Slug,Details URL,Description\n'
        '2026 SEP 16 1333,Baikonur,45.996034,63.564003,Soyuz 2.1b,'
        'Progress MS-35 (96P),Baikonur Cosmodrome,31/6,,,'
        'Manual schedule\n',
        encoding='utf-8',
    )

    contexts = fetch_notams._load_local_upcoming_launch_context(str(path))
    assert contexts == [{
        'mission': 'Progress MS-35 (96P)',
        'time': datetime.datetime(2026, 9, 16, 13, 33),
        'site': 'Baikonur Cosmodrome',
        'lat': 45.996034,
        'lon': 63.564003,
    }]


def test_official_feed_correlates_progress_ms35_baikonur_chain(monkeypatch):
    import fetch_notams

    class FakeResponse:
        status_code = 200
        text = (
            '(C6157/26 NOTAMN Q)UAII/QRPCA/IV/NBO/W/000/999/4600N06334E/017 '
            'A)UAII B)2609161320 C)2609191245 '
            'D)SEP 16 1320-1350, SEP 18 1230-1300, SEP 19 1215-1245 '
            'E)PROHIBITED AREA ACTIVATED IN AREA RADIUS 16,2 NM CENTRE 455946N 0633351E F)GND G)UNL [Published 12 Sep] '
            '(K2526/26 NOTAMN Q)UACN/QRDCA/IV/BO/W/000/999/4723N06722E/022 '
            'A)UACN B)2609161300 C)2609191350 '
            'D)SEP 16 1300-1500, SEP 18 1215-1415, SEP 19 1150-1350 '
            'E)DANGER AREA UAD26 ACTIVATED F)GND G)UNL [Published 12 Sep] '
            '(A5906/26 NOTAMN Q)UAAA/QRDCA/IV/BO/W/000/999/5054N08323E/033 '
            'A)UAAA B)2609161325 C)2609191250 '
            'D)SEP 16 1325-1355, SEP 18 1240-1310, SEP 19 1220-1250 '
            'E)DANGER AREA UAD31 ACTIVATED F)GND G)UNL [Published 12 Sep]'
        )

    monkeypatch.setattr(fetch_notams.requests, 'get', lambda *args, **kwargs: FakeResponse())
    monkeypatch.setattr(fetch_notams, '_is_in_time_window', lambda _from, _to: True)
    rows = fetch_notams.fetch_kazakhstan_notams([{
        'mission': 'Progress MS-35 (96P)',
        'time': datetime.datetime(2026, 9, 16, 13, 33),
        'site': 'Baikonur Cosmodrome',
        'lat': 45.996034,
        'lon': 63.564003,
    }])

    assert [row['notam']['notam_id'] for row in rows] == ['C6157/26', 'K2526/26', 'A5906/26']


def test_merge_notams_dedupes_by_notam_id():
    primary = [
        {'id': '1', 'notam': {'series': 'A', 'number': 787, 'year': '2026', 'raw': 'x'}},
        {'id': '2', 'notam': {'series': 'A', 'number': 760, 'year': '2026', 'raw': 'y'}},
    ]
    supplemental = [
        {'id': '9', 'notam': {'series': 'A', 'number': 787, 'year': '2026', 'raw': 'new'}},
        {'id': '3', 'notam': {'series': 'A', 'number': 761, 'year': '2026', 'raw': 'z'}},
    ]
    merged = merge_notams(primary, supplemental)
    assert [item['id'] for item in merged] == ['1', '2', '3']

def test_faa_supplemental_firs_include_zxxx():
    assert 'ZXXX' in FAA_SUPPLEMENTAL_FIRS
    assert 'ZBPE' in FAA_SUPPLEMENTAL_FIRS
    assert 'RPHI' in FAA_SUPPLEMENTAL_FIRS
    assert 'UACN' in FAA_SUPPLEMENTAL_FIRS


def test_french_guiana_launch_coverage_includes_downrange_firs():
    import fetch_notams

    assert {'SOOO', 'TTZP', 'KZWY'}.issubset(set(FAA_SUPPLEMENTAL_FIRS))
    assert fetch_notams.LAUNCH_SITE_FIRS['guiana space centre (kourou)'] == {
        'SOOO', 'TTZP', 'KZWY'
    }


def test_local_upcoming_schedule_supplies_sentinel_3c_context():
    import fetch_notams

    contexts = fetch_notams._load_local_upcoming_launch_context(
        'upcoming_launches.csv'
    )
    sentinel = next(item for item in contexts if 'Sentinel-3C' in item['mission'])
    assert sentinel == {
        'mission': 'Sentinel-3C & FLEX',
        'time': datetime.datetime(2026, 9, 15, 1, 21),
        'site': 'Guiana Space Centre (Kourou)',
        'lat': 5.239,
        'lon': -52.768,
    }


def test_vandenberg_ussf259_coverage_and_local_context():
    import fetch_notams

    assert {'KZLA', 'KZAK'}.issubset(set(FAA_SUPPLEMENTAL_FIRS))
    for alias in ('vandenberg space force base', 'vandenberg sfb', 'vsfb', 'slc-4e'):
        assert fetch_notams.LAUNCH_SITE_FIRS[alias] == {'KZLA', 'KZAK'}

    contexts = fetch_notams._load_local_upcoming_launch_context(
        'upcoming_launches.csv'
    )
    ussf = next(item for item in contexts if item['mission'] == 'USSF-259')
    assert ussf == {
        'mission': 'USSF-259',
        'time': datetime.datetime(2026, 9, 16, 1, 0),
        'site': 'Vandenberg Space Force Base',
        'lat': 34.632,
        'lon': -120.611,
    }


def test_rocket_lab_mahia_coverage_includes_local_and_downrange_firs():
    import fetch_notams

    assert {'NZZC', 'NZZO'}.issubset(set(FAA_SUPPLEMENTAL_FIRS))
    for alias in (
        'rocket lab launch complex 1',
        'rocket lab launch complex, mahia peninsula',
        'rocket lab launch complex mahia peninsula',
        'lc-1',
        'mahia peninsula',
    ):
        assert fetch_notams.LAUNCH_SITE_FIRS[alias] == {'NZZC', 'NZZO'}

    sites = _load_launch_site_coordinates()
    assert _resolve_launch_site_coordinates(
        'Rocket Lab Launch Complex, Mahia Peninsula', sites
    ) == sites['rocket lab launch complex 1']


def test_remote_rocket_lab_mahia_context_uses_api_record(monkeypatch):
    import fetch_notams

    class FakeResponse:
        status_code = 200

        def json(self):
            return {
                'result': [{
                    'name': 'Owl By The Dozen',
                    't0': None,
                    'win_open': '2026-09-19T03:15:00Z',
                    'pad': {
                        'location': {
                            'name': 'Rocket Lab Launch Complex, Mahia Peninsula'
                        }
                    },
                }]
            }

    monkeypatch.setattr(
        fetch_notams, '_load_local_upcoming_launch_context', lambda: []
    )
    monkeypatch.setattr(
        fetch_notams.requests, 'get', lambda *args, **kwargs: FakeResponse()
    )

    assert fetch_notams.fetch_upcoming_launch_context() == [{
        'mission': 'Owl By The Dozen',
        'time': datetime.datetime(2026, 9, 19, 3, 15),
        'site': 'Rocket Lab Launch Complex, Mahia Peninsula',
        'lat': -39.261,
        'lon': 177.865,
    }]


def test_french_guiana_manual_fallback_contains_current_vv30_records():
    import fetch_notams

    rows = fetch_notams.fetch_french_guiana_manual_notams()
    ids = {row['notam']['notam_id'] for row in rows}
    required_ids = {
        'G0275/26', 'G0276/26', 'G0277/26', 'G0278/26',
        'G0280/26', 'A1026/26',
    }
    assert required_ids.issubset(ids)
    assert ids.issubset(required_ids | {'A1400/26'})
    assert next(row for row in rows if row['notam']['notam_id'] == 'A1026/26')[
        'notam'
    ]['polygon']


def test_fetch_country_retries_retryable_status():
    import fetch_notams

    class FakeResponse:
        def __init__(self, status_code, payload=None):
            self.status_code = status_code
            self._payload = payload or {}

        def json(self):
            return self._payload

    calls = {'count': 0}

    def fake_get(url, headers=None, timeout=None):
        calls['count'] += 1
        if calls['count'] < COUNTRY_FETCH_RETRIES:
            return FakeResponse(503)
        return FakeResponse(200, {'notams': [{'id': 'ok'}]})

    original_get = fetch_notams.requests.get
    original_sleep = fetch_notams.time.sleep
    fetch_notams.requests.get = fake_get
    fetch_notams.time.sleep = lambda _: None
    try:
        result = fetch_country('Testland')
    finally:
        fetch_notams.requests.get = original_get
        fetch_notams.time.sleep = original_sleep

    assert calls['count'] == COUNTRY_FETCH_RETRIES
    assert result == [{'id': 'ok'}]


def test_fetch_country_returns_empty_list_by_default_after_retries():
    import fetch_notams

    class FakeResponse:
        def __init__(self, status_code):
            self.status_code = status_code

        def json(self):
            return {}

    def fake_get(url, headers=None, timeout=None):
        return FakeResponse(503)

    original_get = fetch_notams.requests.get
    original_sleep = fetch_notams.time.sleep
    fetch_notams.requests.get = fake_get
    fetch_notams.time.sleep = lambda _: None
    try:
        result = fetch_country('AlwaysFailLand')
    finally:
        fetch_notams.requests.get = original_get
        fetch_notams.time.sleep = original_sleep

    assert result == []


def test_fetch_notammap_sequential_retry_for_failed_country():
    import fetch_notams

    attempts = {'A': 0, 'B': 0}

    def fake_fetch_countries():
        return ['A', 'B']

    def fake_fetch_country(country, report_failure=False):
        attempts[country] += 1
        if country == 'A' and attempts[country] == 1:
            return None
        return [{'id': country, 'notam': {'raw': 'ROCKET UNL', 'from': '', 'to': ''}}]

    original_fetch_countries = fetch_notams.fetch_countries
    original_fetch_country = fetch_notams.fetch_country
    fetch_notams.fetch_countries = fake_fetch_countries
    fetch_notams.fetch_country = fake_fetch_country
    try:
        items = fetch_notammap()
    finally:
        fetch_notams.fetch_countries = original_fetch_countries
        fetch_notams.fetch_country = original_fetch_country

    assert attempts['A'] == 2
    assert attempts['B'] == 1
    assert sorted(item['id'] for item in items) == ['A', 'B']


def test_fetch_country_fallback_slug_handles_accents_and_apostrophe():
    import fetch_notams

    class FakeResponse:
        def __init__(self, status_code, payload=None):
            self.status_code = status_code
            self._payload = payload or {}

        def json(self):
            return self._payload

    urls = []

    def fake_get(url, headers=None, timeout=None):
        urls.append(url)
        if url.endswith('Cote_dIvoire.json'):
            return FakeResponse(200, {'notams': [{'id': 'ok'}]})
        return FakeResponse(404)

    original_get = fetch_notams.requests.get
    original_sleep = fetch_notams.time.sleep
    fetch_notams.requests.get = fake_get
    fetch_notams.time.sleep = lambda _: None
    try:
        result = fetch_country("Côte d'Ivoire")
    finally:
        fetch_notams.requests.get = original_get
        fetch_notams.time.sleep = original_sleep

    assert result == [{'id': 'ok'}]
    assert len(urls) >= 2
    assert any(url.endswith('Cote_dIvoire.json') for url in urls)


def test_passes_filters_rejects_generic_unl_and_qcodes_without_launch_evidence():
    assert _passes_filters({
        'raw': 'A TEMPORARY DANGER AREA ESTABLISHED BOUNDED BY ...',
        'notamCode': 'QRDCA',
        'from': '',
        'to': '',
    }) is False

    assert _passes_filters({
        'raw': (
            'K0854/26 TEMPORARY RESTRICTED AREA (ARCA 14) ACT. '
            'LDG/TKOF OPS PPR. F) GND G) UNL'
        ),
        'notamCode': 'QRTCA',
        'from': '',
        'to': '',
    }) is False

    assert _passes_filters({
        'raw': 'FRNG (LIVE FIRE) WILL TAKE PLACE F) GND G) FL330',
        'notamCode': 'QWMLW',
        'from': '',
        'to': '',
    }) is False

    assert _passes_filters({
        'raw': 'A TEMPORARY DANGER AREA ESTABLISHED BOUNDED BY ... F) GND G) UNL',
        'notamCode': 'QRDCA',
        '_trusted_launch_source': True,
        'from': '',
        'to': '',
    }) is True

    assert _passes_filters({
        'raw': 'SPECIAL OPS (AEROSPACE FLT ACT) WITH EST FALL AREA OF UNBURNED DEBRIS',
        'notamCode': 'QWMLW',
        'from': '',
        'to': '',
    }) is True


def test_passes_filters_does_not_treat_airspace_as_space_keyword():
    assert _passes_filters({
        'raw': 'TEMPORARY RESTRICTED AIRSPACE FOR ROUTINE TRAINING',
        'notamCode': 'QRTCA',
        'from': '',
        'to': '',
    }) is False


def test_silent_baikonur_launch_notams_require_time_and_space_correlation(monkeypatch):
    # These fixtures are intentionally historical; keep the test focused on
    # correlation rather than the wall-clock freshness filter.
    import fetch_notams
    monkeypatch.setattr(fetch_notams, '_is_in_time_window', lambda _from, _to: True)
    launch = [{
        'mission': 'Soyuz MS-29',
        'time': datetime.datetime(2026, 7, 14, 14, 47),
        'site': 'Baikonur Cosmodrome',
        'lat': 45.964,
        'lon': 63.305,
    }]
    raw = (
        'K1569/26 NOTAMN Q) UAXX/QRPCA/IV/NBO/W /000/999/4859N07306E435 '
        'A) UACN UAAA UAII B) 2607141447 C) 2607141522 '
        'E) PROHIBITED AREA ACTIVATED 40.5 NM EITHER SIDE OF A STRAIGHT LINE '
        'DEFINED BY: 455946N 0633351E - 473200N 0680000E - '
        '503000N 0801200E - 505600N 0834100E F) GND G) UNL'
    )
    notam = {
        'raw': raw,
        'notamCode': 'QRPCA',
        'from': '2026-07-14T14:47:00Z',
        'to': '2026-07-14T15:22:00Z',
        'latitude': 48.983333,
        'longitude': 73.1,
        'radius': '',
    }

    assert _passes_filters(dict(notam)) is False
    assert _correlate_silent_launch_notam(notam, launch) == 'Soyuz MS-29'
    assert _passes_filters(notam) is True
    assert len(notam['polygon']) == 8

    unrelated_time = dict(notam)
    unrelated_time.pop('_trusted_launch_source', None)
    unrelated_time.pop('_launch_match', None)
    unrelated_time['from'] = '2026-07-14T16:13:00Z'
    unrelated_time['to'] = '2026-07-14T16:43:00Z'
    assert _correlate_silent_launch_notam(unrelated_time, launch) == ''
    assert _passes_filters(unrelated_time) is False

    daily_area = dict(notam)
    daily_area.pop('_trusted_launch_source', None)
    daily_area.pop('_launch_match', None)
    daily_area['raw'] = (
        'C4542/26 NOTAMN Q) UATT/QRPCA/IV/NBO/W /000/999/4824N04814E061 '
        'A) UATT B) 2607140600 C) 2607191400 D) DAILY 0600-1400 '
        'E) PROHIBITED AREA ACTIVATED F) GND G) UNL'
    )
    daily_area['from'] = '2026-07-14T06:00:00Z'
    daily_area['to'] = '2026-07-19T14:00:00Z'
    daily_area['latitude'] = 48.4
    daily_area['longitude'] = 48.233333
    assert _correlate_silent_launch_notam(daily_area, launch) == ''


def test_named_danger_area_can_match_launch_without_rocket_keyword(monkeypatch):
    import fetch_notams
    monkeypatch.setattr(fetch_notams, '_is_in_time_window', lambda _from, _to: True)
    launch = [{
        'mission': 'Soyuz MS-29',
        'time': datetime.datetime(2026, 7, 14, 14, 47),
        'site': 'Baikonur Cosmodrome',
        'lat': 45.964,
        'lon': 63.305,
    }]
    notam = {
        'raw': (
            'K1599/26 NOTAMN Q) UACN/QRDCA/IV/BO /W /000/999/4723N06722E022 '
            'A) UACN B) 2607141430 C) 2607181630 '
            'E) DANGER AREA UAD26 ACTIVATED. F) GND G) UNL'
        ),
        'notamCode': 'QRDCA',
        'from': '2026-07-14T14:30:00Z',
        'to': '2026-07-18T16:30:00Z',
        'latitude': 47.383333,
        'longitude': 67.366667,
        'radius': '022',
    }
    assert _correlate_silent_launch_notam(notam, launch) == 'Soyuz MS-29'
    assert _passes_filters(notam) is True


def test_straight_line_corridor_geometry_is_buffered_not_centerline():
    raw = (
        'E) PROHIBITED AREA ACTIVATED 40.5 NM EITHER SIDE OF A STRAIGHT LINE '
        'DEFINED BY: 455946N 0633351E - 473200N 0680000E - '
        '503000N 0801200E - 505600N 0834100E F) GND G) UNL'
    )
    polygon = _build_straight_line_corridor_polygon(raw)
    assert len(polygon) == 8
    assert polygon[0] != [45.996111, 63.564167]


def test_raw_coordinate_parser_keeps_f2572_as_one_three_vertex_ring():
    from fetch_notams import _extract_raw_coordinate_rings

    raw = (
        'F2572/26 NOTAMN Q) YMMM/QWMLW/IV/BO/W/000/999/6230S16247E020 '
        'A) YMMM E) CHARACTERISTICS OF IMPACT AREA: '
        '621200S 1630000E 624100S 1630000E 623300S 1623336E '
        '621200S 1630000E F) SFC G) UNL'
    )
    rings = _extract_raw_coordinate_rings(raw)
    assert rings == [[[-62.2, 163.0], [-62.683333, 163.0], [-62.55, 162.56]]]


def test_raw_coordinate_parser_splits_a5852_into_two_closed_rings():
    from fetch_notams import _extract_raw_coordinate_rings

    raw = (
        'A5852/26 NOTAMN Q) ENOB/QRDCA/IV/BO/W/000/999/7540N02149E051 '
        'A) ENOB E) ACTIVATED PSN 763000N 0220000E - 752000N 0244000E - '
        '745000N 0214000E - 755000N 0184000E - 763000N 0220000E - '
        '(763000N 0220000E) IMPACT AREA. SIMILAR ACTIVITIES AT PSN '
        '705600N 0320500E - 701000N 0320500E - 700928N 0320152E - '
        '701500N 0315000E - 703007N 0315000E - 703622N 0314318E - '
        '705600N 0320500E - (705600N 0320500E) F) GND G) UNL'
    )
    rings = _extract_raw_coordinate_rings(raw)
    assert [len(ring) for ring in rings] == [4, 6]
    assert rings[0][0] == [76.5, 22.0]
    assert rings[1][0] == [70.933333, 32.083333]


def test_fetch_notammap_exits_when_country_list_empty():
    """fetch_notammap() must abort (sys.exit(1)) when notammap.org returns no countries."""
    import fetch_notams

    def fake_fetch_countries():
        return []

    original_fetch_countries = fetch_notams.fetch_countries
    fetch_notams.fetch_countries = fake_fetch_countries
    try:
        exited = False
        try:
            fetch_notams.fetch_notammap()
        except SystemExit as e:
            exited = True
            assert e.code == 1, f"Expected exit code 1, got {e.code}"
        assert exited, "fetch_notammap() should have called sys.exit(1) for empty country list"
    finally:
        fetch_notams.fetch_countries = original_fetch_countries


def test_fetch_faa_notams_logs_non_200():
    """fetch_faa_notams() logs a message when the FAA endpoint returns non-200."""
    import fetch_notams
    import io
    from contextlib import redirect_stdout

    class FakeResponse:
        def __init__(self, status_code):
            self.status_code = status_code

    original_session_cls = fetch_notams.requests.Session

    class _Session:
        headers = type('H', (), {'update': lambda self, h: None})()
        def post(self, url, data=None, timeout=None):
            return FakeResponse(503)

    fetch_notams.requests.Session = lambda: _Session()
    buf = io.StringIO()
    try:
        with redirect_stdout(buf):
            fetch_notams.fetch_faa_notams()
    finally:
        fetch_notams.requests.Session = original_session_cls

    output = buf.getvalue()
    assert 'Non-200' in output or '503' in output, (
        f"Expected non-200 log in output, got: {output!r}"
    )


def test_fetch_faa_notams_logs_non_json_response():
    """fetch_faa_notams() logs a message when the FAA endpoint returns non-JSON."""
    import fetch_notams
    import io
    from contextlib import redirect_stdout

    class FakeResponse:
        status_code = 200
        def json(self):
            raise ValueError("not valid JSON")

    class _Session:
        headers = type('H', (), {'update': lambda self, h: None})()
        def post(self, url, data=None, timeout=None):
            return FakeResponse()

    original_session_cls = fetch_notams.requests.Session
    fetch_notams.requests.Session = lambda: _Session()
    buf = io.StringIO()
    try:
        with redirect_stdout(buf):
            fetch_notams.fetch_faa_notams()
    finally:
        fetch_notams.requests.Session = original_session_cls

    output = buf.getvalue()
    assert 'Non-JSON' in output or 'not valid JSON' in output, (
        f"Expected non-JSON log in output, got: {output!r}"
    )


def test_fetch_faa_notams_reaches_third_page_for_launch_record(monkeypatch):
    """A launch NOTAM on FAA page 3 must not be silently omitted."""
    import fetch_notams

    class FakeResponse:
        status_code = 200

        def __init__(self, items):
            self._items = items

        def json(self):
            return {'notamList': self._items}

    def filler_items(offset):
        return [
            {
                'transactionID': f'filler-{offset + index}',
                'notamNumber': f'G{offset + index:04d}/26',
                'startDate': '07/01/2026 0000',
                'endDate': '07/31/2026 2359',
                'icaoMessage': 'ROUTINE AIRSPACE INFORMATION',
            }
            for index in range(fetch_notams.FAA_PAGE_SIZE)
        ]

    launch_item = {
        'transactionID': 'faa-vomf-a2136',
        'notamNumber': 'A2136/26',
        'startDate': '07/18/2026 0500',
        'endDate': '08/04/2026 0900',
        'icaoMessage': (
            'A2136/26 NOTAMN Q) VOMF/QWMLW/IV/BO/W/000/999/ '
            'A) VOMF B) 2607180500 C) 2608040900 D) 0500-0900 '
            'E) ROCKET LAUNCH FM SHAR RANGE, SRIHARIKOTA. '
            'LAUNCH PAD COORD: 134400N 0801406E. '
            'DANGER ZONE -2 BOUNDED BY 1115N 08205E - 1135N 08225E - '
            '1010N 08330E - 0950N 08310E - 1115N 08205E. F) GND G) UNL'
        ),
    }

    class _Session:
        headers = type('H', (), {'update': lambda self, h: None})()

        def post(self, url, data=None, timeout=None):
            offset = int(data['offset'])
            if offset in (0, 30):
                return FakeResponse(filler_items(offset))
            if offset == 60:
                return FakeResponse([launch_item])
            return FakeResponse([])

    originals = {
        'session': fetch_notams.requests.Session,
        'firs': fetch_notams.FAA_SUPPLEMENTAL_FIRS,
        'delay': fetch_notams.FAA_REQUEST_DELAY_SECONDS,
    }
    fetch_notams.requests.Session = lambda: _Session()
    fetch_notams.FAA_SUPPLEMENTAL_FIRS = ['VOMF']
    fetch_notams.FAA_REQUEST_DELAY_SECONDS = 0
    monkeypatch.setattr(fetch_notams, '_is_in_time_window', lambda _from, _to: True)
    try:
        rows = fetch_notams.fetch_faa_notams()
    finally:
        fetch_notams.requests.Session = originals['session']
        fetch_notams.FAA_SUPPLEMENTAL_FIRS = originals['firs']
        fetch_notams.FAA_REQUEST_DELAY_SECONDS = originals['delay']

    matches = [
        row for row in rows
        if row['notam'].get('series') == 'A'
        and str(row['notam'].get('number')) == '2136'
        and str(row['notam'].get('year')) == '2026'
    ]
    assert matches, 'Expected third-page VOMF launch NOTAM A2136/26 to be fetched'
    assert matches[0]['notam'].get('polygon') == [
        [11.25, 82.083333],
        [11.583333, 82.416667],
        [10.166667, 83.5],
        [9.833333, 83.166667],
    ]
    assert matches[0]['notam'].get('latitude') == 10.708333
    assert matches[0]['notam'].get('longitude') == 82.791667


def test_global_supplement_parses_key_notams(monkeypatch):
    import fetch_notams

    class FakeResponse:
        status_code = 200
        def json(self):
            return {
                'features': [
                    {
                        'id': 'x1',
                        'eventType': 'launch',
                        'country': 'china',
                        'name': 'A1417/26',
                        'description': (
                            '05/03/2026 0502 A1417/26 NOTAMN\n'
                            'Q)ZBPE/QRDCA/IV/BO/W/000/999/3554N11209E013\n'
                            'A)ZBPE B)2608121149 C)2608121209\n'
                            'E) A TEMPORARY DANGER AREA ESTABLISHED BOUNDED BY: ...'
                        )
                    },
                    {
                        'id': 'x2',
                        'eventType': 'missile',
                        'country': 'philippines',
                        'name': 'B1768/26',
                        'description': (
                            '04/28/2026 0358 B1768/26 NOTAMN\n'
                            'Q) RPHI/QWMLW/IV/BO /W /000/999/1921N11925E047\n'
                            'A) RPHI B) 2608011600 C) 2608052200\n'
                            'E) SPECIAL OPS (AEROSPACE FLT ACT) WILL BE CONDUCTED BY CHINA.'
                        )
                    },
                    {
                        'id': 'x3',
                        'eventType': 'other',
                        'country': 'china',
                        'name': 'IGNORED',
                        'description': 'IGNORED'
                    }
                ]
            }

    original_get = fetch_notams.requests.get
    fetch_notams.requests.get = lambda *args, **kwargs: FakeResponse()
    monkeypatch.setattr(fetch_notams, '_is_in_time_window', lambda _from, _to: True)
    try:
        rows = fetch_global_notam_supplement()
    finally:
        fetch_notams.requests.get = original_get

    ids = {f"{r['notam']['series']}{r['notam']['number']}/{r['notam']['year'][-2:]}" for r in rows}
    assert 'A1417/26' in ids
    assert 'B1768/26' in ids
    assert all(r['notam']['notamCode'] in {'QRDCA', 'QWMLW'} for r in rows)


def test_global_supplement_parses_current_joey_data_dict_schema():
    import fetch_notams

    raws = [
        (
            'B3426/26 NOTAMN\nQ) RPHI/QWMLW/IV/BO /W /000/999/1245N11610E038\n'
            'A) RPHI B) 2607241100 C) 2607301400\n'
            'E) SPECIAL OPS (AEROSPACE FLT ACT) WILL BE CONDUCTED BY CHINA.\nF) SFC G) UNL'
        ),
        (
            'B3427/26 NOTAMN\nQ) RPHI/QWMLW/IV/BO /W /000/999/0811N11926E046\n'
            'A) RPHI B) 2607241100 C) 2607301400\n'
            'E) SPECIAL OPS (AEROSPACE FLT ACT) WILL BE CONDUCTED BY CHINA.\nF) SFC G) UNL'
        ),
        (
            'P3221/26 NOTAMN\nQ)RJJJ/QXXXX/IV/NBO/E/000/999/2208N12739E029\n'
            'A)RJJJ B)2607231100 C)2607261400\n'
            'E)DUE TO AN AEROSPACE FLIGHT ACTIVITY.\nF)SFC G)UNL'
        ),
    ]
    payload = {
        'NOTAM_DATA': {
            'CODE': ['B3426/26', 'B3427/26', 'P3221/26'],
            'COORDINATES': [
                'N130200E1153700-N132100E1160400-N122800E1164300-N121000E1161600-N130200E1153700',
                'N083500E1184800-N085400E1191500-N084300E1192900-N075000E1200600-N072600E1193000-N081900E1185300-N083500E1184800',
                'N2206E12809-N2225E12715-N2210E12709-N2151E12803-N2206E12809',
            ],
            'PLATID': ['81760689', '81760830', '81648331'],
            'RAWMESSAGE': raws,
            'SOURCE': ['NOTAM', 'NOTAM', 'NOTAM'],
            'FIR': ['RPHI', 'RPHI', 'RJJJ'],
        }
    }

    class FakeResponse:
        status_code = 200
        def json(self):
            return payload

    original_get = fetch_notams.requests.get
    original_window = fetch_notams._is_in_time_window
    fetch_notams.requests.get = lambda *args, **kwargs: FakeResponse()
    fetch_notams._is_in_time_window = lambda *_: True
    try:
        rows = fetch_notams.fetch_global_notam_supplement()
    finally:
        fetch_notams.requests.get = original_get
        fetch_notams._is_in_time_window = original_window

    by_id = {row['notam']['notam_id']: row for row in rows}
    assert set(by_id) == {'B3426/26', 'B3427/26', 'P3221/26'}
    assert len(by_id['B3426/26']['notam']['polygon']) == 4
    assert len(by_id['B3427/26']['notam']['polygon']) == 6
    assert len(by_id['P3221/26']['notam']['polygon']) == 4
    assert by_id['B3426/26']['notam']['polygon'][0] == [13.033333, 115.616667]
    assert by_id['P3221/26']['notam']['polygon'][0] == [22.1, 128.15]
    assert by_id['B3426/26']['_country'] == 'PHILIPPINES'
    assert by_id['P3221/26']['_country'] == 'JAPAN'


def test_global_supplement_parses_focused_joey_data_dict_schema(monkeypatch):
    import fetch_notams

    payload = {
        'FOCUSED_NOTAM_DATA': {
            'CODE': ['A4456/26', 'A4457/26', 'A4631/26', 'A4632/26'],
            'GEOMETRY': [
                'PATH|M=N333400E1103100|L=N333200E1104400|L=N331000E1104100|L=N331100E1102700|Z',
                'PATH|M=N303500E1095700|L=N303300E1101900|L=N295400E1101300|L=N295700E1095100|Z',
                'PATH|M=N395800E0995300|L=N395600E1001500|L=N393900E1001200|L=N394100E0995000|Z',
                'PATH|M=N293700E0980200|L=N293400E0983400|L=N284400E0982700|L=N284800E0975500|Z',
            ],
            'PLATID': [
                'ZHWH_I_ZBBBYNYX_A4456_26',
                'ZHWH_I_ZBBBYNYX_A4457_26',
                'ZLHW_I_ZBBBYNYX_A4631_26',
                'ZPKM_I_ZBBBYNYX_A4632_26',
            ],
            'RAWMESSAGE': [
                'A4456/26 NOTAMN Q)ZXXX/QRDCA/IV/BO/W/000/999/3322N11036E013 A)ZLHW ZHWH B)2609191043 C)2609191106 E)A TEMPORARY DANGER AREA ESTABLISHED F)SFC G)UNL',
                'A4457/26 NOTAMN Q)ZHWH/QRDCA/IV/BO/W/000/999/3015N11005E022 A)ZHWH B)2609191044 C)2609191111 E)A TEMPORARY DANGER AREA ESTABLISHED F)SFC G)UNL',
                'A4631/26 NOTAMN Q)ZLHW/QRDCA/IV/BO/W/000/999/3948N10002E012 A)ZLHW B)2609200354 C)2609200415 E)A TEMPORARY DANGER AREA ESTABLISHED F)SFC G)UNL',
                'A4632/26 NOTAMN Q)ZPKM/QRDCA/IV/BO/W/000/999/2910N09814E029 A)ZPKM B)2609200356 C)2609200435 E)A TEMPORARY DANGER AREA ESTABLISHED F)SFC G)UNL',
            ],
            'SOURCE': ['NOTAM', 'NOTAM', 'NOTAM', 'NOTAM'],
            'FIR': ['ZLHW', 'ZHWH', 'ZLHW', 'ZPKM'],
        }
    }

    class FakeResponse:
        status_code = 200

        def json(self):
            return payload

    monkeypatch.setattr(fetch_notams.requests, 'get', lambda *args, **kwargs: FakeResponse())
    monkeypatch.setattr(fetch_notams, '_is_in_time_window', lambda *_: True)

    rows = fetch_notams.fetch_global_notam_supplement()
    by_id = {row['notam']['notam_id']: row for row in rows}

    assert set(by_id) == {'A4456/26', 'A4457/26', 'A4631/26', 'A4632/26'}
    assert by_id['A4631/26']['_country'] == 'CHINA'
    assert by_id['A4631/26']['notam']['polygon'][0] == [39.966667, 99.883333]
    assert len(by_id['A4632/26']['notam']['polygon']) == 4


def test_global_supplement_retains_current_spaceflight_corridors(monkeypatch):
    import fetch_notams

    payload = {
        'NOTAM_DATA': {
            'CODE': ['B1847/26', 'A0095/26', 'B4913/26', 'B4610/26'],
            'GEOMETRY': [
                'PATH|M=N2558W09711|L=N2600W09700|L=N2600W09555|L=N2430W09300|L=N2430W09103|L=N2333W09127|L=N2344W09307|L=N2408W09404|L=N2501W09550|L=N2521W09619|L=N2550W09707|Z',
                'PATH|M=S2630E07500|L=S2704E07318|L=S2436E07206|L=S2342E07500|Z',
                'PATH|M=N124502E1292602|L=N124831E1300000|L=N080452E1300000|L=N080433E1295646|Z',
                'PATH|M=S581500W1310000|L=S614115W1310000|L=S613154W1611601|L=S623600E1630000|L=S621200E1630000|L=S594236E1654912|L=S583952W1614103|Z',
            ],
            'PLATID': ['MMFR_B1847', 'FIMM_A0095', 'RPHI_B4913', 'NZZO_B4610'],
            'RAWMESSAGE': [
                'B1847/26 NOTAMN Q)MMFR/QRDCA/IV/BO/W/000/999/ A)MMFR B)2609221215 C)2609281408 E)DANGEROUS AREA F)SFC G)UNL',
                'A0095/26 NOTAMN Q)FIMM/QRALW/IV/NBO/AE/000/999/2025S07540E005 A)FIMM B)2609221223 C)2609281447 E)SPACE VEHICLE RE-ENTRY F)SFC G)UNL',
                'B4913/26 NOTAMN Q)RPHI/QWMLW/IV/BO/W/000/999/1027N12958E145 A)RPHI B)2610070323 C)2610140453 E)SPECIAL OPS F)SFC G)UNL',
                'B4610/26 NOTAMN Q)NZZO/QRDCA/IV/BO/W/000/999/6026S16152W999 A)NZZO B)2609170800 C)2609212100 E)SPACE LAUNCH AND DEBRIS RETURN F)SFC G)UNL',
            ],
            'SOURCE': ['NOTAM', 'NOTAM', 'NOTAM', 'NOTAM'],
            'FIR': ['MMFR', 'FIMM', 'RPHI', 'NZZO'],
        }
    }

    class FakeResponse:
        status_code = 200

        def json(self):
            return payload

    monkeypatch.setattr(fetch_notams.requests, 'get', lambda *args, **kwargs: FakeResponse())
    monkeypatch.setattr(fetch_notams, '_is_in_time_window', lambda *_: True)

    rows = fetch_notams.fetch_global_notam_supplement()
    by_id = {row['notam']['notam_id']: row for row in rows}

    assert set(by_id) == {'B1847/26', 'A0095/26', 'B4913/26', 'B4610/26'}
    assert len(by_id['B1847/26']['notam']['polygon']) == 11
    assert len(by_id['A0095/26']['notam']['polygon']) == 4
    assert len(by_id['B4913/26']['notam']['polygon']) == 4
    assert len(by_id['B4610/26']['notam']['polygon']) == 7
    assert by_id['B1847/26']['notam']['fir'] == 'MMFR'
    assert by_id['A0095/26']['notam']['fir'] == 'FIMM'


def test_parse_faa_space_tfr_detail():
    import fetch_notams

    summary = {
        'notam_id': '6/5192',
        'facility': 'ZJX',
        'type': 'SPACE OPERATIONS',
        'description': 'Cape Canaveral, FL, Wednesday, July 15, 2026 Local',
    }
    detail = [{
        'notam_id': '6/5192',
        'text': (
            '<table><tr><td>Beginning Date and Time :</td><td>July 15, 2026 at 0643 UTC</td></tr>'
            '<tr><td>Ending Date and Time :</td><td>July 15, 2026 at 1135 UTC</td></tr>'
            '<tr><td>Reason for NOTAM :</td><td>Space Operations Area</td></tr></table>'
            'Region bounded by: From: 28º51\'16"N 80º42\'19"W '
            'To: 29º07\'30"N 80º30\'00"W '
            'Clockwise on a 30 NM ARC Centered on: 28º37\'03"N 80º36\'47"W '
            'To: 28º13\'30"N 80º16\'00"W '
            'To: 28º25\'01"N 80º30\'29"W '
            'To: 28º51\'16"N 80º42\'19"W Altitude: Surface to 18000 feet. '
            'Authority: Title 14 CFR section 91.143'
        ),
    }]
    original_window = fetch_notams._is_in_time_window
    fetch_notams._is_in_time_window = lambda *_: True
    try:
        row = fetch_notams._parse_faa_tfr_detail(summary, detail)
    finally:
        fetch_notams._is_in_time_window = original_window

    assert row['notam']['notam_id'] == 'FDC 6/5192'
    assert row['notam']['fir'] == 'ZJX'
    assert row['notam']['from'] == '2026-07-15T06:43:00Z'
    assert row['notam']['to'] == '2026-07-15T11:35:00Z'
    assert '285116N 0804219W' in row['notam']['raw']
    assert row['notam']['notamCode'] == 'TFR91.143'
    assert row['_country'] == 'USA'
    polygon = row['notam']['polygon']
    assert len(polygon) > 10
    assert polygon[0] == [28.854444, -80.705278]
    assert polygon[1] == [29.125, -80.5]
    assert [28.225, -80.266667] in polygon
    assert [28.6175, -80.613056] not in polygon, 'FAA arc center must not be used as a boundary vertex'


def test_extract_raw_rings_splits_multi_section_and_untangles_slash_quad():
    import fetch_notams

    raw_a4637 = (
        'A4637/26 NOTAMR A4607/26  Q)MUFH/QRDXX/IV/BO/W/000/999/2107N07944W999  '
        'A)MUFH B)2612202100 C)2701072255  E)DANGER ZONE NOTICE DUE TO SPACE LAUNCH '
        'FROM BOCA CHICA IN THE AREAS '
        'AHA-B2 MUFH 2218N08600W 2204N08532W 2151N08517W 2148N08503W 2146N08453W '
        '2145N08449W 2132N08357W 2125N08328W 2117N08310W 2116N08308W 2116N08301W '
        '2114N08254W 2108N08224W 2042N08100W 2000N07916W 2000N07954W 2029N08212W '
        '2053N08407W 2125N08542W 2200N08600W '
        'MUFH PT 1 2200N08600W 2218N08600W 2156N08453W 2141N08358W 2121N08248W '
        '2116N08223W 2106N08143W 2000N07844W 2000N08200W 2024N08349W 2109N08534W '
        'MUFH PT 2 1936N07740W 1834N07454W 1830N07500W 1930N07730W  F)SFC G)UNL'
    )
    rings_a4637 = fetch_notams._extract_raw_coordinate_rings(raw_a4637)
    assert [len(ring) for ring in rings_a4637] == [20, 11, 4]
    assert not any(fetch_notams._ring_has_self_intersection(ring) for ring in rings_a4637)

    raw_r0245 = (
        'R0245/26 NOTAMN Q)SCIZ/QRDCA/IV/BO/W/000/999/3735S11212W500 A)SCIZ '
        'B)2612231233 C)2701021349 E)ZONE ...D... ACT DUE TO SPACE ROCKET LAUNCH '
        'VEGA-C VV31. BOUNDED BY COORD: 3340S/11240W 3428S/11154W 4035S/13100W '
        '4042S/13100W 3340S/11240W F)SFC G)UNL'
    )
    rings_r0245 = fetch_notams._extract_raw_coordinate_rings(raw_r0245)
    assert len(rings_r0245) == 1
    assert len(rings_r0245[0]) == 4
    assert not fetch_notams._ring_has_self_intersection(rings_r0245[0])


def test_global_supplement_replaces_merged_and_corrupted_hulls_and_exports_kml(monkeypatch, tmp_path):
    import csv
    import json
    import xml.etree.ElementTree as ET
    import fetch_notams

    raw_a4637 = (
        'A4637/26 NOTAMR A4607/26 Q)MUFH/QRDXX/IV/BO/W/000/999/2107N07944W999 '
        'A)MUFH B)2612202100 C)2701072255 E)DANGER ZONE NOTICE DUE TO SPACE LAUNCH '
        'AHA-B2 MUFH 2218N08600W 2204N08532W 2000N07916W 2000N07954W 2200N08600W '
        'MUFH PT 1 2200N08600W 2218N08600W 2000N07844W 2000N08200W 2109N08534W '
        'MUFH PT 2 1936N07740W 1834N07454W 1830N07500W 1930N07730W F)SFC G)UNL'
    )
    raw_a2079 = (
        'A2079/26 NOTAMN Q) TTZP/QRDCA/IV/BO/W/000/999/1450N05112W999 A) TTZP '
        'B) 2612202100 C) 2612210035 E) DANGER AREA ACTIVATED DUE TO SPACE X STARSHIP '
        'AREA 1 CONTINENTAL: 1449N06453W - 1223N05940W - 1105N05706W - 1018N05701W - '
        '1121N06105W - 1135N06136W - 1231N06326W - 1449N06453W '
        'AREA 2 OCEANIC: 1153N05711W - 1046N05503W - 0912N05529W - 0936N05700W - '
        '1008N05700W - 1153N05711W F) SFC G) UNL'
    )
    payload = {
        'NOTAM_DATA': {
            'CODE': ['A4637/26', 'A2079/26'],
            'COORDINATES': [
                'N122000W0860000-N183000W0750000-N183400W0745400-N223306W0774000-N221800W0860000',
                'N144900W0645300-N123100W0632600-N113500W0613600-N112100W0610500-N093600W0570000-N091200W0552900-N104600W0550300-N115300W0571100',
            ],
            'PLATID': ['MUFH_A4637', 'TTZP_A2079'],
            'RAWMESSAGE': [raw_a4637, raw_a2079],
            'SOURCE': ['NOTAM', 'NOTAM'],
            'FIR': ['MUFH', 'TTZP'],
        }
    }

    class FakeResponse:
        status_code = 200
        def json(self):
            return payload

    monkeypatch.setattr(fetch_notams.requests, 'get', lambda *args, **kwargs: FakeResponse())
    monkeypatch.setattr(fetch_notams, '_is_in_time_window', lambda *_: True)

    rows = fetch_notams.fetch_global_notam_supplement()
    by_id = {row['notam']['notam_id']: row['notam'] for row in rows}
    assert len(by_id['A4637/26']['polygon']) == 3
    assert [len(ring) for ring in by_id['A2079/26']['polygon']] == [7, 5]
    assert 18.0 <= by_id['A4637/26']['latitude'] <= 23.0

    # Verify csv_to_kml preserves a 2-ring MultiGeometry (len(parsed) == 2).
    csv_path = tmp_path / 'two_ring.csv'
    kml_path = tmp_path / 'two_ring.kml'
    with open(csv_path, 'w', newline='', encoding='utf-8') as f:
        writer = csv.writer(f)
        writer.writerow(fetch_notams.CSV_HEADERS)
        n = by_id['A2079/26']
        writer.writerow([
            'GLOBAL', 'TTZP_A2079', 'A2079/26', 'TTZP', n['from'], n['to'],
            str(n['latitude']), str(n['longitude']), '', n['notamCode'],
            n['raw'], json.dumps(n['polygon'], separators=(',', ':')),
        ])
    fetch_notams.csv_to_kml(str(csv_path), str(kml_path))
    tree = ET.parse(str(kml_path))
    polygons = tree.findall('.//{http://www.opengis.net/kml/2.2}Polygon')
    assert len(polygons) == 2


if __name__ == '__main__':
    test_normalize_notam_number()
    test_parse_q_line()
    test_merge_notams_dedupes_by_notam_id()
    test_faa_supplemental_firs_include_zxxx()
    test_fetch_country_retries_retryable_status()
    test_fetch_country_returns_empty_list_by_default_after_retries()
    test_fetch_notammap_sequential_retry_for_failed_country()
    test_fetch_country_fallback_slug_handles_accents_and_apostrophe()
    test_passes_filters_rejects_generic_unl_and_qcodes_without_launch_evidence()
    test_passes_filters_does_not_treat_airspace_as_space_keyword()
    test_fetch_notammap_exits_when_country_list_empty()
    test_fetch_faa_notams_logs_non_200()
    test_fetch_faa_notams_logs_non_json_response()
    test_fetch_faa_notams_reaches_third_page_for_launch_record()
    test_global_supplement_parses_key_notams()
    test_global_supplement_parses_current_joey_data_dict_schema()
    test_parse_faa_space_tfr_detail()
    test_extract_raw_rings_splits_multi_section_and_untangles_slash_quad()
    print('test_fetch_notams_supplemental.py passed')
