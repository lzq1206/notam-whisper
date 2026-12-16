#!/usr/bin/env python3
"""
Aerospace NOTAM fetcher — notammap.org + FAA + global supplement.
Outputs: notams.csv, notams.kml, history/notams/YYYY-WNN.*
"""
import requests, re, os, sys, datetime, csv, math, time, json, unicodedata, html as html_lib
from datetime import timedelta
from concurrent.futures import ThreadPoolExecutor, as_completed
import xml.etree.ElementTree as ET
from urllib.parse import quote

# ─── Keyword Filters ───
KEEP_PATTERNS = [
    re.compile(pattern, re.I) for pattern in (
        r'\bAEROSPACE\b',
        r'\bSPACE\s+OPERATIONS?\b',
        r'\bSPACE\s+LAUNCH\b',
        r'\bSPACE\s+ACTI?VITIES?\b',
        r'\bSPACEFLIGHT\b',
        r'\bRE[ -]?ENTRY\b',
        r'\bROCKET(?:S|RY)?\b',
        r'\bBALLISTIC\s+MISSILE\b',
        r'\bMISSILE(?:S)?\s+(?:FIRING|LAUNCH|TEST|ACTIVITY|OPERATIONS?)\b',
        r'\bLAUNCH\s+(?:VEHICLE|ACTIVITY|AREA|WINDOW|OPERATIONS?)\b',
        r'\bSATELLITE\s+LAUNCH\b',
        r'\b(?:UNBURNED\s+)?DEBRIS\b',
        r'\bFALL\s+AREA\b',
        r'\bSPLASHDOWN\b',
    )
]
DROP = [
    "KWAJALEIN","BALLOON","BALLON","TRANSMITTER","GUNFIRING","AERIAL","GUN FRNG",
    "AIR EXER","REF AIP","KOLKATA","MWARA","ZS(D)","ZY(R)","ZG(R)",
    "SHIQUANHE","MEDEVAC","WOOMERA AIRSPACE","MAVLA","VED-52 ACT",
    "LASER DANGER AREA","ACFT MANEUVERING","ATTENTION ACFT","STNR ALT RESERVATION",
    "UNTIL PERM","MILITARY FLIGHTS","DUE MIL FLYING","EMERALD","SATPHONE",
    "OAKLAND ATC","UNLIT","UNLESS","ADS-B","UNLOAD","3000FT","UNMANNED ACFT","VVIP MOV",
    "FL200","400FT AGL","49215FT AMSL","1350FT AMSL","9000FT AMSL",
    "QUEENSLAND","LASER DISPLAY","UNLIGHTED","6-87 ROCKET","6-86 ROCKET","6-89 ROCKET",
    "RADIOSONDE","MODEL ROCKET","VOLCAN",
    "GPS INTERFERENCE","GPS JAMMING","NAVIGATION WARNING",
    "AIRSPAICE", "FIR RECIFE", "FIR SECT",
]

CSV_HEADERS = ['country','id','notam_id','fir','from_utc','to_utc','lat','lon','radius_nm','qcode','raw','polygon']
FAA_SEARCH_URL = "https://notams.aim.faa.gov/notamSearch/search"
FAA_SUPPLEMENTAL_FIRS = [
    # China / Hong Kong / Philippines (existing coverage)
    "ZBPE", "ZGZU", "ZHWH", "ZJSA", "ZLHW", "ZPKM", "ZSHA", "ZWUQ", "ZYSH",
    "VHHK", "RPHI", "ZXXX",
    # Global launch / re-entry corridors.  The previous supplemental list was
    # China-heavy, so FAA fallback searches mostly added China-nearby NOTAMs
    # when notammap missed items.  Keep this list targeted to major launch and
    # oceanic FIRs to avoid broad crawling / rate pressure.
    "KZAK", "KZLA", "KZMA", "KZNY", "KZHU", "KZJX", "PAZA",
    "MMFR", "SBAO", "SBCW", "SBAZ", "SOOO", "TTZP", "KZWY",
    "GMMM", "GCCC", "LPPO", "EGTT", "EGPX", "EISN",
    "ENOR", "ENOB", "ESAA", "ESOS", "EFIN",
    "LFFF", "LFBB", "LFMM", "LSAS", "EDWW",
    "LTAA", "OJAC", "LLLL", "OIIX", "OAKX",
    "UACN", "UAAA", "UATT", "UAII", "UCFM", "UHHH", "UHPP", "UHMM", "UWWW", "URRV", "UUWV",
    "RJTG", "RJJJ", "RKRR", "VOMF", "VABF", "VIDF",
    "YMMM", "NZZC", "NZZO", "NFFF", "AYPM",
    "FACT", "FAJO", "FMMM", "FIMM", "FSSS",
]
FAA_PAGE_SIZE = 30
# FAA results are paginated in blocks of 30 and high-volume FIRs can place a
# relevant launch NOTAM on page 3 or later (for example VOMF A2136/26).  Keep a
# bounded ceiling for rate safety, but fetch enough pages to avoid silently
# dropping otherwise valid aerospace records.
FAA_MAX_PAGES_PER_FIR = 5
FAA_MAX_PAGES_FOR_ACTIVE_LAUNCH_FIR = 5
FAA_REQUEST_DELAY_SECONDS = 0.35
MAX_FUTURE_DAYS = 30
NOTAMMAP_MAX_WORKERS = 10
COUNTRY_FETCH_RETRIES = 3
RETRYABLE_STATUS_CODES = {429, 500, 502, 503, 504}
GLOBAL_SUPPLEMENT_URL = "https://raw.githubusercontent.com/Joey0609/notams/main/data_dict.json"
GLOBAL_SUPPLEMENT_TYPES = {"launch", "missile", "reentry"}
KAZAKHSTAN_NOTAM_URL = "https://notam.ans.kz/notam_en/"
# Curated rocket-activity candidates can be retained independently of whether
# the available launch feed supports assigning them to one specific mission.
# A7357/26 was explicitly reviewed for website inclusion; its normal B/C
# validity filter removes it from the active snapshot after expiry.
KAZAKHSTAN_ROCKET_ACTIVITY_CANDIDATE_IDS = {"A7357/26"}
FAA_TFR_LIST_URL = "https://tfr.faa.gov/tfrapi/getTfrList"
FAA_TFR_DETAIL_URL = "https://tfr.faa.gov/tfrapi/getWebText"
FAA_TFR_MAX_DETAILS = 20
FAA_TFR_REQUEST_DELAY_SECONDS = 0.35
UPCOMING_LAUNCH_URL = "https://fdo.rocketlaunch.live/json/launches/next/5"
SILENT_LAUNCH_QCODES = {"QRPCA", "QRDCA"}
SILENT_LAUNCH_MIN_CEILING_FL = 300
SILENT_LAUNCH_TIME_TOLERANCE_MINUTES = 20
SILENT_LAUNCH_MAX_DISTANCE_NM = 1000
MAHIA_LAUNCH_FIRS = {'NZZC', 'NZZO'}

# RocketLaunch.Live uses a descriptive location label for Mahia, while the
# local launch-site table uses the shorter canonical site name.  Keep this
# translation explicit so a remote API record can still seed NOTAM
# correlation without changing or replacing the API feed.
LAUNCH_SITE_COORDINATE_ALIASES = {
    'rocket lab launch complex, mahia peninsula': 'rocket lab launch complex 1',
    'rocket lab launch complex mahia peninsula': 'rocket lab launch complex 1',
    'rocket lab launch complex 1, mahia peninsula': 'rocket lab launch complex 1',
    'rocket lab launch complex 1a': 'rocket lab launch complex 1',
    'rocket lab launch complex 1b': 'rocket lab launch complex 1',
    'lc-1': 'rocket lab launch complex 1',
    'mahia peninsula': 'rocket lab launch complex 1',
}

LAUNCH_SITE_FIRS = {
    'baikonur cosmodrome': {'UACN', 'UAAA', 'UATT', 'UAII'},
    # French Guiana launch and downrange FIRs used by Vega/Ariane missions.
    'guiana space centre (kourou)': {'SOOO', 'TTZP', 'KZWY'},
    'guiana space centre': {'SOOO', 'TTZP', 'KZWY'},
    'ariane launch area 1 (elv)': {'SOOO', 'TTZP', 'KZWY'},
    'ela-1': {'SOOO', 'TTZP', 'KZWY'},
    # Vandenberg launches use the Los Angeles FIR locally and the Oakland
    # oceanic FIR for the Pacific downrange corridor.
    'vandenberg space force base': {'KZLA', 'KZAK'},
    'vandenberg sfb': {'KZLA', 'KZAK'},
    'vandenberg air force base': {'KZLA', 'KZAK'},
    'vsfb': {'KZLA', 'KZAK'},
    'slc-4e': {'KZLA', 'KZAK'},
    # Mahia launches use NZZC for the local danger area and NZZO for the
    # Auckland Oceanic downrange/debris-return areas.
    'rocket lab launch complex 1': MAHIA_LAUNCH_FIRS,
    'rocket lab launch complex': MAHIA_LAUNCH_FIRS,
    'rocket lab launch complex, mahia peninsula': MAHIA_LAUNCH_FIRS,
    'rocket lab launch complex mahia peninsula': MAHIA_LAUNCH_FIRS,
    'rocket lab launch complex 1, mahia peninsula': MAHIA_LAUNCH_FIRS,
    'rocket lab launch complex 1a': MAHIA_LAUNCH_FIRS,
    'rocket lab launch complex 1b': MAHIA_LAUNCH_FIRS,
    'lc-1': MAHIA_LAUNCH_FIRS,
    'mahia peninsula': MAHIA_LAUNCH_FIRS,
}

# FAA is the normal supplemental source for the oceanic/downrange records, but
# the public endpoint can temporarily return 403.  Keep the currently issued
# VV30 records as a short-lived, manually verified fallback; the normal time
# filter removes them automatically after 25 September 2026.
FRENCH_GUIANA_MANUAL_NOTAM_SOURCE = (
    'https://notac.aero/notams/?q=VV30&from=2026-09-14&to=2026-09-25'
)
FRENCH_GUIANA_MANUAL_NOTAM_RAW = (
    "G0275/26 NOTAMN Q) SOOO/QRRCA/IV/BO /W /245/999/0514N05247W019 "
    "A) SOOO B) 2609140900 C) 2609250151 "
    "E) ZONE SO-R4 ACTIVE - VEGA VV30 LAUNCHING F) FL245 G) UNL",
    "G0276/26 NOTAMN Q) SOOO/QRDCA/IV/BO /W /000/999/0558N05258W046 "
    "A) SOOO B) 2609150021 C) 2609250151 D) 0021-0151 "
    "E) SO-D1 ACTIVATED - 'VEGA VV30' LAUNCHING. F) SFC G) UNL",
    "G0277/26 NOTAMN Q) SOOO/QRDCA/IV/BO /W /000/999/0558N05221W052 "
    "A) SOOO B) 2609150021 C) 2609250151 D) 0021-0151 "
    "E) SO-D2 ACTIVATED - 'VEGA VV30' LAUNCHING. F) SFC G) UNL",
    "G0278/26 NOTAMN Q) SOOO/QWMLW/IV/BO /W /000/999/0909N05244W029 "
    "A) SOOO B) 2609150021 C) 2609250151 D) 0021-0151 "
    "E) RISK OF ELEMENTS FALLOUT DURING THE LAUNCH OF 'VEGA VV30' ROCKET: "
    "LATERAL LIMITS (ZA/VV30): 093600N 0524500W 093600N 0524200W "
    "084100N 0524300W 084100N 0524600W 093600N 0524500W. F) SFC G) UNL",
    "G0280/26 NOTAMN Q) SOOO/QRRCA/IV/BO /W /000/660/0518N05247W024 "
    "A) SOOO B) 2609142045 C) 2609250221 D) 2045-0221 "
    "E) SOR1 ACTIVATION FOR VV30 LAUNCHING PROTECTION. MANDATORY BYPASS "
    "DURING ACTIVATION. F) GND G) FL660",
    "A1400/26 NOTAMN Q) TTZP/QRDCA/IV/BO/W/000/999/1450N05112W999 "
    "A) TTZP B) 2609150021 C) 2609150151 "
    "E) DANGER AREA ACTIVATED WITHIN TTZP DUE TO THE VEGAC LAUNCH VV30. "
    "THE PIARCO ACC STRONGLY CAUTIONS AIRCRAFT NOT TO OPERATE WITHIN THE "
    "DANGER AREA BOUNDED BY COORDINATES: 0923N05336W - 1026N05335W - "
    "1026N05150W - 0935N05151W - 0923N05336W. BACK UP DATES: 260916 "
    "260917 260918 260919 260920 260921 260922 260923 260924 260925. "
    "F) SFC G) UNL",
    "A1026/26 NOTAMN Q) KZWY/QRACA/IV/NBO/W/000/999/ "
    "A) KZWY B) 2609150021 C) 2609250151 D) DAILY 0021-0151 "
    "E) ZWY AIRSPACE DUE TO A FRENCH GUIANA SPACE CENTER LAUNCH, VEGA VV30, "
    "ZNY OCEANIC CTA/FIR ZNY WILL NOT ACCEPT IFR FLIGHTS WI AN AREA DEFINED "
    "AS 241400N0552000W TO 241600N0550400W TO 212100N0543800W TO "
    "211900N0545400W TO POINT OF ORIGIN. SFC-UNL F) SFC G) UNL",
)

def make_headers():
    return {
        "Accept": "application/json, text/plain, */*",
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"
    }

def _parse_iso_datetime(value):
    try:
        return datetime.datetime.fromisoformat(str(value or '').replace('Z', '+00:00')).replace(tzinfo=None)
    except (TypeError, ValueError):
        return None

def _launch_site_key(value):
    return re.sub(r'\s+', ' ', str(value or '').strip()).casefold()

def _canonical_launch_site_key(value):
    key = _launch_site_key(value)
    return LAUNCH_SITE_COORDINATE_ALIASES.get(key, key)

def _resolve_launch_site_coordinates(location_name, sites):
    """Resolve a remote launch-location label against local site coordinates."""
    return sites.get(_canonical_launch_site_key(location_name))

def _load_launch_site_coordinates():
    path = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'launch_sites.csv')
    sites = {}
    try:
        with open(path, 'r', encoding='utf-8') as handle:
            for row in csv.DictReader(handle):
                name = _launch_site_key(row.get('name', ''))
                if not name:
                    continue
                try:
                    sites[name] = (float(row['latitude']), float(row['longitude']))
                except (KeyError, TypeError, ValueError):
                    continue
    except OSError as exc:
        print(f"[launch-context] Unable to read launch_sites.csv: {exc}")
    return sites

def _load_local_upcoming_launch_context(path=None):
    """Load manually curated upcoming launches used by the frontend.

    The remote launch feed can omit regional launches or publish them late.
    Reusing the local schedule keeps NOTAM correlation consistent with the
    launch list shown to users, including Baikonur backup windows.
    """
    path = path or os.path.join(os.path.dirname(os.path.abspath(__file__)), 'upcoming_launches.csv')
    contexts = []
    try:
        with open(path, 'r', encoding='utf-8', newline='') as handle:
            for row in csv.DictReader(handle):
                value = str(row.get('Launch Date and Time (UTC)', '') or '').strip()
                launch_time = None
                for fmt in ('%Y %b %d %H%M', '%Y %b %d %H%M%S'):
                    try:
                        launch_time = datetime.datetime.strptime(value, fmt)
                        break
                    except ValueError:
                        continue
                if not launch_time:
                    continue
                try:
                    lat = float(row.get('Latitude', ''))
                    lon = float(row.get('Longitude', ''))
                except (TypeError, ValueError):
                    continue
                site = str(row.get('Launch Site (Full)', '') or '').strip()
                if not site:
                    site = str(row.get('Launch Site (Abbrv.)', '') or '').strip()
                contexts.append({
                    'mission': str(row.get('Official Payload Name', '') or '').strip(),
                    'time': launch_time,
                    'site': site,
                    'lat': lat,
                    'lon': lon,
                })
    except OSError as exc:
        print(f"[launch-context] Local upcoming schedule unavailable: {exc}")
    return contexts

def fetch_upcoming_launch_context():
    """Return remote and local launches with a known site and UTC time."""
    contexts = _load_local_upcoming_launch_context()
    try:
        response = requests.get(UPCOMING_LAUNCH_URL, headers=make_headers(), timeout=30)
        if response.status_code != 200:
            print(f"[launch-context] Upcoming launch feed unavailable: HTTP {response.status_code}")
            print(f"[launch-context] Using {len(contexts)} local schedule entries")
            return contexts
        payload = response.json()
    except Exception as exc:
        print(f"[launch-context] Error fetching upcoming launches: {exc}")
        print(f"[launch-context] Using {len(contexts)} local schedule entries")
        return contexts

    sites = _load_launch_site_coordinates()
    records = payload.get('result', []) if isinstance(payload, dict) else []
    for record in records:
        if not isinstance(record, dict):
            continue
        # RLL may leave the exact T-0 unset while publishing a precise window
        # opening.  Use the published window time so upcoming launches such
        # as Owl By The Dozen still seed regional NOTAM correlation.
        launch_time = _parse_iso_datetime(record.get('t0') or record.get('win_open'))
        location = ((record.get('pad') or {}).get('location') or {})
        location_name = str(location.get('name', '') or '').strip()
        coordinates = _resolve_launch_site_coordinates(location_name, sites)
        if not launch_time or not coordinates:
            continue
        remote_context = {
            'mission': str(record.get('name', '') or '').strip(),
            'time': launch_time,
            'site': location_name,
            'lat': coordinates[0],
            'lon': coordinates[1],
        }
        duplicate = any(
            item['time'] == remote_context['time']
            and _canonical_launch_site_key(item['site']) == _canonical_launch_site_key(remote_context['site'])
            for item in contexts
        )
        if not duplicate:
            contexts.append(remote_context)
    print(f"[launch-context] Upcoming launches with mapped sites: {len(contexts)}")
    return contexts

def _great_circle_distance_nm(origin, destination):
    lat1, lon1 = map(math.radians, origin)
    lat2, lon2 = map(math.radians, destination)
    dlat, dlon = lat2 - lat1, lon2 - lon1
    value = math.sin(dlat / 2) ** 2 + math.cos(lat1) * math.cos(lat2) * math.sin(dlon / 2) ** 2
    return 3440.065 * 2 * math.atan2(math.sqrt(value), math.sqrt(max(0.0, 1.0 - value)))

def _extract_raw_coordinate_points(raw):
    pattern = re.compile(r'(\d{6})([NS])\s+(\d{7})([EW])', re.I)
    return [
        [_parse_coord_val(match.group(1), match.group(2)),
         _parse_coord_val(match.group(3), match.group(4))]
        for match in pattern.finditer(str(raw or ''))
    ]

def _build_straight_line_corridor_polygon(raw):
    """Buffer ICAO `NM EITHER SIDE OF A STRAIGHT LINE` geometry."""
    match = re.search(
        r'(\d+(?:\.\d+)?)\s*NM\s+EITHER\s+SIDE\s+OF\s+A\s+STRAIGHT\s+LINE\s+'
        r'DEFINED\s+BY\s*:(.*?)(?:\s+F\)|$)',
        str(raw or ''),
        re.I | re.S,
    )
    if not match:
        return []
    width_nm = float(match.group(1))
    points = _extract_raw_coordinate_points(match.group(2))
    if len(points) < 2:
        return []

    left, right = [], []
    for index, point in enumerate(points):
        before = points[max(0, index - 1)]
        after = points[min(len(points) - 1, index + 1)]
        bearing = _faa_bearing_deg(before, after)
        left.append(_faa_destination_point(point, bearing - 90.0, width_nm))
        right.append(_faa_destination_point(point, bearing + 90.0, width_nm))
    return left + list(reversed(right))

def _has_high_launch_ceiling(notam):
    raw = str(notam.get('raw', '') or '')
    if re.search(r'\bG\)\s*UNL\b', raw, re.I):
        return True
    qline = re.search(r'Q\)\s*[A-Z0-9]{4}/[A-Z0-9]{5}/[^/]+/[^/]+/[^/]+/(\d{3})/(\d{3})/', raw, re.I)
    return bool(qline and int(qline.group(2)) >= SILENT_LAUNCH_MIN_CEILING_FL)

def _schedule_allows_time(raw, event_time):
    """Honor common ICAO D-line schedules instead of the broad B/C envelope."""
    match = re.search(r'\bD\)\s*(.*?)\s+E\)', str(raw or ''), re.I | re.S)
    if not match:
        return True
    schedule = re.sub(r'\s+', ' ', match.group(1)).strip().upper()
    hhmm = event_time.hour * 100 + event_time.minute

    daily = re.fullmatch(r'DAILY\s+(\d{4})-(\d{4})', schedule)
    if daily:
        return int(daily.group(1)) <= hhmm <= int(daily.group(2))

    month_names = {name.upper(): number for number, name in enumerate(
        ('', 'JAN', 'FEB', 'MAR', 'APR', 'MAY', 'JUN',
         'JUL', 'AUG', 'SEP', 'OCT', 'NOV', 'DEC')
    ) if name}
    dated_windows = re.findall(r'([A-Z]{3})\s+(\d{1,2})\s+(\d{4})-(\d{4})', schedule)
    if dated_windows:
        for month, day, start, end in dated_windows:
            if month_names.get(month) == event_time.month and int(day) == event_time.day:
                return int(start) <= hhmm <= int(end)
        return False

    numeric_dated_windows = re.findall(r'(?<!\d)(\d{1,2})\s+(\d{4})-(\d{4})', schedule)
    if numeric_dated_windows:
        for day, start, end in numeric_dated_windows:
            if int(day) == event_time.day:
                return int(start) <= hhmm <= int(end)
        return False

    # Complex weekly/conditional schedules are not sufficiently precise for
    # automatic launch correlation; explicit aerospace wording can still pass.
    return False

def _correlate_silent_launch_notam(notam, launch_contexts):
    """Trust otherwise-generic danger/prohibited areas only with launch evidence."""
    qcode = str(notam.get('notamCode', '') or '').strip().upper()
    if qcode not in SILENT_LAUNCH_QCODES or not _has_high_launch_ceiling(notam):
        return ''
    begin = _parse_iso_datetime(notam.get('from'))
    end = _parse_iso_datetime(notam.get('to'))
    if not begin or not end:
        return ''

    raw = str(notam.get('raw', '') or '')
    points = _extract_raw_coordinate_points(raw)
    if not points and notam.get('latitude') != '' and notam.get('longitude') != '':
        try:
            points = [[float(notam['latitude']), float(notam['longitude'])]]
        except (TypeError, ValueError):
            points = []
    tolerance = timedelta(minutes=SILENT_LAUNCH_TIME_TOLERANCE_MINUTES)
    for launch in launch_contexts or []:
        launch_time = launch.get('time')
        if not isinstance(launch_time, datetime.datetime):
            continue
        if launch_time < begin - tolerance or launch_time > end + tolerance:
            continue
        if not _schedule_allows_time(raw, launch_time):
            continue
        site = (float(launch['lat']), float(launch['lon']))
        if not points or min(_great_circle_distance_nm(site, point) for point in points) > SILENT_LAUNCH_MAX_DISTANCE_NM:
            continue
        notam['_trusted_launch_source'] = True
        notam['_launch_match'] = str(launch.get('mission', '') or '')
        corridor = _build_straight_line_corridor_polygon(raw)
        if corridor:
            notam['polygon'] = corridor
            notam['latitude'] = round(sum(point[0] for point in corridor) / len(corridor), 6)
            notam['longitude'] = round(sum(point[1] for point in corridor) / len(corridor), 6)
            notam['radius'] = ''
        return notam['_launch_match']
    return ''

def _is_in_time_window(from_str, to_str):
    """Return True if the record is not expired and not too far in the future."""
    now_utc = datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None)
    five_days = now_utc + timedelta(days=MAX_FUTURE_DAYS)
    try:
        if from_str:
            from_dt = datetime.datetime.fromisoformat(from_str.replace('Z', '+00:00')).replace(tzinfo=None)
            if from_dt > five_days:
                return False
        if to_str:
            to_dt = datetime.datetime.fromisoformat(to_str.replace('Z', '+00:00')).replace(tzinfo=None)
            if to_dt < now_utc:
                return False
    except Exception:
        pass
    return True

def _passes_filters(notam):
    raw = notam.get('raw', '')
    raw_upper = raw.upper()
    if any(d in raw_upper for d in DROP):
        return False
    # UNL is an altitude, while QRDCA/QWMLW/QWELW are generic danger/activity
    # codes.  None is sufficient evidence of a launch by itself.  Accept only
    # explicit aerospace-event language, an upstream source that already
    # applied a launch-specific classifier, or a curated activity candidate.
    trusted_source = bool(notam.get('_trusted_launch_source'))
    rocket_activity_candidate = bool(notam.get('_rocket_activity_candidate'))
    if (not trusted_source and not rocket_activity_candidate and
            not any(pattern.search(raw_upper) for pattern in KEEP_PATTERNS)):
        return False
    from_str = notam.get('from', '')
    to_str = notam.get('to', '')
    return _is_in_time_window(from_str, to_str)

def _parse_faa_time(date_str):
    if not date_str:
        return ''
    if date_str == 'PERM':
        return ''
    try:
        dt = datetime.datetime.strptime(date_str, "%m/%d/%Y %H%M")
        return dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    except Exception:
        return ''

def _parse_q_line(raw):
    qcode_match = re.search(r'Q\)\s*[A-Z0-9]{4}/([A-Z0-9]{5})/', raw)
    qcode = qcode_match.group(1) if qcode_match else ''

    center_match = re.search(
        r'Q\)\s*[A-Z0-9]{4}/[A-Z0-9]{5}/[^/]+/[^/]+/[^/]+/\d{3}/\d{3}/(\d{4,6})([NS])(\d{5,7})([EW])/?(\d{3})',
        raw,
        re.I
    )
    if not center_match:
        return '', '', '', qcode

    lat = _parse_coord_val(center_match.group(1), center_match.group(2))
    lon = _parse_coord_val(center_match.group(3), center_match.group(4))
    radius = center_match.group(5)
    if radius == '999':
        radius = ''
    return lat, lon, radius, qcode

def _normalize_notam_number(number):
    if not number:
        return '', '', ''
    # FAA `notamNumber` can be like A0787/26 or A0787/2026.
    m = re.match(r'^([A-Z])\s*0*(\d+)\s*/\s*(\d{2,4})$', number.strip(), re.I)
    if not m:
        return '', '', ''
    series, num, year = m.group(1).upper(), int(m.group(2)), m.group(3)
    if len(year) == 2:
        year = f"20{year}"
    return series, num, year

def _parse_notam_time(code):
    code = str(code or '').strip()
    if not code or code.upper() == 'PERM':
        return ''
    try:
        dt = datetime.datetime.strptime(code, "%y%m%d%H%M")
        return dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    except Exception:
        return ''

def _extract_notam_id(raw, fallback=''):
    raw = str(raw or '')
    m = re.search(r'\b([A-Z]\d{1,4}/\d{2})\b', raw)
    if m:
        return m.group(1).upper()
    return str(fallback or '').strip().upper()

def _parse_supplement_polygon(value):
    """Parse Joey0609 compact polygon strings (DDMM/DMS + hemisphere prefix)."""
    points = []
    pattern = re.compile(r'([NS])(\d{4,6})([EW])(\d{5,7})', re.I)
    for match in pattern.finditer(str(value or '')):
        lat_h, lat_digits, lon_h, lon_digits = match.groups()
        lat = _parse_coord_val(lat_digits, lat_h)
        lon = _parse_coord_val(lon_digits, lon_h)
        points.append([round(lat, 6), round(lon, 6)])
    if len(points) > 1 and points[0] == points[-1]:
        points.pop()
    return points if len(points) >= 3 else []

def _supplement_country_from_fir(fir):
    fir = str(fir or '').strip().upper()
    if fir == 'RPHI':
        return 'PHILIPPINES'
    if fir in {'RJJJ', 'RJTG'}:
        return 'JAPAN'
    if fir.startswith('Z'):
        return 'CHINA'
    return 'GLOBAL'

def _iter_global_supplement_features(data):
    """Yield a common feature shape for legacy GeoJSON and current data_dict.json."""
    if not isinstance(data, dict):
        return

    legacy = data.get('features')
    if isinstance(legacy, list):
        for feat in legacy:
            if isinstance(feat, dict):
                item = dict(feat)
                item['_supplement_schema'] = 'legacy_geojson'
                yield item
        return

    sections = []
    for section_name in ('FOCUSED_NOTAM_DATA', 'NOTAM_DATA'):
        section = data.get(section_name)
        if isinstance(section, dict) and isinstance(section.get('CODE'), list):
            sections.append(section)
    if not sections:
        sections = [data]

    for section in sections:
        codes = section.get('CODE', [])
        raws = section.get('RAWMESSAGE', [])
        # The focused feed calls this field GEOMETRY, while the regular
        # NOTAM_DATA feed has historically called it COORDINATES.
        coordinates = section.get('COORDINATES') or section.get('GEOMETRY') or []
        platform_ids = section.get('PLATID', [])
        firs = section.get('FIR', [])
        sources = section.get('SOURCE', [])
        size = min(len(codes), len(raws))
        for index in range(size):
            source = str(sources[index] if index < len(sources) else 'NOTAM').strip().upper()
            if source and source != 'NOTAM':
                continue
            fir = str(firs[index] if index < len(firs) else '').strip().upper()
            code = str(codes[index] or '').strip().upper()
            platform_id = str(platform_ids[index] if index < len(platform_ids) else '').strip()
            coordinate_text = coordinates[index] if index < len(coordinates) else ''
            yield {
                '_supplement_schema': 'joey_data_dict',
                'id': f"joey-{platform_id or code}",
                'name': code,
                'description': str(raws[index] or ''),
                'fir': fir,
                'country': _supplement_country_from_fir(fir),
                'polygon': _parse_supplement_polygon(coordinate_text),
            }

def _parse_faa_tfr_time(text):
    text = str(text or '').strip()
    try:
        dt = datetime.datetime.strptime(text, "%B %d, %Y at %H%M UTC")
        return dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    except ValueError:
        return ''

def _html_to_text(value):
    text = html_lib.unescape(str(value or ''))
    text = re.sub(r'<[^>]+>', ' ', text)
    return re.sub(r'\s+', ' ', text).strip()

def _normalize_faa_tfr_coordinates(text):
    """Convert FAA display DMS pairs to compact ICAO coordinates."""
    pattern = re.compile(
        r'(\d{1,2})[º°](\d{2})[\'’](\d{2})["”]?([NS])\s+'
        r'(\d{1,3})[º°](\d{2})[\'’](\d{2})["”]?([EW])',
        re.I,
    )
    points = []

    def replace(match):
        lat_d, lat_m, lat_s, lat_h, lon_d, lon_m, lon_s, lon_h = match.groups()
        lat_compact = f"{int(lat_d):02d}{lat_m}{lat_s}{lat_h.upper()}"
        lon_compact = f"{int(lon_d):03d}{lon_m}{lon_s}{lon_h.upper()}"
        lat = _parse_coord_val(f"{int(lat_d):02d}{lat_m}{lat_s}", lat_h)
        lon = _parse_coord_val(f"{int(lon_d):03d}{lon_m}{lon_s}", lon_h)
        points.append((lat, lon))
        return f"{lat_compact} {lon_compact}"

    normalized = pattern.sub(replace, text)
    return normalized, points

def _parse_compact_faa_coord(lat_digits, lat_hemi, lon_digits, lon_hemi):
    return (
        _parse_coord_val(lat_digits, lat_hemi),
        _parse_coord_val(lon_digits, lon_hemi),
    )

def _faa_bearing_deg(origin, point):
    lat1, lon1 = map(math.radians, origin)
    lat2, lon2 = map(math.radians, point)
    y = math.sin(lon2 - lon1) * math.cos(lat2)
    x = math.cos(lat1) * math.sin(lat2) - math.sin(lat1) * math.cos(lat2) * math.cos(lon2 - lon1)
    return (math.degrees(math.atan2(y, x)) + 360.0) % 360.0

def _faa_distance_nm(origin, point):
    lat1, lon1 = map(math.radians, origin)
    lat2, lon2 = map(math.radians, point)
    dlat, dlon = lat2 - lat1, lon2 - lon1
    a = math.sin(dlat / 2) ** 2 + math.cos(lat1) * math.cos(lat2) * math.sin(dlon / 2) ** 2
    return 3440.065 * 2 * math.atan2(math.sqrt(a), math.sqrt(max(0.0, 1.0 - a)))

def _faa_destination_point(origin, bearing_deg, distance_nm):
    lat1, lon1 = map(math.radians, origin)
    bearing = math.radians(bearing_deg)
    angular = distance_nm / 3440.065
    lat2 = math.asin(
        math.sin(lat1) * math.cos(angular)
        + math.cos(lat1) * math.sin(angular) * math.cos(bearing)
    )
    lon2 = lon1 + math.atan2(
        math.sin(bearing) * math.sin(angular) * math.cos(lat1),
        math.cos(angular) - math.sin(lat1) * math.sin(lat2),
    )
    lon2 = (lon2 + math.pi) % (2 * math.pi) - math.pi
    return [round(math.degrees(lat2), 6), round(math.degrees(lon2), 6)]

def _interpolate_faa_tfr_arc(start, end, center, direction, stated_radius_nm):
    """Expand an FAA clockwise/counterclockwise boundary arc into map points."""
    start_bearing = _faa_bearing_deg(center, start)
    end_bearing = _faa_bearing_deg(center, end)
    clockwise = str(direction).strip().lower().startswith('clockwise')
    sweep = (end_bearing - start_bearing) % 360.0 if clockwise else -((start_bearing - end_bearing) % 360.0)
    steps = max(2, int(math.ceil(abs(sweep) / 5.0)))
    start_radius = _faa_distance_nm(center, start) or float(stated_radius_nm)
    end_radius = _faa_distance_nm(center, end) or float(stated_radius_nm)
    points = []
    for index in range(1, steps + 1):
        fraction = index / steps
        if index == steps:
            points.append([round(end[0], 6), round(end[1], 6)])
            continue
        bearing = start_bearing + sweep * fraction
        radius = start_radius + (end_radius - start_radius) * fraction
        points.append(_faa_destination_point(center, bearing, radius))
    return points

def _extract_faa_tfr_polygon(normalized_text):
    """Parse FAA Region-bounded text, preserving ARC semantics instead of treating centers as vertices."""
    area_match = re.search(r'Region bounded by:(.*?)(?:Altitude:|Effective Date)', normalized_text, re.I | re.S)
    if not area_match:
        return []
    area = area_match.group(1)
    coord_pattern = r'(\d{6})([NS])\s+(\d{7})([EW])'
    arc_pattern = re.compile(
        rf'(Clockwise|Counterclockwise)\s+on\s+a\s+(\d+(?:\.\d+)?)\s*NM\s+ARC\s+Centered\s+on:\s*'
        rf'{coord_pattern}.*?\bTo:\s*{coord_pattern}',
        re.I | re.S,
    )
    arc = arc_pattern.search(area)

    def coords_from(text):
        return [
            list(_parse_compact_faa_coord(*match.groups()))
            for match in re.finditer(coord_pattern, text, re.I)
        ]

    if not arc:
        points = coords_from(area)
        return points if len(points) >= 3 else []

    prefix = coords_from(area[:arc.start()])
    if not prefix:
        return []
    groups = arc.groups()
    direction, radius = groups[0], float(groups[1])
    center = _parse_compact_faa_coord(groups[2], groups[3], groups[4], groups[5])
    end = _parse_compact_faa_coord(groups[6], groups[7], groups[8], groups[9])
    suffix = coords_from(area[arc.end():])
    polygon = prefix + _interpolate_faa_tfr_arc(prefix[-1], end, center, direction, radius) + suffix
    return polygon if len(polygon) >= 3 else []

def _extract_labeled_tfr_value(text, label, next_label):
    match = re.search(
        rf'{re.escape(label)}\s*:\s*(.*?)\s+{re.escape(next_label)}\s*:',
        text,
        re.I,
    )
    return match.group(1).strip() if match else ''

def _parse_faa_tfr_detail(summary, detail_payload):
    records = detail_payload if isinstance(detail_payload, list) else []
    if not records or not isinstance(records[0], dict):
        return None
    text = _html_to_text(records[0].get('text', ''))
    if not text:
        return None

    begin_text = _extract_labeled_tfr_value(text, 'Beginning Date and Time', 'Ending Date and Time')
    end_text = _extract_labeled_tfr_value(text, 'Ending Date and Time', 'Reason for NOTAM')
    from_utc = _parse_faa_tfr_time(begin_text)
    to_utc = _parse_faa_tfr_time(end_text)
    normalized_text, points = _normalize_faa_tfr_coordinates(text)
    polygon = _extract_faa_tfr_polygon(normalized_text)
    if not _is_in_time_window(from_utc, to_utc):
        return None

    notam_id = str(summary.get('notam_id', '') or records[0].get('notam_id', '')).strip()
    facility = str(summary.get('facility', '') or '').strip().upper()
    description = str(summary.get('description', '') or '').strip()
    raw = (
        f"FDC {notam_id} AIRSPACE SPACE OPERATIONS TFR. {description}. "
        f"{normalized_text}"
    ).strip()
    centroid_points = polygon or points
    lat = round(sum(p[0] for p in centroid_points) / len(centroid_points), 6) if centroid_points else ''
    lon = round(sum(p[1] for p in centroid_points) / len(centroid_points), 6) if centroid_points else ''
    radius = ''
    if not polygon:
        rad_m = re.search(r'(\d+(?:\.\d+)?)\s*(?:NM|NAUTICAL\s+MILES?)\s+RADIUS', normalized_text, re.I)
        if not rad_m:
            rad_m = re.search(r'RADIUS\s*:\s*(\d+(?:\.\d+)?)\s*(?:NM|NAUTICAL\s+MILES?)', text, re.I)
        if rad_m:
            radius = rad_m.group(1)
    return {
        'id': f"faa-tfr-{notam_id}",
        '_country': 'USA',
        'notam': {
            'notam_id': f"FDC {notam_id}",
            'raw': raw,
            'series': '',
            'number': '',
            'year': '',
            'fir': facility,
            'from': from_utc,
            'to': to_utc,
            'latitude': lat,
            'longitude': lon,
            'radius': radius,
            'notamCode': 'TFR91.143',
            'polygon': polygon,
        },
    }

def fetch_faa_space_tfrs():
    """Fetch active FAA space-operation TFRs with a tightly bounded request count."""
    headers = make_headers()
    try:
        response = requests.get(FAA_TFR_LIST_URL, headers=headers, timeout=30)
        if response.status_code != 200:
            print(f"[faa-tfr] List unavailable: HTTP {response.status_code}")
            return []
        summaries = response.json()
        if not isinstance(summaries, list):
            print("[faa-tfr] Unexpected list response format")
            return []
    except Exception as exc:
        print(f"[faa-tfr] Error fetching list: {exc}")
        return []

    candidates = [
        row for row in summaries
        if isinstance(row, dict) and str(row.get('type', '')).strip().upper() == 'SPACE OPERATIONS'
    ][:FAA_TFR_MAX_DETAILS]
    rows = []
    for index, summary in enumerate(candidates):
        notam_id = str(summary.get('notam_id', '')).strip()
        if not notam_id:
            continue
        if index:
            time.sleep(FAA_TFR_REQUEST_DELAY_SECONDS)
        try:
            response = requests.get(
                FAA_TFR_DETAIL_URL,
                params={'notamId': notam_id},
                headers=headers,
                timeout=30,
            )
            if response.status_code != 200:
                print(f"[faa-tfr] Detail {notam_id} unavailable: HTTP {response.status_code}")
                continue
            item = _parse_faa_tfr_detail(summary, response.json())
            if item:
                rows.append(item)
        except Exception as exc:
            print(f"[faa-tfr] Error fetching {notam_id}: {exc}")
    print(f"[faa-tfr] Active space-operation TFRs: {len(rows)}")
    return rows

def fetch_global_notam_supplement():
    rows = []
    try:
        resp = requests.get(GLOBAL_SUPPLEMENT_URL, headers=make_headers(), timeout=45)
        if resp.status_code != 200:
            print(f"[global] Non-200 response: HTTP {resp.status_code}")
            return rows
        data = resp.json()
    except Exception as e:
        print(f"[global] Error fetching supplement: {e}")
        return rows

    for feat in _iter_global_supplement_features(data):
        if (
            feat.get('_supplement_schema') == 'legacy_geojson'
            and feat.get('eventType') not in GLOBAL_SUPPLEMENT_TYPES
        ):
            continue
        raw = str(feat.get('description', '') or '')
        if not raw:
            continue
        notam_id = _extract_notam_id(raw, feat.get('name', ''))
        q_m = re.search(r'Q\)\s*([A-Z0-9]{4})/([A-Z0-9]{5})/', raw)
        fir = q_m.group(1).strip() if q_m else str(feat.get('fir', feat.get('site', '')) or '')
        qcode = q_m.group(2).strip() if q_m else ''
        lat, lon, radius, parsed_qcode = _parse_q_line(raw)
        if not qcode:
            qcode = parsed_qcode
        polygon = feat.get('polygon', [])
        raw_polygons = _extract_raw_coordinate_rings(raw)
        if polygon or raw_polygons:
            selected_polygon = _select_authoritative_supplement_polygon(polygon, raw_polygons)
            if selected_polygon != polygon:
                polygon = selected_polygon
                print(f"[global] Corrected derived geometry for {notam_id} from raw E-field")
            all_points = (
                [point for ring in polygon for point in ring]
                if polygon and isinstance(polygon[0], list) and polygon[0] and isinstance(polygon[0][0], list)
                else polygon
            )
            if all_points:
                lat = round(sum(point[0] for point in all_points) / len(all_points), 6)
                lon = round(sum(point[1] for point in all_points) / len(all_points), 6)
            radius = ''
        b_m = re.search(r'\bB\)\s*([0-9]{10}|PERM)\b', raw)
        c_m = re.search(r'\bC\)\s*([0-9]{10}|PERM)\b', raw)
        from_utc = _parse_notam_time(b_m.group(1)) if b_m else ''
        to_utc = _parse_notam_time(c_m.group(1)) if c_m else ''
        n = {
            'raw': raw,
            'series': notam_id[:1] if notam_id else '',
            'number': int(notam_id[1:].split('/')[0]) if notam_id and '/' in notam_id and notam_id[1:].split('/')[0].isdigit() else '',
            'year': f"20{notam_id.split('/')[-1]}" if notam_id and '/' in notam_id and len(notam_id.split('/')[-1]) == 2 else '',
            'fir': fir,
            'from': from_utc,
            'to': to_utc,
            'latitude': lat,
            'longitude': lon,
            'radius': radius,
            'notamCode': qcode,
            'notam_id': notam_id,
            'polygon': polygon,
            '_trusted_launch_source': True,
        }
        if not _passes_filters(n):
            continue
        rows.append({
            'id': feat.get('id', notam_id or feat.get('name', '')),
            '_country': str(feat.get('country', 'GLOBAL') or 'GLOBAL'),
            'notam': n,
        })
    print(f"[global] Supplemental NOTAMs after filter: {len(rows)}")
    return rows


def fetch_french_guiana_manual_notams():
    """Return manually verified VV30 records when FAA is unavailable."""
    rows = []
    for raw in FRENCH_GUIANA_MANUAL_NOTAM_RAW:
        notam_id = _extract_notam_id(raw)
        series, number, year = _normalize_notam_number(notam_id)
        lat, lon, radius, qcode = _parse_q_line(raw)
        polygons = _extract_raw_coordinate_rings(raw)
        polygon = polygons[0] if len(polygons) == 1 else polygons
        if polygon and (lat == '' or lon == ''):
            points = [point for ring in polygons for point in ring]
            lat = round(sum(point[0] for point in points) / len(points), 6)
            lon = round(sum(point[1] for point in points) / len(points), 6)
            radius = ''
        b_match = re.search(r'\bB\)\s*([0-9]{10}|PERM)\b', raw)
        c_match = re.search(r'\bC\)\s*([0-9]{10}|PERM)\b', raw)
        fir_match = re.search(r'\bA\)\s*([A-Z0-9]{4})\b', raw)
        notam = {
            'raw': raw,
            'series': series,
            'number': number,
            'year': year,
            'notam_id': notam_id,
            'fir': fir_match.group(1) if fir_match else '',
            'from': _parse_notam_time(b_match.group(1)) if b_match else '',
            'to': _parse_notam_time(c_match.group(1)) if c_match else '',
            'latitude': lat,
            'longitude': lon,
            'radius': radius,
            'notamCode': qcode,
            'polygon': polygon,
            '_trusted_launch_source': True,
        }
        if _passes_filters(notam):
            rows.append({
                'id': f'french-guiana-{notam_id}',
                '_country': 'French Guiana',
                'notam': notam,
            })
    print(f"[french-guiana] Manually verified VV30 fallback NOTAMs: {len(rows)}")
    return rows

def _parse_kazakhstan_notam_blocks(payload):
    """Extract ICAO NOTAM blocks from Kazaeronavigatsia's public HTML list."""
    text = html_lib.unescape(str(payload or ''))
    text = re.sub(r'<br\s*/?>', '\n', text, flags=re.I)
    text = re.sub(r'</(?:div|p|li|section|article)>', '\n', text, flags=re.I)
    text = re.sub(r'<[^>]+>', '', text)
    text = re.sub(r'\r', '', text)
    blocks = []
    for chunk in re.split(r'(?=\([A-Z]\d{4}/\d{2}\s+NOTAM[A-Z])', text):
        if not re.match(r'^\([A-Z]\d{4}/\d{2}\s+NOTAM[A-Z]', chunk):
            continue
        block = chunk.split('[Published', 1)[0].strip()
        if block:
            blocks.append(' '.join(block.split()))
    return blocks

def fetch_kazakhstan_notams(launch_contexts=()):
    """Fetch official KZ NOTAMs, separating activity retention from launch matching."""
    rows = []
    try:
        # The official host occasionally serves an incomplete certificate chain.
        # The fixed HTTPS endpoint is used directly; only public NOTAM text is read.
        response = requests.get(KAZAKHSTAN_NOTAM_URL, headers=make_headers(), timeout=30, verify=False)
        if response.status_code != 200:
            print(f"[kazakhstan] Non-200 response: HTTP {response.status_code}")
            return rows
    except Exception as exc:
        print(f"[kazakhstan] Error fetching official NOTAM list: {exc}")
        return rows

    for raw in _parse_kazakhstan_notam_blocks(response.text):
        notam_id = _extract_notam_id(raw)
        series, number, year = _normalize_notam_number(notam_id)
        lat, lon, radius, qcode = _parse_q_line(raw)
        fir_match = re.search(r'\bA\)\s*([A-Z]{4})\b', raw)
        begin_match = re.search(r'\bB\)\s*(\d{10}|PERM)\b', raw)
        end_match = re.search(r'\bC\)\s*(\d{10}|PERM)\b', raw)
        notam = {
            'raw': raw,
            'series': series,
            'number': number,
            'year': year,
            'notam_id': notam_id,
            'fir': fir_match.group(1) if fir_match else '',
            'from': _parse_notam_time(begin_match.group(1)) if begin_match else '',
            'to': _parse_notam_time(end_match.group(1)) if end_match else '',
            'latitude': lat,
            'longitude': lon,
            'radius': radius,
            'notamCode': qcode,
        }
        rocket_activity_candidate = notam_id in KAZAKHSTAN_ROCKET_ACTIVITY_CANDIDATE_IDS
        if rocket_activity_candidate:
            # The E-field boundary is authoritative map geometry; the Q-line
            # centre/radius is only a locator and can be materially coarser.
            raw_polygons = _extract_raw_coordinate_rings(raw)
            if not raw_polygons:
                print(f"[kazakhstan] Skip curated candidate without parseable E-field polygon: {notam_id}")
                continue
            notam['polygon'] = raw_polygons[0] if len(raw_polygons) == 1 else raw_polygons
            points = [point for ring in raw_polygons for point in ring]
            if points:
                notam['latitude'] = round(sum(point[0] for point in points) / len(points), 6)
                notam['longitude'] = round(sum(point[1] for point in points) / len(points), 6)
                notam['radius'] = ''
            # Do not run launch correlation as an admission gate for this
            # curated candidate. Mission linkage remains a separate frontend
            # result and must not determine whether the warning is published.
            notam['_rocket_activity_candidate'] = True
            launch_match = ''
        else:
            launch_match = _correlate_silent_launch_notam(notam, launch_contexts)
        if (not launch_match and not rocket_activity_candidate) or not _passes_filters(notam):
            continue
        if launch_match:
            print(f"[kazakhstan] Correlated {notam_id} with upcoming launch: {launch_match}")
        elif rocket_activity_candidate:
            print(f"[kazakhstan] Retained curated rocket-activity candidate without mission linkage: {notam_id}")
        rows.append({
            'id': f"kazakhstan-{notam_id}",
            '_country': 'Kazakhstan',
            'notam': notam,
        })
    print(f"[kazakhstan] Official NOTAMs retained (matched or curated activity candidates): {len(rows)}")
    return rows

def fetch_faa_notams(launch_contexts=()):
    rows = []
    headers = {
        **make_headers(),
        "Content-Type": "application/x-www-form-urlencoded; charset=UTF-8",
        "Origin": "https://notams.aim.faa.gov",
        "Referer": "https://notams.aim.faa.gov/notamSearch/nsapp.html",
    }
    active_launch_firs = set()
    for launch in launch_contexts or []:
        active_launch_firs.update(
            LAUNCH_SITE_FIRS.get(_launch_site_key(launch.get('site', '')), set())
        )

    for fir in FAA_SUPPLEMENTAL_FIRS:
        session = requests.Session()
        session.headers.update(headers)
        offset = 0
        pages_fetched = 0
        page_limit = (
            FAA_MAX_PAGES_FOR_ACTIVE_LAUNCH_FIR
            if fir in active_launch_firs
            else FAA_MAX_PAGES_PER_FIR
        )
        while pages_fetched < page_limit:
            payload = {
                "searchType": "0",
                "designatorsForLocation": fir,
                "offset": str(offset),
                "notamsOnly": "false"
            }
            try:
                resp = session.post(FAA_SEARCH_URL, data=payload, timeout=30)
                if resp.status_code != 200:
                    print(f"[faa] Non-200 response for '{fir}' offset {offset}: HTTP {resp.status_code}")
                    break
                try:
                    data = resp.json()
                except ValueError as e:
                    print(f"[faa] Non-JSON response for '{fir}' offset {offset}: {e}")
                    break
                notam_list = data.get('notamList', [])
                if not notam_list:
                    break
                pages_fetched += 1
                for item in notam_list:
                    raw = item.get('icaoMessage', '')
                    notam_num = item.get('notamNumber', '')
                    series, number, year = _normalize_notam_number(notam_num)
                    lat, lon, radius, qcode = _parse_q_line(raw)
                    n = {
                        'raw': raw,
                        'series': series,
                        'number': number,
                        'year': year,
                        'fir': fir,
                        'from': _parse_faa_time(item.get('startDate')),
                        'to': _parse_faa_time(item.get('endDate')),
                        'latitude': lat,
                        'longitude': lon,
                        'radius': radius,
                        'notamCode': qcode
                    }
                    # Some FIR NOTAMs omit the Q-line centre/radius even though
                    # their E-field contains a complete danger-zone polygon.
                    # Preserve that geometry and derive a display anchor so the
                    # frontend does not discard the row for missing lat/lon.
                    raw_polygons = _extract_raw_coordinate_rings(raw)
                    if raw_polygons:
                        n['polygon'] = raw_polygons[0] if len(raw_polygons) == 1 else raw_polygons
                        if lat in ('', None) or lon in ('', None):
                            points = [point for ring in raw_polygons for point in ring]
                            n['latitude'] = round(sum(point[0] for point in points) / len(points), 6)
                            n['longitude'] = round(sum(point[1] for point in points) / len(points), 6)
                    launch_match = _correlate_silent_launch_notam(n, launch_contexts)
                    if launch_match:
                        print(f"[faa] Correlated {notam_num} with upcoming launch: {launch_match}")
                    if not _passes_filters(n):
                        continue
                    rows.append({
                        'id': item.get('transactionID', f"faa-{fir}-{notam_num}"),
                        '_country': 'FAA',
                        'notam': n
                    })

                if len(notam_list) < FAA_PAGE_SIZE:
                    break
                offset += FAA_PAGE_SIZE
                time.sleep(FAA_REQUEST_DELAY_SECONDS)
            except Exception as e:
                print(f"[faa] Error fetching '{fir}' offset {offset}: {e}")
                break
        time.sleep(FAA_REQUEST_DELAY_SECONDS)
    print(f"[faa] Supplemental NOTAMs after filter: {len(rows)}")
    return rows

def _item_key(item):
    n = item.get('notam', {})
    display_id = str(n.get('notam_id', '')).strip().upper()
    if display_id:
        return f"NOTAM:{display_id}"
    series = str(n.get('series', '')).strip().upper()
    number = str(n.get('number', '')).strip()
    year = str(n.get('year', '')).strip()
    if series and number and year:
        return f"NOTAM:{series}{number}/{year}"
    nid = str(item.get('id', '')).strip()
    if nid:
        return f"ID:{nid}"
    raw = str(n.get('raw', '')).strip()
    if raw:
        return f"RAW:{raw[:120]}"
    return ''

def merge_notams(primary, supplemental):
    merged = []
    seen = set()
    for source in (primary, supplemental):
        for item in source:
            key = _item_key(item)
            if key and key in seen:
                continue
            if key:
                seen.add(key)
            merged.append(item)
    return merged

# ═══════════════════════════════════════════════════════════════
# notammap.org
# ═══════════════════════════════════════════════════════════════
def fetch_countries():
    url = "https://www.notammap.org/notamdata/countries.json"
    try:
        resp = requests.get(url, headers=make_headers(), timeout=30)
        if resp.status_code == 200:
            countries = resp.json()
            print(f"[notammap] Got {len(countries)} countries.")
            return countries
    except Exception as e:
        print(f"[notammap] Error fetching countries: {e}")
    return []

def fetch_country(country, report_failure=False):
    raw_name = country.strip()
    if not raw_name:
        return None if report_failure else []

    variants = []
    seen_variants = set()

    def _add_variant(name):
        cleaned = re.sub(r'__+', '_', name.strip('_'))
        if not cleaned or cleaned in seen_variants:
            return
        seen_variants.add(cleaned)
        variants.append(cleaned)

    base = raw_name.replace(' ', '_')
    _add_variant(base)

    ascii_base = unicodedata.normalize('NFKD', base).encode('ascii', 'ignore').decode('ascii')
    _add_variant(ascii_base)

    for name in list(variants):
        _add_variant(name.replace("'", ''))
        _add_variant(name.replace("'", '_'))
        _add_variant(name.replace('’', ''))
        _add_variant(name.replace('’', '_'))

    for attempt in range(1, COUNTRY_FETCH_RETRIES + 1):
        should_retry = False
        last_status = None
        try:
            for idx, safe_name in enumerate(variants):
                encoded_name = quote(safe_name)
                url = f"https://www.notammap.org/notamdata/{encoded_name}.json"
                resp = requests.get(url, headers=make_headers(), timeout=30)
                last_status = resp.status_code
                if resp.status_code == 200:
                    return resp.json().get('notams', [])
                if resp.status_code == 404 and idx < len(variants) - 1:
                    continue
                if resp.status_code in RETRYABLE_STATUS_CODES:
                    should_retry = True
                    print(f"[notammap] Retryable status for '{country}': HTTP {resp.status_code} (attempt {attempt}/{COUNTRY_FETCH_RETRIES})")
                    break
                print(f"[notammap] Error fetching '{country}': HTTP {resp.status_code}")
                return None if report_failure else []
        except Exception as e:
            print(f"[notammap] Error fetching '{country}' (attempt {attempt}/{COUNTRY_FETCH_RETRIES}): {e}")
            should_retry = True

        if should_retry and attempt < COUNTRY_FETCH_RETRIES:
            time.sleep(attempt)
            continue

        if last_status is not None:
            print(f"[notammap] Error fetching '{country}': HTTP {last_status}")
        break
    return None if report_failure else []

def fetch_notammap():
    countries = fetch_countries()
    if not countries:
        print("[notammap] FATAL: Unable to reach notammap.org (empty country list). "
              "Aborting to preserve existing data.")
        sys.exit(1)

    all_notams = []
    failed_countries = []
    with ThreadPoolExecutor(max_workers=NOTAMMAP_MAX_WORKERS) as pool:
        future_map = {pool.submit(fetch_country, c, True): c for c in countries}
        for fut in as_completed(future_map):
            country = future_map[fut]
            try:
                notams = fut.result()
                if notams is None:
                    failed_countries.append(country)
                    continue
                if notams:
                    for item in notams:
                        item['_country'] = country
                    all_notams.extend(notams)
            except Exception as e:
                print(f"[notammap] Thread error for '{country}': {e}")

    if failed_countries:
        print(f"[notammap] Retrying failed countries sequentially: {len(failed_countries)}")
        for country in failed_countries:
            notams = fetch_country(country, True)
            if notams is None:
                print(f"[notammap] Giving up on '{country}' after retries.")
                continue
            if notams:
                for item in notams:
                    item['_country'] = country
                all_notams.extend(notams)

    print(f"[notammap] Total raw NOTAMs fetched: {len(all_notams)}")

    # De-duplicate
    seen = set()
    unique = []
    for item in all_notams:
        nid = item.get('id')
        if nid and nid not in seen:
            seen.add(nid)
            unique.append(item)
    print(f"[notammap] Unique NOTAMs: {len(unique)}")

    # KEEP/DROP + time filters
    filtered = []
    for item in unique:
        n = item.get('notam', {})
        if not _passes_filters(n):
            continue
        filtered.append(item)

    print(f"[notammap] After KEEP/DROP + time filter: {len(filtered)}")
    return filtered

# ═══════════════════════════════════════════════════════════════
# KML Generation
# ═══════════════════════════════════════════════════════════════
def _parse_coord_val(digits, hemi):
    digits = digits.replace(',', '.')
    hemi = hemi.upper()
    is_lon = hemi in ('E', 'W')
    try:
        if '.' in digits:
            int_part, dec = digits.split('.')
        else:
            int_part, dec = digits, ''
        if is_lon:
            if len(int_part) <= 5:
                d, m = int(int_part[:3]), int(int_part[3:5]) if len(int_part) >= 5 else int(int_part[3:])
                s = 0
            else:
                d, m, s = int(int_part[:3]), int(int_part[3:5]), int(int_part[5:7])
        else:
            if len(int_part) <= 4:
                d, m = int(int_part[:2]), int(int_part[2:4]) if len(int_part) >= 4 else int(int_part[2:])
                s = 0
            else:
                d, m, s = int(int_part[:2]), int(int_part[2:4]), int(int_part[4:6])
        val = d + m / 60.0 + s / 3600.0
        if dec:
            val += float(f"0.{dec}") / 60.0
        if hemi in ('S', 'W'):
            val = -val
        return round(val, 6)
    except:
        return 0.0

def _same_coordinate(a, b, tolerance=1e-6):
    return abs(a[0] - b[0]) <= tolerance and abs(a[1] - b[1]) <= tolerance

_RAW_SECTION_SPLIT_PATTERN = re.compile(
    r'\b(?:'
    r'(?:AREA|ZONE|SECTOR|REGION|POLYGON|PART|PT|SUBAREA|CORRIDOR)'
    r'\s*[-:]?\s*(?:[A-Z0-9-]*\d[A-Z0-9-]*|[A-Z](?![A-Z]))'
    r'|AHA\s*[- ]?\s*[A-Z0-9]{1,6}'
    r')\b',
    re.I,
)

def _unwrap_ring_xy(ring):
    """Project a ring to local tangent-plane (x, y) with unwrapped longitudes."""
    if not ring:
        return []
    ref_lon = float(ring[0][1])
    ref_lat = sum(float(point[0]) for point in ring) / len(ring)
    cos_lat = max(0.05, math.cos(math.radians(ref_lat)))
    projected = []
    prev_lon = ref_lon
    for point in ring:
        lat = float(point[0])
        lon = float(point[1])
        while lon - prev_lon > 180.0:
            lon -= 360.0
        while lon - prev_lon < -180.0:
            lon += 360.0
        projected.append(((lon - ref_lon) * cos_lat, lat))
        prev_lon = lon
    return projected

def _segments_strictly_intersect(a, b, c, d):
    def ccw(p1, p2, p3):
        return (p3[1] - p1[1]) * (p2[0] - p1[0]) - (p2[1] - p1[1]) * (p3[0] - p1[0])
    d1, d2 = ccw(a, b, c), ccw(a, b, d)
    d3, d4 = ccw(c, d, a), ccw(c, d, b)
    return ((d1 > 0 and d2 < 0) or (d1 < 0 and d2 > 0)) and (
        (d3 > 0 and d4 < 0) or (d3 < 0 and d4 > 0)
    )

def _ring_has_self_intersection(ring):
    if not isinstance(ring, list) or len(ring) < 4:
        return False
    pts = _unwrap_ring_xy(ring)
    n = len(pts)
    for i in range(n):
        a, b = pts[i], pts[(i + 1) % n]
        for j in range(i + 2, n):
            if i == 0 and j == n - 1:
                continue
            c, d = pts[j], pts[(j + 1) % n]
            if _segments_strictly_intersect(a, b, c, d):
                return True
    return False

def _untangle_self_intersecting_quad(points):
    """Untangle a 4-vertex bowtie ring (e.g. R0245/26) into a simple quad."""
    if not isinstance(points, list) or len(points) != 4:
        return points
    pts = _unwrap_ring_xy(points)
    if _segments_strictly_intersect(pts[0], pts[1], pts[2], pts[3]):
        return [points[0], points[2], points[1], points[3]]
    if _segments_strictly_intersect(pts[1], pts[2], pts[3], pts[0]):
        return [points[0], points[1], points[3], points[2]]
    return points

def _split_coordinate_rings(indexed_points, max_gap=150, source_text=''):
    """Split raw NOTAM points at section headers, ring closures, or large text gaps."""
    rings = []
    current = []
    last_index = None
    last_end = None
    previous_point = None

    for item in indexed_points:
        if len(item) == 3:
            point, index, end_index = item
        else:
            point, index = item
            end_index = index

        section_break = False
        if current and last_end is not None and source_text:
            gap_text = source_text[last_end:index]
            if _RAW_SECTION_SPLIT_PATTERN.search(gap_text):
                section_break = True

        if section_break:
            if len(current) >= 3:
                rings.append(current)
            current = []
            previous_point = None
            last_index = None
            last_end = None

        # Parenthesized NOTAM closures often repeat the same closing point
        # twice. Ignore only adjacent duplicates; a repeated first point is
        # still needed to detect the end of a ring.
        if previous_point is not None and _same_coordinate(previous_point, point):
            last_index = index
            last_end = end_index
            continue

        if current and last_index is not None and index - last_index >= max_gap:
            if len(current) >= 3:
                rings.append(current)
            current = []
            previous_point = None

        current.append(point)
        previous_point = point
        last_index = index
        last_end = end_index

        if len(current) >= 4:
            # A NOTAM may list a launch-pad point before a closed danger-zone
            # polygon.  Close on any repeated earlier vertex so that the
            # unrelated anchor is not incorrectly folded into the polygon.
            closure_index = next(
                (
                    idx for idx, pt in enumerate(current[:-1])
                    if _same_coordinate(pt, current[-1])
                    and len(current) - idx >= 4
                ),
                None,
            )
            if closure_index is not None:
                ring = current[closure_index:-1]
                if len(ring) >= 3:
                    rings.append(ring)
                current = []
                previous_point = None
                last_index = None
                last_end = None

    if len(current) >= 3:
        rings.append(current)
    return [_untangle_self_intersecting_quad(_normalize_near_closed_ring(ring)) for ring in rings]

def _normalize_near_closed_ring(points):
    """Drop a near-duplicate terminal coordinate when it clearly closes a quad.

    Some source E-fields repeat the first corner with a small rounding or
    transcription offset instead of repeating it exactly. Only normalize a
    five-point ring when the closing gap is both <=5 km and <=15% of either
    adjacent boundary edge; preserve genuine fifth vertices otherwise.
    """
    if not isinstance(points, list) or len(points) != 5:
        return points
    first, second, penultimate, last = points[0], points[1], points[-2], points[-1]
    closing_gap_km = _great_circle_distance_nm(first, last) * 1.852
    adjacent_edges_km = [
        _great_circle_distance_nm(first, second) * 1.852,
        _great_circle_distance_nm(penultimate, first) * 1.852,
    ]
    shortest_edge_km = min(adjacent_edges_km)
    if closing_gap_km <= 5 and shortest_edge_km > 0 and closing_gap_km <= shortest_edge_km * 0.15:
        return points[:-1]
    return points

def _extract_raw_coordinate_rings(raw):
    """Extract one or more polygon rings from a raw ICAO NOTAM message."""
    coord_regex = re.compile(
        r'(?:([NS])\s*(\d{4,6}(?:[.,]\d+)?))(?:\s*/\s*|\s*)'
        r'(?:([EW])\s*(\d{5,7}(?:[.,]\d+)?))|'
        r'(?:(\d{4,6}(?:[.,]\d+)?)\s*([NS]))(?:\s*/\s*|\s*)'
        r'(?:(\d{5,7}(?:[.,]\d+)?)\s*([EW]))',
        re.I,
    )
    cleaned = re.sub(r'Q\).*?(?=\s*A\))', '', str(raw or ''), flags=re.DOTALL)
    indexed_points = []
    for match in coord_regex.finditer(cleaned):
        if match.group(1):
            lat = _parse_coord_val(match.group(2), match.group(1))
            lon = _parse_coord_val(match.group(4), match.group(3))
        else:
            lat = _parse_coord_val(match.group(5), match.group(6))
            lon = _parse_coord_val(match.group(7), match.group(8))
        indexed_points.append(([lat, lon], match.start(), match.end()))
    return _split_coordinate_rings(indexed_points, source_text=cleaned)

def _raw_ring_confirms_isolated_supplement_outlier(supplement_polygon, raw_polygons):
    """Detect a derived coordinate corrupted by adjacent non-coordinate text.

    The raw E-field is the source notice; supplement GEOMETRY/COORDINATES is
    derived and can accidentally absorb digits from labels such as ``AREA-C6``.
    Only replace a derived ring when one raw ring independently corroborates
    every other derived vertex, while exactly one extra derived vertex is a
    large geographic outlier. This deliberately conservative check avoids
    replacing valid multi-region geometry with an incomplete raw parse.
    """
    if not isinstance(supplement_polygon, list) or len(raw_polygons or []) != 1:
        return False
    raw_ring = raw_polygons[0]
    if not isinstance(raw_ring, list) or len(raw_ring) < 3:
        return False
    try:
        source_points = [(float(point[0]), float(point[1])) for point in supplement_polygon]
        raw_points = [(float(point[0]), float(point[1])) for point in raw_ring]
    except (TypeError, ValueError, IndexError):
        return False
    if len(source_points) != len(raw_points) + 1:
        return False

    def distance_degrees(a, b):
        dlon = (b[1] - a[1] + 180.0) % 360.0 - 180.0
        mean_lat = math.radians((a[0] + b[0]) / 2.0)
        return math.hypot(b[0] - a[0], dlon * math.cos(mean_lat))

    tolerance_degrees = 0.02
    unmatched_raw = [
        point for point in raw_points
        if min(distance_degrees(point, source) for source in source_points) > tolerance_degrees
    ]
    unmatched_source = [
        point for point in source_points
        if min(distance_degrees(point, raw) for raw in raw_points) > tolerance_degrees
    ]
    if unmatched_raw or len(unmatched_source) != 1:
        return False

    # Require the unmatched derived point to be far beyond ordinary adjacent
    # vertex spacing. A valid broad corridor whose vertices are all repeated
    # by the raw parser never enters this outlier-repair path.
    edge_lengths = [
        distance_degrees(raw_points[index], raw_points[(index + 1) % len(raw_points)])
        for index in range(len(raw_points))
    ]
    typical_edge = sorted(edge_lengths)[len(edge_lengths) // 2]
    outlier_distance = min(distance_degrees(unmatched_source[0], raw) for raw in raw_points)
    return outlier_distance > max(5.0, typical_edge * 8.0)

def _raw_ring_confirms_near_closed_supplement(supplement_polygon, raw_polygons):
    """Prefer the raw E-field quad over a supplement's fifth near-close point."""
    if not isinstance(supplement_polygon, list) or len(raw_polygons or []) != 1:
        return False
    raw_ring = raw_polygons[0]
    if not isinstance(raw_ring, list) or len(raw_ring) != 4 or len(supplement_polygon) != 5:
        return False
    try:
        source_points = [(float(point[0]), float(point[1])) for point in supplement_polygon]
        raw_points = [(float(point[0]), float(point[1])) for point in raw_ring]
    except (TypeError, ValueError, IndexError):
        return False

    def distance_km(a, b):
        return _great_circle_distance_nm(a, b) * 1.852

    def distance_degrees(a, b):
        dlon = (b[1] - a[1] + 180.0) % 360.0 - 180.0
        mean_lat = math.radians((a[0] + b[0]) / 2.0)
        return math.hypot(b[0] - a[0], dlon * math.cos(mean_lat))

    tolerance_degrees = 0.02
    if any(min(distance_degrees(point, source) for source in source_points) > tolerance_degrees
           for point in raw_points):
        return False
    extra_points = [point for point in source_points
                    if min(distance_degrees(point, raw) for raw in raw_points) > tolerance_degrees]
    if len(extra_points) != 1 or distance_km(extra_points[0], raw_points[0]) > 5:
        return False
    adjacent_edges = [distance_km(raw_points[0], raw_points[1]),
                      distance_km(raw_points[-1], raw_points[0])]
    shortest_edge = min(adjacent_edges)
    return shortest_edge > 0 and distance_km(extra_points[0], raw_points[0]) <= shortest_edge * 0.15

def _select_authoritative_supplement_polygon(supplement_polygon, raw_polygons):
    """Prefer authoritative raw E-field polygons when derived supplement geometry
    collapses multiple areas, hallucinates vertices, or simplifies concave rings."""
    valid_raw = [
        ring for ring in (raw_polygons or [])
        if isinstance(ring, list) and len(ring) >= 3
    ]
    if not valid_raw:
        return supplement_polygon
    if not supplement_polygon:
        return valid_raw[0] if len(valid_raw) == 1 else valid_raw

    # Multi-area raw E-field (e.g. A2079/26 AREA 1+2, A4637/26 AHA-B2+PT1+PT2):
    # derived supplement strings only store one flat ring and collapse separate
    # zones into a single oversized convex hull.
    if len(valid_raw) >= 2 and not any(_ring_has_self_intersection(ring) for ring in valid_raw):
        return valid_raw

    if len(valid_raw) == 1:
        raw_ring = valid_raw[0]
        if (_raw_ring_confirms_isolated_supplement_outlier(supplement_polygon, valid_raw) or
                _raw_ring_confirms_near_closed_supplement(supplement_polygon, valid_raw)):
            return raw_ring
        if not _ring_has_self_intersection(raw_ring):
            try:
                source_points = [(float(p[0]), float(p[1])) for p in supplement_polygon]
                raw_points = [(float(p[0]), float(p[1])) for p in raw_ring]
            except (TypeError, ValueError, IndexError):
                return supplement_polygon

            def distance_degrees(a, b):
                dlon = (b[1] - a[1] + 180.0) % 360.0 - 180.0
                mean_lat = math.radians((a[0] + b[0]) / 2.0)
                return math.hypot(b[0] - a[0], dlon * math.cos(mean_lat))

            # Replace derived geometry containing vertices absent from raw E-field
            # (e.g. corrupted/hallucinated points outside the notice).
            if any(
                min(distance_degrees(sp, rp) for rp in raw_points) > 0.05
                for sp in source_points
            ):
                return raw_ring

            # Prefer the full concave raw ring over a simplified convex hull
            # whose vertices are a strict subset of the raw ring.
            if len(raw_points) > len(source_points) and all(
                min(distance_degrees(sp, rp) for rp in raw_points) <= 0.02
                for sp in source_points
            ):
                return raw_ring

    return supplement_polygon

def csv_to_kml(csv_path, kml_path):
    rows = []
    with open(csv_path, 'r', encoding='utf-8') as f:
        rows = list(csv.DictReader(f))

    kml = ET.Element('kml', xmlns='http://www.opengis.net/kml/2.2')
    doc = ET.SubElement(kml, 'Document')
    ET.SubElement(doc, 'name').text = 'Aerospace NOTAMs'

    for sid, color in [('polyStyle','7700ff00'), ('circleStyle','770000ff'), ('lineStyle','77ff0000')]:
        style = ET.SubElement(doc, 'Style', id=sid)
        ls = ET.SubElement(style, 'LineStyle')
        ET.SubElement(ls, 'color').text = 'ff000000'
        ET.SubElement(ls, 'width').text = '2'
        ps = ET.SubElement(style, 'PolyStyle')
        ET.SubElement(ps, 'color').text = color

    for row in rows:
        lat = row.get('lat', '').strip()
        lon = row.get('lon', '').strip()
        raw = row.get('raw', '')
        polygon_raw = row.get('polygon', '').strip()
        notam_id = row.get('notam_id', '')
        fir = row.get('fir', '')
        radius = row.get('radius_nm', '').strip()
        if not lat or not lon:
            continue
        try:
            lat_f, lon_f = float(lat), float(lon)
        except:
            continue

        pm = ET.SubElement(doc, 'Placemark')
        ET.SubElement(pm, 'name').text = notam_id or fir or 'NOTAM'
        ET.SubElement(pm, 'description').text = raw[:500]

        explicit_polygons = []
        if polygon_raw:
            try:
                parsed = json.loads(polygon_raw)
                if isinstance(parsed, list) and parsed and isinstance(parsed[0], list):
                    if parsed[0] and isinstance(parsed[0][0], (int, float)):
                        if len(parsed) >= 3:
                            explicit_polygons = [parsed]
                    elif parsed[0] and isinstance(parsed[0][0], list):
                        explicit_polygons = [ring for ring in parsed if isinstance(ring, list) and len(ring) >= 3]
            except (ValueError, TypeError):
                explicit_polygons = []

        raw_polygons = _extract_raw_coordinate_rings(raw)
        polygons = explicit_polygons or raw_polygons

        if polygons:
            ET.SubElement(pm, 'styleUrl').text = '#polyStyle'
            geometry_parent = pm if len(polygons) == 1 else ET.SubElement(pm, 'MultiGeometry')
            for points in polygons:
                poly = ET.SubElement(geometry_parent, 'Polygon')
                outer = ET.SubElement(poly, 'outerBoundaryIs')
                ring = ET.SubElement(outer, 'LinearRing')
                coords_text = [f"{float(point[1])},{float(point[0])},0" for point in points]
                if coords_text and coords_text[-1] != coords_text[0]:
                    coords_text.append(coords_text[0])
                ET.SubElement(ring, 'coordinates').text = ' '.join(coords_text)
        elif radius and float(radius) > 0:
            ET.SubElement(pm, 'styleUrl').text = '#circleStyle'
            poly = ET.SubElement(pm, 'Polygon')
            outer = ET.SubElement(poly, 'outerBoundaryIs')
            ring = ET.SubElement(outer, 'LinearRing')
            r_deg = float(radius) / 60.0
            coords_text = []
            for i in range(36):
                angle = math.radians(i * 10)
                cx = lon_f + r_deg * math.cos(angle) / math.cos(math.radians(lat_f))
                cy = lat_f + r_deg * math.sin(angle)
                coords_text.append(f"{cx},{cy},0")
            coords_text.append(coords_text[0])
            ET.SubElement(ring, 'coordinates').text = ' '.join(coords_text)
        else:
            ET.SubElement(pm, 'styleUrl').text = '#circleStyle'
            point = ET.SubElement(pm, 'Point')
            ET.SubElement(point, 'coordinates').text = f"{lon_f},{lat_f},0"

    tree = ET.ElementTree(kml)
    ET.indent(tree, space='  ')
    tree.write(kml_path, xml_declaration=True, encoding='UTF-8')
    print(f"[KML] Written {len(rows)} placemarks to {kml_path}")

# ═══════════════════════════════════════════════════════════════
# Weekly History Archiving
# ═══════════════════════════════════════════════════════════════
def archive_weekly(csv_path, history_subdir='notams'):
    history_dir = os.path.join('history', history_subdir)
    os.makedirs(history_dir, exist_ok=True)

    today = datetime.date.today()
    iso_year, iso_week, _ = today.isocalendar()
    week_tag = f"{iso_year}-W{iso_week:02d}"
    weekly_csv = os.path.join(history_dir, f"{week_tag}.csv")
    weekly_kml = os.path.join(history_dir, f"{week_tag}.kml")

    new_rows = []
    with open(csv_path, 'r', encoding='utf-8') as f:
        reader = csv.DictReader(f)
        headers = reader.fieldnames
        new_rows = list(reader)

    existing_rows = []
    if os.path.exists(weekly_csv):
        with open(weekly_csv, 'r', encoding='utf-8') as f:
            existing_rows = list(csv.DictReader(f))

    seen = set()
    merged = []
    for r in new_rows:
        if not _is_in_time_window(r.get('from_utc', ''), r.get('to_utc', '')):
            continue
        nid = r.get('notam_id', '')
        if nid and nid not in seen:
            seen.add(nid)
            merged.append(r)
        elif not nid:
            merged.append(r)
    for r in existing_rows:
        if not _is_in_time_window(r.get('from_utc', ''), r.get('to_utc', '')):
            continue
        nid = r.get('notam_id', '')
        if nid and nid not in seen:
            seen.add(nid)
            merged.append(r)
        elif not nid:
            merged.append(r)

    with open(weekly_csv, 'w', newline='', encoding='utf-8') as f:
        writer = csv.DictWriter(f, fieldnames=headers)
        writer.writeheader()
        writer.writerows(merged)

    csv_to_kml(weekly_csv, weekly_kml)
    print(f"[HISTORY] {week_tag}: {len(merged)} records ({len(new_rows)} new + {len(existing_rows)} existing)")

# ═══════════════════════════════════════════════════════════════
# Main
# ═══════════════════════════════════════════════════════════════
def main():
    print("=" * 60)
    print("Aerospace NOTAM Fetcher (notammap.org)")
    print("=" * 60)

    launch_contexts = fetch_upcoming_launch_context()
    items = fetch_notammap()
    supplemental = fetch_faa_notams(launch_contexts)
    faa_tfrs = fetch_faa_space_tfrs()
    global_supplement = fetch_global_notam_supplement()
    french_guiana_supplement = fetch_french_guiana_manual_notams()
    kazakhstan_supplement = fetch_kazakhstan_notams(launch_contexts)
    items = merge_notams(items, supplemental)
    items = merge_notams(items, faa_tfrs)
    items = merge_notams(items, global_supplement)
    items = merge_notams(items, french_guiana_supplement)
    items = merge_notams(items, kazakhstan_supplement)

    # Write notams.csv
    with open('notams.csv', 'w', newline='', encoding='utf-8') as f:
        writer = csv.writer(f)
        writer.writerow(CSV_HEADERS)
        for item in items:
            n = item.get('notam', {})
            country = item.get('_country', '')
            nid = item.get('id', '')
            raw = n.get('raw', '').replace('\\n', '  ').replace('\n', '  ').replace('\r', '')
            parts = [n.get('series',''), str(n.get('number','')), str(n.get('year',''))]
            notam_id = n.get('notam_id', '') or (f"{parts[0]}{parts[1]}/{parts[2]}" if parts[0] else '')
            fir = n.get('fir', '')
            qcode = n.get('notamCode', '')
            lat = n.get('latitude', '')
            lon = n.get('longitude', '')
            radius = n.get('radius', '')
            polygon = n.get('polygon', '')
            if radius == 999:
                radius = ''
            from_utc = n.get('from', '')
            to_utc = n.get('to', '')
            writer.writerow([
                country, str(nid), notam_id, fir, from_utc, to_utc,
                str(lat) if lat != '' else '',
                str(lon) if lon != '' else '',
                str(radius) if radius != '' else '',
                qcode, raw,
                json.dumps(polygon, ensure_ascii=False, separators=(',', ':')) if polygon else ''
            ])

    print(f"\nPipeline complete: {len(items)} records written to notams.csv")

    csv_to_kml('notams.csv', 'notams.kml')
    archive_weekly('notams.csv', 'notams')
    print("=" * 60)

if __name__ == '__main__':
    main()
