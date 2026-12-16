#!/usr/bin/env python3
"""
MSI (Maritime Safety Information) Fetcher
NGA: msi.nga.mil
Outputs: msi.csv, msi.kml
"""
import requests, re, os, datetime, csv, time, json, hashlib, math
import xml.etree.ElementTree as ET
import urllib3
from html.parser import HTMLParser

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

# --- Configuration ---
MAX_RETRIES = 3
RETRY_BACKOFF = 2
INTER_REQUEST_DELAY = 5  # seconds between URL fetches (conservative, to avoid triggering rate limits)

# Daily Memo plain-text files
TXT_URLS = [
    'https://msi.nga.mil/api/publications/download?type=view&key=16694640/SFH00000/DailyMemIV.txt',
    'https://msi.nga.mil/api/publications/download?type=view&key=16694640/SFH00000/DailyMemXII.txt',
    'https://msi.nga.mil/api/publications/download?type=view&key=16694640/SFH00000/DailyMemLAN.txt',
    'https://msi.nga.mil/api/publications/download?type=view&key=16694640/SFH00000/DailyMemPAC.txt',
    'https://msi.nga.mil/api/publications/download?type=view&key=16694640/SFH00000/DailyMemARC.txt',
]

# HTML query results (active warnings, category 14)
HTML_URLS = [
    'https://msi.nga.mil/queryResults?publications/smaps?navArea=4&status=active&category=14&output=html',
    'https://msi.nga.mil/queryResults?publications/smaps?navArea=C&status=active&category=14&output=html',
    'https://msi.nga.mil/queryResults?publications/smaps?navArea=12&status=active&category=14&output=html',
    'https://msi.nga.mil/queryResults?publications/smaps?navArea=P&status=active&category=14&output=html',
    'https://msi.nga.mil/queryResults?publications/smaps?navArea=A&status=active&category=14&output=html',
]

# Fallback JSON Feed 1.1 endpoints (SeaLagom mirror of NGA navigational warnings)
SEALAGOM_FEED_URLS = [
    ('NAVAREA IV', 'https://www.sealagom.com/feeds/navarea/4.json'),
    ('NAVAREA XII', 'https://www.sealagom.com/feeds/navarea/12.json'),
    ('HYDROLANT', 'https://www.sealagom.com/feeds/coastal/14.json'),
    ('HYDROPAC', 'https://www.sealagom.com/feeds/coastal/21.json'),
    ('HYDROARC', 'https://www.sealagom.com/feeds/coastal/22.json'),
]

# Supplemental USCG Local Notice to Mariners (space launch / reentry hazard polygons)
USCG_NOTMAR_SUPPLEMENT_URL = 'https://raw.githubusercontent.com/Joey0609/notams/main/data_dict.json'
USCG_MAX_VALIDITY_DAYS = 45

REQUEST_HEADERS = {
    'User-Agent': 'notam-whisper/1.0 (+https://github.com/lzq1206/notam-whisper)'
}

MIN_BLOCK_LENGTH = 50  # minimum characters for a text block to be considered a valid warning record

MONTHS_MAP = {
    'JAN':1,'FEB':2,'MAR':3,'APR':4,'MAY':5,'JUN':6,
    'JUL':7,'AUG':8,'SEP':9,'OCT':10,'NOV':11,'DEC':12
}
MONTHS_REV_MAP = {v: k for k, v in MONTHS_MAP.items()}

CSV_HEADERS = ['country','id','notam_id','fir','from_utc','to_utc','lat','lon','radius_nm','qcode','raw','polygon']
RAW_CSV_HEADERS = ['msgID','category','from_utc','to_utc','msgText']

AEROSPACE_KEYWORDS = ["ROCKET", "LAUNCH", "SPACE", "RE-ENTRY", "REENTRY", "DEBRIS", "AEROSPACE", "SATELLITE", "MISSILE", "SPACECRAFT"]

WARNING_START_RE = re.compile(
    r'\d{6}Z\s+[A-Z]{3}\s+\d{2}\s+(?:NAVAREA\s+[A-Z0-9]+|HYDROLANT|HYDROPAC|HYDROARC)\b'
)

def log_to_file(msg):
    with open('msi_fetch_log.txt', 'a', encoding='utf-8') as f:
        f.write(f"{datetime.datetime.now().isoformat()} - {msg}\n")

def _is_in_time_window(from_str, to_str):
    """Return True if the record is not expired and not too far in the future."""
    now_utc = datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None)
    five_days = now_utc + datetime.timedelta(days=5)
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

def split_msi_messages(msg_text):
    """Split a concatenated MSI payload into individual warning messages."""
    if not msg_text:
        return []
    starts = [m.start() for m in WARNING_START_RE.finditer(msg_text)]
    if not starts:
        return [msg_text.strip()]
    if starts[0] > 0 and msg_text[:starts[0]].strip():
        starts = [0] + starts
    segments = []
    for i, start in enumerate(starts):
        end = starts[i + 1] if i + 1 < len(starts) else len(msg_text)
        seg = msg_text[start:end].strip()
        if seg:
            segments.append(seg)
    return segments or [msg_text.strip()]

def extract_warning_id(msg_text):
    """Derive a stable warning id from the leading header when msgID is absent."""
    if not msg_text:
        return ''
    m = re.match(
        r'^\d{6}Z\s+[A-Z]{3}\s+\d{2}\s+((?:NAVAREA\s+[A-Z0-9]+|HYDROLANT|HYDROPAC|HYDROARC)\s+\d+/\d{2,4}(?:\([^)]*\))?)',
        msg_text.strip(),
    )
    if not m:
        return ''
    return re.sub(r'\s+', ' ', m.group(1)).strip().rstrip('.,;')

def stable_msg_hash(msg_text):
    if not msg_text:
        return ''
    return hashlib.sha1(msg_text.encode('utf-8', errors='ignore')).hexdigest()[:12]

# --- Parsing Helpers ---
def parse_msi_coords_multi(text):
    """
    Parses complex coordinates like:
    A. 35-09.00N 120-39.00W, 34-08.00N 119-36.00W...
    B. 31-09.00N 124-59.00W...
    Returns a list of coordinate rings (List[List[Tuple[float, float]]])
    """
    if not text: return []
    
    # Split by sections A., B., C. or just treat as one if none
    sections = re.split(r'\b[A-Z]\.\s', text)
    if not sections or (len(sections) == 1 and not re.search(r'\d{2}-\d{2}\.\d+[NS]', text)):
        # Try to find any coordinates if no lettered sections
        sections = [text]

    all_rings = []
    # Pattern: DD-MM.mmN DDD-MM.mmE
    coord_pattern = r'(\d{1,3})-(\d{2}\.\d+)\s*([NS])\s+(\d{1,3})-(\d{2}\.\d+)\s*([EW])'
    
    for sec in sections:
        ring = []
        for match in re.finditer(coord_pattern, sec):
            lat_d, lat_m, lat_h, lon_d, lon_m, lon_h = match.groups()
            lat = float(lat_d) + float(lat_m)/60.0
            if lat_h.upper() == 'S': lat = -lat
            lon = float(lon_d) + float(lon_m)/60.0
            if lon_h.upper() == 'W': lon = -lon
            ring.append((round(lat, 6), round(lon, 6)))
        if ring:
            all_rings.append(ring)
    return all_rings

def parse_msi_cancel_time(text):
    """
    Extracts cancellation date from 'CANCEL THIS MSG DDHHMMZ MON YY'
    """
    m = re.search(r'CANCEL\s+THIS\s+MSG\s+(\d{2})(\d{4})Z\s+([A-Z]{3})\s+(\d{2})', text, re.I)
    if m:
        day, hhmm, mon, yr = m.groups()
        try:
            return datetime.datetime(2000 + int(yr), MONTHS_MAP.get(mon.upper(), 1), int(day), int(hhmm[:2]), int(hhmm[2:4]))
        except: pass
    return None

def parse_msi_active_times(text):
    """
    Finds all potential dates in the text and returns (min_dt, max_dt).
    Handles multiple 'TO' windows, 'THRU', and 'CANCEL' messages.
    """
    found_dts = []
    
    # 0. Creation date at start of message: 240853Z FEB 26
    m0 = re.match(r'^(\d{2})(\d{4})Z\s+([A-Z]{3})\s+(\d{2})', text.strip())
    if m0:
        day, hhmm, mon, yr = m0.groups()
        try:
            y = 2000 + int(yr)
            m = MONTHS_MAP.get(mon.upper(), 1)
            found_dts.append(datetime.datetime(y, m, int(day), int(hhmm[:2]), int(hhmm[2:4])))
        except: pass

    # 1. Standard windows: DDHHMMZ TO DDHHMMZ MON [YYYY]
    # We use finditer to catch ALL windows (important for multi-stage launches)
    for m1 in re.finditer(r'(\d{2})(\d{4})Z\s*(?:[A-Z]{3}\s*)?TO\s*(\d{2})(\d{4})Z\s+([A-Z]{3})(?:\s+(\d{2,4}))?', text, re.I):
        d1, t1, d2, t2, mon, yr = m1.groups()
        y_val = int(yr)+2000 if (yr and len(yr)==2) else (int(yr) if (yr and len(yr)==4) else datetime.datetime.utcnow().year)
        month = MONTHS_MAP.get(mon.upper())
        if month:
            try:
                h2, m2 = int(t2[:2]), int(t2[2:4])
                to_dt = datetime.datetime(y_val, month, int(d2), h2, m2)
                found_dts.append(to_dt)
                m1_val, y1 = month, y_val
                if int(d1) > int(d2): 
                    m1_val -= 1
                    if m1_val < 1: m1_val = 12; y1 -= 1
                from_dt = datetime.datetime(y1, m1_val, int(d1), int(t1[:2]), int(t1[2:4]))
                found_dts.append(from_dt)
            except: pass

    # 2. THRU format: DD THRU DD MON [YYYY]
    for m2 in re.finditer(r'(\d{1,2})\s+THRU\s+(\d{1,2})\s+([A-Z]{3})(?:\s+(\d{2,4}))?', text, re.I):
        d1, d2, mon, yr = m2.groups()
        y_val = int(yr)+2000 if (yr and len(yr)==2) else (int(yr) if (yr and len(yr)==4) else datetime.datetime.utcnow().year)
        month = MONTHS_MAP.get(mon.upper())
        if month:
            try:
                found_dts.append(datetime.datetime(y_val, month, int(d2), 23, 59))
                m1_val, y1 = month, y_val
                if int(d1) > int(d2): 
                    m1_val -= 1
                    if m1_val < 1: m1_val = 12; y1 -= 1
                found_dts.append(datetime.datetime(y1, m1_val, int(d1), 0, 0))
            except: pass

    # 2a. Cross-month THRU format: DD MON THRU DD MON [YYYY]
    for m2a in re.finditer(r'(\d{1,2})\s+([A-Z]{3})\s+THRU\s+(\d{1,2})\s+([A-Z]{3})(?:\s+(\d{2,4}))?', text, re.I):
        d1, mon1, d2, mon2, yr = m2a.groups()
        y_val = int(yr)+2000 if (yr and len(yr)==2) else (int(yr) if (yr and len(yr)==4) else datetime.datetime.utcnow().year)
        m1_val = MONTHS_MAP.get(mon1.upper())
        m2_val = MONTHS_MAP.get(mon2.upper())
        if m1_val and m2_val:
            try:
                found_dts.append(datetime.datetime(y_val, m2_val, int(d2), 23, 59))
                y1 = y_val - 1 if m1_val > m2_val else y_val
                found_dts.append(datetime.datetime(y1, m1_val, int(d1), 0, 0))
            except: pass

    # 2b. Time-Only DAILY format: HHMMZ TO HHMMZ DAILY DD THRU DD MON [YYYY]
    for m2b in re.finditer(r'(\d{4})Z\s+TO\s+(\d{4})Z\s+DAILY\s+(\d{1,2})\s+THRU\s+(\d{1,2})\s+([A-Z]{3})(?:\s+(\d{2,4}))?', text, re.I):
        t1, t2, d1, d2, mon, yr = m2b.groups()
        y_val = int(yr)+2000 if (yr and len(yr)==2) else (int(yr) if (yr and len(yr)==4) else datetime.datetime.utcnow().year)
        month = MONTHS_MAP.get(mon.upper())
        if month:
            try:
                found_dts.append(datetime.datetime(y_val, month, int(d2), int(t2[:2]), int(t2[2:4])))
                m1_val, y1 = month, y_val
                if int(d1) > int(d2): 
                    m1_val -= 1
                    if m1_val < 1: m1_val = 12; y1 -= 1
                found_dts.append(datetime.datetime(y1, m1_val, int(d1), int(t1[:2]), int(t1[2:4])))
            except: pass

    # 3. UNTIL format
    m3 = re.search(r'UNTIL\s+(\d{2})(\d{4})Z\s+([A-Z]{3})(?:\s+(\d{2,4}))?', text, re.I)
    if m3:
        d2, t2, mon, yr = m3.groups()
        y_val = int(yr)+2000 if (yr and len(yr)==2) else (int(yr) if (yr and len(yr)==4) else datetime.datetime.utcnow().year)
        month = MONTHS_MAP.get(mon.upper())
        if month:
            try:
                found_dts.append(datetime.datetime(y_val, month, int(d2), int(t2[:2]), int(t2[2:4])))
            except: pass

    # 4. CANCEL date: CANCEL THIS MSG 010001Z APR 26
    c_dt = parse_msi_cancel_time(text)
    if c_dt: found_dts.append(c_dt)

    if not found_dts: return None, None
    return min(found_dts), max(found_dts)

# --- HTML text extractor ---
class _TextExtractor(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self._parts = []
        self._skip = False

    def handle_starttag(self, tag, attrs):
        t = tag.lower()
        if t in ('script', 'style'):
            self._skip = True
        if t in ('tr', 'p', 'div', 'li', 'br'):
            self._parts.append('\n\n')
        elif t in ('td', 'th'):
            self._parts.append(' ')

    def handle_endtag(self, tag):
        if tag.lower() in ('script', 'style'):
            self._skip = False

    def handle_data(self, data):
        if not self._skip:
            self._parts.append(data)

    def get_text(self):
        return ''.join(self._parts)

# --- Fetching ---
def _format_nga_dtg(iso_str):
    """Format an ISO-8601 timestamp into NGA DTG style (e.g. '291615Z NOV 26')."""
    if not iso_str:
        return ''
    try:
        dt = datetime.datetime.fromisoformat(iso_str.replace('Z', '+00:00'))
        if dt.tzinfo is not None:
            dt = dt.astimezone(datetime.timezone.utc).replace(tzinfo=None)
        mon = MONTHS_REV_MAP.get(dt.month, '')
        if not mon:
            return ''
        return f"{dt.day:02d}{dt.hour:02d}{dt.minute:02d}Z {mon} {dt.year % 100:02d}"
    except Exception:
        return ''

def fetch_txt_url(url):
    """Fetch a plain-text Daily Memo URL and return warning records."""
    log_to_file(f"Fetching TXT: {url}")
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            resp = requests.get(url, headers=REQUEST_HEADERS, timeout=30, verify=False)
            if resp.status_code == 200:
                blocks = re.split(r'\n\s*\n', resp.text)
                res = []
                for block in blocks:
                    block = block.strip()
                    if len(block) > MIN_BLOCK_LENGTH:
                        res.append({
                            'msgID': '',
                            'msgText': block,
                            'category': 'Daily Memo',
                            'msgType': 'NavWarning'
                        })
                log_to_file(f"  Got {len(res)} blocks from TXT")
                return res
            else:
                log_to_file(f"  HTTP {resp.status_code}")
        except Exception as e:
            log_to_file(f"  Request error: {e}")
        if attempt < MAX_RETRIES:
            time.sleep(RETRY_BACKOFF ** attempt)
    return []

def fetch_html_url(url):
    """Fetch an HTML query-results URL, extract plain text, and return warning records."""
    log_to_file(f"Fetching HTML: {url}")
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            resp = requests.get(url, headers=REQUEST_HEADERS, timeout=30, verify=False)
            if resp.status_code == 200:
                extractor = _TextExtractor()
                extractor.feed(resp.text)
                text = extractor.get_text()
                blocks = re.split(r'\n\s*\n', text)
                res = []
                for block in blocks:
                    block = block.strip()
                    if len(block) > MIN_BLOCK_LENGTH:
                        res.append({
                            'msgID': '',
                            'msgText': block,
                            'category': '14',
                            'msgType': 'NavWarning'
                        })
                log_to_file(f"  Got {len(res)} blocks from HTML")
                return res
            else:
                log_to_file(f"  HTTP {resp.status_code}")
        except Exception as e:
            log_to_file(f"  Request error: {e}")
        if attempt < MAX_RETRIES:
            time.sleep(RETRY_BACKOFF ** attempt)
    return []

def fetch_sealagom_feed(area_label, url):
    """Fetch a SeaLagom JSON Feed 1.1 endpoint and return NGA-compatible warning records."""
    log_to_file(f"Fetching SeaLagom fallback ({area_label}): {url}")
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            resp = requests.get(url, headers=REQUEST_HEADERS, timeout=30)
            if resp.status_code == 200:
                data = resp.json()
                items = data.get('items', []) if isinstance(data, dict) else []
                res = []
                for item in items:
                    if not isinstance(item, dict):
                        continue
                    body = (item.get('content_text') or '').strip()
                    if not body and item.get('content_html'):
                        extractor = _TextExtractor()
                        extractor.feed(item.get('content_html', ''))
                        body = extractor.get_text().strip()
                    if not body:
                        body = (item.get('summary') or '').strip()
                    if len(body) <= MIN_BLOCK_LENGTH:
                        continue

                    title = re.sub(r'\s+', ' ', (item.get('title') or '').strip())
                    dtg = _format_nga_dtg(item.get('date_published', ''))

                    if WARNING_START_RE.match(body):
                        msg_text = body
                    else:
                        header_parts = [p for p in (dtg, f"{title}." if title else '') if p]
                        header = '  '.join(header_parts)
                        msg_text = f"{header}\n{body}" if header else body

                    msg_id = extract_warning_id(msg_text) or title or ''
                    res.append({
                        'msgID': msg_id,
                        'msgText': msg_text,
                        'category': 'SeaLagom',
                        'msgType': 'NavWarning',
                    })
                log_to_file(f"  Got {len(res)} items from SeaLagom ({area_label})")
                return res
            else:
                log_to_file(f"  HTTP {resp.status_code}")
        except Exception as e:
            log_to_file(f"  Request error: {e}")
        if attempt < MAX_RETRIES:
            time.sleep(RETRY_BACKOFF ** attempt)
    return []

def _parse_uscg_coords_multi(raw_text, geom_str=''):
    """Parse multi-area polygons from USCG NOTMAR text (DMS, DM, decimal) or PATH geometry."""
    def _clean_ring(ring):
        cleaned = []
        for pt in ring:
            if not cleaned or cleaned[-1] != pt:
                cleaned.append(pt)
        if len(cleaned) > 1 and cleaned[0] == cleaned[-1]:
            cleaned.pop()
        return cleaned

    def _cluster_matches(sec, matches_with_pts):
        """Group consecutive coordinate matches separated only by list connectors into polygon rings."""
        clusters = []
        current = []
        last_end = None
        for start, end, pt in matches_with_pts:
            if last_end is not None:
                gap = sec[last_end:start]
                # Break ring on long prose gaps, bullet points, or new sentences
                if len(gap) > 40 or '•' in gap or re.search(r'\.\s+[A-Z]', gap):
                    if len(current) >= 3:
                        clusters.append(_clean_ring(current))
                    current = []
            current.append(pt)
            last_end = end
        if len(current) >= 3:
            clusters.append(_clean_ring(current))
        return clusters

    def _parse_section(sec):
        # 1. DMS first: 25-56-00N 097-09-00W or 37-53-11.400N/075-23-21.480W
        dms_matches = []
        for m in re.finditer(
            r'(?<![\d-])(\d{1,2})-(\d{2})-(\d{2}(?:\.\d+)?)\s*([NS])[\s,/;]+(\d{1,3})-(\d{2})-(\d{2}(?:\.\d+)?)\s*([EW])',
            sec,
            re.I,
        ):
            ld, lm, ls, lh, od, om, os_, oh = m.groups()
            lat = float(ld) + float(lm) / 60.0 + float(ls) / 3600.0
            if lh.upper() == 'S':
                lat = -lat
            lon = float(od) + float(om) / 60.0 + float(os_) / 3600.0
            if oh.upper() == 'W':
                lon = -lon
            if -90 <= lat <= 90 and -180 <= lon <= 180:
                dms_matches.append((m.start(), m.end(), (round(lat, 6), round(lon, 6))))
        dms_rings = _cluster_matches(sec, dms_matches)
        if dms_rings:
            return dms_rings

        # 2. DM second: 09-09N 153-46E or 09-09.50N 153-46.20E
        dm_matches = []
        for m in re.finditer(
            r'(?<![\d-])(\d{1,2})-(\d{2}(?:\.\d+)?)\s*([NS])[\s,/;]+(\d{1,3})-(\d{2}(?:\.\d+)?)\s*([EW])',
            sec,
            re.I,
        ):
            ld, lm, lh, od, om, oh = m.groups()
            lat = float(ld) + float(lm) / 60.0
            if lh.upper() == 'S':
                lat = -lat
            lon = float(od) + float(om) / 60.0
            if oh.upper() == 'W':
                lon = -lon
            if -90 <= lat <= 90 and -180 <= lon <= 180:
                dm_matches.append((m.start(), m.end(), (round(lat, 6), round(lon, 6))))
        dm_rings = _cluster_matches(sec, dm_matches)
        if dm_rings:
            return dm_rings

        # 3. Decimal degrees third (guarded against matching substrings of DM/DMS):
        #    32.08333333N, -119.13333333W or 36.23333333N, -123.5833333
        dec_matches = []
        for m in re.finditer(
            r'(?<![\d-])(-?\d{1,2}(?:\.\d+)?)\s*([NS])[\s,;]+(-?\d{1,3}(?:\.\d+)?)\s*([EW])?(?![\d-])',
            sec,
            re.I,
        ):
            lat_v, lat_h, lon_v, lon_h = m.groups()
            lat = abs(float(lat_v))
            if lat_h.upper() == 'S':
                lat = -lat
            lon_num = float(lon_v)
            if lon_h:
                lon = abs(lon_num)
                if lon_h.upper() == 'W':
                    lon = -lon
            else:
                lon = lon_num
            if -90 <= lat <= 90 and -180 <= lon <= 180:
                dec_matches.append((m.start(), m.end(), (round(lat, 6), round(lon, 6))))
        return _cluster_matches(sec, dec_matches)

    rings = []
    if raw_text:
        sections = re.split(r'(?=\b(?:[A-Z]\.\s+)?(?:High\s+Risk\s+|Reentry\s+)?Hazard\s+Area\b)', raw_text, flags=re.I)
        for sec in sections:
            rings.extend(_parse_section(sec))

    if not rings and geom_str:
        # Fallback: PATH|M=N344000W1203800|L=N343600W1203900|...|Z
        path_pts = []
        for m in re.finditer(
            r'([NS])(\d{2})(\d{2})(\d{2})([EW])(\d{3})(\d{2})(\d{2})',
            geom_str,
        ):
            lh, ld, lm, ls, oh, od, om, os_ = m.groups()
            lat = float(ld) + float(lm) / 60.0 + float(ls) / 3600.0
            if lh == 'S':
                lat = -lat
            lon = float(od) + float(om) / 60.0 + float(os_) / 3600.0
            if oh == 'W':
                lon = -lon
            path_pts.append((round(lat, 6), round(lon, 6)))
        cleaned = _clean_ring(path_pts)
        if len(cleaned) >= 3:
            rings.append(cleaned)
    return rings

def _parse_uscg_times(raw_text, time_str=''):
    """Extract (from_dt, to_dt) UTC from USCG NOTMAR raw text or TIME metadata."""
    found = []
    if raw_text:
        # Explicit launch windows: 022030Z DEC TO 022353Z DEC 2026
        for m in re.finditer(
            r'(\d{2})(\d{4})Z\s+([A-Z]{3})\s+TO\s+(\d{2})(\d{4})Z\s+([A-Z]{3})\s+(\d{4})',
            raw_text,
            re.I,
        ):
            d1, t1, mon1, d2, t2, mon2, yr = m.groups()
            m1, m2, y2 = MONTHS_MAP.get(mon1.upper()), MONTHS_MAP.get(mon2.upper()), int(yr)
            if m1 and m2:
                try:
                    y1 = y2 - 1 if m1 > m2 else y2
                    found.append(datetime.datetime(y1, m1, int(d1), int(t1[:2]), int(t1[2:4])))
                    found.append(datetime.datetime(y2, m2, int(d2), int(t2[:2]), int(t2[2:4])))
                except Exception:
                    pass

        # Full month names: December 16, 2026 to December 17, 2026
        full_months = {
            'JANUARY': 1, 'FEBRUARY': 2, 'MARCH': 3, 'APRIL': 4, 'MAY': 5, 'JUNE': 6,
            'JULY': 7, 'AUGUST': 8, 'SEPTEMBER': 9, 'OCTOBER': 10, 'NOVEMBER': 11, 'DECEMBER': 12,
        }
        if not found:
            m_full = re.search(
                r'([A-Z]+)\s+(\d{1,2}),?\s+(\d{4})\s+to\s+([A-Z]+)\s+(\d{1,2}),?\s+(\d{4})',
                raw_text,
                re.I,
            )
            if m_full:
                mon1, d1, y1, mon2, d2, y2 = m_full.groups()
                m1, m2 = full_months.get(mon1.upper()), full_months.get(mon2.upper())
                if m1 and m2:
                    try:
                        found.append(datetime.datetime(int(y1), m1, int(d1), 0, 0))
                        found.append(datetime.datetime(int(y2), m2, int(d2), 23, 59))
                    except Exception:
                        pass

    if not found and time_str:
        # Format: 08 DEC 00:00 2026 UNTIL 11 DEC 23:59 2026
        m_t = re.search(
            r'(\d{1,2})\s+([A-Z]{3})\s+(\d{2}):(\d{2})\s+(\d{4})\s+UNTIL\s+(\d{1,2})\s+([A-Z]{3})\s+(\d{2}):(\d{2})\s+(\d{4})',
            time_str,
            re.I,
        )
        if m_t:
            d1, mon1, h1, mi1, y1, d2, mon2, h2, mi2, y2 = m_t.groups()
            m1, m2 = MONTHS_MAP.get(mon1.upper()), MONTHS_MAP.get(mon2.upper())
            if m1 and m2:
                try:
                    found.append(datetime.datetime(int(y1), m1, int(d1), int(h1), int(mi1)))
                    found.append(datetime.datetime(int(y2), m2, int(d2), int(h2), int(mi2)))
                except Exception:
                    pass

    if not found:
        return None, None
    return min(found), max(found)

def fetch_uscg_notmar_supplement():
    """Fetch active USCG space-launch / reentry NOTMAR polygons from the global supplement."""
    log_to_file(f"Fetching USCG NOTMAR supplement: {USCG_NOTMAR_SUPPLEMENT_URL}")
    try:
        resp = requests.get(USCG_NOTMAR_SUPPLEMENT_URL, headers=REQUEST_HEADERS, timeout=30)
        if resp.status_code != 200:
            log_to_file(f"  USCG supplement HTTP {resp.status_code}")
            return []
        data = resp.json()
    except Exception as e:
        log_to_file(f"  USCG supplement error: {e}")
        return []

    uscg = data.get('USCG_NOTMAR_DATA') if isinstance(data, dict) else None
    if not isinstance(uscg, dict):
        return []

    codes = uscg.get('CODE') or []
    raws = uscg.get('RAWMESSAGE') or []
    times = uscg.get('TIME') or []
    geoms = uscg.get('GEOMETRY') or []
    now_utc = datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None)
    res = []

    for idx, code in enumerate(codes):
        raw = str(raws[idx] if idx < len(raws) else '').strip()
        time_str = str(times[idx] if idx < len(times) else '').strip()
        geom_str = str(geoms[idx] if idx < len(geoms) else '').strip()
        if not raw:
            continue
        upper = raw.upper()
        has_space_kw = any(k in upper for k in (
            'SPACE', 'ROCKET', 'STARSHIP', 'SPACEX', 'SPACE X', 'DEBRIS',
            'REENTRY', 'RE-ENTRY', 'STRATOLAUNCH', 'NROL', 'ONEWEB', 'BLUE ORIGIN',
        ))
        if not has_space_kw:
            continue
        # Exclude pure unmanned-aircraft (UAS) range notices lacking space terms
        if ('UAS ' in upper or 'UNMANNED AIRCRAFT' in upper) and not any(
            k in upper for k in ('SPACE', 'ROCKET', 'STARSHIP', 'SPACEX', 'SPACE X', 'DEBRIS', 'REENTRY', 'RE-ENTRY')
        ):
            continue

        from_dt, to_dt = _parse_uscg_times(raw, time_str)
        if from_dt and to_dt:
            if (to_dt - from_dt).days > USCG_MAX_VALIDITY_DAYS:
                continue
            if to_dt < now_utc - datetime.timedelta(hours=12):
                continue

        rings = _parse_uscg_coords_multi(raw, geom_str)
        if not rings:
            continue

        code_clean = re.sub(r'\s+', ' ', str(code).strip())
        msg_id = code_clean if code_clean.upper().startswith('USCG') else f"USCG {code_clean}"
        res.append({
            'msgID': msg_id,
            'msgText': raw,
            'category': 'USCG NOTMAR',
            'msgType': 'NavWarning',
            'coords': rings,
            'from_utc': from_dt.isoformat() + 'Z' if from_dt else '',
            'to_utc': to_dt.isoformat() + 'Z' if to_dt else '',
        })
    log_to_file(f"  Got {len(res)} active USCG space NOTMARs")
    return res

def collect_msi_sources():
    all_smaps = []
    for url in TXT_URLS:
        res = fetch_txt_url(url)
        all_smaps.extend(res)
        time.sleep(INTER_REQUEST_DELAY)
    for url in HTML_URLS:
        res = fetch_html_url(url)
        all_smaps.extend(res)
        time.sleep(INTER_REQUEST_DELAY)
    if not all_smaps:
        log_to_file("Primary NGA MSI sources returned 0 records; falling back to SeaLagom feeds.")
        for area_label, url in SEALAGOM_FEED_URLS:
            res = fetch_sealagom_feed(area_label, url)
            all_smaps.extend(res)
            time.sleep(1)
    all_smaps.extend(fetch_uscg_notmar_supplement())
    return all_smaps

def write_raw_csv(all_smaps, path='msi_raw.csv'):
    with open(path, 'w', newline='', encoding='utf-8') as f:
        writer = csv.writer(f)
        writer.writerow(RAW_CSV_HEADERS)
        for s in all_smaps:
            writer.writerow([
                s.get('msgID', ''),
                s.get('category', ''),
                s.get('from_utc', ''),
                s.get('to_utc', ''),
                s.get('msgText', ''),
            ])

def process_msi_data(all_smaps):
    rows = []
    seen = set()
    for s in all_smaps:
        msg_text = s.get('msgText', '')
        if not msg_text: continue

        parts = [msg_text.strip()] if s.get('coords') else split_msi_messages(msg_text)
        for msg_part in parts:
            msg_id = s.get('msgID', '') or extract_warning_id(msg_part) or stable_msg_hash(msg_part)
            if msg_id in seen:
                continue
            seen.add(msg_id)

            # Aerospace Filter: category-14 records are pre-filtered as aerospace by NGA;
            # for all others, require at least one aerospace keyword in the text.
            is_aerospace = (s.get('category') in ('14', 'USCG NOTMAR')) or any(k in msg_part.upper() for k in AEROSPACE_KEYWORDS)
            if not is_aerospace:
                continue

            multi_coords = s.get('coords') or parse_msi_coords_multi(msg_part)
            if not multi_coords:
                continue

            # Calculate center for backwards compatibility and single-point representation
            all_flattened = []
            for area in multi_coords: all_flattened.extend(area)
            clat = sum(c[0] for c in all_flattened)/len(all_flattened)
            sin_lon = sum(math.sin(math.radians(c[1])) for c in all_flattened)
            cos_lon = sum(math.cos(math.radians(c[1])) for c in all_flattened)
            if abs(sin_lon) > 1e-9 or abs(cos_lon) > 1e-9:
                clon = math.degrees(math.atan2(sin_lon, cos_lon))
            else:
                clon = sum(c[1] for c in all_flattened)/len(all_flattened)

            if s.get('from_utc') or s.get('to_utc'):
                from_utc = s.get('from_utc', '')
                to_utc = s.get('to_utc', '')
            else:
                from_dt, to_dt = parse_msi_active_times(msg_part)
                from_utc = from_dt.isoformat() + "Z" if from_dt else ""
                to_utc = to_dt.isoformat() + "Z" if to_dt else ""
            clean_text = msg_part.replace('\n', '  ').replace('\r', '').replace('"', "'")

            rows.append({
                'notam_id': msg_id,
                'raw': clean_text,
                'coords': multi_coords, # Now list of lists
                'lat': clat,
                'lon': clon,
                'source': 'MSI',
                'category': s.get('category', 'MARITIME'),
                'from_utc': from_utc,
                'to_utc': to_utc
            })
    return rows

def fetch_msi():
    all_smaps = collect_msi_sources()
    return process_msi_data(all_smaps)

def csv_to_kml(csv_path, kml_path):
    rows = []
    if os.path.exists(csv_path):
        with open(csv_path, 'r', encoding='utf-8') as f:
            rows = list(csv.DictReader(f))
    kml = ET.Element('kml', xmlns='http://www.opengis.net/kml/2.2')
    doc = ET.SubElement(kml, 'Document')
    ET.SubElement(doc, 'name').text = 'Maritime Warnings'
    for pm_row in rows:
        lat, lon = pm_row.get('lat', ''), pm_row.get('lon', '')
        if not lat or not lon: continue
        pm = ET.SubElement(doc, 'Placemark')
        ET.SubElement(pm, 'name').text = pm_row.get('notam_id', 'MSI')
        ET.SubElement(pm, 'description').text = pm_row.get('raw', '')[:500]
        
        poly = pm_row.get('polygon', '')
        if poly and poly.startswith('['):
            try:
                coords_list = json.loads(poly)
                if coords_list and isinstance(coords_list[0], list):
                    if len(coords_list) > 1:
                        mg = ET.SubElement(pm, 'MultiGeometry')
                        for ring in coords_list:
                            if not ring: continue
                            geom = ET.SubElement(mg, 'Polygon')
                            bi = ET.SubElement(geom, 'outerBoundaryIs')
                            lr = ET.SubElement(bi, 'LinearRing')
                            cs = [f"{pt[1]},{pt[0]},0" for pt in ring]
                            if cs[0] != cs[-1]: cs.append(cs[0])
                            ET.SubElement(lr, 'coordinates').text = " ".join(cs)
                    else:
                        multi = ET.SubElement(pm, 'Polygon')
                        bi = ET.SubElement(multi, 'outerBoundaryIs')
                        lr = ET.SubElement(bi, 'LinearRing')
                        cs = [f"{pt[1]},{pt[0]},0" for pt in coords_list[0]]
                        if cs[0] != cs[-1]: cs.append(cs[0])
                        ET.SubElement(lr, 'coordinates').text = " ".join(cs)
                else: raise ValueError()
            except:
                point = ET.SubElement(pm, 'Point')
                ET.SubElement(point, 'coordinates').text = f"{lon},{lat},0"
        else:
            point = ET.SubElement(pm, 'Point')
            ET.SubElement(point, 'coordinates').text = f"{lon},{lat},0"
    tree = ET.ElementTree(kml)
    ET.indent(tree, space='  ')
    tree.write(kml_path, xml_declaration=True, encoding='UTF-8')

def archive_weekly(csv_path, history_subdir='msi'):
    history_dir = os.path.join('history', history_subdir)
    os.makedirs(history_dir, exist_ok=True)
    today = datetime.date.today()
    iso_year, iso_week, _ = today.isocalendar()
    week_tag = f"{iso_year}-W{iso_week:02d}"
    weekly_csv = os.path.join(history_dir, f"{week_tag}.csv")
    new_rows = []
    if os.path.exists(csv_path):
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
    for r in existing_rows:
        if not _is_in_time_window(r.get('from_utc', ''), r.get('to_utc', '')):
            continue
        nid = r.get('notam_id', '')
        if nid and nid not in seen:
            seen.add(nid)
            merged.append(r)
    with open(weekly_csv, 'w', newline='', encoding='utf-8') as f:
        writer = csv.DictWriter(f, fieldnames=headers)
        writer.writeheader()
        writer.writerows(merged)
    csv_to_kml(weekly_csv, weekly_csv.replace('.csv', '.kml'))

def _csv_has_data_rows(csv_path):
    if not os.path.exists(csv_path):
        return False
    try:
        with open(csv_path, 'r', encoding='utf-8') as f:
            reader = csv.reader(f)
            next(reader, None)  # header
            return next(reader, None) is not None
    except Exception:
        return False

def main():
    all_smaps = collect_msi_sources()
    if not all_smaps and _csv_has_data_rows('msi.csv'):
        log_to_file("All MSI sources returned 0 records; preserving existing msi.csv and msi.kml.")
        return
    write_raw_csv(all_smaps, 'msi_raw.csv')
    msi_rows = process_msi_data(all_smaps)
    with open('msi.csv', 'w', newline='', encoding='utf-8') as f:
        writer = csv.writer(f)
        writer.writerow(CSV_HEADERS)
        for r in msi_rows:
            # r['coords'] is now a list of lists [[(lat,lon),...], [...]]
            poly_json = json.dumps(r['coords'])
            writer.writerow(['Maritime', '', r['notam_id'], 'MSI', r.get('from_utc', ''), r.get('to_utc', ''), round(r['lat'], 6), round(r['lon'], 6), '', '', r['raw'], poly_json])
    csv_to_kml('msi.csv', 'msi.kml')
    archive_weekly('msi.csv', 'msi')

if __name__ == '__main__':
    try: main()
    except Exception as e:
        log_to_file(f"CRITICAL ERROR: {e}")
        import traceback
        log_to_file(traceback.format_exc())
