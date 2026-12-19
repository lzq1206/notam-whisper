const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const html = fs.readFileSync(__dirname + '/index.html', 'utf8');
const context = { dataRows: [] };
const functions = ['isMsiOrMaritime', 'launchProviderName', 'historicalNotamMapIdentity',
  'launchAssociationCandidateRows', 'warningRowsMatch', 'relatedLaunchesForWarningRows',
  'parseCoordinate', 'parseNotamPolygons', 'extractRowCoordinatesList'];
const source = functions.map(name => {
  const start = html.indexOf('    function ' + name + '(');
  assert.ok(start >= 0, name);
  return html.slice(start, html.indexOf('\n    }', start) + 6);
});
source.push(html.slice(html.indexOf('    function launchDistanceKm('),
  html.indexOf('    function historicalNotamArchiveWeeksForLaunch(')));
vm.runInNewContext(source.join('\n'), context);

// Keep fixtures independent of the constantly refreshed feeds.
const G0423 = {
  "notam_id": "G0423/26",
  "fir": "SOOO",
  "qcode": "QWMLW",
  "from_utc": "2026-12-23T08:44:00Z",
  "to_utc": "2027-01-02T10:14:00Z",
  "lat": "7.841667",
  "lon": "-49.641666",
  "polygon": "[[8.133333,-49.333333],[8.1,-49.3],[7.55,-49.95],[7.583333,-49.983333]]",
  "raw": "G0423/26 NOTAMN  Q) SOOO/QWMLW/IV/BO /W /000/999/0751N04939W027  A) SOOO B) 2612230844 C) 2701021014  D) 0844-1014  E) ELEMENTS FALLOUT AS PART OF ROCKET VEGA(VV31) LAUNCH  :  LATERAL LIMITS (ZA/VV31) :  080800N 0492000W  080600N 0491800W  073300N 0495700W  073500N 0495900W  F) SFC G) UNL    CREATED: 12 DEC 2026 14:37  SOURCE: EUECYIYN"
};
const G0447 = {
  "notam_id": "G0447/26",
  "fir": "SOOO",
  "qcode": "QWMLW",
  "from_utc": "2026-12-19T23:36:00Z",
  "to_utc": "2026-12-27T01:06:00Z",
  "lat": "9.816667",
  "lon": "-51.391667",
  "polygon": "[[10.583333,-51.383333],[10.483333,-51.016667],[9.05,-51.4],[9.15,-51.766667]]",
  "raw": "G0447/26 NOTAMN  Q) SOOO/QWMLW/IV/BO /W /000/999/0949N05124W047  A) SOOO B) 2612192336 C) 2612270106  D) 2336-0106  E) RISK OF ELEMENTS FALLOUT DURING LAUNCH OF ROCKET ARIANE6 (VA266) :  LATERAL LIMITS (ZB/VA272) :  103500N 0512300W  102900N 0510100W  090300N 0512400W  090900N 0514600W  103500N 0512300W.  F) SFC G) UNL    CREATED: 18 DEC 2026 14:10  SOURCE: EUECYIYN"
};
const ariane = { mission: 'Ariane 62 | Metop-SG B1', lat: 5.256319, lon: -52.786838,
  ts: Date.parse('2026-12-20T00:36:00Z') };
const vega = { mission: 'Vega-C | IRIDE 1', lat: 5.236, lon: -52.775,
  ts: Date.parse('2026-12-23T09:44:25Z') };
const rows = [G0447, G0423];
for (const [row, launch, other] of [[G0447, ariane, vega], [G0423, vega, ariane]]) {
  const matches = (ts, overrides = {}) => context.relatedWarningRowsForLaunch(
    { ...launch, ts, ...overrides }, [row]).length === 1;
  assert.ok(matches(launch.ts), row.notam_id);
  const reverse = context.relatedLaunchesForWarningRows([row], rows, [ariane, vega]);
  assert.equal(reverse.length, 1);
  assert.equal(reverse[0], launch);
  assert.ok(!matches(launch.ts, { mission: other.mission }));
  assert.ok(!matches(launch.ts, { lat: 28, lon: -80 }));
  for (const [edge, sign] of [[row.from_utc, -1], [row.to_utc, 1]]) {
    const limit = Date.parse(edge) + sign * 30 * 60000;
    assert.ok(matches(limit), edge);
    assert.ok(!matches(limit + sign * 1000));
    const interior = limit - sign * 86400000;
    assert.ok(matches(interior));
    assert.ok(!matches(interior + sign * 1000));
  }
}
