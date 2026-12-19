#!/usr/bin/env node
const fs = require('fs');
const path = require('path');

const root = __dirname;
const html = fs.readFileSync(path.join(root, 'index.html'), 'utf8');

function extractFunctionBlock(src, signature) {
  const start = src.indexOf(signature);
  if (start === -1) return null;
  const braceStart = src.indexOf('{', start);
  if (braceStart === -1) return null;
  let depth = 0;
  for (let i = braceStart; i < src.length; i += 1) {
    if (src[i] === '{') depth += 1;
    if (src[i] === '}') {
      depth -= 1;
      if (depth === 0) return src.slice(start, i + 1);
    }
  }
  return null;
}

const signatures = [
  'function parseCoordinate(',
  'function parseNotamPolygons(',
  'function extractRowCoordinatesList(',
  'function launchDistanceKm(',
  'function launchProviderName(',
  'function isChineseLaunch(',
  'function isChinaAerospaceDebrisNotice(',
  'function warningChinaDebrisWindowMatchesLaunch(',
  'function warningTimeMatchesLaunch(',
  'function launchWarningIsNearPad(',
  'function warningWindowMatchesLaunchSchedule(',
  'function warningNearLaunchPadMatches(',
  'function warningScheduleTimeRanges(',
  'function warningScheduleAllowsLaunch(',
  'function warningRectanglePointsToLaunch(',
  'function warningRectangleGeometryPointsToLaunch(',
  'function launchCorridorPairMatches(',
  'function warningRegionCenters(',
  'function warningExplicitLaunchFamilyName(',
  'function warningExplicitLaunchFamilyMatches(',
  'function warningLaunchAssociationClass(',
  'function warningCorridorPairHasCompatibleEvidence(',
  'function warningUnclassifiedQrdcaPairHasLaunchEvidence(',
  'function warningMultiRegionCorridorMatches(',
  'function launchWarningDirectionTargets(',
  'function relatedWarningRowsForLaunch(',
];
const blocks = signatures.map(signature => {
  const block = extractFunctionBlock(html, signature);
  if (!block) throw new Error(`${signature} not found`);
  return block;
});
const launchWarningConstant = html.match(/const LOCAL_LAUNCH_WARNING_DISTANCE_KM\s*=\s*120;/)?.[0];
if (!launchWarningConstant) throw new Error('LOCAL_LAUNCH_WARNING_DISTANCE_KM constant not found');

global.isMsiOrMaritime = row => row && (row.country === 'Maritime' || row.source === 'MSI' || row.type === 'MSI');
global.eval([launchWarningConstant, ...blocks].join('\n'));

const b5826 = {
  country: 'PHILIPPINES',
  notam_id: 'B5826/26',
  qcode: 'QWMLW',
  from_utc: '2026-11-05T21:10:00Z',
  to_utc: '2026-11-05T21:39:00Z',
  lat: '9.108334',
  lon: '119.275',
  polygon: JSON.stringify([
    [9.266667, 118.95], [9.466667, 119.216667],
    [8.95, 119.6], [8.75, 119.333333],
  ]),
  raw: 'B5826/26 NOTAMN Q) RPHI/QWMLW/IV/BO/W/000/999/0907N11917E023 A) RPHI B) 2611052110 C) 2611052139 E) SPECIAL OPS (AEROSPACE FLT ACT) WILL BE CONDUCTED BY CHINA. EST FALL AREA OF UNBURNED DEBRIS WI: 091600N 1185700E - 092800N 1191300E - 085700N 1193600E - 084500N 1192000E - 091600N 1185700E.',
};
const longMarch12 = {
  mission: 'Long March 12 | SatNet LEO Group TBD?',
  vehicle: 'Long March 12',
  providerName: 'China Aerospace Science and Technology Corporation',
  ts: Date.parse('2026-11-05T21:15:00Z'),
  windowStartTs: Date.parse('2026-11-05T21:10:00Z'),
  windowEndTs: Date.parse('2026-11-05T21:39:00Z'),
  lat: 19.59755,
  lon: 110.936481,
};

if (!warningRectanglePointsToLaunch(b5826, longMarch12)) {
  throw new Error('B5826/26 should pass the Chinese aerospace fall-area geometry gate');
}
const related = relatedWarningRowsForLaunch(longMarch12, [b5826]);
if (related.length !== 1 || related[0] !== b5826) {
  throw new Error(`B5826/26 should be associated once at row level, got ${related.length}`);
}
const directionTargets = launchWarningDirectionTargets(b5826, longMarch12);
if (directionTargets.length !== 1 || directionTargets[0] !== b5826) {
  throw new Error('B5826/26 should be eligible as one validated downrange direction target');
}

const wrongProvider = { ...longMarch12, providerName: 'SpaceX' };
if (warningRectanglePointsToLaunch(b5826, wrongProvider)) {
  throw new Error('B5826/26 must not match a non-Chinese launch provider');
}
const wrongVehicle = { ...longMarch12, vehicle: 'Falcon 9 Block 5' };
if (warningRectanglePointsToLaunch(b5826, wrongVehicle)) {
  throw new Error('B5826/26 must not match a non-Chinese launch vehicle');
}
const chineseCommercial = { ...longMarch12, mission: 'Zhuque-3 | Test', vehicle: 'Zhuque-3', providerName: 'LandSpace' };
if (!warningRectanglePointsToLaunch(b5826, chineseCommercial)) {
  throw new Error('B5826/26 should generalize to other verified Chinese launch vehicles/providers');
}
const maritime = { ...b5826, country: 'Maritime', source: 'MSI' };
if (warningRectanglePointsToLaunch(maritime, longMarch12) || relatedWarningRowsForLaunch(longMarch12, [maritime]).length) {
  throw new Error('Maritime/MSI data must remain outside the aviation fall-area matcher');
}

const a5624 = {
  country: 'CHINA',
  notam_id: 'A5624/26',
  qcode: 'QRDCA',
  from_utc: '2026-11-05T15:52:00Z',
  to_utc: '2026-11-05T16:16:00Z',
  lat: '18.379167',
  lon: '111.575',
  polygon: JSON.stringify([
    [18.45, 111.033333], [18.883333, 111.65],
    [18.316667, 112.133333], [17.866667, 111.483333],
  ]),
  raw: 'A5624/26 NOTAMN Q)ZJSA/QRDCA/IV/BO/W/000/999/1822N11134E032 A)ZJSA B)2611051552 C)2611051616 E) A TEMPORARY DANGER AREA ESTABLISHED BOUNDED BY: N182700E1110200-N185300E1113900-N181900E1120800-N175200E1112900, BACK TO START.',
};
const longMarch2c = {
  mission: 'Long March 2C | Unknown Payload',
  vehicle: 'Long March 2C',
  providerName: 'China Aerospace Science and Technology Corporation',
  ts: Date.parse('2026-11-05T16:00:00Z'),
  windowStartTs: Date.parse('2026-11-05T15:52:00Z'),
  windowEndTs: Date.parse('2026-11-05T16:16:00Z'),
  lat: 28.247059,
  lon: 102.029008,
};
if (!warningRectanglePointsToLaunch(a5624, longMarch2c)) {
  throw new Error('A5624/26 should pass the maneuver-aware Long March 2C rectangle gate');
}
const a5624Related = relatedWarningRowsForLaunch(longMarch2c, [a5624]);
if (a5624Related.length !== 1 || a5624Related[0] !== a5624) {
  throw new Error(`A5624/26 should be associated once at row level, got ${a5624Related.length}`);
}
const a5624Targets = launchWarningDirectionTargets(a5624, longMarch2c);
if (a5624Targets.length !== 1 || a5624Targets[0] !== a5624) {
  throw new Error('A5624/26 should remain direction-eligible after maneuver-aware matching');
}
if (relatedWarningRowsForLaunch(longMarch12, [a5624]).length !== 0) {
  throw new Error('A5624/26 must not cross-match the Long March 12 launch');
}
if (relatedWarningRowsForLaunch(longMarch2c, [b5826]).length !== 0) {
  throw new Error('B5826/26 must not cross-match the 16:00Z Long March 2C launch');
}

const a6234 = {
  country: 'CHINA',
  notam_id: 'A6234/26',
  qcode: 'QRDCA',
  from_utc: '2026-12-02T11:48:00Z',
  to_utc: '2026-12-02T12:33:00Z',
  lat: '36.345833',
  lon: '122.254167',
  polygon: JSON.stringify([
    [36.366667, 121.566667], [36.733333, 121.733333],
    [36.3, 122.95], [35.983333, 122.766667],
  ]),
  raw: 'A6234/26 NOTAMN  Q)ZSHA/QRDCA/IV/BO/W/000/999/3621N12215E034  A)ZSHA B)2612021148 C)2612021233   E) A TEMPORARY DANGER AREA ESTABLISHED BOUNDED BY:  N362200E1213400-N364400E1214400-N361800E1225700-N355900E1224600,   BACK TO START.VERTICAL LIMITS:SFC-UNL.  AIRCRAFT ARE FORBIDDEN TO FLY INTO THE AREA.  F)SFC G)UNL    CREATED: 27 NOV 2026 05:28  SOURCE: ZBBBYNYX',
};
const kuaizhou11 = {
  mission: 'Kuaizhou 11 | Unknown Payload',
  vehicle: 'Kuaizhou 11',
  providerName: 'ExPace',
  ts: Date.parse('2026-12-02T11:55:00Z'),
  windowStartTs: Date.parse('2026-12-02T11:48:00Z'),
  windowEndTs: Date.parse('2026-12-02T12:33:00Z'),
  lat: 40.969117,
  lon: 100.343333,
};
if (!warningRectanglePointsToLaunch(a6234, kuaizhou11)) {
  throw new Error('A6234/26 should pass the spherical QRDCA great-circle gate for Kuaizhou 11');
}
if (relatedWarningRowsForLaunch(kuaizhou11, [a6234]).length !== 1) {
  throw new Error('A6234/26 should associate with Kuaizhou 11');
}
if (!launchCorridorPairMatches(kuaizhou11, { lat: 39.55, lon: 111.7 }, { lat: 36.345833, lon: 122.254167 })) {
  throw new Error('Spherical east-west corridor should align with Jiuquan');
}
if (!launchCorridorPairMatches({ lat: -39.261, lon: 177.865 }, { lat: -41.5, lon: -179.5 }, { lat: -44.5, lon: -175.0 })) {
  throw new Error('Spherical anti-meridian corridor should align with Mahia');
}
if (launchCorridorPairMatches(kuaizhou11, { lat: 40.5, lon: 90.0 }, { lat: 40.5, lon: 110.0 })) {
  throw new Error('Opposite-direction corridor pair must not match');
}

const a6105 = {
  country: 'CHINA',
  notam_id: 'A6105/26',
  qcode: 'QRDCA',
  from_utc: '2026-11-29T03:46:00Z',
  to_utc: '2026-11-29T04:15:00Z',
  lat: '28.220833',
  lon: '108.675',
  polygon: JSON.stringify([
    [28.45, 108.566667], [28.4, 108.883333],
    [27.983333, 108.783333], [28.05, 108.466667],
  ]),
  raw: 'A6105/26 NOTAMN  Q)ZPKM/QRDCA/IV/BO/W/000/999/2813N10840E016  A)ZPKM B)2611290346 C)2611290415   E) A TEMPORARY DANGER AREA ESTABLISHED BOUNDED BY:  N282700E1083400-N282400E1085300-N275900E1084700-N280300E1082800,   BACK TO START.VERTICAL LIMITS:SFC-UNL.  AIRCRAFT ARE FORBIDDEN TO FLY INTO THE AREA.  F)SFC G)UNL    CREATED: 20 NOV 2026 11:28  SOURCE: ZBBBYNYX',
};
const a6106 = {
  country: 'CHINA',
  notam_id: 'A6106/26',
  qcode: 'QRDCA',
  from_utc: '2026-11-29T03:47:00Z',
  to_utc: '2026-11-29T04:19:00Z',
  lat: '27.570833',
  lon: '108.525',
  polygon: JSON.stringify([
    [27.933333, 108.416667], [27.85, 108.783333],
    [27.216667, 108.633333], [27.283333, 108.266667],
  ]),
  raw: 'A6106/26 NOTAMN  Q)ZPKM/QRDCA/IV/BO/W/000/999/2734N10831E022  A)ZPKM B)2611290347 C)2611290419   E) A TEMPORARY DANGER AREA ESTABLISHED BOUNDED BY:  N275600E1082500-N275100E1084700-N271300E1083800-N271700E1081600  BACK TO START.VERTICAL LIMITS:SFC-UNL.  AIRCRAFT ARE FORBIDDEN TO FLY INTO THE AREA.  F)SFC G)UNL    CREATED: 20 NOV 2026 11:29  SOURCE: ZBBBYNYX',
};
const longMarch6c = {
  mission: 'Long March 6C | Unknown Payload',
  vehicle: 'Long March 6C',
  providerName: 'China Aerospace Science and Technology Corporation',
  ts: Date.parse('2026-11-29T03:50:00Z'),
  windowStartTs: Date.parse('2026-11-29T03:46:00Z'),
  windowEndTs: Date.parse('2026-11-29T04:15:00Z'),
  lat: 38.8583,
  lon: 111.5802,
};
if (!warningRectanglePointsToLaunch(a6106, longMarch6c)) {
  throw new Error('A6106/26 should pass single-rectangle matching for Long March 6C despite 4-minute downstream end lag');
}
if (!launchCorridorPairMatches(longMarch6c, a6105, a6106)) {
  throw new Error('Adjacent corridor pair A6105/26 + A6106/26 (73.8 km apart) should align with Long March 6C');
}
const lm6cRelated = relatedWarningRowsForLaunch(longMarch6c, [a6105, a6106]).map(row => row.notam_id);
if (lm6cRelated.length !== 2 || !lm6cRelated.includes('A6105/26') || !lm6cRelated.includes('A6106/26')) {
  throw new Error(`Expected both A6105/26 and A6106/26 for Long March 6C, got ${JSON.stringify(lm6cRelated)}`);
}

const a1516 = {
  country: 'GLOBAL',
  notam_id: 'A1516/26',
  qcode: 'QRDCA',
  from_utc: '2026-12-01T08:00:00Z',
  to_utc: '2026-12-05T16:00:00Z',
  lat: '-27.673334',
  lon: '-154.193333',
  polygon: JSON.stringify([
    [-25.216667, -157.0], [-28.9, -151.033333], [-29.616667, -151.666667],
    [-28.166667, -154.266667], [-26.466667, -157.0],
  ]),
  raw: 'A1516/26 NOTAMN  Q) NTTT/QRDCA/IV/BO/W/000/999/2731S15414W230  A) NTTT  B) 2612010800 C) 2612051600  D) 01-05 0800-1600  E) TEMPORARY DANGER AREA DUE TO SPACE DEBRIS RETURN OF CAAC  SPACECRAFT IN TAHITI FIR WITHIN AN AREA BOUNDED BY FOLLOWING  POINTS:  2513S 15700W, 2854S 15102W, 2937S 15140W, 2810S 15416W,   2628S 15700W, 2513S 15700W   THIS ACTIVITY ALSO IMPACTS THE FOLLOWING FIR : NZZO     THE FRENCH VERSION OF THIS NOTAM IS C2852/26.  F) SFC G) UNL    CREATED: 23 NOV 2026 17:11  SOURCE: NTAAYNYX',
};
if (!warningRectanglePointsToLaunch(a1516, kuaizhou11)) {
  throw new Error('A1516/26 should match Kuaizhou 11 via CAAC oceanic debris-return spherical axis check');
}
const kzAllRelated = relatedWarningRowsForLaunch(kuaizhou11, [a6234, a1516]).map(row => row.notam_id);
if (kzAllRelated.length !== 2 || !kzAllRelated.includes('A6234/26') || !kzAllRelated.includes('A1516/26')) {
  throw new Error(`Expected both A6234/26 and A1516/26 for Kuaizhou 11, got ${JSON.stringify(kzAllRelated)}`);
}
const outOfHoursKz11 = { ...kuaizhou11, ts: Date.parse('2026-12-02T17:00:00Z') };
if (warningRectanglePointsToLaunch(a1516, outOfHoursKz11)) {
  throw new Error('A1516/26 must not match outside its D) 0800-1600 schedule');
}
if (warningRectanglePointsToLaunch(a1516, { ...kuaizhou11, vehicle: 'Falcon 9', providerName: 'SpaceX' })) {
  throw new Error('A1516/26 must not match a non-Chinese launch');
}

const a6358 = {
  country: 'CHINA',
  notam_id: 'A6358/26',
  qcode: 'QRDCA',
  from_utc: '2026-12-09T23:19:00Z',
  to_utc: '2026-12-09T23:41:00Z',
  lat: '39.183333',
  lon: '107.333333',
  polygon: JSON.stringify([
    [39.35, 107.183333], [39.216667, 107.6],
    [39.033333, 107.483333], [39.166667, 107.066667],
  ]),
  raw: 'A6358/26 NOTAMN Q)ZLHW/QRDCA/IV/BO/W/000/999/3911N10720E015 A)ZLHW B)2612092319 C)2612092341 E) A TEMPORARY DANGER AREA ESTABLISHED.',
};
const a6359 = {
  country: 'CHINA',
  notam_id: 'A6359/26',
  qcode: 'QRDCA',
  from_utc: '2026-12-09T23:20:00Z',
  to_utc: '2026-12-09T23:45:00Z',
  lat: '38.595833',
  lon: '109.458333',
  polygon: JSON.stringify([
    [38.85, 109.2], [38.65, 109.85],
    [38.366667, 109.716667], [38.566667, 109.066667],
  ]),
  raw: 'A6359/26 NOTAMN Q)ZLHW/QRDCA/IV/BO/W/000/999/3836N10928E022 A)ZLHW B)2612092320 C)2612092345 E) A TEMPORARY DANGER AREA ESTABLISHED.',
};
const p6153 = {
  country: 'JAPAN',
  notam_id: 'P6153/26',
  qcode: 'QXXXX',
  from_utc: '2026-12-09T23:21:00Z',
  to_utc: '2026-12-09T23:48:00Z',
  lat: '30.1',
  lon: '126.25',
  polygon: JSON.stringify([
    [30.583333, 125.983333], [30.066667, 126.866667],
    [29.616667, 126.516667], [30.133333, 125.633333],
  ]),
  raw: 'P6153/26 NOTAMN Q)RJJJ/QXXXX/IV/NBO/E/000/999/3006N12615E033 A)RJJJ B)2612092321 C)2612092348 E)DUE TO AN AEROSPACE FLIGHT ACTIVITY, THE FLIGHT SAFETY OF THE AIRCRAFT IN FOLLOWING AREA MAY BE AFFECTED ON DEC 09 2026.',
};
const longMarch4b = {
  mission: 'Long March 4B | Unknown Payload',
  vehicle: 'Long March 4B',
  providerName: 'China Aerospace Science and Technology Corporation',
  ts: Date.parse('2026-12-09T23:25:00Z'),
  windowStartTs: Date.parse('2026-12-09T23:19:00Z'),
  windowEndTs: Date.parse('2026-12-09T23:41:00Z'),
  lat: 40.960482,
  lon: 100.298059,
};
if (!warningRectanglePointsToLaunch(p6153, longMarch4b)) {
  throw new Error('P6153/26 (RJJJ QXXXX aerospace flight activity) should match Long March 4B');
}
const lm4bRelated = relatedWarningRowsForLaunch(longMarch4b, [a6358, a6359, p6153]).map(row => row.notam_id);
if (lm4bRelated.length !== 3 || !lm4bRelated.includes('P6153/26')) {
  throw new Error(`Expected A6358/26, A6359/26 and P6153/26 for Long March 4B, got ${JSON.stringify(lm4bRelated)}`);
}
if (warningRectanglePointsToLaunch(p6153, { ...longMarch4b, lat: 28.562, lon: -80.577 })) {
  throw new Error('P6153/26 must not match an unrelated launch site');
}
if (warningRectanglePointsToLaunch({ ...p6153, raw: 'P6153/26 NOTAMN Q)RJJJ/QXXXX/IV/NBO/E/000/999/3006N12615E033 A)RJJJ B)2612092321 C)2612092348 E)GENERAL AIRSPACE CLOSURE.' }, longMarch4b)) {
  throw new Error('Non-aerospace QXXXX notice must not match via aerospace-activity rectangle gate');
}

const a4747 = {
  country: 'VIETNAM',
  notam_id: 'A4747/26',
  qcode: 'QAFXX',
  from_utc: '2026-12-11T02:00:00Z',
  to_utc: '2026-12-15T06:00:00Z',
  lat: '14.83',
  lon: '110.46',
  polygon: JSON.stringify([
    [14.366667, 110.716667], [14.383333, 110.166667],
    [15.3, 110.2], [15.266667, 110.75],
  ]),
  raw: 'A4747/26 NOTAMN Q) VVHM/QAFXX/IV/NBO/E/000/999/1450N11028E031 A) VVHM B) 2612110200 C) 2612150600 D) DAILY 0200-0600 E) DUE TO AEROSPACE FLIGHT ACTIVITY FM CHINA, THE FLIGHT SAFETY OF THE ACFT IN THE FLW AREA MAY BE AFFECTED.',
};
const wenchangDec12 = {
  mission: 'Long March 8A | Unknown Payload',
  vehicle: 'Long March 8A',
  providerName: 'China Aerospace Science and Technology Corporation',
  ts: Date.parse('2026-12-12T03:00:00Z'),
  windowStartTs: Date.parse('2026-12-12T02:50:00Z'),
  windowEndTs: Date.parse('2026-12-12T03:30:00Z'),
  lat: 19.614492,
  lon: 110.951133,
};
if (!warningRectanglePointsToLaunch(a4747, wenchangDec12)) {
  throw new Error('A4747/26 (VVHM QAFXX aerospace activity FM CHINA) should match a south-bound Wenchang Chinese launch');
}
if (warningRectanglePointsToLaunch(a4747, { ...wenchangDec12, vehicle: 'Falcon 9', providerName: 'SpaceX' })) {
  throw new Error('A4747/26 explicitly attributed FM CHINA must not match a non-Chinese launch');
}

const vandenbergNrol132 = {
  mission: 'Falcon 9 Block 5 | NROL-132',
  vehicle: 'Falcon 9 Block 5',
  providerName: 'SpaceX',
  ts: Date.parse('2026-12-05T19:48:00Z'),
  windowStartTs: Date.parse('2026-12-05T19:48:00Z'),
  windowEndTs: Date.parse('2026-12-05T22:48:00Z'),
  lat: 34.632,
  lon: -120.611,
};
const b5029 = {
  country: 'GLOBAL',
  notam_id: 'B5029/26',
  qcode: 'QRDCA',
  from_utc: '2026-12-02T20:30:00Z',
  to_utc: '2026-12-08T22:49:00Z',
  lat: '29.515278',
  lon: '-117.911111',
  raw: 'B5029/26 NOTAMR B4981/26 Q) MMFR/QRDCA/IV/BO/W/000/999/ A) MMFR B) 2612022030 C) 2612082249 D) 02 2030-0013, 05 1948-2331, 06 1934-2317 E) DANGEROUS AREA FOR SPACEX NROL-132 STAGE 1 REENTRY',
};
const a1574 = {
  country: 'GLOBAL',
  notam_id: 'A1574/26',
  qcode: 'QRDCA',
  from_utc: '2026-12-05T21:35:00Z',
  to_utc: '2026-12-09T00:31:00Z',
  lat: '-28.77',
  lon: '-121.066667',
  raw: 'A1574/26 NOTAMN Q) NTTT/QRDCA/IV/BO/W/000/999/2858S12112W113 A) NTTT B) 2612052135 C) 2612090031 D) 05 2135-0113, 06 2121-0059 E) TEMPORARY DANGER AREA DUE TO SPACE DEBRIS RETURN OF SPACEX NROL-132',
};
const w4202 = {
  country: 'GLOBAL',
  notam_id: 'W4202/26',
  qcode: 'QXXXX',
  from_utc: '2026-12-02T22:17:00Z',
  to_utc: '2026-12-09T00:31:00Z',
  lat: '-42.4875',
  lon: '-111.647917',
  raw: 'W4202/26 NOTAMN Q)SCIZ/QXXXX/IV/BO/W/000/999/4552S10959W258 A)SCIZ B)2612022217 C)2612090031 D)02 BTN 2217-2359 05 BTN 0000-0127 2135-2359 06 BTN 0000-0113 2121-2359 E)ZONE D DUE TO SPACE VEHICLE RE-ENTRY AND SPLASHDOWN ACTIVITY INFO PROVIDED BY SPACE X OPS, USA',
};
const uscg59333 = {
  country: 'Maritime',
  source: 'MSI',
  type: 'MSI',
  notam_id: 'USCG NOTMAR 59333',
  from_utc: '2026-12-02T20:30:00Z',
  to_utc: '2026-12-08T22:49:00Z',
  lat: '31.08',
  lon: '-118.68',
  raw: 'USCG NOTMAR 59333 A) USCG E) Hazardous operations will be conducted for Space X, NROL-132 Launch Operations.',
};
const navxii847 = {
  country: 'Maritime',
  source: 'MSI',
  type: 'MSI',
  notam_id: 'NAVAREA XII 847/26',
  from_utc: '2026-11-25T21:16:00Z',
  to_utc: '2026-12-08T23:49:00Z',
  lat: '31.08',
  lon: '-118.68',
  raw: '252116Z NOV 26 NAVAREA XII 847/26. CALIFORNIA. 1. HAZARDOUS OPERATIONS, ROCKET LAUNCHING: A. 022030Z TO 022353Z DEC, ALTERNATE 051948Z TO 052311Z DEC',
};
const nrol132Related = relatedWarningRowsForLaunch(vandenbergNrol132, [b5029, a1574, w4202, uscg59333, navxii847]).map(r => r.notam_id);
if (nrol132Related.length !== 5) {
  throw new Error(`Expected all 5 warnings for Vandenberg NROL-132, got ${JSON.stringify(nrol132Related)}`);
}
const capeTfr = {
  country: 'USA',
  notam_id: 'FDC 6/0517',
  qcode: 'TFR91.143',
  from_utc: '2026-12-06T12:35:00Z',
  to_utc: '2026-12-06T14:17:00Z',
  lat: '28.682147',
  lon: '-80.311487',
  raw: 'FDC 6/0517 AIRSPACE SPACE OPERATIONS TFR. Cape Canaveral, FL.',
};
const capeLaunch = {
  mission: 'Falcon 9 Block 5 | Starlink',
  vehicle: 'Falcon 9 Block 5',
  providerName: 'SpaceX',
  ts: Date.parse('2026-12-06T13:00:00Z'),
  windowStartTs: Date.parse('2026-12-06T12:35:00Z'),
  windowEndTs: Date.parse('2026-12-06T14:17:00Z'),
  lat: 28.561941,
  lon: -80.577357,
};
if (relatedWarningRowsForLaunch(capeLaunch, [capeTfr]).length !== 1) {
  throw new Error('FAA Space Operations TFR91.143 near Cape Canaveral should match launch');
}

// Kinetica 1 | 2 satellites (Yellow Sea sea launch) -> A6504/26, A6505/26, P6363/26, A1933/26
const kinetica1Sea = {
  mission: 'Kinetica 1 | 2 satellites',
  vehicle: 'Kinetica 1',
  providerName: 'CAS Space',
  ts: Date.parse('2026-12-16T03:21:00Z'),
  windowStartTs: Date.parse('2026-12-16T03:11:00Z'),
  windowEndTs: Date.parse('2026-12-16T04:26:00Z'),
  lat: 35.15,
  lon: 120.766667,
};
const a6504 = {
  country: 'CHINA', notam_id: 'A6504/26', qcode: 'QRDCA',
  from_utc: '2026-12-16T03:11:00Z', to_utc: '2026-12-16T04:26:00Z',
  lat: '35.15', lon: '120.766667', polygon: '',
  raw: 'A6504/26 NOTAMN Q)ZSHA/QRDCA/IV/BO/W/000/999/3509N12046E011 A)ZSHA B)2612160311 C)2612160426 E) A TEMPORARY DANGER AREA ESTABLISHED,THE AREA WITHIN A CIRCLE CENTERED AT N3509E12046 WITH RADIUS OF 20KM.',
};
const a6505 = {
  country: 'CHINA', notam_id: 'A6505/26', qcode: 'QRDCA',
  from_utc: '2026-12-16T03:12:00Z', to_utc: '2026-12-16T04:28:00Z',
  lat: '34.416667', lon: '121.629167',
  polygon: JSON.stringify([[34.4,121.866667],[34.216667,121.616667],[34.433333,121.383333],[34.616667,121.65]]),
  raw: 'A6505/26 NOTAMN Q)ZSHA/QRDCA/IV/BO/W/000/999/3425N12138E012 A)ZSHA B)2612160312 C)2612160428 E) A TEMPORARY DANGER AREA ESTABLISHED.',
};
const p6363 = {
  country: 'JAPAN', notam_id: 'P6363/26', qcode: 'QXXXX',
  from_utc: '2026-12-16T03:13:00Z', to_utc: '2026-12-16T04:48:00Z',
  lat: '26.290476', lon: '129.728571',
  polygon: JSON.stringify([[26.75,129.15],[26.5,129.366667],[26.0,129.816667],[25.75,130.05],[25.916667,130.283333],[26.183333,130.05],[26.933333,129.383333]]),
  raw: 'P6363/26 NOTAMN Q)RJJJ/QXXXX/IV/NBO/E/000/999/2621N12944E040 A)RJJJ B)2612160313 C)2612160448 E)DUE TO AN AEROSPACE FLIGHT ACTIVITY, THE FLIGHT SAFETY OF THE AIRCRAFT IN FOLLOWING AREA MAY BE AFFECTED ON DEC 16 2026.',
};
const a1933 = {
  country: 'GLOBAL', notam_id: 'A1933/26', qcode: 'QRALW',
  from_utc: '2026-12-16T03:15:00Z', to_utc: '2026-12-16T04:46:00Z',
  lat: '-8.0375', lon: '153.841667',
  polygon: JSON.stringify([[-9.25,154.833333],[-9.416667,154.616667],[-6.816667,152.85],[-6.666667,153.066667]]),
  raw: 'A1933/26 NOTAMR A1901/26 Q)AYPM/QRALW/IV/NBO/W/000/999/ A)AYPM B)2612160315 C)2612160446 E)CTN FOREIGN UNBURNED DEBRIS EXP TO FALL WI AYPM FIR (SOLOMON SEA), DUE TO AEROSPACE FLT ACT.',
};
const k1Related = relatedWarningRowsForLaunch(kinetica1Sea, [a6504, a6505, p6363, a1933]).map(r => r.notam_id);
if (k1Related.length !== 4) {
  throw new Error(`Expected all 4 NOTAMs for Kinetica 1 sea launch, got ${JSON.stringify(k1Related)}`);
}

// Starship Flight 16 should match its own NOTAMs/USCG notices and reject unrelated Starlink 15-21 / Wallops / off-hour F5117
const starship16 = {
  mission: 'Starship | Starlink Group 31-3 (Starship Flight 16)',
  vehicle: 'Starship',
  providerName: 'SpaceX',
  ts: Date.parse('2026-12-20T21:00:00Z'),
  windowStartTs: Date.parse('2026-12-20T21:00:00Z'),
  windowEndTs: Date.parse('2026-12-20T22:15:00Z'),
  lat: 25.99677,
  lon: -97.15799,
};
const r0254 = {
  country: 'GLOBAL', notam_id: 'R0254/26', qcode: 'QRDCA',
  from_utc: '2026-12-21T06:27:00Z', to_utc: '2026-12-27T09:52:00Z',
  lat: '-28.486842', lon: '-101.841228',
  raw: 'R0254/26 NOTAMN Q)SCIZ/QRDCA/IV/BO/W/000/999/3735S11212W500 A)SCIZ B)2612210627 C)2612270952 D)DLY BTN 0627-0952 E)ZONE D ACT DUE TO SPACEX STARSHIP FLT-16 STAGE 2.',
};
const a2079 = {
  country: 'GLOBAL', notam_id: 'A2079/26', qcode: 'QRDCA',
  from_utc: '2026-12-20T21:00:00Z', to_utc: '2026-12-21T00:35:00Z',
  lat: '11.464583', lon: '-59.464583',
  raw: 'A2079/26 NOTAMN Q) TTZP/QRDCA/IV/BO/W/000/999/1450N05112W999 A) TTZP B) 2612202100 C) 2612210035 E) DANGER AREA ACTIVATED WITHIN TTZP DUE TO THE SPACE X STARSHIP FLIGHT 16 LAUNCH.',
};
const f5117 = {
  country: 'GLOBAL', notam_id: 'F5117/26', qcode: 'QWMLW',
  from_utc: '2026-12-19T11:14:00Z', to_utc: '2026-12-25T12:22:00Z',
  lat: '-52.8', lon: '112.0',
  raw: 'F5117/26 NOTAMN Q) YMMM/QWMLW/IV/BO/W/000/999/5248S11202E999 A) YMMM B) 2612191114 C) 2612251222 D) 2612191114 TO 2612191430 2612201047 TO 2612201403 E) ROCKET LAUNCH WILL TAKE PLACE SPACEX RE-ENTRY',
};
const uscg59427 = {
  country: 'Maritime', source: 'MSI', type: 'MSI', notam_id: 'USCG NOTMAR 59427',
  from_utc: '2026-12-14T00:00:00Z', to_utc: '2026-12-21T23:59:00Z',
  lat: '28.425', lon: '-62.2075',
  raw: 'USCG NOTMAR 59427 A) USCG E) Space Operations Location: 31-35-24.000N/064-25-12.000W Wallops Flight Facility.',
};
const uscg60385 = {
  country: 'Maritime', source: 'MSI', type: 'MSI', notam_id: 'USCG NOTMAR 60385',
  from_utc: '2026-12-19T16:35:00Z', to_utc: '2026-12-26T00:16:00Z',
  lat: '31.08', lon: '-118.68',
  raw: 'USCG NOTMAR 60385 A) USCG E) Hazardous operations will be conducted for Space X, Starlink g15-21 Launch Operations.',
};
const uscg60401 = {
  country: 'Maritime', source: 'MSI', type: 'MSI', notam_id: 'USCG NOTMAR 60401',
  from_utc: '2026-12-14T00:00:00Z', to_utc: '2027-01-09T23:59:00Z',
  lat: '26.164', lon: '-97.034',
  raw: 'USCG NOTMAR 60401 A) USCG E) Gulf of America - Laguna Madre - Space reentry operations for Starship Flight 16.',
};
const starshipRelated = relatedWarningRowsForLaunch(starship16, [r0254, a2079, f5117, uscg59427, uscg60385, uscg60401]).map(r => r.notam_id);
if (starshipRelated.length !== 3 || !starshipRelated.includes('R0254/26') || !starshipRelated.includes('A2079/26') || !starshipRelated.includes('USCG NOTMAR 60401')) {
  throw new Error(`Expected [R0254/26, A2079/26, USCG NOTMAR 60401] for Starship Flight 16, got ${JSON.stringify(starshipRelated)}`);
}

const d9067 = {
  "country": "GLOBAL",
  "id": "joey-YBBB_I_YBBBZEZX_D9067_26",
  "notam_id": "D9067/26",
  "fir": "YBBB",
  "from_utc": "2026-12-21T18:31:00Z",
  "to_utc": "2026-12-23T19:30:00Z",
  "lat": "-11.641667",
  "lon": "138.854166",
  "radius_nm": "",
  "qcode": "QRDCA",
  "raw": "D9067/26 NOTAMN  Q) YBBB/QRDCA/IV/BO/W/000/999/1140S13852E150  A) YBBB  B) 2612211831 C) 2612231930  D) 2612211831 TO 2612211908     2612221800 TO 2612221930     2612231800 TO 2612231930  E) TEMPO DANGER AREA ACT  DUE CHINESE AEROSPACE FLIGHT ACTIVITIES WILL TAKE PLACE  FLW RECEIVED FM CIVIL AVIATION ADMINISTRATION OF CHINA:  THE FLIGHT SAFETY OF ACFT MAY BE AFFECTED IN THE FOLLOWING 'AREA PS'  BOUNDED BY: 0954S 13720E - 0931S 13757E - 1323S 14023E -   1346S 13945E - 0954S 13720E  CTC OFFICE OF AIRSPACE REGULATION TEL: 02 6217 1177 OPTION 5  F) SFC G) UNL    CREATED: 18 DEC 2026 00:03  SOURCE: YBBBZEZX",
  "polygon": "[[-9.9,137.333333],[-9.516667,137.95],[-13.383333,140.383333],[-13.766667,139.75]]"
};
const kuaizhouDec21 = {
  mission: 'Kuaizhou 11 | Unknown Payload', vehicle: 'Kuaizhou 11', providerName: 'ExPace',
  lat: 40.969117, lon: 100.343333, ts: Date.parse('2026-12-21T18:35:00Z'),
  windowStartTs: Date.parse('2026-12-21T18:28:00Z'), windowEndTs: Date.parse('2026-12-21T18:50:00Z')
};
const matchesD9067 = (changes, row = d9067) =>
  relatedWarningRowsForLaunch({ ...kuaizhouDec21, ...changes }, [row]).length === 1;
if (!matchesD9067({}) || !matchesD9067({ ts: Date.parse('2026-12-22T18:05:00Z') })) {
  throw new Error('D9067/26 must match Kuaizhou 11 in the dated UTC intervals');
}
if (matchesD9067({ ts: Date.parse('2026-12-21T20:00:00Z') }) ||
    matchesD9067({ ts: Date.parse('2026-12-22T12:00:00Z') }) ||
    matchesD9067({ vehicle: 'Falcon 9', providerName: 'SpaceX' }) ||
    matchesD9067({}, { ...d9067, raw: d9067.raw.replace(/D\).*?E\)/, 'E)') })) {
  throw new Error('D9067/26 requires both Chinese launch attribution and an active schedule');
}

console.log('test_index_china_fall_area_matching.js passed');
