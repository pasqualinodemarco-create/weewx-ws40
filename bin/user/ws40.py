# Copyright 2026 Pasqualino De Marco
# Distributed under the terms of the GNU General Public License v3 or later.
"""WeeWX uploader for WS40 Meteotemplate v2.

WS40 Meteotemplate v2 is an open, documented upload protocol:
https://www.weatherstation40.live/developers/#ws40dev-v2

Every upload is a complete snapshot in fixed metric units. Daily totals and
daily extremes are read from the WeeWX database, so they reset at local
midnight like WeeWX itself.

Minimal configuration in weewx.conf:

[StdRESTful]
    [[WS40]]
        enable = true
        server_url = https://example.com/wp-json/ws40/v2/mt/1
        password = STATION_TOKEN

Options:
    binding        loop (default) or archive
    post_interval  seconds between uploads in loop mode (default 15, min 5)
    stale_age      seconds a loop value stays valid in the snapshot (default 300)
"""

import logging
import queue
import time
import urllib.error
import urllib.parse

import weedb
import weeutil.weeutil
import weewx
import weewx.manager
import weewx.restx
import weewx.units
from weeutil.weeutil import to_int, to_bool
from weewx.engine import StdService

VERSION = "0.1.0"

log = logging.getLogger(__name__)

# WeeWX observation -> WS40 v2 code. Values are taken from a METRICWX packet.
CURRENT = {
    'outTemp': 'T', 'outHumidity': 'H', 'barometer': 'P', 'pressure': 'UGP',
    'windDir': 'B', 'rainRate': 'RR', 'radiation': 'S', 'UV': 'UV',
    'inTemp': 'TIN', 'inHumidity': 'HIN',
    'pm1_0': 'PM1', 'pm2_5': 'PM25', 'pm10_0': 'PM10', 'co2': 'CO2',
    'lightning_distance': 'LD',
}
for _i in range(1, 9):
    CURRENT['extraTemp%d' % _i] = 'T%d' % _i
    CURRENT['extraHumid%d' % _i] = 'H%d' % _i
for _i in range(1, 5):
    CURRENT['soilTemp%d' % _i] = 'TS%d' % _i
    CURRENT['soilMoist%d' % _i] = 'SM%d' % _i      # centibar
    CURRENT['leafTemp%d' % _i] = 'LFT%d' % _i
    CURRENT['leafWet%d' % _i] = 'LW%d' % _i        # Davis 0-15 scale

# Battery status fields: only 0 (OK) or 1 (low) are sent.
BATTERIES = {
    'outTempBatteryStatus': 'BAT_T', 'windBatteryStatus': 'BAT_W',
    'rainBatteryStatus': 'BAT_R', 'inTempBatteryStatus': 'BAT_IN',
}

# Daily extremes: observation -> (max code, max time code, min code, min time code).
EXTREMES = {
    'outTemp': ('TDMAX', 'TDMAXT', 'TDMIN', 'TDMINT'),
    'outHumidity': ('HDMAX', 'HDMAXT', 'HDMIN', 'HDMINT'),
    'barometer': ('PDMAX', 'PDMAXT', 'PDMIN', 'PDMINT'),
    'windSpeed': ('WDMAX', 'WDMAXT', None, None),
    'windGust': ('GDMAX', 'GDMAXT', None, None),
    'rainRate': ('RRDMAX', 'RRDMAXT', None, None),
    'radiation': ('SDMAX', 'SDMAXT', None, None),
}

KMH = 3.6  # METRICWX wind is m/s, WS40 wants km/h
WIND_KMH = ('W', 'G', 'WDMAX', 'GDMAX')


def _num(v):
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return None if f != f else f  # drop NaN


def _to_metricwx(value, unit_system, obs):
    """Convert one database value to METRICWX."""
    if value is None or unit_system is None:
        return None
    if unit_system == weewx.METRICWX:
        return value
    src = weewx.units.getStandardUnitType(unit_system, obs)
    dst = weewx.units.getStandardUnitType(weewx.METRICWX, obs)
    return weewx.units.convert(weewx.units.ValueTuple(value, src[0], src[1]), dst[0])[0]


class WS40(weewx.restx.StdRESTful):
    """Service that collects loop packets or archive records and queues uploads."""

    def __init__(self, engine, config_dict):
        super().__init__(engine, config_dict)
        site_dict = weewx.restx.get_site_dict(config_dict, 'WS40', 'server_url', 'password')
        if site_dict is None:
            return
        self.binding = str(site_dict.pop('binding', 'loop')).lower()
        self.post_interval = max(5, to_int(site_dict.pop('post_interval', 15)))
        self.stale_age = to_int(site_dict.pop('stale_age', 300))
        site_dict.setdefault('stale', 120 if self.binding == 'loop' else 600)
        site_dict.setdefault('log_success', False)
        try:
            site_dict['manager_dict'] = weewx.manager.get_manager_dict_from_config(
                config_dict, 'wx_binding')
        except weewx.UnknownBinding:
            site_dict['manager_dict'] = None

        self.cache = weewx.restx.CachedValues()
        self.last_post = 0
        self.last_archive_ts = None
        self._reset_gust()
        self._reset_pending()

        self.archive_queue = queue.Queue()
        self.archive_thread = WS40Thread(self.archive_queue, **site_dict)
        self.archive_thread.start()
        if self.binding == 'archive':
            self.bind(weewx.NEW_ARCHIVE_RECORD, self.new_archive_record)
        else:
            self.bind(weewx.NEW_LOOP_PACKET, self.new_loop_packet)
            self.bind(weewx.NEW_ARCHIVE_RECORD, self.archive_saved)
        log.info("WS40: v%s, %s binding, uploading to %s",
                 VERSION, self.binding, site_dict['server_url'])

    # -- state between uploads ------------------------------------------------

    def _reset_gust(self):
        self.gust = None
        self.gust_dir = None

    def _reset_pending(self):
        # Rain and extremes seen in loop packets since the last saved archive record.
        self.pending_rain = 0.0
        self.pending_ext = {}

    def _track(self, pkt):
        ts = pkt['dateTime']
        g = _num(pkt.get('windGust'))
        gdir = pkt.get('windGustDir')
        if g is None:
            g, gdir = _num(pkt.get('windSpeed')), pkt.get('windDir')
        if g is not None and (self.gust is None or g > self.gust):
            self.gust, self.gust_dir = g, gdir
        r = _num(pkt.get('rain'))
        if r is not None and r > 0:
            self.pending_rain += r
        for obs in EXTREMES:
            v = _num(pkt.get(obs))
            if v is None:
                continue
            e = self.pending_ext.setdefault(obs, {'max': v, 'maxtime': ts, 'min': v, 'mintime': ts})
            if v > e['max']:
                e['max'], e['maxtime'] = v, ts
            if v < e['min']:
                e['min'], e['mintime'] = v, ts
            if obs == 'windGust' and v >= e['max']:
                e['maxdir'] = pkt.get('windGustDir')

    # -- event handlers -------------------------------------------------------

    def new_loop_packet(self, event):
        pkt = weewx.units.to_METRICWX(event.packet)
        self._track(pkt)
        snapshot = dict(pkt)
        snapshot.pop('rain', None)  # an increment, never cached
        self.cache.update(snapshot, pkt['dateTime'])
        ts = pkt['dateTime']
        if ts - self.last_post < self.post_interval:
            return
        record = self.cache.get_packet(ts, self.stale_age)
        record['ws40'] = {
            'gust': self.gust, 'gust_dir': self.gust_dir,
            'pending_rain': self.pending_rain,
            'pending_ext': {k: dict(v) for k, v in self.pending_ext.items()},
            'db_until': self.last_archive_ts if self.last_archive_ts else ts,
        }
        self.archive_queue.put(record)
        self.last_post = ts
        self._reset_gust()

    def archive_saved(self, event):
        # StdArchive has already saved this record: its rain and extremes are now
        # in the database, so the loop accumulators restart from here.
        self.last_archive_ts = event.record['dateTime']
        self._reset_pending()

    def new_archive_record(self, event):
        rec = weewx.units.to_METRICWX(event.record)
        rec['ws40'] = {
            'gust': _num(rec.get('windGust')), 'gust_dir': rec.get('windGustDir'),
            'pending_rain': 0.0, 'pending_ext': {}, 'db_until': rec['dateTime'],
        }
        self.archive_queue.put(rec)


class WS40Thread(weewx.restx.RESTThread):
    """Builds the v2 body from a METRICWX record and posts it."""

    def __init__(self, q, server_url, password, manager_dict=None, skip_upload=False,
                 post_interval=None, max_backlog=0, stale=None, log_success=False,
                 log_failure=True, timeout=10, max_tries=3, retry_wait=5,
                 retry_login=3600, retry_ssl=3600, **kwargs):
        super().__init__(q, protocol_name='WS40', manager_dict=manager_dict,
                         post_interval=None, max_backlog=to_int(max_backlog),
                         stale=stale, log_success=log_success, log_failure=log_failure,
                         timeout=timeout, max_tries=max_tries, retry_wait=retry_wait,
                         retry_login=retry_login, retry_ssl=retry_ssl,
                         skip_upload=to_bool(skip_upload))
        self.server_url = server_url
        self.password = password

    # -- database -------------------------------------------------------------

    @staticmethod
    def _sql(db, sql, args):
        try:
            return db.getSql(sql, args)
        except weedb.DatabaseError as e:
            log.debug("WS40: database query failed: %s", e)
            return None

    def _units(self, db):
        # std_unit_system is None if the database was empty when it was opened.
        if db.std_unit_system is None:
            row = self._sql(db, "SELECT usUnits FROM %s LIMIT 1" % db.table_name, ())
            if row:
                db.std_unit_system = row[0]
        return db.std_unit_system

    def _archive_sum(self, db, obs, start, end, left_open=False):
        """Sum of an archive column in (start, end] or [start, end], METRICWX."""
        if obs not in (db.sqlkeys or ()):
            return None
        op = '>' if left_open else '>='
        row = self._sql(db, "SELECT SUM(%s), MIN(usUnits) FROM %s WHERE dateTime%s? AND dateTime<=?"
                        % (obs, db.table_name, op), (start, end))
        if not row or row[0] is None:
            return 0.0
        return _to_metricwx(row[0], row[1], obs)

    def _day_sum(self, db, obs, start, end):
        """Sum of daily summaries with start <= dateTime < end, METRICWX."""
        if obs not in (db.daykeys or ()):
            return None
        row = self._sql(db, "SELECT SUM(sum) FROM %s_day_%s WHERE dateTime>=? AND dateTime<?"
                        % (db.table_name, obs), (start, end))
        if not row or row[0] is None:
            return 0.0
        return _to_metricwx(row[0], self._units(db), obs)

    def _day_ext(self, db, obs, sod):
        if obs not in (db.daykeys or ()):
            return None
        cols = 'max, maxtime, min, mintime'
        if obs == 'wind':
            cols += ', max_dir'
        row = self._sql(db, "SELECT %s FROM %s_day_%s WHERE dateTime=?"
                        % (cols, db.table_name, obs), (sod,))
        if not row or row[0] is None:
            return None
        us = self._units(db)
        out = {'max': _to_metricwx(row[0], us, obs), 'maxtime': row[1],
               'min': _to_metricwx(row[2], us, obs), 'mintime': row[3]}
        if obs == 'wind':
            out['maxdir'] = row[4]
        return out

    # -- record -> body -------------------------------------------------------

    def get_record(self, record, dbmanager):
        rec = dict(record)
        extra = rec.pop('ws40', {})
        ts = rec['dateTime']
        f = {'U': int(ts), 'SW': 'weewx-ws40 %s / WeeWX %s' % (VERSION, weewx.__version__)}

        for obs, code in CURRENT.items():
            v = _num(rec.get(obs))
            if v is not None:
                f[code] = v
        ws = _num(rec.get('windSpeed'))
        if ws is not None:
            f['W'] = ws
        if extra.get('gust') is not None:
            f['G'] = extra['gust']
            if extra.get('gust_dir') is not None:
                f['GB'] = _num(extra['gust_dir'])
        for obs, code in BATTERIES.items():
            v = _num(rec.get(obs))
            if v in (0.0, 1.0):
                f[code] = int(v)

        if dbmanager is not None:
            self._add_from_db(f, dbmanager, ts, extra)

        for code in WIND_KMH:
            if f.get(code) is not None:
                f[code] = f[code] * KMH
        return {k: v for k, v in f.items() if v is not None}

    def _add_from_db(self, f, db, ts, extra):
        sod = weeutil.weeutil.startOfDay(ts)
        until = extra.get('db_until', ts)
        pending = extra.get('pending_rain', 0.0) or 0.0

        day = self._archive_sum(db, 'rain', sod, until)
        if day is not None:
            f['R'] = day + pending
            hour = self._archive_sum(db, 'rain', ts - 3600, until, left_open=True)
            f['R1H'] = (hour or 0.0) + pending
            yday = weeutil.weeutil.startOfDay(sod - 1)
            f['RYD'] = self._day_sum(db, 'rain', yday, sod)
            lt = time.localtime(ts)
            som = int(time.mktime((lt.tm_year, lt.tm_mon, 1, 0, 0, 0, 0, 0, -1)))
            soy = int(time.mktime((lt.tm_year, 1, 1, 0, 0, 0, 0, 0, -1)))
            month = self._day_sum(db, 'rain', som, sod)
            year = self._day_sum(db, 'rain', soy, sod)
            if month is not None:
                f['RMON'] = month + f['R']
            if year is not None:
                f['RYEAR'] = year + f['R']
        et = self._archive_sum(db, 'ET', sod, until)
        if et:
            f['ET'] = et
        strikes = self._archive_sum(db, 'lightning_strike_count', sod, until)
        if strikes is not None and (strikes or 'LD' in f):
            f['L'] = int(round(strikes))

        pend = extra.get('pending_ext', {})
        for obs, (cmax, tmax, cmin, tmin) in EXTREMES.items():
            e = self._day_ext(db, obs, sod)
            p = pend.get(obs)
            if p and (e is None or e['max'] is None or p['max'] > e['max']):
                e = dict(e or {}, max=p['max'], maxtime=p['maxtime'], maxdir=p.get('maxdir'))
            if p and (e.get('min') is None or p['min'] < e['min']):
                e = dict(e, min=p['min'], mintime=p['mintime'])
            if not e or e.get('max') is None:
                continue
            f[cmax], f[tmax] = e['max'], int(e['maxtime'])
            if cmin and e.get('min') is not None:
                f[cmin], f[tmin] = e['min'], int(e['mintime'])
            if obs == 'windGust':
                d = e.get('maxdir')
                if d is None:
                    w = self._day_ext(db, 'wind', sod)
                    if w and w.get('max') is not None and abs(w['max'] - e['max']) < 0.05:
                        d = w.get('maxdir')
                if _num(d) is not None:
                    f['GDMAXB'] = _num(d)

    def get_post_body(self, record):
        body = {'PASS': self.password}
        for k, v in record.items():
            body[k] = v if isinstance(v, (int, str)) else ('%.2f' % v).rstrip('0').rstrip('.')
        return urllib.parse.urlencode(body).encode('utf-8'), 'application/x-www-form-urlencoded'

    def format_url(self, _record):
        return self.server_url

    def check_this_record(self, record):
        # A snapshot with no weather field would only test the token.
        if not any(k not in ('U', 'SW') for k in record):
            raise weewx.restx.AbortedPost("No weather data")

    # -- HTTP -----------------------------------------------------------------

    def post_request(self, request, data=None):
        try:
            return super().post_request(request, data)
        except urllib.error.HTTPError as e:
            return e  # read the WS40 reply text for 4xx as well

    def handle_code(self, code, count):
        if code in (401, 404):
            raise weewx.restx.BadLogin("HTTP %d (token or station ID)" % code)
        if code == 429:
            raise weewx.restx.AbortedPost("rate_limited: upload interval too short")
        if 400 <= code < 500:
            raise weewx.restx.FailedPost("HTTP %d" % code)
        super().handle_code(code, count)

    def check_response(self, response):
        text = response.read().decode('utf-8', 'replace').strip()
        if not text.startswith('OK'):
            raise weewx.restx.FailedPost(text[:120] or 'empty reply')


# Allow "python3 -m user.ws40" to print the version.
if __name__ == '__main__':
    print("weewx-ws40 %s" % VERSION)
