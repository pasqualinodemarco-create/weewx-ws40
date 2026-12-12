# weewx-ws40

A [WeeWX](https://weewx.com) extension that uploads weather data to a
[WS40](https://www.weatherstation40.live) site, using the open
**WS40 Meteotemplate v2** protocol:
<https://www.weatherstation40.live/developers/#ws40dev-v2>

- Every upload is a complete snapshot in the fixed metric units of the protocol,
  whatever unit system your WeeWX database uses.
- Daily rain, rain of the last hour, yesterday, this month and this year, and the
  daily extremes with their times (temperature, humidity, pressure, wind, gust,
  rain rate, solar radiation) are read from the WeeWX database, so they reset at
  local midnight exactly like your WeeWX reports.
- Extra, soil and leaf sensors, indoor values, air quality, lightning and battery
  status are sent when your station has them.
- In loop mode the gust is the highest value since the previous upload, as the
  protocol requires.

Tested with WeeWX 5.6. WeeWX 4 running on Python 3 should work as well.

## Installation

1. Download the extension:

       wget -O weewx-ws40.zip https://github.com/pasqualinodemarco-create/weewx-ws40/archive/refs/heads/main.zip

2. Install it:

       weectl extension install weewx-ws40.zip

   (WeeWX 4: `wee_extension --install weewx-ws40.zip`)

3. In `weewx.conf`, fill in the section the installer added. The address and the
   token are shown in WordPress under *WS40 → Settings → Column Mapping*.

       [StdRESTful]
           [[WS40]]
               enable = true
               server_url = https://example.com/wp-json/ws40/v2/mt/1
               password = YOUR_STATION_TOKEN

4. Restart WeeWX:

       sudo systemctl restart weewx

## Options

| Option | Default | Meaning |
|---|---|---|
| `binding` | `loop` | `loop` uploads live data every `post_interval` seconds; `archive` uploads once per archive interval |
| `post_interval` | `15` | seconds between uploads in loop mode (minimum 5, the protocol limit) |
| `stale_age` | `300` | seconds a value from a loop packet stays in the snapshot when the next packets do not carry it |

## Checking that it works

With `log_success = true` in the `[[WS40]]` section, every upload is logged as
`WS40: Published record …`. A wrong token or station ID is logged as
`WS40: Bad login` and WeeWX retries after one hour. WS40 also shows the last
upload and the sending software (`weewx-ws40 …`) in its diagnostics.

## Notes

- Dew point and apparent temperature are not sent: WS40 computes them.
- Battery fields are sent only when WeeWX reports 0 (OK) or 1 (low).
- Questions and bug reports: the issues of this repository or the WS40 forum,
  <https://www.weatherstation40.live/community/>.

## Licence

GNU General Public License v3 or later. Copyright 2026 Pasqualino De Marco.
