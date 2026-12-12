# Installer for weewx-ws40
# Copyright 2026 Pasqualino De Marco
# Distributed under the terms of the GNU General Public License v3 or later.

from weecfg.extension import ExtensionInstaller


def loader():
    return WS40Installer()


class WS40Installer(ExtensionInstaller):
    def __init__(self):
        super().__init__(
            version="0.1.0",
            name='ws40',
            description='Upload weather data to WS40 (WS40 Meteotemplate v2 protocol)',
            author="Pasqualino De Marco",
            author_email="info@weatherstation40.live",
            restful_services='user.ws40.WS40',
            config={
                'StdRESTful': {
                    'WS40': {
                        'enable': 'false',
                        'server_url': 'https://example.com/wp-json/ws40/v2/mt/1',
                        'password': 'replace_me',
                        'binding': 'loop',
                        'post_interval': '15'}}},
            files=[('bin/user', ['bin/user/ws40.py'])]
        )
