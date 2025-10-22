#!/usr/bin/env python3
"""Get latest PyPI version for a package."""
import sys
import requests
from packaging import version

def get_latest_pypi_version(package_name):
    try:
        response = requests.get(f'https://pypi.org/pypi/{package_name}/json', timeout=10)
        if response.status_code == 200:
            data = response.json()
            versions = list(data['releases'].keys())
            dev_versions = [v for v in versions if 'dev' in v]
            if dev_versions:
                dev_versions.sort(key=version.parse, reverse=True)
                return dev_versions[0]
            else:
                return '0.0.0.dev0'
        else:
            return '0.0.0.dev0'
    except Exception:
        return '0.0.0.dev0'

if __name__ == '__main__':
    package_name = sys.argv[1] if len(sys.argv) > 1 else 'dv-pipecat-ai'
    print(get_latest_pypi_version(package_name))