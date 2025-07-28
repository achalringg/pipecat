#!/usr/bin/env python3
"""Increment a dev version number."""
import sys
import re

def increment_version(current_version):
    match = re.match(r'(\d+)\.(\d+)\.(\d+)\.dev(\d+)', current_version)
    if match:
        major, minor, patch, dev = match.groups()
        new_dev = int(dev) + 1
        return f'{major}.{minor}.{patch}.dev{new_dev}'
    else:
        return '0.0.1.dev1'

if __name__ == '__main__':
    current_version = sys.argv[1] if len(sys.argv) > 1 else '0.0.0.dev0'
    print(increment_version(current_version))