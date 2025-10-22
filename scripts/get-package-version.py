#!/usr/bin/env python3
"""Get installed package version."""
import sys
import pkg_resources

def get_package_version(package_name):
    try:
        version = pkg_resources.get_distribution(package_name).version
        return version
    except:
        return 'unknown'

if __name__ == '__main__':
    package_name = sys.argv[1] if len(sys.argv) > 1 else 'dv-pipecat-ai'
    print(get_package_version(package_name))