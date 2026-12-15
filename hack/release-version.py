#!/usr/bin/env python3
"""Validate the supported SemVer release tag and print its chart version."""
import re
import sys


def version(value):
    value = value.removeprefix('v')
    match = re.fullmatch(r'(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(?:-([0-9A-Za-z.-]+))?', value)
    if not match or len(value) > 120:
        raise ValueError('Use MAJOR.MINOR.PATCH with an optional SemVer prerelease; build metadata is not supported.')
    if match[4]:
        for item in match[4].split('.'):
            if not item or (item.isdigit() and len(item) > 1 and item[0] == '0'):
                raise ValueError('Invalid SemVer prerelease identifier.')
    return value


if __name__ == '__main__':
    try:
        if len(sys.argv) != 2:
            raise ValueError('Usage: release-version.py VERSION')
        print(version(sys.argv[1]))
    except ValueError as error:
        sys.exit(str(error))
