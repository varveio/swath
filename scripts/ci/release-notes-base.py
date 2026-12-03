#!/usr/bin/env python3
"""Choose a base for generated notes from published release tags on stdin."""
import argparse
import re
import sys


VERSION_TAG = re.compile(
    r'v(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)'
    r'(?:-rc\.([1-9]\d*))?')


def version_key(tag):
    """Project version precedence: numeric core, then numeric RC, stable last."""
    match = VERSION_TAG.fullmatch(tag)
    if not match:
        return None
    major, minor, patch, rc = match.groups()
    return int(major), int(minor), int(patch), rc is None, int(rc or 0)


def select_base(version, tags):
    current = version_key('v' + version)
    if current is None:
        raise ValueError(f'invalid release version: {version}')
    candidates = []
    for tag in tags:
        key = version_key(tag)
        if key is None or key >= current:
            continue
        if current[3] and not key[3]:  # Stable notes span back to the preceding stable.
            continue
        candidates.append((key, tag))
    return max(candidates, key=lambda item: item[0])[1] if candidates else ''


def self_test():
    tags = ['site-media-2026-11', 'java-final', 'reader/v0.4.0',
            'v0.4.0', 'v0.5.0-rc.1', 'v0.5.0-rc.2', 'v0.5.0']
    cases = [
        ('stable after RCs', '0.5.0', tags, 'v0.4.0'),
        ('second RC', '0.5.0-rc.2', tags, 'v0.5.0-rc.1'),
        ('first RC', '0.5.0-rc.1', tags, 'v0.4.0'),
        ('non-version tags', '0.5.0', tags[:3], ''),
        ('no tags', '0.5.0', [], ''),
        ('only current and newer', '0.5.0', ['v0.5.0', 'v0.6.0'], ''),
        ('no preceding stable', '0.5.0', ['v0.5.0-rc.1'], ''),
        ('numeric major', '99.0.0', ['v9.0.0', 'v10.0.0'], 'v10.0.0'),
        ('numeric minor', '1.0.0', ['v0.9.0', 'v0.10.0'], 'v0.10.0'),
        ('numeric patch', '0.6.0', ['v0.5.9', 'v0.5.10'], 'v0.5.10'),
        ('numeric RC', '0.5.0-rc.99', ['v0.5.0-rc.9', 'v0.5.0-rc.10'], 'v0.5.0-rc.10'),
        ('stable follows its RCs', '0.6.0-rc.1', tags, 'v0.5.0'),
        ('other prereleases ignored', '0.5.0-rc.1', ['v0.4.0', 'v0.5.0-beta.2'], 'v0.4.0'),
        ('build metadata ignored', '0.5.0', ['v0.4.0+build'], ''),
        ('extra version component', '0.5.0', ['v0.4.0.1'], ''),
        ('RC suffix ignored', '0.5.0-rc.2', ['v0.5.0-rc.1x'], ''),
        ('RC leading zero ignored', '0.5.0-rc.1', ['v0.4.0-rc.01'], ''),
        ('malformed versions', '0.5.0', ['v00.4.0', 'v0.4', 'v0.4.0-rc.01'], ''),
    ]
    for name, version, available, want in cases:
        got = select_base(version, available)
        if got != want:
            raise AssertionError(f'{name}: got {got!r}, want {want!r}')
    invalid_versions = ['0.5.0-RC.1', '0.5.0-beta.2', '0.5.0+build',
                        '0.4.0.1', '0.5.0-rc.1x', '0.4.0-rc.01', '00.5.0']
    for version in invalid_versions:
        try:
            select_base(version, tags)
        except ValueError:
            continue
        raise AssertionError(f'invalid current version accepted: {version}')
    print(f'release notes base self-test passed ({len(cases)} selection cases, '
          f'{len(invalid_versions)} invalid versions)')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--self-test', action='store_true')
    parser.add_argument('version', nargs='?', help='release version without the v prefix')
    args = parser.parse_args()
    if args.self_test:
        if args.version is not None:
            parser.error('--self-test takes no version')
        self_test()
    else:
        if args.version is None:
            parser.error('version is required')
        tags = sys.stdin.read().splitlines()
        try:
            print(select_base(args.version, tags))
        except ValueError as error:
            parser.error(str(error))


if __name__ == '__main__':
    main()
