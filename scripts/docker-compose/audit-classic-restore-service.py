#!/usr/bin/env python3
# Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
# Modifications Copyright 2026 PingCAP, Inc.
"""Correlate real Prepare responses with an already-passed physical service test.

The caller must supply the recorded test process exit code. This is additional
file-identity/event evidence, not a replacement for the Rust MVCC assertions.
"""
import argparse
import json
import pathlib


def audit(args):
    assert args.test_exit_code == 0, 'the service test did not pass'
    scenario_dir = pathlib.Path(args.scenario_dir)
    scenario = json.loads((scenario_dir / 'scenario.json').read_text())
    assert len(bytes.fromhex(scenario['task_id'])) == 32, 'not a stable-ID scenario'
    replies = []
    all_events = []
    for directory in args.proxy_evidence:
        directory = pathlib.Path(directory)
        events = [json.loads(line) for line in (directory / 'events.jsonl').read_text().splitlines()]
        assert not any(event['event'] == 'proxy_error' for event in events), 'proxy failed independently of the injected fault'
        identities = {event['request_id']: event['region_id'] for event in events
                      if event['event'] == 'prepare_identity'}
        for event in events:
            if identities.get(event.get('request_id')) != scenario['region_id']:
                continue
            event = dict(event, proxy=str(directory))
            all_events.append(event)
            if event['event'] != 'upstream_complete' or event['status'] != 200:
                continue
            reply = json.loads((directory / f"response-{event['request_id']}.bin").read_bytes())
            file_ids = {output['file_id'] for output in reply['outputs']}
            assert file_ids, 'nonempty fixture produced no files'
            replies.append(dict(proxy=str(directory), request_id=event['request_id'], file_ids=file_ids))
    assert not any(event['event'] == 'proxy_error' for event in all_events), 'proxy failed independently of the injected fault'
    minimum = 3 if scenario['concurrent'] or args.require_drop else 2
    assert len(replies) >= minimum, f'only {len(replies)} successful real Prepare replies'
    allocated = set()
    for reply in replies:
        assert allocated.isdisjoint(reply['file_ids']), 'Worker did not produce fresh disjoint file IDs'
        allocated.update(reply['file_ids'])
    installed = None
    snapshots = []
    for phase in ('first', 'retry'):
        paths = sorted(scenario_dir.glob(f'{phase}-store-*-physical.json'))
        assert len(paths) == 3, f'{phase}: missing a peer physical assertion'
        for path in paths:
            snapshot = json.loads(path.read_text())
            ids = set(snapshot['file_ids'])
            assert snapshot['rows'], f'{path}: no physical rows'
            if installed is None:
                installed = ids
            assert ids == installed, 'different physical outputs installed across peers/retry'
            snapshots.append(str(path))
    winners = [reply for reply in replies if reply['file_ids'] == installed]
    assert len(winners) == 1, 'installed files do not match exactly one complete real Prepare result'
    for reply in replies:
        if reply is not winners[0]:
            assert installed.isdisjoint(reply['file_ids']), 'a losing Prepare output was installed'
    if args.require_concurrent:
        assert scenario['concurrent'], 'scenario did not launch concurrent RPCs'
        arrivals = [event for event in all_events if event['event'] == 'barrier_arrived']
        releases = [event for event in all_events if event['event'] == 'barrier_released']
        assert len(arrivals) == len(releases) == 2, 'two real successful responses did not hit the barrier'
        assert max(event['time_ns'] for event in arrivals) <= min(event['time_ns'] for event in releases)
    if args.require_drop:
        drops = [event for event in all_events if event['event'] == 'fault_hit_drop_success']
        assert len(drops) == 1, 'success response drop was not hit exactly once'
        dropped = next(reply for reply in replies if reply['proxy'] == drops[0]['proxy']
                       and reply['request_id'] == drops[0]['request_id'])
        assert installed.isdisjoint(dropped['file_ids']), 'lost Worker result was unexpectedly installed'
    result = dict(status='PASS', region_id=scenario['region_id'], task_id=scenario['task_id'],
                  real_prepare_replies=len(replies), accepted_file_ids=sorted(installed),
                  unaccepted_output_ids=sorted(allocated - installed), snapshots=snapshots,
                  concurrent_barrier=args.require_concurrent, response_drop=args.require_drop)
    with open(args.output, 'x') as output:
        output.write(json.dumps(result, indent=2) + '\n')
    print(json.dumps(result))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--scenario-dir', required=True)
    parser.add_argument('--proxy-evidence', action='append', required=True)
    parser.add_argument('--test-exit-code', required=True, type=int)
    parser.add_argument('--require-concurrent', action='store_true')
    parser.add_argument('--require-drop', action='store_true')
    parser.add_argument('--output', required=True)
    audit(parser.parse_args())
