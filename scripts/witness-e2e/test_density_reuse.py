#!/usr/bin/env python3
# Copyright 2026 PingCAP, Inc.
"""Keep a density curve on one table and bind its immutable predecessor."""

import contextlib
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest import mock

import calibrate
import run
import test_harness as fixtures


class DensityReuseTests(unittest.TestCase):
    def previous_stage(self, directory):
        helper = fixtures.GroupedProfileTests()
        experiment, _ = helper.grouped(directory, 'high')
        data = {'n': 16, 'payload_bytes': 128, 'checksum': 1234,
                'versions': 0, 'min_id': 0, 'max_id': 15}
        intent = {'schema_version': 1, 'table': run.DENSITY_TABLE,
                  'seed': run.DENSITY_SEED, 'target_regions': 2,
                  'rows': 16, 'value_bytes': 8, 'payload_bytes': 128,
                  'key_range': [0, 16], 'density_label': 'old'}
        census = helper.balanced_density_census()
        result = {**intent, 'data': data, 'table_region_ids': [100, 102],
                  'actual_table_regions': 2, 'total_region_count': census['region_count'],
                  'peer_counts': census['peer_counts'],
                  'group_summary': {group: {'total': census['region_count']}
                                    for group in ('A', 'B', 'W')},
                  'witness_to_mean_full_peer_multiplier': 2,
                  'membership_sha256': census['membership_sha256']}
        experiment.save('density-intent-old.json', intent)
        experiment.save('density-old.json', result)
        return experiment, data, census

    @contextlib.contextmanager
    def backend(self, experiment, data, census):
        regions = [{'id': value, 'peers': []} for value in range(100, 104)]
        with contextlib.ExitStack() as stack:
            def patch(name, **kwargs):
                return stack.enter_context(mock.patch.object(experiment, name, **kwargs))
            sql = patch('sql', return_value=[])
            patch('load_density_rows', return_value=data)
            layout = patch('_density_table_regions', side_effect=lambda target, rows, **kwargs:
                           [102, 100] if target == 2 else [100, 101, 102, 103])
            patch('region_inventory', return_value=regions)
            patch('compatible', return_value=True)
            patch('balance_full_peer_density', return_value=census)
            patch('record')
            yield sql, layout

    def test_incremental_density_preserves_table_and_frozen_source(self):
        with tempfile.TemporaryDirectory() as raw:
            e, data, census = self.previous_stage(Path(raw))
            original = {name: (e.directory / name).read_bytes()
                        for name in ('density-intent-old.json', 'density-old.json')}
            with self.backend(e, data, census) as (sql, _):
                result = e.prepare_density(4, 16, 8, density_label='new',
                                           previous_density_label='old')
            self.assertEqual(len(sql.call_args_list), 1)
            self.assertTrue(sql.call_args.args[0].startswith('SPLIT TABLE '))
            self.assertEqual(sql.call_args.args[0].split(' BY ')[1], '(4), (8), (12)')
            self.assertEqual(result['data'], data)
            for name, content in original.items():
                self.assertEqual((e.directory / name).read_bytes(), content)
                prefix = name.removesuffix('-old.json')
                self.assertEqual(result['density_reuse'][prefix + '_sha256'],
                                 hashlib.sha256(content).hexdigest())

    def test_partial_split_resumes_without_recreating_or_accepting_a_replaced_table(self):
        with tempfile.TemporaryDirectory() as raw:
            e, data, census = self.previous_stage(Path(raw))
            with self.backend(e, data, census), \
                    mock.patch.object(e, '_split_density_batch', side_effect=RuntimeError('crash')), \
                    self.assertRaisesRegex(RuntimeError, 'crash'):
                e.prepare_density(4, 16, 8, density_label='new', previous_density_label='old')
            self.assertTrue((e.directory / 'density-intent-new.json').exists())
            self.assertFalse((e.directory / 'density-new.json').exists())
            with self.backend(e, data, census) as (sql, _), \
                    mock.patch.object(e, 'table_regions', return_value=[100, 103]), \
                    self.assertRaisesRegex(RuntimeError, 'lost its previous Region'):
                e.prepare_density(4, 16, 8, density_label='new', previous_density_label='old')
            sql.assert_not_called()
            with self.backend(e, data, census) as (sql, _), \
                    mock.patch.object(e, 'table_regions', return_value=[100, 102, 103]):
                e.prepare_density(4, 16, 8, density_label='new', previous_density_label='old')
            self.assertEqual(len(sql.call_args_list), 1)
            self.assertTrue(sql.call_args.args[0].startswith('SPLIT TABLE '))

    def test_reuse_rejects_changed_data_non_nested_splits_and_active_writes_before_sql(self):
        for target, rows, size in ((4, 32, 8), (4, 16, 9), (3, 16, 8), (2, 16, 8)):
            with self.subTest(parameters=(target, rows, size)), tempfile.TemporaryDirectory() as raw:
                e, _, _ = self.previous_stage(Path(raw))
                with mock.patch.object(e, 'sql') as sql, self.assertRaises(RuntimeError):
                    e.prepare_density(target, rows, size, density_label='new',
                                      previous_density_label='old')
                sql.assert_not_called()
        with tempfile.TemporaryDirectory() as raw:
            e, _, _ = self.previous_stage(Path(raw))
            e.save('steady-intent-old.json', {'in_progress': True})
            with mock.patch.object(e, 'sql') as sql, self.assertRaisesRegex(RuntimeError, 'steady window'):
                e.prepare_density(4, 16, 8, density_label='new', previous_density_label='old')
            sql.assert_not_called()

    def test_reuse_never_freezes_a_changed_checksum(self):
        with tempfile.TemporaryDirectory() as raw:
            e, data, census = self.previous_stage(Path(raw))
            with self.backend(e, {**data, 'checksum': 5678}, census), \
                    self.assertRaisesRegex(RuntimeError, 'data differs'):
                e.prepare_density(4, 16, 8, density_label='new', previous_density_label='old')
            self.assertFalse((e.directory / 'density-new.json').exists())

    def test_calibration_rejects_a_recreated_table_or_modified_predecessor(self):
        for mutation in ('missing', 'wrong-label', 'wrong-hash'):
            with self.subTest(mutation=mutation), tempfile.TemporaryDirectory() as raw:
                root = Path(raw)
                policy = fixtures.write_slo_policy(root)
                inputs = fixtures.ComparisonTests().reused_calibration_stages(root)
                path = inputs[-1][0] / 'density-intent-regions-12.json'
                value = json.loads(path.read_text())
                if mutation == 'missing':
                    del value['density_reuse']
                elif mutation == 'wrong-label':
                    value['density_reuse']['label'] = 'unrelated'
                else:
                    value['density_reuse']['density_sha256'] = '0' * 64
                path.write_text(json.dumps(value))
                with self.assertRaisesRegex(RuntimeError, 'linked in-place'):
                    calibrate.calibrate_stages(inputs, policy)


if __name__ == '__main__':
    unittest.main()
