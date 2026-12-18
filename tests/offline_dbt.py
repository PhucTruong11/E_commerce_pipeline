"""Offline, synthetic dbt regression checks. No PostgreSQL, credentials or shared volumes."""
from datetime import date, datetime, timezone
from decimal import Decimal
import json
import os
from pathlib import Path
import shutil
import subprocess
from tempfile import TemporaryDirectory

import duckdb

from ingestion.loaders.postgres_to_duckdb import create_raw, write_batch, candidate_stats
from ingestion.runtime import PipelineError, json_text
from ingestion.sources.table_contracts import TableStats
from scripts import dbt_tasks as tasks


def snapshot(path):
    stamp = datetime(2025, 4, 1, tzinfo=timezone.utc)
    receipt = {'extraction_id': 'a' * 32, 'extracted_at': stamp.isoformat(), 'tables': {},
               'orphan_counts': {'customer_id': 0, 'region_code': 1, 'product_code': 1}}
    rows = {
        'customer': [('c',) + (None,) * 10],
        'product': [('p', ' Item ', ' A ', None), ('q', ' Item ', ' B ', '')],
        'region': [('r', None, None, ' X ', None, None, None, ' West '),
                   ('s', None, None, ' Y ', None, None, None, ' East ')],
        'ecom_sales': [
            ('1', 'o', date(2025, 1, 1), 'c', ' A ', 'r', 'p', 2, Decimal('10.00'), None, Decimal('1.00')),
            ('2', 'o', date(2025, 1, 1), 'c', ' A ', 's', 'q', 1, Decimal('30.00'), None, Decimal('3.00')),
            ('3', 'u', date(2025, 3, 1), 'c', ' ', '?', '?', 1, None, None, None),
            ('4', 'v', date(2025, 3, 2), 'c', 'B', 'r', 'p', 1, Decimal('0.00'), None, Decimal('-0.01')),
            ('5', 'w', date(2025, 3, 3), 'c', 'C', 's', 'q', 1, Decimal('9007199254740992.01'),
             Decimal('0.000001'), Decimal('0.00')),
        ],
    }
    with duckdb.connect(str(path), config={'threads': 1, 'memory_limit': '512MB'}) as conn:
        create_raw(conn)
        conn.execute('begin')
        write_batch(conn, 'product', rows['product'], receipt['extraction_id'], stamp)
        expect_failure(lambda: write_batch(conn, 'region', [('broken',)], receipt['extraction_id'], stamp),
                       'batch width')
        conn.execute('rollback')
        assert conn.execute('select count(*) from raw.product').fetchone() == (0,)
        for table, batch in rows.items():
            for offset in range(0, len(batch), 2):
                write_batch(conn, table, batch[offset:offset + 2], receipt['extraction_id'], stamp)
            expected = TableStats(table)
            expected.add(batch)  # Fixture rows are already sorted by primary key.
            receipt['tables'][table] = expected.report()
            assert candidate_stats(conn, table) == expected.report(), table
        assert conn.execute("select sales, discount from raw.ecom_sales where row_id='5'").fetchone() == (
            Decimal('9007199254740992.01'), Decimal('0.000001'))
    return receipt


def run(root, command, candidate, receipt):
    artifact = root / command
    dbt = shutil.which('dbt')
    if not dbt:
        raise RuntimeError('dbt CLI is required')
    env = {**os.environ, 'ECOM_DUCKDB_PATH': str(candidate), 'DBT_THREADS': '1',
           'DBT_SEND_ANONYMOUS_USAGE_STATS': 'false', 'DBT_TARGET_PATH': str(artifact / 'target')}
    artifact.mkdir()
    with (artifact / 'console.log').open('w') as output:
        result = subprocess.run([dbt, command, '--project-dir', 'dbt', '--profiles-dir', str(root),
            '--target', 'dev', '--no-partial-parse', '--log-path', str(artifact / 'logs'),
            '--vars', json_text({k: receipt[k] for k in ('extraction_id', 'extracted_at')}),
            '--select', *tasks.SELECT_TARGETS, '--indirect-selection', 'eager'],
            env=env, stdout=output, stderr=subprocess.STDOUT, timeout=300)
    if result.returncode:
        print((artifact / 'console.log').read_text(encoding='utf8', errors='replace')[-2200:])
        result.check_returncode()
    return artifact


def expect_failure(action, message):
    try:
        action()
    except PipelineError as exc:
        assert message in str(exc), str(exc)
    else:
        raise AssertionError(f'Accepted invalid input: {message}')


def check_mutations(root, path):
    target = root / 'build/target'
    output = tasks.read_json(target / 'run_results.json')
    manifest = tasks.read_json(target / 'manifest.json')
    run = root / 'mutations'
    (run / 'target').mkdir(parents=True)
    for field, value in [('invocation_id', 'wrong-run'), ('dbt_version', 'wrong-version')]:
        bad = {**output, 'metadata': {**output['metadata'], field: value}}
        (run / 'target/run_results.json').write_text(json.dumps(bad))
        expect_failure(lambda: tasks.check_results(run, 'build', manifest), field)
    test = next(row for row in output['results'] if row['unique_id'].startswith('test.'))
    test['status'] = 'success'
    (run / 'target/run_results.json').write_text(json.dumps(output))
    expect_failure(lambda: tasks.check_results(run, 'build', manifest), 'Incomplete')
    manifest['child_map']['model.ecom.fct_order_lines'].remove('model.ecom.mart_data_quality')
    expect_failure(lambda: tasks.check_lineage(manifest), 'children')

    with duckdb.connect(str(path), config={'threads': 1, 'memory_limit': '512MB'}) as conn:
        for mutation, message in [
            ("update gold.mart_monthly_performance set market = case when market='East' then 'West' else 'East' end "
             "where month = '2025-01-01'", 'mart_monthly_performance'),
            ("update gold.mart_product_performance set category='B' where product_code='p'", 'mart_product_performance'),
            ("update gold.fct_order_lines set sales=sales+0.01 where row_id='5'", 'fct_order_lines'),
            ("delete from gold.mart_monthly_performance where market is null", 'mart_monthly_performance'),
            ("update gold.mart_product_performance set profit_margin=1 where sales=0", 'margin mismatch'),
        ]:
            conn.execute('begin')
            conn.execute(mutation)
            expect_failure(lambda: tasks.check_commercial_grain(conn), message)
            conn.execute('rollback')
        tasks.check_commercial_grain(conn)
    print('PASS: artifact identity, test status, lineage, attribution, precision, missing keys and margins')


def main(root):
    profile = Path('config/profiles.example.yml').read_text().replace('/state/build/spill', (root / 'spill').as_posix())
    (root / 'profiles.yml').write_text(profile)
    path = root / 'ecom_analytics.duckdb'
    assert json_text(Decimal('12345678901234567890123456789.99')) == '"12345678901234567890123456789.99"'
    receipt = snapshot(path)
    tasks.check_snapshot(path, receipt)
    for command in ('build', 'test'):
        artifact = run(root, command, path, receipt)
        manifest = tasks.read_json(artifact / 'target/manifest.json')
        print(command, tasks.check_results(artifact, command, manifest))
        tasks.check_lineage(manifest)
        tasks.check_snapshot(path, receipt)
        tasks.check_data_quality(path, receipt)
    check_mutations(root, path)
    return receipt


if __name__ == '__main__':
    with TemporaryDirectory() as folder:
        main(Path(folder))
