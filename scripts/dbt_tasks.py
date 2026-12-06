"""Build/test raw and Bronze in private copies; never publish or rewrite an extract."""
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess

import duckdb

from ingestion.loaders.postgres_to_duckdb import candidate_stats
from ingestion.runtime import PipelineError, build_lock, json_text, run_identity
from ingestion.sources.table_contracts import ORDER, VERSION, columns

PROJECT_DIR = Path('/app/dbt')
MODELS = {f'model.ecom.bronze_{name}' for name in ORDER}


def read_json(path):
    try:
        return json.loads(path.read_text())
    except (OSError, ValueError):
        raise PipelineError('Missing or invalid project receipt/artifact') from None


def code_hash():
    digest = hashlib.sha256()
    for path in sorted(PROJECT_DIR.rglob('*')):
        if path.suffix in {'.sql', '.yml', '.yaml'} and not {'target', 'logs', 'dbt_packages'} & set(path.parts):
            digest.update(str(path.relative_to(PROJECT_DIR)).encode() + b'\0' + path.read_bytes())
    return digest.hexdigest()


def check_snapshot(path, receipt):
    if not path.is_file() or Path(str(path) + '.wal').exists():
        raise PipelineError('Snapshot must exist and be closed/checkpointed before copying')
    with duckdb.connect(str(path), read_only=True,
                        config={'memory_limit': '512MB', 'threads': 1}) as conn:
        actual = conn.execute("SELECT table_name FROM information_schema.tables WHERE table_schema='raw' ORDER BY table_name").fetchall()
        if actual != [(name,) for name in sorted(ORDER)]:
            raise PipelineError('Expected exactly four raw tables')
        for table in ORDER:
            expected = [(name, kind.replace('text', 'VARCHAR').replace('numeric', 'DECIMAL').upper())
                        for name, kind, _ in columns(table)]
            expected += [('_extraction_id', 'VARCHAR'), ('_extracted_at', 'TIMESTAMP WITH TIME ZONE'),
                         ('_source_table', 'VARCHAR')]
            actual = [(row[0], row[1]) for row in conn.execute(f'DESCRIBE raw.{table}').fetchall()]
            if actual != expected or json_text(candidate_stats(conn, table)) != json_text(receipt['tables'][table]):
                raise PipelineError(f'Raw schema/values differ from extraction receipt: table={table}')
            bad = conn.execute(f'''SELECT count(*) FROM raw.{table}
                WHERE _extraction_id IS DISTINCT FROM ? OR _extracted_at IS DISTINCT FROM ?::TIMESTAMPTZ
                   OR _source_table IS DISTINCT FROM ?''',
                [receipt['extraction_id'], receipt['extracted_at'], f'e_commerce.{table}']).fetchone()[0]
            if bad:
                raise PipelineError(f'Raw lineage differs from extraction receipt: table={table}')


def check_results(artifact, command):
    manifest = read_json(artifact / 'target/manifest.json')['nodes']
    allowed = MODELS | {f'source.ecom.raw.{table}' for table in ORDER}
    tests = {identity for identity, node in manifest.items()
             if node['resource_type'] == 'test' and node['depends_on']['nodes']
             and set(node['depends_on']['nodes']) <= allowed}
    results = read_json(artifact / 'target/run_results.json')['results']
    expected = tests | (MODELS if command == 'build' else set())
    if (not tests or len(results) != len(expected)
            or {item['unique_id'] for item in results} != expected
            or any(item['status'] not in {'success', 'pass'} for item in results)):
        raise PipelineError('Incomplete or failing raw/Bronze model/test results')
    return {'models': 4 if command == 'build' else 0, 'tests': len(tests)}


def run_dbt(command, extraction_id):
    if command not in {'build', 'test'} or not re.fullmatch(r'[0-9a-f]{32}', extraction_id or ''):
        raise PipelineError('Use build/test with an explicit 32-character extraction_id')
    artifacts = Path(os.environ.get('ARTIFACT_DIR', '/state/artifacts')).resolve()
    if artifacts != Path('/state/artifacts'):
        raise PipelineError('Unexpected dbt artifact root')
    with build_lock() as root:
        receipt = read_json(artifacts / 'extract' / extraction_id / 'receipt.json')
        raw = root / 'candidates' / extraction_id / 'ecom_analytics.duckdb'
        if (receipt.get('status') != 'validated_raw' or receipt.get('storage_schema') != 'raw'
                or receipt.get('contract_version') != VERSION or receipt.get('extraction_id') != extraction_id
                or receipt.get('candidate') != str(raw) or not raw.resolve().is_relative_to(root)
                or set(receipt.get('tables', {})) != set(ORDER)):
            raise PipelineError('Expected the validated_raw receipt for this exact private candidate')
        check_snapshot(raw, receipt)
        latest = artifacts / 'dbt-build' / (extraction_id + '.json')
        revision = code_hash()
        source = raw
        if command == 'test':
            previous = read_json(latest)
            build_id = previous.get('run_id', '')
            if (not re.fullmatch(r'[0-9a-f]{32}', build_id)
                    or previous.get('status') != 'success' or previous.get('command') != 'build'
                    or previous.get('extraction_id') != extraction_id
                    or previous.get('dbt_code_sha256') != revision):
                raise PipelineError('Run a successful DbtBuild for this extraction first')
            source = root / 'dbt' / build_id / 'ecom_analytics.duckdb'
            if not source.resolve().is_relative_to(root):
                raise PipelineError('Unexpected previous dbt candidate path')
            check_snapshot(source, receipt)
        run_id, started_at = run_identity()
        folder = root / 'dbt' / run_id
        artifact = artifacts / ('dbt-' + command) / run_id
        if not folder.resolve().is_relative_to(root) or not artifact.resolve().is_relative_to(artifacts):
            raise PipelineError('Unexpected private dbt output path')
        folder.mkdir(parents=True, exist_ok=False)
        artifact.mkdir(parents=True, exist_ok=False)
        candidate = folder / 'ecom_analytics.duckdb'
        report = {'status': 'failed', 'command': command, 'run_id': run_id,
                  'extraction_id': extraction_id, 'started_at': started_at,
                  'candidate': str(candidate), 'source_candidate': str(source),
                  'source_snapshot_at': receipt['extracted_at'], 'artifacts': str(artifact)}
        try:
            # Keep the basename: DuckDB view definitions can qualify their database name.
            shutil.copyfile(source, candidate)
            check_snapshot(candidate, receipt)
            report['dbt_code_sha256'] = revision
            env = {**os.environ, 'ECOM_DUCKDB_PATH': str(candidate), 'DBT_THREADS': '1',
                   'DUCKDB_MEMORY_LIMIT': '512MB', 'DBT_TARGET_PATH': str(artifact / 'target')}
            variables = json_text({'extraction_id': extraction_id, 'extracted_at': receipt['extracted_at']})
            with (artifact / 'console.log').open('w') as output:
                result = subprocess.run(['dbt', command, '--project-dir', str(PROJECT_DIR),
                    '--profiles-dir', '/app/config', '--target', 'dev', '--no-partial-parse',
                    '--log-path', str(artifact / 'logs'), '--vars', variables,
                    '--select', 'source:raw', 'path:models/bronze', '--indirect-selection', 'eager'],
                    env=env, stdout=output, stderr=subprocess.STDOUT, timeout=300, check=False)
            if result.returncode:
                raise PipelineError(f'dbt {command} failed; inspect private artifacts: {artifact}')
            report.update(check_results(artifact, command))
            check_snapshot(candidate, receipt)
            report['orphan_counts'] = receipt['orphan_counts']
            report['status'] = 'success'
        except Exception as error:
            report['error_type'] = type(error).__name__
            (artifact / 'receipt.json').write_text(json_text(report) + '\n')
            if isinstance(error, PipelineError):
                raise
            raise PipelineError(f'dbt {command} failed: {type(error).__name__}; artifacts: {artifact}') from None
        (artifact / 'receipt.json').write_text(json_text(report) + '\n')
        if command == 'build':
            pending = latest.with_suffix('.pending')
            pending.write_text(json_text(report) + '\n')
            pending.replace(latest)
        return report
