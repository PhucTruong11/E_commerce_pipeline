"""Run with host Python stdlib + Docker; all data/PG objects are disposable fixtures."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
import time
import uuid


def child_checks():
    sys.path.insert(0, '/app')
    import csv
    from decimal import Decimal
    from unittest.mock import patch
    from types import SimpleNamespace
    from jinja2 import Environment
    import duckdb
    import psycopg
    from ingestion.runtime import PipelineError, build_lock, connection_settings
    from ingestion.sources.csv_contracts import CONTRACTS
    from ingestion.sources.table_contracts import convert
    from scripts.bootstrap import load_csv
    from ingestion.loaders import postgres_to_duckdb as loader

    assert os.environ['PGHOST'].startswith('ecom-test-'), 'Fixture tests refuse the real warehouse'
    work=Path('/tmp/ingestion-fixture'); work.mkdir()
    owner=work/'owner.password'; owner.write_text('synthetic-owner-password')
    reader=work/'reader.password'; reader.write_text('synthetic-reader-password')
    os.environ.update(INPUT_DIR=str(work),PGUSER='ecom_owner',PG_PASSWORD_FILE=str(owner))
    rows={
      'customer':[['C1','Alice','Synthetic','1990-01-01','M','F','alice@example.test','1000','School','Test','Y'],
                  ['C2','Bob','Synthetic','1991-01-01','S','NULL','bob@example.test','2000','School','Test','N']],
      'product':[['P1','Test product','Test category','Test subcategory']],
      'region':[['R1','Test city','Test state','Test country','10.123456','100.123456','Test region','Test market']],
      'ecom_sales':[['S1','O1','2024-01-01','C1','Test','R1','P1','1','20.00','0.10','2.00'],
                    ['S2','O2','2024-01-02','C2','Test','UNKNOWN','UNKNOWN','2','11.50','0.20','-1.00']],
    }
    for table,items in rows.items():
        with (work/f'{table}.csv').open('w',encoding='utf-8',newline='') as stream:
            writer=csv.writer(stream); writer.writerow(CONTRACTS[table][1]); writer.writerows(items)
    def owner_sql(query,args=()):
        with patch.dict(os.environ,PGUSER='ecom_owner',PG_PASSWORD_FILE=str(owner)):
            with psycopg.connect(**connection_settings('ecom_owner'),autocommit=True) as pg:
                return pg.execute(query,args).fetchall() if query.lstrip().upper().startswith('SELECT') else pg.execute(query,args)
    checks={}
    # The schema guard must admit dbt's internal test schema without admitting
    # raw as a model output (or admitting the audit schema for ordinary models).
    def reject_schema(message):
        raise ValueError(message)
    macro=Environment().from_string(Path('/app/dbt/macros/generate_schema_name.sql').read_text()).make_module({
        'target':SimpleNamespace(schema='silver'),
        'exceptions':SimpleNamespace(raise_compiler_error=reject_schema),
    }).generate_schema_name
    model_node=SimpleNamespace(resource_type='model')
    for schema in ['bronze','silver','gold']:
        assert macro(schema,model_node).strip()==schema
    assert macro(None,model_node).strip()=='silver'
    assert macro('dbt_test__audit',SimpleNamespace(resource_type='test')).strip()=='dbt_test__audit'
    for schema in ['raw','dbt_test__audit']:
        try: macro(schema,model_node)
        except ValueError: pass
        else: raise AssertionError('Model schema guard allowed a protected schema')
    checks['dbt_schema_guard_and_internal_test_audit']='passed'
    with build_lock():
        try:
            with build_lock():
                raise AssertionError('Second writer acquired the lock')
        except PipelineError:
            pass
    with build_lock():
        pass
    checks['writer_lock_and_release']='passed'
    original=load_csv.copy_table
    def fail_last(pg,table,items):
        if table=='ecom_sales': raise RuntimeError('synthetic failure')
        return original(pg,table,items)
    with patch.object(load_csv,'copy_table',side_effect=fail_last):
        try: load_csv.bootstrap()
        except RuntimeError: pass
        else: raise AssertionError('Injected COPY-stage failure was accepted')
    assert owner_sql("SELECT count(*) FROM information_schema.tables WHERE table_schema IN ('e_commerce','pipeline_meta')")==[(0,)]
    checks['atomic_rollback']='passed'
    initial=load_csv.bootstrap()
    assert initial['status']=='loaded' and initial['orphan_counts']['product_code']==1
    assert load_csv.bootstrap()['status']=='skipped'
    checks['bootstrap_and_identical_retry']='passed'
    path=work/'customer.csv'; saved=path.read_bytes(); path.write_bytes(saved.replace(b'Alice',b'Changed'))
    try: load_csv.bootstrap()
    except PipelineError: pass
    else: raise AssertionError('Changed baseline was not rejected')
    path.write_bytes(saved)
    assert owner_sql("SELECT first_name FROM e_commerce.customer WHERE customer_id='C1'")==[('Alice',)]
    checks['changed_input_preserves_source']='passed'
    for raw in ['1.001','NaN','Infinity']:
        try: convert(raw,'numeric(20,2)',False)
        except ValueError: pass
        else: raise AssertionError('Lossy/non-finite numeric accepted')
    checks['decimal_precision']='passed'
    with patch.dict(os.environ,PGUSER='ecom_reader',PG_PASSWORD_FILE=str(reader)):
        with psycopg.connect(**connection_settings('ecom_reader'),autocommit=True) as pg:
            for statement in ["INSERT INTO e_commerce.product VALUES ('P2','x','x','x')", 'SELECT * FROM pipeline_meta.bootstrap_runs']:
                try: pg.execute(statement)
                except (psycopg.errors.InsufficientPrivilege,psycopg.errors.ReadOnlySqlTransaction): pass
                else: raise AssertionError('Reader unexpectedly accessed protected operation')
        checks['reader_permissions']='passed'
        before=set(Path('/state/build').rglob('*.duckdb'))
        original_write=loader.write_batch
        def fail_mid(duck,table,batch,extraction_id,stamp):
            if table=='region': raise RuntimeError('synthetic extraction failure')
            return original_write(duck,table,batch,extraction_id,stamp)
        with patch.object(loader,'write_batch',side_effect=fail_mid):
            try: loader.extract()
            except PipelineError: pass
            else: raise AssertionError('Failed extract marked successful')
        assert set(Path('/state/build').rglob('*.duckdb'))==before
        checks['partial_candidate_cleanup']='passed'
        changed=False
        def update_source(duck,table,batch,extraction_id,stamp):
            nonlocal changed
            original_write(duck,table,batch,extraction_id,stamp)
            if table=='customer' and not changed:
                owner_sql("UPDATE e_commerce.ecom_sales SET profit=99 WHERE row_id='S1'")
                changed=True
        with patch.object(loader,'write_batch',side_effect=update_source):
            snapshot=loader.extract()
        assert snapshot['tables']['ecom_sales']['sums']['profit']==Decimal('1.00')
        assert snapshot['tables']['ecom_sales']['rows']==2
        assert snapshot['status']=='validated_raw' and snapshot['storage_schema']=='raw'
        with duckdb.connect(snapshot['candidate'],read_only=True) as duck:
            assert duck.execute('SELECT count(*) FROM raw.ecom_sales').fetchone()==(2,)
            actual_tables=duck.execute("""SELECT table_name FROM information_schema.tables
                WHERE table_schema='raw' ORDER BY table_name""").fetchall()
            assert actual_tables==[(name,) for name in sorted(rows)]
            # Loading raw must leave all dbt-owned layers for the learner to build.
            assert duck.execute("""SELECT count(*) FROM information_schema.schemata
                WHERE schema_name IN ('bronze','silver','gold')""").fetchone()==(0,)
        fresh=loader.extract()
        assert fresh['tables']['ecom_sales']['sums']['profit']==Decimal('98.00')
        assert fresh['candidate']!=snapshot['candidate']
        checks['consistent_snapshot_and_new_candidate']='passed'
        checks['raw_layout_leaves_dbt_layers_unbuilt']='passed'
        try: load_csv.bootstrap()
        except PipelineError: pass
        else: raise AssertionError('Reader bootstrap was not rejected')
    assert load_csv.bootstrap()['status']=='skipped'
    assert owner_sql("SELECT profit FROM e_commerce.ecom_sales WHERE row_id='S1'")==[(Decimal('99.00'),)]
    checks['retry_preserves_oltp_changes']='passed'
    with patch.dict(os.environ,PGDATABASE='postgres'):
        try: load_csv.bootstrap()
        except PipelineError: pass
        else: raise AssertionError('Wrong database accepted')
    checks['identity_guards']='passed'
    checks.update(dbt_checks(fresh))
    print(json.dumps({'status':'success','checks':checks,'data':'synthetic only'},indent=2))


def dbt_checks(snapshot):
    import hashlib
    import shutil
    from unittest.mock import patch
    import duckdb
    from ingestion.runtime import PipelineError, build_lock
    from scripts import dbt_tasks

    checks = {}
    extraction_id = snapshot['extraction_id']
    raw = Path(snapshot['candidate'])
    original_hash = hashlib.sha256(raw.read_bytes()).hexdigest()
    receipt = Path(snapshot['receipt'])
    original_receipt = receipt.read_bytes()

    def rejected(command, identity=extraction_id):
        try:
            dbt_tasks.run_dbt(command, identity)
        except PipelineError:
            return
        raise AssertionError('Unsafe or invalid dbt run was accepted')

    rejected('build', '../outside')
    rejected('run')
    rejected('test')  # No successful private build exists yet.
    with build_lock():
        rejected('build')
    for changes in [dict(status='validated_bronze'), dict(storage_schema='bronze'),
                    dict(extraction_id='0'*32), dict(contract_version='unknown'),
                    dict(candidate='/tmp/outside.duckdb')]:
        receipt.write_text(json.dumps({**json.loads(original_receipt), **changes}))
        try:
            rejected('build')
        finally:
            receipt.write_bytes(original_receipt)
    checks['dbt_receipt_path_command_and_lock_guards'] = 'passed'

    built = dbt_tasks.run_dbt('build', extraction_id)
    assert built['status'] == 'success' and built['models'] == 4 and built['tests'] > 0
    assert Path(built['candidate']) != raw
    tested = dbt_tasks.run_dbt('test', extraction_id)
    assert tested['status'] == 'success' and tested['models'] == 0
    assert tested['tests'] == built['tests']
    with duckdb.connect(built['candidate'], read_only=True) as conn:
        assert conn.execute('SELECT count(*) FROM bronze.bronze_ecom_sales').fetchone() == (2,)
        assert conn.execute("SELECT count(*) FROM information_schema.schemata WHERE schema_name='gold'").fetchone() == (0,)
    checks['dbt_build_test_and_orphan_preservation'] = 'passed'

    empty_run = Path('/tmp/empty-dbt-results')
    (empty_run / 'target').mkdir(parents=True)
    shutil.copyfile(Path(built['artifacts']) / 'target/manifest.json', empty_run / 'target/manifest.json')
    (empty_run / 'target/run_results.json').write_text('{"results": []}')
    try:
        dbt_tasks.check_results(empty_run, 'test')
    except PipelineError:
        pass
    else:
        raise AssertionError('An empty test execution was accepted')
    checks['dbt_rejects_empty_test_execution'] = 'passed'

    rebuilt = dbt_tasks.run_dbt('build', extraction_id)
    assert rebuilt['run_id'] != built['run_id'] and Path(built['candidate']).is_file()
    latest = Path('/state/artifacts/dbt-build') / (extraction_id + '.json')
    last_good = latest.read_bytes()
    checks['dbt_repeat_build_keeps_previous_candidate'] = 'passed'

    bad_project = Path('/tmp/dbt-negative-fixture')
    shutil.copytree('/app/dbt', bad_project, ignore=shutil.ignore_patterns('logs','target','dbt_packages'))
    sales = bad_project / 'models/bronze/bronze_ecom_sales.sql'
    original_sql = sales.read_text()
    # Counts/totals alone miss these value, lineage and type regressions.
    mutations = [
        original_sql.replace('profit,', "profit + CASE WHEN row_id = 'S1' THEN 1 ELSE -1 END AS profit,"),
        original_sql.replace('{{ extraction_lineage() }}', "'wrong-snapshot' AS _extraction_id, _extracted_at, _source_table"),
        original_sql.replace('sales,', 'CAST(sales AS DOUBLE) AS sales,'),
    ]
    for text in mutations:
        sales.write_text(text)
        with patch.object(dbt_tasks, 'PROJECT_DIR', bad_project):
            rejected('test')  # Current code must match the last successful build.
            rejected('build')
        assert latest.read_bytes() == last_good
    checks['dbt_value_type_and_lineage_regressions_keep_last_good'] = 'passed'
    checks['dbt_test_requires_current_build_code'] = 'passed'
    assert hashlib.sha256(raw.read_bytes()).hexdigest() == original_hash
    checks['dbt_never_modifies_extraction_candidate'] = 'passed'

    with duckdb.connect(str(raw)) as conn:
        conn.execute("UPDATE raw.ecom_sales SET profit = profit + 1 WHERE row_id='S1'")
    rejected('build')
    assert latest.read_bytes() == last_good
    checks['dbt_rejects_changed_raw_before_build'] = 'passed'
    return checks


def host_checks():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--platform-dir',type=Path,required=True)
    args=parser.parse_args()
    policy=json.loads((args.platform_dir/'resources.json').read_text(encoding='utf-8-sig'))
    def docker(*values,input=None,timeout=60):
        result=subprocess.run(['docker',*values],input=input,text=True,capture_output=True,timeout=timeout)
        if result.returncode: raise RuntimeError(result.stderr.strip() or 'Docker operation failed')
        return result.stdout.strip()
    ids=docker('ps','-q').splitlines()
    live=json.loads(docker('inspect',*ids)) if ids else []
    memory=0
    for item in live:
        labels=item['Config'].get('Labels') or {}
        if labels.get('com.docker.compose.service')=='airflow-scheduler':
            raise RuntimeError('Fixture tests require the shared scheduler OFF')
        if not item['HostConfig']['Memory']: raise RuntimeError('Running container has no memory cap')
        memory+=item['HostConfig']['Memory']/1024**2
    needed=memory+384+1024+policy['headroom_mib']+policy['host']['engine_overhead_mib']
    engine=json.loads(docker('info','--format','{{json .}}'))
    if needed>policy['host']['memory_mib'] or needed-policy['host']['engine_overhead_mib']>engine['MemTotal']/1024**2:
        raise RuntimeError('Insufficient budget for isolated fixture PostgreSQL + runtime')
    name='ecom-test-'+uuid.uuid4().hex[:10]
    network_created=container_created=False
    try:
        docker('network','create',name); network_created=True
        docker('run','-d','--name',name+'-pg','--network',name,'--memory','384m','--memory-swap','384m',
            '--cpus','.5','--pids-limit','128','--tmpfs','/var/lib/postgresql/data:size=134217728',
            '-e','POSTGRES_USER=fixture_admin','-e','POSTGRES_HOST_AUTH_METHOD=trust',
            'postgres:16','-c','shared_buffers=32MB','-c','max_connections=20')
        container_created=True
        for attempt in range(40):
            try:
                docker('exec',name+'-pg','pg_isready','-h','127.0.0.1','-U','fixture_admin','-d','postgres'); break
            except RuntimeError:
                time.sleep(.5)
        else: raise RuntimeError('Fixture PostgreSQL did not start')
        docker('exec',name+'-pg','psql','-X','-U','fixture_admin','-d','postgres','-v','ON_ERROR_STOP=1','-c',
               'CREATE ROLE ecom_owner LOGIN; CREATE ROLE ecom_reader LOGIN;')
        docker('exec',name+'-pg','createdb','-U','fixture_admin','-O','ecom_owner','ecom_source_dev')
        docker('exec',name+'-pg','psql','-X','-U','fixture_admin','-d','ecom_source_dev','-v','ON_ERROR_STOP=1','-c',
            '''REVOKE ALL ON DATABASE ecom_source_dev FROM PUBLIC;
            GRANT CONNECT ON DATABASE ecom_source_dev TO ecom_owner,ecom_reader;
            CREATE SCHEMA e_commerce AUTHORIZATION ecom_owner;
            CREATE SCHEMA pipeline_meta AUTHORIZATION ecom_owner;
            GRANT USAGE ON SCHEMA e_commerce TO ecom_reader;
            ALTER DEFAULT PRIVILEGES FOR ROLE ecom_owner IN SCHEMA e_commerce GRANT SELECT ON TABLES TO ecom_reader;
            ALTER ROLE ecom_reader IN DATABASE ecom_source_dev SET default_transaction_read_only TO on;''')
        output=docker('run','--rm','--network',name,'--memory','1024m','--memory-swap','1024m','--cpus','1',
            '--pids-limit','256','--read-only','--tmpfs','/tmp:size=134217728,mode=1777',
            '--tmpfs','/state/build:size=268435456,uid=10001,gid=10001,mode=0770',
            '--tmpfs','/state/artifacts:size=67108864,uid=10001,gid=10001,mode=0770',
            '--mount',f'type=bind,source={Path(__file__).resolve()},target=/test_ingestion.py,readonly',
            '--mount',f'type=bind,source={Path(__file__).resolve().parents[2] / "config/profiles.example.yml"},target=/app/config/profiles.yml,readonly',
            '-e','ECOM_FIXTURE_CHILD=1','-e',f'PGHOST={name}-pg','-e','PGDATABASE=ecom_source_dev','-e','PGSSLMODE=disable',
            '--entrypoint','python','ecom-runtime:local-v1','/test_ingestion.py',timeout=300)
        print(output)
    finally:
        if container_created: docker('rm','-f',name+'-pg')
        if network_created: docker('network','rm',name)


if __name__=='__main__':
    if os.environ.get('ECOM_FIXTURE_CHILD')=='1':
        try:
            child_checks()
        except Exception:
            # Synthetic fixture logs disappear with the disposable container.
            logs = list(Path('/state/artifacts').glob('dbt-*/*/console.log'))
            if logs:
                print(max(logs, key=lambda path: path.stat().st_mtime).read_text()[-6000:], file=sys.stderr)
            raise
    else:
        host_checks()
