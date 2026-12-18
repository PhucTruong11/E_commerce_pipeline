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
            # Loading raw must leave all dbt-owned layers for dbt to build.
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
    checks.update(silver_gold_checks(owner_sql, reader))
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
    assert built['status'] == 'success' and built['models'] == 14 and built['tests'] > 0
    assert built['layer_models'] == {'bronze': 4, 'silver': 5, 'gold': 5}
    assert built['lineage']['status'] == 'verified'
    assert (Path(built['artifacts']) / 'lineage.json').is_file()
    assert built['data_quality']['status'] == 'passed'
    assert built['data_quality']['gold_pii_columns_detected'] == 0
    assert Path(built['candidate']) != raw
    tested = dbt_tasks.run_dbt('test', extraction_id)
    assert tested['status'] == 'success' and tested['models'] == 0
    assert tested['tests'] == built['tests']
    assert tested['lineage']['status'] == 'verified'
    assert (Path(tested['artifacts']) / 'lineage.json').is_file()
    with duckdb.connect(built['candidate'], read_only=True) as conn:
        assert conn.execute('SELECT count(*) FROM bronze.bronze_ecom_sales').fetchone() == (2,)
        assert conn.execute('SELECT count(*) FROM gold.fct_order_lines').fetchone() == (2,)
        assert conn.execute(
            "SELECT count(*) FROM information_schema.schemata WHERE schema_name IN ('bronze','silver','gold')"
        ).fetchone() == (3,)
        dq_row = conn.execute('''
            SELECT unknown_customer_line_count, unknown_product_line_count, unknown_region_line_count,
                   any_unknown_dimension_line_count, order_header_conflict_order_count,
                   order_header_conflict_line_count
            FROM gold.mart_data_quality
        ''').fetchone()
        assert dq_row == (0, 1, 1, 1, 0, 0)
    checks['dbt_build_test_and_orphan_preservation'] = 'passed'

    empty_run = Path('/tmp/empty-dbt-results')
    (empty_run / 'target').mkdir(parents=True)
    shutil.copyfile(Path(tested['artifacts']) / 'target/manifest.json', empty_run / 'target/manifest.json')
    empty_output = json.loads((Path(tested['artifacts']) / 'target/run_results.json').read_text())
    empty_output['results'] = []
    (empty_run / 'target/run_results.json').write_text(json.dumps(empty_output))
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


def silver_gold_checks(owner_sql, reader_password_file):
    import copy
    from datetime import date
    from decimal import Decimal
    import shutil
    from unittest.mock import patch
    import duckdb
    from ingestion.loaders import postgres_to_duckdb as loader
    from ingestion.runtime import PipelineError
    from scripts import dbt_tasks

    checks = {}

    # Seed synthetic edge cases directly into disposable fixture PostgreSQL:
    # - whitespace/blank labels vs untouched & mixed-case IDs
    # - accented product label
    # - NULL sales, NULL profit, NULL discount, and zero-sales denominator
    # - overlapping orphans (S2) + customer-only orphan (S8)
    # - order header conflicts: blank segment (O4) + multi-customer/region order (O6)
    owner_sql(
        """INSERT INTO e_commerce.customer VALUES
           ('C3', 'Cara', 'Synthetic', '1992-05-05', '  M  ', '   ', 'cara@example.test', 3000.00, ' Grad ', '   ', ' Y '),
           ('c_Mixed', 'Dan', 'Synthetic', '1993-06-06', 'S', 'M', 'dan@example.test', 4000.00, 'School', 'Dev', 'N')"""
    )
    owner_sql(
        """INSERT INTO e_commerce.product VALUES
           ('P2', '  Widget Pro  ', '   ', '  Sub Cat  '),
           ('p_Mixed', 'Café Öl', 'Special', 'Accents')"""
    )
    owner_sql(
        """INSERT INTO e_commerce.region VALUES
           ('R2', '  Austin  ', '   ', ' USA ', 30.267153, -97.743057, ' South ', '  USCA  ')"""
    )
    owner_sql(
        """INSERT INTO e_commerce.ecom_sales VALUES
           ('S3', 'O3', '2024-01-15', 'C3', '  Consumer  ', 'R2', 'P2', 3, NULL, 0.050000, 10.00),
           ('S4', 'O4', '2024-02-01', 'C1', '   ', 'R2', 'P2', 1, 50.00, 0.000000, NULL),
           ('S5', 'O5', '2024-03-01', 'c_Mixed', 'ZeroDenom', 'R2', 'p_Mixed', 2, 0.00, 0.000000, 5.00),
           ('S6', 'O6', '2024-04-01', 'C1', 'ConflictSeg', 'R1', 'P1', 1, 40.00, 0.000000, 10.00),
           ('S7', 'O6', '2024-04-01', 'C2', 'ConflictSeg', 'R2', 'P1', 1, 60.00, 0.000000, 15.00),
           ('S8', 'O7', '2024-04-02', 'UNKNOWN_CUST', 'ConflictSeg', 'R1', 'P1', 1, 25.00, NULL, 5.00)"""
    )

    with patch.dict(os.environ, PGUSER='ecom_reader', PG_PASSWORD_FILE=str(reader_password_file)):
        edge_snap = loader.extract()
    edge_id = edge_snap['extraction_id']
    edge_receipt = json.loads(Path(edge_snap['receipt']).read_text())

    edge_built = dbt_tasks.run_dbt('build', edge_id)
    assert edge_built['status'] == 'success' and edge_built['models'] == 14
    edge_tested = dbt_tasks.run_dbt('test', edge_id)
    assert edge_tested['status'] == 'success' and edge_tested['tests'] == edge_built['tests']

    latest = Path('/state/artifacts/dbt-build') / (edge_id + '.json')
    last_good = latest.read_bytes()

    with duckdb.connect(edge_built['candidate'], read_only=True) as conn:
        # 1. Blank/whitespace label normalization in Silver while raw/Bronze and IDs stay untouched.
        assert conn.execute("SELECT product, category FROM bronze.bronze_product WHERE product_code='P2'").fetchone() == (
            '  Widget Pro  ', '   '
        )
        assert conn.execute(
            "SELECT product_code, product_name, category, subcategory FROM silver.silver_products WHERE product_code IN ('P2','p_Mixed') ORDER BY product_code"
        ).fetchall() == [
            ('P2', 'Widget Pro', None, 'Sub Cat'),
            ('p_Mixed', 'Café Öl', 'Special', 'Accents'),
        ]
        assert conn.execute(
            "SELECT customer_id, marital_status, gender, education_level, occupation, home_owner FROM silver.silver_customer WHERE customer_id IN ('C3','c_Mixed') ORDER BY customer_id"
        ).fetchall() == [
            ('C3', 'M', None, 'Grad', None, 'Y'),
            ('c_Mixed', 'S', 'M', 'School', 'Dev', 'N'),
        ]
        assert conn.execute(
            "SELECT region_code, city, state, country, country_latitude, country_longitude, region, market FROM silver.silver_region WHERE region_code='R2'"
        ).fetchone() == (
            'R2', 'Austin', None, 'USA', Decimal('30.267153'), Decimal('-97.743057'), 'South', 'USCA'
        )
        assert conn.execute(
            "SELECT row_id, segment FROM silver.silver_ecom_sales WHERE row_id IN ('S3','S4') ORDER BY row_id"
        ).fetchall() == [('S3', 'Consumer'), ('S4', None)]
        checks['silver_blank_whitespace_normalization_and_untouched_ids'] = 'passed'

        # 2. Orphan preservation, overlap-safe union, missing-money counts, and profit_margin guards.
        dq = conn.execute('''
            SELECT sales_line_count, distinct_order_count,
                   unknown_customer_line_count, unknown_product_line_count, unknown_region_line_count,
                   any_unknown_dimension_line_count, missing_sales_line_count, missing_profit_line_count,
                   missing_discount_line_count, unknown_sales_amount,
                   order_header_conflict_order_count, order_header_conflict_line_count,
                   order_region_conflict_order_count, order_region_conflict_line_count
            FROM gold.mart_data_quality
        ''').fetchone()
        assert dq == (8, 7, 1, 1, 1, 2, 1, 1, 1, Decimal('36.50'), 2, 3, 1, 2)

        monthly = {
            (row[0], row[1], row[2]): row[3:]
            for row in conn.execute('''
                SELECT month, market, segment, line_count, sales, profit,
                       missing_sales_lines, missing_profit_lines, profit_margin
                FROM gold.mart_monthly_performance
            ''').fetchall()
        }
        # Missing sales -> NULL margin
        assert monthly[(date(2024, 1, 1), 'USCA', 'Consumer')] == (1, None, Decimal('10.00'), 1, 0, None)
        # Missing profit + NULL normalized segment bucket -> NULL margin
        assert monthly[(date(2024, 2, 1), 'USCA', None)] == (1, Decimal('50.00'), None, 0, 1, None)
        # Zero-sales denominator -> complete money but NULL margin (never Infinity or 0%)
        assert monthly[(date(2024, 3, 1), 'USCA', 'ZeroDenom')] == (1, Decimal('0.00'), Decimal('5.00'), 0, 0, None)
        # Complete non-zero bucket -> exact ratio of sums (S6 + S8: profit=15, sales=65)
        complete = monthly[(date(2024, 4, 1), 'Test market', 'ConflictSeg')]
        assert complete[:5] == (2, Decimal('65.00'), Decimal('15.00'), 0, 0)
        assert abs(complete[5] - (15.0 / 65.0)) < 1e-12

        products = {
            (row[0], row[1]): row[2:]
            for row in conn.execute('''
                SELECT month, product_code, sales, profit, missing_sales_lines, missing_profit_lines, profit_margin
                FROM gold.mart_product_performance
            ''').fetchall()
        }
        assert products[(date(2024, 1, 1), 'P2')][4] is None
        assert products[(date(2024, 2, 1), 'P2')][4] is None
        assert products[(date(2024, 3, 1), 'p_Mixed')] == (Decimal('0.00'), Decimal('5.00'), 0, 0, None)

        meta = conn.execute('''
            SELECT extraction_id, min_order_date, max_order_date, sales_line_count, distinct_order_count
            FROM gold.mart_pipeline_metadata
        ''').fetchone()
        assert meta == (edge_id, date(2024, 1, 1), date(2024, 4, 2), 8, 7)
        checks['gold_orphan_union_missing_money_and_margin_guards'] = 'passed'
        checks['gold_dynamic_order_header_and_region_conflict_detection'] = 'passed'

    def rejected(command, project_dir):
        with patch.object(dbt_tasks, 'PROJECT_DIR', project_dir):
            try:
                dbt_tasks.run_dbt(command, edge_id)
            except PipelineError:
                return
        raise AssertionError(f'Invalid {command} mutation was accepted')

    sg_bad = Path('/tmp/dbt-sg-negative')
    shutil.copytree('/app/dbt', sg_bad, ignore=shutil.ignore_patterns('logs', 'target', 'dbt_packages'))

    # 3. Duplicate dimension key in Silver -> fails uniqueness / prevents fan-out.
    sp_path = sg_bad / 'models/silver/silver_products.sql'
    sp_orig = sp_path.read_text()
    sp_path.write_text(sp_orig + "\nunion all\n" + sp_orig + "\nwhere product_code = 'P1'\n")
    rejected('build', sg_bad)
    assert latest.read_bytes() == last_good
    sp_path.write_text(sp_orig)
    checks['silver_duplicate_dimension_key_rejected'] = 'passed'

    # 4. Totals & projection tampering in Gold + code hash mismatch on DbtTest.
    fct_path = sg_bad / 'models/gold/fct_order_lines.sql'
    fct_orig = fct_path.read_text()
    fct_path.write_text(
        fct_orig.replace(
            '    profit,',
            "    profit + case when row_id = 'S1' then cast(1 as decimal(20,2)) when row_id = 'S2' then cast(-1 as decimal(20,2)) else cast(0 as decimal(20,2)) end as profit,",
        )
    )
    rejected('test', sg_bad)
    rejected('build', sg_bad)
    assert latest.read_bytes() == last_good
    fct_path.write_text(fct_orig)

    mart_path = sg_bad / 'models/gold/mart_monthly_performance.sql'
    mart_orig = mart_path.read_text()
    mart_path.write_text(
        mart_orig.replace('cast(sum(sales) as decimal(38,2)) as sales,', 'cast(sum(sales) + 1 as decimal(38,2)) as sales,')
    )
    rejected('build', sg_bad)
    assert latest.read_bytes() == last_good
    mart_path.write_text(mart_orig)
    checks['gold_totals_and_projection_tampering_rejected'] = 'passed'

    # 5. Lineage bypass & cycle guards (real dbt build bypass + manifest unit cases).
    meta_path = sg_bad / 'models/gold/mart_pipeline_metadata.sql'
    meta_orig = meta_path.read_text()
    meta_path.write_text(meta_orig.replace("ref('fct_order_lines')", "ref('bronze_ecom_sales')"))
    rejected('build', sg_bad)
    assert latest.read_bytes() == last_good
    meta_path.write_text(meta_orig)

    base_manifest = json.loads((Path(edge_built['artifacts']) / 'target/manifest.json').read_text())
    assert dbt_tasks.check_lineage(base_manifest)['status'] == 'verified'

    # Manifest negative mutations: Gold->Raw, Silver->Raw, cycle, orphan model.
    def expect_lineage_error(mutated):
        try:
            dbt_tasks.check_lineage(mutated)
        except PipelineError:
            return
        raise AssertionError('Invalid lineage manifest was accepted')

    m_gold_raw = copy.deepcopy(base_manifest)
    m_gold_raw['nodes']['model.ecom.fct_order_lines']['depends_on']['nodes'] = ['source.ecom.raw.ecom_sales']
    m_gold_raw['parent_map']['model.ecom.fct_order_lines'] = ['source.ecom.raw.ecom_sales']
    expect_lineage_error(m_gold_raw)

    m_silver_raw = copy.deepcopy(base_manifest)
    m_silver_raw['nodes']['model.ecom.silver_products']['depends_on']['nodes'] = ['source.ecom.raw.product']
    m_silver_raw['parent_map']['model.ecom.silver_products'] = ['source.ecom.raw.product']
    expect_lineage_error(m_silver_raw)

    m_cycle = copy.deepcopy(base_manifest)
    m_cycle['nodes']['model.ecom.mart_monthly_performance']['depends_on']['nodes'].append('model.ecom.mart_product_performance')
    m_cycle['parent_map']['model.ecom.mart_monthly_performance'].append('model.ecom.mart_product_performance')
    m_cycle['nodes']['model.ecom.mart_product_performance']['depends_on']['nodes'].append('model.ecom.mart_monthly_performance')
    m_cycle['parent_map']['model.ecom.mart_product_performance'].append('model.ecom.mart_monthly_performance')
    expect_lineage_error(m_cycle)

    m_orphan = copy.deepcopy(base_manifest)
    m_orphan['nodes']['model.ecom.stray_model'] = {
        'resource_type': 'model',
        'name': 'stray_model',
        'schema': 'gold',
        'config': {'materialized': 'table'},
        'depends_on': {'nodes': ['model.ecom.fct_order_lines']},
    }
    m_orphan['parent_map']['model.ecom.stray_model'] = ['model.ecom.fct_order_lines']
    expect_lineage_error(m_orphan)
    checks['lineage_bypass_and_cycle_guards'] = 'passed'

    # 6. Independent read-only DQ guards: Gold PII column & tampered DQ counter.
    pii_copy = Path('/tmp/dq-pii-tamper.duckdb')
    shutil.copyfile(edge_built['candidate'], pii_copy)
    with duckdb.connect(str(pii_copy)) as conn:
        conn.execute('ALTER TABLE gold.fct_order_lines ADD COLUMN email_address VARCHAR')
    try:
        dbt_tasks.check_data_quality(pii_copy, edge_receipt)
    except PipelineError:
        pass
    else:
        raise AssertionError('Gold PII column was accepted by check_data_quality')

    count_copy = Path('/tmp/dq-count-tamper.duckdb')
    shutil.copyfile(edge_built['candidate'], count_copy)
    with duckdb.connect(str(count_copy)) as conn:
        conn.execute('UPDATE gold.mart_data_quality SET unknown_product_line_count = 99')
    try:
        dbt_tasks.check_data_quality(count_copy, edge_receipt)
    except PipelineError:
        pass
    else:
        raise AssertionError('Tampered gold.mart_data_quality count was accepted')
    checks['gold_pii_and_dq_tampering_guards'] = 'passed'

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
            '--tmpfs','/state/artifacts:size=134217728,uid=10001,gid=10001,mode=0770',
            '--mount',f'type=bind,source={Path(__file__).resolve()},target=/test_ingestion.py,readonly',
            '--mount',f'type=bind,source={Path(__file__).resolve().parents[2] / "config/profiles.example.yml"},target=/app/config/profiles.yml,readonly',
            '-e','ECOM_FIXTURE_CHILD=1','-e',f'PGHOST={name}-pg','-e','PGDATABASE=ecom_source_dev','-e','PGSSLMODE=disable',
            '--entrypoint','python','ecom-runtime:local-v1','/test_ingestion.py',timeout=480)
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
