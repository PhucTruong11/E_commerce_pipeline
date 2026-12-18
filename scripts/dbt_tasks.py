"""Build/test raw, Bronze, Silver, and Gold in private copies; never publish or rewrite an extract."""
from decimal import Decimal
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
RAW_SOURCES = {f'source.ecom.raw.{name}' for name in ORDER}
BRONZE_EXPECTED_PARENTS = {
    f'model.ecom.bronze_{name}': {f'source.ecom.raw.{name}'} for name in ORDER
}
BRONZE_MODELS = set(BRONZE_EXPECTED_PARENTS)
SILVER_STAGING_PARENTS = {
    'model.ecom.silver_customer': {'model.ecom.bronze_customer'},
    'model.ecom.silver_products': {'model.ecom.bronze_product'},
    'model.ecom.silver_region': {'model.ecom.bronze_region'},
    'model.ecom.silver_ecom_sales': {'model.ecom.bronze_ecom_sales'},
}
SILVER_INTERMEDIATE_PARENTS = {
    'model.ecom.int_order_lines_enriched': set(SILVER_STAGING_PARENTS),
}
SILVER_MODELS = set(SILVER_STAGING_PARENTS) | set(SILVER_INTERMEDIATE_PARENTS)
GOLD_MODELS = {
    'model.ecom.fct_order_lines',
    'model.ecom.mart_monthly_performance',
    'model.ecom.mart_product_performance',
    'model.ecom.mart_data_quality',
    'model.ecom.mart_pipeline_metadata',
}
MODELS = BRONZE_MODELS | SILVER_MODELS | GOLD_MODELS
LAYER_MODELS = {
    'bronze': BRONZE_MODELS,
    'silver': SILVER_MODELS,
    'gold': GOLD_MODELS,
}
MODEL_LAYER = {uid: layer for layer, items in LAYER_MODELS.items() for uid in items}
EXPECTED_MATERIALIZATION = {'bronze': 'view', 'silver': 'view', 'gold': 'table'}
FORBIDDEN_GOLD_PII_COLUMNS = {
    'first_name',
    'last_name',
    'email_address',
    'annual_income',
    'birth_date',
}
SELECT_TARGETS = [
    'source:raw',
    'path:models/bronze',
    'path:models/silver',
    'path:models/gold',
]


def _unique_keys(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise PipelineError('Duplicate key in project receipt/artifact')
    return result


def read_json(path):
    try:
        return json.loads(path.read_text(encoding='utf-8'), object_pairs_hook=_unique_keys)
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


def check_lineage(manifest):
    if not isinstance(manifest, dict):
        raise PipelineError('Invalid dbt manifest payload')
    nodes = manifest.get('nodes')
    sources = manifest.get('sources')
    parent_map = manifest.get('parent_map')
    child_map = manifest.get('child_map')
    if not all(isinstance(section, dict) for section in (nodes, sources, parent_map, child_map)):
        raise PipelineError('Incomplete dbt manifest sections for lineage verification')

    model_nodes = {uid: node for uid, node in nodes.items() if node.get('resource_type') == 'model'}
    if set(model_nodes) != MODELS:
        raise PipelineError('Model inventory in manifest differs from expected Bronze/Silver/Gold layers')
    if set(sources) != RAW_SOURCES:
        raise PipelineError('Unexpected raw source inventory')

    # The inventory is fixed, so checking both directions of these exact edges
    # also rejects cycles, stale child maps and mart bypasses.
    fact = 'model.ecom.fct_order_lines'
    parents = {
        **BRONZE_EXPECTED_PARENTS,
        **SILVER_STAGING_PARENTS,
        **SILVER_INTERMEDIATE_PARENTS,
        fact: set(SILVER_INTERMEDIATE_PARENTS),
        **{uid: {fact} for uid in GOLD_MODELS - {fact}},
    }
    children = {uid: set() for uid in MODELS | RAW_SOURCES}
    for uid, node in model_nodes.items():
        layer = MODEL_LAYER[uid]
        if (node.get('schema') != layer
                or node.get('config', {}).get('materialized') != EXPECTED_MATERIALIZATION[layer]):
            raise PipelineError(f'Unexpected schema or materialization for {uid}')
        if (set(node.get('depends_on', {}).get('nodes', [])) != parents[uid]
                or set(parent_map.get(uid, [])) != parents[uid]):
            raise PipelineError(f'Unexpected dbt parents for {uid}')
        for parent in parents[uid]:
            children[parent].add(uid)
    for uid, expected in children.items():
        actual = {child for child in child_map.get(uid, []) if child.startswith('model.')}
        if actual != expected:
            raise PipelineError(f'Unexpected dbt children for {uid}')

    return {
        'status': 'verified',
        'layer_counts': {
            'raw': len(RAW_SOURCES),
            'bronze': len(BRONZE_MODELS),
            'silver': len(SILVER_MODELS),
            'gold': len(GOLD_MODELS),
        },
        'models': {
            uid: {
                'name': model_nodes[uid]['name'],
                'layer': MODEL_LAYER[uid],
                'schema': model_nodes[uid]['schema'],
                'materialization': model_nodes[uid]['config']['materialized'],
                'upstream_parents': sorted(parents[uid]),
                'downstream_children': sorted(children[uid]),
            }
            for uid in sorted(MODELS)
        },
    }


def check_results(artifact, command, manifest=None):
    if manifest is None:
        manifest = read_json(artifact / 'target/manifest.json')
    output = read_json(artifact / 'target/run_results.json')
    meta = manifest.get('metadata', {})
    result_meta = output.get('metadata', {})
    for key in ('invocation_id', 'dbt_version'):
        value = meta.get(key)
        if not isinstance(value, str) or not value.strip() or value != result_meta.get(key):
            raise PipelineError(f'Missing or mismatched dbt {key}')
    if command not in ('build', 'test') or output.get('args', {}).get('which') != command:
        raise PipelineError('Unexpected dbt command in run results')

    nodes = manifest['nodes']
    allowed = MODELS | RAW_SOURCES
    tests = set()
    for uid, node in nodes.items():
        kind = node['resource_type']
        if node.get('unique_id') != uid or not uid.startswith(kind + '.'):
            raise PipelineError('Invalid dbt node identity')
        if kind == 'test':
            dependencies = set(node['depends_on']['nodes'])
            if not dependencies or not dependencies <= allowed:
                raise PipelineError('Unexpected or unattached dbt test')
            tests.add(uid)
    expected = {uid: 'pass' for uid in tests}
    if command == 'build':
        expected.update(dict.fromkeys(MODELS, 'success'))
    results = output['results']
    if (not tests or len(results) != len(expected)
            or {item['unique_id']: item['status'] for item in results} != expected):
        raise PipelineError('Incomplete or failing raw/Bronze/Silver/Gold model/test results')
    layer_models = ({layer: len(items) for layer, items in LAYER_MODELS.items()}
                    if command == 'build' else {layer: 0 for layer in LAYER_MODELS})
    return {
        'dbt_invocation_id': meta['invocation_id'],
        'dbt_version': meta['dbt_version'],
        'models': len(MODELS) if command == 'build' else 0,
        'layer_models': layer_models,
        'tests': len(tests),
    }


def _to_int(value):
    return None if value is None else int(value)


def _to_decimal(value):
    return None if value is None else Decimal(str(value))


def check_commercial_grain(conn):
    """Verify attribution independently of dbt macros, including NULL groups and orphan keys."""
    # Compare both directions with multiplicity. Return counts only, never customer data.
    expected_lines = """
        SELECT s.row_id, s.order_id, s.order_date, s.customer_id, s.product_code, s.region_code,
               nullif(trim(s.segment), '') AS segment, nullif(trim(r.country), '') AS country,
               nullif(trim(r.market), '') AS market, nullif(trim(p.product), '') AS product_name,
               nullif(trim(p.category), '') AS category, nullif(trim(p.subcategory), '') AS subcategory,
               s.quantity, s.sales, s.discount, s.profit,
               c.customer_id IS NULL, p.product_code IS NULL, r.region_code IS NULL,
               s.sales IS NULL, s.profit IS NULL, s._extraction_id, s._extracted_at, s._source_table
        FROM raw.ecom_sales s
        LEFT JOIN raw.customer c USING (customer_id)
        LEFT JOIN raw.product p USING (product_code)
        LEFT JOIN raw.region r USING (region_code)
    """
    fact = 'gold.fct_order_lines'
    compare_rows(conn, fact, expected_lines, """
        SELECT row_id, order_id, order_date, customer_id, product_code, region_code,
               segment, country, market, product_name, category, subcategory,
               quantity, sales, discount, profit,
               is_unknown_customer, is_unknown_product, is_unknown_region,
               is_missing_sales, is_missing_profit, _extraction_id, _extracted_at, _source_table
        FROM gold.fct_order_lines
    """)

    # The fact has just been checked against raw at row_id. Rebuild each roll-up
    # at its business keys; grand totals alone cannot detect swapped labels.
    for mart, dimensions in (
        ('gold.mart_monthly_performance', 'market, segment'),
        ('gold.mart_product_performance', 'product_code, product_name, category, subcategory'),
    ):
        compare_rows(conn, mart, f"""
            SELECT date_trunc('month', order_date)::DATE, {dimensions},
                   count(*), sum(quantity), sum(sales), sum(profit),
                   count(*) FILTER (WHERE sales IS NULL), count(*) FILTER (WHERE profit IS NULL),
                   min(_extraction_id), max(_extracted_at)
            FROM gold.fct_order_lines
            GROUP BY ALL
        """, f"""
            SELECT month, {dimensions}, line_count, quantity, sales, profit,
                   missing_sales_lines, missing_profit_lines, _extraction_id, _extracted_at
            FROM {mart}
        """)
        bad = conn.execute(f"""
            SELECT count(*) FROM {mart}
            WHERE profit_margin IS DISTINCT FROM
                CASE WHEN missing_sales_lines = 0 AND missing_profit_lines = 0
                     THEN profit / nullif(sales, 0) END
        """).fetchone()[0]
        if bad:
            raise PipelineError(f'Gold margin mismatch: {mart}')


def compare_rows(conn, name, expected, actual):
    missing, extra = conn.execute(f"""
        WITH expected AS ({expected}), actual AS ({actual})
        SELECT (SELECT count(*) FROM (SELECT * FROM expected EXCEPT ALL SELECT * FROM actual)),
               (SELECT count(*) FROM (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected))
    """).fetchone()
    if missing or extra:
        raise PipelineError(f'Gold grain mismatch: {name}, missing={missing}, extra={extra}')


def check_data_quality(candidate, receipt):
    if not candidate.is_file() or Path(str(candidate) + '.wal').exists():
        raise PipelineError('Built candidate must exist and be closed/checkpointed before DQ audit')
    with duckdb.connect(str(candidate), read_only=True,
                        config={'memory_limit': '512MB', 'threads': 1}) as conn:
        expected_objects = {
            'bronze': {uid.split('.')[-1] for uid in BRONZE_MODELS},
            'silver': {uid.split('.')[-1] for uid in SILVER_MODELS},
            'gold': {uid.split('.')[-1] for uid in GOLD_MODELS},
        }
        for schema, names in expected_objects.items():
            actual = {
                row[0] for row in conn.execute(
                    'SELECT table_name FROM information_schema.tables WHERE table_schema = ?',
                    [schema],
                ).fetchall()
            }
            if actual != names:
                raise PipelineError(f'Unexpected tables/views in {schema} schema')

        # Block named private fields. customer_id still links internal lines to customers.
        pii_hits = conn.execute(
            '''SELECT table_schema, table_name, column_name
               FROM information_schema.columns
               WHERE table_schema = 'gold'
                  OR (table_schema = 'silver' AND table_name = 'int_order_lines_enriched')'''
        ).fetchall()
        if any(col.lower() in FORBIDDEN_GOLD_PII_COLUMNS for _, _, col in pii_hits):
            raise PipelineError('Forbidden customer PII column detected in Gold or enriched Silver model')

        # Reconcile dimension row counts across raw -> bronze -> silver.
        dim_counts = {}
        for raw_name, bronze_name, silver_name in [
            ('customer', 'bronze_customer', 'silver_customer'),
            ('product', 'bronze_product', 'silver_products'),
            ('region', 'bronze_region', 'silver_region'),
        ]:
            counts = [
                conn.execute(f'SELECT count(*) FROM {rel}').fetchone()[0]
                for rel in (f'raw.{raw_name}', f'bronze.{bronze_name}', f'silver.{silver_name}')
            ]
            if len(set(counts)) != 1 or counts[0] != receipt['tables'][raw_name]['rows']:
                raise PipelineError(f'Dimension row count mismatch across layers: {raw_name}')
            dim_counts[raw_name] = int(counts[0])

        # Reconcile sales line counts, distinct orders, null counts, totals, and date range across layers.
        sales_relations = [
            'raw.ecom_sales',
            'bronze.bronze_ecom_sales',
            'silver.silver_ecom_sales',
            'silver.int_order_lines_enriched',
            'gold.fct_order_lines',
        ]
        line_stats = []
        for relation in sales_relations:
            row = conn.execute(f'''
                SELECT
                    count(*),
                    count(distinct order_id),
                    count(*) FILTER (WHERE sales IS NULL),
                    count(*) FILTER (WHERE profit IS NULL),
                    count(*) FILTER (WHERE discount IS NULL),
                    sum(quantity),
                    sum(sales),
                    sum(profit),
                    min(order_date),
                    max(order_date)
                FROM {relation}
            ''').fetchone()
            normalized = (
                _to_int(row[0]),
                _to_int(row[1]),
                _to_int(row[2]),
                _to_int(row[3]),
                _to_int(row[4]),
                _to_int(row[5]),
                _to_decimal(row[6]),
                _to_decimal(row[7]),
                row[8],
                row[9],
            )
            line_stats.append(normalized)
        if len(set(line_stats)) != 1:
            raise PipelineError('Sales line reconciliation mismatch across raw/Bronze/Silver/Gold layers')

        (raw_rows, raw_orders, raw_null_sales, raw_null_profit, raw_null_discount,
         raw_qty, raw_sales, raw_profit, raw_min_date, raw_max_date) = line_stats[0]

        sales_receipt = receipt['tables']['ecom_sales']
        if (raw_rows != sales_receipt['rows']
                or raw_null_sales != sales_receipt['nulls']['sales']
                or raw_null_profit != sales_receipt['nulls']['profit']
                or raw_null_discount != sales_receipt['nulls']['discount']
                or (raw_qty or 0) != int(Decimal(str(sales_receipt['sums']['quantity'])))
                or (raw_sales if raw_sales is not None else Decimal(0)) != Decimal(str(sales_receipt['sums']['sales']))
                or (raw_profit if raw_profit is not None else Decimal(0)) != Decimal(str(sales_receipt['sums']['profit']))):
            raise PipelineError('Sales totals/nulls disagree with extraction receipt')

        check_commercial_grain(conn)

        # Independently compute dynamic orphan union, unknown sales amount, and order conflict metrics from raw.
        raw_dq = conn.execute('''
            WITH joined AS (
                SELECT
                    s.order_id,
                    s.order_date,
                    s.customer_id,
                    nullif(trim(s.segment), '') AS segment,
                    s.region_code,
                    s.sales,
                    (c.customer_id IS NULL) AS is_unknown_customer,
                    (p.product_code IS NULL) AS is_unknown_product,
                    (r.region_code IS NULL) AS is_unknown_region
                FROM raw.ecom_sales AS s
                LEFT JOIN raw.customer AS c ON s.customer_id = c.customer_id
                LEFT JOIN raw.product AS p ON s.product_code = p.product_code
                LEFT JOIN raw.region AS r ON s.region_code = r.region_code
            ),
            orders AS (
                SELECT
                    order_id,
                    count(*) AS lines_n,
                    (count(distinct customer_id) <> 1
                     OR count(distinct order_date) <> 1
                     OR count(distinct segment) <> 1
                     OR count(customer_id) <> count(*)
                     OR count(order_date) <> count(*)
                     OR count(segment) <> count(*)) AS has_header_conflict,
                    (count(distinct region_code) <> 1
                     OR count(region_code) <> count(*)) AS has_region_conflict
                FROM joined
                GROUP BY order_id
            ),
            unknowns AS (
                SELECT
                    count(*) FILTER (WHERE is_unknown_customer) AS u_cust,
                    count(*) FILTER (WHERE is_unknown_product) AS u_prod,
                    count(*) FILTER (WHERE is_unknown_region) AS u_reg,
                    count(*) FILTER (WHERE is_unknown_customer OR is_unknown_product OR is_unknown_region) AS u_any,
                    CASE
                        WHEN count(*) FILTER (WHERE is_unknown_customer OR is_unknown_product OR is_unknown_region) = 0
                            THEN CAST(0 AS DECIMAL(38,2))
                        ELSE CAST(sum(sales) FILTER (WHERE is_unknown_customer OR is_unknown_product OR is_unknown_region) AS DECIMAL(38,2))
                    END AS u_sales
                FROM joined
            ),
            conflicts AS (
                SELECT
                    count(*) FILTER (WHERE has_header_conflict) AS hc_orders,
                    coalesce(sum(lines_n) FILTER (WHERE has_header_conflict), 0) AS hc_lines,
                    count(*) FILTER (WHERE has_region_conflict) AS rc_orders,
                    coalesce(sum(lines_n) FILTER (WHERE has_region_conflict), 0) AS rc_lines
                FROM orders
            )
            SELECT
                u.u_cust, u.u_prod, u.u_reg, u.u_any, u.u_sales,
                c.hc_orders, c.hc_lines, c.rc_orders, c.rc_lines
            FROM unknowns AS u
            CROSS JOIN conflicts AS c
        ''').fetchone()
        (exp_u_cust, exp_u_prod, exp_u_reg, exp_u_any, exp_u_sales,
         exp_hc_orders, exp_hc_lines, exp_rc_orders, exp_rc_lines) = (
            _to_int(raw_dq[0]), _to_int(raw_dq[1]), _to_int(raw_dq[2]), _to_int(raw_dq[3]),
            _to_decimal(raw_dq[4]), _to_int(raw_dq[5]), _to_int(raw_dq[6]),
            _to_int(raw_dq[7]), _to_int(raw_dq[8]),
        )
        orphans = receipt['orphan_counts']
        if (exp_u_cust != orphans['customer_id']
                or exp_u_prod != orphans['product_code']
                or exp_u_reg != orphans['region_code']):
            raise PipelineError('Raw orphan lookup counts disagree with extraction receipt')

        dq_rows = conn.execute('''
            SELECT
                extraction_id,
                sales_line_count,
                distinct_order_count,
                unknown_customer_line_count,
                unknown_product_line_count,
                unknown_region_line_count,
                any_unknown_dimension_line_count,
                missing_sales_line_count,
                missing_profit_line_count,
                missing_discount_line_count,
                unknown_sales_amount,
                order_header_conflict_order_count,
                order_header_conflict_line_count,
                order_region_conflict_order_count,
                order_region_conflict_line_count
            FROM gold.mart_data_quality
        ''').fetchall()
        if len(dq_rows) != 1:
            raise PipelineError('gold.mart_data_quality must have exactly one row')
        dq = dq_rows[0]
        dq_bad_ts = conn.execute(
            'SELECT count(*) FROM gold.mart_data_quality WHERE _extracted_at IS DISTINCT FROM ?::TIMESTAMPTZ',
            [receipt['extracted_at']],
        ).fetchone()[0]
        expected_dq = (
            receipt['extraction_id'],
            raw_rows,
            raw_orders,
            orphans['customer_id'],
            orphans['product_code'],
            orphans['region_code'],
            exp_u_any,
            raw_null_sales,
            raw_null_profit,
            raw_null_discount,
            exp_u_sales,
            exp_hc_orders,
            exp_hc_lines,
            exp_rc_orders,
            exp_rc_lines,
        )
        actual_dq = (
            dq[0],
            _to_int(dq[1]), _to_int(dq[2]), _to_int(dq[3]), _to_int(dq[4]),
            _to_int(dq[5]), _to_int(dq[6]), _to_int(dq[7]), _to_int(dq[8]),
            _to_int(dq[9]), _to_decimal(dq[10]), _to_int(dq[11]), _to_int(dq[12]),
            _to_int(dq[13]), _to_int(dq[14]),
        )
        if dq_bad_ts or actual_dq != expected_dq:
            raise PipelineError('gold.mart_data_quality disagrees with raw/receipt reconciliation')
        if not (max(exp_u_cust, exp_u_prod, exp_u_reg) <= exp_u_any <= exp_u_cust + exp_u_prod + exp_u_reg):
            raise PipelineError('Invalid overlapping orphan union bounds in gold.mart_data_quality')

        meta_rows = conn.execute('''
            SELECT
                extraction_id,
                min_order_date,
                max_order_date,
                sales_line_count,
                distinct_order_count,
                built_at
            FROM gold.mart_pipeline_metadata
        ''').fetchall()
        if len(meta_rows) != 1:
            raise PipelineError('gold.mart_pipeline_metadata must have exactly one row')
        meta = meta_rows[0]
        meta_bad_ts = conn.execute(
            'SELECT count(*) FROM gold.mart_pipeline_metadata WHERE source_snapshot_at IS DISTINCT FROM ?::TIMESTAMPTZ',
            [receipt['extracted_at']],
        ).fetchone()[0]
        if (meta_bad_ts
                or meta[0] != receipt['extraction_id']
                or meta[1] != raw_min_date
                or meta[2] != raw_max_date
                or _to_int(meta[3]) != raw_rows
                or _to_int(meta[4]) != raw_orders
                or meta[5] is None):
            raise PipelineError('gold.mart_pipeline_metadata disagrees with extraction receipt/facts')

    return {
        'status': 'passed',
        'gold_pii_columns_detected': 0,
        'reconciled_grains': ['row_id', 'month/market/segment', 'month/product_code'],
        'dimension_counts': dim_counts,
        'sales_line_count': raw_rows,
        'distinct_order_count': raw_orders,
        'min_order_date': raw_min_date,
        'max_order_date': raw_max_date,
        'totals': {
            'quantity': raw_qty,
            'sales': raw_sales,
            'profit': raw_profit,
        },
        'missing_counts': {
            'sales': raw_null_sales,
            'profit': raw_null_profit,
            'discount': raw_null_discount,
        },
        'orphan_coverage': {
            'customer_id': exp_u_cust,
            'product_code': exp_u_prod,
            'region_code': exp_u_reg,
            'any_unknown_dimension_lines': exp_u_any,
            'unknown_sales_amount': exp_u_sales,
        },
        'order_conflicts': {
            'header_conflict_orders': exp_hc_orders,
            'header_conflict_lines': exp_hc_lines,
            'region_conflict_orders': exp_rc_orders,
            'region_conflict_lines': exp_rc_lines,
        },
    }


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
                    '--select', *SELECT_TARGETS, '--indirect-selection', 'eager'],
                    env=env, stdout=output, stderr=subprocess.STDOUT, timeout=300, check=False)
            if result.returncode:
                raise PipelineError(f'dbt {command} failed; inspect private artifacts: {artifact}')
            manifest = read_json(artifact / 'target/manifest.json')
            report.update(check_results(artifact, command, manifest))
            lineage = check_lineage(manifest)
            lineage['dbt_invocation_id'] = report['dbt_invocation_id']
            lineage_path = artifact / 'lineage.json'
            lineage_path.write_text(json_text(lineage) + '\n')
            check_snapshot(candidate, receipt)
            dq = check_data_quality(candidate, receipt)
            dq['lineage_status'] = lineage['status']
            dq['layer_models'] = report['layer_models']
            dq['test_count'] = report['tests']
            report['lineage'] = {
                'status': lineage['status'],
                'artifact': str(lineage_path),
                'layer_counts': lineage['layer_counts'],
            }
            report['data_quality'] = dq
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
