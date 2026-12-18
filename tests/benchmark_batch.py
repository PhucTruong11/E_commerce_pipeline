"""Measure DuckDB batch writes only, using the pre-change writer as a reference."""
from datetime import date, datetime, timezone
from decimal import Decimal
from statistics import median
from time import perf_counter

import duckdb

from ingestion.loaders.postgres_to_duckdb import candidate_stats, create_raw, write_batch


def reference(conn, table, rows, extraction_id, stamp):
    values = [row + (extraction_id, stamp, 'e_commerce.ecom_sales') for row in rows]
    conn.executemany('INSERT INTO raw.ecom_sales VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)', values)


def measure(writer, rows):
    stamp = datetime(2026, 1, 1, tzinfo=timezone.utc)
    with duckdb.connect(config={'threads': 1, 'memory_limit': '512MB'}) as conn:
        create_raw(conn)
        conn.execute('begin')
        start = perf_counter()
        for index in range(0, len(rows), 1000):
            writer(conn, 'ecom_sales', rows[index:index + 1000], 'a' * 32, stamp)
        conn.execute('commit')
        elapsed_ms = (perf_counter() - start) * 1000
        return elapsed_ms, candidate_stats(conn, 'ecom_sales')


def main():
    rows = [(f'L{i:05}', f'O{i // 3}', date(2025, 3, 1), 'C', '  A ', 'R', 'P', 1,
             Decimal('9007199254740992.01') if i % 3 else None, Decimal('0.212332'), Decimal('-1.20'))
            for i in range(5000)]
    timings = {reference: [], write_batch: []}
    expected = None
    for trial in range(6):
        for writer in (timings if trial % 2 == 0 else reversed(timings)):
            elapsed_ms, stats = measure(writer, rows)
            if expected is None:
                expected = stats
            if stats != expected:
                raise AssertionError('Row counts, nulls, totals or ordered value hash differ')
            if trial:
                timings[writer].append(round(elapsed_ms, 2))
    print('DuckDB', duckdb.__version__, 'rows', len(rows), 'sha256', expected['sha256'])
    for writer, times in timings.items():
        print(writer.__name__, 'ms', times, 'median', median(times))


if __name__ == '__main__':
    main()
