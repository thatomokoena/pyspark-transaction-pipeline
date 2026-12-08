"""Assert MinIO (or local warehouse override) table row counts.

Used by make e2e / gate runs so state is checked by assertions, not by eye.
Exit 0 on pass, non-zero on failure. Prints one RESULT line per check.
"""

from __future__ import annotations

import argparse
import sys

from delta.tables import DeltaTable

from shared.storage.paths import resolve_layer_paths
from shared.utils.spark import create_spark


def _count(spark, uri: str) -> int:
    if not DeltaTable.isDeltaTable(spark, uri):
        return -1
    return spark.read.format("delta").load(uri).count()


def _list_ndjson(spark, bronze_root: str) -> list[str]:
    conf = spark._jsc.hadoopConfiguration()
    root = spark._jvm.org.apache.hadoop.fs.Path(bronze_root)
    fs = root.getFileSystem(conf)
    if not fs.exists(root):
        return []
    it = fs.listFiles(root, True)
    out: list[str] = []
    while it.hasNext():
        status = it.next()
        path = status.getPath().toString()
        if path.endswith(".ndjson"):
            out.append(path)
    return out


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--warehouse",
        default=None,
        help="Local warehouse override. Default: MinIO s3a:// layer paths.",
    )
    parser.add_argument("--clean", type=int, default=10)
    parser.add_argument("--quarantine", type=int, default=6)
    parser.add_argument("--manifest", type=int, default=3)
    parser.add_argument(
        "--require-bronze-ndjson",
        type=int,
        default=3,
        help="Minimum .ndjson objects under bronze dataset=transaction",
    )
    parser.add_argument(
        "--require-recon",
        action="store_true",
        help="Also assert reconciliation_log exists with one passing row per SUCCESS file",
    )
    args = parser.parse_args()

    paths = resolve_layer_paths(args.warehouse)
    spark = create_spark("check_state")
    spark.sparkContext.setLogLevel("ERROR")
    failures: list[str] = []

    try:
        expected = {
            "transactions_clean": (paths["clean"], args.clean),
            "transactions_quarantine": (paths["quarantine"], args.quarantine),
            "file_processing_manifest": (paths["manifest"], args.manifest),
        }
        for label, (uri, want) in expected.items():
            got = _count(spark, uri)
            ok = got == want
            print(f"RESULT {label}: got={got} want={want} uri={uri} {'PASS' if ok else 'FAIL'}")
            if not ok:
                failures.append(f"{label}: got {got}, want {want}")

        gold_ok = DeltaTable.isDeltaTable(spark, paths["gold"])
        print(
            f"RESULT transactions_gold: exists={gold_ok} uri={paths['gold']} "
            f"{'PASS' if gold_ok else 'FAIL'}"
        )
        if not gold_ok:
            failures.append("transactions_gold missing")

        ndjson = _list_ndjson(spark, paths["bronze_root"])
        ok_b = len(ndjson) >= args.require_bronze_ndjson
        print(
            f"RESULT bronze_ndjson: count={len(ndjson)} want>={args.require_bronze_ndjson} "
            f"{'PASS' if ok_b else 'FAIL'}"
        )
        for path in ndjson:
            print(f"  ndjson={path}")
            if "_delta_log" in path:
                failures.append(f"bronze looks like Delta: {path}")
                ok_b = False
        if not ok_b:
            failures.append(f"bronze_ndjson: count={len(ndjson)}")

        if args.require_recon:
            recon_uri = paths["reconciliation"]
            if not DeltaTable.isDeltaTable(spark, recon_uri):
                print("RESULT reconciliation_log: missing FAIL")
                failures.append("reconciliation_log missing")
            else:
                df = spark.read.format("delta").load(recon_uri)
                total = df.count()
                failed = df.filter("status != 'PASS'").count()
                ok = total >= args.manifest and failed == 0
                print(
                    f"RESULT reconciliation_log: rows={total} failing={failed} "
                    f"{'PASS' if ok else 'FAIL'}"
                )
                if not ok:
                    failures.append(f"reconciliation_log: rows={total} failing={failed}")
    finally:
        spark.stop()

    if failures:
        print(f"STATE_CHECK FAILED: {'; '.join(failures)}")
        return 1
    print("STATE_CHECK PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(main())
