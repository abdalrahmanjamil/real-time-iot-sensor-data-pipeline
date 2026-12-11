"""Run a sqlcmd-style script (GO batches, $(VAR) variables) against Synapse
serverless SQL with pymssql. Used inside the Superset container on the VM.

  python apply_sql.py --server <ws>-ondemand.sql.azuresynapse.net --database master \
      --user sqladminuser --password-env SYNAPSE_ADMIN_PASSWORD \
      --file 01_master.sql --var READER_PASSWORD=...
"""

import argparse
import os
import re
import sys

import pymssql


def batches(text, variables):
    for name, value in variables.items():
        text = text.replace(f"$({name})", value)
    missing = re.findall(r"\$\(([A-Z_]+)\)", text)
    if missing:
        sys.exit(f"Missing variables: {', '.join(sorted(set(missing)))}")
    for batch in re.split(r"^\s*GO\s*$", text, flags=re.MULTILINE | re.IGNORECASE):
        if batch.strip():
            yield batch


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", required=True)
    parser.add_argument("--database", required=True)
    parser.add_argument("--user", required=True)
    parser.add_argument("--password-env", required=True)
    parser.add_argument("--file", required=True)
    parser.add_argument("--var", action="append", default=[], help="NAME=value")
    args = parser.parse_args()

    variables = dict(item.split("=", 1) for item in args.var)
    with open(args.file, encoding="utf-8") as handle:
        script = handle.read()

    connection = pymssql.connect(
        server=args.server,
        user=args.user,
        password=os.environ[args.password_env],
        database=args.database,
        port=1433,
        autocommit=True,
        login_timeout=60,
    )
    cursor = connection.cursor()
    for number, batch in enumerate(batches(script, variables), start=1):
        cursor.execute(batch)
        print(f"{args.file}: batch {number} OK")
    connection.close()


if __name__ == "__main__":
    main()
