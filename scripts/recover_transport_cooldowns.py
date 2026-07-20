"""Clear account cooldowns caused by a confirmed shared ConnectTimeout window."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
for candidate in (ROOT, Path("/app")):
    if candidate.exists() and str(candidate) not in sys.path:
        sys.path.insert(0, str(candidate))


def main() -> int:
    from grok2api.pool.account_pool import clear_account_cooldown
    from grok2api.store.pg import connection

    parser = argparse.ArgumentParser()
    parser.add_argument("--since", required=True, help="ISO-8601 timestamptz lower bound")
    parser.add_argument("--until", required=True, help="ISO-8601 timestamptz upper bound")
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    with connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT account_id
                FROM account_pool
                WHERE pool_status = 'cooldown'
                  AND cooldown_code = 'http_502'
                  AND coalesce(last_error, '') = ''
                  AND extra->>'last_status_code' = '502'
                  AND updated_at >= %s::timestamptz
                  AND updated_at < %s::timestamptz
                ORDER BY updated_at, account_id
                """,
                (args.since, args.until),
            )
            account_ids = [str(row[0]) for row in (cur.fetchall() or [])]
    cleared = 0
    errors = 0
    if args.apply:
        for account_id in account_ids:
            try:
                if clear_account_cooldown(account_id) is not None:
                    cleared += 1
            except Exception:
                errors += 1
    print(
        json.dumps(
            {
                "matched": len(account_ids),
                "applied": bool(args.apply),
                "cleared": cleared,
                "errors": errors,
            },
            separators=(",", ":"),
        )
    )
    return 1 if errors else 0


if __name__ == "__main__":
    raise SystemExit(main())
