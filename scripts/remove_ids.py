"""Remove a given list of external listings in Cord (manual re-checks, e.g. the Manual check tab).
Usage: LISTING_IDS="1,2,3" python scripts/remove_ids.py
Removes in batches with the same bulk-delete the expiry check uses, then re-reads the external listings
and prints which ids are still live (should be none)."""
import os
import re
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import cord_api  # noqa: E402

BATCH = 50
MAX_IDS = 600

ids = [int(x) for x in re.split(r"[\s,]+", os.environ.get("LISTING_IDS", "").strip()) if x]
if not ids:
    sys.exit("No listing ids given.")
if len(ids) > MAX_IDS:
    sys.exit(f"{len(ids)} ids is more than the limit of {MAX_IDS}; nothing removed.")
ids = sorted(set(ids))

session = cord_api.login()
live_before = {int(r["listingID"]) for r in cord_api.get_external_listings(session)
               if r.get("listingID")}
todo = [i for i in ids if i in live_before]
print(f"{len(ids)} ids given, {len(todo)} still live external listings, {len(ids) - len(todo)} already gone.")

failed = []
for n in range(0, len(todo), BATCH):
    batch = todo[n:n + BATCH]
    status = cord_api.bulk_delete(session, batch)
    print(f"batch {n // BATCH + 1}: {len(batch)} ids -> HTTP {status}")
    if not 200 <= status < 300:
        failed += batch

live_after = {int(r["listingID"]) for r in cord_api.get_external_listings(session)
              if r.get("listingID")}
still = [i for i in todo if i in live_after]
print(f"Removed: {len(todo) - len(still)}. Still live after removal: {len(still)} {still}")
if failed or still:
    sys.exit(1)
