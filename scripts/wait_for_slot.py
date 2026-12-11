"""Wait until the slot's start time (UK time), then print the run date.

GitHub starts scheduled runs late (up to ~5.5h seen), so the crons fire
~4h early and this script holds the run until the window opens. If GitHub
was so late that the window has already opened, it starts straight away.

A backup cron that GitHub starts very late lands before the NEXT window and
would take that window's place (11 Dec 2026: the 10 Dec midday backup started
at 00:13 UK, waited 5.5h, ran as the 11 Dec midday from 05:43 to 10:30 and kept
the real 03:00 run queued behind it until 10:30). So a scheduled run that
starts more than MAX_EARLY before its window is stale: it writes too_late=true
and the workflow skips it. Runs started by hand or by cron-job.org never are.

Usage: python wait_for_slot.py <morning|midday|now>
Writes run_date=YYYY-MM-DD and slot=<slot> to $GITHUB_OUTPUT.
"""
import os
import sys
import time
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

LONDON = ZoneInfo("Europe/London")
SLOT_START_HOUR = {"morning": 3, "midday": 12}
MAX_WAIT = timedelta(hours=5, minutes=30)
# On time, the backup crons fire about 4h45m (winter) / 3h45m (summer) before
# their window. Anything earlier than this is a late run of the previous window.
MAX_EARLY = timedelta(hours=8)


def target_for(slot, now):
    hour = SLOT_START_HOUR[slot]
    target = now.replace(hour=hour, minute=0, second=0, microsecond=0)
    # The morning cron fires the evening before, so its window is tomorrow.
    if slot == "morning" and now.hour >= 12:
        target += timedelta(days=1)
    return target


def is_too_late(slot, now, scheduled):
    """True for a scheduled backup run that started so late it is before the next window."""
    if not scheduled or slot not in SLOT_START_HOUR:
        return False
    return target_for(slot, now) - now > MAX_EARLY


def main():
    slot = (sys.argv[1] if len(sys.argv) > 1 else "now").strip() or "now"
    now = datetime.now(LONDON)
    scheduled = os.environ.get("EVENT_NAME", "") == "schedule"

    if is_too_late(slot, now, scheduled):
        target = target_for(slot, now)
        print(f"Now {now:%Y-%m-%d %H:%M} UK. This {slot} backup run started too late: the next {slot} window "
              f"is {target:%Y-%m-%d %H:%M} UK, more than {MAX_EARLY} away. Skipping it, the outside timer covers that window.")
        with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as gh:
            gh.write(f"run_date={now:%Y-%m-%d}\nslot={slot}\ntoo_late=true\n")
        return

    if slot in SLOT_START_HOUR:
        target = target_for(slot, now)
        wait = min(target - now, MAX_WAIT)
        if wait.total_seconds() > 0:
            print(f"Now {now:%Y-%m-%d %H:%M} UK. Waiting until {target:%Y-%m-%d %H:%M} UK ({wait}).")
            time.sleep(wait.total_seconds())
        else:
            print(f"Now {now:%Y-%m-%d %H:%M} UK. Window opened at {target:%H:%M}, starting immediately.")
    else:
        slot = "now"
        print(f"Manual run at {now:%Y-%m-%d %H:%M} UK, no waiting.")

    run_date = datetime.now(LONDON).strftime("%Y-%m-%d")
    with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as gh:
        gh.write(f"run_date={run_date}\nslot={slot}\ntoo_late=false\n")


if __name__ == "__main__":
    main()
