from datetime import timedelta

# Detection thresholds. Changing one changes results: record every change and
# its reason in evaluation/tuning-log.md.

# A prefix counts as lost when fewer than this share of observers have a route.
LOSS_THRESHOLD = 0.2
# ...for at least this many consecutive minutes.
CONFIRM_MINUTES = 3

# An observer is usable if its IPv4 table holds at least this share of the
# largest table. One with a partial table would seem to lose routes it never had.
FULL_TABLE_SHARE = 0.75

ONE_MINUTE = timedelta(minutes=1)
