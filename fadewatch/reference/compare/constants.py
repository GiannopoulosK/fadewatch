from datetime import time

# A pipeline value differs from the reference when they are further apart
# than this. Visibility is a share, so 0.0001 is a hundredth of a percent.
TOLERANCE = 0.0001
# How many differences the report lists, earliest first.
SHOWN_DIFFERENCES = 20

# Columns read from the update files for the reference replay.
UPDATE_FIELDS = ["timestamp", "elem_type", "peer_ip", "prefix"]
UPDATE_BATCH_ROWS = 20_000

# The answer key: the phase 0 results for the Facebook outage, which every
# later version must reproduce. Its terms are defined as phase 0 defined them.
ANSWER_KEY_INCIDENT = "facebook-2021"
FACEBOOK_ASN = 32934
# The networks phase 0 watched: Facebook, Google, Cloudflare, Microsoft and
# Netflix. A run that watches more is checked on these only.
ANSWER_KEY_NETWORKS = frozenset({32934, 15169, 13335, 8075, 2906})
# "Normally visible": at least this average visibility over the baseline.
NORMALLY_VISIBLE = 0.8
BASELINE = (time(15, 0), time(15, 30))
# "Lost": a confirmed loss (fadewatch.reference.rules.confirmed_losses) that
# includes a minute at or after the end of the baseline.
# The two prefixes of Facebook's DNS servers, and the window in which they
# dropped below the loss threshold.
DNS_PREFIXES = ("129.134.30.0/24", "129.134.31.0/24")
DNS_WINDOW = (time(15, 35), time(15, 55))
ANSWER_KEY = {
    "Usable observers": "58 of 71",
    "Watched prefixes in the snapshot": "2,493",
    "Route changes read, 08:00 to 17:00 UTC": "63,565,624",
    "Facebook prefixes lost": "26 of 119",
    "Prefixes lost by the other four networks": "0 of 2,156",
    "DNS prefixes below 20%": "15:47 UTC",
    "Observers still holding the DNS prefixes at 17:00": "1 (AS3320)",
}
