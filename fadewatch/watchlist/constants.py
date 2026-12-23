from pathlib import Path

# The frozen watchlist, relative to the folder the tools run in.
DEFAULT_WATCHLIST_FILE = Path("evaluation/watchlist.yaml")

# Two-letter country codes (ISO 3166-1 alpha-2).
COUNTRY_PATTERN = r"^[A-Z]{2}$"
