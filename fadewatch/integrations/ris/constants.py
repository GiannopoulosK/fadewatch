import re
from datetime import timedelta

# The archive's layout ------------------------------------------------------

# A RIS route collector, such as rrc00 (Amsterdam, peers from all over the world).
COLLECTOR_PATTERN = r"^rrc\d{2}$"
# Each updates file holds the route changes of 5 minutes, starting at its time.
UPDATES_INTERVAL = timedelta(minutes=5)
# A full snapshot of every observer's table is written every 8 hours, at 00:00,
# 08:00 and 16:00 UTC.
SNAPSHOT_INTERVAL = timedelta(hours=8)
# Files are grouped in one folder per month, such as rrc00/2021.10/.
MONTH_FOLDER_FORMAT = "%Y.%m"
# A file name carries its start time in UTC, such as updates.20211004.0800.gz.
FILE_NAME_TIME_FORMAT = "%Y%m%d.%H%M"
FILE_SUFFIX = ".gz"

# Local copies ---------------------------------------------------------------

# Downloads go under <data_dir>/ris/, in the same layout as the archive.
LOCAL_FOLDER = "ris"
# A download in progress. It gets the final name only once complete and verified.
PARTIAL_SUFFIX = ".part"

# HTTP -----------------------------------------------------------------------

# "bytes 100-199/1000" on a partial response, "bytes */1000" on a 416.
CONTENT_RANGE_PATTERN = re.compile(r"bytes (?:(\d+)-\d+|\*)/(\d+)")
# The Content-Encoding meaning "sent as stored, not compressed in transit".
IDENTITY_ENCODING = "identity"
