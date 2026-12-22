from pathlib import Path

# The schemas live outside the package, in contracts/ at the repository root
# (/app/contracts in the Spark image), so tools in any language can read them.
CONTRACTS_DIR = Path(__file__).resolve().parents[2] / "contracts"
BGP_RAW_V1_FILE = CONTRACTS_DIR / "bgp_raw_v1.avsc"

# Avro single-object encoding: these two bytes, then the schema's 8-byte
# CRC-64-AVRO fingerprint (little-endian), then the record in Avro binary.
SINGLE_OBJECT_MARKER = b"\xc3\x01"
FINGERPRINT_ALGORITHM = "CRC-64-AVRO"
FINGERPRINT_BYTES = 8

# Autonomous system numbers are unsigned 32-bit numbers.
MAX_ASN = 2**32 - 1
