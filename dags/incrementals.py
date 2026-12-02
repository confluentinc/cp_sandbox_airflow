"""Pure parsing helpers for the gzipped, tab-delimited incremental files (no Airflow imports)."""
import gzip
import json
import logging
import os
import re
from datetime import datetime

log = logging.getLogger(__name__)

# File names end in MMDDYYHHMMSS before the extensions, e.g. CAinvinc102826095008.dat.gz
_NAME_STAMP = re.compile(r"(\d{12})(?:\.[A-Za-z0-9]+)*$")


def file_timestamp(path):
    """Timestamp embedded in the file name, or None if the name does not carry one."""
    match = _NAME_STAMP.search(os.path.basename(path))
    if not match:
        return None
    try:
        return datetime.strptime(match.group(1), "%m%d%y%H%M%S")
    except ValueError:
        return None


def oldest_first(paths):
    """Return (ordered, unordered): paths sorted by file-name timestamp, and those without one.

    A plain name sort is not enough: MMDDYY does not sort across a year end, and the prefix
    case varies (Cainvinc / CAinvinc). Ties fall back to the lower-cased name.
    """
    stamped, unordered = [], []
    for path in paths:
        stamp = file_timestamp(path)
        if stamp is None:
            unordered.append(path)
        else:
            stamped.append((stamp, os.path.basename(path).lower(), path))
    return [path for _, _, path in sorted(stamped)], sorted(unordered)


def value_schema(columns):
    """Kafka Connect JSON schema for a record value: every column a string, line_no an int32."""
    fields = [{"field": name, "type": "string", "optional": False}
              for name in [*columns, "source", "source_file"]]
    fields.append({"field": "line_no", "type": "int32", "optional": False})
    return {"type": "struct", "name": "incrementals.Record", "optional": False, "fields": fields}


def iter_records(path, columns, key_columns, source_name):
    """Yield (key, json_value, line_no) for each well-formed line; skip and log malformed ones.

    All values stay strings so leading zeros (e.g. "0895") and decimals are preserved exactly.
    The value is wrapped as {"schema": ..., "payload": row} so Kafka Connect sinks (JsonConverter
    with schemas.enable=true) know the field types without a Schema Registry.
    """
    schema = value_schema(columns)
    with gzip.open(path, "rt", encoding="utf-8", newline="") as fh:
        for line_no, line in enumerate(fh, start=1):
            line = line.rstrip("\r\n")
            if not line:
                continue
            fields = line.split("\t")
            if len(fields) != len(columns):
                log.warning("Reject %s line %d: expected %d fields, got %d",
                            path, line_no, len(columns), len(fields))
                continue
            row = dict(zip(columns, fields))
            key = "|".join(row[c] for c in key_columns)
            value = {**row, "source": source_name,
                     "source_file": path.rsplit("/", 1)[-1], "line_no": line_no}
            yield key, json.dumps({"schema": schema, "payload": value}, separators=(",", ":")), line_no
