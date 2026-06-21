# Dual Running Comparison Script (case_num normalization + Jersey key rule + de-dup pairing)
# - Normalizes boolean-ish flags to 'Y'/'N' (soft_del, insolv, insur_in)
# - Tolerates missing optional columns like 'trad_styl_flg', 'addr_lines', 'case_num', etc.
# - Normalizes case numbers into case_num_norm
# - Pair de-dup: after key creation, ensure at most one EXPIN record is paired per DOCDB row to avoid cartesian blow-up

import argparse
import json
import re
import time
import logging
from typing import Any, Iterable, Iterator, Sequence

from pyspark.sql import SparkSession, functions as F, types as T
from pyspark.sql.column import Column
from pyspark.sql import Window
from pyspark import StorageLevel

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)
logger = logging.getLogger(__name__)

DEFAULT_JOIN_KEY = "case_num,sup_ref,dob"

# Defaults used to blank-out suspicious DOBs (kept as provided)
DEFAULT_DOB_VALUES = [
    "9999-12-31",
    "9998-12-31",
    "0001-01-01",
    "0001-02-01",
    "2001-02-01",
    "2001-01-01",
]


def clean_dob(col: Column) -> Column:
    dob_raw = F.substring(F.coalesce(col.cast("string"), F.lit("")), 1, 10)
    return F.when(dob_raw.isin(DEFAULT_DOB_VALUES), F.lit("")).otherwise(dob_raw)


def normalize_end_dt(col: Column) -> Column:
    """
    Normalize end date:
      - null/"" -> "9999-12-31"
      - "9998-12-31" -> "9999-12-31"
      - otherwise -> first 10 chars
    """
    s = F.substring(F.coalesce(col.cast("string"), F.lit("")), 1, 10)
    return (
        F.when((F.trim(s) == "") | s.isNull(), F.lit("9999-12-31"))
        .when(s == F.lit("9998-12-31"), F.lit("9999-12-31"))
        .otherwise(s)
    )


def parse_args():
    p = argparse.ArgumentParser(description="Dual Running Comparison Script (robust)")
    p.add_argument("--expin", required=True, help="Expin Parquet file path")
    p.add_argument("--docdb", required=True, help="Docdb JSON/JSONL path")
    p.add_argument("--out", required=True, help="Output directory")
    p.add_argument("--shuffle-partitions", type=int, default=400, help="Spark shuffle partitions")
    p.add_argument("--job-tag", required=True, help="Job tag for output naming")
    p.add_argument("--expin-kind", choices=["docdb", "mainframe"], help="Expin kind")
    p.add_argument("--docdb-kind", choices=["docdb", "mainframe"], help="Docdb kind")
    p.add_argument(
        "--config",
        help=(
            "Optional JSON config path with per-side column aliases plus optional "
            "join_key/compare_fields overrides"
        ),
    )
    # Remove 'ain' from default join-key; still tolerate missing fields via col_or_lit
    p.add_argument("--join-key", help="Join key fields")
    p.add_argument(
        "--compare-fields",
        help="Comma-separated canonical fields to hash for value comparison",
    )
    p.add_argument("--out-partitions", type=int, default=200, help="Output partitions")
    p.add_argument(
        "--json-format",
        choices=["auto", "array", "jsonl"],
        default="auto",
        help="DOCDB JSON interpretation: auto|array|jsonl",
    )
    return p.parse_args()


def log(msg: str):
    logger.info(msg)


def since(t0: float) -> str:
    return f"{time.monotonic()-t0:.2f}s"


# Mongo shell scrubbing regex
RE_OBJECTID = re.compile(r'ObjectId\("([0-9a-fA-F]{24})"\)')
RE_NUMBERLONG_1 = re.compile(r'NumberLong\("(-?\d+)"\)')
RE_NUMBERLONG_2 = re.compile(r"NumberLong\((-?\d+)\)")
RE_NUMBERINT_1 = re.compile(r'NumberInt\("(-?\d+)"\)')
RE_NUMBERINT_2 = re.compile(r"NumberInt\((-?\d+)\)")
RE_ISODATE = re.compile(r'ISODate\("([^"]+)"\)')
RE_TIMESTAMP = re.compile(r"Timestamp\((\d+),\s*(\d+)\)")


def scrub_mongo_shell(line: str) -> str:
    s = line
    s = RE_OBJECTID.sub(r'"\1"', s)
    s = RE_NUMBERLONG_1.sub(r"\1", s)
    s = RE_NUMBERLONG_2.sub(r"\1", s)
    s = RE_NUMBERINT_1.sub(r"\1", s)
    s = RE_NUMBERINT_2.sub(r"\1", s)
    s = RE_ISODATE.sub(r'"\1"', s)
    s = RE_TIMESTAMP.sub(lambda m: f'"{m.group(1)}:{m.group(2)}"', s)
    return s


def _objects_from_lines(lines_iter: Iterable[str], strict_array: bool = True) -> Iterator[str]:
    """
    Reassembles JSON objects from either a JSON array file or JSONL/mongo-shell dump.
    Yields one JSON object string at a time.
    """
    in_string = False
    escape = False
    depth = 0
    in_array = False
    expect_obj_or_end = False
    buf = []

    for raw in lines_iter:
        if raw is None:
            continue
        s = raw.replace("\ufeff", "")
        i, L = 0, len(s)
        while i < L:
            ch = s[i]
            if escape:
                buf.append(ch)
                escape = False
                i += 1
                continue
            if in_string:
                if ch == "\\":
                    escape = True
                elif ch == '"':
                    in_string = False
                buf.append(ch)
                i += 1
                continue
            if ch == '"':
                in_string = True
                buf.append(ch)
                i += 1
                continue

            if depth == 0:
                # top-level scanning for [ { } , whitespace
                if ch in " \t\r\n":
                    i += 1
                    continue
                if ch == "[":
                    if strict_array and in_array:
                        i += 1
                        continue
                    in_array = True
                    expect_obj_or_end = True
                    i += 1
                    continue
                if ch == "]":
                    in_array = False
                    expect_obj_or_end = False
                    i += 1
                    continue
                if ch == ",":
                    if strict_array and not in_array:
                        i += 1
                        continue
                    expect_obj_or_end = True
                    i += 1
                    continue
                if ch == "{":
                    if strict_array and in_array and not expect_obj_or_end:
                        i += 1
                        continue
                    depth = 1
                    buf = ["{"]
                    i += 1
                    expect_obj_or_end = False
                    continue
                i += 1
                continue

            # inside object
            if ch == "{":
                depth += 1
                buf.append(ch)
                i += 1
                continue
            if ch == "}":
                depth -= 1
                buf.append(ch)
                i += 1
                if depth == 0:
                    obj = "".join(buf).strip()
                    buf = []
                    if in_array:
                        expect_obj_or_end = True
                    if obj:
                        yield obj
                    continue
                continue

            buf.append(ch)
            i += 1

    if depth == 0 and buf:
        obj = "".join(buf).strip()
        if obj:
            if obj.endswith(","):
                obj = obj[:-1].rstrip()
            if obj.startswith("{") and obj.endswith("}"):
                yield obj


def _reassemble_and_scrub_partition(
    iter_rows: Iterable, strict_array: bool = True
) -> Iterator[str]:
    def line_gen():
        for row in iter_rows:
            if hasattr(row, "__getitem__"):
                yield row[0]
            else:
                yield getattr(row, "value", row)

    for obj in _objects_from_lines(line_gen(), strict_array=strict_array):
        try:
            yield scrub_mongo_shell(obj)
        except Exception as e:
            logger.error("[Scrub error] %s in object (first 200 chars): %r", e, obj[:200])


def load_json(spark: SparkSession, label: str, path: str, json_format: str = "auto"):
    log(f"[{label}] Reading {path}")
    files_df = spark.read.format("binaryFile").load(path)
    # Avoid scanning entire dir: force exactly one file
    if files_df.limit(2).count() != 1:
        raise ValueError(f"[{label}] Expected exactly 1 JSON file at {path}")

    text_df = spark.read.text(path).select("value")

    # Auto-detect array vs jsonl when requested
    if json_format == "auto":
        first_row = text_df.limit(1).collect()
        first_val = (first_row[0]["value"] if first_row else "") or ""
        is_array = str(first_val).lstrip().startswith("[")
        strict_array = is_array
    else:
        strict_array = json_format == "array"

    json_rdd = text_df.rdd.mapPartitions(
        lambda it: _reassemble_and_scrub_partition(it, strict_array)
    )
    return spark.read.option("mode", "PERMISSIVE").json(json_rdd)


# Courts that do NOT carry a case/plaintiff number (keep values UPPER-CASE)
COURTS_WITHOUT_CASENUM_EXTRA = [
    "RJCSEN",
    "GLASGO",
    "LIVING",
    "HAMPTO",
    "JERSEY",
    "ELGIN",
    "ABERDE",
    "AYR",
]

# ---------------------- COMPARISON FIELDS ----------------------
DEFAULT_COMPARE_FIELDS = [
    "soft_del",
    "insolv",
    "trade_in_cd",
    "amount",
    "start_dt",
    "end_dt",
    "info_type",
    "court_abbr",
    "case_num_norm_cmp",
    "sup_ref",
    "insur_in",
    "dob",
    "src_name_tx",
    "given_nm",
    "mid_nm",
    "fam_nm_for_compare",
    # "src_addr_tx",
]


def load_runtime_config(config_path: str | None) -> dict[str, Any]:
    if not config_path:
        return {}

    with open(config_path, "r", encoding="utf-8") as fh:
        config = json.load(fh)

    if not isinstance(config, dict):
        raise ValueError("Config file must contain a JSON object")
    return config


def resolve_field_list(
    cli_value: str | None, config_value: Any, default_fields: Sequence[str]
) -> list[str]:
    if cli_value:
        return [field.strip() for field in cli_value.split(",") if field.strip()]
    if config_value:
        if isinstance(config_value, str):
            return [field.strip() for field in config_value.split(",") if field.strip()]
        if isinstance(config_value, list):
            return [str(field).strip() for field in config_value if str(field).strip()]
        raise ValueError("Configured field list must be a comma-separated string or JSON array")
    return list(default_fields)


def get_side_config(config: dict[str, Any], side: str) -> dict[str, Any]:
    value = config.get(side, {})
    if not isinstance(value, dict):
        raise ValueError(f"Config section '{side}' must be a JSON object")
    return value


def trim_uk_postcode(col: Column) -> Column:
    # Keep original regex intent
    postcode_pattern = r"\b[A-Z]{1,2}\d[A-Z\d]?\s*\d[A-Z]{2}\b"
    return F.regexp_replace(col, postcode_pattern, "")


def normalize_address(col: Column) -> Column:
    norm = F.upper(F.trim(col))
    norm = F.regexp_replace(norm, r"[^\w\s]", " ")
    norm = F.regexp_replace(norm, r"\s+", " ")
    # Keep original two-step normalization patterns
    norm = F.regexp_replace(norm, r"([A-Z]{1,2}\d{1,2}[A-Z]?)\s*(\d[A-Z]{2})", r"$1 $2")
    norm = F.regexp_replace(norm, r"(([A-Z]{1,2}\d{1,2}[A-Z]?\s\d[A-Z]{2}))\s+\1$", r"$1")
    return F.trim(norm)


def normalize_flag(
    col: str,
    true_values=("1", "Y", "YES", "TRUE", "T"),
    false_values=("0", "N", "NO", "FALSE", "F", ""),
    out_true="Y",
    out_false="N",
) -> Column:
    c = F.upper(F.trim(F.col(col).cast("string")))
    return (
        F.when(c.isNull(), out_false)
        .when(c.isin([v.upper() for v in true_values]), out_true)
        .when(c.isin([v.upper() for v in false_values]), out_false)
        .otherwise(out_false)
    )


def has_col(df, name: str) -> bool:
    return name in df.columns


def col_or_lit(df, name: str, default: str = "") -> Column:
    return F.col(name) if has_col(df, name) else F.lit(default)


def apply_column_aliases(df, aliases: dict[str, str] | None, side: str):
    if not aliases:
        return df

    if not isinstance(aliases, dict):
        raise ValueError(f"Column aliases for {side} must be a JSON object")

    aliased = df
    for canonical_name, source_name in aliases.items():
        canonical = str(canonical_name).strip()
        source = str(source_name).strip()
        if not canonical or not source:
            continue
        if source not in aliased.columns:
            log(f"[{side}] Alias skipped: source column '{source}' not found for '{canonical}'")
            continue
        if canonical == source:
            continue
        aliased = aliased.withColumn(canonical, F.col(source))
    return aliased


# ---------------------- case number normalization ----------------------
def normalize_case_num_expr(col: str) -> Column:
    s = F.upper(F.trim(F.col(col).cast("string")))
    s = F.regexp_replace(s, r"[\x00-\x1F\x7F]+", "")
    s_wo_court = F.regexp_replace(s, r"^[A-Z]{3}[\-\s]*", "")
    s_clean = F.regexp_replace(s_wo_court, r"[\-/\s]+", "")
    has_digit = F.length(F.regexp_replace(s_clean, r"[^0-9]", "")) > 0
    not_all_zeros = F.regexp_extract(s_clean, r"^(?!0+$).+", 0) != F.lit("")
    return F.when(has_digit & not_all_zeros, s_clean).otherwise(F.lit(""))


# ---------------------- CANONICALIZERS ----------------------
def canonicalize_docdb(df, side="docdb"):
    """
    Canonicalizes DOCDB-shaped records into the common comparison schema.

    Responsibilities:
    - Normalize flags, dates, names, addresses, and amounts
    - Derive `case_num_norm` and `case_num_norm_cmp`
    - Produce stable fields used for hashing and comparison

    `side` controls name preference rules when family name is missing.
    """

    arr_str_t = T.ArrayType(T.StringType())
    empty_arr = F.from_json(F.lit("[]"), arr_str_t)

    addr_lines_col = col_or_lit(df, "addr_lines").cast("string")
    sup_refs_col = col_or_lit(df, "sup_refs").cast("string")

    addr_lines_json = F.from_json(addr_lines_col, arr_str_t)
    addr_lines_split = F.split(F.regexp_replace(addr_lines_col, r"\s*[\n,\n\r;]+\s*", "\n"), r"\n")
    addr_lines_arr = (
        F.when(col_or_lit(df, "addr_lines").isNull() | (F.trim(addr_lines_col) == ""), empty_arr)
        .when(addr_lines_json.isNotNull(), addr_lines_json)
        .otherwise(addr_lines_split)
    )

    sup_refs_json = F.from_json(sup_refs_col, arr_str_t)
    sup_refs_split = F.split(F.regexp_replace(sup_refs_col, r"\s*[\n,]+\s*", "\n"), r"\n")
    sup_refs_arr = (
        F.when(col_or_lit(df, "sup_refs").isNull() | (F.trim(sup_refs_col) == ""), empty_arr)
        .when(sup_refs_json.isNotNull(), sup_refs_json)
        .otherwise(sup_refs_split)
    )
    sup_ref0 = F.upper(F.element_at(sup_refs_arr, 1))
    clean_sup_ref = F.regexp_replace(F.trim(sup_ref0), r"^\[", "")

    # Normalize DOCDB sup_ref similarly to EXPIN: if we see a 9-digit
    # reference that was formed by dropping a '9' at position 6 from the
    # 10-digit value, reconstruct it by inserting '9' back at position 6 so
    # it aligns with the full image-number based sup_ref used on EXPIN.
    sup_ref_base = F.trim(clean_sup_ref)
    sup_ref_norm = F.when(
        F.length(sup_ref_base) == 9,
        F.concat(F.substring(sup_ref_base, 1, 5), F.lit("9"), F.substring(sup_ref_base, 6, 100)),
    ).otherwise(sup_ref_base)

    person_name = F.concat_ws(
        " ",
        F.upper(F.trim(col_or_lit(df, "given_nm"))),
        F.upper(F.trim(col_or_lit(df, "mid_nm"))),
        F.upper(F.trim(col_or_lit(df, "fam_nm"))),
    )

    fam_nm_col = F.upper(col_or_lit(df, "fam_nm"))
    comp_nm_col = F.upper(F.trim(col_or_lit(df, "comp_nm")))
    trad_styl_col = F.upper(F.trim(col_or_lit(df, "trad_styl")))

    if side == "docdb":
        fam_nm_for_compare = (
            F.when(~(fam_nm_col.isNull() | (F.trim(fam_nm_col) == "")), fam_nm_col)
            .otherwise(
                F.when(~(comp_nm_col.isNull() | (comp_nm_col == "")), comp_nm_col).otherwise(
                    F.when(
                        ~(trad_styl_col.isNull() | (trad_styl_col == "")), trad_styl_col
                    ).otherwise(F.lit(""))
                )
            )
            .alias("fam_nm_for_compare")
        )
    else:
        fam_nm_for_compare = fam_nm_col.alias("fam_nm_for_compare")

    src_name_tx = F.when(
        (F.trim(person_name) == "") | person_name.isNull(), fam_nm_for_compare
    ).otherwise(person_name)
    src_name_tx = F.trim(
        F.regexp_replace(F.regexp_replace(src_name_tx, r"[\x00-\x1F\x7F]+", ""), r"\s+", " ")
    )

    clean_addr_arr = F.transform(
        F.filter(
            addr_lines_arr,
            lambda x: (x.isNotNull()) & (F.length(F.trim(x)) > 0) & (F.upper(F.trim(x)) != "NULL"),
        ),
        lambda x: F.upper(F.trim(x)),
    )
    src_addr_tx = F.trim(trim_uk_postcode(normalize_address(F.array_join(clean_addr_arr, ", "))))

    trad_styl_flg_col = col_or_lit(df, "trad_styl_flg")

    clean_amt = F.regexp_replace(
        F.coalesce(col_or_lit(df, "amount").cast("string"), F.lit("")),
        r"[^0-9.\-]",
        "",
    )
    amt_dec = F.when(F.trim(clean_amt) == "", None).otherwise(clean_amt.cast("decimal(18,2)"))
    amount = F.when(amt_dec.isNull(), None).otherwise(F.round(amt_dec).cast("long")).alias("amount")

    base = df.select(
        F.col("soft_del_in").alias("soft_del"),
        F.col("insolv_in").alias("insolv"),
        F.when(trad_styl_flg_col.isNull() | (F.trim(trad_styl_flg_col) == ""), "")
        .otherwise(F.upper(trad_styl_flg_col))
        .alias("trade_in_cd"),
        amount,
        F.substring(col_or_lit(df, "start_dt").cast("string"), 1, 10).alias("start_dt"),
        normalize_end_dt(col_or_lit(df, "end_dt")).alias("end_dt"),
        F.regexp_replace(
            F.coalesce(col_or_lit(df, "info_type").cast("string"), F.lit("0")), r"[^\d]", ""
        )
        .cast("int")
        .alias("info_type"),
        F.upper(col_or_lit(df, "court_abbr")).alias("court_abbr"),
        F.upper(col_or_lit(df, "case_num")).alias("case_num"),
        F.when(F.upper(F.trim(sup_ref_norm)).rlike(r"^\[?\s*NULL\s*\]?$"), F.lit(""))
        .otherwise(F.trim(sup_ref_norm))
        .alias("sup_ref"),
        F.col("insurance_in").alias("insur_in"),
        clean_dob(col_or_lit(df, "dob")).alias("dob"),
        F.upper(F.coalesce(col_or_lit(df, "title"), F.lit(""))).alias("title"),
        F.upper(F.coalesce(col_or_lit(df, "given_nm"), F.lit(""))).alias("given_nm"),
        F.upper(F.coalesce(col_or_lit(df, "mid_nm").cast("string"), F.lit(""))).alias("mid_nm"),
        fam_nm_for_compare,
        src_name_tx.alias("src_name_tx"),
        src_addr_tx.alias("src_addr_tx"),
        col_or_lit(df, "din").alias("din"),
    )

    base = base.withColumn("case_num_norm", normalize_case_num_expr("case_num"))
    base = base.withColumn("case_num_norm_cmp", F.col("case_num_norm"))
    return base


def canonicalize_mainframe(df):
    src_name_tx = F.concat_ws(
        " ",
        F.upper(F.trim(col_or_lit(df, "CUR_GIVEN_NM"))),
        F.upper(F.trim(col_or_lit(df, "CUR_MID_NM"))),
        F.upper(F.trim(col_or_lit(df, "CUR_FAM_NM"))),
    )

    # Build sup_ref from image-number style columns when present; otherwise
    # reconstruct from CAMERA_NB. If CAMERA_NB is the 9-digit form created by
    # dropping a '9' at position 6 from the 10-digit image number, insert '9'
    # back at position 6 so it aligns with DOCDB's full sup_ref.
    if has_col(df, "IMAGE_NUMBER"):
        sup_source = F.trim(F.col("IMAGE_NUMBER").cast("string"))
    elif has_col(df, "IMAGE-NUMBER"):
        sup_source = F.trim(F.col("IMAGE-NUMBER").cast("string"))
    elif has_col(df, "PI_IMAGE_NUMBER"):
        sup_source = F.trim(F.col("PI_IMAGE_NUMBER").cast("string"))
    else:
        cam_raw = F.trim(col_or_lit(df, "CAMERA_NB").cast("string"))
        sup_source = (
            F.when((cam_raw.isNull()) | (cam_raw == ""), cam_raw)
            .when(
                F.length(cam_raw) == 9,
                F.concat(F.substring(cam_raw, 1, 5), F.lit("9"), F.substring(cam_raw, 6, 100)),
            )
            .otherwise(cam_raw)
        )

    sup = F.upper(F.trim(sup_source))

    clean_amt = F.regexp_replace(
        F.coalesce(col_or_lit(df, "PI_AMOUNT").cast("string"), F.lit("")), r"[^0-9.\-]", ""
    )
    amt_dec = F.when(F.trim(clean_amt) == "", None).otherwise(clean_amt.cast("decimal(18,2)"))
    amount = F.when(amt_dec.isNull(), None).otherwise(F.round(amt_dec).cast("long"))

    fam_nm_col = F.upper(col_or_lit(df, "CUR_FAM_NM"))
    fam_nm_for_compare = fam_nm_col.alias("fam_nm_for_compare")

    base = df.select(
        normalize_flag(
            "SOFT_DEL_ID", true_values=("1",), false_values=(), out_true="Y", out_false="N"
        ).alias("soft_del"),
        normalize_flag(
            "INSOLV_IN", true_values=("Y",), false_values=(), out_true="Y", out_false="N"
        ).alias("insolv"),
        F.when(col_or_lit(df, "TRADE_IN_CD").isin(None, ""), "")
        .otherwise(F.upper(col_or_lit(df, "TRADE_IN_CD")))
        .alias("trade_in_cd"),
        amount.alias("amount"),
        F.substring(col_or_lit(df, "START_DT").cast("string"), 1, 10).alias("start_dt"),
        normalize_end_dt(col_or_lit(df, "END_DT")).alias("end_dt"),
        F.regexp_replace(
            F.coalesce(col_or_lit(df, "INFO_TYPE_CD").cast("string"), F.lit("0")), r"[^\d]", ""
        )
        .cast("int")
        .alias("info_type"),
        F.upper(col_or_lit(df, "COURT_ABBR")).alias("court_abbr"),
        F.upper(col_or_lit(df, "PLAINTIFF")).alias("case_num"),
        F.when(sup.rlike(r"^\[?\s*NULL\s*\]?$"), F.lit("")).otherwise(sup).alias("sup_ref"),
        normalize_flag(
            "INSUR_IN", true_values=("I", "Y"), false_values=(), out_true="Y", out_false="N"
        ).alias("insur_in"),
        clean_dob(col_or_lit(df, "DOB")).alias("dob"),
        F.upper(F.coalesce(col_or_lit(df, "CUR_TITLE"), F.lit(""))).alias("title"),
        F.upper(F.coalesce(col_or_lit(df, "CUR_GIVEN_NM"), F.lit(""))).alias("given_nm"),
        F.upper(F.coalesce(col_or_lit(df, "CUR_MID_NM").cast("string"), F.lit(""))).alias("mid_nm"),
        fam_nm_col.alias("fam_nm"),
        fam_nm_for_compare,
        F.trim(
            F.regexp_replace(F.regexp_replace(src_name_tx, r"[\x00-\x1F\x7F]+", ""), r"\s+", " ")
        ).alias("src_name_tx"),
        F.when(col_or_lit(df, "SRC_ADDR_TX").isNull(), F.lit(""))
        .otherwise(F.trim(trim_uk_postcode(normalize_address(col_or_lit(df, "SRC_ADDR_TX")))))
        .alias("src_addr_tx"),
        col_or_lit(df, "DIN").alias("din"),
    )

    base = base.withColumn("case_num_norm", normalize_case_num_expr("case_num"))
    base = base.withColumn("case_num_norm_cmp", F.col("case_num_norm"))
    return base


# ---------------------- UTILITIES ----------------------
def first_token(col: str) -> Column:
    return F.upper(F.split(F.trim(F.col(col).cast("string")), r"\s+")[0])


def detect_kind(df) -> str:
    cols = set(df.columns)
    if {"sup_refs", "nas_blk", "soft_del_in"} & cols:
        return "docdb"
    if {"CAMERA_NB", "PI_AMOUNT"} & cols:
        return "mainframe"
    return "mainframe"


def add_key_hash(df, join_key_fields, compare_fields):
    """
    Builds deterministic join keys and value hashes.

    - Join key (`k`) is constructed from `join_key_fields`, with
      domain-specific suppression (e.g., ignore case number for Jersey/HC).
    - Value hash (`vhash`) is computed from configured compare fields only.
    - Raw canonical fields are preserved in `canon` for diff inspection.

    This function defines the equality semantics for matching.
    """

    def key_col(name: str) -> Column:
        if name in ("case_num_norm", "case_num"):
            return F.col("case_num_norm")
        if name == "src_name_tx":
            return F.when(
                F.col("src_name_tx").isNull() | (F.trim(F.col("src_name_tx")) == ""), F.lit("")
            ).otherwise(first_token("src_name_tx"))
        if name == "sup_ref":
            return F.col("sup_ref")
        # Tolerate missing arbitrary fields in join-key (e.g., 'ain' removed/absent)
        return col_or_lit(df, name, default="")

    def clean_key_expr(c: Column) -> Column:
        s = F.regexp_replace(F.trim(c.cast("string")), r"[\x00-\x1F\x7F]+", "")
        return F.regexp_replace(s, r"^\[?\s*NULL\s*\]?$", "")

    k_parts = [F.coalesce(clean_key_expr(key_col(c)), F.lit("")) for c in join_key_fields]
    key_expr = F.concat_ws("\u001f", *k_parts)
    val_expr = F.concat_ws("\u001f", *[col_or_lit(df, c).cast("string") for c in compare_fields])
    vhash = F.sha2(val_expr, 256)

    return (
        df.withColumn("k", key_expr)
        .withColumn("canon", F.struct(*[col_or_lit(df, c).alias(c) for c in compare_fields]))
        .withColumn("vhash", vhash)
    )


def clean_columns(df):
    exprs = [
        (
            F.regexp_replace(F.trim(F.col(c)), r"[\x00-\x1F\x7F]+", "").alias(c)
            if t == "string"
            else F.col(c)
        )
        for c, t in df.dtypes
    ]
    return df.select(*exprs)


def write(df, name: str, out_base: str, out_partitions: int, small_output_threshold: int = 100_000):
    """
    Note: This triggers an action (count) to decide repartition/coalese(1).
    Kept as-is to preserve your current small/large output layout behavior.
    """
    dfc = clean_columns(df)
    hash_cols = [c for c in dfc.columns if c == "vhash" or c.endswith("_vhash")]
    if hash_cols:
        dfc = dfc.drop(*hash_cols)

    n = dfc.count()
    (dfc.repartition(out_partitions) if n > small_output_threshold else dfc.coalesce(1)).write.mode(
        "overwrite"
    ).json(f"{out_base}/{name}")


# ---------------------- MAIN ----------------------
def main():
    args = parse_args()
    runtime_config = load_runtime_config(args.config)
    expin_config = get_side_config(runtime_config, "expin")
    docdb_config = get_side_config(runtime_config, "docdb")
    join_key_fields = resolve_field_list(
        args.join_key,
        runtime_config.get("join_key"),
        DEFAULT_JOIN_KEY.split(","),
    )
    compare_fields = resolve_field_list(
        args.compare_fields,
        runtime_config.get("compare_fields"),
        DEFAULT_COMPARE_FIELDS,
    )

    spark = (
        SparkSession.builder.appName(f"DualRunningCompare::{args.job_tag}")
        .config("spark.sql.shuffle.partitions", str(args.shuffle_partitions))
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.executor.memory", "16g")
        .config("spark.driver.memory", "16g")
        .config("spark.executor.cores", "4")
        .getOrCreate()
    )

    job_t0 = time.monotonic()
    log(f"Job {args.job_tag} started")

    # Load EXPIN
    log(f"[EXPIN] Reading {args.expin} as Parquet")
    t0 = time.monotonic()
    expin_raw = spark.read.parquet(args.expin).cache()
    expin_raw_cnt = expin_raw.count()
    log(f"[EXPIN] Loaded {expin_raw_cnt:,} rows in {since(t0)}")
    expin_raw = apply_column_aliases(expin_raw, expin_config.get("column_aliases"), "EXPIN")

    # Load DOCDB
    docdb_raw = load_json(spark, "DOCDB", args.docdb, json_format=args.json_format).cache()
    docdb_raw_cnt = docdb_raw.count()
    log(f"[DOCDB] Loaded {docdb_raw_cnt:,} rows in {since(t0)}")
    docdb_raw = apply_column_aliases(docdb_raw, docdb_config.get("column_aliases"), "DOCDB")

    expin_kind = args.expin_kind or expin_config.get("kind") or detect_kind(expin_raw)
    docdb_kind = args.docdb_kind or docdb_config.get("kind") or detect_kind(docdb_raw)
    log(f"Detected kinds: EXPIN={expin_kind}, DOCDB={docdb_kind}")
    log(f"Join key fields: {','.join(join_key_fields)}")
    log(f"Compare fields: {','.join(compare_fields)}")

    expin_canon = (
        canonicalize_docdb(expin_raw, side="expin")
        if expin_kind == "docdb"
        else canonicalize_mainframe(expin_raw)
    )
    docdb_canon = (
        canonicalize_docdb(docdb_raw, side="docdb")
        if docdb_kind == "docdb"
        else canonicalize_mainframe(docdb_raw)
    )

    # Free raw caches once canonicalization is derived
    expin_raw.unpersist()
    docdb_raw.unpersist()

    # Add keys and value-hashes; partition by key for balanced shuffles
    expin_h = (
        add_key_hash(expin_canon, join_key_fields, compare_fields)
        .repartition(args.out_partitions, "k")
        .persist(StorageLevel.MEMORY_AND_DISK)
    )
    docdb_h = (
        add_key_hash(docdb_canon, join_key_fields, compare_fields)
        .repartition(args.out_partitions, "k")
        .persist(StorageLevel.MEMORY_AND_DISK)
    )

    # Drop exact duplicates (same k+vhash) per side
    expin_h = expin_h.dropDuplicates(["k", "vhash"])
    docdb_h = docdb_h.dropDuplicates(["k", "vhash"])

    expin_h_cnt = expin_h.count()
    docdb_h_cnt = docdb_h.count()
    log(f"[EXPIN] Canonicalized & dedup: {expin_h_cnt:,} rows")
    log(f"[DOCDB] Canonicalized & dedup: {docdb_h_cnt:,} rows")

    # Pair de-dup
    matched = (
        docdb_h.alias("d")
        .join(expin_h.alias("e"), ["k", "vhash"])
        .select("k", "vhash", F.col("e.canon").alias("canon"))
    )

    docdb_no_match = (
        docdb_h.alias("d")
        .join(matched.select("k", "vhash").alias("m"), ["k", "vhash"], "left_anti")
        .persist(StorageLevel.MEMORY_AND_DISK)
    )

    w_best_expin = Window.partitionBy("k").orderBy(
        F.desc(F.when(F.col("canon.soft_del") == "N", 1).otherwise(0)),
        F.desc(F.col("canon.end_dt")),
        F.desc(F.col("canon.start_dt")),
    )

    best_expin_per_key = (
        expin_h.withColumn("rk", F.row_number().over(w_best_expin))
        .where(F.col("rk") == 1)
        .drop("rk")
        .select("k", "canon", "vhash")
        .persist(StorageLevel.MEMORY_AND_DISK)
    )

    docdb_with_best = (
        docdb_no_match.alias("d")
        .join(best_expin_per_key.alias("e"), "k", "left")
        .select(
            "k",
            F.col("d.vhash").alias("d_vhash"),
            F.col("d.canon").alias("d_canon"),
            F.col("e.vhash").alias("e_vhash"),
            F.col("e.canon").alias("e_canon"),
        )
    )

    mismatched = docdb_with_best.where(
        F.col("e_vhash").isNotNull() & (F.col("d_vhash") != F.col("e_vhash"))
    ).select(
        "k",
        F.col("e_vhash").alias("expin_vhash"),
        F.col("d_vhash").alias("docdb_vhash"),
        F.col("e_canon").alias("expin_canon"),
        F.col("d_canon").alias("docdb_canon"),
    )

    docdb_only = docdb_with_best.where(F.col("e_vhash").isNull()).select(
        F.col("k"),
        F.col("d_vhash").alias("vhash"),
        F.col("d_canon").alias("canon"),
    )

    expin_only = (
        expin_h.alias("e")
        .join(docdb_h.select("k").alias("d"), "k", "left_anti")
        .select("k", "vhash", "e.canon")
    )

    used_expin = (
        matched.select("k", "vhash")
        .unionByName(mismatched.select(F.col("k"), F.col("expin_vhash").alias("vhash")))
        .distinct()
    )

    expin_overlapping = expin_h.join(docdb_h.select("k").distinct(), "k")
    expin_dropped = expin_overlapping.join(used_expin, ["k", "vhash"], "left_anti")

    used_docdb = (
        matched.select("k", "vhash")
        .unionByName(mismatched.select(F.col("k"), F.col("docdb_vhash").alias("vhash")))
        .unionByName(docdb_only.select("k", "vhash"))
        .distinct()
    )

    docdb_overlapping = docdb_h.join(expin_h.select("k").distinct(), "k")
    docdb_dropped = docdb_overlapping.join(used_docdb, ["k", "vhash"], "left_anti")

    # Persist result sets before counting
    for df_to_cache in (matched, mismatched, expin_only, docdb_only, expin_dropped, docdb_dropped):
        df_to_cache.persist(StorageLevel.MEMORY_AND_DISK)

    matched_cnt = matched.count()
    mismatched_cnt = mismatched.count()
    expin_only_cnt = expin_only.count()
    docdb_only_cnt = docdb_only.count()
    expin_dropped_cnt = expin_dropped.count()
    docdb_dropped_cnt = docdb_dropped.count()

    expin_mismatch_used_cnt = mismatched.select("k", "expin_vhash").distinct().count()
    expin_recon = matched_cnt + expin_mismatch_used_cnt + expin_only_cnt + expin_dropped_cnt
    docdb_recon = matched_cnt + mismatched_cnt + docdb_only_cnt + docdb_dropped_cnt

    log(f"[MATCHED] {matched_cnt:,}")
    log(f"[MISMATCHED] {mismatched_cnt:,} (DOCDB rows)")
    log(f"[MISMATCHED EXPIN USED DISTINCT] {expin_mismatch_used_cnt:,}")
    log(f"[EXPIN ONLY] {expin_only_cnt:,}")
    log(f"[DOCDB ONLY] {docdb_only_cnt:,}")
    log(f"[EXPIN DROPPED] {expin_dropped_cnt:,}")
    log(f"[DOCDB DROPPED] {docdb_dropped_cnt:,}")
    log(
        f"[EXPIN RECON] matched + expin_mismatch_used + expin_only + expin_dropped = {expin_recon:,} "
        f"(canonicalized {expin_h_cnt:,}, delta {expin_recon - expin_h_cnt:+,})"
    )
    log(
        f"[DOCDB RECON] matched + mismatched + docdb_only + docdb_dropped = {docdb_recon:,} "
        f"(canonicalized {docdb_h_cnt:,}, delta {docdb_recon - docdb_h_cnt:+,})"
    )

    expin_partition_union = (
        matched.select("k", "vhash")
        .unionByName(mismatched.select(F.col("k"), F.col("expin_vhash").alias("vhash")))
        .unionByName(expin_only.select("k", "vhash"))
        .unionByName(expin_dropped.select("k", "vhash"))
        .distinct()
        .count()
    )
    log(
        f"[EXPIN RECON DISTINCT UNION] {expin_partition_union:,} "
        f"(canonicalized {expin_h_cnt:,}, delta {expin_partition_union - expin_h_cnt:+,})"
    )

    expin_h.unpersist()
    docdb_h.unpersist()

    out_base = f"{args.out.rstrip('/')}/{args.job_tag}"
    write(matched, "matched", out_base, args.out_partitions)
    write(mismatched, "mismatched", out_base, args.out_partitions)
    write(expin_only, "expin_only", out_base, args.out_partitions)
    write(docdb_only, "docdb_only", out_base, args.out_partitions)
    write(expin_dropped, "expin_dropped", out_base, args.out_partitions)
    write(docdb_dropped, "docdb_dropped", out_base, args.out_partitions)

    matched.unpersist()
    mismatched.unpersist()
    expin_only.unpersist()
    docdb_only.unpersist()
    expin_dropped.unpersist()
    docdb_dropped.unpersist()

    stats = {
        "expin_loaded": expin_raw_cnt,
        "docdb_loaded": docdb_raw_cnt,
        "expin_canonicalized": expin_h_cnt,
        "docdb_canonicalized": docdb_h_cnt,
        "matched": matched_cnt,
        "mismatched_docdb_rows": mismatched_cnt,
        "mismatched_expin_used_distinct": expin_mismatch_used_cnt,
        "expin_only": expin_only_cnt,
        "docdb_only": docdb_only_cnt,
        "expin_dropped": expin_dropped_cnt,
        "docdb_dropped": docdb_dropped_cnt,
        "expin_recon": expin_recon,
        "docdb_recon": docdb_recon,
        "expin_recon_delta": expin_recon - expin_h_cnt,
        "docdb_recon_delta": docdb_recon - docdb_h_cnt,
        "join_key": ",".join(join_key_fields),
        "compare_fields": ",".join(compare_fields),
    }
    spark.createDataFrame([stats]).coalesce(1).write.mode("overwrite").parquet(f"{out_base}/stats")

    log(f"Job completed in {since(job_t0)}. Outputs at {out_base}")
    spark.stop()


if __name__ == "__main__":
    main()
