# Databricks notebook source
# DBTITLE 1,About this notebook
# MAGIC %md
# MAGIC # 00_profile_sources — read-only profile of the three Delta-shared source tables
# MAGIC
# MAGIC This notebook profiles the existing **Delta-shared source tables**:
# MAGIC
# MAGIC * `facilities`
# MAGIC * `india_post_pincode_directory`
# MAGIC * `nfhs_5_district_health_indicators`
# MAGIC
# MAGIC **This is a read-only investigation.** Nothing is cleaned, overwritten, inserted into, or otherwise
# MAGIC modified in any source table. No packages are installed and no LLM is called. No permanent tables
# MAGIC or files are written — all results stay in this notebook as named DataFrames and displayed tables.
# MAGIC
# MAGIC Run the cells top to bottom. Sections:
# MAGIC
# MAGIC 1. Inventory — observed vs expected shapes, full schema inventory
# MAGIC 2. Missingness and basic column profile — every column of every table
# MAGIC 3. Facility numeric fields — safe parsing, distribution stats, reconciliation with earlier profiles
# MAGIC 4. Facility identity and categories — duplicates and frequency tables
# MAGIC 5. JSON-encoded fields — permissive `ARRAY<STRING>` parsing
# MAGIC 6. Pincodes and the post-office reference
# MAGIC 7. Facility coordinates
# MAGIC 8. Date and boolean fields
# MAGIC 9. NFHS profile
# MAGIC 10. Reconciliation and share-back summary (every percentage states its denominator)

# COMMAND ----------

# DBTITLE 1,Configuration
# =====================================================================
# CONFIGURATION — run this cell first
# =====================================================================
# READ-ONLY profiling of the three Delta-shared source tables.
# Nothing is cleaned, overwritten, or written anywhere. No packages, no LLM calls.

from datetime import datetime, timezone
import uuid

from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql import Window as W

# ---- Fully qualified source table names -------------------------------------
# These names were resolved from accessible catalog metadata (the next cell
# re-verifies them at runtime). They are NOT guesses.
SRC_FACILITIES = "databricks_virtue_foundation_dataset_dais_2026.virtue_foundation_dataset.facilities"
SRC_PINCODES   = "databricks_virtue_foundation_dataset_dais_2026.virtue_foundation_dataset.india_post_pincode_directory"
SRC_NFHS       = "databricks_virtue_foundation_dataset_dais_2026.virtue_foundation_dataset.nfhs_5_district_health_indicators"

SOURCE_TABLES = {
    "facilities": SRC_FACILITIES,
    "india_post_pincode_directory": SRC_PINCODES,
    "nfhs_5_district_health_indicators": SRC_NFHS,
}

# ---- Baseline shapes from the previous profile ------------------------------
# These are comparison baselines, NOT assertions that must pass. Differences are reported.
EXPECTED_SHAPES = {
    "facilities":                         {"rows": 10088,  "columns": 51},
    "india_post_pincode_directory":      {"rows": 165627, "columns": None},  # not recorded previously
    "nfhs_5_district_health_indicators": {"rows": 706,    "columns": 109},
}

# ---- The two earlier profiles disagreed on these maxima --------------------
# Section 3 reports which one today's data matches.
EARLIER_PROFILE_MAXIMA = {
    "numberDoctors": [6000, 15000],
    "capacity":      [4000, 200000],
}

# ---- Run identity ------------------------------------------------------------
profile_started_at = datetime.now(timezone.utc)
as_of_date = profile_started_at.date()      # defaults to the execution date
profile_run_id = (f"profile_{as_of_date.isoformat()}_"
                  f"{profile_started_at.strftime('%H%M%S')}_{uuid.uuid4().hex[:8]}")

print(f"profile_run_id     = {profile_run_id}")
print(f"profile_started_at = {profile_started_at.isoformat()}")
print(f"as_of_date         = {as_of_date.isoformat()} (defaults to execution date)")
print(f"session timezone   = {spark.conf.get('spark.sql.session.timeZone')}")
print(f"Spark version      = {spark.version}")

# RUN collects small scalar results from every section for the Section 10 summary and checks.
RUN = {}

# ---- Shared baseline missingness definition (used by EVERY section) ---------
# A value is MISSING for this baseline when it is:
#   1. SQL NULL, 2. blank after trimming, or
#   3. a literal missing marker: trimmed, case-insensitive exact match
#      to "null", "none", "n/a", or "nan".
MISSING_MARKERS = ["null", "none", "n/a", "nan"]

def string_category_col(v):
    """Classify a string Column into EXACTLY ONE category:
    'SQL NULL' | 'blank' | 'missing marker' | 'present'."""
    t = F.trim(v)
    return (F.when(v.isNull(), F.lit("SQL NULL"))
             .when(t == F.lit(""), F.lit("blank"))
             .when(F.lower(t).isin(MISSING_MARKERS), F.lit("missing marker"))
             .otherwise(F.lit("present")))

def string_category(colname):
    """string_category_col applied to a column by name."""
    return string_category_col(F.col(colname))

def is_missing_col(v):
    """True when a string Column value is missing per the baseline definition."""
    t = F.trim(v)
    return v.isNull() | (t == F.lit("")) | F.lower(t).isin(MISSING_MARKERS)

def normalize_ws(v):
    """Lowercase, trim, and collapse internal whitespace — used ONLY for
    duplicate-pair detection, never to change stored values."""
    return F.lower(F.regexp_replace(F.trim(v), r"\s+", " "))

def try_cast_double(colname):
    """try_cast(trim(col) AS DOUBLE). Only whitespace is trimmed before parsing.
    Commas, units, parentheses etc. are intentionally NOT stripped — such values
    become parse failures and are reported, never silently repaired."""
    return F.expr(f"try_cast(trim(`{colname}`) as double)")

# COMMAND ----------

# DBTITLE 1,Source discovery validation, load, cache
# =====================================================================
# SOURCE DISCOVERY VALIDATION, LOAD, AND ONE-TIME CACHE
# =====================================================================
# The configured fully qualified names are re-verified against live catalog metadata.
# If several tables with the same name existed, this cell STOPS and lists them so the
# correct tables can be chosen — it never silently picks one.

candidate_rows = spark.sql("""
    SELECT table_catalog, table_schema, table_name
    FROM system.information_schema.tables
    WHERE lower(table_name) IN ('facilities',
                                'india_post_pincode_directory',
                                'nfhs_5_district_health_indicators')
""").collect()
candidates = [(r["table_catalog"], r["table_schema"], r["table_name"]) for r in candidate_rows]
print(f"Tables with these names found in accessible catalog metadata: {len(candidates)}")
for c in candidates:
    print("  " + ".".join(c))

ambiguous = []
for logical, fqn in SOURCE_TABLES.items():
    matches = [".".join(c) for c in candidates if c[2] == logical]
    if fqn not in matches:
        raise ValueError(f"Configured table for '{logical}' ({fqn}) was not found.\n"
                         f"  Candidates found: {matches}\n"
                         "  Fix SOURCE_TABLES in the configuration cell.")
    if len(matches) > 1:
        ambiguous.append((logical, matches))
if ambiguous:
    for logical, matches in ambiguous:
        print(f"AMBIGUOUS — multiple candidates for '{logical}':")
        for m in matches:
            print("   ", m)
    raise ValueError("Multiple candidates found. Update SOURCE_TABLES in the configuration "
                     "cell with the correct fully qualified names, then re-run from the top.")
print("\nAll three configured tables resolve uniquely. Loading each ONCE and caching...")

# Load each source table once, cache it, and materialize the cache with count(),
# so every section below profiles exactly the same input DataFrame.
SRC_DFS = {logical: spark.table(fqn).cache() for logical, fqn in SOURCE_TABLES.items()}
SRC_COUNTS = {logical: df.count() for logical, df in SRC_DFS.items()}
SRC_SCHEMA_FIELDS = {
    logical: [(f.name, f.dataType.simpleString(), f.nullable) for f in df.schema.fields]
    for logical, df in SRC_DFS.items()
}
SRC_SCHEMA_TYPES = {
    logical: {name: dtype for (name, dtype, _) in SRC_SCHEMA_FIELDS[logical]}
    for logical in SOURCE_TABLES
}

# Best-effort source versions (Delta-shared sources may not expose them).
SRC_VERSIONS = {}
for logical, fqn in SOURCE_TABLES.items():
    version = "source version unavailable"
    try:
        detail = spark.sql(f"DESCRIBE DETAIL {fqn}").collect()
        if detail and detail[0].asDict().get("version") is not None:
            version = str(detail[0]["version"])
    except Exception:
        pass
    SRC_VERSIONS[logical] = version
    print(f"{logical}: rows={SRC_COUNTS[logical]:,}, columns={len(SRC_SCHEMA_FIELDS[logical])}, "
          f"version='{SRC_VERSIONS[logical]}'")

print()
print("NOTE: the three source tables were read independently. They do NOT form a")
print("transactionally consistent snapshot; no point-in-time consistency is claimed.")

# COMMAND ----------

# DBTITLE 1,Section 1 header
# MAGIC %md
# MAGIC ## Section 1 — Inventory
# MAGIC
# MAGIC Observed table shapes versus the previous profile's baselines, then the full schema inventory
# MAGIC (`source_table`, `column_name`, `data_type`, `nullable`) for all three tables. Differences from the
# MAGIC baselines are reported, not treated as failures.

# COMMAND ----------

# DBTITLE 1,Section 1: Inventory tables
# =====================================================================
# SECTION 1 — INVENTORY
# =====================================================================
shape_rows = []
for logical in SOURCE_TABLES:
    exp = EXPECTED_SHAPES[logical]
    obs_rows, obs_cols = SRC_COUNTS[logical], len(SRC_SCHEMA_FIELDS[logical])
    exp_rows, exp_cols = exp["rows"], exp["columns"]
    shape_rows.append((
        SOURCE_TABLES[logical],
        obs_rows, exp_rows, obs_rows - exp_rows,
        obs_cols, exp_cols, (obs_cols - exp_cols) if exp_cols is not None else None,
    ))
shape_comparison_df = spark.createDataFrame(shape_rows,
    "source_table string, observed_row_count long, expected_row_count long, "
    "row_count_difference long, observed_column_count long, expected_column_count long, "
    "column_count_difference long")
display(shape_comparison_df)
RUN["shape_diffs"] = [(r[0], r[3], r[6]) for r in shape_rows]

# Full schema inventory, in each table's column order.
inventory_rows = [
    (SOURCE_TABLES[logical], name, dtype, nullable)
    for logical in SOURCE_TABLES
    for (name, dtype, nullable) in SRC_SCHEMA_FIELDS[logical]
]
schema_inventory_df = spark.createDataFrame(inventory_rows,
    "source_table string, column_name string, data_type string, nullable boolean")
display(schema_inventory_df)
print("(The india_post_pincode_directory column count was not recorded in the previous")
print(" profile, so its expected column count and difference are shown as null.)")

# COMMAND ----------

# DBTITLE 1,Section 2 header
# MAGIC %md
# MAGIC ## Section 2 — Missingness and basic column profile
# MAGIC
# MAGIC Every column of every table is profiled. Each value is classified into **exactly one** category:
# MAGIC
# MAGIC * **String columns**: SQL NULL | blank after trimming | literal missing marker (trimmed, case-insensitive
# MAGIC   exact match to `null` / `none` / `n/a` / `nan`) | present.
# MAGIC * **Non-string columns**: SQL NULL | numeric NaN (only for double/float, where `isnan` applies) | present.
# MAGIC
# MAGIC `unknown`, `-`, `0`, `false`, `[]`, and `{}` count as **present** for this baseline; their frequencies
# MAGIC are shown in the second cell so their meanings can be decided later. These missing markers are a
# MAGIC baseline definition, NOT assumed to be the final cleaning rule for every field.
# MAGIC
# MAGIC For string columns, `distinct_present_count` uses trimmed values and preserves case.
# MAGIC `effective_missing_pct` = 100 × (SQL NULL + blank + literal marker + NaN) / `total_rows` — the
# MAGIC denominator (all rows of that table) is shown in each row as `total_rows`.

# COMMAND ----------

# DBTITLE 1,Section 2: column profile + sum assertion
# =====================================================================
# SECTION 2 — MISSINGNESS AND BASIC COLUMN PROFILE (all columns, all tables)
# =====================================================================
def profile_columns(df, logical_name):
    """Profile every column of one table into mutually exclusive categories.
    Returns (records, list_of_columns_failing_the_sum_check)."""
    fields = df.schema.fields
    total = SRC_COUNTS[logical_name]
    agg_exprs, col_meta = [], []
    for f in fields:
        c = f.name
        is_str = isinstance(f.dataType, T.StringType)
        is_float = isinstance(f.dataType, (T.DoubleType, T.FloatType))
        col_meta.append((c, f.dataType.simpleString()))
        if is_str:
            cat = string_category(c)
            val = F.trim(F.col(c))      # distinct present values: trimmed, case preserved
        else:
            v = F.col(c)
            if is_float:
                cat = (F.when(v.isNull(), F.lit("SQL NULL"))
                        .when(F.isnan(v), F.lit("NaN"))
                        .otherwise(F.lit("present")))
            else:                       # ints, decimals, etc.: isnan does not apply
                cat = F.when(v.isNull(), F.lit("SQL NULL")).otherwise(F.lit("present"))
            val = v
        agg_exprs += [
            F.sum(F.when(cat == "SQL NULL", 1).otherwise(0)).alias(f"{c}::null"),
            F.sum(F.when(cat == "blank", 1).otherwise(0)).alias(f"{c}::blank"),
            F.sum(F.when(cat == "missing marker", 1).otherwise(0)).alias(f"{c}::marker"),
            F.sum(F.when(cat == "NaN", 1).otherwise(0)).alias(f"{c}::nan"),
            F.sum(F.when(cat == "present", 1).otherwise(0)).alias(f"{c}::present"),
            F.count_distinct(F.when(cat == "present", val)).alias(f"{c}::distinct"),
        ]
    row = df.agg(*agg_exprs).collect()[0].asDict()

    records, failures = [], []
    for c, dtype in col_meta:
        n_null    = row[f"{c}::null"]
        n_blank   = row[f"{c}::blank"]
        n_marker  = row[f"{c}::marker"]
        n_nan     = row[f"{c}::nan"]
        n_present = row[f"{c}::present"]
        if n_null + n_blank + n_marker + n_nan + n_present != total:
            failures.append(c)
        missing_total = n_null + n_blank + n_marker + n_nan
        records.append((
            SOURCE_TABLES[logical_name], c, dtype, total,
            n_null, n_blank, n_marker, n_nan, n_present,
            round(100.0 * missing_total / total, 4) if total else None,
            row[f"{c}::distinct"],
        ))
    return records, failures

all_records, sum_failures = [], {}
for logical in SOURCE_TABLES:
    recs, fails = profile_columns(SRC_DFS[logical], logical)
    all_records += recs
    sum_failures[logical] = fails

column_profile_df = spark.createDataFrame(all_records,
    "source_table string, column_name string, data_type string, total_rows long, "
    "sql_null_count long, blank_count long, literal_missing_count long, numeric_nan_count long, "
    "present_count long, effective_missing_pct double, distinct_present_count long")
display(column_profile_df)

# Assert: the mutually exclusive category counts sum to total_rows for EVERY column.
assert not any(sum_failures.values()), (
    "Category counts do not sum to total_rows for: "
    + str({k: v for k, v in sum_failures.items() if v}))
print("ASSERTION PASSED: for every column of every table, the mutually exclusive category "
      "counts (sql_null + blank + literal_missing + numeric_nan + present) sum to total_rows.")
RUN["column_profile_sum_failures"] = sum_failures

# COMMAND ----------

# DBTITLE 1,Section 2: present-token frequencies
# =====================================================================
# SECTION 2 (continued) — FREQUENCIES OF TOKENS THAT COUNT AS PRESENT
# =====================================================================
# 'unknown', '-', '0', 'false', '[]', '{}' are PRESENT in the baseline. Their frequencies
# are reported separately (trimmed, case-insensitive match) so their meanings can be
# decided later — they are NOT assumed to be the final cleaning rule for every field.

TOKENS = ["unknown", "-", "0", "false", "[]", "{}"]

def token_frequencies(df, logical_name):
    string_cols = [f.name for f in df.schema.fields if isinstance(f.dataType, T.StringType)]
    pairs = ", ".join(f"'{c}', lower(trim(`{c}`))" for c in string_cols)
    long_df = df.selectExpr(f"stack({len(string_cols)}, {pairs}) as (column_name, token_value)")
    return (long_df
            .filter(F.col("token_value").isin(TOKENS))
            .groupBy("column_name", F.col("token_value").alias("token"))
            .count())

token_freq_df = None
for logical in SOURCE_TABLES:
    t = (token_frequencies(SRC_DFS[logical], logical)
         .withColumn("source_table", F.lit(SOURCE_TABLES[logical])))
    token_freq_df = t if token_freq_df is None else token_freq_df.unionByName(t)
display(token_freq_df.orderBy("source_table", "column_name", "token"))
print("(Rows appear only where the token occurs; absent rows mean the token never occurs "
      "in that column. Denominator for any per-column share: that column's total_rows.)")

# COMMAND ----------

# DBTITLE 1,Section 3 header
# MAGIC %md
# MAGIC ## Section 3 — Facility numeric fields
# MAGIC
# MAGIC Safe parsing: values are trimmed and then `try_cast` to double — commas, units, parentheses,
# MAGIC and other characters are deliberately NOT stripped, so such values surface as parse failures.
# MAGIC Nonfinite values (NaN, ±Infinity) are kept separate from valid finite numbers. The configured
# MAGIC fields are checked against the actual schema; missing fields are reported, never silently omitted.
# MAGIC
# MAGIC The distribution stats (min / p25 / median / p75 / p95 / max) are computed over **finite parsed
# MAGIC values only**. For `yearEstablished` no lower historical cutoff is invented; "future" means later
# MAGIC than the as-of year. Units of `area` and `capacity` are not stated in the source and are not
# MAGIC assumed. The doctors and capacity maxima are reconciled against the two earlier profiles
# MAGIC (≈ 6,000 vs 15,000 doctors; ≈ 4,000 vs 200,000 capacity).

# COMMAND ----------

# DBTITLE 1,Section 3: availability + safe-parsed long frame
# =====================================================================
# SECTION 3 — FACILITY NUMERIC FIELDS
# =====================================================================
facil_df = SRC_DFS["facilities"]
facil_cols = set(facil_df.columns)
total_fac = SRC_COUNTS["facilities"]

NUMERIC_FIELDS = [
    "yearEstablished", "area", "numberDoctors", "capacity",
    "distinct_social_media_presence_count",
    "number_of_facts_about_the_organization",
    "post_metrics_post_count",
    "engagement_metrics_n_followers",
    "engagement_metrics_n_likes",
    "engagement_metrics_n_engagements",
    "latitude", "longitude",
]
numeric_field_availability_df = spark.createDataFrame(
    [(c, "available" if c in facil_cols else "MISSING from facilities schema") for c in NUMERIC_FIELDS],
    "configured_field string, status string")
display(numeric_field_availability_df)

available_numeric_fields = [c for c in NUMERIC_FIELDS if c in facil_cols]
missing_numeric_fields = [c for c in NUMERIC_FIELDS if c not in facil_cols]
if missing_numeric_fields:
    print("WARNING — configured fields missing from the facilities schema (reported, NOT omitted):")
    for c in missing_numeric_fields:
        print("   ", c)
if not available_numeric_fields:
    raise ValueError("No configured numeric field is available in the facilities schema.")

# One long DataFrame: one row per (facility x numeric field). latitude/longitude are already
# double, so they are cast to string to give every field the same raw_value form.
facil_types = SRC_SCHEMA_TYPES["facilities"]
num_pairs = ", ".join(
    (f"'{c}', cast(`{c}` as string)" if facil_types[c] in ("double", "float") else f"'{c}', `{c}`")
    for c in available_numeric_fields)
facil_num_long_df = (facil_df
    .selectExpr("`unique_id`", "`name`",
                f"stack({len(available_numeric_fields)}, {num_pairs}) as (column_name, raw_value)")
    .withColumn("baseline_category", string_category_col(F.col("raw_value")))
    .withColumn("parsed_value", try_cast_double("raw_value"))   # trim ONLY; no comma/unit stripping
    .withColumn("parse_class",
        F.when(F.col("baseline_category") != "present", F.lit("missing (baseline)"))
         .when(F.col("parsed_value").isNull(), F.lit("parse failure"))
         .when(F.isnan(F.col("parsed_value"))
               | (F.col("parsed_value") == float("inf"))
               | (F.col("parsed_value") == float("-inf")), F.lit("nonfinite"))
         .otherwise(F.lit("finite")))
    .withColumn("finite_value", F.when(F.col("parse_class") == "finite", F.col("parsed_value")))
    .cache())
print(f"facil_num_long_df: {facil_num_long_df.count():,} rows = "
      f"{len(available_numeric_fields)} available fields x {total_fac:,} facilities")

# COMMAND ----------

# DBTITLE 1,Section 3: numeric profile stats
# Distribution statistics per numeric field (finite parsed values only).
numeric_profile_df = (facil_num_long_df.groupBy("column_name").agg(
    F.count(F.when(F.col("baseline_category") == "present", 1)).alias("present_count"),
    F.count(F.when(F.col("parse_class") == "finite", 1)).alias("finite_parse_success_count"),
    F.count(F.when(F.col("parse_class") == "parse failure", 1)).alias("parse_failure_count"),
    F.count(F.when(F.col("parse_class") == "nonfinite", 1)).alias("nonfinite_count"),
    F.count(F.when(F.col("finite_value") < 0, 1)).alias("negative_count"),
    F.count(F.when(F.col("finite_value") == 0, 1)).alias("zero_count"),
    F.count(F.when(F.expr("finite_value != floor(finite_value)"), 1)).alias("fractional_count"),
    F.min("finite_value").alias("min"),
    F.expr("percentile(finite_value, 0.25)").alias("p25"),
    F.expr("percentile(finite_value, 0.5)").alias("median"),
    F.expr("percentile(finite_value, 0.75)").alias("p75"),
    F.expr("percentile(finite_value, 0.95)").alias("p95"),
    F.max("finite_value").alias("max")))
display(numeric_profile_df)
numprof = {r["column_name"]: r.asDict() for r in numeric_profile_df.collect()}
RUN["numeric_profile"] = numprof

# COMMAND ----------

# DBTITLE 1,Section 3: parentheses + parse failures
# Values enclosed in parentheses — counted and shown, never reinterpreted.
paren_condition = ((F.col("baseline_category") == "present")
                  & F.col("raw_value").rlike(r"^\(.*\)$"))
parenthesized_counts_df = (facil_num_long_df.filter(paren_condition)
    .groupBy("column_name").agg(F.count("*").alias("parenthesized_row_count")))
display(parenthesized_counts_df)

paren_examples_df = (facil_num_long_df.filter(paren_condition)
    .groupBy("column_name", "raw_value").count()
    .withColumn("rn", F.row_number().over(
        W.partitionBy("column_name").orderBy(F.desc("count"), F.col("raw_value"))))
    .filter(F.col("rn") <= 5)
    .select("column_name", "raw_value", "count"))
display(paren_examples_df)

# Up to 10 distinct parse-failure examples per field, with occurrence counts.
parse_failure_examples_df = (facil_num_long_df
    .filter(F.col("parse_class") == "parse failure")
    .groupBy("column_name", "raw_value").count()
    .withColumn("rn", F.row_number().over(
        W.partitionBy("column_name").orderBy(F.desc("count"), F.col("raw_value"))))
    .filter(F.col("rn") <= 10)
    .select("column_name", "raw_value", "count"))
display(parse_failure_examples_df)

# COMMAND ----------

# DBTITLE 1,Section 3: top values, yearEstablished, maxima reconciliation
# 10 largest successfully parsed values — numberDoctors, capacity, area.
# (Units of area/capacity are not stated in the source and are NOT assumed.)
top_fields = [c for c in ["numberDoctors", "capacity", "area"] if c in available_numeric_fields]
top10_largest_df = (facil_num_long_df
    .filter(F.col("column_name").isin(top_fields) & (F.col("parse_class") == "finite"))
    .withColumn("rn", F.row_number().over(
        W.partitionBy("column_name").orderBy(F.desc("finite_value"))))
    .filter(F.col("rn") <= 10)
    .select("column_name", "unique_id", "name",
            F.col("raw_value").alias("original_raw_value"),
            F.col("finite_value").alias("parsed_value")))
display(top10_largest_df)

# yearEstablished — no invented lower historical cutoff; 'future' = later than the as-of year.
if "yearEstablished" in available_numeric_fields:
    year_df = facil_num_long_df.filter((F.col("column_name") == "yearEstablished")
                                       & (F.col("parse_class") == "finite"))
    is_zero   = F.col("finite_value") == 0
    is_frac   = F.expr("finite_value != floor(finite_value)")
    is_neg    = F.col("finite_value") < 0
    is_future = F.col("finite_value") > F.lit(as_of_date.year)
    year_established_stats_df = year_df.agg(
        F.count(F.when(is_zero, 1)).alias("zero_year_count"),
        F.count(F.when(is_frac, 1)).alias("fractional_year_count"),
        F.count(F.when(is_neg, 1)).alias("negative_year_count"),
        F.count(F.when(is_future, 1)).alias("future_year_count"),
        F.min("finite_value").alias("min_year"),
        F.max("finite_value").alias("max_year"))
    display(year_established_stats_df)
    display(year_df.filter(is_zero | is_frac | is_neg | is_future)
            .groupBy("finite_value").count().orderBy("finite_value"))
    RUN["year_established_stats"] = year_established_stats_df.collect()[0].asDict()

# Reconcile doctors/capacity maxima against the two earlier profiles (they disagreed).
maxima_reconciliation_rows = []
for field_name, baselines in EARLIER_PROFILE_MAXIMA.items():
    observed = numprof.get(field_name, {}).get("max")
    if observed is None:
        matches = "field unavailable or has no finite values"
    else:
        close = [b for b in baselines if abs(observed - b) / b <= 0.10]
        matches = (f"matches earlier profile value ~{close[0]:,}" if close
                   else "matches NEITHER earlier profile value")
    maxima_reconciliation_rows.append((
        field_name, observed,
        " or ".join(f"~{b:,}" for b in baselines), matches))
maxima_reconciliation_df = spark.createDataFrame(maxima_reconciliation_rows,
    "column_name string, observed_max double, earlier_profile_values string, reconciliation string")
display(maxima_reconciliation_df)
RUN["maxima_reconciliation"] = maxima_reconciliation_rows

# COMMAND ----------

# DBTITLE 1,Section 4 header
# MAGIC %md
# MAGIC ## Section 4 — Facility identity and categories
# MAGIC
# MAGIC Duplicate detection for `unique_id`, exact duplicate rows across **all** original source columns,
# MAGIC and duplicate normalized names (lowercase + trim + collapsed whitespace ONLY). Name or cluster
# MAGIC matches are hints, never proof of duplication. Frequency tables keep null/blank/literal-marker
# MAGIC categories visible. The India/IN country-code pairing is bucketed, and suspicious category values
# MAGIC (URLs, UUID-shaped, numeric-only) are flagged as **heuristics** — not confirmed column misalignment.

# COMMAND ----------

# DBTITLE 1,Section 4: identity and duplicates
# =====================================================================
# SECTION 4 — FACILITY IDENTITY AND CATEGORIES
# =====================================================================
uid_present = string_category("unique_id") == "present"
cid_present = string_category("cluster_id") == "present"

identity_overview_df = facil_df.agg(
    F.count(F.when(is_missing_col(F.col("unique_id")), 1)).alias("unique_id_missing_count"),
    F.count(F.when(is_missing_col(F.col("cluster_id")), 1)).alias("cluster_id_missing_count"),
    F.count_distinct(F.when(uid_present, F.col("unique_id"))).alias("distinct_nonmissing_unique_id"),
    F.count_distinct(F.when(cid_present, F.col("cluster_id"))).alias("distinct_nonmissing_cluster_id"))
display(identity_overview_df)

# Duplicate unique_id groups (among nonmissing unique_ids).
uid_groups = (facil_df.filter(uid_present)
    .groupBy("unique_id").agg(F.count("*").alias("n_rows"))
    .filter(F.col("n_rows") > 1))
duplicate_id_stats_df = uid_groups.agg(
    F.count("*").alias("duplicate_unique_id_groups"),
    F.sum("n_rows").alias("total_rows_in_duplicate_groups"),
    F.sum(F.col("n_rows") - 1).alias("excess_rows_beyond_one_per_id"))
display(duplicate_id_stats_df)
RUN["duplicate_id_stats"] = duplicate_id_stats_df.collect()[0].asDict()

# Up to 20 duplicate-id example rows.
uid_window = W.partitionBy("unique_id")
dup_id_examples_df = (facil_df.filter(uid_present)
    .withColumn("n_in_group", F.count("*").over(uid_window))
    .filter(F.col("n_in_group") > 1)
    .orderBy("unique_id", "name")
    .select("unique_id", "name", "cluster_id",
            F.col("address_stateOrRegion").alias("state"),
            F.col("address_city").alias("city"),
            F.col("address_zipOrPostcode").alias("PIN"),
            "latitude", "longitude")
    .limit(20))
display(dup_id_examples_df)

# Exact duplicate rows across ALL original source columns.
exact_dup_groups = (facil_df.groupBy(facil_df.columns)
    .agg(F.count("*").alias("n_rows")).filter(F.col("n_rows") > 1))
exact_duplicate_stats_df = exact_dup_groups.agg(
    F.count("*").alias("exact_duplicate_row_groups"),
    F.sum("n_rows").alias("total_rows_in_exact_duplicate_groups"),
    F.sum(F.col("n_rows") - 1).alias("excess_rows"))
display(exact_duplicate_stats_df)
RUN["exact_duplicate_stats"] = exact_duplicate_stats_df.collect()[0].asDict()

# Duplicate normalized-name groups: lowercase, trim, collapsed whitespace ONLY.
name_groups = (facil_df.filter(string_category("name") == "present")
    .select(normalize_ws(F.col("name")).alias("name_normalized"))
    .groupBy("name_normalized").agg(F.count("*").alias("n_rows"))
    .filter(F.col("n_rows") > 1))
duplicate_name_stats_df = name_groups.agg(
    F.count("*").alias("duplicate_normalized_name_groups"),
    F.sum("n_rows").alias("rows_in_duplicate_name_groups"),
    F.sum(F.col("n_rows") - 1).alias("excess_rows"))
display(duplicate_name_stats_df)
RUN["duplicate_name_stats"] = duplicate_name_stats_df.collect()[0].asDict()

# COMMAND ----------

# DBTITLE 1,Section 4: category frequency tables
# Frequency tables — null/blank/literal-marker categories stay visible as explicit labels.
CATEGORY_FIELDS = ["facilityTypeId", "operatorTypeId", "organization_type", "source",
                   "address_country", "address_countryCode", "address_stateOrRegion"]
avail_cat_fields = [c for c in CATEGORY_FIELDS if c in facil_cols]
missing_cat_fields = [c for c in CATEGORY_FIELDS if c not in facil_cols]
if missing_cat_fields:
    print("WARNING — configured categorical fields missing from schema:", missing_cat_fields)

def display_label(v):
    """Missing categories stay visible as explicit labels; present values shown trimmed."""
    return (F.when(v.isNull(), F.lit("<SQL NULL>"))
             .when(F.trim(v) == F.lit(""), F.lit("<blank>"))
             .when(F.lower(F.trim(v)).isin(MISSING_MARKERS), F.lit("<missing marker>"))
             .otherwise(F.trim(v)))

cat_pairs = ", ".join(f"'{c}', `{c}`" for c in avail_cat_fields)
category_freq_df = (facil_df
    .selectExpr(f"stack({len(avail_cat_fields)}, {cat_pairs}) as (column_name, raw_value)")
    .select("column_name", display_label(F.col("raw_value")).alias("value_label"))
    .groupBy("column_name", "value_label").count()
    .orderBy("column_name", F.desc("count")))
display(category_freq_df)
print("(One combined table across the categorical fields, sorted by field then frequency;")
print(" denominator for any share: all facility rows.)")

# COMMAND ----------

# DBTITLE 1,Section 4: country pairing + suspicious values
# address_country paired with address_countryCode, plus India/IN claim buckets.
if "address_country" in facil_cols and "address_countryCode" in facil_cols:
    paired_country_df = (facil_df.select(
            display_label(F.col("address_country")).alias("address_country"),
            display_label(F.col("address_countryCode")).alias("address_countryCode"))
        .groupBy("address_country", "address_countryCode").count()
        .orderBy(F.desc("count")))
    display(paired_country_df)

    cc, cd = F.col("address_country"), F.col("address_countryCode")
    country_is_india = F.lower(F.trim(cc)) == F.lit("india")
    code_is_in       = F.lower(F.trim(cd)) == F.lit("in")
    either_missing   = is_missing_col(cc) | is_missing_col(cd)
    claim_bucket = (F.when(either_missing, F.lit("at least one claim is missing"))
        .when(country_is_india & code_is_in, F.lit("both claims are India/IN"))
        .when(country_is_india != code_is_in,
              F.lit("exactly one claim is India/IN (other present, disagrees)"))
        .otherwise(F.lit("both present, neither claims India/IN")))
    country_claims_df = (facil_df.select(claim_bucket.alias("claim_bucket"))
        .groupBy("claim_bucket").count())
    display(country_claims_df)
    cc_counts = {r["claim_bucket"]: r["count"] for r in country_claims_df.collect()}
    assert sum(cc_counts.values()) == total_fac, "country-claim buckets do not sum to total rows"
    print("ASSERTION PASSED: country-claim buckets sum to the facility row count.")
    RUN["country_claims"] = cc_counts
else:
    RUN["country_claims"] = {"address country columns unavailable": total_fac}

# Suspicious category values — HEURISTICS ONLY (possible column misalignment), not confirmed.
cat_long_df = (facil_df
    .selectExpr(f"stack({len(avail_cat_fields)}, {cat_pairs}) as (column_name, raw_value)")
    .filter(string_category_col(F.col("raw_value")) == "present"))
SUSPICION_HEURISTICS = [
    ("contains a URL", F.col("raw_value").rlike(r"(?i)(https?://|www\.)")),
    ("UUID-shaped", F.col("raw_value").rlike(
        r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$")),
    ("numeric-only", F.col("raw_value").rlike(r"^[0-9]+$")),
]
suspicious_rows = []
for hlabel, hcond in SUSPICION_HEURISTICS:
    for r in cat_long_df.filter(hcond).groupBy("column_name").agg(F.count("*").alias("n_rows")).collect():
        if r["n_rows"] > 0:
            examples = [x["raw_value"] for x in
                        cat_long_df.filter(hcond & (F.col("column_name") == r["column_name"]))
                        .select(F.trim(F.col("raw_value")).alias("raw_value"))
                        .distinct().limit(3).collect()]
            suspicious_rows.append((r["column_name"], hlabel, r["n_rows"], " | ".join(examples)))
if suspicious_rows:
    suspicious_values_df = spark.createDataFrame(suspicious_rows,
        "column_name string, heuristic string, matching_rows long, distinct_examples string")
    display(suspicious_values_df)
    print("(Heuristics only — these are possible signs of column misalignment, not proof.)")
else:
    print("No suspicious category values found by the three heuristics.")

# COMMAND ----------

# DBTITLE 1,Section 5 header
# MAGIC %md
# MAGIC ## Section 5 — JSON-encoded fields
# MAGIC
# MAGIC Each field is tested with permissive `from_json` parsing against the schema `ARRAY<STRING>`.
# MAGIC A value that does not yield a non-null array is reported as **"not parseable as ARRAY&lt;STRING&gt;"** —
# MAGIC NOT as "malformed JSON", because another JSON shape may still be valid. Source values are never
# MAGIC modified or deduplicated; examples are truncated to 300 characters for display only.

# COMMAND ----------

# DBTITLE 1,Section 5: JSON ARRAY<STRING> profile
# =====================================================================
# SECTION 5 — JSON-ENCODED FIELDS
# =====================================================================
JSON_FIELDS = ["websites", "phone_numbers", "specialties", "source_urls",
               "affiliationTypeIds", "source_types", "source_ids", "countries"]
json_field_availability_df = spark.createDataFrame(
    [(c, "available" if c in facil_cols else "MISSING from facilities schema") for c in JSON_FIELDS],
    "configured_field string, status string")
display(json_field_availability_df)
available_json_fields = [c for c in JSON_FIELDS if c in facil_cols]
if len(available_json_fields) < len(JSON_FIELDS):
    print("WARNING — JSON fields missing from the schema:",
          [c for c in JSON_FIELDS if c not in facil_cols])

def with_json_status(field):
    """Per-facility frame for one JSON field: raw value, permissive ARRAY<STRING> parse,
    input status, and element-quality flags."""
    base = facil_df.select(
        F.lit(field).alias("json_field"),
        F.col(field).alias("raw_value"),
        F.from_json(F.col(field), "ARRAY<STRING>").alias("parsed_array"))
    a = F.col("parsed_array")
    nonblank = F.filter(a, lambda x: x.isNotNull() & (F.trim(x) != F.lit("")))
    nonblank_trimmed = F.transform(nonblank, lambda x: F.trim(x))
    return base.select(
        "json_field", "raw_value", "parsed_array",
        (F.when(is_missing_col(F.col("raw_value")), F.lit("missing input"))
          .when(a.isNull(), F.lit("not parseable as ARRAY<STRING>"))
          .when(F.size(a) == 0, F.lit("parsed empty array"))
          .otherwise(F.lit("parsed nonempty array"))).alias("status"),
        F.coalesce(F.exists(a, lambda x: x.isNull() | (F.trim(x) == F.lit(""))),
                   F.lit(False)).alias("has_null_or_blank_element"),
        F.coalesce(F.size(F.array_distinct(nonblank_trimmed)) != F.size(nonblank),
                   F.lit(False)).alias("has_duplicate_elements"))

json_long_df = None
for field in available_json_fields:
    framed = with_json_status(field)
    json_long_df = framed if json_long_df is None else json_long_df.unionByName(framed)
json_long_df = json_long_df.cache()

json_profile_df = (json_long_df.groupBy("json_field").agg(
    F.count(F.when(F.col("status") == "missing input", 1)).alias("missing_input_count"),
    F.count(F.when(F.col("status") == "not parseable as ARRAY<STRING>", 1)).alias("not_parseable_count"),
    F.count(F.when(F.col("status") == "parsed empty array", 1)).alias("empty_array_count"),
    F.count(F.when(F.col("status") == "parsed nonempty array", 1)).alias("nonempty_array_count"),
    F.count(F.when(F.col("has_null_or_blank_element"), 1)).alias("rows_with_null_or_blank_elements"),
    F.count(F.when(F.col("has_duplicate_elements"), 1)).alias("rows_with_duplicate_elements"),
    F.max(F.when(F.col("parsed_array").isNotNull(), F.size(F.col("parsed_array"))))
        .alias("max_array_length")))
display(json_profile_df)

# The input-status categories must reconcile to the total row count, per field.
json_counts = {r["json_field"]: r.asDict() for r in json_profile_df.collect()}
for field, jc in json_counts.items():
    total_status = (jc["missing_input_count"] + jc["not_parseable_count"]
                    + jc["empty_array_count"] + jc["nonempty_array_count"])
    assert total_status == total_fac, (
        f"JSON input-status categories for {field} sum to {total_status}, expected {total_fac}")
print("ASSERTION PASSED: JSON input-status categories reconcile to the facility row count "
      "for every field.")
RUN["json_profile"] = json_counts

# Examples — truncated to 300 characters for display; source values are NOT modified.
json_failure_examples_df = (json_long_df
    .filter(F.col("status") == "not parseable as ARRAY<STRING>")
    .select("json_field", F.expr("substring(raw_value, 1, 300)").alias("raw_value_truncated"))
    .groupBy("json_field", "raw_value_truncated").count()
    .withColumn("rn", F.row_number().over(W.partitionBy("json_field")
        .orderBy(F.desc("count"), F.col("raw_value_truncated"))))
    .filter(F.col("rn") <= 10)
    .select("json_field", "raw_value_truncated", "count"))
display(json_failure_examples_df)

json_duplicate_examples_df = (json_long_df
    .filter(F.col("has_duplicate_elements"))
    .select("json_field", F.expr("substring(raw_value, 1, 300)").alias("raw_value_truncated"))
    .groupBy("json_field", "raw_value_truncated").count()
    .withColumn("rn", F.row_number().over(W.partitionBy("json_field")
        .orderBy(F.desc("count"), F.col("raw_value_truncated"))))
    .filter(F.col("rn") <= 5)
    .select("json_field", "raw_value_truncated", "count"))
display(json_duplicate_examples_df)

# COMMAND ----------

# DBTITLE 1,Section 6 header
# MAGIC %md
# MAGIC ## Section 6 — Pincodes and the post-office reference
# MAGIC
# MAGIC Facility `address_zipOrPostcode` is profiled as a trimmed string; a syntactically valid PIN
# MAGIC matches `^[1-9][0-9]{5}$`. The India Post `pincode` column is converted to a string without
# MAGIC introducing a trailing decimal suffix for integral values; malformed PINs are reported, never
# MAGIC repaired. Valid facility PINs are compared with **distinct** valid reference PINs via a join
# MAGIC that cannot multiply facility rows.

# COMMAND ----------

# DBTITLE 1,Section 6: facility PIN profile
# =====================================================================
# SECTION 6 — PINCODES AND POST-OFFICE REFERENCE
# =====================================================================
# Facility PINs: profiled as a trimmed string.
pin_trim = F.trim(F.col("address_zipOrPostcode"))
pin_valid = pin_trim.rlike(r"^[1-9][0-9]{5}$")

fac_pin_row = facil_df.agg(
    F.count(F.when(is_missing_col(F.col("address_zipOrPostcode")), 1)).alias("missing_rows"),
    F.count(F.when(pin_valid, 1)).alias("syntactically_valid_rows"),
    F.count_distinct(F.when(pin_valid, pin_trim)).alias("distinct_valid_pins"),
    F.count(F.when((string_category("address_zipOrPostcode") == "present")
                   & (pin_valid == F.lit(False)), 1)).alias("present_but_invalid_rows"),
).collect()[0].asDict()
invalid_rows = fac_pin_row["present_but_invalid_rows"]
assert (fac_pin_row["missing_rows"] + fac_pin_row["syntactically_valid_rows"]
        + invalid_rows == total_fac), "facility PIN categories do not sum to total rows"
facility_pin_profile_df = spark.createDataFrame([(
    fac_pin_row["missing_rows"], fac_pin_row["syntactically_valid_rows"],
    invalid_rows, fac_pin_row["distinct_valid_pins"])],
    "missing_rows long, syntactically_valid_rows long, syntactically_invalid_rows long, "
    "distinct_valid_pins long")
display(facility_pin_profile_df)
print("ASSERTION PASSED: missing + valid + invalid facility PIN rows = total facility rows.")
RUN["facility_pin"] = {**fac_pin_row, "invalid_rows": invalid_rows}

invalid_pin_examples_df = (facil_df
    .select(pin_trim.alias("pin_trimmed"), pin_valid.alias("is_valid"),
            string_category("address_zipOrPostcode").alias("cat"))
    .filter((F.col("cat") == "present") & (F.col("is_valid") == F.lit(False)))
    .groupBy("pin_trimmed").count().orderBy(F.desc("count")).limit(20))
display(invalid_pin_examples_df)

# COMMAND ----------

# DBTITLE 1,Section 6: reference PIN + coordinates
# India Post reference: pincode converted to a string with NO trailing decimal suffix.
ref_df = SRC_DFS["india_post_pincode_directory"]
pin_type = SRC_SCHEMA_TYPES["india_post_pincode_directory"]["pincode"]
if pin_type in ("double", "float"):
    # Defensive branch: integral values must not gain a '.0' suffix.
    pc = F.col("pincode")
    ref_pin_str = F.when(pc == F.floor(pc), pc.cast("long").cast("string")).otherwise(pc.cast("string"))
else:
    # Integral storage (bigint here): a plain cast has no decimal suffix.
    ref_pin_str = F.col("pincode").cast("string")

ref_base_df = ref_df.select(
    ref_pin_str.alias("pin"),
    ref_pin_str.rlike(r"^[1-9][0-9]{5}$").alias("pin_valid"),
    normalize_ws(F.col("statename")).alias("state_norm"),
    normalize_ws(F.col("district")).alias("district_norm"),
    "officename", "district", "statename", "latitude", "longitude")

reference_pin_profile_df = ref_base_df.agg(
    F.count(F.lit(1)).alias("post_office_rows"),
    F.count_distinct(F.when(F.col("pin_valid"), F.col("pin"))).alias("distinct_valid_pins"),
    F.count(F.when(F.col("pin").isNull(), 1)).alias("null_pin_rows"),
    F.count(F.when(F.col("pin").isNotNull() & (F.col("pin_valid") == F.lit(False)), 1))
        .alias("invalid_pin_rows"))
display(reference_pin_profile_df)
RUN["reference_pin"] = reference_pin_profile_df.collect()[0].asDict()

# PINs served by multiple post-office rows, and PINs spanning >1 distinct normalized
# state/district pair (malformed PINs are NOT repaired).
po_per_pin_df = (ref_base_df.filter(F.col("pin_valid"))
    .groupBy("pin").agg(F.count("*").alias("n_post_offices")))
pins_with_multiple_offices = po_per_pin_df.filter(F.col("n_post_offices") > 1).count()

pin_pairs_df = (ref_base_df.filter(F.col("pin_valid"))
    .groupBy("pin", "state_norm", "district_norm").agg(F.count("*").alias("rows_for_pair")))
multi_pair_pins_df = (pin_pairs_df.groupBy("pin").agg(F.count("*").alias("n_pairs"))
    .filter(F.col("n_pairs") > 1))
multi_state_district_pins = multi_pair_pins_df.count()

reference_pin_multiplicity_df = spark.createDataFrame([
    ("PINs with multiple post-office rows", pins_with_multiple_offices),
    ("PINs with >1 distinct normalized state/district pair", multi_state_district_pins)],
    "metric string, value long")
display(reference_pin_multiplicity_df)

multi_pair_examples_df = (pin_pairs_df
    .join(multi_pair_pins_df, "pin")
    .orderBy(F.desc("n_pairs"), "pin", "state_norm", "district_norm")
    .select("pin", "n_pairs", "state_norm", "district_norm", "rows_for_pair")
    .limit(40))
display(multi_pair_examples_df)
RUN["pins_with_multiple_offices"] = pins_with_multiple_offices
RUN["multi_state_district_pins"] = multi_state_district_pins

# Reference latitude/longitude — safe parsing; malformed PINs/coords are NOT repaired.
ref_coords_df = (ref_base_df
    .select("officename", "district", "statename", "latitude", "longitude",
            try_cast_double("latitude").alias("lat_parsed"),
            try_cast_double("longitude").alias("lon_parsed"))
    .withColumn("coord_class",
        F.when(is_missing_col(F.col("latitude")) | is_missing_col(F.col("longitude")),
               F.lit("at least one missing"))
         .when(F.col("lat_parsed").isNull() | F.col("lon_parsed").isNull(),
               F.lit("present but failed to parse"))
         .when(F.isnan(F.col("lat_parsed")) | F.isnan(F.col("lon_parsed"))
               | (F.col("lat_parsed") == float("inf")) | (F.col("lat_parsed") == float("-inf"))
               | (F.col("lon_parsed") == float("inf")) | (F.col("lon_parsed") == float("-inf")),
               F.lit("parsed but nonfinite"))
         .when((F.col("lat_parsed") < -90) | (F.col("lat_parsed") > 90)
               | (F.col("lon_parsed") < -180) | (F.col("lon_parsed") > 180),
               F.lit("outside global ranges"))
         .otherwise(F.lit("within global ranges"))))

reference_coordinate_profile_df = (ref_coords_df.groupBy("coord_class").count()
    .withColumnRenamed("count", "row_count"))
display(reference_coordinate_profile_df)
ref_coord_anomalies_df = (ref_coords_df.filter(F.col("coord_class") != "within global ranges")
    .select("officename", "district", "statename", "latitude", "longitude", "coord_class")
    .limit(20))
display(ref_coord_anomalies_df)
RUN["reference_coord_classes"] = {r["coord_class"]: r["row_count"]
                                 for r in reference_coordinate_profile_df.collect()}

# COMMAND ----------

# DBTITLE 1,Section 6: facility vs reference PIN match
# Compare VALID facility PINs with DISTINCT valid reference PINs. The right side is
# deduplicated to one row per PIN, so the join cannot multiply facility rows.
fac_pin_rows_df = (facil_df
    .filter(pin_valid)
    .select(pin_trim.alias("facility_pin"))
    .groupBy("facility_pin").agg(F.count("*").alias("facility_row_count")))
ref_valid_pins_df = (ref_base_df.filter(F.col("pin_valid"))
    .select(F.col("pin").alias("reference_pin")).distinct())

pin_match_df = (fac_pin_rows_df
    .join(ref_valid_pins_df,
          fac_pin_rows_df["facility_pin"] == ref_valid_pins_df["reference_pin"], "left")
    .withColumn("match_status",
        F.when(ref_valid_pins_df["reference_pin"].isNull(), F.lit("unmatched"))
         .otherwise(F.lit("matched"))))

pin_match_summary_df = (pin_match_df.groupBy("match_status").agg(
    F.count("*").alias("distinct_pins"),
    F.sum("facility_row_count").alias("facility_rows")))
display(pin_match_summary_df)

pin_match_counts = {r["match_status"]: r.asDict() for r in pin_match_summary_df.collect()}
matched_rows   = pin_match_counts.get("matched", {}).get("facility_rows", 0)
unmatched_rows = pin_match_counts.get("unmatched", {}).get("facility_rows", 0)
assert matched_rows + unmatched_rows == fac_pin_row["syntactically_valid_rows"], (
    f"matched ({matched_rows}) + unmatched ({unmatched_rows}) facility rows != "
    f"syntactically valid facility PIN rows ({fac_pin_row['syntactically_valid_rows']})")
print("ASSERTION PASSED: matched + unmatched facility rows = syntactically valid facility PIN rows.")
RUN["pin_match"] = pin_match_counts

unmatched_pins_df = (pin_match_df.filter(F.col("match_status") == "unmatched")
    .select("facility_pin", "facility_row_count")
    .orderBy(F.desc("facility_row_count"), "facility_pin"))
print(f"Unmatched PINs (distinct): {pin_match_counts.get('unmatched', {}).get('distinct_pins', 0)}")
display(unmatched_pins_df)

# COMMAND ----------

# DBTITLE 1,Section 7 header
# MAGIC %md
# MAGIC ## Section 7 — Facility coordinates
# MAGIC
# MAGIC Coordinate pairs are classified into five mutually exclusive categories. Global ranges:
# MAGIC latitude [-90, 90], longitude [-180, 180]. Coarse India screening box: latitude [6, 38],
# MAGIC longitude [68, 98].
# MAGIC
# MAGIC **This rectangular screen does NOT establish whether a point is in India, nor whether it is in
# MAGIC its claimed state or district** — it is a coarse bounding check only. Rows at exactly (0, 0),
# MAGIC repeated coordinate pairs, and suspected swapped coordinates are flagged separately; nothing
# MAGIC is corrected automatically.

# COMMAND ----------

# DBTITLE 1,Section 7: coordinate classification and flags
# =====================================================================
# SECTION 7 — FACILITY COORDINATES
# =====================================================================
lat, lon = F.col("latitude"), F.col("longitude")   # stored as double in this source

def coord_class_expr():
    """Five mutually exclusive coordinate categories (see the section header)."""
    return (F.when(lat.isNull() | lon.isNull(), F.lit("at least one missing"))
        .when(F.isnan(lat) | F.isnan(lon) | (lat == float("inf")) | (lat == float("-inf"))
              | (lon == float("inf")) | (lon == float("-inf")),
              F.lit("both present, at least one unparseable or nonfinite"))
        .when((lat < -90) | (lat > 90) | (lon < -180) | (lon > 180),
              F.lit("both finite but outside global ranges"))
        .when((lat < 6) | (lat > 38) | (lon < 68) | (lon > 98),
              F.lit("within global ranges but outside coarse India screening box"))
        .otherwise(F.lit("inside coarse India screening box")))

coordinate_categories_df = (facil_df.select(coord_class_expr().alias("coordinate_category"))
    .groupBy("coordinate_category").count())
display(coordinate_categories_df)
coord_cats = {r["coordinate_category"]: r["count"] for r in coordinate_categories_df.collect()}
assert sum(coord_cats.values()) == total_fac, "coordinate categories do not sum to total rows"
print("ASSERTION PASSED: the five coordinate categories sum to the facility row count.")
RUN["coordinate_categories"] = coord_cats

# Separate flags: exact (0,0), repeated coordinate pairs, suspected swapped coordinates.
is_zero_zero = (lat == 0) & (lon == 0)
# lat holds an India-longitude-like value and lon an India-latitude-like one:
suspected_swapped = (lat >= 68) & (lat <= 98) & (lon >= 6) & (lon <= 38)

repeated_pairs_df = (facil_df.filter(lat.isNotNull() & lon.isNotNull())
    .groupBy("latitude", "longitude").agg(F.count("*").alias("n_rows"))
    .filter(F.col("n_rows") > 1)
    .orderBy(F.desc("n_rows"), "latitude", "longitude"))
repeated_pair_stats = repeated_pairs_df.agg(
    F.count("*").alias("repeated_coordinate_pair_groups"),
    F.sum("n_rows").alias("rows_in_repeated_pairs")).collect()[0].asDict()
coordinate_flags_df = facil_df.agg(
    F.count(F.when(is_zero_zero, 1)).alias("rows_at_exactly_zero_zero"),
    F.count(F.when(suspected_swapped, 1)).alias("rows_with_suspected_swapped_coordinates"),
    F.lit(repeated_pair_stats["repeated_coordinate_pair_groups"]).alias("repeated_coordinate_pair_groups"),
    F.lit(repeated_pair_stats["rows_in_repeated_pairs"]).alias("rows_in_repeated_coordinate_pairs"))
display(coordinate_flags_df)
display(repeated_pairs_df.limit(20))
RUN["coordinate_flags"] = coordinate_flags_df.collect()[0].asDict()

# Anomalous examples (categories 2-4, suspected swaps, and exact (0,0)).
anomaly_cats = ["both present, at least one unparseable or nonfinite",
                "both finite but outside global ranges",
                "within global ranges but outside coarse India screening box"]
coordinate_anomalies_df = (facil_df
    .filter(coord_class_expr().isin(anomaly_cats) | suspected_swapped | is_zero_zero)
    .select("unique_id", "name",
            F.col("address_stateOrRegion").alias("state"),
            F.col("address_city").alias("city"),
            F.col("address_zipOrPostcode").alias("PIN"),
            "latitude", "longitude",
            coord_class_expr().alias("coordinate_category"))
    .orderBy(F.desc("latitude"))
    .limit(20))
display(coordinate_anomalies_df)

# COMMAND ----------

# DBTITLE 1,Section 8 header
# MAGIC %md
# MAGIC ## Section 8 — Date and boolean fields
# MAGIC
# MAGIC For `acceptsVolunteers`: raw-value frequencies plus normalized true / false / missing /
# MAGIC unrecognized counts. Normalized true/false are the exact trimmed lowercase strings `true` /
# MAGIC `false`; anything else present (dates, numbers, arrays…) surfaces as **unrecognized**, never
# MAGIC reinterpreted.
# MAGIC
# MAGIC For the two date fields, only formats explicitly supported by observed values are used
# MAGIC (`yyyy-MM-dd` full dates). Year-only values stay years (never treated as January 1), relative
# MAGIC expressions like "9 months ago" are NOT interpreted as dates, and day/month ambiguity is not
# MAGIC resolved without evidence.

# COMMAND ----------

# DBTITLE 1,Section 8: acceptsVolunteers
# =====================================================================
# SECTION 8 — DATE AND BOOLEAN FIELDS
# =====================================================================
av_class = (F.when(is_missing_col(F.col("acceptsVolunteers")), F.lit("missing"))
    .when(F.lower(F.trim(F.col("acceptsVolunteers"))) == F.lit("true"), F.lit("normalized true"))
    .when(F.lower(F.trim(F.col("acceptsVolunteers"))) == F.lit("false"), F.lit("normalized false"))
    .otherwise(F.lit("unrecognized")))
acceptsVolunteers_counts_df = (facil_df.select(av_class.alias("av_class"))
    .groupBy("av_class").count())
display(acceptsVolunteers_counts_df)
av_counts = {r["av_class"]: r["count"] for r in acceptsVolunteers_counts_df.collect()}
assert sum(av_counts.values()) == total_fac, "acceptsVolunteers categories do not sum to total rows"
print("ASSERTION PASSED: acceptsVolunteers categories sum to the facility row count.")
RUN["acceptsVolunteers"] = av_counts

# Raw-value frequencies (top 25), missing categories visible.
av_raw_freq_df = (facil_df.groupBy(display_label(F.col("acceptsVolunteers")).alias("raw_value"))
    .count().orderBy(F.desc("count")).limit(25))
display(av_raw_freq_df)
display(facil_df.filter(av_class == F.lit("unrecognized"))
        .select("unique_id", F.trim(F.col("acceptsVolunteers")).alias("raw_value"))
        .limit(10))

# COMMAND ----------

# DBTITLE 1,Section 8: date fields
DATE_FIELDS = ["recency_of_page_update", "post_metrics_most_recent_social_media_post_date"]
MONTH_NAMES_RE = ("january|february|march|april|may|june|july|"
                 "august|september|october|november|december")
RUN["date_fields"] = {}

for field in DATE_FIELDS:
    if field not in facil_cols:
        print(f"WARNING — {field} is missing from the facilities schema; reported, not omitted.")
        continue
    v = F.trim(F.col(field))

    # (1) Common raw-value patterns (digits masked) — evidence for the formats used below.
    patterns_df = (facil_df.select(v.alias("value"))
        .select(F.col("value"), F.regexp_replace(F.col("value"), "[0-9]", "9").alias("pattern"))
        .groupBy("pattern").agg(F.count("*").alias("n_rows"), F.min("value").alias("example_value"))
        .orderBy(F.desc("n_rows")))
    print(f"\n--- {field}: common raw-value patterns (top 15) ---")
    display(patterns_df.limit(15))

    # (2) Classification. ONLY the explicitly observed 'yyyy-MM-dd' format is used for
    #     full dates. Year-only stays year-only. Month-name values without a year stay
    #     'ambiguous'. Relative strings ('9 months ago', '9h') are NOT interpreted.
    #     try_to_date is used instead of to_date: Spark 4 RAISES CANNOT_PARSE_TIMESTAMP
    #     for strings like '9 months ago'; try_to_date returns NULL for them instead, so
    #     they fall through to the 'unparsed' class instead of crashing the cell.
    date_base_df = (facil_df
        .select("unique_id", "name", v.alias("raw_value"))
        .withColumn("parsed_date", F.expr("try_to_date(raw_value, 'yyyy-MM-dd')")))
    rv = F.col("raw_value")
    value_class = (F.when(is_missing_col(rv), F.lit("missing"))
        .when(F.col("parsed_date").isNotNull(), F.lit("full-date parse success (yyyy-MM-dd)"))
        .when(rv.rlike(r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$"),
              F.lit("yyyy-MM-dd shape but invalid calendar date"))
        .when(rv.rlike(r"^[0-9]{4}$"), F.lit("year-only (not treated as January 1)"))
        .when(rv.rlike(f"(?i)\\b({MONTH_NAMES_RE})\\b"),
              F.lit("ambiguous format (month name; year/day not resolvable)"))
        .otherwise(F.lit("unparsed")))

    date_base_df = date_base_df.select("unique_id", "name", "raw_value", "parsed_date",
                                       value_class.alias("value_class"))
    date_counts_df = date_base_df.groupBy("value_class").count()
    print(f"--- {field}: classification (denominator: all {total_fac:,} facility rows) ---")
    display(date_counts_df)
    RUN["date_fields"][field] = {r["value_class"]: r["count"] for r in date_counts_df.collect()}

    future_dates_df = (date_base_df
        .filter((F.col("value_class") == F.lit("full-date parse success (yyyy-MM-dd)"))
                & (F.col("parsed_date") > F.lit(as_of_date)))
        .orderBy(F.desc("parsed_date"))
        .select("unique_id", "name", "raw_value", "parsed_date")
        .limit(10))
    print(f"--- {field}: parsed dates AFTER as_of_date ({as_of_date}) ---")
    display(future_dates_df)

    unparsed_examples_df = (date_base_df.filter(F.col("value_class") == F.lit("unparsed"))
        .groupBy("raw_value").count().orderBy(F.desc("count")).limit(10)
        .select("raw_value", "count"))
    print(f"--- {field}: unparsed value examples ---")
    display(unparsed_examples_df)

# COMMAND ----------

# DBTITLE 1,Section 9 header
# MAGIC %md
# MAGIC ## Section 9 — NFHS profile
# MAGIC
# MAGIC `state_ut` / `district_name`: missingness, distinct normalized state/district pairs, and duplicate
# MAGIC groups. All remaining columns get safe numeric profiling: present values that fail numeric parsing
# MAGIC are reported, and parenthesized values plus other annotations (e.g. `*`) are counted and shown but
# MAGIC never stripped or reinterpreted. Bounds [0, 100] are checked ONLY for columns ending in `_pct` —
# MAGIC never for counts, sex ratios, or expenditure. **0% SQL NULL/blank is not proof of complete or
# MAGIC reliable survey data.**

# COMMAND ----------

# DBTITLE 1,Section 9: NFHS keys and duplicate pairs
# =====================================================================
# SECTION 9 — NFHS PROFILE
# =====================================================================
nfhs_df = SRC_DFS["nfhs_5_district_health_indicators"]
nfhs_total = SRC_COUNTS["nfhs_5_district_health_indicators"]
state_present = string_category("state_ut") == "present"
district_present = string_category("district_name") == "present"

nfhs_key_stats_df = nfhs_df.agg(
    F.count(F.when(is_missing_col(F.col("state_ut")), 1)).alias("state_ut_missing"),
    F.count(F.when(is_missing_col(F.col("district_name")), 1)).alias("district_name_missing"),
    F.count_distinct(F.when(state_present & district_present,
        F.concat_ws(" | ", normalize_ws(F.col("state_ut")),
                    normalize_ws(F.col("district_name")))))
        .alias("distinct_normalized_state_district_pairs"))
display(nfhs_key_stats_df)
RUN["nfhs_key_stats"] = nfhs_key_stats_df.collect()[0].asDict()

nfhs_dup_pairs_df = (nfhs_df.filter(state_present & district_present)
    .select(normalize_ws(F.col("state_ut")).alias("state_norm"),
            normalize_ws(F.col("district_name")).alias("district_norm"))
    .groupBy("state_norm", "district_norm").agg(F.count("*").alias("n_rows"))
    .filter(F.col("n_rows") > 1))
nfhs_duplicate_district_keys_df = nfhs_dup_pairs_df.agg(
    F.count("*").alias("duplicate_normalized_pair_groups"),
    F.sum("n_rows").alias("rows_in_duplicate_groups"),
    F.sum(F.col("n_rows") - 1).alias("excess_rows"))
display(nfhs_duplicate_district_keys_df)
RUN["nfhs_duplicate_district_keys"] = nfhs_duplicate_district_keys_df.collect()[0].asDict()
display(nfhs_dup_pairs_df.orderBy(F.desc("n_rows"), "state_norm", "district_norm").limit(20))

# COMMAND ----------

# DBTITLE 1,Section 9: NFHS numeric profile
# All remaining NFHS columns: safe numeric profiling.
# Present values that fail numeric parsing are reported; parenthesized values and
# annotations are counted/shown, NEVER stripped. 0% SQL NULL/blank does NOT prove
# the survey data is complete or reliable.
nfhs_fields = [f for f in nfhs_df.schema.fields if f.name not in ("state_ut", "district_name")]
nfhs_string_fields = [f for f in nfhs_fields if isinstance(f.dataType, T.StringType)]
nfhs_typed_fields  = [f for f in nfhs_fields if not isinstance(f.dataType, T.StringType)]
print(f"NFHS indicator columns: {len(nfhs_string_fields)} string-typed, "
      f"{len(nfhs_typed_fields)} numeric-typed")

# (a) STRING-typed columns -> one long DataFrame with safe parsing.
if nfhs_string_fields:
    str_pairs = ", ".join(f"'{f.name}', `{f.name}`" for f in nfhs_string_fields)
    nfhs_str_long_df = (nfhs_df.selectExpr(
            f"stack({len(nfhs_string_fields)}, {str_pairs}) as (column_name, raw_value)")
        .withColumn("baseline_category", string_category_col(F.col("raw_value")))
        .withColumn("parsed_value", try_cast_double("raw_value"))
        .withColumn("parse_class",
            F.when(F.col("baseline_category") != "present", F.lit("missing (baseline)"))
             .when(F.col("parsed_value").isNull(), F.lit("parse failure"))
             .when(F.isnan(F.col("parsed_value"))
                   | (F.col("parsed_value") == float("inf"))
                   | (F.col("parsed_value") == float("-inf")), F.lit("nonfinite"))
             .otherwise(F.lit("finite")))
        .withColumn("annotation_type",
            F.when(F.col("parse_class") != F.lit("parse failure"), F.lit(None).cast("string"))
             .when(F.col("raw_value").rlike(r"^\(.*\)$"), F.lit("parenthesized"))
             .when(F.trim(F.col("raw_value")) == F.lit("*"), F.lit("star annotation"))
             .otherwise(F.lit("other annotation")))
        .withColumn("finite_value", F.when(F.col("parse_class") == "finite", F.col("parsed_value")))
        .cache())

    bad_col_count = (nfhs_str_long_df.groupBy("column_name").count()
        .filter(F.col("count") != nfhs_total).count())
    assert bad_col_count == 0, (
        f"{bad_col_count} NFHS string columns do not have one long row per source row")
    RUN["nfhs_long_row_check"] = bad_col_count

    nfhs_str_profile_df = (nfhs_str_long_df.groupBy("column_name").agg(
        F.count(F.when(F.col("parse_class") != "missing (baseline)", 1)).alias("present_count"),
        F.count(F.when(F.col("parse_class") == "finite", 1)).alias("finite_count"),
        F.count(F.when(F.col("parse_class") == "parse failure", 1)).alias("parse_failure_count"),
        F.count(F.when(F.col("parse_class") == "nonfinite", 1)).alias("nonfinite_count"),
        F.count(F.when(F.col("annotation_type") == "parenthesized", 1)).alias("parenthesized_count"),
        F.count(F.when(F.col("annotation_type") == "star annotation", 1)).alias("star_annotation_count"),
        F.count(F.when(F.col("annotation_type") == "other annotation", 1)).alias("other_annotation_count"),
        F.min("finite_value").alias("min"),
        F.expr("percentile(finite_value, 0.25)").alias("p25"),
        F.expr("percentile(finite_value, 0.5)").alias("median"),
        F.expr("percentile(finite_value, 0.75)").alias("p75"),
        F.max("finite_value").alias("max"))
        .withColumn("data_type", F.lit("string")))
else:
    RUN["nfhs_long_row_check"] = 0

# (b) NUMERIC-typed columns: already parsed; SQL NULL and NaN (floats only) handled directly.
def fnum(x):
    return float(x) if x is not None else None

typed_exprs = []
for f in nfhs_typed_fields:
    c = f.name
    is_float = isinstance(f.dataType, (T.DoubleType, T.FloatType))
    # NOTE: every segment of finite_expr must be an f-string; the isnan segment used to
    # be a plain string, which injected a literal '{c}' into the SQL and failed analysis.
    finite_expr = (f"case when `{c}` is null then null"
                   + (f" when isnan(`{c}`) then null" if is_float else "")
                   + f" else `{c}` end")
    typed_exprs += [
        F.expr(f"sum(case when `{c}` is null then 1 else 0 end)").alias(f"{c}::null"),
        F.expr(f"sum(case when `{c}` is not null" + (f" and isnan(`{c}`)" if is_float else "")
               + " then 1 else 0 end)").alias(f"{c}::nan"),
        F.expr(f"count({finite_expr})").alias(f"{c}::finite"),
        F.expr(f"min({finite_expr})").alias(f"{c}::min"),
        F.expr(f"percentile({finite_expr}, 0.25)").alias(f"{c}::p25"),
        F.expr(f"percentile({finite_expr}, 0.5)").alias(f"{c}::median"),
        F.expr(f"percentile({finite_expr}, 0.75)").alias(f"{c}::p75"),
        F.expr(f"max({finite_expr})").alias(f"{c}::max"),
    ]
trow = (nfhs_df.agg(*typed_exprs).collect()[0].asDict() if nfhs_typed_fields else {})
typed_records = []
for f in nfhs_typed_fields:
    c = f.name
    n_null, n_nan = trow[f"{c}::null"], trow[f"{c}::nan"]
    typed_records.append((
        c, f.dataType.simpleString(), nfhs_total - n_null - n_nan, trow[f"{c}::finite"],
        0, n_nan, 0, 0, 0,
        fnum(trow[f"{c}::min"]), fnum(trow[f"{c}::p25"]), fnum(trow[f"{c}::median"]),
        fnum(trow[f"{c}::p75"]), fnum(trow[f"{c}::max"])))
typed_profile_df = spark.createDataFrame(typed_records,
    "column_name string, data_type string, present_count long, finite_count long, "
    "parse_failure_count long, nonfinite_count long, parenthesized_count long, "
    "star_annotation_count long, other_annotation_count long, "
    "min double, p25 double, median double, p75 double, max double")

nfhs_numeric_profile_df = (nfhs_str_profile_df.unionByName(typed_profile_df)
    if nfhs_string_fields else typed_profile_df)
display(nfhs_numeric_profile_df)
RUN["nfhs_parse_failures"] = {
    "string_columns_with_parse_failures":
        (nfhs_str_long_df.filter(F.col("parse_class") == "parse failure")
         .groupBy("column_name").count().filter(F.col("count") > 0).count())
        if nfhs_string_fields else 0,
    "total_parse_failure_rows":
        (nfhs_str_long_df.filter(F.col("parse_class") == "parse failure").count())
        if nfhs_string_fields else 0}

# COMMAND ----------

# DBTITLE 1,Section 9: annotations + _pct bounds
# Annotation examples (present string values that failed parsing) — shown, NOT stripped.
if nfhs_string_fields:
    nfhs_annotation_examples_df = (nfhs_str_long_df
        .filter(F.col("parse_class") == F.lit("parse failure"))
        .groupBy("column_name", "annotation_type", "raw_value").count()
        .withColumn("rn", F.row_number().over(W.partitionBy("column_name", "annotation_type")
            .orderBy(F.desc("count"), F.col("raw_value"))))
        .filter(F.col("rn") <= 5)
        .select("column_name", "annotation_type", "raw_value", "count"))
    display(nfhs_annotation_examples_df)

# _pct columns ONLY: count parsed finite values outside [0, 100].
# Bounds are deliberately NOT applied to counts, sex ratios, or expenditure.
pct_cols = [f.name for f in nfhs_fields if f.name.endswith("_pct")]
str_pct_cols = [c for c in pct_cols if any(f.name == c for f in nfhs_string_fields)]
typed_pct_cols = [c for c in pct_cols if c not in str_pct_cols]
print(f"Checking bounds on {len(pct_cols)} _pct columns "
      f"({len(str_pct_cols)} string-typed, {len(typed_pct_cols)} numeric-typed).")

pct_violation_rows = []
if str_pct_cols:
    str_viol = (nfhs_str_long_df
        .filter(F.col("column_name").isin(str_pct_cols)
                & (F.col("parse_class") == F.lit("finite"))
                & ((F.col("finite_value") < 0) | (F.col("finite_value") > 100)))
        .groupBy("column_name").agg(F.count("*").alias("values_outside_0_100"),
            F.min("finite_value").alias("min_value"), F.max("finite_value").alias("max_value")))
    pct_violation_rows += [(r["column_name"], r["values_outside_0_100"],
                            fnum(r["min_value"]), fnum(r["max_value"]))
                           for r in str_viol.collect()]
if typed_pct_cols:
    nfhs_types_map = SRC_SCHEMA_TYPES["nfhs_5_district_health_indicators"]
    viol_exprs = []
    for c in typed_pct_cols:
        is_fl = nfhs_types_map[c] in ("double", "float")
        cond = (f"(isnan(`{c}`)) or (`{c}` < 0) or (`{c}` > 100)" if is_fl
                else f"(`{c}` < 0) or (`{c}` > 100)")
        viol_exprs += [
            F.expr(f"count(case when {cond} then 1 end)").alias(f"{c}::viol"),
            F.expr(f"min(`{c}`)").alias(f"{c}::min"),
            F.expr(f"max(`{c}`)").alias(f"{c}::max"),
        ]
    vrow = nfhs_df.agg(*viol_exprs).collect()[0].asDict()
    for c in typed_pct_cols:
        if vrow[f"{c}::viol"]:
            pct_violation_rows.append((c, vrow[f"{c}::viol"],
                                       fnum(vrow[f"{c}::min"]), fnum(vrow[f"{c}::max"])))

if pct_violation_rows:
    nfhs_pct_out_of_bounds_df = spark.createDataFrame(pct_violation_rows,
        "column_name string, values_outside_0_100 long, min_value double, max_value double")
    display(nfhs_pct_out_of_bounds_df)
else:
    print("No _pct column has parsed finite values outside [0, 100].")
RUN["pct_violations"] = pct_violation_rows
RUN["pct_cols_checked"] = len(pct_cols)

# COMMAND ----------

# DBTITLE 1,Section 10 header
# MAGIC %md
# MAGIC ## Section 10 — Reconciliation and share-back summary
# MAGIC
# MAGIC Every percentage states its denominator. The checks table at the end makes every reconciliation
# MAGIC check visible (`check_name`, `expected_value`, `actual_value`, `passed`). Baseline shape
# MAGIC comparisons are informational — differences are reported, not treated as failures; the internal
# MAGIC consistency checks must pass (they are asserted in place in the earlier sections too).

# COMMAND ----------

# DBTITLE 1,Section 10: summary
# =====================================================================
# SECTION 10 — RECONCILIATION AND SHARE-BACK SUMMARY
# =====================================================================
def fmt(v):
    if v is None:
        return "n/a"
    if isinstance(v, bool):
        return str(v)
    if isinstance(v, int):
        return f"{v:,}"
    return str(v)

summary_rows = []
def add(item, metric, value):
    summary_rows.append((item, metric, value))

# --- 1. Source identities, run time, as-of date, observed shapes ---
add(1, "profile_run_id", profile_run_id)
add(1, "profile_started_at (UTC)", profile_started_at.isoformat())
add(1, "as_of_date", as_of_date.isoformat())
add(1, "session timezone", spark.conf.get("spark.sql.session.timeZone"))
for fqn, row_diff, col_diff in RUN["shape_diffs"]:
    logical = [k for k, v in SOURCE_TABLES.items() if v == fqn][0]
    add(1, f"source: {fqn}",
        f"{SRC_COUNTS[logical]:,} rows x {len(SRC_SCHEMA_FIELDS[logical])} columns; "
        f"version: {SRC_VERSIONS[logical]}; baseline diff: rows {row_diff:+d}, "
        f"columns {'n/a' if col_diff is None else f'{col_diff:+d}'}")

# --- 2. Facility missingness (denominator: all facility rows, per row) ---
column_profile_lookup = {(r["source_table"], r["column_name"]): r.asDict()
                          for r in column_profile_df.collect()}
for label, colname in [("name", "name"), ("description", "description"),
                       ("capability", "capability"), ("procedure", "procedure"),
                       ("equipment", "equipment"), ("specialties", "specialties"),
                       ("source_urls", "source_urls"), ("numberDoctors", "numberDoctors"),
                       ("capacity", "capacity"), ("yearEstablished", "yearEstablished"),
                       ("state", "address_stateOrRegion"), ("PIN", "address_zipOrPostcode"),
                       ("latitude", "latitude"), ("longitude", "longitude")]:
    r = column_profile_lookup.get((SRC_FACILITIES, colname))
    if r is None:
        add(2, f"{label} ({colname})", "column not in facilities schema")
    else:
        add(2, f"{label} ({colname})",
            f"missing {r['effective_missing_pct']}% of {r['total_rows']:,} facility rows "
            f"(SQL NULL {r['sql_null_count']:,}, blank {r['blank_count']:,}, "
            f"marker {r['literal_missing_count']:,}, NaN {r['numeric_nan_count']:,})")

# --- 3. Doctors / capacity maxima and parsing counts ---
for field_name in ("numberDoctors", "capacity"):
    p = RUN["numeric_profile"].get(field_name, {})
    add(3, f"{field_name}: max finite parsed", fmt(p.get("max")))
    add(3, f"{field_name}: parse failures", fmt(p.get("parse_failure_count")))
    add(3, f"{field_name}: nonfinite", fmt(p.get("nonfinite_count")))
    add(3, f"{field_name}: finite parsed", fmt(p.get("finite_parse_success_count")))
for field_name, observed, baselines_txt, matches in RUN["maxima_reconciliation"]:
    add(3, f"{field_name} max reconciliation",
        f"{matches} (observed {fmt(observed)}; earlier profiles: {baselines_txt})")

# --- 4. Duplicate-ID and exact-duplicate counts ---
for k, v in RUN["duplicate_id_stats"].items():
    add(4, f"unique_id duplicates: {k}", fmt(v))
for k, v in RUN["exact_duplicate_stats"].items():
    add(4, f"exact duplicates: {k}", fmt(v))
for k, v in RUN["duplicate_name_stats"].items():
    add(4, f"normalized-name duplicates: {k}", fmt(v))

# --- 5. PIN validity and reference match (row AND distinct-PIN level) ---
for k, v in RUN["facility_pin"].items():
    add(5, f"facility PIN: {k}", fmt(v))
add(5, "reference: post-office rows", fmt(RUN["reference_pin"]["post_office_rows"]))
add(5, "reference: distinct valid PINs", fmt(RUN["reference_pin"]["distinct_valid_pins"]))
add(5, "reference: PINs with >1 state/district pair", fmt(RUN["multi_state_district_pins"]))
mm = RUN["pin_match"]
add(5, "facility PINs matched / unmatched (distinct)",
    f"matched {fmt(mm.get('matched', {}).get('distinct_pins', 0))} / "
    f"unmatched {fmt(mm.get('unmatched', {}).get('distinct_pins', 0))}")
add(5, "facility rows with valid PIN matched / unmatched",
    f"matched {fmt(mm.get('matched', {}).get('facility_rows', 0))} / "
    f"unmatched {fmt(mm.get('unmatched', {}).get('facility_rows', 0))}")

# --- 6. JSON parsing results ---
for field, jc in RUN["json_profile"].items():
    add(6, f"JSON {field}",
        f"missing {jc['missing_input_count']:,}, not parseable {jc['not_parseable_count']:,}, "
        f"empty {jc['empty_array_count']:,}, nonempty {jc['nonempty_array_count']:,}; "
        f"null/blank elements in {jc['rows_with_null_or_blank_elements']:,}, "
        f"duplicate elements in {jc['rows_with_duplicate_elements']:,}, "
        f"max len {fmt(jc['max_array_length'])}")

# --- 7. Coordinate categories and reference anomalies ---
for cat, n in RUN["coordinate_categories"].items():
    add(7, f"facility coordinates: {cat}", f"{n:,} of {total_fac:,} facility rows")
for k, v in RUN["coordinate_flags"].items():
    add(7, f"facility coordinate flags: {k}", fmt(v))
for cat, n in RUN["reference_coord_classes"].items():
    add(7, f"reference coordinates: {cat}",
        f"{n:,} of {SRC_COUNTS['india_post_pincode_directory']:,} reference rows")

# --- 8. Date / boolean anomalies ---
for k, v in RUN["acceptsVolunteers"].items():
    add(8, f"acceptsVolunteers: {k}", f"{v:,} of {total_fac:,} facility rows")
for field, classes in RUN["date_fields"].items():
    add(8, field, ", ".join(f"{c}: {n:,}" for c, n in classes.items())
        + f" (denominator: {total_fac:,} facility rows)")

# --- 9. NFHS: parse failures, pct bounds, duplicate district keys ---
add(9, "NFHS string columns with numeric parse failures",
    fmt(RUN["nfhs_parse_failures"]["string_columns_with_parse_failures"]))
add(9, "NFHS total parse-failure cells",
    fmt(RUN["nfhs_parse_failures"]["total_parse_failure_rows"]))
add(9, "_pct columns checked / with values outside [0,100]",
    f"{RUN['pct_cols_checked']} checked, {len(RUN['pct_violations'])} with violations")
for colname, n, vmin, vmax in RUN["pct_violations"]:
    add(9, f"_pct out of bounds: {colname}", f"{n} values, min {fmt(vmin)}, max {fmt(vmax)}")
for k, v in RUN["nfhs_duplicate_district_keys"].items():
    add(9, f"NFHS duplicate district keys: {k}", fmt(v))

# --- 10. Unresolved questions and differences from the previous EDA ---
for fqn, row_diff, col_diff in RUN["shape_diffs"]:
    if row_diff or col_diff:
        add(10, f"BASELINE DIFFERENCE: {fqn}",
             f"rows {row_diff:+d}, columns {'n/a' if col_diff is None else f'{col_diff:+d}'} "
             "vs previous profile")
add(10, "UNRESOLVED: doctors/capacity units and maxima",
     "Units are not stated in the source; which earlier profile is correct stays open (item 3)")
add(10, "UNRESOLVED: acceptsVolunteers unrecognized values",
     f"{RUN['acceptsVolunteers'].get('unrecognized', 0):,} rows hold dates, numbers, arrays — "
     "suspected column misalignment, not yet confirmed")
add(10, "UNRESOLVED: meaning of 'unknown'/'-'/'0'/'false'/'[]'/'{}'",
     "Frequencies in the Section 2 token table; meanings must be decided per field")
add(10, "UNRESOLVED: relative date strings ('9 months ago', '9h')",
     "Present but unparseable; not interpreted as dates")
add(10, "UNRESOLVED: reference lat/lon anomalies",
     "Malformed/nonfinite/out-of-range reference coordinates (item 7) need a cleaning decision")
add(10, "UNRESOLVED: parenthesized and '*' values in NFHS",
     "Counted and shown but not stripped; NFHS footnote conventions need confirmation")

summary_df = spark.createDataFrame(summary_rows, "item int, metric string, value string")
display(summary_df)

# COMMAND ----------

# DBTITLE 1,Section 10: checks table
# --- Final checks table: every reconciliation check made visible ---
checks = []
def check(name, expected, actual, passed):
    checks.append((name, str(expected), str(actual), passed))

# Baseline shape comparisons (informational — differences are reported, not failures).
for logical in SOURCE_TABLES:
    exp = EXPECTED_SHAPES[logical]
    obs_rows = SRC_COUNTS[logical]
    obs_cols = len(SRC_SCHEMA_FIELDS[logical])
    check(f"BASELINE rows: {logical}", exp["rows"], obs_rows, obs_rows == exp["rows"])
    if exp["columns"] is None:
        check(f"BASELINE columns: {logical}", "not recorded (informational)", obs_cols, None)
    else:
        check(f"BASELINE columns: {logical}", exp["columns"], obs_cols, obs_cols == exp["columns"])

# Internal consistency checks (asserted in place above; repeated here for visibility).
for logical, fails in RUN["column_profile_sum_failures"].items():
    check(f"Column categories sum to total: {logical}", 0, len(fails), len(fails) == 0)

for field, jc in RUN["json_profile"].items():
    total_status = (jc["missing_input_count"] + jc["not_parseable_count"]
                    + jc["empty_array_count"] + jc["nonempty_array_count"])
    check(f"JSON statuses reconcile: {field}", total_fac, total_status, total_status == total_fac)

fp = RUN["facility_pin"]
check("Facility PIN: missing + valid + invalid = total rows", total_fac,
      fp["missing_rows"] + fp["syntactically_valid_rows"] + fp["invalid_rows"],
      fp["missing_rows"] + fp["syntactically_valid_rows"] + fp["invalid_rows"] == total_fac)
mm = RUN["pin_match"]
matched_actual = mm.get("matched", {}).get("facility_rows", 0)
unmatched_actual = mm.get("unmatched", {}).get("facility_rows", 0)
check("Facility rows: matched + unmatched = valid PIN rows",
      fp["syntactically_valid_rows"], matched_actual + unmatched_actual,
      matched_actual + unmatched_actual == fp["syntactically_valid_rows"])
check("Country-claim buckets sum to total rows", total_fac, sum(RUN["country_claims"].values()),
      sum(RUN["country_claims"].values()) == total_fac)
check("Coordinate categories sum to total rows", total_fac,
      sum(RUN["coordinate_categories"].values()),
      sum(RUN["coordinate_categories"].values()) == total_fac)
check("acceptsVolunteers categories sum to total rows", total_fac,
      sum(RUN["acceptsVolunteers"].values()),
      sum(RUN["acceptsVolunteers"].values()) == total_fac)
for field, classes in RUN["date_fields"].items():
    check(f"Date-field categories sum to total rows: {field}", total_fac, sum(classes.values()),
          sum(classes.values()) == total_fac)
for field_name, observed, baselines_txt, matches in RUN["maxima_reconciliation"]:
    check(f"BASELINE max reconciliation: {field_name}", baselines_txt,
          f"{fmt(observed)} ({matches})", matches.startswith("matches earlier"))
check("NFHS string columns have one long row per source row", 0,
      RUN["nfhs_long_row_check"], RUN["nfhs_long_row_check"] == 0)

checks_df = spark.createDataFrame(checks,
    "check_name string, expected_value string, actual_value string, passed boolean")
display(checks_df)

n_failed = sum(1 for c in checks if c[3] is False)
print(f"Checks passed: {sum(1 for c in checks if c[3] is True)}, "
      f"failed: {n_failed}, informational (null): {sum(1 for c in checks if c[3] is None)}")
if n_failed:
    print("FAILED CHECKS (baseline differences are informational; internal checks must pass):")
    for c in checks:
        if c[3] is False:
            print(f"  - {c[0]}: expected {c[1]}, actual {c[2]}")

# COMMAND ----------

# DBTITLE 1,Results to copy back
# MAGIC %md
# MAGIC ## Results to copy back for review
# MAGIC
# MAGIC Copy these displayed results (each is also a named DataFrame; display the ones marked *where present* only if they have rows):
# MAGIC
# MAGIC 1. `shape_comparison_df` (Section 1) — observed vs expected shapes, with differences.
# MAGIC 2. `column_profile_df` (Section 2) — per-column missingness and distinct counts for every column of all three tables; especially the 14 fields highlighted in summary item 2.
# MAGIC 3. `token_freq_df` (Section 2) — frequencies of `unknown` / `-` / `0` / `false` / `[]` / `{}`.
# MAGIC 4. Section 3: `numeric_profile_df`, `maxima_reconciliation_df`, `top10_largest_df`, `parse_failure_examples_df`, `parenthesized_counts_df` + `paren_examples_df` (*where present*), `year_established_stats_df`.
# MAGIC 5. Section 4: `identity_overview_df`, `duplicate_id_stats_df` + `dup_id_examples_df` (*where present*), `exact_duplicate_stats_df`, `duplicate_name_stats_df`, `category_freq_df`, `paired_country_df`, `country_claims_df`, `suspicious_values_df` (*where present*).
# MAGIC 6. Section 5: `json_profile_df`, `json_failure_examples_df` (*where present*), `json_duplicate_examples_df` (*where present*).
# MAGIC 7. Section 6: `facility_pin_profile_df`, `invalid_pin_examples_df` (*where present*), `reference_pin_profile_df`, `reference_pin_multiplicity_df`, `multi_pair_examples_df` (*where present*), `pin_match_summary_df`, `unmatched_pins_df` (*where present*), `reference_coordinate_profile_df`, `ref_coord_anomalies_df` (*where present*).
# MAGIC 8. Section 7: `coordinate_categories_df`, `coordinate_flags_df`, `repeated_pairs_df` (*where present*), `coordinate_anomalies_df` (*where present*).
# MAGIC 9. Section 8: `acceptsVolunteers_counts_df`, `av_raw_freq_df`, and each date field's pattern table, classification table, future-date and unparsed examples.
# MAGIC 10. Section 9: `nfhs_key_stats_df`, `nfhs_duplicate_district_keys_df` + duplicate pairs (*where present*), `nfhs_numeric_profile_df`, `nfhs_annotation_examples_df` (*where present*), `nfhs_pct_out_of_bounds_df` (*where present*).
# MAGIC 11. Section 10: `summary_df` and `checks_df`.
# MAGIC
# MAGIC This notebook writes no tables or files; nothing was modified in the source tables.

# COMMAND ----------

