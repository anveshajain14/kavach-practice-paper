from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window

BRONZE_ESTIMATES = "kavach_exam.bronze.estimates"
BRONZE_CLAIMS = "kavach_exam.bronze.claims"

LINE_ITEM_SCHEMA = (
    "ARRAY<STRUCT<"
    "part_name STRING, part_category STRING, quantity STRING, "
    "unit_price STRING, labour_hours STRING, labour_rate STRING>>"
)

# line-item numbers arrive inconsistently typed (JSON numbers or strings,
# with INR thousands separators like '6,290'); strip anything that is not
# a digit, sign or decimal point, then cast. A number that still cannot be
# brought to standard is NULL and fails EST_004 (not a positive quantity /
# not a usable price).
_CLEAN_ITEMS = (
    "transform(_items_json, i -> struct("
    "i.part_name AS part_name, "
    "i.part_category AS part_category, "
    "try_cast(regexp_replace(i.quantity, '[^0-9.-]', '') as double) AS quantity, "
    "try_cast(regexp_replace(i.unit_price, '[^0-9.-]', '') as double) AS unit_price, "
    "try_cast(regexp_replace(i.labour_hours, '[^0-9.-]', '') as double) AS labour_hours, "
    "try_cast(regexp_replace(i.labour_rate, '[^0-9.-]', '') as double) AS labour_rate))"
)

RULES = {
    "EST_001": "not a genuine business record (test/dummy marker)",
    "EST_002": "estimate id or claim number missing or blank",
    "EST_003": "estimate has no valid line items (missing, unparseable or empty)",
    "EST_004": (
        "estimate contains a line item with a quantity that is not "
        "positive or a price that is negative"
    ),
    "EST_005": "estimate refers to a claim number not present in the claims source",
}

FLAGS = {
    "FLG_301": "GST rate present but unparseable (total computed without GST)",
}


def _lit_map(mapping):
    """Python dict -> literal Spark map, used for canonical value lookup."""
    return F.create_map(*[F.lit(x) for kv in mapping.items() for x in kv])


@dp.temporary_view(name="_estimates_validated")
@dp.expect("EST_001 genuine business record", "NOT fail_est_001")
@dp.expect("EST_002 estimate identifiers present", "NOT fail_est_002")
@dp.expect("EST_003 has valid line items", "NOT fail_est_003")
@dp.expect("EST_004 line items valid", "NOT fail_est_004")
@dp.expect("EST_005 claim reference known", "NOT fail_est_005")
@dp.expect("FLG_301 GST rate usable", "NOT flag_gst")
def estimates_validated():
    """The latest revision of each claim's estimate with one fail_* flag
    per rejection rule and the parsed line items. Consumed by the trusted,
    quarantine and stats datasets below."""
    src = spark.read.table(BRONZE_ESTIMATES)

    items = F.from_json(F.col("line_items"), LINE_ITEM_SCHEMA)
    n = src.select(
        F.trim("claim_no").alias("claim_no"),
        F.trim("estimate_id").alias("estimate_id"),
        F.upper(F.trim("garage_id")).alias("garage_id"),
        F.expr("try_cast(trim(revision_no) as int)").alias("revision_no"),
        F.trim("revision_no").alias("revision_no_raw"),
        F.upper(F.trim("currency")).alias("currency"),
        F.trim("gst_pct").alias("gst_pct_raw"),
        F.expr("try_cast(trim(gst_pct) as decimal(5,2))").alias("gst_pct"),
        F.expr("try_to_timestamp(submitted_at, 'yyyy-MM-dd HH:mm:ss')").alias("submitted_at"),
        F.col("line_items").alias("line_items_raw"),
        items.alias("_items_json"),
        "_source_file",
        "_ingest_ts",
    )
    n = n.withColumn("_items", F.expr(_CLEAN_ITEMS))

    # collapse exact duplicate rows (same estimate id and revision landed
    # twice): keep the latest bronze ingest time
    w_dup = Window.partitionBy("estimate_id", "revision_no").orderBy(F.col("_ingest_ts").desc_nulls_last())
    n = (
        n.withColumn("_dup_rank", F.row_number().over(w_dup))
        .where((F.col("_dup_rank") == 1) | F.col("estimate_id").isNull())
        .drop("_dup_rank")
    )

    # the latest revision of each claim's estimate: highest revision
    # number, then latest submission time, then latest ingest
    w_latest = Window.partitionBy("claim_no").orderBy(
        F.col("revision_no").desc_nulls_last(),
        F.col("submitted_at").desc_nulls_last(),
        F.col("_ingest_ts").desc_nulls_last(),
    )
    n = (
        n.withColumn("_latest_rank", F.when(F.col("claim_no").isNotNull(), F.row_number().over(w_latest)))
        .where((F.col("_latest_rank") == 1) | F.col("claim_no").isNull())
        .drop("_latest_rank")
    )

    # an estimate's claim must exist in the claims source
    known_claims = (
        spark.read.table(BRONZE_CLAIMS)
        .select(F.trim("claim_no").alias("_known_claim"))
        .where("_known_claim IS NOT NULL")
        .distinct()
    )
    n = (
        n.join(known_claims, n["claim_no"] == known_claims["_known_claim"], "left")
        .withColumn("_claim_known", F.col("_known_claim").isNotNull())
        .drop("_known_claim")
    )

    n = n.select(
        "*",
        F.coalesce(
            F.upper(F.col("estimate_id")).rlike("(^|[^A-Z0-9])(TEST|DUMMY|SAMPLE)([^A-Z0-9]|$)")
            | F.upper(F.col("claim_no")).rlike("(^|[^A-Z0-9])(TEST|DUMMY|SAMPLE)([^A-Z0-9]|$)"),
            F.lit(False),
        ).alias("fail_est_001"),
        (
            F.col("estimate_id").isNull() | (F.col("estimate_id") == "")
            | F.col("claim_no").isNull() | (F.col("claim_no") == "")
        ).alias("fail_est_002"),
        (
            F.col("_items").isNull() | (F.size("_items") == 0)
        ).alias("fail_est_003"),
        (
            F.coalesce(
                F.size(
                    F.expr(
                        "filter(_items, i -> i.quantity IS NULL OR i.quantity <= 0 "
                        "OR i.unit_price IS NULL OR i.unit_price < 0)"
                    )
                ),
                F.lit(0),
            ) > 0
        ).alias("fail_est_004"),
        (
            F.col("claim_no").isNotNull() & ~F.col("_claim_known")
        ).alias("fail_est_005"),
        (
            F.col("gst_pct_raw").isNotNull() & F.col("gst_pct").isNull()
        ).alias("flag_gst"),
    )
    n = n.withColumn(
        "_failed_rules",
        F.array_compact(F.array(*[F.when(F.col(f"fail_{c.lower()}"), F.lit(c)) for c in RULES])),
    ).withColumn(
        "flagged_fields",
        F.array_compact(
            F.array(F.when(F.col("flag_gst"), F.lit("FLG_301")))
        ),
    )
    return n


@dp.materialized_view(
    name="estimates",
    comment=(
        "Trusted garage estimates: the latest revision of each claim's "
        "estimate. total_inr = sum over line items of quantity x unit price "
        "plus labour hours x labour rate, plus GST at the estimate's rate, "
        "rounded to two decimal places. Rows failing any EST_* rule are in "
        "estimates_quarantine."
    ),
)
def estimates():
    return (
        spark.read.table("_estimates_validated")
        .where(F.size("_failed_rules") == 0)
        .select(
            "claim_no",
            "estimate_id",
            "garage_id",
            "revision_no",
            "submitted_at",
            "currency",
            "gst_pct",
            F.size("_items").alias("n_line_items"),
            F.expr("aggregate(_items, 0D, (acc, i) -> acc + i.quantity * i.unit_price)").alias("parts_total_inr"),
            F.expr("aggregate(_items, 0D, (acc, i) -> acc + i.labour_hours * i.labour_rate)").alias("labour_total_inr"),
            (
                F.expr("aggregate(_items, 0D, (acc, i) -> acc + i.quantity * i.unit_price)")
                + F.expr("aggregate(_items, 0D, (acc, i) -> acc + i.labour_hours * i.labour_rate)")
            ).alias("subtotal_inr"),
            F.round(
                (
                    F.expr("aggregate(_items, 0D, (acc, i) -> acc + i.quantity * i.unit_price)")
                    + F.expr("aggregate(_items, 0D, (acc, i) -> acc + i.labour_hours * i.labour_rate)")
                )
                * F.coalesce(F.col("gst_pct"), F.lit(0)) / 100
            ).alias("gst_amount_inr"),
            F.round(
                (
                    F.expr("aggregate(_items, 0D, (acc, i) -> acc + i.quantity * i.unit_price)")
                    + F.expr("aggregate(_items, 0D, (acc, i) -> acc + i.labour_hours * i.labour_rate)")
                )
                * (1 + F.coalesce(F.col("gst_pct"), F.lit(0)) / 100),
                2,
            ).alias("total_inr"),
            "flagged_fields",
            "line_items_raw",
            "_source_file",
            "_ingest_ts",
        )
    )


@dp.materialized_view(
    name="estimates_quarantine",
    comment=(
        "Rejected estimate records: one row per record per failed rule, each "
        "traceable to its source file and rule. 'record' holds the raw source "
        "values exactly as landed."
    ),
)
def estimates_quarantine():
    v = spark.read.table("_estimates_validated").where(F.size("_failed_rules") > 0)
    record = F.struct(
        "claim_no",
        "estimate_id",
        "garage_id",
        "revision_no_raw",
        "currency",
        "gst_pct_raw",
        "submitted_at",
        "line_items_raw",
    )
    return (
        v.select(
            F.explode("_failed_rules").alias("rule_code"),
            "claim_no",
            "estimate_id",
            "_source_file",
            "_ingest_ts",
            record.alias("record"),
        )
        .withColumn("rule_description", F.element_at(_lit_map(RULES), F.col("rule_code")))
        .select(
            "rule_code",
            "rule_description",
            "claim_no",
            "estimate_id",
            F.col("_source_file").alias("source_file"),
            F.col("_ingest_ts").alias("bronze_ingest_ts"),
            "record",
        )
    )


@dp.materialized_view(
    name="estimates_dq_run_stats",
    comment=(
        "Data quality counts per rule per extract; recomputed on every "
        "pipeline run. The same per-rule counts are also recorded per update "
        "by the expectations on _estimates_validated (pipeline event log)."
    ),
)
def estimates_dq_run_stats():
    v = spark.read.table("_estimates_validated")

    # overall row: the evaluated record is the latest revision per claim
    out = (
        v.groupBy("_source_file", "_ingest_ts")
        .agg(
            F.count(F.lit(1)).alias("records_evaluated"),
            F.count(F.when(F.size("_failed_rules") == 0, F.lit(1))).alias("records_passed"),
            F.count(F.when(F.size("_failed_rules") > 0, F.lit(1))).alias("records_rejected"),
        )
        .select(
            F.lit("ALL_RULES").alias("rule_code"),
            F.lit("overall: one record = latest revision of a claim's estimate").alias("rule_description"),
            F.col("_source_file").alias("extract_file"),
            F.col("_ingest_ts").alias("extract_ingest_ts"),
            "records_evaluated",
            "records_passed",
            "records_rejected",
            F.lit(0).alias("records_flagged"),
        )
    )

    # one row per rejection rule per extract
    for code, description in RULES.items():
        flag = f"fail_{code.lower()}"
        part = (
            v.groupBy("_source_file", "_ingest_ts")
            .agg(
                F.count(F.lit(1)).alias("records_evaluated"),
                F.count(F.when(~F.col(flag), F.lit(1))).alias("records_passed"),
                F.count(F.when(F.col(flag), F.lit(1))).alias("records_rejected"),
            )
            .select(
                F.lit(code).alias("rule_code"),
                F.lit(description).alias("rule_description"),
                F.col("_source_file").alias("extract_file"),
                F.col("_ingest_ts").alias("extract_ingest_ts"),
                "records_evaluated",
                "records_passed",
                "records_rejected",
                F.lit(0).alias("records_flagged"),
            )
        )
        out = out.unionByName(part)

    # one row per value flag per extract
    flag_columns = {"FLG_301": "flag_gst"}
    for code, description in FLAGS.items():
        flag = flag_columns[code]
        part = (
            v.groupBy("_source_file", "_ingest_ts")
            .agg(
                F.count(F.lit(1)).alias("records_evaluated"),
                F.count(F.when(~F.col(flag), F.lit(1))).alias("records_passed"),
                F.count(F.when(F.col(flag), F.lit(1))).alias("records_flagged"),
            )
            .select(
                F.lit(code).alias("rule_code"),
                F.lit(description).alias("rule_description"),
                F.col("_source_file").alias("extract_file"),
                F.col("_ingest_ts").alias("extract_ingest_ts"),
                "records_evaluated",
                "records_passed",
                F.lit(0).alias("records_rejected"),
                "records_flagged",
            )
        )
        out = out.unionByName(part)
    return out
