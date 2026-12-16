from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window

BRONZE_CLAIMS = "kavach_exam.bronze.claims"

# canonical status for every spelling found in the extract, matched after
# lower-casing and stripping all non-alphanumeric characters
STATUS_ALIASES = {
    "intimated": "Intimated",
    "new": "Intimated",
    "reported": "Intimated",
    "undersurvey": "Under Survey",
    "surveypending": "Under Survey",
    "approved": "Approved",
    "aprvd": "Approved",
    "settled": "Settled",
    "stld": "Settled",
    "closedpaid": "Settled",
    "rejected": "Rejected",
    "rejctd": "Rejected",
    "closedrejected": "Rejected",
    "withdrawn": "Withdrawn",
    "wdrn": "Withdrawn",
    "closedwithdrawn": "Withdrawn",
}

LOSS_TYPE_ALIASES = {
    "accident": "Accident",
    "odaccident": "Accident",
    "accidentaldamage": "Accident",
    "theft": "Theft",
    "vehicletheft": "Theft",
    "flood": "Flood",
    "naturalcalamityflood": "Flood",
    "waterlogging": "Flood",
    "fire": "Fire",
    "glassbreakage": "Glass Breakage",
    "glass": "Glass Breakage",
    "windscreen": "Glass Breakage",
    "thirdpartyliability": "Third Party Liability",
    "thirdparty": "Third Party Liability",
    "tp": "Third Party Liability",
    "tpliability": "Third Party Liability",
}

RULES = {
    "CLM_001": "not a genuine business record (test/dummy marker)",
    "CLM_002": "claim number missing or blank",
    "CLM_003": "claim intimated before its loss date",
    "CLM_004": "policy number missing or blank",
}

# value-level flags: field left empty, counted, record kept
FLAGS = {
    "FLG_201": "claim status missing or not one of the standard statuses (left empty)",
    "FLG_202": "loss type missing or not one of the standard loss types (left empty)",
    "FLG_203": "loss / intimation / settlement date present but unparseable (left empty)",
    "FLG_204": "claimed / approved / settled amount present but unparseable (left empty)",
}

HOLDS = {
    "CLM_HOLD_001": (
        "claim refers to a policy not yet known to Kavach; held back and "
        "enters the trusted claims table automatically when the policy "
        "becomes known"
    ),
}


def _lit_map(mapping):
    """Python dict -> literal Spark map, used for canonical value lookup."""
    return F.create_map(*[F.lit(x) for kv in mapping.items() for x in kv])


def _parse_date(col):
    """Date strings found in the extract -> DATE (NULL if unparseable)."""
    s = f"trim({col})"
    return F.expr(
        "coalesce("
        f"try_to_date({s}, 'yyyy-MM-dd'), "
        f"try_to_date({s}, 'dd/MM/yyyy'), "
        f"try_to_date({s}, 'dd.MM.yyyy'), "
        f"try_to_date({s}, 'dd-MMM-yyyy'))"
    )


def _parse_amount(col):
    """INR amounts ('Rs. 9,99,999', rupee sign, commas) -> DECIMAL(14,2)."""
    return F.expr(
        f"try_cast(regexp_replace(trim({col}), '[₹Rs.,\\s]', '') as decimal(14,2))"
    )


@dp.temporary_view(name="_claims_revisions")
def claims_revisions():
    """Every claim row landed in bronze (all revisions), canonicalised:
    typed dates, INR amounts, standard status / loss type (NULL when the
    value cannot be brought to standard). Consumed by the validated view
    and by claim_status_history."""
    src = spark.read.table(BRONZE_CLAIMS)
    status_key = F.lower(F.regexp_replace(F.trim("status"), "[^a-zA-Z0-9]", ""))
    loss_key = F.lower(F.regexp_replace(F.trim("loss_type"), "[^a-zA-Z0-9]", ""))
    return src.select(
        F.trim("claim_no").alias("claim_no"),
        F.trim("policy_no").alias("policy_no"),
        F.trim("status").alias("status_raw"),
        F.trim("loss_type").alias("loss_type_raw"),
        F.element_at(_lit_map(STATUS_ALIASES), status_key).alias("status"),
        F.element_at(_lit_map(LOSS_TYPE_ALIASES), loss_key).alias("loss_type"),
        F.trim("loss_date").alias("loss_date_raw"),
        F.trim("intimation_date").alias("intimation_date_raw"),
        F.trim("settlement_date").alias("settlement_date_raw"),
        _parse_date("loss_date").alias("loss_date"),
        _parse_date("intimation_date").alias("intimation_date"),
        _parse_date("settlement_date").alias("settlement_date"),
        F.initcap(F.trim("loss_city")).alias("loss_city"),
        F.trim("claimed_amount_inr").alias("claimed_amount_raw"),
        F.trim("approved_amount_inr").alias("approved_amount_raw"),
        F.trim("settled_amount_inr").alias("settled_amount_raw"),
        _parse_amount("claimed_amount_inr").alias("claimed_amount_inr"),
        _parse_amount("approved_amount_inr").alias("approved_amount_inr"),
        _parse_amount("settled_amount_inr").alias("settled_amount_inr"),
        F.upper(F.trim("garage_id")).alias("garage_id"),
        F.trim("surveyor_id").alias("surveyor_id"),
        F.expr("try_to_timestamp(last_updated, 'yyyy-MM-dd HH:mm:ss')").alias("last_updated"),
        "_source_file",
        "_ingest_ts",
    )


@dp.temporary_view(name="_claims_validated")
@dp.expect("CLM_001 genuine business record", "NOT fail_clm_001")
@dp.expect("CLM_002 claim number present", "NOT fail_clm_002")
@dp.expect("CLM_003 intimation not before loss", "NOT fail_clm_003")
@dp.expect("CLM_004 policy number present", "NOT fail_clm_004")
@dp.expect("FLG_201 standard claim status", "NOT flag_status")
@dp.expect("FLG_202 standard loss type", "NOT flag_loss_type")
@dp.expect("FLG_203 parseable claim dates", "NOT flag_dates")
@dp.expect("FLG_204 parseable claim amounts", "NOT flag_amounts")
@dp.expect("CLM_HOLD_001 policy known to Kavach", "_policy_known")
def claims_validated():
    """Latest known state of each claim (one row per claim) with one
    fail_* flag per rejection rule, value-level flags, and whether the
    claim's policy is known to Kavach. Consumed by the trusted, held-back,
    quarantine, history and stats datasets below."""
    rev = spark.read.table("_claims_revisions")

    # one row per claim: latest state by last_updated, then ingest time;
    # rows without a claim number are kept so CLM_002 can quarantine them
    w = Window.partitionBy("claim_no").orderBy(
        F.col("last_updated").desc_nulls_last(), F.col("_ingest_ts").desc_nulls_last()
    )
    latest = (
        rev.withColumn("_rank", F.when(F.col("claim_no").isNotNull(), F.row_number().over(w)))
        .where((F.col("_rank") == 1) | F.col("claim_no").isNull())
        .drop("_rank")
    )

    # a policy is known to Kavach when it is present in the trusted
    # policies table; when a new policy lands, this join (and everything
    # downstream) recomputes and the claim is admitted automatically
    known = spark.read.table("policies").select(F.col("policy_no").alias("_known_policy")).distinct()
    n = (
        latest.join(known, latest["policy_no"] == known["_known_policy"], "left")
        .withColumn("_policy_known", F.col("_known_policy").isNotNull())
        .drop("_known_policy")
    )

    n = n.select(
        "*",
        F.coalesce(
            F.upper(F.col("claim_no")).rlike("(^|[^A-Z0-9])(TEST|DUMMY|SAMPLE)([^A-Z0-9]|$)")
            | F.upper(F.col("policy_no")).rlike("(^|[^A-Z0-9])(TEST|DUMMY|SAMPLE)([^A-Z0-9]|$)"),
            F.lit(False),
        ).alias("fail_clm_001"),
        (F.col("claim_no").isNull() | (F.col("claim_no") == "")).alias("fail_clm_002"),
        (
            F.col("intimation_date").isNotNull()
            & F.col("loss_date").isNotNull()
            & (F.col("intimation_date") < F.col("loss_date"))
        ).alias("fail_clm_003"),
        (F.col("policy_no").isNull() | (F.col("policy_no") == "")).alias("fail_clm_004"),
        F.col("status").isNull().alias("flag_status"),
        F.col("loss_type").isNull().alias("flag_loss_type"),
        (
            (F.col("loss_date_raw").isNotNull() & F.col("loss_date").isNull())
            | (F.col("intimation_date_raw").isNotNull() & F.col("intimation_date").isNull())
            | (F.col("settlement_date_raw").isNotNull() & F.col("settlement_date").isNull())
        ).alias("flag_dates"),
        (
            (F.col("claimed_amount_raw").isNotNull() & F.col("claimed_amount_inr").isNull())
            | (F.col("approved_amount_raw").isNotNull() & F.col("approved_amount_inr").isNull())
            | (F.col("settled_amount_raw").isNotNull() & F.col("settled_amount_inr").isNull())
        ).alias("flag_amounts"),
    )
    n = n.withColumn(
        "_failed_rules",
        F.array_compact(F.array(*[F.when(F.col(f"fail_{c.lower()}"), F.lit(c)) for c in RULES])),
    ).withColumn(
        "flagged_fields",
        F.array_compact(
            F.array(
                F.when(F.col("flag_status"), F.lit("FLG_201")),
                F.when(F.col("flag_loss_type"), F.lit("FLG_202")),
                F.when(F.col("flag_dates"), F.lit("FLG_203")),
                F.when(F.col("flag_amounts"), F.lit("FLG_204")),
            )
        ),
    )
    return n


@dp.materialized_view(
    name="claims",
    comment=(
        "Trusted claims: one row per claim, holding the latest known state. "
        "Rows failing any CLM_* rule are in claims_quarantine; claims whose "
        "policy is not yet known are held back in claims_heldback and enter "
        "automatically once the policy becomes known."
    ),
)
def claims():
    return (
        spark.read.table("_claims_validated")
        .where((F.size("_failed_rules") == 0) & F.col("_policy_known"))
        .select(
            "claim_no",
            "policy_no",
            "loss_date",
            "intimation_date",
            "loss_type",
            "loss_city",
            "claimed_amount_inr",
            "status",
            "approved_amount_inr",
            "settled_amount_inr",
            "settlement_date",
            "garage_id",
            "surveyor_id",
            "last_updated",
            "flagged_fields",
            "_source_file",
            "_ingest_ts",
        )
    )


@dp.materialized_view(
    name="claims_heldback",
    comment=(
        "Claims referring to a policy not yet known to Kavach. Not rejected: "
        "they enter the trusted claims table automatically once the policy "
        "becomes known (present in the trusted policies table)."
    ),
)
def claims_heldback():
    return (
        spark.read.table("_claims_validated")
        .where((F.size("_failed_rules") == 0) & ~F.col("_policy_known"))
        .select(
            F.lit("CLM_HOLD_001").alias("hold_code"),
            F.lit(HOLDS["CLM_HOLD_001"]).alias("hold_reason"),
            "claim_no",
            "policy_no",
            "loss_date",
            "intimation_date",
            "loss_type",
            "loss_city",
            "claimed_amount_inr",
            "status",
            "approved_amount_inr",
            "settled_amount_inr",
            "settlement_date",
            "garage_id",
            "surveyor_id",
            "last_updated",
            "flagged_fields",
            "_source_file",
            "_ingest_ts",
        )
    )


@dp.materialized_view(
    name="claims_quarantine",
    comment=(
        "Rejected claim records: one row per record per failed rule, each "
        "traceable to its source file and rule. 'record' holds the raw source "
        "values exactly as landed."
    ),
)
def claims_quarantine():
    v = spark.read.table("_claims_validated").where(F.size("_failed_rules") > 0)
    record = F.struct(
        "claim_no",
        "policy_no",
        "status_raw",
        "loss_type_raw",
        "loss_date_raw",
        "intimation_date_raw",
        "settlement_date_raw",
        "loss_city",
        "claimed_amount_raw",
        "approved_amount_raw",
        "settled_amount_raw",
        "garage_id",
        "surveyor_id",
        "last_updated",
    )
    return (
        v.select(
            F.explode("_failed_rules").alias("rule_code"),
            "claim_no",
            "_source_file",
            "_ingest_ts",
            record.alias("record"),
        )
        .withColumn("rule_description", F.element_at(_lit_map(RULES), F.col("rule_code")))
        .select(
            "rule_code",
            "rule_description",
            "claim_no",
            F.col("_source_file").alias("source_file"),
            F.col("_ingest_ts").alias("bronze_ingest_ts"),
            "record",
        )
    )


@dp.materialized_view(
    name="claim_status_history",
    comment=(
        "Every status in which each non-quarantined claim (trusted or held "
        "back) has been seen, with the time it was first seen - the earliest "
        "last_updated of a revision carrying that status."
    ),
)
def claim_status_history():
    valid = spark.read.table("_claims_validated").where(F.size("_failed_rules") == 0).select("claim_no")
    return (
        spark.read.table("_claims_revisions")
        .join(valid, "claim_no")
        .where(F.col("status").isNotNull())
        .groupBy("claim_no", "status")
        .agg(
            F.min("last_updated").alias("first_seen"),
            F.min_by("_source_file", "last_updated").alias("source_file"),
        )
    )


@dp.materialized_view(
    name="claims_dq_run_stats",
    comment=(
        "Data quality counts per rule per extract; recomputed on every "
        "pipeline run. The same per-rule counts are also recorded per update "
        "by the expectations on _claims_validated (pipeline event log)."
    ),
)
def claims_dq_run_stats():
    v = spark.read.table("_claims_validated")

    # overall row: passed = failed no rule and policy known;
    # held back = valid claim whose policy is not yet known
    out = (
        v.groupBy("_source_file", "_ingest_ts")
        .agg(
            F.count(F.lit(1)).alias("records_evaluated"),
            F.count(F.when((F.size("_failed_rules") == 0) & F.col("_policy_known"), F.lit(1))).alias("records_passed"),
            F.count(F.when(F.size("_failed_rules") > 0, F.lit(1))).alias("records_rejected"),
            F.count(F.when((F.size("_failed_rules") == 0) & ~F.col("_policy_known"), F.lit(1))).alias("records_held_back"),
        )
        .select(
            F.lit("ALL_RULES").alias("rule_code"),
            F.lit("overall: passed = no rule failed and policy known").alias("rule_description"),
            F.col("_source_file").alias("extract_file"),
            F.col("_ingest_ts").alias("extract_ingest_ts"),
            "records_evaluated",
            "records_passed",
            "records_rejected",
            F.lit(0).alias("records_flagged"),
            "records_held_back",
        )
    )

    # held-back row
    hold_part = (
        v.groupBy("_source_file", "_ingest_ts")
        .agg(
            F.count(F.lit(1)).alias("records_evaluated"),
            F.count(F.when(F.size("_failed_rules") == 0, F.lit(1))).alias("records_passed"),
            F.count(
                F.when((F.size("_failed_rules") == 0) & ~F.col("_policy_known"), F.lit(1))
            ).alias("records_held_back"),
        )
        .select(
            F.lit("CLM_HOLD_001").alias("rule_code"),
            F.lit(HOLDS["CLM_HOLD_001"]).alias("rule_description"),
            F.col("_source_file").alias("extract_file"),
            F.col("_ingest_ts").alias("extract_ingest_ts"),
            "records_evaluated",
            "records_passed",
            F.lit(0).alias("records_rejected"),
            F.lit(0).alias("records_flagged"),
            "records_held_back",
        )
    )
    out = out.unionByName(hold_part)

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
                F.lit(0).alias("records_held_back"),
            )
        )
        out = out.unionByName(part)

    # one row per value flag per extract
    flag_columns = {
        "FLG_201": "flag_status",
        "FLG_202": "flag_loss_type",
        "FLG_203": "flag_dates",
        "FLG_204": "flag_amounts",
    }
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
                F.lit(0).alias("records_held_back"),
            )
        )
        out = out.unionByName(part)
    return out
