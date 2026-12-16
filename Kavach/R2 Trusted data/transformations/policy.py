from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window

BRONZE_POLICIES = "kavach_exam.bronze.policies"
BRONZE_BRANCHES = "kavach_exam.bronze.branches"

# canonical product for every spelling found in the extract, matched after
# lower-casing and stripping all non-alphanumeric characters
PRODUCT_ALIASES = {
    "comprehensive": "Comprehensive",
    "comp": "Comprehensive",
    "package": "Comprehensive",
    "thirdparty": "Third Party",
    "tp": "Third Party",
    "liabilityonly": "Third Party",
    "standaloneod": "Standalone OD",
    "saod": "Standalone OD",
    "owndamageonly": "Standalone OD",
}

CHANNEL_ALIASES = {
    "agent": "Agent",
    "online": "Online",
    "bancassurance": "Bancassurance",
}

RULES = {
    "POL_001": "not a genuine business record (test/dummy marker)",
    "POL_002": "policy number missing or blank",
    "POL_003": "end date is not after start date",
    "POL_004": "IDV or premium not positive",
    "POL_005": "product not one of Comprehensive / Third Party / Standalone OD",
    "POL_006": "zero-dep add-on not Y or N",
    "POL_007": "channel not one of Agent / Bancassurance / Online",
    "POL_008": "branch code not in branch list",
    "POL_009": "date / amount / NCB value not usable per the standard",
    "POL_010": "policy appears more than once in the same extract",
}

# Flagged records are NOT rejected: they stay in the trusted table with the
# flag column and the raw source value kept for traceability.
FLAGS = {
    "FLAG_001": "vehicle registration cannot be brought to standard form "
    "(upper case, no separators: two letters, one or two digits, one to "
    "three letters, four digits); registration left empty, record flagged",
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


@dp.temporary_view(name="_policies_validated")
@dp.expect("POL_001 genuine business record", "NOT fail_pol_001")
@dp.expect("POL_002 policy number present", "NOT fail_pol_002")
@dp.expect("POL_003 end date after start date", "NOT fail_pol_003")
@dp.expect("POL_004 positive IDV and premium", "NOT fail_pol_004")
@dp.expect("POL_005 standard product", "NOT fail_pol_005")
@dp.expect("POL_006 add-on is Y or N", "NOT fail_pol_006")
@dp.expect("POL_007 standard channel", "NOT fail_pol_007")
@dp.expect("POL_008 branch code in branch list", "NOT fail_pol_008")
@dp.expect("POL_009 usable dates / amounts / NCB", "NOT fail_pol_009")
@dp.expect("POL_010 unique within extract", "NOT fail_pol_010")
@dp.expect(
    "vehicle registration in standard form (flagged, not rejected)",
    "NOT vehicle_reg_flagged",
)
def policies_validated():
    """Normalised bronze policies with one fail_* flag per rule plus the
    array of failed rule codes (_failed_rules). Consumed by the trusted,
    quarantine and stats datasets below."""
    src = spark.read.table(BRONZE_POLICIES)

    n = src.select(
        F.trim("policy_no").alias("policy_no"),
        F.trim("customer_id").alias("customer_id"),
        F.trim("product").alias("product_raw"),
        F.trim("addon_zero_dep").alias("addon_raw"),
        F.trim("channel").alias("channel_raw"),
        F.upper(F.trim("branch_code")).alias("branch_code"),
        F.trim("vehicle_reg_no").alias("vehicle_reg_no_raw"),
        F.trim("vehicle_make").alias("vehicle_make"),
        F.trim("vehicle_model").alias("vehicle_model"),
        F.trim("fuel_type").alias("fuel_type"),
        F.trim("status").alias("status"),
        # raw values kept so quarantine rows carry exactly what the source said
        F.trim("idv_inr").alias("idv_inr_raw"),
        F.trim("premium_inr").alias("premium_inr_raw"),
        F.trim("ncb_pct").alias("ncb_pct_raw"),
        F.trim("registration_date").alias("registration_date_raw"),
        F.trim("start_date").alias("start_date_raw"),
        F.trim("end_date").alias("end_date_raw"),
        F.trim("cancellation_date").alias("cancellation_date_raw"),
        # parsed / typed values
        _parse_date("registration_date").alias("registration_date"),
        _parse_date("start_date").alias("start_date"),
        _parse_date("end_date").alias("end_date"),
        _parse_date("cancellation_date").alias("cancellation_date"),
        _parse_amount("idv_inr").alias("idv_inr"),
        _parse_amount("premium_inr").alias("premium_inr"),
        F.expr("try_cast(regexp_replace(trim(ncb_pct), '%', '') as int)").alias("ncb_pct"),
        "_source_file",
        "_ingest_ts",
    )

    # canonical product / channel / add-on
    product_key = F.lower(F.regexp_replace(F.col("product_raw"), "[^a-zA-Z0-9]", ""))
    channel_key = F.lower(F.regexp_replace(F.col("channel_raw"), "[^a-zA-Z0-9]", ""))
    n = (
        n.withColumn("product", F.element_at(_lit_map(PRODUCT_ALIASES), product_key))
        .withColumn("channel", F.element_at(_lit_map(CHANNEL_ALIASES), channel_key))
        .withColumn(
            "addon_zero_dep",
            F.when(F.upper(F.col("addon_raw")).isin("Y", "N"), F.upper(F.col("addon_raw"))),
        )
    )

    # vehicle registration: upper case, spaces and separators stripped;
    # must be two letters, one or two digits, one to three letters, four
    # digits. A registration that cannot be brought to this form is left
    # empty and the record is FLAGGED (kept in the trusted table), not
    # rejected.
    vehicle_reg_norm = F.upper(
        F.regexp_replace(F.col("vehicle_reg_no_raw"), "[^A-Za-z0-9]", "")
    )
    vehicle_reg_ok = F.coalesce(
        vehicle_reg_norm.rlike("^[A-Z]{2}[0-9]{1,2}[A-Z]{1,3}[0-9]{4}$"),
        F.lit(False),
    )
    n = n.withColumn("vehicle_reg_flagged", ~vehicle_reg_ok)
    n = n.withColumn(
        "vehicle_reg_no",
        F.when(~F.col("vehicle_reg_flagged"), vehicle_reg_norm),
    )

    # branch code must exist in the branch list
    branches = spark.read.table(BRONZE_BRANCHES).select(F.col("branch_code").alias("_branch_hit"))
    n = (
        n.join(branches, F.col("branch_code") == F.col("_branch_hit"), "left")
        .withColumn("_branch_ok", F.col("_branch_hit").isNotNull())
        .drop("_branch_hit")
    )

    # one row per policy per extract: rank copies within (policy_no, extract)
    # by bronze ingest time; rank > 1 means the policy appeared more than
    # once in this extract
    w = Window.partitionBy("policy_no", "_source_file").orderBy(F.col("_ingest_ts").desc())
    n = n.withColumn(
        "_dup_rank",
        F.when(F.col("policy_no").isNotNull(), F.row_number().over(w)),
    )

    fail_exprs = {
        "fail_pol_001": F.coalesce(
            F.upper(F.col("policy_no")).rlike("^(TEST|DUMMY)")
            | (F.upper(F.col("customer_id")) == "TEST"),
            F.lit(False),
        ),
        "fail_pol_002": F.col("policy_no").isNull() | (F.col("policy_no") == ""),
        "fail_pol_003": F.col("start_date").isNotNull()
        & F.col("end_date").isNotNull()
        & (F.col("end_date") <= F.col("start_date")),
        "fail_pol_004": F.col("idv_inr").isNull()
        | (F.col("idv_inr") <= 0)
        | F.col("premium_inr").isNull()
        | (F.col("premium_inr") <= 0),
        "fail_pol_005": F.col("product").isNull(),
        "fail_pol_006": F.col("addon_zero_dep").isNull(),
        "fail_pol_007": F.col("channel").isNull(),
        "fail_pol_008": ~F.col("_branch_ok"),
        "fail_pol_009": (
            F.col("registration_date_raw").isNull()
            | F.col("registration_date").isNull()
            | (F.col("start_date_raw").isNotNull() & F.col("start_date").isNull())
            | (F.col("end_date_raw").isNotNull() & F.col("end_date").isNull())
            | (F.col("cancellation_date_raw").isNotNull() & F.col("cancellation_date").isNull())
            | (F.col("idv_inr_raw").isNotNull() & F.col("idv_inr").isNull())
            | (F.col("premium_inr_raw").isNotNull() & F.col("premium_inr").isNull())
            | F.col("ncb_pct_raw").isNull()
            | F.col("ncb_pct").isNull()
            | (F.col("ncb_pct") < 0)
            | (F.col("ncb_pct") > 100)
        ),
        "fail_pol_010": F.col("_dup_rank") > 1,
    }
    n = n.select("*", *[expr.alias(name) for name, expr in fail_exprs.items()])
    n = n.withColumn(
        "_failed_rules",
        F.array_compact(
            F.array(
                *[F.when(F.col(f"fail_{code.lower()}"), F.lit(code)) for code in RULES]
            )
        ),
    )
    return n


@dp.materialized_view(
    name="policies",
    comment=(
        "Trusted policies: one row per policy per extract, typed per the Kavach "
        "standard (dates as DATE, INR amounts as DECIMAL(14,2), NCB as INT). "
        "Rows failing any POL_* rule are excluded - see policies_quarantine."
    ),
)
def policies():
    return (
        spark.read.table("_policies_validated")
        .where(F.size("_failed_rules") == 0)
        .select(
            "policy_no",
            "customer_id",
            "product",
            "addon_zero_dep",
            "channel",
            "vehicle_reg_no",
            "vehicle_reg_no_raw",
            "vehicle_reg_flagged",
            "vehicle_make",
            "vehicle_model",
            "fuel_type",
            "registration_date",
            "idv_inr",
            "premium_inr",
            "ncb_pct",
            "start_date",
            "end_date",
            "branch_code",
            "status",
            "cancellation_date",
        )
    )


@dp.materialized_view(
    name="policies_quarantine",
    comment=(
        "Rejected policy records: one row per record per failed rule, each "
        "traceable to its source file and rule. 'record' holds the raw source "
        "values exactly as landed."
    ),
)
def policies_quarantine():
    v = spark.read.table("_policies_validated").where(F.size("_failed_rules") > 0)
    record = F.struct(
        "policy_no",
        "customer_id",
        "product_raw",
        "addon_raw",
        "channel_raw",
        "branch_code",
        "vehicle_reg_no_raw",
        "vehicle_make",
        "vehicle_model",
        "fuel_type",
        "status",
        "registration_date_raw",
        "start_date_raw",
        "end_date_raw",
        "cancellation_date_raw",
        "idv_inr_raw",
        "premium_inr_raw",
        "ncb_pct_raw",
    )
    return (
        v.select(
            F.explode("_failed_rules").alias("rule_code"),
            "policy_no",
            "_source_file",
            "_ingest_ts",
            "_failed_rules",
            record.alias("record"),
        )
        .withColumn("rule_description", F.element_at(_lit_map(RULES), F.col("rule_code")))
        .select(
            "rule_code",
            "rule_description",
            "policy_no",
            F.col("_source_file").alias("source_file"),
            F.col("_ingest_ts").alias("bronze_ingest_ts"),
            "_failed_rules",
            "record",
        )
    )


@dp.materialized_view(
    name="policies_dq_run_stats",
    comment=(
        "Data quality counts per rule per extract; recomputed on every pipeline "
        "run. The same per-rule counts are also recorded per update by the "
        "expectations on _policies_validated (pipeline event log)."
    ),
)
def policies_dq_run_stats():
    v = spark.read.table("_policies_validated")

    # overall row: passed = failed no rule, rejected = failed at least one
    out = (
        v.groupBy("_source_file", "_ingest_ts")
        .agg(
            F.count(F.lit(1)).alias("records_evaluated"),
            F.count(F.when(F.size("_failed_rules") == 0, F.lit(1))).alias("records_passed"),
            F.count(F.when(F.size("_failed_rules") > 0, F.lit(1))).alias("records_rejected"),
            F.count(
                F.when((F.size("_failed_rules") == 0) & F.col("vehicle_reg_flagged"), F.lit(1))
            ).alias("records_flagged"),
        )
        .select(
            F.lit("ALL_RULES").alias("rule_code"),
            F.lit("overall: passed = record failed no rule").alias("rule_description"),
            F.col("_source_file").alias("extract_file"),
            F.col("_ingest_ts").alias("extract_ingest_ts"),
            "records_evaluated",
            "records_passed",
            "records_rejected",
            "records_flagged",
        )
    )

    # flagged vehicle registrations (kept in the trusted table, not rejected)
    flag_part = (
        v.groupBy("_source_file", "_ingest_ts")
        .agg(
            F.count(F.lit(1)).alias("records_evaluated"),
            F.count(F.when(~F.col("vehicle_reg_flagged"), F.lit(1))).alias("records_passed"),
            F.count(F.when(F.col("vehicle_reg_flagged"), F.lit(1))).alias("records_flagged"),
        )
        .select(
            F.lit("FLAG_001").alias("rule_code"),
            F.lit(FLAGS["FLAG_001"]).alias("rule_description"),
            F.col("_source_file").alias("extract_file"),
            F.col("_ingest_ts").alias("extract_ingest_ts"),
            "records_evaluated",
            "records_passed",
            F.lit(0).alias("records_rejected"),
            "records_flagged",
        )
    )
    out = out.unionByName(flag_part)

    # one row per rule per extract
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
    return out
