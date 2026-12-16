from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window

SOURCE_TABLE = "kavach_exam.bronze.customers"

RULES = {
    "CUS_001": "not a genuine business record (test/dummy marker)",
    "CUS_002": "customer id missing or blank",
}

FLAGS = {
    "FLG_101": "name missing or unusable (left empty)",
    "FLG_102": (
        "date of birth missing, unparseable, customer under 18 on 30 Nov 2026, "
        "or born before 1900 (left empty)"
    ),
    "FLG_103": "mobile not reducible to a ten-digit Indian mobile number (left empty)",
    "FLG_104": "e-mail not a valid address (left empty)",
    "FLG_105": "PIN code not six digits (left empty)",
    "FLG_106": "contact JSON missing or malformed (mobile/e-mail left empty)",
    "FLG_107": "address JSON missing or malformed (address left empty)",
}


def _lit_map(mapping):
    """Python dict -> literal Spark map, used for canonical value lookup."""
    return F.create_map(*[F.lit(x) for kv in mapping.items() for x in kv])


@dp.temporary_view(name="_customers_validated")
@dp.expect("CUS_001 genuine business record", "NOT fail_cus_001")
@dp.expect("CUS_002 customer id present", "NOT fail_cus_002")
@dp.expect("FLG_101 usable name", "NOT flag_name")
@dp.expect("FLG_102 valid date of birth", "NOT flag_dob")
@dp.expect("FLG_103 Indian mobile number", "NOT flag_mobile")
@dp.expect("FLG_104 valid e-mail address", "NOT flag_email")
@dp.expect("FLG_105 six-digit PIN code", "NOT flag_pincode")
@dp.expect("FLG_106 parseable contact JSON", "NOT flag_contact")
@dp.expect("FLG_107 parseable address JSON", "NOT flag_address")
def customers_validated():
    """One row per customer (latest version by updated_at, then bronze
    ingest time), standardised per the Kavach data standard, with one
    fail_* flag per rejection rule and value-level flags. Consumed by the
    trusted, quarantine and stats datasets below."""
    src = spark.read.table(SOURCE_TABLE)

    dedup_window = Window.partitionBy("customer_id").orderBy(
        F.expr("try_to_timestamp(updated_at, 'yyyy-MM-dd HH:mm:ss')").desc_nulls_last(),
        F.col("_ingest_ts").desc_nulls_last(),
    )
    latest = (
        src.select("*", F.row_number().over(dedup_window).alias("_rank"))
        .where((F.col("_rank") == 1) | F.col("customer_id").isNull())
        .drop("_rank")
    )

    parsed = latest.select(
        "*",
        F.from_json(F.col("contact"), "STRUCT<mobile STRING, email STRING>").alias("_contact"),
        F.from_json(
            F.col("address"), "STRUCT<line1 STRING, city STRING, state STRING, pincode STRING>"
        ).alias("_address"),
    )

    # --- standardisation expressions (a value that cannot be brought to
    # --- standard resolves to NULL, which flags the record, never rejects)

    # name: title case, no surplus spaces
    full_name_std = F.when(
        F.trim(F.coalesce(F.col("full_name"), F.lit(""))) != "",
        F.initcap(F.regexp_replace(F.trim(F.col("full_name")), r"\s+", " ")),
    )

    # date of birth: any of the four formats found in the extract, valid
    # only if born 1900-01-01..2008-11-30 (>= 18 on 30 Nov 2026, after 1899)
    dob = F.expr(
        "coalesce("
        "try_to_date(trim(date_of_birth), 'yyyy-MM-dd'), "
        "try_to_date(trim(date_of_birth), 'dd/MM/yyyy'), "
        "try_to_date(trim(date_of_birth), 'dd.MM.yyyy'), "
        "try_to_date(trim(date_of_birth), 'dd-MMM-yyyy'))"
    )
    dob_std = F.when(
        (dob >= F.lit("1900-01-01").cast("date"))
        & (dob <= F.lit("2008-11-30").cast("date")),
        dob,
    )

    # mobile: strip non-digits, remove +91 / 91 (12 digits) and leading 0
    # (11 digits) prefixes, keep only ten-digit Indian mobiles [6-9]xxxxxxxxx
    clean_mobile = F.regexp_replace(F.trim(F.col("_contact.mobile")), r"[^0-9]", "")
    normalized_mobile = (
        F.when(
            (F.length(clean_mobile) == 12) & clean_mobile.startswith("91"),
            F.substring(clean_mobile, 3, 10),
        )
        .when(
            (F.length(clean_mobile) == 11) & clean_mobile.startswith("0"),
            F.substring(clean_mobile, 2, 10),
        )
        .otherwise(clean_mobile)
    )
    mobile_std = F.when(normalized_mobile.rlike(r"^[6-9][0-9]{9}$"), normalized_mobile)

    # e-mail: lower case, must be a well-formed address
    clean_email = F.lower(F.trim(F.col("_contact.email")))
    email_std = F.when(
        clean_email.rlike(r"^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$"),
        clean_email,
    )

    # PIN code: digits only, exactly six
    clean_pincode = F.regexp_replace(F.trim(F.col("_address.pincode")), r"[^0-9]", "")
    pincode_std = F.when(clean_pincode.rlike(r"^[0-9]{6}$"), clean_pincode)

    n = parsed.select(
        F.trim("customer_id").alias("customer_id"),
        F.col("full_name").alias("_raw_full_name"),
        full_name_std.alias("full_name"),
        F.col("date_of_birth").alias("_raw_date_of_birth"),
        dob_std.alias("date_of_birth"),
        F.upper(F.trim("gender")).alias("gender"),
        F.initcap(F.trim("kyc_status")).alias("kyc_status"),
        F.col("_contact.mobile").alias("_raw_mobile"),
        mobile_std.alias("mobile"),
        F.col("_contact.email").alias("_raw_email"),
        email_std.alias("email"),
        F.col("_address.line1").alias("_raw_address_line1"),
        F.initcap(F.regexp_replace(F.trim(F.col("_address.line1")), r"\s+", " ")).alias("address_line1"),
        F.initcap(F.trim(F.col("_address.city"))).alias("city"),
        F.initcap(F.trim(F.col("_address.state"))).alias("state"),
        F.col("_address.pincode").alias("_raw_pincode"),
        pincode_std.alias("pincode"),
        F.expr("try_to_timestamp(updated_at, 'yyyy-MM-dd HH:mm:ss')").alias("updated_at"),
        F.col("contact").alias("_raw_contact"),
        F.col("address").alias("_raw_address"),
        "_source_file",
        "_ingest_ts",
        "_contact",
        "_address",
    )

    n = n.select(
        "*",
        F.coalesce(
            F.upper(F.concat_ws(" ", "customer_id", "full_name", "_raw_contact", "_raw_address"))
            .rlike("(^|[^A-Z0-9])(TEST|DUMMY|SAMPLE)([^A-Z0-9]|$)"),
            F.lit(False),
        ).alias("fail_cus_001"),
        (F.col("customer_id").isNull() | (F.col("customer_id") == "")).alias("fail_cus_002"),
        (F.col("full_name").isNull() | (F.col("full_name") == "")).alias("flag_name"),
        F.col("date_of_birth").isNull().alias("flag_dob"),
        F.col("mobile").isNull().alias("flag_mobile"),
        F.col("email").isNull().alias("flag_email"),
        F.col("pincode").isNull().alias("flag_pincode"),
        F.col("_contact").isNull().alias("flag_contact"),
        F.col("_address").isNull().alias("flag_address"),
    )
    n = n.withColumn(
        "_failed_rules",
        F.array_compact(F.array(*[F.when(F.col(f"fail_{c.lower()}"), F.lit(c)) for c in RULES])),
    ).withColumn(
        "flagged_fields",
        F.array_compact(
            F.array(
                F.when(F.col("flag_name"), F.lit("FLG_101")),
                F.when(F.col("flag_dob"), F.lit("FLG_102")),
                F.when(F.col("flag_mobile"), F.lit("FLG_103")),
                F.when(F.col("flag_email"), F.lit("FLG_104")),
                F.when(F.col("flag_pincode"), F.lit("FLG_105")),
                F.when(F.col("flag_contact"), F.lit("FLG_106")),
                F.when(F.col("flag_address"), F.lit("FLG_107")),
            )
        ),
    )
    return n




# --------------------------------------------------
# 8. Trusted Silver customers table
# --------------------------------------------------

@dp.materialized_view(
    name="customers",
    comment=(
        "Trusted customers: one row per customer, holding the latest "
        "version, standardised per the Kavach data standard. Records "
        "failing a CUS_* rule are in customers_quarantine; values that "
        "could not be brought to standard are empty and their codes are "
        "listed in flagged_fields."
    ),
)
def customers():
    return (
        spark.read.table("_customers_validated")
        .where(F.size("_failed_rules") == 0)
        .select(
            "customer_id",
            "full_name",
            "date_of_birth",
            "gender",
            "kyc_status",
            "mobile",
            "email",
            "address_line1",
            "city",
            "state",
            "pincode",
            "updated_at",
            "flagged_fields",
            "_source_file",
            "_ingest_ts",
        )
    )


# --------------------------------------------------
# 9. Customer quarantine table
# --------------------------------------------------

@dp.materialized_view(
    name="customers_quarantine",
    comment=(
        "Rejected customer records: one row per record per failed rule, "
        "each traceable to its source file and rule. 'record' holds the raw "
        "source values exactly as landed."
    ),
)
def customers_quarantine():
    v = spark.read.table("_customers_validated").where(F.size("_failed_rules") > 0)
    record = F.struct(
        "customer_id",
        "_raw_full_name",
        "_raw_date_of_birth",
        "gender",
        "kyc_status",
        "_raw_mobile",
        "_raw_email",
        "_raw_address_line1",
        "_raw_pincode",
        "_raw_contact",
        "_raw_address",
        "updated_at",
    )
    return (
        v.select(
            F.explode("_failed_rules").alias("rule_code"),
            "customer_id",
            "_source_file",
            "_ingest_ts",
            record.alias("record"),
        )
        .withColumn("rule_description", F.element_at(_lit_map(RULES), F.col("rule_code")))
        .select(
            "rule_code",
            "rule_description",
            "customer_id",
            F.col("_source_file").alias("source_file"),
            F.col("_ingest_ts").alias("bronze_ingest_ts"),
            "record",
        )
    )


# --------------------------------------------------
# 10. Per-run data quality statistics
# --------------------------------------------------

@dp.materialized_view(
    name="customers_dq_run_stats",
    comment=(
        "Data quality counts per rule per extract; recomputed on every "
        "pipeline run. The same per-rule counts are also recorded per "
        "update by the expectations on _customers_validated (pipeline "
        "event log)."
    ),
)
def customers_dq_run_stats():
    v = spark.read.table("_customers_validated")

    # overall row: the evaluated record is the latest version per customer
    out = (
        v.groupBy("_source_file", "_ingest_ts")
        .agg(
            F.count(F.lit(1)).alias("records_evaluated"),
            F.count(F.when(F.size("_failed_rules") == 0, F.lit(1))).alias("records_passed"),
            F.count(F.when(F.size("_failed_rules") > 0, F.lit(1))).alias("records_rejected"),
        )
        .select(
            F.lit("ALL_RULES").alias("rule_code"),
            F.lit("overall: one record = latest version of a customer").alias("rule_description"),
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

    # one row per value flag per extract: the number of values that could
    # not be brought to standard, reported as required
    flag_columns = {
        "FLG_101": "flag_name",
        "FLG_102": "flag_dob",
        "FLG_103": "flag_mobile",
        "FLG_104": "flag_email",
        "FLG_105": "flag_pincode",
        "FLG_106": "flag_contact",
        "FLG_107": "flag_address",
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
            )
        )
        out = out.unionByName(part)
    return out
