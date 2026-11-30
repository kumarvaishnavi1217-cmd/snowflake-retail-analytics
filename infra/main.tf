# Snowflake platform objects: warehouses, database/schemas, functional roles, grants, masking policy.
# Run with Terraform or OpenTofu. Auth is key-pair (no passwords).

terraform {
  required_version = ">= 1.6"
  required_providers {
    snowflake = {
      source  = "snowflakedb/snowflake"
      version = "~> 2.0"
    }
  }
}

# Objects (warehouses, database, schemas, policy) are owned by SYSADMIN.
provider "snowflake" {
  organization_name = var.organization_name
  account_name      = var.account_name
  user              = var.user
  authenticator     = "SNOWFLAKE_JWT"
  private_key       = file(pathexpand(var.private_key_path))
  role              = "SYSADMIN"
}

# Roles and grants are managed by SECURITYADMIN (least privilege: SYSADMIN cannot create roles).
provider "snowflake" {
  alias             = "security"
  organization_name = var.organization_name
  account_name      = var.account_name
  user              = var.user
  authenticator     = "SNOWFLAKE_JWT"
  private_key       = file(pathexpand(var.private_key_path))
  role              = "SECURITYADMIN"
}

locals {
  db      = "RETAIL"
  schemas = ["RAW", "STAGING", "SNAPSHOTS", "MARTS", "GOVERNANCE"]

  # one warehouse per workload, so cost is attributable and loads never queue behind BI queries
  warehouses = {
    LOAD_WH      = "Ingestion (COPY INTO)"
    TRANSFORM_WH = "dbt transformations"
    REPORTING_WH = "Semantic view / MCP agent queries"
  }

  # functional roles -> the warehouse they run on
  roles = {
    LOADER      = "LOAD_WH"
    TRANSFORMER = "TRANSFORM_WH"
    REPORTER    = "REPORTING_WH"
  }
}

# ---------------- compute ----------------
resource "snowflake_warehouse" "wh" {
  for_each            = local.warehouses
  name                = each.key
  comment             = each.value
  warehouse_size      = "XSMALL"
  auto_suspend        = 60
  auto_resume         = "true"
  initially_suspended = true
}

# ---------------- storage ----------------
resource "snowflake_database" "retail" {
  name    = local.db
  comment = "UCI Online Retail II analytics platform"
}

resource "snowflake_schema" "s" {
  for_each = toset(local.schemas)
  database = snowflake_database.retail.name
  name     = each.key
}

# ---------------- governance ----------------
# Customer IDs are pseudonymised for every role except TRANSFORMER. SHA2 keeps the mapping consistent,
# so COUNT(DISTINCT customer_id) stays correct for reporting while the raw ID stays hidden.
resource "snowflake_masking_policy" "customer_id" {
  name     = "MP_CUSTOMER_ID"
  database = snowflake_database.retail.name
  schema   = snowflake_schema.s["GOVERNANCE"].name
  argument {
    name = "VAL"
    type = "VARCHAR"
  }
  return_data_type = "VARCHAR"
  body             = <<-SQL
    CASE
      WHEN VAL IS NULL THEN NULL
      WHEN IS_ROLE_IN_SESSION('TRANSFORMER') THEN VAL
      ELSE SHA2(VAL, 256)
    END
  SQL
  comment          = "Pseudonymise customer_id outside the transformation role"
}

# ---------------- roles ----------------
resource "snowflake_account_role" "r" {
  provider = snowflake.security
  for_each = local.roles
  name     = each.key
}

# role hierarchy: functional roles roll up to SYSADMIN
resource "snowflake_grant_account_role" "to_sysadmin" {
  provider         = snowflake.security
  for_each         = local.roles
  role_name        = snowflake_account_role.r[each.key].name
  parent_role_name = "SYSADMIN"
}

# the pipeline service user can assume each functional role
resource "snowflake_grant_account_role" "to_user" {
  provider  = snowflake.security
  for_each  = local.roles
  role_name = snowflake_account_role.r[each.key].name
  user_name = var.user
}

resource "snowflake_grant_privileges_to_account_role" "wh_usage" {
  provider          = snowflake.security
  for_each          = local.roles
  account_role_name = snowflake_account_role.r[each.key].name
  privileges        = ["USAGE", "OPERATE"]
  on_account_object {
    object_type = "WAREHOUSE"
    object_name = snowflake_warehouse.wh[each.value].name
  }
}

resource "snowflake_grant_privileges_to_account_role" "db_usage" {
  provider          = snowflake.security
  for_each          = local.roles
  account_role_name = snowflake_account_role.r[each.key].name
  privileges        = ["USAGE"]
  on_account_object {
    object_type = "DATABASE"
    object_name = snowflake_database.retail.name
  }
}

# LOADER: write RAW only
resource "snowflake_grant_privileges_to_account_role" "loader_raw" {
  depends_on        = [snowflake_schema.s]
  provider          = snowflake.security
  account_role_name = snowflake_account_role.r["LOADER"].name
  privileges        = ["USAGE", "CREATE TABLE", "CREATE STAGE", "CREATE FILE FORMAT"]
  on_schema {
    schema_name = "\"${local.db}\".\"RAW\""
  }
}

resource "snowflake_grant_privileges_to_account_role" "loader_raw_future_tables" {
  depends_on        = [snowflake_schema.s]
  provider          = snowflake.security
  account_role_name = snowflake_account_role.r["LOADER"].name
  privileges        = ["SELECT", "INSERT", "DELETE", "TRUNCATE"]
  on_schema_object {
    future {
      object_type_plural = "TABLES"
      in_schema          = "\"${local.db}\".\"RAW\""
    }
  }
}

# TRANSFORMER: read RAW, build STAGING / SNAPSHOTS / MARTS
resource "snowflake_grant_privileges_to_account_role" "transformer_raw" {
  depends_on        = [snowflake_schema.s]
  provider          = snowflake.security
  account_role_name = snowflake_account_role.r["TRANSFORMER"].name
  privileges        = ["USAGE"]
  on_schema {
    schema_name = "\"${local.db}\".\"RAW\""
  }
}

resource "snowflake_grant_privileges_to_account_role" "transformer_raw_future_tables" {
  depends_on        = [snowflake_schema.s]
  provider          = snowflake.security
  account_role_name = snowflake_account_role.r["TRANSFORMER"].name
  privileges        = ["SELECT"]
  on_schema_object {
    future {
      object_type_plural = "TABLES"
      in_schema          = "\"${local.db}\".\"RAW\""
    }
  }
}

resource "snowflake_grant_privileges_to_account_role" "transformer_build" {
  depends_on        = [snowflake_schema.s]
  provider          = snowflake.security
  for_each          = toset(["STAGING", "SNAPSHOTS", "MARTS"])
  account_role_name = snowflake_account_role.r["TRANSFORMER"].name
  privileges        = ["USAGE", "CREATE TABLE", "CREATE VIEW", "CREATE SEMANTIC VIEW"]
  on_schema {
    schema_name = "\"${local.db}\".\"${each.key}\""
  }
}

resource "snowflake_grant_privileges_to_account_role" "transformer_governance" {
  depends_on        = [snowflake_schema.s]
  provider          = snowflake.security
  account_role_name = snowflake_account_role.r["TRANSFORMER"].name
  privileges        = ["USAGE"]
  on_schema {
    schema_name = "\"${local.db}\".\"GOVERNANCE\""
  }
}

resource "snowflake_grant_privileges_to_account_role" "transformer_apply_policy" {
  provider          = snowflake.security
  account_role_name = snowflake_account_role.r["TRANSFORMER"].name
  privileges        = ["APPLY"]
  on_schema_object {
    object_type = "MASKING POLICY"
    object_name = "\"${local.db}\".\"GOVERNANCE\".\"${snowflake_masking_policy.customer_id.name}\""
  }
}

# REPORTER: read MARTS (tables, views, semantic views) only
resource "snowflake_grant_privileges_to_account_role" "reporter_marts" {
  depends_on        = [snowflake_schema.s]
  provider          = snowflake.security
  account_role_name = snowflake_account_role.r["REPORTER"].name
  privileges        = ["USAGE"]
  on_schema {
    schema_name = "\"${local.db}\".\"MARTS\""
  }
}

resource "snowflake_grant_privileges_to_account_role" "reporter_future" {
  depends_on        = [snowflake_schema.s]
  provider          = snowflake.security
  for_each          = toset(["TABLES", "VIEWS", "SEMANTIC VIEWS"])
  account_role_name = snowflake_account_role.r["REPORTER"].name
  privileges        = each.key == "SEMANTIC VIEWS" ? ["SELECT", "REFERENCES"] : ["SELECT"]
  on_schema_object {
    future {
      object_type_plural = each.key
      in_schema          = "\"${local.db}\".\"MARTS\""
    }
  }
}
