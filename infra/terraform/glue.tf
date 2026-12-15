locals {
  glue_database_name = replace(var.project, "-", "_")
}

resource "aws_glue_catalog_database" "this" {
  name        = local.glue_database_name
  description = "TrustFlow data-quality and lake tables."
}

# Data-quality reports written by the Glue job, one JSON document per service/month.
# Partition projection lets Athena resolve partitions without a crawler.
resource "aws_glue_catalog_table" "dq_reports" {
  name          = "dq_reports"
  database_name = aws_glue_catalog_database.this.name
  table_type    = "EXTERNAL_TABLE"

  parameters = {
    EXTERNAL                    = "TRUE"
    classification              = "json"
    "projection.enabled"        = "true"
    "projection.service.type"   = "enum"
    "projection.service.values" = "yellow,fhvhv"
    "projection.year.type"      = "integer"
    "projection.year.range"     = "2019,2030"
    "projection.month.type"     = "integer"
    "projection.month.range"    = "1,12"
    "projection.month.digits"   = "2"
    "storage.location.template" = "s3://${aws_s3_bucket.lake.id}/quality/service=$${service}/year=$${year}/month=$${month}/"
  }

  partition_keys {
    name = "service"
    type = "string"
  }

  partition_keys {
    name = "year"
    type = "int"
  }

  partition_keys {
    name = "month"
    type = "int"
  }

  storage_descriptor {
    location      = "s3://${aws_s3_bucket.lake.id}/quality/"
    input_format  = "org.apache.hadoop.mapred.TextInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat"

    ser_de_info {
      serialization_library = "org.openx.data.jsonserde.JsonSerDe"
    }

    columns {
      name = "input_rows"
      type = "bigint"
    }

    columns {
      name = "accepted_rows"
      type = "bigint"
    }

    columns {
      name = "rejected_rows"
      type = "bigint"
    }

    columns {
      name = "accept_rate"
      type = "double"
    }

    columns {
      name = "rejections_by_rule"
      type = "map<string,bigint>"
    }

    columns {
      name = "reconciled"
      type = "boolean"
    }
  }
}

# Accepted trips written by the Glue job as Parquet, partitioned by pickup date.
# The data files carry a `service` column, and Hive forbids a partition key with the
# same name as a column, so the partition key is `svc` (it maps to the service=<x>/ directory).
resource "aws_glue_catalog_table" "curated_trips" {
  name          = "curated_trips"
  database_name = aws_glue_catalog_database.this.name
  table_type    = "EXTERNAL_TABLE"

  parameters = {
    EXTERNAL                               = "TRUE"
    classification                         = "parquet"
    "projection.enabled"                   = "true"
    "projection.svc.type"                  = "enum"
    "projection.svc.values"                = "yellow,fhvhv"
    "projection.year.type"                 = "integer"
    "projection.year.range"                = "2019,2030"
    "projection.month.type"                = "integer"
    "projection.month.range"               = "1,12"
    "projection.month.digits"              = "2"
    "projection.pickup_date.type"          = "date"
    "projection.pickup_date.range"         = "2019-01-01,NOW"
    "projection.pickup_date.format"        = "yyyy-MM-dd"
    "projection.pickup_date.interval"      = "1"
    "projection.pickup_date.interval.unit" = "DAYS"
    "storage.location.template"            = "s3://${aws_s3_bucket.lake.id}/curated/service=$${svc}/year=$${year}/month=$${month}/pickup_date=$${pickup_date}/"
  }

  partition_keys {
    name = "svc"
    type = "string"
  }

  partition_keys {
    name = "year"
    type = "int"
  }

  partition_keys {
    name = "month"
    type = "int"
  }

  partition_keys {
    name = "pickup_date"
    type = "date"
  }

  storage_descriptor {
    location      = "s3://${aws_s3_bucket.lake.id}/curated/"
    input_format  = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat"

    ser_de_info {
      serialization_library = "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
    }

    columns {
      name = "service"
      type = "string"
    }

    columns {
      name = "pickup_ts"
      type = "timestamp"
    }

    columns {
      name = "dropoff_ts"
      type = "timestamp"
    }

    columns {
      name = "pu_location_id"
      type = "int"
    }

    columns {
      name = "do_location_id"
      type = "int"
    }

    columns {
      name = "trip_distance_mi"
      type = "double"
    }

    columns {
      name = "fare_amount"
      type = "double"
    }

    columns {
      name = "tip_amount"
      type = "double"
    }

    columns {
      name = "total_amount"
      type = "double"
    }

    columns {
      name = "passenger_count"
      type = "int"
    }

    columns {
      name = "vendor_code"
      type = "string"
    }

    columns {
      name = "payment_type"
      type = "int"
    }

    columns {
      name = "trip_key"
      type = "string"
    }
  }
}

# Rejected trips with the first failing rule; same partition-key naming as curated_trips.
resource "aws_glue_catalog_table" "quarantine_trips" {
  name          = "quarantine_trips"
  database_name = aws_glue_catalog_database.this.name
  table_type    = "EXTERNAL_TABLE"

  parameters = {
    EXTERNAL                    = "TRUE"
    classification              = "parquet"
    "projection.enabled"        = "true"
    "projection.svc.type"       = "enum"
    "projection.svc.values"     = "yellow,fhvhv"
    "projection.year.type"      = "integer"
    "projection.year.range"     = "2019,2030"
    "projection.month.type"     = "integer"
    "projection.month.range"    = "1,12"
    "projection.month.digits"   = "2"
    "storage.location.template" = "s3://${aws_s3_bucket.lake.id}/quarantine/service=$${svc}/year=$${year}/month=$${month}/"
  }

  partition_keys {
    name = "svc"
    type = "string"
  }

  partition_keys {
    name = "year"
    type = "int"
  }

  partition_keys {
    name = "month"
    type = "int"
  }

  storage_descriptor {
    location      = "s3://${aws_s3_bucket.lake.id}/quarantine/"
    input_format  = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat"

    ser_de_info {
      serialization_library = "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
    }

    columns {
      name = "service"
      type = "string"
    }

    columns {
      name = "pickup_ts"
      type = "timestamp"
    }

    columns {
      name = "dropoff_ts"
      type = "timestamp"
    }

    columns {
      name = "pu_location_id"
      type = "int"
    }

    columns {
      name = "do_location_id"
      type = "int"
    }

    columns {
      name = "trip_distance_mi"
      type = "double"
    }

    columns {
      name = "fare_amount"
      type = "double"
    }

    columns {
      name = "tip_amount"
      type = "double"
    }

    columns {
      name = "total_amount"
      type = "double"
    }

    columns {
      name = "passenger_count"
      type = "int"
    }

    columns {
      name = "vendor_code"
      type = "string"
    }

    columns {
      name = "payment_type"
      type = "int"
    }

    columns {
      name = "trip_key"
      type = "string"
    }

    columns {
      name = "rejection_rule"
      type = "string"
    }
  }
}
