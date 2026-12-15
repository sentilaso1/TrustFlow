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
