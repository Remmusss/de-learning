locals {
  db_prefix = replace(var.name, "-", "_")
  layers    = ["bronze", "silver", "snapshots", "staging", "intermediate", "marts", "reference"]
}

resource "aws_glue_catalog_database" "layer" {
  for_each     = toset(local.layers)
  name         = "${local.db_prefix}_${each.key}"
  location_uri = "${var.warehouse_uri}/${local.db_prefix}_${each.key}.db"
  description  = "${each.key} layer of the ${var.name} lakehouse"
}
