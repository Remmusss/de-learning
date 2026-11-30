output "glue_databases" {
  value = { for k, db in aws_glue_catalog_database.layer : k => { name = db.name, arn = db.arn } }
}
