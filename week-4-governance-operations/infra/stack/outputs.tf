output "dashboard_name" {
  value = module.observability.dashboard_name
}

output "analyst_role_arn" {
  value = module.governance.analyst_role_arn
}

output "github_plan_role_arn" {
  value = module.cicd.plan_role_arn
}

output "github_apply_role_arn" {
  value = module.cicd.apply_role_arn
}
