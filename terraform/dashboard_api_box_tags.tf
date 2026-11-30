# --- dashboard-api EC2 box: cost-allocation tags ---------------------------- #
# The dashboard-api box is shared with the unrelated gtfs-rt-rater project and
# is NOT managed by this terraform, so default_tags never reach it and its cost
# was invisible to the project-scoped budget / anomaly monitor in
# cost_monitoring.tf.
#
# Rather than `terraform import`-ing the whole instance (which would make this
# repo own its AMI, user_data, SGs, etc. and fight with whatever provisions it
# for gtfs-rt-rater), we only manage individual tags on it via aws_ec2_tag.
# That enforces the tags — drift gets reverted on the next apply — without
# taking ownership of anything else.
#
# Attribution: the whole box is counted under project=rail-archiver (one
# `project` value per resource is all Cost Explorer can filter on). The extra
# cost_shared_with tag records that gtfs-rt-rater also lives there, so the
# cost can be split later (e.g. via a Cost Category split-charge rule) if it
# turns out to be material.
#
# Disabled by default: set dashboard_api_instance_id to opt in.

locals {
  dashboard_api_tags = {
    project          = "rail-archiver"
    cost_shared_with = "gtfs-rt-rater"
  }
}

data "aws_instance" "dashboard_api" {
  count       = var.dashboard_api_instance_id == null ? 0 : 1
  instance_id = var.dashboard_api_instance_id
}

locals {
  # Instance + every attached EBS volume (root and data). Volumes are billed
  # separately from the instance, so they need their own tags.
  dashboard_api_tag_targets = var.dashboard_api_instance_id == null ? [] : concat(
    [var.dashboard_api_instance_id],
    [for d in data.aws_instance.dashboard_api[0].root_block_device : d.volume_id],
    [for d in data.aws_instance.dashboard_api[0].ebs_block_device : d.volume_id],
  )

  dashboard_api_tag_pairs = {
    for pair in setproduct(local.dashboard_api_tag_targets, keys(local.dashboard_api_tags)) :
    "${pair[0]}/${pair[1]}" => {
      resource_id = pair[0]
      key         = pair[1]
      value       = local.dashboard_api_tags[pair[1]]
    }
  }
}

resource "aws_ec2_tag" "dashboard_api" {
  for_each    = local.dashboard_api_tag_pairs
  resource_id = each.value.resource_id
  key         = each.value.key
  value       = each.value.value
}
