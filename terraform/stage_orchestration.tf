# --- Step Functions: the two real dependency edges (phase 2) --------------- #
#
# gtfs reads nothing any other stage writes, so it stays plainly scheduled
# (stages.tf) and needs no orchestration. Two pairs do have a real ordering
# requirement, each handled as its own branch of the Nightly Parallel state
# below -- the branches themselves are independent of each other and run
# concurrently:
#
#   Rollup -> Gold: gold reads rollup's silver, so it must not start until
#   rollup has finished AND shipped.
#
#   Snapshot -> Archive: archive's post-step USED TO BE prune_s3, which deletes
#   a landing day-partition once its cold tarball is confirmed shipped. (Since
#   2026-09-27 prune is its own Prune state after the whole Parallel joins --
#   see below and stages.tf -- so this edge is now belt-and-braces.) Cold-ship
#   used to run inside the same monolithic task as snapshot, after it, so a day
#   was never eligible for pruning before snapshot had already had its chance
#   to read that day's raw payloads. Splitting them into separate tasks removes
#   that implicit ordering -- archive could otherwise run before snapshot ever
#   starts. prune_s3 (archiver/shipper.py) now ALSO checks that an alerts-
#   capable feed has a snapshot object in S3 before deleting its landing data,
#   which is the correctness backstop for a feed that fails snapshot every
#   single night (see local.heavy_agencies in rollup.tf) -- ordering alone
#   can't help *that* case, since archive would just keep finding no snapshot
#   forever. This edge closes the narrower, cheaper-to-hit case: archive
#   racing ahead of a snapshot run that would otherwise have succeeded.
#
# Note the 2026-07-31 attempt used Step Functions too and was reverted, but the
# orchestration was never the problem: the problem was that gold and rollup ran
# in separate tasks with separate ephemeral disks and no way to share curated
# data, so gold saw an empty tree and silently no-op'd. That is fixed two ways
# now, both of which have to hold before this is safe to enable:
#   1. gold reads silver over S3 from the hot bucket (analysis/curated_fs.py),
#      so it no longer needs rollup's local disk at all; and
#   2. gold.assert_silver_present() makes an empty tree a non-zero exit instead
#      of a zero-row success, so the same mistake can't be silent twice.
# Snapshot -> Archive has no such hazard: archive's cold-ship reads landing
# (S3), not curated/, so it was never exposed to the shared-local-disk problem.
#
# Prune runs once after the Parallel joins, whether or not a branch failed
# (Catch -> Prune), then CheckNightly re-raises any branch failure so the
# execution still goes red.
#
# ROLLUP_DAY is threaded through the execution input so a manual re-run of one
# past day drives all the tasks consistently: start an execution with
# {"day": "2026-09-02"} rather than running them by hand.

locals {
  # --- Spot with on-demand fallback (issue #136) --------------------------- #
  #
  # Every Task below is generated from local.sfn_tasks as four states:
  #
  #   <Name>           runTask.sync on FARGATE_SPOT (~70% cheaper).
  #   <Name>SpotCheck  Choice: was the failure Spot's fault, or the task's?
  #   <Name>OnDemand   Same task definition and overrides, LaunchType FARGATE.
  #   <Name>Failed     A real failure: the pre-Spot behaviour, unchanged.
  #
  # So a reclaim only costs the re-run time, while a real failure (an agency
  # exiting non-zero, which happens most nights) is NOT re-run on-demand. That
  # would double rollup's ~2.5h for nothing, since the same agency would fail
  # again. EventBridge-triggered tasks (gtfs, heavy_gtfs, heavy_snapshot, and
  # the standalone rollup schedule) have no retry, so they stay on-demand. See
  # rollup_schedule.tf.
  #
  # Re-running after a reclaim is idempotent for every stage here: ships skip
  # objects already in S3 (archiver/shipper.py's exists() checks and the
  # ship.*.skipped counters), gold rewrites the same marts from the same
  # silver, and prune gates each delete on its own S3 checks.
  #
  # Telling the two apart: a reclaim surfaces as States.TaskFailed with the
  # ECS task JSON in Cause, whose stopCode is "SpotInterruption". A launch
  # that never ran at all (e.g. no Spot capacity) surfaces as a non-TaskFailed
  # error (ECS.AmazonECSException etc.) or a "Capacity is unavailable" reason.
  # Both go to on-demand. Anything else is the task's own exit code.
  # Cause is matched as a raw string rather than parsed with StringToJson,
  # because a Pass state can't Catch a parse failure.
  #
  # ROLLUP_DAY: every state passes its input through (ResultPath = null on
  # Tasks, InputPath/ResultPath on the Pass), so $.day reaches the OnDemand
  # attempt and every downstream state unchanged on all paths.
  sfn_day_environment = "States.Array(States.StringToJson(States.Format('\\{\"Name\":\"ROLLUP_DAY\",\"Value\":\"{}\"\\}', $.day)))"

  sfn_network = {
    AwsvpcConfiguration = {
      Subnets        = data.aws_subnets.default.ids
      SecurityGroups = [aws_security_group.rollup.id]
      AssignPublicIp = "ENABLED"
    }
  }

  # key:   prefix for this state's $.<key>SpotError / $.<key>Error paths.
  # next:  the state to go to after this one, or null for End.
  # catch: true = on a real failure, store it at $.<key>Error and go to `next`
  #        anyway (catch-and-continue); false = a real failure fails the
  #        branch/execution, as before.
  sfn_tasks = {
    # A failed agency makes the task exit non-zero, but that must NOT stop
    # gold: the other ~190 agencies rolled up fine and their marts are still
    # worth building. Catch and continue, just like agency_batch's own
    # per-agency isolation one level down.
    Rollup = {
      task_definition = aws_ecs_task_definition.rollup.arn
      container       = "rollup"
      key             = "rollup"
      next            = "Gold"
      catch           = true
    }
    Gold = {
      task_definition = aws_ecs_task_definition.stage["gold"].arn
      container       = "stage-gold"
      key             = "gold"
      next            = null
      catch           = false
    }
    # Same reasoning as Rollup: one agency SIGKILLing in snapshot.py must not
    # stop archive from cold-shipping everyone else. The agencies that never
    # get a snapshot object are exactly the ones prune_s3's per-feed check
    # holds back on its own (see archiver/shipper.py's prune_s3 docstring).
    Snapshot = {
      task_definition = aws_ecs_task_definition.stage["snapshot"].arn
      container       = "stage-snapshot"
      key             = "snapshot"
      next            = "Archive"
      catch           = true
    }
    Archive = {
      task_definition = aws_ecs_task_definition.stage["archive"].arn
      container       = "stage-archive"
      key             = "archive"
      next            = null
      catch           = false
    }
    # Same reasoning as Rollup: a heavy agency's rollup failure must not also
    # cost heavy_gold a chance to run for the OTHER heavy agencies.
    HeavyRollup = {
      task_definition = aws_ecs_task_definition.heavy_stage["rollup"].arn
      container       = "heavy-rollup"
      key             = "heavyRollup"
      next            = "HeavyGold"
      catch           = true
    }
    HeavyGold = {
      task_definition = aws_ecs_task_definition.heavy_stage["gold"].arn
      container       = "heavy-gold"
      key             = "heavyGold"
      next            = null
      catch           = false
    }
    # After the join, not inside a branch: see stages.tf's prune stage for
    # why it moved out of archive's post-step. A real prune failure still
    # fails the execution outright, as before.
    Prune = {
      task_definition = aws_ecs_task_definition.stage["prune"].arn
      container       = "stage-prune"
      key             = "prune"
      next            = "CheckNightly"
      catch           = false
    }
  }

  # name => { <Name> = ..., <Name>SpotCheck = ..., <Name>OnDemand = ..., <Name>Failed = ... }
  #
  # The `{ for k, v in {...} : k => v if cond }` filters are how an attribute
  # is optionally included: a `cond ? {a = 1} : {}` conditional won't
  # type-check, because the two object types differ.
  sfn_states = {
    for name, t in local.sfn_tasks : name => {
      (name) = merge(
        {
          Type     = "Task"
          Resource = "arn:aws:states:::ecs:runTask.sync"
          Parameters = {
            Cluster                  = aws_ecs_cluster.main.arn
            TaskDefinition           = t.task_definition
            CapacityProviderStrategy = [{ CapacityProvider = "FARGATE_SPOT", Weight = 1 }]
            NetworkConfiguration     = local.sfn_network
            Overrides = {
              ContainerOverrides = [{
                Name            = t.container
                "Environment.$" = local.sfn_day_environment
              }]
            }
          }
          # A Task's DEFAULT ResultPath is "$", i.e. the ECS result REPLACES
          # the state input, which would drop $.day before the next state
          # reads it (and only at runtime). null discards the result and
          # passes the input through unchanged.
          ResultPath = null
          Catch = [{
            ErrorEquals = ["States.ALL"]
            Next        = "${name}SpotCheck"
            ResultPath  = "$.${t.key}SpotError"
          }]
        },
        { for k, v in { Next = t.next } : k => v if v != null },
        { for k, v in { End = true } : k => v if t.next == null },
      )

      "${name}SpotCheck" = {
        Type = "Choice"
        Choices = [{
          Or = [
            # Never got as far as running the container (launch/capacity
            # error) -- retry on-demand rather than losing the night.
            { Not = { Variable = "$.${t.key}SpotError.Error", StringEquals = "States.TaskFailed" } },
            {
              And = [
                { Variable = "$.${t.key}SpotError.Cause", IsPresent = true },
                {
                  Or = [
                    { Variable = "$.${t.key}SpotError.Cause", StringMatches = "*SpotInterruption*" },
                    { Variable = "$.${t.key}SpotError.Cause", StringMatches = "*Capacity is unavailable*" },
                  ]
                },
              ]
            },
          ]
          Next = "${name}OnDemand"
        }]
        Default = "${name}Failed"
      }

      "${name}OnDemand" = merge(
        {
          Type     = "Task"
          Resource = "arn:aws:states:::ecs:runTask.sync"
          Parameters = {
            Cluster              = aws_ecs_cluster.main.arn
            TaskDefinition       = t.task_definition
            LaunchType           = "FARGATE"
            NetworkConfiguration = local.sfn_network
            Overrides = {
              ContainerOverrides = [{
                Name            = t.container
                "Environment.$" = local.sfn_day_environment
              }]
            }
          }
          ResultPath = null
        },
        {
          for k, v in {
            Catch = [{
              ErrorEquals = ["States.ALL"]
              Next        = t.next
              ResultPath  = "$.${t.key}Error"
            }]
          } : k => v if t.catch
        },
        { for k, v in { Next = t.next } : k => v if v != null },
        { for k, v in { End = true } : k => v if t.next == null },
      )

      # A real (non-Spot) failure on the Spot attempt: do exactly what the
      # pre-Spot machine did with it.
      "${name}Failed" = merge(
        # Catch-and-continue: move the error to $.<key>Error, where the
        # pre-Spot Catch put it, and carry on to `next`.
        {
          for k, v in {
            Type       = "Pass"
            InputPath  = "$.${t.key}SpotError"
            ResultPath = "$.${t.key}Error"
            Next       = t.next
          } : k => v if t.catch
        },
        # Fail the branch (or execution, for Prune) with the original error,
        # so the Parallel's $.nightlyError still says what really failed.
        {
          for k, v in {
            Type      = "Fail"
            ErrorPath = "$.${t.key}SpotError.Error"
            CausePath = "$.${t.key}SpotError.Cause"
          } : k => v if !t.catch
        },
      )
    }
  }

  sfn_definition = jsonencode({
    Comment = "rail-archiver nightly: rollup -> gold and snapshot -> archive as independent parallel branches, then prune; each task on Fargate Spot with an on-demand fallback"
    StartAt = "Nightly"
    States = merge(
      {
        Nightly = {
          Type = "Parallel"
          # Branches run concurrently and are independent of each other --
          # gold's dependency is only on rollup, archive's only on snapshot.
          Branches = [
            {
              StartAt = "Rollup"
              States  = merge(local.sfn_states["Rollup"], local.sfn_states["Gold"])
            },
            {
              StartAt = "Snapshot"
              States  = merge(local.sfn_states["Snapshot"], local.sfn_states["Archive"])
            },
            # Third branch, 2026-09-05: local.heavy_agencies' rollup -> gold
            # edge (heavy_stages.tf), the same real dependency as the first
            # branch's Rollup -> Gold, just for the agencies isolated out of
            # that task. heavy_gtfs and heavy_snapshot have no such dependency
            # (same reasoning as the regular gtfs/snapshot stages) so they stay
            # on plain crons in heavy_stages.tf rather than living here.
            {
              StartAt = "HeavyRollup"
              States  = merge(local.sfn_states["HeavyRollup"], local.sfn_states["HeavyGold"])
            },
          ]
          # A Parallel's result is an array of branch outputs, which would drop
          # $.day before Prune reads it -- same trap as the Tasks' ResultPath.
          ResultPath = null

          # Prune gates every deletion on its own S3 checks, so a failed branch
          # doesn't make it unsafe -- it just means more days get skipped. The
          # error is kept and re-raised by CheckNightly, so catching here
          # doesn't turn a failed night into a green execution.
          Catch = [{
            ErrorEquals = ["States.ALL"]
            Next        = "Prune"
            ResultPath  = "$.nightlyError"
          }]
          Next = "Prune"
        }
        CheckNightly = {
          Type = "Choice"
          Choices = [{
            Variable  = "$.nightlyError"
            IsPresent = true
            Next      = "NightlyFailed"
          }]
          Default = "Done"
        }
        NightlyFailed = {
          Type  = "Fail"
          Error = "NightlyBranchFailed"
          Cause = "A Nightly branch failed; prune still ran. See $.nightlyError in the execution history."
        }
        Done = {
          Type = "Succeed"
        }
      },
      local.sfn_states["Prune"],
    )
  })
}

resource "aws_iam_role" "sfn" {
  name               = "rail-archiver-sfn"
  assume_role_policy = data.aws_iam_policy_document.sfn_assume.json
}

data "aws_iam_policy_document" "sfn_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["states.amazonaws.com"]
    }
  }
}

resource "aws_iam_role_policy" "sfn" {
  name = "rail-archiver-sfn"
  role = aws_iam_role.sfn.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "RunStageTasks"
        Effect = "Allow"
        Action = ["ecs:RunTask"]
        Resource = [
          "${aws_ecs_task_definition.rollup.arn_without_revision}:*",
          "${aws_ecs_task_definition.stage["gold"].arn_without_revision}:*",
          "${aws_ecs_task_definition.stage["snapshot"].arn_without_revision}:*",
          "${aws_ecs_task_definition.stage["archive"].arn_without_revision}:*",
          "${aws_ecs_task_definition.stage["prune"].arn_without_revision}:*",
          # heavy_stages.tf's third branch (HeavyRollup -> HeavyGold), added
          # 2026-09-05 alongside heavy_stage.
          "${aws_ecs_task_definition.heavy_stage["rollup"].arn_without_revision}:*",
          "${aws_ecs_task_definition.heavy_stage["gold"].arn_without_revision}:*",
        ]
      },
      {
        # runTask.sync needs to be able to stop what it started, and to describe
        # it while polling.
        Sid      = "ManageStartedTasks"
        Effect   = "Allow"
        Action   = ["ecs:StopTask", "ecs:DescribeTasks"]
        Resource = ["*"]
      },
      {
        # The .sync ("run a job") integration polls via a managed EventBridge
        # rule that Step Functions creates on first use. Without these it fails
        # at runtime, not at deploy time -- the classic .sync gotcha.
        Sid    = "SyncIntegrationEventBridge"
        Effect = "Allow"
        Action = ["events:PutTargets", "events:PutRule", "events:DescribeRule"]
        Resource = [
          "arn:aws:events:${var.region}:${data.aws_caller_identity.current.account_id}:rule/StepFunctionsGetEventsForECSTaskRule"
        ]
      },
      {
        # Handing the task its execution + task roles.
        Sid      = "PassTaskRoles"
        Effect   = "Allow"
        Action   = ["iam:PassRole"]
        Resource = [aws_iam_role.rollup_execution.arn, aws_iam_role.rollup_task.arn]
      },
    ]
  })
}

resource "aws_sfn_state_machine" "nightly" {
  name     = "rail-archiver-nightly"
  role_arn = aws_iam_role.sfn.arn
  type     = "STANDARD"

  definition = local.sfn_definition
}

# The state machine replaces the main rollup task's own schedule once enabled --
# otherwise rollup runs twice. Gated on the same flag as everything else in the
# handover so it cannot drift; see rollup_schedule.tf, whose schedule is
# disabled by the same condition.
resource "aws_scheduler_schedule" "nightly" {
  name  = "rail-archiver-nightly-sfn"
  state = var.stage_schedule_enabled ? "ENABLED" : "DISABLED"

  flexible_time_window {
    mode = "OFF"
  }

  schedule_expression          = var.stage_schedule_expression
  schedule_expression_timezone = "UTC"

  target {
    arn      = aws_sfn_state_machine.nightly.arn
    role_arn = aws_iam_role.sfn_scheduler.arn
    # Empty day => each task's own `${ROLLUP_DAY:-$(date -u -d yesterday +%F)}`
    # picks yesterday, matching the standalone-schedule behaviour.
    input = jsonencode({ day = "" })
  }
}

# Reuses rollup_schedule.tf's scheduler_assume document -- same
# scheduler.amazonaws.com principal, no reason for a second copy.
resource "aws_iam_role" "sfn_scheduler" {
  name               = "rail-archiver-sfn-scheduler"
  assume_role_policy = data.aws_iam_policy_document.scheduler_assume.json
}

resource "aws_iam_role_policy" "sfn_scheduler" {
  name = "rail-archiver-sfn-scheduler"
  role = aws_iam_role.sfn_scheduler.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = ["states:StartExecution"]
      Resource = [aws_sfn_state_machine.nightly.arn]
    }]
  })
}
