# Scheduler and Job Executor Design Proposal

## Requirements

- Task Structure
  - q: tasks are going to depend on each other
  - parallel tasks execution per resource
  - Error handling and Retries
   - automatic retries and backoff retries
- Schedule Identification
- Scheduler actions
  - create default: queued
  - pause
  - resume
  - stop/cancel
  - restart
  - edit
- Schedule History Tracking
  - past actions, completed, failed, killed, etc.
- Schedule Status
  - queued, pending, running, picked, paused, success, failed, killed, errored(timedout, access-error), etc.
  - errored, can be resumed but failed, killed can't be resumed
- different schedules: one-time schedule at(anything in the future, 10hrs, date and datetime), instant and cron schedule
  - minimum 5 minutes
- APIs
  - Schedule Status
  - List of Schedules for a Resource
  - History of a Schedule
    - pause, resume, kill, pause/resume(cron or default, now and then follow the cron)
  - sse based api for status of the schedule
- Handling of the Expected Completion and timeouts
- Handling of the idempotancy from the services, mark as skip and continue
- Notification and Monitoring
  - q: do we need to trigger the notification over the job completion/failed
  - yes: put them in nats
  - what if nats is not available
  - job of the step-flow
- q: can an existing schedule be updated, like update the cron-string expression, etc...
  - edit but at the schedule level
- q: what to do if an existing resource update comes, based on that we have to create the job with its data
- q: there can be parallel schedules for a single resource
- q: what if two jobs collide on a resource
- q: time of the history retention for schedules and history
- later: Note down the scheduler policies
  - prority
  - q: fairness


## Hard Problems To Solve

- schedule is an interface to it's job, provide api on schedule like cancel, pause/stop, and resume
- on the api of schedule, how can we remove the tasks which are already in the running state
  - let's take it later
- how to elegantly shutdown the scheduler
- Because we have to update the status in the before picking the job from queue table, how can we
  make it reliable if scheduler closed unexpectedly.


## Resource Action Definition Structure

```json
{
  "actions": [
    {
      "name": "load-data",
      "is-scheduled": true,
      "action": {
        "type": "http",
        "api": "${CONFIG.external-host}/api/dataload"
        "method": "post",
        "query": {},
        "headers": {},
        "body": {
          "host": "${resource.config.host}"
        }
    }
  ]
}
```

### Schedule Structure For Action

This is going to be called on the action.

Scheduler has to create a access with a user-token.

```json
{
  "type": "type-of-schedule: dataload, pinboard, etc",
  "execution_type": "cron/realtime/scheduled",
  "cron_string": "",
  "schedule_at": "",
  "retry_max_attempts": 5,
  "retry_backoff": "in seconds",
  // another way, if we are going to have multiple jobs in the same schedule
  "start_job": "J1",
  "J1": {
    "choice": "cron/realtime/scheduled",
    "cron_string": ""
  }
}
```

### Schedule Database Structure


```python

class Schedule(models.Model):
    crn = models.CharField(max_length=1024, help_text="crn of task or the flow")
    type = models.CharField(max_length=255, help_text="type of run, task/flow etc...")
    payload = models.JSONField(default=dict)
    execution_type = models.CharField(
        max_length=255,
        choices=[
            ("CRON", "represents the cron flow"),
            ("SCHEDULED", "represents the scheduled at flow"),
            ("REALTIME", "represents the flow which has to run in-now"),
        ],
        help_text="type of execution, cron, scheduled at, or realtime",
    )
    cron_string = models.CharField(
        max_length=255,
        null=True,
        blank=True,
        help_text="cron string, it must not be null if execution-type is cron",
    )
    retry_backoff = models.BigIntegerField(
        null=True,
        help_text="retry time in seconds, it's relative to failed-at",
    )
    status = models.CharField(
        max_length=64,
        choices=TaskStatus.choices,
        help_text="status of the schedule, going to help in removing the history",
    )
    cancelled_at = models.DateTimeField(null=True)
    paused_at = models.DateTimeField(null=True)
    resumed_at = models.DateTimeField(null=True)
    created_by = models.CharField(
            max_length=1024, help_text="user/org-id who created the entry"
        )
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
	    db_table = "scheduler_schedule"
	    constraints = [
		    models.CheckConstraint(
				check=(
					models.Q(execution_type="CRON", cron_string__isnull=False)
					| ~models.Q(execution_type="CRON")
				),
				name="scheduler_cron_string_required_if_execution_type_is_cron",
			),
		]
```

```python

class ScheduleJobs(models.Model):
    schedule = models.ForeignKey(
        Schedule, db_column="schedule_id", to_field="id", on_delete=models.RESTRICT
    )
    payload = models.JSONField(default=dict)
    execution_type = models.CharField(
        max_length=255,
        choices=[
            ("CRON", "represents the cron flow"),
            ("SCHEDULED", "represents the scheduled at flow"),
            ("REALTIME", "represents the flow which has to run in-now"),
        ],
        help_text="type of execution, cron, scheduled at, or realtime",
    )
    cron_string = models.CharField(
        max_length=255,
        null=True,
        blank=True,
        help_text="cron string, it must not be null if execution-type is cron",
    )
    status = models.CharField(
        max_length=64,
        choices=TaskStatus.choices,
        help_text="crn of task or the flow",
    )
    attempts = models.IntegerField(default=0)
    max_attempts = models.IntegerField(default=5)
    next_run = models.DateTimeField(
        null=True, help_text="when is next run time of the entry"
    )
    retry_backoff = models.BigIntegerField(
        null=True,
        help_text="retry time in seconds, it's relative to failed-at",
    )
    result = models.JSONField(null=True)
    last_error = models.TextField(null=True, blank=True)
    started_at = models.DateTimeField(null=True)
    cancelled_at = models.DateTimeField(null=True)
    failed_at = models.DateTimeField(null=True)
    timeout_at = models.DateTimeField(null=True)
    finished_at = models.DateTimeField(null=True)
    created_at = models.DateTimeField(auto_now_add=True)
    updated_at = models.DateTimeField(auto_now=True)

    class Meta:
        db_table = "scheduler_jobs"
        constraints = [
            models.CheckConstraint(
                check=(
                    models.Q(execution_type="CRON", cron_string__isnull=False)
                    | ~models.Q(execution_type="CRON")
                ),
                name="jobs_cron_string_required_if_execution_type_is_cron",
            ),
        ]


class ScheduleHistory(models.Model):
    job = models.ForeignKey(
        ScheduleJobs, null=True, blank=True,
        db_column="job_id", to_field="id", on_delete=models.SET_NULL,
    )
    schedule = models.ForeignKey(
        Schedule, db_column="schedule_id", to_field="id", on_delete=models.RESTRICT
    )
    status = models.CharField(
        max_length=64,
        choices=TaskStatus.choices,
        help_text="crn of task or the flow",
    )
    result = models.JSONField(null=True)
    error = models.TextField(null=True, blank=True)
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        db_table = "scheduler_jobs_history"
```

