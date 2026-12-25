from databricks.sdk import WorkspaceClient
from databricks.sdk.service.jobs import RunLifeCycleState, RunResultState
import time
import os


def trigger_databricks_job():
    ws = WorkspaceClient(
        host=os.getenv("DATABRICKS_HOST"), token=os.getenv("DATABRICKS_TOKEN")
    )

    job_trigger = ws.jobs.run_now(job_id=237119193252289)
    i = 0
    while True:
        job = ws.jobs.get_run(run_id=job_trigger.run_id)

        if job.state.life_cycle_state in [
            RunLifeCycleState.TERMINATED,
            RunLifeCycleState.SKIPPED,
            RunLifeCycleState.INTERNAL_ERROR,
        ]:
            break
        time.sleep(5)
    job = ws.jobs.get_run(run_id=job_trigger.run_id)
    if job.state.life_cycle_state != RunResultState.SUCCESS:
        print("Job failed with state:", job.state.life_cycle_state)

    print(job_trigger)
