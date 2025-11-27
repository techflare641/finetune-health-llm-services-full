import sentry_sdk
from celery import Task
from meta_analysis.utils import publish_job_update, update_job_status


class BaseTask(Task):
    def on_failure(self, exception, task_id, args, kwargs, einfo):
        task_name = str(self.__name__)
        if "job_id" in kwargs:
            job_id = kwargs["job_id"]
            if task_name == "list_articles":
                update_job_status(job_id=job_id, status="ERROR")
                publish_job_update(job_id=job_id, job_status="ERROR")
        sentry_sdk.capture_exception(
            exception,
            extra={
                "task_id": task_id,
                "task_name": task_name,
                "job_id": kwargs.get("job_id"),
                "reports": kwargs.get("reports"),
            },
        )
