from airflow.utils.context import Context

def task_failure_alert(context: Context):
    task_instance = context["task_instance"]
    dag_id = context["dag"].dag_id
    task_id = task_instance.task_id
    exception = context.get("exception")

    print(
        f"""
        TASK FAILED

        DAG: {dag_id}
        TASK: {task_id}
        ERROR: {exception}
        """
    )