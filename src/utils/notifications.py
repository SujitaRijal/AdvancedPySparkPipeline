from airflow.models import Variable
from airflow.providers.smtp.notifications.smtp import send_smtp_notification


def email_failure_callback(context):
    """
    Sends an email notification when a task fails.
    """
    ALERT_EMAIL = Variable.get("ALERT_EMAIL")
    smtp_callback = send_smtp_notification(
        to=ALERT_EMAIL,
        subject="Airflow Task Failed: {{ ti.task_id }}",
        html_content="""
            <h2>E-commerce Pipeline Failed</h2>

            <p><b>DAG:</b> {{ dag.dag_id }}</p>
            <p><b>Task:</b> {{ ti.task_id }}</p>
            <p><b>Execution Date:</b> {{ ds }}</p>
            <p><b>Exception:</b> {{ exception }}</p>

            <p>Please check Airflow logs for more details.</p>
        """,
    )
    smtp_callback(context)
