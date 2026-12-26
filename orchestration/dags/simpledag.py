import textwrap
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    "tutorial_simpledag",
    default_args={
        "depends_on_past": False,
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    },
    description="A simple tutorial DAG",
    schedule=timedelta(days=1),
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=["example"],
) as dag:
    t1 = BashOperator(
        task_id="print_date",
        bash_command="date",
    )
    t2 = BashOperator(
        task_id="sleep",
        depends_on_past=False,
        bash_command="sleep 5",
        retries=3,
    )
    t1.doc_md = textwrap.dedent(
        """\
        #### Print the current date

        This task runs `date` by using the `bash_command` argument on `BashOperator`.
        In the Task Instance Details page, Airflow renders this documentation from
        the task's `doc_md` field. After this task succeeds, Airflow can run both
        downstream tasks: `sleep` and `templated`.

        ```bash
        date
        ```

        Math fences are rendered with KaTeX. This tutorial starts one task and then
        branches into two downstream tasks:

        ```math
        1\\ \\text{upstream task} + 2\\ \\text{downstream tasks} = 3\\ \\text{tasks}
        ```

        The same dependency is shown as a Mermaid diagram:

        ```mermaid
        graph LR
            print_date[print_date] --> sleep[sleep]
            print_date --> templated[templated]
        ```
        """
    )
    dag.doc_md = textwrap.dedent(
        """\
        This is a simple tutorial DAG demonstrating the capabilities of Airflow.
        It contains three tasks where `print_date` branches into `sleep` and `templated`
        in parallel, demonstrating the use of the `BashOperator`, task dependencies,
        and documentation.
        """
    )
    template_command = textwrap.dedent(
        """\
        {% for i in range(5) %}
            echo "{{ ds }}"
            echo "{{ macros.ds_add(ds, 7) }}"
            echo "{{ params.my_param }}"
        {% endfor %}
        """
    )
    t3 = BashOperator(
        task_id="templated",
        depends_on_past=False,
        bash_command=template_command,
        params={"my_param": "Parameter I passed in"},
    )
    t1 >> [t2, t3]