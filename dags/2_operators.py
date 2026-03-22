from airflow.sdk import dag,task
from airflow.operators.bash import BashOperator
from typer import echo

@dag(dag_id="bash_dag")

def bash_dag():
    @task
    def print_hello():
        return "Hello world"

    @task.bash
    def bash_modern():
        return "echo 'This is a modern bash command'"

    bash_task_old = BashOperator(
        task_id="bash_task",
        bash_command="echo 'This is an old shcool bash command'"
    )


    hello=print_hello()
    bash_modern=bash_modern()
    bash_old=bash_task_old


    hello >> bash_modern >> bash_old

bash_dag()