from airflow.sdk import dag,task

@dag(dag_id="linear_dag")

def linear_dag():

    @task.python
    def task_1():
        print("This is task 1")
    
    @task.python
    def task_2():
        print("This is task 2")

    @task.python
    def task_3():
        print("This is task 3")

    @task.python
    def task_4():
        print("This is now a new version")

    first=task_1()
    second=task_2()
    third=task_3()
    version=task_4()

    first >> second >> third >> version

linear_dag()