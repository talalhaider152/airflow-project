from airflow.sdk import dag, task

@dag(dag_id='parallel_tasks', schedule=None, start_date=None)

def parallel_tasks():
    @task.python
    def extract_task(**kwargs):
        print("Extracting Data.....")
        ti = kwargs['ti']
        extracted_data_dict = {"api_extracted_data":[1,2,3],
                               "db_extracted_data":[4,5,6],
                               "s3_extracted_data":[7,8,9]}
        ti.xcom_push(key='return_value',value=extracted_data_dict)

    @task.python
    def transform_task_api(**kwargs):
        print("Transforming Data for api")
        ti = kwargs['ti']
        api_extracted_data=ti.xcom_pull(task_ids='extract_task')['api_extracted_data']
        print(f"Transforming API data: {api_extracted_data}.....")
        transformed_api_data = [i*10 for i in api_extracted_data]
        ti.xcom_push(key='return_value',value=transformed_api_data)

    @task.python
    def transform_task_db(**kwargs):
        print("Transforming Data for db ")
        ti = kwargs['ti']
        db_extracted_data=ti.xcom_pull(task_ids='extract_task')['db_extracted_data']
        print(f"Transforming DB data: {db_extracted_data}.....")
        transformed_db_data = [i*100 for i in db_extracted_data]
        ti.xcom_push(key='return_value',value=transformed_db_data)

    @task.python
    def transform_task_s3(**kwargs):
        print("Transforming Data for s3 ")
        ti = kwargs['ti']
        s3_extracted_data=ti.xcom_pull(task_ids='extract_task')['s3_extracted_data']
        print(f"Transforming s3 data: {s3_extracted_data}.....")
        s3_extracted_data = [i*1000 for i in s3_extracted_data]
        ti.xcom_push(key='return_value',value=s3_extracted_data)

    @task.bash
    def loading(**kwargs):
        api_data=kwargs['ti'].xcom_pull(task_ids='transform_task_api')
        db_data=kwargs['ti'].xcom_pull(task_ids='transform_task_db')
        s3_data=kwargs['ti'].xcom_pull(task_ids='transform_task_s3')

        return f"echo 'Loaded Data: {api_data}, {db_data}, {s3_data}'"
    

    extracted_data = extract_task()
    transformed_api_data = transform_task_api()
    transformed_db_data = transform_task_db()
    transformed_s3_data = transform_task_s3()
    load_data=loading()

    extracted_data >>[transformed_api_data, transformed_db_data, transformed_s3_data] >> load_data

parallel_tasks()

    