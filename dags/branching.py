from airflow.sdk import dag, task

@dag(dag_id='branch_tasks', schedule=None, start_date=None)

def branch_tasks():
    @task.python
    def extract_task(**kwargs):
        print("Extracting Data.....")
        ti = kwargs['ti']
        extracted_data_dict = {"api_extracted_data":[1,2,3],
                               "db_extracted_data":[4,5,6],
                               "s3_extracted_data":[7,8,9],
                               "weekend_flag":"false"}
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
    def decision_task(**kwargs):
        ti=kwargs['ti']
        weekend_flag=ti.xcom_pull(task_ids='extract_task')['weekend_flag']
        if weekend_flag=='true':
            return 'no_load_task'
        else:
            return 'loading_task'

    @task.bash
    def loading_task(**kwargs):
        api_data=kwargs['ti'].xcom_pull(task_ids='transform_task_api')
        db_data=kwargs['ti'].xcom_pull(task_ids='transform_task_db')
        s3_data=kwargs['ti'].xcom_pull(task_ids='transform_task_s3')

        return f"echo 'Loaded Data: {api_data}, {db_data}, {s3_data}'"
    
    @task.bash
    def no_load_task():
        return "echo 'No loading on weekends'"
    

    extracted_data = extract_task()
    transformed_api_data = transform_task_api()
    transformed_db_data = transform_task_db()
    transformed_s3_data = transform_task_s3()
    load_data=loading_task()

    extracted_data >>[transformed_api_data, transformed_db_data, transformed_s3_data] >> load_data

branch_tasks()

    