from airflow.sdk import dag, task


@dag(dag_id='Xcoms_manual')


def Xcoms_manual():
    
    @task.python
    def source(**kwargs):
        ti=kwargs['ti']
        print("Extracting data... This is the first task")
        fetched_data = {"data": [1, 2, 3, 4, 5]}
        ti.xcom_push(key='return_result',value=fetched_data)

    @task.python
    def transform(**kwargs):
        ti=kwargs['ti']
        fetched_data=ti.xcom_pull(task_ids='source',key='return_result')['data']
        print("Transforming data... This is the second task")

        transformed_data=fetched_data*2
        transformed_data_dict = {"transf_data":transformed_data}

        ti.xcom_push(key='return_result',value=transformed_data_dict)

    @task.python
    def loading(**kwargs):
        ti = kwargs['ti']
        load_data = ti.xcom_pull(task_ids='transform', key='return_result')
        return load_data
    
    source=source()
    transform=transform()
    loading=loading()

    source >> transform >> loading

Xcoms_manual()

    

