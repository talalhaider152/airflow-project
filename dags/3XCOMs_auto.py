from airflow.sdk import dag,task

@dag(dag_id="Xcoms_auto")



def Xcom_auto():

    @task.python
    def source():
        print("Extracting data... This is the first task")
        fetched_data = {"data": [1, 2, 3, 4, 5]}
        return fetched_data
    
    @task.python
    def transform(fetched_data):
        print("Transforming data... This is the second task")
        transformed_data = [x * 2 for x in fetched_data["data"]]
        return transformed_data
    
    @task.python
    def load(transformed_data):
        load_data = transformed_data
        return load_data


    source_data = source()
    transformed_data = transform(source_data)
    load_data=load(transformed_data)

    source_data >> transformed_data >> load_data

Xcom_auto()