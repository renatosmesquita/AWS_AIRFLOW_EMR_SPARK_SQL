from airflow import DAG
from airflow.providers.amazon.aws.operators.emr import EmrCreateJobFlowOperator, EmrAddStepsOperator, EmrTerminateJobFlowOperator
from datetime import datetime

JOB_FLOW_OVERRIDES = {
    "Name": "Lab_Especialista_Scala",
    "ReleaseLabel": "emr-6.10.0",
    "Instances": {
        "InstanceGroups": [
            {"Name": "Master", "InstanceRole": "MASTER", "InstanceType": "m5.xlarge", "InstanceCount": 1},
            {"Name": "Core", "InstanceRole": "CORE", "InstanceType": "m5.xlarge", "InstanceCount": 1},
        ],
        "KeepJobFlowAliveWhenNoSteps": False,
        "TerminationProtected": False,
    },
    "Applications": [{"Name": "Spark"}],
}

SPARK_STEP = [
    {
        "Name": "Executa_Scala",
        "ActionOnFailure": "TERMINATE_JOB_FLOW",
        "HadoopJarStep": {
            "Jar": "command-runner.jar",
            "Args": [
                "spark-submit",
                "--deploy-mode", "cluster",
                "s3://empresafs/artifacts/processamento_sebrae.scala"
            ],
        },
    }
]

with DAG("lab_sebrae_emr_scala", start_date=datetime(2024, 1, 1), schedule=None, catchup=False) as dag:

    cria_cluster = EmrCreateJobFlowOperator(
        task_id="cria_cluster",
        job_flow_overrides=JOB_FLOW_OVERRIDES,
        aws_conn_id="aws_default"
    )

    passo_spark = EmrAddStepsOperator(
        task_id="roda_scala",
        job_flow_id="{{ task_instance.xcom_pull(task_ids='cria_cluster') }}",
        steps=SPARK_STEP,
        aws_conn_id="aws_default"
    )

    remove_cluster = EmrTerminateJobFlowOperator(
        task_id="mata_cluster",
        job_flow_id="{{ task_instance.xcom_pull(task_ids='cria_cluster') }}",
        aws_conn_id="aws_default",
        trigger_rule="all_done"
    )

    cria_cluster >> passo_spark >> remove_cluster

