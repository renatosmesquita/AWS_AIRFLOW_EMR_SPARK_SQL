from airflow import DAG
from airflow.providers.amazon.aws.operators.emr import EmrCreateJobFlowOperator, EmrAddStepsOperator, EmrTerminateJobFlowOperator
from airflow.providers.amazon.aws.sensors.emr import EmrStepSensor
from datetime import datetime

# =============================================================================
# LOGICA DE PROCESSAMENTO (SCALA / SPARK SQL) - VISUALIZAÇÃO DE PORTFÓLIO
# =============================================================================
# Abaixo está o código SQL que o Spark executa no cluster EMR:
#
# SELECT
#     categoria,
#     SUM(valor_proposta) AS total_volume,
#     COUNT(*) AS qtd_propostas,
#     CURRENT_TIMESTAMP() AS data_processamento
# FROM v_propostas
# WHERE valor_proposta > 0
# GROUP BY categoria
# =============================================================================

DEFAULT_ARGS = {
    'owner': 'Renato_Mesquita',
    'start_date': datetime(2024, 4, 1),
}

JOB_FLOW_OVERRIDES = {
    'Name': 'Pipeline_Credit_Analytics_Production',
    'ReleaseLabel': 'emr-6.15.0',
    'Applications': [{'Name': 'Spark'}, {'Name': 'Hadoop'}],
    'Instances': {
        'InstanceGroups': [
            {
                'Name': 'Master node',
                'Market': 'ON_DEMAND',
                'InstanceRole': 'MASTER',
                'InstanceType': 'm5.xlarge',
                'InstanceCount': 1,
            }
        ],
        'KeepJobFlowAliveWhenNoSteps': False,
        'TerminationProtected': False,
    },
    'JobFlowRole': 'EMR_EC2_DefaultRole',
    'ServiceRole': 'EMR_DefaultRole',
}

SPARK_STEPS = [
    {
        'Name': 'Execute_Credit_Processing_Scala_SQL',
        'ActionOnFailure': 'CONTINUE',
        'HadoopJarStep': {
            'Jar': 'command-runner.jar',
            'Args': [
                'spark-shell',
                '--deploy-mode', 'client',
                'i','//empresafs/artifacts/processamento_cluster_agregamento_vendas_banco.scala'
            ],
        },
    }
]

with DAG('02_pipeline_credit_analytics', default_args=DEFAULT_ARGS, schedule=None, catchup=False) as dag:

    cria_cluster = EmrCreateJobFlowOperator(
        task_id='provisiona_cluster_emr',
        job_flow_overrides=JOB_FLOW_OVERRIDES,
        aws_conn_id='aws_default'
    )

    passo_spark = EmrAddStepsOperator(
        task_id='executa_job_spark',
        job_flow_id="{{ task_instance.xcom_pull(task_ids='provisiona_cluster_emr', key='return_value') }}",
        steps=SPARK_STEPS,
        aws_conn_id='aws_default'
    )

    espera_spark = EmrStepSensor(
        task_id='monitora_processamento',
        job_flow_id="{{ task_instance.xcom_pull(task_ids='provisiona_cluster_emr', key='return_value') }}",
        step_id="{{ task_instance.xcom_pull(task_ids='executa_job_spark', key='return_value')[0] }}",
        aws_conn_id='aws_default'
    )

    mata_cluster = EmrTerminateJobFlowOperator(
        task_id='finaliza_cluster_emr',
        job_flow_id="{{ task_instance.xcom_pull(task_ids='provisiona_cluster_emr', key='return_value') }}",
        trigger_rule='all_done',
        aws_conn_id='aws_default'
    )

    cria_cluster >> passo_spark >> espera_spark >> mata_cluster
