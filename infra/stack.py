"""
CDK Stack: BTC Data Pipeline (fully serverless)

Resources:
  - S3 bucket (raw + transformed data)
  - Lambda (ingestion from CoinGecko)
  - EventBridge rule (daily trigger)
  - Glue Job (PySpark transform) with VPC connectivity
  - Redshift Serverless (namespace + workgroup)
  - VPC networking (S3 endpoint, security groups, Glue connection)
  - IAM roles wiring everything together

All configurable values are read from cdk.json context. See cdk.json for defaults.
"""

import aws_cdk as cdk
from aws_cdk import (
    Duration,
    RemovalPolicy,
    Stack,
    aws_ec2 as ec2,
    aws_events as events,
    aws_events_targets as targets,
    aws_glue as glue,
    aws_iam as iam,
    aws_lambda as _lambda,
    aws_redshiftserverless as redshift,
    aws_s3 as s3,
    aws_s3_deployment as s3deploy,
    aws_stepfunctions as sfn,
    aws_stepfunctions_tasks as tasks,
)
from constructs import Construct


class BtcPipelineStack(Stack):
    def __init__(self, scope: Construct, construct_id: str, **kwargs):
        super().__init__(scope, construct_id, **kwargs)

        # -------------------------------------------------------
        # Read config from CDK context (cdk.json or -c flags)
        # -------------------------------------------------------
        vpc_id = self.node.try_get_context("vpcId")
        subnet_id = self.node.try_get_context("subnetId")
        subnet_az = self.node.try_get_context("subnetAz")
        redshift_sg_id = self.node.try_get_context("redshiftSecurityGroupId")

        redshift_db = self.node.try_get_context("redshiftDb") or "btcdb"
        redshift_admin_user = self.node.try_get_context("redshiftAdminUser") or "admin"
        redshift_admin_password = self.node.try_get_context("redshiftAdminPassword")
        redshift_namespace_name = self.node.try_get_context("redshiftNamespace") or "btc-pipeline-ns"
        redshift_workgroup_name = self.node.try_get_context("redshiftWorkgroup") or "btc-pipeline-wg"
        redshift_base_capacity = self.node.try_get_context("redshiftBaseCapacity") or 8

        raw_expiry_days = self.node.try_get_context("rawExpiryDays") or 90
        glue_worker_count = self.node.try_get_context("glueWorkerCount") or 2
        schedule_hour = self.node.try_get_context("scheduleHour") or "1"
        schedule_minute = self.node.try_get_context("scheduleMinute") or "0"

        # Validate required context
        if not all([vpc_id, subnet_id, subnet_az, redshift_sg_id, redshift_admin_password]):
            raise ValueError(
                "Missing required context values. Set them in cdk.json or pass via -c flags:\n"
                "  vpcId, subnetId, subnetAz, redshiftSecurityGroupId, redshiftAdminPassword\n"
                "Example: cdk deploy -c vpcId=vpc-xxx -c subnetId=subnet-xxx ..."
            )

        # -------------------------------------------------------
        # S3 Bucket — data lake for raw JSON + transformed Parquet
        # -------------------------------------------------------
        bucket = s3.Bucket(
            self, "DataLakeBucket",
            removal_policy=RemovalPolicy.DESTROY,
            auto_delete_objects=True,
            lifecycle_rules=[
                s3.LifecycleRule(
                    id="ExpireRawData",
                    prefix="raw/",
                    expiration=Duration.days(raw_expiry_days),
                ),
            ],
        )

        # -------------------------------------------------------
        # Lambda — Ingestion (CoinGecko → S3)
        # -------------------------------------------------------
        ingest_fn = _lambda.Function(
            self, "IngestFunction",
            runtime=_lambda.Runtime.PYTHON_3_12,
            handler="handler.handler",
            code=_lambda.Code.from_asset("../lambda"),
            timeout=Duration.minutes(2),
            memory_size=256,
            environment={
                "S3_BUCKET": bucket.bucket_name,
                "S3_RAW_PREFIX": "raw/btc",
            },
        )
        bucket.grant_write(ingest_fn)

        # -------------------------------------------------------
        # Step Functions — Orchestrate: Ingest → Glue Transform
        # -------------------------------------------------------
        ingest_step = tasks.LambdaInvoke(
            self, "IngestStep",
            lambda_function=ingest_fn,
            result_path="$.ingestResult",
        )

        glue_step = tasks.GlueStartJobRun(
            self, "TransformStep",
            glue_job_name="btc-pipeline-transform",
            integration_pattern=sfn.IntegrationPattern.RUN_JOB,
            result_path="$.glueResult",
        )

        pipeline_success = sfn.Succeed(self, "PipelineComplete")

        pipeline_failed = sfn.Fail(
            self, "PipelineFailed",
            cause="Pipeline step failed",
            error="See execution history for details",
        )

        # Ingest → Transform → Done (with error handling)
        definition = (
            ingest_step
            .add_catch(pipeline_failed, errors=["States.ALL"])
            .next(
                glue_step
                .add_catch(pipeline_failed, errors=["States.ALL"])
                .next(pipeline_success)
            )
        )

        state_machine = sfn.StateMachine(
            self, "BtcPipelineStateMachine",
            state_machine_name="btc-pipeline",
            definition_body=sfn.DefinitionBody.from_chainable(definition),
            timeout=Duration.hours(1),
        )

        # -------------------------------------------------------
        # EventBridge — Daily schedule triggers Step Functions
        # -------------------------------------------------------
        rule = events.Rule(
            self, "DailyPipelineRule",
            schedule=events.Schedule.cron(hour=schedule_hour, minute=schedule_minute),
            description="Trigger BTC pipeline (Step Functions) daily",
        )
        rule.add_target(targets.SfnStateMachine(state_machine))

        # -------------------------------------------------------
        # Upload Spark script to S3 for Glue
        # -------------------------------------------------------
        s3deploy.BucketDeployment(
            self, "GlueScriptDeployment",
            sources=[s3deploy.Source.asset("../", exclude=["infra/*", "lambda/*", "*.md", "__pycache__/*"])],
            destination_bucket=bucket,
            destination_key_prefix="glue-scripts/",
        )

        # -------------------------------------------------------
        # VPC — Import existing VPC where Redshift lives
        # -------------------------------------------------------
        vpc = ec2.Vpc.from_lookup(self, "Vpc", vpc_id=vpc_id)

        # S3 Gateway Endpoint — Glue workers in VPC need this to reach S3
        vpc.add_gateway_endpoint("S3Endpoint",
            service=ec2.GatewayVpcEndpointAwsService.S3,
        )

        # Security group for Glue workers
        glue_sg = ec2.SecurityGroup(self, "GlueSecurityGroup",
            vpc=vpc,
            description="Glue workers - access to Redshift and self",
            allow_all_outbound=True,
        )
        glue_sg.add_ingress_rule(glue_sg, ec2.Port.all_tcp(), "Glue workers inter-communication")

        # Allow Glue to reach Redshift on port 5439
        redshift_sg = ec2.SecurityGroup.from_security_group_id(
            self, "RedshiftSG", redshift_sg_id
        )
        redshift_sg.add_ingress_rule(glue_sg, ec2.Port.tcp(5439), "Glue to Redshift")

        # Glue Connection — places workers in the same VPC as Redshift
        glue_connection = glue.CfnConnection(
            self, "RedshiftConnection",
            catalog_id=cdk.Aws.ACCOUNT_ID,
            connection_input=glue.CfnConnection.ConnectionInputProperty(
                name="btc-redshift-connection",
                connection_type="NETWORK",
                physical_connection_requirements=glue.CfnConnection.PhysicalConnectionRequirementsProperty(
                    availability_zone=subnet_az,
                    subnet_id=subnet_id,
                    security_group_id_list=[glue_sg.security_group_id],
                ),
            ),
        )

        # -------------------------------------------------------
        # Glue IAM Role
        # -------------------------------------------------------
        glue_role = iam.Role(
            self, "GlueJobRole",
            assumed_by=iam.CompositePrincipal(
                iam.ServicePrincipal("glue.amazonaws.com"),
                iam.ServicePrincipal("redshift.amazonaws.com"),
            ),
            managed_policies=[
                iam.ManagedPolicy.from_aws_managed_policy_name("service-role/AWSGlueServiceRole"),
            ],
        )
        bucket.grant_read_write(glue_role)

        # -------------------------------------------------------
        # Redshift Serverless
        # -------------------------------------------------------
        redshift_namespace = redshift.CfnNamespace(
            self, "RedshiftNamespace",
            namespace_name=redshift_namespace_name,
            db_name=redshift_db,
            admin_username=redshift_admin_user,
            admin_user_password=redshift_admin_password,
            iam_roles=[glue_role.role_arn],
        )

        redshift_workgroup = redshift.CfnWorkgroup(
            self, "RedshiftWorkgroup",
            workgroup_name=redshift_workgroup_name,
            namespace_name=redshift_namespace_name,
            base_capacity=redshift_base_capacity,
            publicly_accessible=False,
        )
        redshift_workgroup.add_dependency(redshift_namespace)

        # -------------------------------------------------------
        # Redshift DDL — Auto-create tables and views on deploy
        # -------------------------------------------------------
        ddl_fn = _lambda.Function(
            self, "RedshiftInitFunction",
            runtime=_lambda.Runtime.PYTHON_3_12,
            handler="handler.on_event",
            code=_lambda.Code.from_asset("redshift_init"),
            timeout=Duration.minutes(5),
            memory_size=256,
        )
        ddl_fn.add_to_role_policy(iam.PolicyStatement(
            actions=["redshift-data:ExecuteStatement", "redshift-data:DescribeStatement"],
            resources=["*"],
        ))
        ddl_fn.add_to_role_policy(iam.PolicyStatement(
            actions=["redshift-serverless:GetCredentials"],
            resources=[f"arn:aws:redshift-serverless:{cdk.Aws.REGION}:{cdk.Aws.ACCOUNT_ID}:workgroup/*"],
        ))

        ddl_cr = cdk.CustomResource(
            self, "RedshiftDDL",
            service_token=ddl_fn.function_arn,
            properties={
                "WorkgroupName": redshift_workgroup_name,
                "Database": redshift_db,
            },
        )
        ddl_cr.node.add_dependency(redshift_workgroup)

        # -------------------------------------------------------
        # Glue Job — PySpark transform (with VPC connection)
        # -------------------------------------------------------
        glue_job = glue.CfnJob(
            self, "TransformJob",
            name="btc-pipeline-transform",
            role=glue_role.role_arn,
            command=glue.CfnJob.JobCommandProperty(
                name="glueetl",
                python_version="3",
                script_location=f"s3://{bucket.bucket_name}/glue-scripts/transform.py",
            ),
            glue_version="4.0",
            number_of_workers=glue_worker_count,
            worker_type="G.1X",
            connections=glue.CfnJob.ConnectionsListProperty(
                connections=["btc-redshift-connection"],
            ),
            default_arguments={
                "--S3_BUCKET": bucket.bucket_name,
                "--S3_RAW_PREFIX": "raw/btc",
                "--S3_TRANSFORMED_PREFIX": "transformed/btc",
                "--REDSHIFT_HOST": cdk.Fn.join(".", [
                    redshift_workgroup_name, cdk.Aws.ACCOUNT_ID, cdk.Aws.REGION,
                    "redshift-serverless.amazonaws.com",
                ]),
                "--REDSHIFT_PORT": "5439",
                "--REDSHIFT_DB": redshift_db,
                "--REDSHIFT_USER": redshift_admin_user,
                "--REDSHIFT_PASSWORD": redshift_admin_password,
                "--REDSHIFT_SCHEMA": "public",
                "--REDSHIFT_TABLE": "btc_daily",
                "--REDSHIFT_IAM_ROLE": glue_role.role_arn,
                "--REDSHIFT_TEMP_S3": f"s3://{bucket.bucket_name}/redshift-temp/",
                "--additional-python-modules": "requests",
                "--enable-metrics": "true",
                "--enable-continuous-cloudwatch-log": "true",
            },
        )

        # -------------------------------------------------------
        # Outputs
        # -------------------------------------------------------
        cdk.CfnOutput(self, "BucketName", value=bucket.bucket_name)
        cdk.CfnOutput(self, "IngestFunctionName", value=ingest_fn.function_name)
        cdk.CfnOutput(self, "GlueJobName", value=glue_job.name or "btc-pipeline-transform")
        cdk.CfnOutput(self, "StateMachineArn", value=state_machine.state_machine_arn)
        cdk.CfnOutput(self, "RedshiftWorkgroupOutput", value=redshift_workgroup.workgroup_name)
        cdk.CfnOutput(self, "RedshiftNamespaceOutput", value=redshift_namespace.namespace_name)
