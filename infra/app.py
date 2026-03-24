#!/usr/bin/env python3
"""CDK app entry point."""

import os

import aws_cdk as cdk

from stack import BtcPipelineStack

app = cdk.App()

BtcPipelineStack(
    app,
    "BtcPipelineStack",
    env=cdk.Environment(
        account=os.environ.get("CDK_DEFAULT_ACCOUNT"),
        region=os.environ.get("CDK_DEFAULT_REGION"),
    ),
)

app.synth()
