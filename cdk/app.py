#!/usr/bin/env python3
"""CDK Application entry point for the Scaler Framework."""
import aws_cdk as cdk
from scaler_stack import ScalerStack

app = cdk.App()
ScalerStack(app, "ScalerStack")
app.synth()
