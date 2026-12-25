"""The `otel` extra: OtlpEgress and the exporter of the server's metrics."""

from opentelemetry.exporter.otlp.proto.http.metric_exporter import OTLPMetricExporter

from desflow import OtlpEgress

OtlpEgress("http://127.0.0.1:4318")
OTLPMetricExporter()
