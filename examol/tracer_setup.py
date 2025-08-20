# /app/ExaMol/examol/tracer_setup.py (Zipkin JSON Version)

import atexit
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.exporter.zipkin.json import ZipkinExporter
from opentelemetry.sdk.resources import Resource, get_aggregated_resources

def setup_tracer(service_name="examol-app"):
    """Configures a tracer to send spans to Jaeger via the Zipkin JSON/HTTP protocol."""

    resource = get_aggregated_resources([])
    provider = TracerProvider(resource=resource.merge(Resource.create({"service.name": service_name})))
    trace.set_tracer_provider(provider)

    # Configure the Zipkin exporter to send spans as JSON to Jaeger's Zipkin endpoint
    exporter = ZipkinExporter(endpoint="http://jaeger:9411/api/v2/spans")

    processor = BatchSpanProcessor(exporter)
    trace.get_tracer_provider().add_span_processor(processor)

    # Register a shutdown hook to flush spans when the process exits
    def shutdown_hook():
        provider.force_flush()
    atexit.register(shutdown_hook)

    print(f"Tracer configured to send Zipkin JSON spans to Jaeger at http://jaeger:9411")
    return trace.get_tracer(__name__)

tracer = setup_tracer()