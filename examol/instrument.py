# /app/ExaMol/examol/instrument.py (Corrected Version)

import psutil
from functools import wraps
from opentelemetry.propagate import extract, inject
# This is the corrected import name
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator
from colmena.queue import PipeQueues
from examol.tracer_setup import tracer

def instrument_task(func):
    """Decorator to instrument a remote task function."""
    @wraps(func)
    def wrapper(*args, **kwargs):
        trace_context = kwargs.pop("trace_context", {})
        parent_context = extract(trace_context)
        
        with tracer.start_as_current_span(func.__name__, context=parent_context) as span:
            proc = psutil.Process()
            start_cpu_times = proc.cpu_times()
            start_mem_info = proc.memory_info()
            span.set_attribute("process.mem.rss_start_bytes", start_mem_info.rss)

            result = func(*args, **kwargs)

            end_cpu_times = proc.cpu_times()
            end_mem_info = proc.memory_info()
            span.set_attribute("process.mem.rss_end_bytes", end_mem_info.rss)
            span.set_attribute("process.cpu.time_delta_seconds", (end_cpu_times.user - start_cpu_times.user) + (end_cpu_times.system - start_cpu_times.system))
            return result
    return wrapper

class TracedColmenaQueues(PipeQueues):
    """A Colmena queue that automatically injects trace context before sending."""
    def send_inputs(self, *args, **kwargs):
        with tracer.start_as_current_span("send_task") as span:
            carrier = {}
            # This is the corrected class name
            TraceContextTextMapPropagator().inject(carrier)
            
            input_kwargs = kwargs.get("input_kwargs", {})
            input_kwargs["trace_context"] = carrier
            kwargs["input_kwargs"] = input_kwargs
            
            span.set_attribute("task.method", kwargs.get("method", "unknown"))
            span.set_attribute("task.topic", kwargs.get("topic", "unknown"))
            
            super().send_inputs(*args, **kwargs)