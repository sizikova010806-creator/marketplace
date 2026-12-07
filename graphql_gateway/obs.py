import builtins, json, logging, logging.config, sys
from datetime import datetime, timezone

try:
    from opentelemetry import trace
    from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import BatchSpanProcessor
    from opentelemetry.sdk.resources import Resource
    from opentelemetry.propagate import set_global_textmap
    from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator
    from prometheus_client import Counter, Histogram, generate_latest, REGISTRY
except ImportError:
    trace = Counter = Histogram = generate_latest = REGISTRY = None

def _base_name(instance: str) -> str:
    return instance.rpartition("-")[0] if instance.rpartition("-")[2].isdigit() else instance

class JsonFormatter(logging.Formatter):
    def __init__(self, instance: str):
        super().__init__()
        self.instance, self.service = instance, _base_name(instance)
    def format(self, record):
        entry = {"timestamp": datetime.now(timezone.utc).isoformat(timespec="milliseconds"), "service_name": self.service, "instance": self.instance, "level": record.levelname.lower(), "msg": record.getMessage()}
        if trace:
            ctx = trace.get_current_span().get_span_context()
            if ctx.trace_id:
                entry["trace_id"], entry["span_id"] = format(ctx.trace_id, "032x"), format(ctx.span_id, "016x")
        if record.exc_info: entry["exception"] = self.formatException(record.exc_info)
        return json.dumps(entry, ensure_ascii=False)

def setup_logging(instance_name: str) -> logging.Logger:
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter(instance_name))
    root = logging.getLogger()
    root.handlers, root.level = [handler], logging.INFO
    logging.getLogger("uvicorn.access").disabled = True
    for name in ("uvicorn", "uvicorn.error"):
        lg = logging.getLogger(name)
        lg.handlers, lg.propagate = [handler], False
    log = logging.getLogger(instance_name)
    orig_print = builtins.print
    def json_print(*args, **kwargs):
        if kwargs.get("file") in (None, sys.stdout): log.info(" ".join(str(a) for a in args))
        else: orig_print(*args, **kwargs)
    builtins.print = json_print
    return log

def setup_tracing(instance_name: str):
    if not trace:
        class Dummy:
            def start_as_current_span(self, *a, **k): 
                class S: 
                    def __enter__(self): return self
                    def __exit__(self, *a): pass
                    def set_attribute(self, *a): pass
                return S()
        return Dummy()
    provider = TracerProvider(resource=Resource.create({"service.name": _base_name(instance_name), "service.instance.id": instance_name}))
    provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter(endpoint="http://jaeger:4318/v1/traces")))
    trace.set_tracer_provider(provider)
    set_global_textmap(TraceContextTextMapPropagator())
    return trace.get_tracer(_base_name(instance_name))

def setup_metrics(app):
    if not Counter: return
    req_count = Counter('http_requests_total', 'Total requests', ['method', 'endpoint', 'status'])
    req_lat = Histogram('http_request_duration_seconds', 'Request latency', ['method', 'endpoint'])
    @app.middleware("http")
    async def met_mid(request, call_next):
        import time
        start = time.time()
        resp = await call_next(request)
        req_count.labels(method=request.method, endpoint=request.url.path, status=resp.status_code).inc()
        req_lat.labels(method=request.method, endpoint=request.url.path).observe(time.time() - start)
        return resp
    @app.get("/metrics")
    def metrics():
        from fastapi.responses import Response
        return Response(generate_latest(REGISTRY), media_type="text/plain")