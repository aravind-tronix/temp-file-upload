# temp-file-upload
Can we write a framework around it like  orchestration  where it captures each and every step. Example execution of filter, what it filtered, action what it executed time taken for each one. 
If errors, capture error on which stage with why

Basically we are currently executing cloud custodian guardrails on aws lambda


Short answer: yes, and Custodian is actually built for this — it already has the instrumentation seams you want. The trap most people fall into is monkeypatching when there are real extension points. Let me confirm the current internals before I hand you a design, since these are version-sensitive.Architected multi-layer instrumentation strategy for Lambda step tracingArchitected multi-layer instrumentation strategy for Lambda step tracingYes — and the good news is you don't have to monkeypatch your way there. Custodian already exposes the exact seams for this. Here's the map of where execution actually happens and where to hook in.
The three seams
1. The tracer (native, pluggable). Every policy run executes inside with self.ctx:, and the execution context holds a tracer. It's a plugin registry — NullTracer is the default, XrayTracer is the X-Ray one. The interface is tiny: __enter__/__exit__ wrap the whole policy, and subsegment(name) wraps each stage. You register your own under tracer_outputs and you get stage-level timing + error attribution for free.
2. The filter/action registries (where "what it filtered" lives). The tracer gives you timing per stage but not semantics (how many resources each filter dropped, what an action touched). For that you wrap the .process() method of each registered filter/action class. Every execution mode — pull, cloudtrail, periodic, config-rule — funnels through resource_manager.filter_resources() and the action loop, so wrapping at the registry catches everything regardless of how your Lambda is triggered.
3. What c7n already writes. Each run already drops a metadata.json (and resources.json) to your blob output with policy name, resource count, metrics, and execution stats. Don't reinvent the per-run envelope — read that. The gap it doesn't fill is per-filter / per-action granularity, which is exactly seam #2.
My recommendation: make the registry wrap the workhorse (works in every mode, needs zero config wiring) and use the tracer as a clean per-run envelope. Reason below.
The workhorse: instrument filters + actions
python# c7n_obs/instrument.py
import functools, json, logging, time
from c7n.provider import clouds

slog = logging.getLogger("custodian.obs.step")
_WRAPPED = set()

def _wrap(cls, kind):
    # only wrap classes that define their own process (concrete behavior)
    if id(cls) in _WRAPPED or "process" not in cls.__dict__:
        return
    orig = cls.process

    @functools.wraps(orig)
    def process(self, *args, **kwargs):           # signature-agnostic:
        resources = args[0] if args else kwargs.get("resources", [])
        n_in, start, err, out = len(resources), time.time(), None, resources
        try:
            out = orig(self, *args, **kwargs)
            return out
        except Exception as e:
            err = repr(e)
            raise
        finally:
            mgr = getattr(self, "manager", None)
            n_out = len(out) if out is not None else 0
            slog.info(json.dumps({
                "execution_id": getattr(getattr(mgr, "ctx", None), "execution_id", None),
                "policy": getattr(getattr(mgr, "ctx", None), "policy", None) and mgr.ctx.policy.name,
                "stage": kind,
                "type": getattr(self, "type", cls.__name__),
                "in": n_in,
                "out": n_out if kind == "filter" else n_in,
                "matched": (n_in - n_out) if kind == "filter" else None,
                "duration_ms": round((time.time() - start) * 1000, 2),
                "error": err,
            }))
    cls.process = process
    _WRAPPED.add(id(cls))

def install(provider="aws"):
    prov = clouds.get(provider)
    for rcls in prov.resources.values():
        for fcls in set(rcls.filter_registry.values()):
            _wrap(fcls, "filter")
        for acls in set(rcls.action_registry.values()):
            _wrap(acls, "action")
Filters and actions have slightly different process signatures (filters take (resources, event), actions take (resources)), which is why the wrapper is *args-based. Call install() once at cold start.
The envelope: a structured tracer
python# c7n_obs/tracer.py
import contextlib, json, logging, time
from c7n.output import tracer_outputs

slog = logging.getLogger("custodian.obs.run")

@tracer_outputs.register("structured")
class StructuredTracer:
    def __init__(self, ctx, config=None):
        self.ctx, self.config = ctx, config or {}
        self.segments, self._stack = [], []

    def __enter__(self):
        self.start = time.time()
        return self

    def __exit__(self, exc_type=None, exc_value=None, exc_tb=None):
        slog.info(json.dumps({
            "policy": self.ctx.policy.name,
            "execution_id": self.ctx.execution_id,
            "duration_ms": round((time.time() - self.start) * 1000, 2),
            "segments": self.segments,
            "failed": exc_type is not None,
            "error_stage": self._stack[-1] if (exc_type and self._stack) else None,
            "error_type": exc_type.__name__ if exc_type else None,
            "error_msg": str(exc_value) if exc_value else None,
        }))
        return False  # never suppress

    @contextlib.contextmanager
    def subsegment(self, name):
        self._stack.append(name); start, err = time.time(), None
        try:
            yield self
        except Exception as e:
            err = repr(e); raise
        finally:
            self.segments.append({"stage": name,
                "duration_ms": round((time.time() - start) * 1000, 2), "error": err})
            self._stack.pop()
Wiring on Lambda + the gotchas

Registration ordering. Both modules must import (and install() must run) before policies load. In the c7n-generated Lambda package, add a tiny bootstrap imported at the top of the handler, or ship them in a layer and import in custodian_policy.py.
Tracer selection differs by mode. On CLI you'd pick it with --trace structured://. In Lambda mode the tracer comes from the execution config, not a flag — wiring it is fiddlier and version-dependent. This is the main reason I'd lean on the registry wrap as primary: it needs no selection mechanism at all. Treat the tracer as a nice-to-have once you confirm how your deployment passes trace config.
__call__-only filters. A few lightweight filters implement __call__ and inherit the base Filter.process. Those won't have process in __dict__, so they slip past the wrapper. If you need them too, also wrap c7n.filters.core.Filter.process once (it's the fallback that runs __call__ over the set).
Shared classes. The same filter class is registered under many resource types, hence the id(cls) idempotency guard — wrap each class once.
Threading. Resource fetching uses thread pools, but filter/action .process() runs on the main thread over the full set, so your timings and counts are clean. (X-Ray's own thread-local juggling is already handled inside c7n's XrayContext.)

Sink
Everything above just emits JSON to dedicated loggers, which Lambda ships to CloudWatch Logs. From there your realistic options:

CloudWatch Logs Insights — zero infra, query by execution_id to reconstruct a full run. Good enough to start.
Subscription filter → Firehose → S3 → Athena — if you want durable, queryable step history across runs.
DynamoDB, one item per step keyed (execution_id, seq) — if this is feeding a live orchestration/console view rather than analytics.

The execution_id is your correlation key tying every step record back to the run envelope.
One thing that'll shape the build: is this primarily for post-hoc debugging/audit (Logs Insights or Athena is the cheap answer), or are you feeding a live dashboard / orchestration UI that needs each step as it happens (then DynamoDB or an event stream)? Tell me which and I'll tighten the sink side and the Lambda bootstrap into something you can drop in.
