"""模型与工具内容追踪，异常隔离与凭据脱敏；不改变业务调用/返回和SSE。

不安装全局自动instrumentation，不记录原始HTTP头/身份对象/异常堆栈。
显式handle让内部空Context调用保持SSE隔离，同时由父任务记录其输入输出。
"""
import asyncio
import functools
import hashlib
import hmac
import json
import logging
import re
import threading
from contextlib import contextmanager
from contextvars import ContextVar

logger = logging.getLogger(__name__)
current_span = ContextVar('kh_trace_span', default=None)


def message_data(messages):
    """只选业务所需的模型内容，避免把SDK响应头、请求对象和客户端凭据整体序列化。"""
    result = []
    for m in messages:
        row = {'role': getattr(m, 'type', 'unknown'), 'content': getattr(m, 'content', '')}
        if getattr(m, 'tool_calls', None): row['tool_calls'] = m.tool_calls
        if getattr(m, 'tool_call_id', None): row['tool_call_id'] = m.tool_call_id
        reasoning = getattr(m, 'additional_kwargs', {}).get('reasoning_content')
        if isinstance(reasoning, str) and reasoning: row['reasoning_content'] = reasoning
        result.append(row)
    return result


def usage_data(value):
    """只用供应商返回的整数用量；不把嵌套details或字符估算冒充费用。"""
    return {k:v for k,v in value.items() if type(v) is int and v>=0} if isinstance(value,dict) else None


class TraceSpan:
    """SDK操作失败只降低观测完整性，不能吞业务异常或重放请求。"""
    def __init__(self, owner, span=None): self.owner, self.span = owner, span

    def update(self, **fields):
        if self.span:
            try: self.span.update(**{key: self.owner.clean(value) for key, value in fields.items()})
            except Exception: self.owner.failures += 1

    def end(self):
        if self.span:
            try: self.span.end()
            except Exception: self.owner.failures += 1


class TraceService:
    """每进程一个SDK实例，默认关闭；独立provider防止捕获其它服务的span。"""
    def __init__(self, config, *, exporter=None, allow_experiments=False):
        self.config, self.client, self.provider = config, None, None
        self.failures = 0
        self.secret_values = tuple(sorted({v.get_secret_value() for v in config.__dict__.values()
            if hasattr(v, 'get_secret_value') and len(v.get_secret_value()) >= 8}, key=len, reverse=True))
        if not config.langfuse_enabled: return
        try:
            from langfuse import Langfuse
            from opentelemetry.sdk.trace import TracerProvider
            from opentelemetry.sdk.resources import Resource
            self.provider = TracerProvider(resource=Resource({'service.name': 'knowledge-hub-backend'}), shutdown_on_exit=False)
            self.client = Langfuse(public_key=config.langfuse_public_key.get_secret_value(),
                secret_key=config.langfuse_secret_key.get_secret_value(), base_url=config.langfuse_base_url,
                timeout=config.langfuse_timeout_seconds, tracer_provider=self.provider, span_exporter=exporter,
                mask=lambda data, **_: self.clean(data), mask_otel_spans=self.mask_spans,
                should_export_span=lambda s: (s.name.startswith('kh.') or allow_experiments) and not s.events,
                flush_at=32, flush_interval=1, environment=config.langfuse_environment, release='knowledge-hub-v19')
        except Exception:
            self.failures += 1
            logger.warning('Langfuse initialization failed; chat remains available')

    def clean(self, value, depth=0):
        """保留内容而非metadata-only；遮蔽凭据，明确截断极端大小，不能保证识别所有业务敏感词。"""
        if depth > 20: return '[DEPTH_LIMIT]'
        if hasattr(value, 'get_secret_value'): return '[REDACTED]'
        if isinstance(value, dict):
            return {str(k): '[REDACTED]' if re.search(r'(?i)(authorization|password|api[_-]?key|access[_-]?token|refresh[_-]?token|secret)', str(k))
                    else self.clean(v, depth+1) for k, v in list(value.items())[:500]}
        if isinstance(value, (list, tuple)): return [self.clean(v, depth+1) for v in value[:500]]
        if isinstance(value, str):
            for secret in self.secret_values: value = value.replace(secret, '[REDACTED]')
            value = re.sub(r'\beyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+', '[REDACTED]', value)
            value = re.sub(r'(?i)\bBearer\s+[\w.\-]+|\bsk-[a-zA-Z0-9_-]{12,}', '[REDACTED]', value)
            value = re.sub(r'(?i)((?:password|api[_-]?key|密码)\s*[:=]\s*)[^\s,;"}]+', r'\1[REDACTED]', value)
            value = re.sub(r'data:[^;\s]+;base64,[A-Za-z0-9+/=]+', '[BINARY_OMITTED]', value)
            return value if len(value) <= 100000 else value[:100000] + '[TRUNCATED]'
        return value if value is None or isinstance(value, (bool, int, float)) else type(value).__name__

    def mask_spans(self, *, params):
        from langfuse.types import MaskOtelSpansResult, OtelSpanPatch
        return MaskOtelSpansResult(span_patches={ident: OtelSpanPatch(
            set_attributes={k: self.clean(v) for k, v in span.attributes.items()}) for ident, span in params.spans.items()})

    def identity(self, value):
        if value is None or not self.config.langfuse_secret_key: return None
        return hmac.new(self.config.langfuse_secret_key.get_secret_value().encode(), str(value).encode(), hashlib.sha256).hexdigest()[:24]

    @contextmanager
    def span(self, name, *, input=None, kind='span', model=None, metadata=None, parent=None):
        parent = parent or current_span.get()
        handle = TraceSpan(self)
        if self.client:
            try:
                factory = parent.span.start_observation if parent and parent.span and parent.owner is self else self.client.start_observation
                handle.span = factory(name='kh.'+name, as_type=kind, input=self.clean(input), model=model,
                                      metadata=self.clean(metadata or {}))
            except Exception: self.failures += 1
        token = current_span.set(handle)
        try:
            yield handle
        except BaseException as exc:
            handle.update(level='ERROR', status_message=type(exc).__name__)
            raise
        finally:
            current_span.reset(token); handle.end()

    async def close(self):
        """SDK同步flush在线程内执行；最多等待配置秒数，不把阻塞清理挂在回答路径。"""
        if self.client is None: return
        done = threading.Event()
        def stop():
            try:
                self.client.shutdown()
                if self.provider: self.provider.shutdown()
            except Exception: self.failures += 1
            finally: done.set()
        thread = threading.Thread(target=stop, name='kh-tracing-shutdown', daemon=True); thread.start()
        deadline = asyncio.get_running_loop().time() + self.config.langfuse_shutdown_seconds
        while not done.is_set() and asyncio.get_running_loop().time() < deadline: await asyncio.sleep(.05)
        if not done.is_set():
            self.failures += 1
            logger.warning('Langfuse shutdown budget exceeded; remaining telemetry may be lost')


@contextmanager
def observation(name, *, input=None, kind='span', model=None):
    """只在明确根span中启用；可传给内部隔离调用的外层，不继承SSE callbacks。"""
    parent = current_span.get()
    if parent:
        with parent.owner.span(name, input=input, kind=kind, model=model, parent=parent) as span: yield span
    else:
        yield TraceSpan(None)


def observed_tool(name):
    """记录实际工具尝试/结果/异常；eval capture与云追踪互相独立。"""
    def decorate(fn):
        @functools.wraps(fn)
        async def wrapped(self, *args, **kwargs):
            from app.evaluation.capture import active_capture
            capture = active_capture.get()
            entry = capture.tool_start(name, args, kwargs) if capture else None
            with observation(name, input={'args': args, 'kwargs': kwargs}, kind='tool') as span:
                try:
                    result = await fn(self, *args, **kwargs)
                    span.update(output=result)
                    if capture: capture.tool_end(entry, result=result)
                    return result
                except BaseException as exc:
                    if capture: capture.tool_end(entry, error=type(exc).__name__)
                    raise
        return wrapped
    return decorate
