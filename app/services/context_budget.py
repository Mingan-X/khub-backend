"""复用现有保守估算口径，预算超限时在模型请求发出前终止。"""

from fastapi import HTTPException
from langchain_core.messages.utils import count_tokens_approximately


def require_context_budget(messages, context_tokens=12000):
    """保留1000估算token余量；这是输入控制，不是供应商计费分词器。"""
    estimated = count_tokens_approximately(messages, chars_per_token=1.5) if messages else 0
    if estimated > context_tokens - 1000:
        raise HTTPException(413, '本轮上下文超过预算，请减少参考资料或新建会话')
