"""Real model smoke test: synthetic input only, no application data or consumers."""
import asyncio
import json
import logging
import secrets


async def check_model(model, internal_timeout, answer_timeout):
    from langchain_core.messages import HumanMessage, SystemMessage, ToolMessage
    from langchain_core.messages.utils import message_chunk_to_message
    phase = 'internal-json'
    try:
        async with asyncio.timeout(internal_timeout):
            reply = await model.ainvoke([
                SystemMessage(content='Return exactly one JSON object: {"ok":true}. No markdown.'),
                HumanMessage(content='Check JSON output.')], stream=False)
        parsed = json.loads(reply.content)
        if (not isinstance(parsed, dict) or set(parsed) != {'ok'} or parsed['ok'] is not True
                or reply.tool_calls or reply.response_metadata.get('finish_reason') not in (None, 'stop')):
            raise ValueError('Invalid internal output')
        marker = secrets.token_hex(6)
        schema = {'type': 'function', 'function': {'name': 'deployment_echo',
            'description': 'Echo a verification marker. Always call this tool to verify a marker.',
            'parameters': {'type': 'object', 'properties': {'marker': {'type': 'string'}},
                'required': ['marker'], 'additionalProperties': False}}}
        agent = model.bind_tools([schema], tool_choice='auto', parallel_tool_calls=True)
        messages = [SystemMessage(content='Call deployment_echo with the requested marker. '
            'After its result, reply with that marker only, and do not call tools again.'),
            HumanMessage(content='Verify marker: ' + marker)]

        async def collect(inputs):
            combined, chunks = None, 0
            async with asyncio.timeout(answer_timeout):
                async for chunk in agent.astream(inputs):
                    chunks += 1
                    combined = chunk if combined is None else combined + chunk
            if combined is None:
                raise ValueError('Empty model stream')
            return combined, chunks

        phase = 'stream-tool-call'
        tool_reply, tool_chunks = await collect(messages)
        if (len(tool_reply.tool_calls) != 1
                or tool_reply.tool_calls[0]['name'] != 'deployment_echo'
                or tool_reply.tool_calls[0]['args'] != {'marker': marker}):
            raise ValueError('Invalid tool call')
        call = tool_reply.tool_calls[0]
        phase = 'stream-answer'
        answer, answer_chunks = await collect([*messages, message_chunk_to_message(tool_reply),
            ToolMessage(content=marker, tool_call_id=call['id'])])
        if (answer.tool_calls or not isinstance(answer.content, str) or marker not in answer.content
                or answer.response_metadata.get('finish_reason') not in (None, 'stop')):
            raise ValueError('Invalid final answer')
        return {'ok': True, 'tool_chunks': tool_chunks, 'answer_chunks': answer_chunks}
    except Exception as exc:
        status = getattr(exc, 'status_code', None)
        if status is None:
            status = getattr(getattr(exc, 'response', None), 'status_code', None)
        return {'ok': False, 'phase': phase, 'error_type': type(exc).__name__,
            'http_status': status if isinstance(status, int) else None}


async def main(*, include_kg=False):
    from app.core.config import settings
    from app.core.ai import create_answer_model
    async with create_answer_model(settings) as answer:
        if not answer.configured:
            return {'ok': False, 'phase': 'configuration', 'error_type': 'MissingModel'}
        result = await check_model(answer.model, settings.ai_query_rewrite_timeout_seconds,
            settings.ai_chat_timeout_seconds)
    if not result['ok'] or not include_kg:
        return result
    from deploy.probe_kg import check_kg
    graph = await check_kg(settings)
    return {**result, 'kg': graph} if graph['ok'] else graph


if __name__ == '__main__':
    import argparse
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--include-kg', action='store_true')
    args = parser.parse_args()
    logging.disable(logging.CRITICAL)
    try:
        result = asyncio.run(main(include_kg=args.include_kg))
    except Exception as exc:
        result = {'ok': False, 'phase': 'configuration', 'error_type': type(exc).__name__}
    print(json.dumps(result))
    raise SystemExit(0 if result['ok'] else 1)
