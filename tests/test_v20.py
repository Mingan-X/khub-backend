"""V20完整证据、原文件流与取消/边界行为；不请求外部供应商。"""
import asyncio
import json
import threading
from dataclasses import replace
import unittest
from io import BytesIO
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import httpx
from fastapi import HTTPException
from langchain_core.messages import HumanMessage
from starlette.datastructures import UploadFile

from app.parsers.upload_source import UploadSource, file_work, TRANSFER_BYTES, TEXT_FILE_BYTES
from app.parsers.file import parse_uploaded_file, FileParseError
from app.parsers.mineru import MineruClient
from app.services.ai_chat import RagService, messages
from app.services.agentic_retrieval import isolated_text, summaries
from app.services.hybrid_retrieval import RetrievalResult
from app.evaluation.capture import EvalCapture, active_capture
from app.evaluation.scoring import judge_scores
from app.evaluation.models import Case, Expected
from app.storage.s3 import S3Storage
from app.api import documents
from test_upload_formats import CloudProbe, make_settings
from test_v11 import fixture, actor, config
from test_v17 import make_turn


class UploadTests(unittest.IsolatedAsyncioTestCase):
    async def test_large_cloud_source_streams_exact_length_without_auth_or_content_type(self):
        value = b'x' * (3 * 1024 * 1024 + 7)
        class File(BytesIO):
            def read(self, size=-1):
                assert 0 < size <= TRANSFER_BYTES
                return super().read(size)
        probe = CloudProbe()
        async def transport(request):
            if request.method == 'PUT':
                self.assertEqual(request.headers['content-length'], str(len(value)))
                self.assertEqual(await request.aread(), value)
            return await probe.handle(request)
        with File(value) as source:
            async with httpx.AsyncClient(transport=httpx.MockTransport(transport)) as http:
                parsed = await parse_uploaded_file('large.pdf', await UploadSource.inspect(source), MineruClient(make_settings(), http))
                self.assertEqual(parsed.file_size, len(value))
                self.assertEqual(parsed.content, '# Converted\n')

    async def test_text_stream_preserves_source_and_never_calls_cloud(self):
        cloud = SimpleNamespace(parse_file=AsyncMock())
        with BytesIO(b'\xef\xbb\xbf# Heading\n\n$x^2$\n') as f:
            result = await parse_uploaded_file('sample.md', await UploadSource.inspect(f), cloud)
        self.assertEqual(result.content, '# Heading\n\n$x^2$\n')
        with self.assertRaises(FileParseError):
            await parse_uploaded_file('large.md', UploadSource(BytesIO(), TEXT_FILE_BYTES + 1), cloud)
        cloud.parse_file.assert_not_awaited()

    async def test_s3_rewinds_file_and_passes_file_handle_not_bytes(self):
        with BytesIO(b'original') as f:
            source = await UploadSource.inspect(f)
            f.seek(5)
            service = object.__new__(S3Storage)
            service.bucket = 'private'
            def put(**kwargs):
                self.assertIs(kwargs['Body'], f)
                self.assertEqual(kwargs['ContentLength'], 8)
                self.assertEqual(kwargs['Body'].read(), b'original')
            service.client = SimpleNamespace(put_object=Mock(side_effect=put))
            key = await service.upload_bytes(source, filename='../../a.pdf')
            self.assertTrue(key.endswith('.pdf'))
            self.assertFalse(f.closed)

    async def test_cancel_waits_for_worker_before_file_can_close(self):
        entered, release = threading.Event(), threading.Event()
        def slow():
            entered.set()
            release.wait(3)
            return True
        task = asyncio.create_task(file_work(slow))
        await asyncio.to_thread(entered.wait, 2)
        task.cancel()
        await asyncio.sleep(.02)
        self.assertFalse(task.done())
        release.set()
        with self.assertRaises(asyncio.CancelledError): await task

    async def test_route_busy_oversize_and_cancel_close_files_release_slot(self):
        entered, release = asyncio.Event(), asyncio.Event()
        async def save(*args, **kwargs):
            entered.set(); await release.wait()
        def payload(size):
            return SimpleNamespace(file=UploadFile(BytesIO(b'x' * size), filename='sample.pdf'))
        first, second, third = payload(8), payload(8), payload(17)
        async def call(value):
            return await documents.upload_and_parse_document(value, actor(), None, None, None, None)
        with patch.object(documents, '_upload_slot', asyncio.Lock()), patch.object(documents, 'MAX_UPLOAD_BYTES', 16), patch.object(documents, 'upload_file_document', new=AsyncMock(side_effect=save)) as upload:
            task = asyncio.create_task(call(first)); await entered.wait()
            with self.assertRaises(HTTPException) as busy: await call(second)
            self.assertEqual(busy.exception.status_code, 429)
            self.assertTrue(second.file.file.closed)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError): await task
            self.assertTrue(first.file.file.closed)
            self.assertFalse(documents._upload_slot.locked())
            with self.assertRaises(HTTPException) as big: await call(third)
            self.assertEqual(big.exception.status_code, 413)
            self.assertTrue(third.file.file.closed)
            upload.assert_awaited_once()


class EvidenceTests(unittest.IsolatedAsyncioTestCase):
    async def test_judge_receives_complete_tail_evidence(self):
        content = '前言' * 450 + '上限4321元'
        case = Case(id='tail', suite='v20', question='上限？', expected=Expected(intent='kb', judge_groundedness=True))
        output = {'status':'completed', 'question':'上限？', 'answer':'4321元[1]',
                  'retrievals':[{'graded_hits':[{'content':content}]}], 'graph':[], 'web':[]}
        invoke = AsyncMock(return_value='{"verdict":"supported","comment":"尾部证据一致"}')
        with patch('app.evaluation.scoring.isolated_text', new=invoke):
            scores = await judge_scores(case, output, EvalCapture('tail','上限？'), None, enabled=True)
        body = json.loads(invoke.await_args.args[2][-1].content)
        self.assertEqual(body['evidence']['knowledge'][0]['content'], content)
        self.assertEqual(next(s['value'] for s in scores if s['name']=='groundedness'), 1)

    async def test_grade_answer_and_evaluation_keep_tail_evidence(self):
        row = fixture(content='正文' * 475 + '报销上限为4321元。')[3]
        turn = make_turn(hits=[row])
        capture = EvalCapture('v20', '报销上限')
        token = active_capture.set(capture)
        try: await turn.retrieve('报销上限')
        finally: active_capture.reset(token)
        submitted = json.loads(turn.invoke.await_args.args[1][-1].content)
        self.assertTrue(submitted['hits'][0]['content'].endswith('4321元。'))
        self.assertEqual(turn.answer_context()[0]['content'], row.hit.content)
        self.assertEqual(capture.retrievals[0]['graded_hits'][0]['content'], row.hit.content)
        self.assertEqual(json.loads(messages('q', [row])[1].content.split('\n', 1)[1])[0]['content'], row.hit.content)
        self.assertLess(len(turn.sources()[0]['excerpt']), 210)
        self.assertEqual(len(summaries([row] * 8)), 5)

    async def test_grade_and_retry_budget_prevents_any_model_call(self):
        model = SimpleNamespace(ainvoke=AsyncMock())
        answer = SimpleNamespace(configured=True, model=model)
        for purpose in ('grade', 'retry'):
            with self.assertRaises(HTTPException) as error:
                await isolated_text(answer, purpose, [HumanMessage(content='长' * 20000)], 5)
            self.assertEqual(error.exception.status_code, 413)
        model.ainvoke.assert_not_awaited()

    async def test_grade_budget_preserves_unchecked_semantics(self):
        row = fixture()[3]
        row = replace(row, hit=row.hit.model_copy(update={'content': '长' * 20000}))
        turn = make_turn(hits=[row])
        model = SimpleNamespace(ainvoke=AsyncMock())
        turn.invoke = lambda purpose, inputs, timeout: isolated_text(SimpleNamespace(configured=True, model=model), purpose, inputs, timeout)
        result = await turn.retrieve('报销')
        self.assertEqual(result['eval']['reason'], 'unchecked')
        self.assertEqual(len(result['context'][0]['content']), 20000)
        model.ainvoke.assert_not_awaited()

    async def test_plain_answer_budget_stops_before_supplier(self):
        row = fixture()[3]
        row = replace(row, hit=row.hit.model_copy(update={'content': '长' * 20000}))
        retrieval = SimpleNamespace(retrieve=AsyncMock(return_value=RetrievalResult([row], 'hybrid', 'applied', 0)), access=SimpleNamespace(revalidate=AsyncMock()))
        answer = SimpleNamespace(answer=AsyncMock())
        service = RagService(retrieval, answer, config())
        with self.assertRaises(HTTPException) as error:
            await service.run('q', 5, actor(), AsyncMock(return_value=actor()), chat=True)
        self.assertEqual(error.exception.status_code, 413)
        answer.answer.assert_not_awaited()
