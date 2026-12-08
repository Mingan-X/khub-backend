import unittest
from unittest.mock import patch

from pydantic import ValidationError

from app.core.config import Settings
from app.models.document_status import DocumentStatus
from app.pipeline.chunking import ChunkingError, ChunkingService
from app.pipeline.types import PipelineDocument


def service(size=80, overlap=12):
    """构造小预算分块器，不连接外部服务。"""
    return ChunkingService(Settings(
        _env_file=None, mongo_uri="mongodb://localhost",
        rag_chunk_size_chars=size, rag_chunk_overlap_chars=overlap,
    ))


def document(content, **fields):
    """生成测试输入，保留真实消息 ID 和文档状态类型。"""
    return PipelineDocument(id="123", title="Policy", content=content,
                            status=DocumentStatus.Published, **fields)


class ChunkingTests(unittest.TestCase):
    """验证最终预算、上下文、源内容和稳定元数据。"""

    def test_empty_content_returns_no_chunks(self):
        """空白输入没有可索引内容。"""
        for text in ("", " \n\t"):
            self.assertEqual(service().chunk(document(text)), [])

    def test_title_prefix_is_included_in_final_budget(self):
        """标题占用预算后，所有块仍在上限内并保持章节信息。"""
        chunks = service().chunk(document("## 账号申请\n\n" + "账号开通需要审批。" * 40))
        self.assertGreater(len(chunks), 1)
        for chunk in chunks:
            self.assertLessEqual(len(chunk.content), 80)
            self.assertEqual(chunk.heading, "账号申请")
            self.assertTrue(chunk.content.startswith("## 账号申请\n\n"))

    def test_heading_changes_do_not_leak_previous_section(self):
        """不同章节的内容使用各自的标题上下文。"""
        chunks = service().chunk(document("前言\n\n# 开通\n\n申请账号。\n\n## 关闭\n\n注销账号。"))
        self.assertEqual([chunk.heading for chunk in chunks], [None, "开通", "关闭"])
        self.assertNotIn("申请账号", chunks[-1].content)

    def test_fenced_code_comments_are_not_headings(self):
        """不同围栏内的#是代码内容，并保留代码缩进。"""
        for fence in ("```", "````", "~~~"):
            text = f"# Real\n\n{fence}python\n# fake heading\ndef f():\n    return 1\n{fence}\n"
            chunks = service(256, 16).chunk(document(text))
            self.assertEqual([chunk.heading for chunk in chunks], ["Real"])
            self.assertIn("# fake heading", chunks[0].content)
            self.assertIn("    return 1", chunks[0].content)

    def test_nested_headings_do_not_become_global_sections(self):
        """引用、列表和缩进代码里的标题不改变顶层章节。"""
        text = "# Real\n\n> ## Quote\n\n- item\n  # List heading\n\n    # code comment\n"
        chunks = service(256, 16).chunk(document(text))
        self.assertEqual([chunk.heading for chunk in chunks], ["Real"])
        self.assertIn("    # code comment", chunks[0].content)

    def test_crlf_and_heading_at_end_are_supported(self):
        """CRLF位置计算和没有最后换行的标题不丢失。"""
        chunks = service().chunk(document("   ## 标题 ###\r\n\r\n内容\r\n\r\n# 结尾"))
        self.assertEqual([chunk.heading for chunk in chunks], ["标题", "结尾"])
        self.assertEqual(chunks[-1].content, "# 结尾")

    def test_regular_words_are_not_lost(self):
        """递归切分后的块覆盖每个可完整放入预算的测试词。"""
        words = [f"word{i:03d}" for i in range(80)]
        text = " ".join(words)
        chunks = service(40, 8).chunk(document(text))
        for word in words:
            self.assertTrue(any(word in chunk.content for chunk in chunks), word)
        self.assertTrue(all(len(chunk.content) <= 40 for chunk in chunks))

    def test_stable_ids_and_document_metadata(self):
        """同一输入ID稳定，不同文档ID分离，块顺序与总数一致。"""
        source = document("# Policy\n\n" + "审批流程 " * 60, team_id="8", category_id="2", author_id="7")
        chunker = service()
        first, second = chunker.chunk(source), chunker.chunk(source)
        self.assertEqual(first, second)
        other = chunker.chunk(source.model_copy(update={"id": "124"}))
        self.assertTrue({c.chunk_id for c in first}.isdisjoint(c.chunk_id for c in other))
        self.assertEqual([c.chunk_index for c in first], list(range(len(first))))
        self.assertEqual(len({c.chunk_id for c in first}), len(first))
        for chunk in first:
            self.assertEqual(chunk.total_chunks, len(first))
            self.assertEqual((chunk.team_id, chunk.category_id, chunk.author_id), ("8", "2", "7"))
            self.assertEqual(chunk.doc_status, DocumentStatus.Published)
            self.assertIsNone(chunk.embedding)
        self.assertEqual(first[0].model_dump(by_alias=True)["documentId"], "123")

    def test_chunk_id_is_not_a_content_version(self):
        """文档与位置相同时，正文修改不意味着块ID必须改变。"""
        chunker = service()
        first = chunker.chunk(document("# Title\n\nold content"))[0]
        second = chunker.chunk(document("# Title\n\nnew content"))[0]
        self.assertEqual(first.chunk_id, second.chunk_id)
        self.assertNotEqual(first.content, second.content)

    def test_source_and_resource_reference_remain_unchanged(self):
        """输入不改写，短图片资源引用仍在输出中，不生成签名。"""
        text = "# Images\n\n![logo](asset://" + "a" * 32 + ")\n\n<table><tr><td>Value</td></tr></table>"
        source = document(text)
        chunks = service(256, 16).chunk(source)
        self.assertEqual(source.content, text)
        self.assertIn("asset://" + "a" * 32, chunks[0].content)
        self.assertIn("<table>", chunks[0].content)
        self.assertNotIn("X-Amz-Signature", chunks[0].content)

    def test_invalid_settings_and_document_id_are_rejected(self):
        """配置非法或文档ID越界在开始切分前拒绝。"""
        for size, overlap in ((0, 0), (10, 10), (10, -1)):
            with self.assertRaises(ValidationError):
                service(size, overlap)
        for value in ("0", "01", "-1", str(2**63)):
            with self.assertRaises(ValidationError):
                PipelineDocument(id=value, title="Test", content="Text", status=0)

    def test_title_and_resource_limits_fail_explicitly(self):
        """标题装不下或超过资源边界时，不静默截断。"""
        with self.assertRaises(ChunkingError):
            service(12, 0).chunk(document("# " + "x" * 20 + "\n\nbody"))
        with self.assertRaises(ChunkingError):
            service().chunk(document("x" * (4 * 1024 * 1024 + 1)))
        with patch("app.pipeline.chunking.MAX_CHUNKS", 2):
            with self.assertRaises(ChunkingError):
                service(8, 0).chunk(document("one two three four five six seven"))


if __name__ == "__main__":
    unittest.main()
