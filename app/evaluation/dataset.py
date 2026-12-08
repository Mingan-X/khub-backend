"""默认九题回归数据集；知识库用例运行前必须绑定当前身份可见的资料快照。"""
from app.evaluation.models import Case, Dataset, Expected


def default_dataset():
    rows = [
        ('chitchat-hello', 'routing', '你好', dict(intent='chitchat', forbid_retrieve=True, forbid_graph=True, forbid_web=True, judge_groundedness=False)),
        ('kb-travel-signoff', 'kb-hit', '出差预估费用超过五千谁还要加签？', dict(intent='kb', require_retrieve=True, forbid_web=True, relevant_titles=['差旅'], key_points=['张敏', '加签'])),
        ('kb-overtime-meal', 'rewrite', '加班餐补怎么报、标准是多少？', dict(intent='kb', require_retrieve=True, forbid_web=True, expect_rewrite=True, relevant_titles=[])),
        ('kb-annual-party', 'kb-empty', '公司年会抽奖规则是什么？', dict(intent='kb', require_retrieve=True, forbid_web=True, expect_refusal=True, relevant_titles=[])),
        ('web-fx', 'web', '今天人民币兑美元汇率', dict(intent='web', require_web=True, forbid_retrieve=True, forbid_graph=True, judge_groundedness=False)),
        ('kb-vpn-account', 'kb-hit', 'VPN 连不上先查什么，账号开通找谁？', dict(intent='kb', require_retrieve=True, forbid_web=True, relevant_titles=['信息安全'], key_points=['张伟'])),
        ('kb-release-window', 'kb-hit', '知识库上线怎么做灰度？谁负责窗口？', dict(intent='kb', require_retrieve=True, forbid_web=True, relevant_titles=['生产环境变更', '发布'], key_points=['李明'], must_not_contain=['王芳'])),
        ('kb-intern-defense', 'kb-empty', '实习生转正答辩要交哪些材料？', dict(intent='kb', require_retrieve=True, forbid_web=True, expect_refusal=True, relevant_titles=[])),
        ('kb-not-profile', 'routing', '预算审核员属于哪个部门', dict(intent='kb', require_retrieve=True, forbid_web=True)),
    ]
    return Dataset(name='knowledge-base-regression', cases=[Case(id=i, suite=s, question=q, expected=Expected(**e)) for i,s,q,e in rows])
