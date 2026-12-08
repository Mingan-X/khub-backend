"""Redis一次性邮箱凭据：原子冷却/消费，哈希存储，PG仍单独验证业务版本。"""

import hashlib
import hmac
import json
import secrets
from contextlib import asynccontextmanager
from dataclasses import dataclass
from uuid import uuid4

from fastapi import HTTPException
from redis.asyncio import Redis
from redis.backoff import NoBackoff
from redis.asyncio.retry import Retry
from app.core.config import Settings

# 字符串版本比较避免Lua double损失BIGINT精度；所有用户ID也以字符串存储。
NEWER = """
local function newer(a,b)
  a=tostring(a); b=tostring(b)
  if string.len(a) ~= string.len(b) then return string.len(a)>string.len(b) end
  return a>b
end
"""
ISSUE = NEWER + """
local previous=redis.call('GET',KEYS[1])
local data=cjson.decode(ARGV[1])
if previous then
 local p=cjson.decode(previous)
 if newer(p.credentials_version,data.credentials_version) or newer(p.email_version,data.email_version) then return -2 end
end
if redis.call('EXISTS',KEYS[2])==1 then return -1 end
redis.call('SET',KEYS[1],ARGV[1],'EX',ARGV[2])
redis.call('SET',KEYS[2],data.nonce,'EX',ARGV[3])
return 1
"""
ACTIVATION_ISSUE = NEWER + """
local previous=redis.call('GET',KEYS[1])
local data=cjson.decode(ARGV[1])
if previous then
 local p=cjson.decode(previous)
 if newer(p.credentials_version,data.credentials_version) or newer(p.email_version,data.email_version) then return -2 end
end
if redis.call('EXISTS',KEYS[3])==1 then return -1 end
if previous then local p=cjson.decode(previous); redis.call('DEL',p.token_key) end
redis.call('SET',KEYS[1],ARGV[1],'EX',ARGV[2])
redis.call('SET',KEYS[2],ARGV[1],'EX',ARGV[2])
redis.call('SET',KEYS[3],data.nonce,'EX',ARGV[3])
return 1
"""
RESET_CONSUME = """
local raw=redis.call('GET',KEYS[1]); if not raw then return nil end
local data=cjson.decode(raw)
if data.code_hash~=ARGV[1] then
 data.attempts=data.attempts-1
 if data.attempts<=0 then redis.call('DEL',KEYS[1]) else redis.call('SET',KEYS[1],cjson.encode(data),'KEEPTTL') end
 return nil
end
redis.call('DEL',KEYS[1]); return raw
"""
ACTIVATION_CONSUME = """
local raw=redis.call('GET',KEYS[1]); if not raw or raw~=ARGV[1] then return nil end
if redis.call('GET',KEYS[2])~=raw then redis.call('DEL',KEYS[1]); return nil end
redis.call('DEL',KEYS[1],KEYS[2]); return raw
"""
DISCARD = """
local raw=redis.call('GET',KEYS[1]); if not raw then return 0 end
local data=cjson.decode(raw); if data.nonce~=ARGV[1] then return 0 end
redis.call('DEL',KEYS[1])
for i=2,#KEYS do if redis.call('GET',KEYS[i])==raw or redis.call('GET',KEYS[i])==data.nonce then redis.call('DEL',KEYS[i]) end end
return 1
"""
RESERVE_GENERIC = """
if redis.call('SET',KEYS[1],'1','NX','EX',ARGV[1]) then return 1 end
return -1
"""


def normalize_email(value: str) -> str:
    """本项目账号邮箱匹配明确不区分大小写，Pydantic先验证语法。"""
    return str(value).strip().lower()


@dataclass(frozen=True)
class IssuedChallenge:
    secret: str
    key: str
    companions: tuple[str, ...]
    nonce: str


class ChallengeService:
    """在独立Redis命名空间管理一次性邮箱凭据；算法使用标准库HMAC/secrets。"""
    def __init__(self, config: Settings, secret: str):
        """建立异步Redis池，显式零自动重试，所有业务key使用同一hash tag。"""
        self.config, self.secret = config, secret.encode()
        self.prefix = "{" + config.redis_namespace + "}:"
        self.client = Redis(host=config.redis_host, port=config.redis_port, db=config.redis_db,
            password=config.redis_password.get_secret_value() if config.redis_password else None,
            ssl=config.redis_ssl, decode_responses=True, protocol=2, max_connections=16,
            socket_timeout=config.redis_timeout_seconds, socket_connect_timeout=config.redis_timeout_seconds,
            retry=Retry(NoBackoff(), 0))

    def digest(self, purpose: str, value: str) -> str:
        """按用途分离HMAC，验证码与邮箱key的摘要不能跨用途互换。"""
        return hmac.new(self.secret, (purpose + ":" + value).encode(), hashlib.sha256).hexdigest()

    def reset_key(self, email: str):
        """邮箱先按项目规范小写，再计算不暴露地址的Redis key。"""
        return self.prefix + "reset:" + self.digest("email-key", normalize_email(email))

    def payload(self, user, purpose, email):
        """记录用户、邮箱、用途和当前版本；ID/版本以字符串避免Lua精度损失。"""
        return {"user_id": str(user.id), "email": normalize_email(email), "purpose": purpose,
                "credentials_version": str(user.credentials_version), "email_version": str(user.email_version),
                "nonce": str(uuid4())}

    async def run(self, script: str, keys: list[str], *args):
        """执行短原子业务脚本，返回脚本结果；异常503且不重试未知写结果。"""
        if not self.config.redis_enabled:
            raise HTTPException(503, "邮箱凭据服务未启用")
        try:
            return await self.client.eval(script, len(keys), *keys, *args)
        except Exception:
            # 不盲目重试写操作：响应丢失时凭据可能已消费。
            raise HTTPException(503, "邮箱凭据操作未确认，请重新发码") from None

    async def issue_reset(self, user):
        """安全随机生成六位码，原子检查冷却并存HMAC/错码预算/版本。"""
        email = normalize_email(user.email)
        key = self.reset_key(email)
        code = f"{secrets.randbelow(1000000):06d}"
        data = self.payload(user, "reset", email)
        data.update(code_hash=self.digest("reset-code", email + ":" + code), attempts=self.config.reset_code_max_attempts)
        result = await self.run(ISSUE, [key, key + ":cooldown"], json.dumps(data, sort_keys=True),
            self.config.reset_code_ttl_seconds, self.config.email_cooldown_seconds)
        self.check_issue(result)
        return IssuedChallenge(code, key, (key + ":cooldown",), data["nonce"])

    async def issue_activation(self, user, email, purpose):
        """生成256位随机令牌，只存摘要；原子替换当前用户令牌并拒绝旧版本。"""
        token = secrets.token_urlsafe(32)
        key = self.prefix + "activation:" + hashlib.sha256(token.encode()).hexdigest()
        pointer = self.prefix + "activation-user:" + str(user.id)
        data = self.payload(user, purpose, email)
        data["token_key"] = key
        result = await self.run(ACTIVATION_ISSUE, [pointer, key, pointer + ":cooldown"],
            json.dumps(data, sort_keys=True), self.config.activation_ttl_seconds, self.config.email_cooldown_seconds)
        self.check_issue(result)
        return IssuedChallenge(token, key, (pointer, pointer + ":cooldown"), data["nonce"])

    @staticmethod
    def check_issue(result):
        """发码脚本1成功，冷却429，过时版本409。"""
        if result == -1:
            raise HTTPException(429, "邮件已请求，请在冷却后重试", headers={"Retry-After": "60"})
        if result != 1:
            raise HTTPException(409, "邮箱或凭据版本已变化，请重新请求")

    async def discard(self, issued):
        """只删当前nonce；迟到的SMTP失败不能删除后来发出的新凭据。"""
        await self.run(DISCARD, [issued.key, *issued.companions], issued.nonce)

    async def reserve_generic(self, username):
        """没有可发激活邮件的账号也执行冷却，避免重复请求直接泄露存在性。"""
        key = self.prefix + "activation-generic:" + self.digest("activation-username", username)
        self.check_issue(await self.run(RESERVE_GENERIC, [key], self.config.email_cooldown_seconds))

    async def consume_reset(self, email: str, code: str):
        """原子比较验证码/扣除错码次数/单次消费，成功返回版本绑定记录。"""
        email = normalize_email(email)
        raw = await self.run(RESET_CONSUME, [self.reset_key(email)], self.digest("reset-code", email + ":" + code))
        if not raw:
            raise HTTPException(400, "验证码错误、已使用或已过期")
        return json.loads(raw)

    async def consume_activation(self, token: str):
        """读取摘要记录并原子复核当前用户指针，成功返回已消费绑定。"""
        if not token or len(token) > 256:
            raise HTTPException(400, "激活链接无效或已过期")
        key = self.prefix + "activation:" + hashlib.sha256(token.encode()).hexdigest()
        try:
            raw = await self.client.get(key) if self.config.redis_enabled else None
        except Exception:
            raise HTTPException(503, "邮箱凭据服务不可用") from None
        if not raw:
            raise HTTPException(400, "激活链接无效、已使用或已过期")
        try:
            data = json.loads(raw)
            if not isinstance(data.get("user_id"), str) or not data["user_id"].isdecimal():
                raise ValueError("invalid cache record")
        except (ValueError, TypeError, AttributeError):
            raise HTTPException(503, "邮箱凭据记录不可用") from None
        current = await self.run(ACTIVATION_CONSUME, [key, self.prefix + "activation-user:" + data["user_id"]], raw)
        if not current:
            raise HTTPException(400, "激活链接已失效")
        return data

    async def check(self):
        """只ping，不修改业务key；关闭模式返回disabled。"""
        if not self.config.redis_enabled:
            return {"status": "disabled"}
        try:
            await self.client.ping()
        except Exception:
            raise HTTPException(503, "Redis连接不可用") from None
        return {"status": "ok"}

    async def close(self):
        """关闭异步Redis客户端和其拥有的连接池。"""
        await self.client.aclose()
