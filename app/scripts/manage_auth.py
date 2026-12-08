"""显式本机账号/角色管理；不提供公开密码账号，不重置已有密码。"""

import argparse
import asyncio
import getpass

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from app.core.db import SessionLocal, engine
from app.core.security import PasswordService
from app.core.config import settings
from app.models.auth import User, Role, UserRole
from app.schemas.auth import RegisterRequest
from app.services.auth import AuthService
from app.core.snowflake import next_snowflake_id_async


async def manage(username: str, role_code: str):
    """新用户使用隐藏密码输入；已有用户只增加指定角色，不复活禁用账号。"""
    engine.echo = False
    try:
        async with SessionLocal() as db:
            existing = (await db.scalars(select(User).where(User.username == username, User.deleted.is_(False)))).one_or_none()
        if existing is None:
            password = getpass.getpass("新账号密码（12～128字符）：")
            if password != getpass.getpass("再次输入密码："):
                raise ValueError("两次密码不一致")
            request = RegisterRequest(username=username, password=password)
            encoded = await PasswordService(settings.password_hash_concurrency).hash(request.password.get_secret_value())
            user_id = await next_snowflake_id_async()
        else:
            if existing.status != 1:
                raise ValueError("账号已禁用；本命令不重新启用账号")
            user_id, encoded = existing.id, None
        async with SessionLocal() as db, db.begin():
            role = (await db.scalars(select(Role).where(Role.code == role_code, Role.status == 1))).one_or_none()
            if role is None:
                raise ValueError("角色不存在或已停用，请先检查迁移")
            if encoded is not None:
                db.add(User(id=user_id, username=username, password_hash=encoded))
                await db.flush()
            await db.execute(insert(UserRole).values(user_id=user_id, role_id=role.id).on_conflict_do_nothing())
        print(f"User {user_id}: role assigned; no password/token printed")
    finally:
        await engine.dispose()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run", action="store_true")
    parser.add_argument("--username")
    parser.add_argument("--role", choices=["ROLE_ADMIN", "ROLE_REVIEWER", "ROLE_USER"], default="ROLE_ADMIN")
    args = parser.parse_args()
    if args.run:
        if not args.username:
            parser.error("--run requires --username")
        asyncio.run(manage(args.username, args.role))
    else:
        parser.print_help()
