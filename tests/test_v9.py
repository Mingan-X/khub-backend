"""V9契约/边界与真实依赖检查；PG并发/回滚另由独立真实验收覆盖。"""

import unittest
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock
import httpx
from fastapi import FastAPI, Depends, HTTPException
from pydantic import ValidationError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.dialects import postgresql
from app.core.security import Principal, ADMIN, USER
from app.core.permission_catalog import CATALOG, DEFAULT_ROLE_CODES, ADMIN_OPERATION_PERMISSIONS
from app.core.permissions import effective_permission_codes, permission_statement, has_any_permission
from app.api.auth import get_current_user, require_permissions
from app.api.rbac import permissions, teams, bindings
from app.models.rbac import Permission, Team
from app.models.auth import Role
from app.schemas.rbac import (PermissionCreate, PermissionUpdate, PermissionResponse, AssignPermissionIds,
    TeamCreate, TeamUpdate, TeamResponse, MemberIds)
from app.services.hierarchy import validate_parent_map, build_tree
from app.services.permission import PermissionService
from app.services.team import TeamService, member_statement
from app.scripts.migrate_v9 import canonical


def actor(roles=(USER,), codes=()):
    return Principal(123, "tester", None, roles, "sid", permissions=codes)


def permission(permission_id=123, parent=0, status=1):
    now = datetime.now(timezone.utc)
    return Permission(id=permission_id, parent_id=parent, permission_name="Test", permission_code="test:one",
        permission_type=2, menu_url=None, api_url=None, method=None, icon=None, sort=0,
        status=status, created_at=now, updated_at=now, deleted=False)


def database():
    db = MagicMock(spec=AsyncSession)
    db.__aenter__.return_value = db
    db.begin.return_value.__aexit__.return_value = False
    db.scalars.return_value = MagicMock()
    db.execute.return_value = MagicMock()
    return db


class ContractTests(unittest.TestCase):
    def test_strict_permission_type_status(self):
        for values in ({"permissionType": True}, {"permissionType": 4}, {"status": 2}, {"status": "1"}):
            with self.assertRaises(ValidationError):
                PermissionCreate.model_validate({"permissionName":"Test", "permissionCode":"test", "permissionType":2, **values})

    def test_id_precision_and_root_rules(self):
        PermissionCreate(permissionName="Test", permissionCode="test", permissionType=1, parentId="0")
        for value in ("01", "-1", str(2**63), "１２３"):
            with self.assertRaises(ValidationError):
                TeamCreate(teamName="Test", parentId=value)
        with self.assertRaises(ValidationError):
            TeamCreate(teamName="Test", leaderId="0")
        body = PermissionResponse.model_validate(permission(4000000000000000001)).model_dump(mode="json", by_alias=True)
        self.assertEqual(body["id"], "4000000000000000001")
        self.assertEqual(body["parentId"], "0")

    def test_nullable_vs_required_patch(self):
        PermissionUpdate(menuUrl=None, apiUrl=None)
        TeamUpdate(leaderId=None, description=None)
        for values in ({"permissionName":None}, {"status":None}, {"parentId":None}):
            with self.assertRaises(ValidationError):
                PermissionUpdate.model_validate(values)
        with self.assertRaises(ValidationError):
            TeamUpdate(teamName=None)

    def test_field_lengths_names_and_method(self):
        for values in ({"permissionName":" "}, {"permissionCode":"x"*101}, {"method":"BAD"}):
            with self.assertRaises(ValidationError):
                PermissionCreate.model_validate({"permissionName":"Test", "permissionCode":"test", "permissionType":2, **values})
        self.assertEqual(PermissionUpdate(method="patch").method, "PATCH")

    def test_id_lists_deduplicate_and_keep_array_contract(self):
        self.assertEqual(AssignPermissionIds(permissionIds=["123", "123"]).permission_ids, ["123"])
        self.assertEqual(MemberIds.model_validate(["123", "123"]).root, ["123"])
        self.assertEqual(MemberIds.model_validate([]).root, [])
        with self.assertRaises(ValidationError):
            MemberIds.model_validate({"userIds":["123"]})
        with self.assertRaises(ValidationError):
            AssignPermissionIds(permissionIds=["0"])

    def test_assignment_and_team_cannot_spoof_identity(self):
        for model, values in ((AssignPermissionIds, {"permissionIds":[],"userId":"123"}),
                              (TeamCreate, {"teamName":"Test","memberRole":"leader"})):
            with self.assertRaises(ValidationError):
                model.model_validate(values)

    def test_catalog_exact_counts_and_relationships(self):
        self.assertEqual(len(CATALOG), 17)
        self.assertEqual(len({row[3] for row in CATALOG}), 17)
        self.assertEqual(sum(len(v) for v in DEFAULT_ROLE_CODES.values()), 8)
        self.assertEqual(len(ADMIN_OPERATION_PERMISSIONS), 19)

    def test_sql_permissions_filters_both_sources_and_disabled_role(self):
        sql = str(permission_statement(123).compile(dialect=postgresql.dialect()))
        self.assertIn(" UNION ", sql)
        self.assertIn("kh_role.status", sql)
        self.assertGreaterEqual(sql.count("kh_permission.deleted IS false"), 2)

    def test_member_count_uses_same_filtered_statement(self):
        sql = str(member_statement(123).compile(dialect=postgresql.dialect()))
        self.assertIn("kh_user.deleted IS false", sql)
        self.assertIn("JOIN kh_user", sql)

    def test_any_semantics_and_admin_bypass(self):
        self.assertTrue(has_any_permission(actor(codes=("a",)), ("a", "b")))
        self.assertFalse(has_any_permission(actor(codes=("c",)), ("a", "b")))
        self.assertTrue(has_any_permission(actor(roles=(ADMIN,)), ("unlisted",)))

    def test_migration_normalizer_pg_enum_array_cast(self):
        actual = "member_role::text = ANY (ARRAY['member'::character varying, 'leader'::character varying]::text[])"
        self.assertEqual(canonical(actual), canonical("member_role IN ('member','leader')"))
        self.assertNotEqual(canonical("status IN (0,1,2)"), canonical("status IN (0,1)"))


class TreeTests(unittest.TestCase):
    def test_valid_tree_and_root_only(self):
        roots = build_tree([permission(1), permission(2, 1)], PermissionResponse)
        self.assertEqual(roots[0]["children"][0]["id"], "2")
        self.assertNotIn("children", build_tree([permission(1), permission(2, 1)], PermissionResponse, root_only=True)[0])

    def test_self_and_multi_node_cycles_rejected(self):
        for values in ({1:1}, {1:2,2:1}, {1:0,2:3,3:2}):
            with self.assertRaises(HTTPException) as error:
                validate_parent_map(values)
            self.assertEqual(error.exception.status_code, 400)

    def test_missing_parent_and_depth_including_subtree(self):
        with self.assertRaises(HTTPException) as error:
            validate_parent_map({1:99})
        self.assertEqual(error.exception.status_code, 404)
        validate_parent_map({i:i-1 for i in range(1,65)})
        with self.assertRaises(HTTPException):
            validate_parent_map({i:i-1 for i in range(1,66)})

    def test_disabled_parent_hides_subtree_without_permission_inheritance(self):
        self.assertEqual(build_tree([permission(1,status=0), permission(2,1)], PermissionResponse), [])


class ServiceTests(unittest.IsolatedAsyncioTestCase):
    async def test_effective_codes_deduplicate_and_admin_addition(self):
        db = database()
        db.scalars.return_value.all.return_value = ["a", "a", "b"]
        self.assertEqual(await effective_permission_codes(db, 123, (USER,)), ("a","b"))
        self.assertIn("system:team", await effective_permission_codes(db, 123, (ADMIN,)))

    async def test_assignment_validates_before_delete_and_missing_ids(self):
        from unittest.mock import patch
        db = database()
        target, perms = MagicMock(), MagicMock()
        target.one_or_none.return_value = Role(id=123, status=1)
        perms.all.return_value = []
        db.scalars.side_effect = [target, perms]
        with patch("app.services.permission.admin_guard", new=AsyncMock()):
            with self.assertRaises(HTTPException):
                await PermissionService(lambda:db).assign(actor(roles=(ADMIN,)),123,["999"],role=True)
        db.execute.assert_not_awaited()

    async def test_bound_permission_code_cannot_change(self):
        from unittest.mock import patch
        db=database();p=permission()
        with patch("app.services.permission.admin_guard",new=AsyncMock()), \
             patch("app.services.permission.locked_permission",new=AsyncMock(return_value=p)), \
             patch("app.services.permission.permission_binding_count",new=AsyncMock(return_value=1)):
            with self.assertRaises(HTTPException) as error:
                await PermissionService(lambda:db).update(actor(roles=(ADMIN,)),123,PermissionUpdate(permissionCode="new"))
        self.assertEqual(error.exception.status_code,409)
        self.assertEqual(p.permission_code,"test:one")

    async def test_builtin_code_and_delete_protection(self):
        from unittest.mock import patch
        db=database();p=permission(4000000000000000001)
        with patch("app.services.permission.admin_guard",new=AsyncMock()), \
             patch("app.services.permission.locked_permission",new=AsyncMock(return_value=p)):
            for operation in (PermissionService(lambda:db).update(actor(roles=(ADMIN,)),p.id,PermissionUpdate(permissionCode="new")),
                              PermissionService(lambda:db).delete(actor(roles=(ADMIN,)),p.id)):
                with self.assertRaises(HTTPException) as error:
                    await operation
                self.assertEqual(error.exception.status_code,400)

    async def test_permission_delete_with_child_or_binding_rejected(self):
        from unittest.mock import patch
        db=database();db.execute.return_value.scalar_one.return_value=1
        with patch("app.services.permission.admin_guard",new=AsyncMock()), \
             patch("app.services.permission.locked_permission",new=AsyncMock(return_value=permission())):
            with self.assertRaises(HTTPException):
                await PermissionService(lambda:db).delete(actor(roles=(ADMIN,)),123)

    async def test_team_delete_with_children_does_not_clear_members(self):
        from unittest.mock import patch
        db=database();db.execute.return_value.scalar_one.return_value=1
        team=Team(id=123,deleted=False)
        with patch("app.services.team.admin_guard",new=AsyncMock()),patch("app.services.team.locked_team",new=AsyncMock(return_value=team)):
            with self.assertRaises(HTTPException):
                await TeamService(lambda:db).delete(actor(roles=(ADMIN,)),123)
        self.assertFalse(team.deleted)
        self.assertEqual(db.execute.await_count,1)

    async def test_members_empty_batch_and_idempotent_remove(self):
        from unittest.mock import patch
        db=database()
        with patch("app.services.team.admin_guard",new=AsyncMock()),patch("app.services.team.locked_team",new=AsyncMock()):
            self.assertTrue(await TeamService(lambda:db).change_members(actor(roles=(ADMIN,)),123,[]))
            db.execute.assert_not_awaited()
            self.assertTrue(await TeamService(lambda:db).change_members(actor(roles=(ADMIN,)),123,["999"],remove=True))
            db.execute.assert_awaited_once()


class RouteTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.app=FastAPI();self.app.include_router(permissions);self.app.include_router(teams);self.app.include_router(bindings)
        self.actor=actor(codes=("system:team","system:user","system:permission"))
        self.app.dependency_overrides[get_current_user]=lambda:self.actor
        self.app.state.team_service=SimpleNamespace(tree=AsyncMock(return_value=[]))

    async def request(self,method,path,**kwargs):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=self.app),base_url="http://test") as c:
            return await c.request(method,path,**kwargs)

    async def test_direct_system_codes_do_not_bypass_admin_role(self):
        for method,path,kwargs in (("GET","/teams/tree",{}),("GET","/permissions/tree",{}),
            ("PUT","/users/123/permissions",{"json":{"permissionIds":[]}}),
            ("GET","/roles/123/permissions",{})):
            self.assertEqual((await self.request(method,path,**kwargs)).status_code,403)

    async def test_team_tree_requires_login_and_admin(self):
        self.actor=actor(roles=(ADMIN,))
        self.assertEqual((await self.request("GET","/teams/tree?rootOnly=true")).status_code,200)
        self.app.state.team_service.tree.assert_awaited_once_with(True)
        self.app.dependency_overrides.pop(get_current_user)
        self.app.state.auth_service=SimpleNamespace(current=AsyncMock())
        self.assertEqual((await self.request("GET","/teams/tree")).status_code,401)

    async def test_root_zero_children_query_is_not_a_permission_entity(self):
        self.actor=actor(roles=(ADMIN,))
        self.app.state.permission_service=SimpleNamespace(list=AsyncMock(return_value=[]))
        self.assertEqual((await self.request("GET","/permissions/0/children")).status_code,200)
        self.app.state.permission_service.list.assert_awaited_once_with(0)
        self.assertEqual((await self.request("GET","/permissions/0")).status_code,422)

    async def test_permission_dependency_positive_any_and_negative_without_product_route_claim(self):
        @self.app.get("/permission-test",dependencies=[Depends(require_permissions("a","b"))])
        async def fixture():
            return {"ok":True}
        self.actor=actor(codes=("b",))
        self.assertEqual((await self.request("GET","/permission-test")).status_code,200)
        self.actor=actor(codes=("c",))
        self.assertEqual((await self.request("GET","/permission-test")).status_code,403)
