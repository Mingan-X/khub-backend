"""内置权限目录与默认映射；首次初始化用，幂等迁移不重置已有授权。"""

ADMIN_OPERATION_PERMISSIONS = (
    "document:list", "document:create", "document:edit", "document:delete", "document:review",
    "document:category", "document:category:query", "document:tag", "document:version",
    "system:user", "system:role", "system:permission", "system:permission:create", "system:permission:edit",
    "system:permission:delete", "system:team", "system:statistics", "system:settings",
    "search",
)
# id、parent、名称、code、type、菜单路径、图标、排序。保留业务权限码，不创建预设用户账号。
CATALOG = (
    (4000000000000000001, 0, "首页", "dashboard", 1, "/dashboard", "DashboardOutlined", 1),
    (4000000000000000002, 0, "文档中心", "document", 1, "/documents", "FileTextOutlined", 2),
    (4000000000000000003, 0, "搜索", "search", 1, "/search", "SearchOutlined", 3),
    (4000000000000000004, 0, "个人中心", "profile", 1, "/profile", "UserOutlined", 4),
    (4000000000000000005, 0, "系统管理", "system", 1, "/admin", "SettingOutlined", 5),
    (4000000000000000011, 4000000000000000002, "文档列表", "document:list", 2, None, None, 1),
    (4000000000000000012, 4000000000000000002, "创建文档", "document:create", 2, None, None, 2),
    (4000000000000000013, 4000000000000000002, "编辑文档", "document:edit", 2, None, None, 3),
    (4000000000000000014, 4000000000000000002, "删除文档", "document:delete", 2, None, None, 4),
    (4000000000000000015, 4000000000000000002, "文档审核", "document:review", 2, None, None, 5),
    (4000000000000000021, 4000000000000000005, "用户管理", "system:user", 1, "/admin/users", None, 1),
    (4000000000000000022, 4000000000000000005, "角色管理", "system:role", 1, "/admin/roles", None, 2),
    (4000000000000000023, 4000000000000000005, "权限管理", "system:permission", 1, "/admin/permissions", None, 3),
    (4000000000000000024, 4000000000000000005, "团队管理", "system:team", 1, "/admin/teams", None, 4),
    (4000000000000000041, 4000000000000000023, "新增权限", "system:permission:create", 2, None, None, 1),
    (4000000000000000042, 4000000000000000023, "编辑权限", "system:permission:edit", 2, None, None, 2),
    (4000000000000000043, 4000000000000000023, "删除权限", "system:permission:delete", 2, None, None, 3),
)
BUILTIN_PERMISSION_IDS = frozenset(row[0] for row in CATALOG) | {4000000000000000016, 4000000000000000019, 4000000000000000017}
BUILTIN_PERMISSION_CODES = frozenset(row[3] for row in CATALOG) | {'document:category', 'document:category:query', 'document:version'}
DEFAULT_ROLE_CODES = {
    "ROLE_REVIEWER": ("document:list", "document:review"),
    "ROLE_USER": ("dashboard", "document", "document:list", "document:create", "search", "profile"),
}
