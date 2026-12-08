"""统一上传格式与原文件 MIME，解析分流和客户端共用。"""

LOCAL_CONTENT_TYPES = {
    "txt": "text/plain; charset=utf-8",
    "md": "text/markdown; charset=utf-8",
}

MINERU_CONTENT_TYPES = {
    "pdf": "application/pdf",
    "doc": "application/msword",
    "docx": "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
    "ppt": "application/vnd.ms-powerpoint",
    "pptx": "application/vnd.openxmlformats-officedocument.presentationml.presentation",
    "xls": "application/vnd.ms-excel",
    "xlsx": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    "png": "image/png",
    "jpg": "image/jpeg",
    "jpeg": "image/jpeg",
    "jp2": "image/jp2",
    "webp": "image/webp",
    "gif": "image/gif",
    "bmp": "image/bmp",
}

IMAGE_EXTENSIONS = frozenset({"png", "jpg", "jpeg", "jp2", "webp", "gif", "bmp"})
UPLOAD_CONTENT_TYPES = {**LOCAL_CONTENT_TYPES, **MINERU_CONTENT_TYPES}
