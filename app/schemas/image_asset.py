from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator


class ImageAsset(BaseModel):
    """服务端保存的图片绑定，不是公开上传请求字段。"""

    model_config = ConfigDict(extra="forbid", frozen=True)

    id: str = Field(pattern=r"^[0-9a-f]{32}$")
    """服务端生成的 UUID hex，用作正文资源标识。"""

    bucket: str = Field(min_length=1, max_length=63)
    """图片所在的桶。"""

    key: str = Field(min_length=1, max_length=1024)
    """桶内稳定 key，不保存临时 URL。"""

    content_type: Literal[
        "image/png",
        "image/jpeg",
        "image/webp",
        "image/gif",
        "image/bmp",
    ]
    """图片原文件 MIME。"""

    @field_validator("key")
    @classmethod
    def check_key(cls, value: str) -> str:
        """只接受本项目生成的相对对象 key。"""
        if (
            "\\" in value
            or ":" in value
            or value.startswith("/")
        ):
            raise ValueError("image key must be relative")

        if any(
            part in {"", ".", ".."}
            for part in value.split("/")
        ):
            raise ValueError(
                "image key contains an invalid path part"
            )

        return value
