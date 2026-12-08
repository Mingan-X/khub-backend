from sqlalchemy.orm import DeclarativeBase # 用于创建声明式基类

class Base(DeclarativeBase):
    """声明式基类，用于定义数据库模型的基类"""
    pass
