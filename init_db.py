import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))

from app.core.database import Base, sync_engine, sync_session_maker
from app.models import User
from app.core.security import get_password_hash


def init_database():
    print("正在创建数据库表...")
    Base.metadata.create_all(bind=sync_engine)
    print("数据库表创建完成！")
    
    print("正在创建默认管理员用户...")
    
    with sync_session_maker() as session:
        existing_admin = session.query(User).filter(User.username == "admin").first()
        
        if existing_admin:
            print("管理员用户已存在！")
            print(f"用户名: admin")
            print(f"请使用已设置的密码登录")
        else:
            admin = User(
                username="admin",
                email="admin@example.com",
                hashed_password=get_password_hash("admin123"),
                is_active=True,
                is_superuser=True
            )
            session.add(admin)
            session.commit()
            session.refresh(admin)
            
            print("=" * 50)
            print("默认管理员用户创建成功！")
            print("=" * 50)
            print(f"用户名: admin")
            print(f"邮箱: admin@example.com")
            print(f"密码: admin123")
            print("=" * 50)
            print("警告: 请在生产环境中立即修改默认密码！")
            print("=" * 50)


if __name__ == "__main__":
    init_database()
