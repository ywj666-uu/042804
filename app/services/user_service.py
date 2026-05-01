from typing import Optional, List
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, func, and_
from sqlalchemy.orm import selectinload

from app.models import User
from app.schemas.user import UserCreate, UserUpdate
from app.core.security import get_password_hash, verify_password


class UserService:
    def __init__(self, db: AsyncSession):
        self.db = db

    async def get_by_id(self, user_id: int) -> Optional[User]:
        result = await self.db.execute(select(User).where(User.id == user_id))
        return result.scalar_one_or_none()

    async def get_by_uuid(self, uuid: str) -> Optional[User]:
        result = await self.db.execute(select(User).where(User.uuid == uuid))
        return result.scalar_one_or_none()

    async def get_by_username(self, username: str) -> Optional[User]:
        result = await self.db.execute(select(User).where(User.username == username))
        return result.scalar_one_or_none()

    async def get_by_email(self, email: str) -> Optional[User]:
        result = await self.db.execute(select(User).where(User.email == email))
        return result.scalar_one_or_none()

    async def authenticate(self, username: str, password: str) -> Optional[User]:
        user = await self.get_by_username(username)
        if not user:
            user = await self.get_by_email(username)
        if not user:
            return None
        if not verify_password(password, user.hashed_password):
            return None
        return user

    async def create(self, user_create: UserCreate) -> User:
        existing_user = await self.get_by_username(user_create.username)
        if existing_user:
            raise ValueError("用户名已存在")
        
        existing_email = await self.get_by_email(user_create.email)
        if existing_email:
            raise ValueError("邮箱已被注册")
        
        hashed_password = get_password_hash(user_create.password)
        user = User(
            username=user_create.username,
            email=user_create.email,
            hashed_password=hashed_password,
            is_active=True,
            is_superuser=False
        )
        self.db.add(user)
        await self.db.commit()
        await self.db.refresh(user)
        return user

    async def update(self, user: User, user_update: UserUpdate) -> User:
        update_data = user_update.model_dump(exclude_unset=True)
        
        if "password" in update_data:
            update_data["hashed_password"] = get_password_hash(update_data.pop("password"))
        
        if "username" in update_data:
            existing = await self.get_by_username(update_data["username"])
            if existing and existing.id != user.id:
                raise ValueError("用户名已存在")
        
        if "email" in update_data:
            existing = await self.get_by_email(update_data["email"])
            if existing and existing.id != user.id:
                raise ValueError("邮箱已被注册")
        
        for field, value in update_data.items():
            setattr(user, field, value)
        
        await self.db.commit()
        await self.db.refresh(user)
        return user

    async def get_list(
        self,
        page: int = 1,
        size: int = 10,
        is_active: Optional[bool] = None
    ) -> tuple[List[User], int]:
        query = select(User)
        count_query = select(func.count(User.id))
        
        if is_active is not None:
            query = query.where(User.is_active == is_active)
            count_query = count_query.where(User.is_active == is_active)
        
        total_result = await self.db.execute(count_query)
        total = total_result.scalar()
        
        query = query.offset((page - 1) * size).limit(size)
        query = query.order_by(User.created_at.desc())
        result = await self.db.execute(query)
        users = result.scalars().all()
        
        return list(users), total

    async def create_superuser(self, user_create: UserCreate) -> User:
        user = await self.create(user_create)
        user.is_superuser = True
        await self.db.commit()
        await self.db.refresh(user)
        return user
