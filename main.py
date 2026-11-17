from fastapi import FastAPI, HTTPException, Depends, Query, status
from fastapi.security import OAuth2PasswordBearer, OAuth2PasswordRequestForm
from pydantic import BaseModel
from datetime import date
from typing import Optional, Union
from jose import jwt, JWTError
import psycopg2.errors
from database import get_db_connection, put_db_connection, _POOL_STATS
from auth import get_password_hash, verify_password, create_access_token, SECRET_KEY, ALGORITHM


app = FastAPI(title="Social Network Skeleton")
oauth2_scheme = OAuth2PasswordBearer(tokenUrl="login")

# Pydantic модели для валидации
class UserCreate(BaseModel):
    username: str
    password: str
    first_name: str
    last_name: str
    birth_date: date # Формат: YYYY-MM-DD, битая дата -> 422 на валидации
    gender: str
    interests: Optional[str] = None
    city: Optional[str] = None

class UserResponse(BaseModel):
    id: int
    first_name: str
    last_name: str
    birth_date: str
    gender: str
    interests: Optional[str] = None
    city: Optional[str] = None

# Зависимость для проверки токена
def get_current_user(token: str = Depends(oauth2_scheme)):
    credentials_exception = HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="Could not validate credentials",
        headers={"WWW-Authenticate": "Bearer"},
    )
    try:
        payload = jwt.decode(token, SECRET_KEY, algorithms=[ALGORITHM])
        username: str = payload.get("sub")
        if username is None:
            raise credentials_exception
        return username
    except JWTError:
        raise credentials_exception

@app.post("/user/register", status_code=status.HTTP_201_CREATED)
def register_user(user: UserCreate):
    conn = get_db_connection()
    cursor = conn.cursor()

    hashed_password = get_password_hash(user.password)

    # Параметризованный запрос для защиты от SQL-инъекций
    query = """
        INSERT INTO users (username, password_hash, first_name, last_name, birth_date, gender, interests, city)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s) RETURNING id
    """
    try:
        # Рассчитываем на UNIQUE-ограничение БД: если username занят,
        # вставка атомарно упадёт с UniqueViolation даже при гонке запросов.
        cursor.execute(query, (
            user.username, hashed_password, user.first_name, user.last_name,
            user.birth_date, user.gender, user.interests, user.city
        ))
        user_id = cursor.fetchone()['id']
        conn.commit()
    except psycopg2.errors.UniqueViolation:
        conn.rollback()
        raise HTTPException(status_code=400, detail="Username already registered")
    finally:
        cursor.close()
        put_db_connection(conn)

    return {"id": user_id, "message": "User created successfully"}

class PerfWrite(BaseModel):
    payload: str


@app.post("/perf/write", status_code=status.HTTP_201_CREATED)
def perf_write(body: PerfWrite):
    """Тестовая запись на мастер (ДЗ №9 «Репликация», без auth).

    Пишет в write_test, который через streaming-репликацию доезжает до реплик.
    """
    conn = get_db_connection()
    cursor = conn.cursor()

    try:
        # Параметризованный запрос для защиты от SQL-инъекций
        cursor.execute(
            "INSERT INTO write_test (payload) VALUES (%s) RETURNING id",
            (body.payload,)
        )
        write_id = cursor.fetchone()['id']
        conn.commit()
    finally:
        cursor.close()
        put_db_connection(conn)

    return {"id": write_id}


@app.get("/debug/db-pool-stats")
def db_pool_stats():
    """Счётчики выданных соединений по пулам (master/replicas), без auth."""
    # Копия, чтобы наружу не уходила ссылка на живой счётчик.
    return dict(_POOL_STATS)


@app.post("/login")
def login(form_data: OAuth2PasswordRequestForm = Depends()):
    conn = get_db_connection()
    cursor = conn.cursor()
    
    # Параметризованный запрос
    cursor.execute("SELECT id, password_hash FROM users WHERE username = %s", (form_data.username,))
    db_user = cursor.fetchone()
    cursor.close()
    put_db_connection(conn)
    
    if not db_user or not verify_password(form_data.password, db_user['password_hash']):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Incorrect username or password",
            headers={"WWW-Authenticate": "Bearer"},
        )
    
    access_token = create_access_token(data={"sub": form_data.username})
    return {"access_token": access_token, "token_type": "bearer"}

@app.get("/user/get/{user_id}", response_model=UserResponse)
def get_user(user_id: int, current_user: str = Depends(get_current_user)):
    conn = get_db_connection("replica")
    cursor = conn.cursor()
    
    # Параметризованный запрос, не возвращаем пароль
    query = """
        SELECT id, first_name, last_name, birth_date::text, gender, interests, city 
        FROM users WHERE id = %s
    """
    cursor.execute(query, (user_id,))
    user = cursor.fetchone()
    cursor.close()
    put_db_connection(conn)
    
    if not user:
        raise HTTPException(status_code=404, detail="User not found")
    
    return user


@app.get("/user/search", response_model=list[UserResponse])
def search_users(
    first_name: str,
    last_name: str,
    limit: int = Query(20, ge=1, le=100),
    current_user: str = Depends(get_current_user),
):
    """Поиск анкет по префиксу имени И фамилии одновременно.

    Запрос вида: first_name LIKE 'Во%' AND last_name LIKE 'См%' ORDER BY id.
    Параметризация (%s) — подстановочные знаки (%) добавляются на стороне
    приложения, сам пользовательский ввод в SQL не попадает.
    """
    conn = get_db_connection("replica")
    cursor = conn.cursor()

    query = """
        SELECT id, first_name, last_name, birth_date::text, gender, interests, city
        FROM users
        WHERE first_name LIKE %s AND last_name LIKE %s
        ORDER BY id
        LIMIT %s
    """
    cursor.execute(query, (first_name + "%", last_name + "%", limit))
    rows = cursor.fetchall()
    cursor.close()
    put_db_connection(conn)

    return [
        UserResponse(
            id=r['id'], first_name=r['first_name'], last_name=r['last_name'],
            birth_date=r['birth_date'], gender=r['gender'],
            interests=r['interests'], city=r['city'],
        ) for r in rows
    ]

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)