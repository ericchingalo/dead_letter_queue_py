from fastapi import FastAPI
from app.messaging.connection import rabbitmq
from app.api.routes import router as task_router
from app.api.dql_routes import router as dql_router

app = FastAPI()

@app.on_event("startup")
async def startup_event():
    await rabbitmq.connect()

@app.on_event("shutdown")
async def shutdown_event():
    await rabbitmq.close()

app.include_router(task_router)
app.include_router(dql_router)