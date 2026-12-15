from fastapi import FastAPI
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from app.config import STATIC_DIR
from app.routers import overview, rfm, recsys, multisource

app = FastAPI(title="REES46 Commerce Big Data & RecSys API")
app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")

app.include_router(overview.router)
app.include_router(rfm.router)
app.include_router(recsys.router)
app.include_router(multisource.router)

@app.get("/")
def index():
    return FileResponse(STATIC_DIR / "index.html")
