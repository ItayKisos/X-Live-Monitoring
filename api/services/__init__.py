"""Business-logic modules pulled out of api/main.py.

Each service here is a plain function/class — no FastAPI imports, no HTTP
types. Routers call into services; services own SQL, no request/response
shaping. This keeps the core logic testable without starting a web server.
"""
