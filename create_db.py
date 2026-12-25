import asyncio, asyncpg

async def main():
    c = await asyncpg.connect("postgresql://postgres:Avinash@127.0.0.1:5432/postgres")
    if not await c.fetchval("SELECT 1 FROM pg_database WHERE datname='tomato'"):
        await c.execute("CREATE DATABASE tomato")
    await c.close()
    print("database 'tomato' is ready")

asyncio.run(main())
