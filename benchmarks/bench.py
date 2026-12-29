import asyncio
import time

import uvloop

from uvtask import UVTask

N = 200_000

async def noop():
    return 1

# use a single async frame.

async def sleep0_once():
    await asyncio.sleep(0)

def run_with_factory(factory, coro_fn, n):
    loop = uvloop.new_event_loop()
    asyncio.set_event_loop(loop)
    if factory is not None:
        loop.set_task_factory(factory)

    async def main():
        tasks = [loop.create_task(coro_fn()) for _ in range(n)]
        await asyncio.gather(*tasks)

    t0 = time.perf_counter()
    loop.run_until_complete(main())
    dt = time.perf_counter() - t0
    loop.close()
    return dt

def default_task_factory(loop, coro, **kw):
    return asyncio.Task(coro, loop=loop, **kw)

def uvtask_factory(loop, coro, **kw):
    return UVTask(coro, loop=loop, **kw)

if __name__ == "__main__":
    for name, factory in [
        ("asyncio.Task (sleep0_once)", default_task_factory),
        ("UVTask (sleep0_once)", uvtask_factory),
    ]:
        dt = run_with_factory(factory, sleep0_once, N)
        print(f"{name}: {N/dt:,.0f} steps/s  ({dt:.3f}s)")

    for name, factor in [
        ("asyncio.Task (noop)", default_task_factory),
        ("UVTask (noop)", uvtask_factory),
    ]:
        dt = run_with_factory(factory, noop, N)
        print(f"{name}: {N/dt:,.0f} steps/s  ({dt:.3f}s)")
